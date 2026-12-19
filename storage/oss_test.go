package storage

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	aliynOss "github.com/aliyun/aliyun-oss-go-sdk/oss"
	"github.com/kinfkong/ikatago-server/model"
	"github.com/kinfkong/ikatago-server/utils"
)

func TestOssInitRespectsIgnoreEnvProxyAndUninitializedGuard(t *testing.T) {
	// Uninitialized SaveUserSSHInfo must return error, never nil-pointer panic
	uninit := &Oss{BucketName: "demo"}
	if err := uninit.SaveUserSSHInfo(model.SSHLoginInfo{User: "alice", Host: "1.2.3.4", Port: 2223}); err == nil {
		t.Fatal("expected error on uninitialized Oss client")
	}

	// ignoreEnvProxy=true must set Transport.Proxy = nil on OSS HTTPClient
	orig := utils.GetIgnoreEnvProxy()
	defer utils.SetIgnoreEnvProxy(orig)

	utils.SetIgnoreEnvProxy(true)
	o := &Oss{
		BucketEndpoint:  "oss-cn-beijing.aliyuncs.com",
		BucketName:      "demo",
		AccessKeyId:     "ak",
		AccessKeySecret: "sk",
	}
	if err := o.Init(); err != nil {
		t.Fatalf("Oss.Init failed: %v", err)
	}
	if o.client == nil || o.client.HTTPClient == nil {
		t.Fatal("expected initialized OSS HTTPClient")
	}
	tr, ok := o.client.HTTPClient.Transport.(*http.Transport)
	if !ok || tr.Proxy != nil {
		t.Fatalf("expected nil Proxy when ignoreEnvProxy=true, got %#v", tr)
	}

	utils.SetIgnoreEnvProxy(false)
	o2 := &Oss{
		BucketEndpoint:  "oss-cn-beijing.aliyuncs.com",
		BucketName:      "demo",
		AccessKeyId:     "ak",
		AccessKeySecret: "sk",
	}
	if err := o2.Init(); err != nil {
		t.Fatalf("Oss.Init (proxy enabled) failed: %v", err)
	}
	tr2, ok := o2.client.HTTPClient.Transport.(*http.Transport)
	if !ok || tr2.Proxy == nil {
		t.Fatalf("expected non-nil Proxy when ignoreEnvProxy=false")
	}
}

func TestOssSaveUserSSHInfoOfflineMockBranches(t *testing.T) {
	var mu sync.Mutex
	objects := map[string]string{
		"/users/protected_user.ssh.json": `{"host":"9.9.9.9","port":2222,"user":"protected_user","protected":true}`,
		"/users/corrupt_user.ssh.json":   `{not-valid-json`,
	}
	putCount := make(map[string]int)

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		// aliyun-oss-go-sdk uses path-style /<bucket>/<key> for IP endpoints (127.0.0.1)
		objPath := strings.TrimPrefix(r.URL.Path, "/test-bucket")
		switch r.Method {
		case http.MethodGet:
			if objPath == "/users/error_user.ssh.json" {
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = w.Write([]byte(`<Error><Code>InternalError</Code><Message>boom</Message></Error>`))
				return
			}
			body, ok := objects[objPath]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				_, _ = w.Write([]byte(`<Error><Code>NoSuchKey</Code><Message>The specified key does not exist.</Message></Error>`))
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(body))
		case http.MethodPut:
			data, _ := io.ReadAll(r.Body)
			objects[objPath] = string(data)
			putCount[objPath]++
			w.Header().Set("ETag", `"mock-etag"`)
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer ts.Close()

	sdkClient, err := aliynOss.New(ts.URL, "ak", "sk", aliynOss.UseCname(true), aliynOss.HTTPClient(ts.Client()))
	if err != nil {
		t.Fatal(err)
	}
	store := &Oss{BucketName: "test-bucket", client: sdkClient}

	// 1. New user (NoSuchKey -> PutObject with protected=false)
	if err := store.SaveUserSSHInfo(model.SSHLoginInfo{Host: "1.2.3.4", Port: 2223, User: "new_user", Protected: true}); err != nil {
		t.Fatalf("new_user save failed: %v", err)
	}
	mu.Lock()
	rawNew := objects["/users/new_user.ssh.json"]
	mu.Unlock()
	var saved model.SSHLoginInfo
	if err := json.Unmarshal([]byte(rawNew), &saved); err != nil || saved.Host != "1.2.3.4" || saved.Port != 2223 || saved.Protected {
		t.Fatalf("unexpected saved new_user json: %q (%v)", rawNew, err)
	}

	// 2. Protected user must NOT be overwritten
	if err := store.SaveUserSSHInfo(model.SSHLoginInfo{Host: "8.8.8.8", Port: 9999, User: "protected_user"}); err != nil {
		t.Fatalf("protected_user returned unexpected error: %v", err)
	}
	mu.Lock()
	pCnt := putCount["/users/protected_user.ssh.json"]
	mu.Unlock()
	if pCnt != 0 {
		t.Fatalf("protected_user should not be overwritten, putCount=%d", pCnt)
	}

	// 3. Corrupted remote .ssh.json must warn and overwrite cleanly instead of failing startup
	if err := store.SaveUserSSHInfo(model.SSHLoginInfo{Host: "5.6.7.8", Port: 3333, User: "corrupt_user"}); err != nil {
		t.Fatalf("corrupt_user overwrite failed: %v", err)
	}
	mu.Lock()
	cCnt := putCount["/users/corrupt_user.ssh.json"]
	rawCorrupt := objects["/users/corrupt_user.ssh.json"]
	mu.Unlock()
	if cCnt != 1 || !strings.Contains(rawCorrupt, `"port":3333`) {
		t.Fatalf("expected corrupt_user to be overwritten once with port 3333, putCount=%d raw=%q", cCnt, rawCorrupt)
	}

	// 4. Non-NoSuchKey OSS error must propagate
	if err := store.SaveUserSSHInfo(model.SSHLoginInfo{Host: "5.6.7.8", Port: 3333, User: "error_user"}); err == nil {
		t.Fatal("expected error for 500 InternalError from OSS")
	}
}
