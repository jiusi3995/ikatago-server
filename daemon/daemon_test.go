package daemon

import (
	"net/http"
	"net/http/httptest"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/kinfkong/ikatago-server/config"
	"github.com/kinfkong/ikatago-server/utils"
	"github.com/spf13/viper"
)

func TestDaemonAvailabilityOpenFilesAndHeartbeatDispatch(t *testing.T) {
	origCfg := config.GetConfig()
	defer config.SetConfig(origCfg)

	svc := &Service{
		workerID: "worker-1",
		queue:    utils.NewMB(16),
		handlers: make(map[string]HeartBeatCommandHandler),
	}

	v := viper.New()
	config.SetConfig(v)
	if svc.IsDaemonAvailable() {
		t.Fatal("expected false when daemon.port is unset")
	}
	v.Set("daemon.port", 0)
	if svc.IsDaemonAvailable() {
		t.Fatal("expected false when daemon.port is 0")
	}
	v.Set("daemon.port", "8088")
	if !svc.IsDaemonAvailable() {
		t.Fatal("expected true when daemon.port is '8088'")
	}

	if runtime.GOOS == "linux" {
		var wg sync.WaitGroup
		for i := 0; i < 4; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				svc.CountOpenFiles()
				_ = svc.getNumOfOpenFiles()
			}()
		}
		wg.Wait()
		n := svc.getNumOfOpenFiles()
		if n == nil || *n <= 0 {
			t.Fatalf("expected positive open fd count on Linux, got %v", n)
		}
	}

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/ok" {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer ts.Close()

	if err := checkConnection(ts.URL + "/ok"); err != nil {
		t.Fatalf("expected 200 HEAD ok, got %v", err)
	}
	if err := checkConnection(ts.URL + "/fail"); err == nil {
		t.Fatal("expected error for 500 HEAD")
	}

	gotCh := make(chan string, 2)
	svc.handlers["ping"] = func(cmd *ResponseCommand) error {
		gotCh <- cmd.Args[0]
		return nil
	}
	payload := `{"commands":[{"workerId":"other","command":"ping","args":["skip"]},{"workerId":"worker-1","command":"ping","args":["a1"]},{"workerId":"worker-1","command":"ping","args":["a2"]}]}`
	if err := svc.handleHeartbeatResponse(payload); err != nil {
		t.Fatalf("handleHeartbeatResponse failed: %v", err)
	}
	seen := map[string]bool{}
	for i := 0; i < 2; i++ {
		select {
		case arg := <-gotCh:
			seen[arg] = true
		case <-time.After(1 * time.Second):
			t.Fatal("timed out waiting for dispatched commands")
		}
	}
	if !seen["a1"] || !seen["a2"] || seen["skip"] {
		t.Fatalf("unexpected dispatched args: %+v", seen)
	}
}
