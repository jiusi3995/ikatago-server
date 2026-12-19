package sshd

import (
	"crypto/ed25519"
	"crypto/rand"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/kinfkong/ikatago-server/config"
	"github.com/kinfkong/ikatago-server/katago"
	"github.com/spf13/viper"
	gossh "golang.org/x/crypto/ssh"
)

func TestHostKeyPersistenceAndCorruptFailClosed(t *testing.T) {
	dir := t.TempDir()
	keyPath := filepath.Join(dir, "keys", "ssh_host_ed25519_key")

	s1, err := LoadOrGenerateHostKey(keyPath)
	if err != nil || s1 == nil {
		t.Fatalf("1st LoadOrGenerateHostKey failed: %v", err)
	}
	fp1 := gossh.FingerprintSHA256(s1.PublicKey())

	if runtime.GOOS != "windows" {
		info, err := os.Stat(keyPath)
		if err != nil {
			t.Fatal(err)
		}
		if info.Mode().Perm() != 0600 {
			t.Fatalf("expected 0600 host key permissions, got %o", info.Mode().Perm())
		}
	}

	s2, err := LoadOrGenerateHostKey(keyPath)
	if err != nil || s2 == nil {
		t.Fatalf("2nd LoadOrGenerateHostKey failed: %v", err)
	}
	if fp2 := gossh.FingerprintSHA256(s2.PublicKey()); fp1 != fp2 {
		t.Fatalf("host key fingerprint changed across reload: %s vs %s", fp1, fp2)
	}

	corruptPath := filepath.Join(dir, "corrupt_key")
	_ = os.WriteFile(corruptPath, []byte("not-a-valid-pem"), 0600)
	if _, err := LoadOrGenerateHostKey(corruptPath); err == nil {
		t.Fatal("expected error for corrupt host key file")
	}
	after, _ := os.ReadFile(corruptPath)
	if string(after) != "not-a-valid-pem" {
		t.Fatal("corrupt host key file was unexpectedly overwritten")
	}
}

func TestPasswordAuthPlainBcryptAndValidation(t *testing.T) {
	if _, err := HashPasswordBcrypt(""); err == nil {
		t.Fatal("expected error for empty password")
	}
	if _, err := HashPasswordBcrypt(strings.Repeat("x", 73)); err == nil {
		t.Fatal("expected error for >72 byte password")
	}

	bcryptHash, err := HashPasswordBcrypt("secret:with:colon")
	if err != nil {
		t.Fatalf("HashPasswordBcrypt failed: %v", err)
	}
	if !isBcryptHash(bcryptHash) {
		t.Fatalf("generated hash failed isBcryptHash check: %q", bcryptHash)
	}

	users := []UserInfo{
		{Username: "plainUser", Password: "plain:password"},
		{Username: "bcryptUser", Password: bcryptHash},
	}
	if !authenticatePassword(users, true, "plainUser", "plain:password") {
		t.Fatal("plain password auth failed")
	}
	if authenticatePassword(users, true, "plainUser", "wrong") {
		t.Fatal("wrong plain password accepted")
	}
	if !authenticatePassword(users, true, "bcryptUser", "secret:with:colon") {
		t.Fatal("bcrypt password auth failed")
	}
	if authenticatePassword(users, true, "bcryptUser", "wrong") {
		t.Fatal("wrong bcrypt password accepted")
	}
	if authenticatePassword(users, true, "ghostUser", "anything") {
		t.Fatal("nonexistent user accepted")
	}
}

func TestAuthRateLimiterWindowBanLoopbackAndPubKeyDedup(t *testing.T) {
	origCfg := config.GetConfig()
	defer config.SetConfig(origCfg)
	config.SetConfig(viper.New())
	defCfg := LoadAuthRateLimitConfig()
	if !defCfg.Enable || !defCfg.ExemptLoopback || defCfg.MaxFailures != 5 {
		t.Fatalf("unexpected default rate limit config: %+v", defCfg)
	}

	now := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	rl := NewAuthRateLimiter(AuthRateLimitConfig{
		Enable:         true,
		MaxFailures:    3,
		WindowSeconds:  60,
		BanSeconds:     120,
		ExemptLoopback: true,
	})
	rl.nowFn = func() time.Time { return now }

	for i := 0; i < 10; i++ {
		rl.RecordFailure("127.0.0.1", "")
		rl.RecordFailure("::1", "")
	}
	if rl.IsBlocked("127.0.0.1") || rl.IsBlocked("::1") {
		t.Fatal("loopback IP should be exempt")
	}

	for i := 0; i < 5; i++ {
		rl.RecordFailure("203.0.113.5", "sess-1")
	}
	if rl.IsBlocked("203.0.113.5") {
		t.Fatal("same sessionID pubkey retries should count at most once")
	}
	now = now.Add(65 * time.Second)
	rl.RecordFailure("203.0.113.5", "")
	rl.RecordFailure("203.0.113.5", "")
	if rl.IsBlocked("203.0.113.5") {
		t.Fatal("should not be banned after 2 failures")
	}
	rl.RecordFailure("203.0.113.5", "")
	if !rl.IsBlocked("203.0.113.5") {
		t.Fatal("should be banned on 3rd failure")
	}
	now = now.Add(121 * time.Second)
	if rl.IsBlocked("203.0.113.5") {
		t.Fatal("ban should have expired")
	}

	if ip := extractRemoteIP(nil); ip != "" {
		t.Fatalf("expected empty IP for nil ctx, got %q", ip)
	}

	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				rl.RecordFailure("198.51.100.1", "")
				_ = rl.IsBlocked("198.51.100.1")
				rl.RecordSuccess("198.51.100.1")
			}
		}(i)
	}
	wg.Wait()
}

func TestRealSSHHostKeyBcryptAuthorizedKeysAndRateLimit(t *testing.T) {
	katago.ResetManagersForTest()
	origCfg := config.GetConfig()
	defer func() {
		_ = Shutdown()
		katago.ResetManagersForTest()
		config.SetConfig(origCfg)
	}()

	dir := t.TempDir()
	hostKeyPath := filepath.Join(dir, "host_ed25519")
	userFile := filepath.Join(dir, "userlist.txt")
	authKeysFile := filepath.Join(dir, "authorized_keys")

	bcryptHash, err := HashPasswordBcrypt("strong-pass-123")
	if err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(userFile, []byte("alice:"+bcryptHash+"\n"), 0644)

	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	clientSigner, err := gossh.NewSignerFromKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	sshPub, err := gossh.NewPublicKey(pub)
	if err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(authKeysFile, []byte("# comment\nnot-a-key\n"+string(gossh.MarshalAuthorizedKey(sshPub))), 0644)

	v := viper.New()
	v.SetConfigType("yaml")
	_ = v.ReadConfig(strings.NewReader(`
server:
  listen: 127.0.0.1:0
  hostKeyFile: ` + hostKeyPath + `
  authRateLimit:
    enable: true
    maxFailures: 2
    windowSeconds: 60
    banSeconds: 60
    exemptLoopback: false
users:
  file: ` + userFile + `
auth:
  publicKeyFile: ` + authKeysFile + `
`))
	config.SetConfig(v)

	if err := RunAsync(); err != nil {
		t.Fatalf("RunAsync failed: %v", err)
	}
	addr := GetBoundAddr()

	var gotFP1 string
	dial := func(user string, authMethod gossh.AuthMethod) (*gossh.Client, error) {
		return gossh.Dial("tcp", addr, &gossh.ClientConfig{
			User: user,
			Auth: []gossh.AuthMethod{authMethod},
			HostKeyCallback: func(hostname string, remote net.Addr, key gossh.PublicKey) error {
				gotFP1 = gossh.FingerprintSHA256(key)
				return nil
			},
			Timeout: 3 * time.Second,
		})
	}

	c1, err := dial("alice", gossh.Password("strong-pass-123"))
	if err != nil {
		t.Fatalf("bcrypt SSH dial failed: %v", err)
	}
	_ = c1.Close()

	c2, err := dial("bob", gossh.PublicKeys(clientSigner))
	if err != nil {
		t.Fatalf("authorized_keys SSH dial failed: %v", err)
	}
	_ = c2.Close()

	_ = Shutdown()
	if err := RunAsync(); err != nil {
		t.Fatalf("2nd RunAsync failed: %v", err)
	}
	addr = GetBoundAddr()
	var gotFP2 string
	c3, err := gossh.Dial("tcp", addr, &gossh.ClientConfig{
		User: "alice",
		Auth: []gossh.AuthMethod{gossh.Password("strong-pass-123")},
		HostKeyCallback: func(hostname string, remote net.Addr, key gossh.PublicKey) error {
			gotFP2 = gossh.FingerprintSHA256(key)
			return nil
		},
		Timeout: 3 * time.Second,
	})
	if err != nil {
		t.Fatalf("post-restart SSH dial failed: %v", err)
	}
	_ = c3.Close()
	if gotFP1 == "" || gotFP1 != gotFP2 {
		t.Fatalf("persistent host key mismatch across restart: %q vs %q", gotFP1, gotFP2)
	}

	for i := 0; i < 2; i++ {
		if c, err := dial("alice", gossh.Password("wrong-pw")); err == nil {
			_ = c.Close()
			t.Fatal("wrong password should fail")
		}
	}
	if c, err := dial("alice", gossh.Password("strong-pass-123")); err == nil {
		_ = c.Close()
		t.Fatal("expected IP to be rate-limit banned after 2 failures")
	}
}
