package sshd

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gliderlabs/ssh"
	"github.com/kinfkong/ikatago-server/config"
	"github.com/kinfkong/ikatago-server/katago"
	"github.com/kinfkong/ikatago-server/model"
	"github.com/spf13/viper"
)

type mockSession struct {
	ssh.Session
	ctx      context.Context
	user     string
	cmds     []string
	stdin    io.Reader
	mu       sync.Mutex
	stdout   bytes.Buffer
	stderr   bytes.Buffer
	exitCode int
	exited   bool
}

func (m *mockSession) Context() context.Context { return m.ctx }
func (m *mockSession) User() string             { return m.user }
func (m *mockSession) Command() []string        { return m.cmds }
func (m *mockSession) Environ() []string        { return []string{"EVIL_INJECTED=1"} }
func (m *mockSession) Read(p []byte) (int, error) {
	if m.stdin == nil {
		return 0, io.EOF
	}
	return m.stdin.Read(p)
}
func (m *mockSession) Write(p []byte) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.stdout.Write(p)
}
func (m *mockSession) Stderr() io.ReadWriter {
	return &lockedWriter{mu: &m.mu, buf: &m.stderr}
}
func (m *mockSession) Exit(code int) error {
	m.mu.Lock()
	m.exitCode = code
	m.exited = true
	m.mu.Unlock()
	return nil
}
func (m *mockSession) Close() error { return nil }
func (m *mockSession) StdoutString() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.stdout.String()
}
func (m *mockSession) StderrString() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.stderr.String()
}
func (m *mockSession) ExitCode() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.exitCode
}

type lockedWriter struct {
	mu  *sync.Mutex
	buf *bytes.Buffer
}

func (l *lockedWriter) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}
func (l *lockedWriter) Read(p []byte) (int, error) { return 0, io.EOF }

func setupTestServerEnv(t *testing.T) (string, func()) {
	t.Helper()
	katago.ResetManagersForTest()

	dir := t.TempDir()
	mockBin := filepath.Join(dir, "mock_engine.sh")
	script := `#!/bin/sh
if [ "$1" = "analysis" ]; then
  echo '{"id":"q1","turnNumber":0,"rootInfo":{"visits":10}}'
  exit 0
fi
if [ "$1" = "gtp" ]; then
  echo "GTP ready, beginning main protocol loop" >&2
  if [ "$EVIL_INJECTED" = "1" ]; then
    echo "LEAKED_CLIENT_ENV"
    exit 1
  fi
  while IFS= read -r line; do
    if [ "$line" = "version" ]; then
      echo "= 1.19.0"
      echo ""
    elif [ "$line" = "sleep_forever" ]; then
      sleep 30
    elif [ "$line" = "quit" ]; then
      echo "="
      echo ""
      exit 0
    fi
  done
  exit 0
fi
`
	if err := os.WriteFile(mockBin, []byte(script), 0755); err != nil {
		t.Fatal(err)
	}
	wPath := filepath.Join(dir, "default.bin.gz")
	hPath := filepath.Join(dir, "humanv0.bin.gz")
	cPath := filepath.Join(dir, "default_gtp.cfg")
	uPath := filepath.Join(dir, "userlist.txt")
	customDir := filepath.Join(dir, "user-data")
	_ = os.WriteFile(wPath, []byte("w"), 0644)
	_ = os.WriteFile(hPath, []byte("h"), 0644)
	_ = os.WriteFile(cPath, []byte("numSearchThreads = 16\n"), 0644)
	_ = os.WriteFile(uPath, []byte("alice:pa:ss:word\n"), 0644)
	_ = os.MkdirAll(customDir, 0755)

	yamlCfg := `
server:
  listen: 127.0.0.1:0
katago:
  bins:
    - name: katago
      path: ` + mockBin + `
      backend: cuda
  weights:
    - name: default
      path: ` + wPath + `
  humanWeights:
    - name: humanv0
      path: ` + hPath + `
  configs:
    - name: default_gtp
      path: ` + cPath + `
  defaultBinName: katago
  defaultWeightName: default
  defaultConfigName: default_gtp
  customConfigDir: ` + customDir + `
users:
  file: ` + uPath + `
`
	v := viper.New()
	v.SetConfigType("yaml")
	if err := v.ReadConfig(strings.NewReader(yamlCfg)); err != nil {
		t.Fatal(err)
	}
	config.SetConfig(v)

	return dir, func() {
		_ = Shutdown()
		katago.ResetManagersForTest()
	}
}

func TestSSHDReadUsersColonPasswordAndSyncListenShutdown(t *testing.T) {
	_, cleanup := setupTestServerEnv(t)
	defer cleanup()

	if err := RunAsync(); err != nil {
		t.Fatalf("RunAsync failed: %v", err)
	}
	if len(Users) != 1 || Users[0].Username != "alice" || Users[0].Password != "pa:ss:word" {
		t.Fatalf("colon password parsing failed: %#v", Users)
	}
	if GetBoundAddr() == "" {
		t.Fatal("expected non-empty bound address")
	}
	if err := Shutdown(); err != nil {
		t.Fatalf("Shutdown failed: %v", err)
	}
}

func TestSSHDCommandsSecuritySCPQueryAnalysisAndDisconnect(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix shell mock test")
	}
	_, cleanup := setupTestServerEnv(t)
	defer cleanup()

	sQ := &mockSession{ctx: context.Background(), user: "alice", cmds: []string{"query-server", "--force-node", "n1", "--gpu-type", "l4", "--token", "t1"}}
	handleSSHSession(sQ)
	if sQ.ExitCode() != 0 {
		t.Fatalf("query-server failed: code=%d out=%s", sQ.ExitCode(), sQ.StdoutString())
	}
	var info model.ServerInfo
	if err := json.Unmarshal([]byte(sQ.StdoutString()), &info); err != nil {
		t.Fatalf("invalid ServerInfo JSON: %v (%s)", err, sQ.StdoutString())
	}
	if len(info.SupportKataHumanWeights) != 1 || info.SupportKataHumanWeights[0].Name != "humanv0" {
		t.Fatalf("missing SupportKataHumanWeights: %#v", info.SupportKataHumanWeights)
	}

	sEvil := &mockSession{ctx: context.Background(), user: "alice", cmds: []string{"scp-config", "../evil.cfg"}, stdin: strings.NewReader("x=1\n")}
	handleSSHSession(sEvil)
	if sEvil.ExitCode() == 0 {
		t.Fatal("expected path traversal scp-config to fail")
	}
	sHuge := &mockSession{ctx: context.Background(), user: "alice", cmds: []string{"scp-config", "huge.cfg"}, stdin: strings.NewReader(strings.Repeat("a", maxUploadedConfigBytes+10))}
	handleSSHSession(sHuge)
	if sHuge.ExitCode() == 0 || !strings.Contains(sHuge.StdoutString(), "file_too_large") {
		t.Fatalf("expected file_too_large rejection, got code=%d out=%s", sHuge.ExitCode(), sHuge.StdoutString())
	}

	sUp := &mockSession{ctx: context.Background(), user: "alice", cmds: []string{"scp-config", "--engine-type", "go", "my.cfg"}, stdin: strings.NewReader("numSearchThreads = 32\nlogFile = /tmp/x\n")}
	handleSSHSession(sUp)
	if sUp.ExitCode() != 0 {
		t.Fatalf("valid scp-config failed: %s", sUp.StdoutString())
	}
	sView := &mockSession{ctx: context.Background(), user: "alice", cmds: []string{"view-config", "--custom-config", "my.cfg"}}
	handleSSHSession(sView)
	if sView.ExitCode() != 0 || !strings.Contains(sView.StdoutString(), "numSearchThreads = 32") || strings.Contains(sView.StdoutString(), "logFile = /tmp/x") {
		t.Fatalf("view-config sanitized readback failed: code=%d out=%s", sView.ExitCode(), sView.StdoutString())
	}

	sPipe := &mockSession{ctx: context.Background(), user: "alice", cmds: []string{"run-katago"}, stdin: strings.NewReader("version\n")}
	handleSSHSession(sPipe)
	if sPipe.ExitCode() != 0 || !strings.Contains(sPipe.StdoutString(), "= 1.19.0") {
		t.Fatalf("piped stdin GTP failed: code=%d out=%q err=%q", sPipe.ExitCode(), sPipe.StdoutString(), sPipe.StderrString())
	}

	sAna := &mockSession{ctx: context.Background(), user: "alice", cmds: []string{"run-katago", "--compress", "--", "analysis"}, stdin: strings.NewReader("")}
	handleSSHSession(sAna)
	if sAna.ExitCode() != 0 || !strings.Contains(sAna.StdoutString(), `"turnNumber":0`) {
		t.Fatalf("analysis bypass failed: code=%d out=%q", sAna.ExitCode(), sAna.StdoutString())
	}

	ctx, cancel := context.WithCancel(context.Background())
	pr, pw := io.Pipe()
	defer pw.Close()
	defer pr.Close()
	sDisc := &mockSession{ctx: ctx, user: "alice", cmds: []string{"run-katago"}, stdin: pr}

	done := make(chan struct{})
	go func() {
		defer close(done)
		handleSSHSession(sDisc)
	}()
	_, _ = pw.Write([]byte("sleep_forever\n"))
	time.Sleep(150 * time.Millisecond)

	start := time.Now()
	cancel()
	select {
	case <-done:
		if time.Since(start) > 4*time.Second {
			t.Fatalf("disconnect kill took too long: %v", time.Since(start))
		}
	case <-time.After(5 * time.Second):
		t.Fatal("SSH transport disconnect did not kill running KataGo promptly")
	}
}
