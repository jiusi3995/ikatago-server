package preload

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gliderlabs/ssh"
	"github.com/kinfkong/ikatago-server/config"
	"github.com/kinfkong/ikatago-server/utils"
	"github.com/spf13/viper"
)

type testMockSession struct {
	ssh.Session
	ctx    context.Context
	cancel context.CancelFunc
	user   string
	stdin  io.Reader
	mu     sync.Mutex
	closed bool
}

func newTestMockSession(user string, stdin io.Reader) *testMockSession {
	ctx, cancel := context.WithCancel(context.Background())
	return &testMockSession{
		ctx:    ctx,
		cancel: cancel,
		user:   user,
		stdin:  stdin,
	}
}

func (m *testMockSession) Context() context.Context { return m.ctx }
func (m *testMockSession) User() string             { return m.user }
func (m *testMockSession) Read(p []byte) (int, error) {
	if m.stdin == nil {
		return 0, io.EOF
	}
	return m.stdin.Read(p)
}
func (m *testMockSession) Close() error {
	m.mu.Lock()
	m.closed = true
	m.mu.Unlock()
	m.cancel()
	return nil
}

type memStreamSink struct {
	mu     sync.Mutex
	stdout bytes.Buffer
	stderr bytes.Buffer
	closed bool
}

func (s *memStreamSink) WriteStdout(p []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return io.ErrClosedPipe
	}
	_, err := s.stdout.Write(p)
	return err
}

func (s *memStreamSink) WriteStderr(p []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return io.ErrClosedPipe
	}
	_, err := s.stderr.Write(p)
	return err
}

func (s *memStreamSink) Close() error {
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
	return nil
}

func (s *memStreamSink) Stdout() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stdout.String()
}

func (s *memStreamSink) Stderr() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stderr.String()
}

func writeFakeGTPEngine(t *testing.T, dir string, useCRLF bool) string {
	t.Helper()
	cr := ""
	if useCRLF {
		cr = "\\r"
	}
	script := `#!/bin/sh
echo "GTP ready, beginning main protocol loop (PID=$$)" >&2
while IFS= read -r line; do
  line=$(printf '%s' "$line" | tr -d '\r')
  [ -z "$line" ] && continue
  case "$line" in
    "pid")
      printf '= %s` + cr + `\n` + cr + `\n' "$$"
      ;;
    "slow_genmove")
      sleep 0.08
      printf '= D4` + cr + `\n` + cr + `\n'
      ;;
    "clear_board")
      printf '=` + cr + `\n` + cr + `\n'
      ;;
    *" name")
      id=$(printf '%s' "$line" | awk '{print $1}')
      printf '=%s KataGo` + cr + `\n` + cr + `\n' "$id"
      ;;
    "version")
      printf '= 1.19.0-p2` + cr + `\n` + cr + `\n'
      ;;
    "quit")
      printf '=` + cr + `\n` + cr + `\n'
      exit 0
      ;;
    *)
      printf '? unknown command` + cr + `\n` + cr + `\n'
      ;;
  esac
done
`
	p := filepath.Join(dir, "fake_gtp.sh")
	if err := os.WriteFile(p, []byte(script), 0755); err != nil {
		t.Fatal(err)
	}
	return p
}

func waitForContains(t *testing.T, getter func() string, substr string, timeout time.Duration) string {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		val := getter()
		if strings.Contains(val, substr) {
			return val
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %q in %q", substr, getter())
	return ""
}

func TestPreloadClaimOutputDeliveryAndRejectIfBusy(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix shell mock test")
	}
	origCfg := config.GetConfig()
	defer config.SetConfig(origCfg)
	ResetForTest()
	defer ResetForTest()

	v := viper.New()
	v.Set("sessionResume.enable", false)
	v.Set("sessionResume.preloadTTLSeconds", 30)
	config.SetConfig(v)

	dir := t.TempDir()
	engine := writeFakeGTPEngine(t, dir, false)

	cmd1 := exec.Command(engine, "gtp")
	lkey := BuildLaunchKey(cmd1, nil)
	if err := GetService().PreloadCmd(PreloadArgs{
		Cmd:             cmd1,
		LaunchKey:       lkey,
		ExclusiveDevice: true,
	}); err != nil {
		t.Fatalf("PreloadCmd failed: %v", err)
	}

	cmdDup := exec.Command(engine, "gtp")
	if err := GetService().PreloadCmd(PreloadArgs{
		Cmd:             cmdDup,
		LaunchKey:       lkey,
		ExclusiveDevice: true,
	}); err != nil {
		t.Fatalf("idempotent PreloadCmd failed: %v", err)
	}

	cmdOther := exec.Command(engine, "gtp", "-other")
	errBusy := GetService().PreloadCmd(PreloadArgs{
		Cmd:             cmdOther,
		LaunchKey:       BuildLaunchKey(cmdOther, nil),
		ExclusiveDevice: true,
	})
	if !errors.Is(errBusy, utils.ErrDeviceBusy) {
		t.Fatalf("expected ErrDeviceBusy for competing ExclusiveDevice preload, got: %v", errBusy)
	}

	time.Sleep(80 * time.Millisecond)

	pr, pw := io.Pipe()
	sess := newTestMockSession("alice", pr)
	sink := &memStreamSink{}
	doneCh := make(chan error, 1)
	go func() {
		cmdUnused := exec.Command(engine, "gtp")
		doneCh <- GetService().ExecuteSSH(sess, SessionSpec{
			Cmd:             cmdUnused,
			SubCommandType:  "gtp",
			LaunchKey:       lkey,
			ResumeKey:       BuildResumeKey("alice", lkey),
			Username:        "alice",
			ExclusiveDevice: true,
			NewSink:         func() StreamSink { return sink },
		})
	}()

	waitForContains(t, sink.Stderr, "GTP ready", 2*time.Second)
	_, _ = pw.Write([]byte("version\nquit\n"))
	_ = pw.Close()

	select {
	case err := <-doneCh:
		if err != nil {
			t.Fatalf("ExecuteSSH on preloaded engine failed: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("ExecuteSSH did not exit after quit")
	}
	if !strings.Contains(sink.Stdout(), "= 1.19.0-p2") {
		t.Fatalf("preloaded engine output lost! got stdout=%q", sink.Stdout())
	}
}

func TestGTPSessionResumeBarrierCRLFHalfOpenTakeoverAndIsolation(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix shell mock test")
	}
	origCfg := config.GetConfig()
	defer config.SetConfig(origCfg)
	ResetForTest()
	defer ResetForTest()

	v := viper.New()
	v.Set("sessionResume.enable", true)
	v.Set("sessionResume.graceSeconds", 15)
	v.Set("sessionResume.maxDetachedSessions", 2)
	config.SetConfig(v)

	dir := t.TempDir()
	engine := writeFakeGTPEngine(t, dir, true)
	lkey := BuildLaunchKey(exec.Command(engine, "gtp"), nil)
	rkeyAlice := BuildResumeKey("alice", lkey)

	// 1. Session 1 (alice): cold start, wait for GTP ready + pid, send in-flight slow_genmove + partial line, disconnect!
	pr1, pw1 := io.Pipe()
	sess1 := newTestMockSession("alice", pr1)
	defer sess1.cancel()
	sink1 := &memStreamSink{}
	done1 := make(chan error, 1)
	go func() {
		done1 <- GetService().ExecuteSSH(sess1, SessionSpec{
			Cmd:            exec.Command(engine, "gtp"),
			SubCommandType: "gtp",
			LaunchKey:      lkey,
			ResumeKey:      rkeyAlice,
			Username:       "alice",
			NewSink:        func() StreamSink { return sink1 },
		})
	}()

	waitForContains(t, sink1.Stderr, "GTP ready", 2*time.Second)
	_, _ = pw1.Write([]byte("pid\n"))
	out1 := waitForContains(t, sink1.Stdout, "= ", 2*time.Second)
	pid1 := strings.TrimSpace(strings.TrimPrefix(strings.Split(out1, "\n")[0], "= "))
	if pid1 == "" {
		t.Fatalf("failed to parse engine pid from %q", out1)
	}

	_, _ = pw1.Write([]byte("slow_genmove\nplay B Q"))
	time.Sleep(20 * time.Millisecond)
	sess1.cancel()
	_ = pw1.Close()
	select {
	case err := <-done1:
		if err != nil {
			t.Fatalf("sess1 disconnect error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("sess1 did not return on disconnect")
	}

	// 2. Session 2 (alice): reconnect within grace period -> SAME PID, boot stderr replayed, ZERO leaked replies!
	pr2, pw2 := io.Pipe()
	sess2 := newTestMockSession("alice", pr2)
	defer sess2.cancel()
	sink2 := &memStreamSink{}
	done2 := make(chan error, 1)
	go func() {
		done2 <- GetService().ExecuteSSH(sess2, SessionSpec{
			Cmd:            exec.Command(engine, "gtp"),
			SubCommandType: "gtp",
			LaunchKey:      lkey,
			ResumeKey:      rkeyAlice,
			Username:       "alice",
			NewSink:        func() StreamSink { return sink2 },
		})
	}()

	waitForContains(t, sink2.Stderr, "GTP ready", 2*time.Second)
	_, _ = pw2.Write([]byte("pid\n"))
	out2 := waitForContains(t, sink2.Stdout, "= "+pid1, 2*time.Second)
	if strings.Contains(out2, "D4") || strings.Contains(out2, "KataGo") || strings.HasPrefix(out2, "\n") || strings.HasPrefix(out2, "\r\n") {
		t.Fatalf("GTP barrier leaked stale reply or trailing blank line into resumed session: %q", out2)
	}

	// 3. Session 3 (alice): half-open zombie TCP takeover while sess2 is STILL attached!
	pr3, pw3 := io.Pipe()
	sess3 := newTestMockSession("alice", pr3)
	defer sess3.cancel()
	sink3 := &memStreamSink{}
	done3 := make(chan error, 1)
	go func() {
		done3 <- GetService().ExecuteSSH(sess3, SessionSpec{
			Cmd:            exec.Command(engine, "gtp"),
			SubCommandType: "gtp",
			LaunchKey:      lkey,
			ResumeKey:      rkeyAlice,
			Username:       "alice",
			NewSink:        func() StreamSink { return sink3 },
		})
	}()

	select {
	case err := <-done2:
		if err != nil {
			t.Fatalf("kicked sess2 returned error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("half-open takeover did not kick old sess2")
	}
	_ = pw2.Close()

	waitForContains(t, sink3.Stderr, "GTP ready", 2*time.Second)
	_, _ = pw3.Write([]byte("pid\n"))
	waitForContains(t, sink3.Stdout, "= "+pid1, 2*time.Second)

	// 4. Cross-user isolation + piped stdin EOF under sessionResume=true
	sessBob := newTestMockSession("bob", strings.NewReader("pid\n"))
	sinkBob := &memStreamSink{}
	if err := GetService().ExecuteSSH(sessBob, SessionSpec{
		Cmd:            exec.Command(engine, "gtp"),
		SubCommandType: "gtp",
		LaunchKey:      lkey,
		ResumeKey:      BuildResumeKey("bob", lkey),
		Username:       "bob",
		NewSink:        func() StreamSink { return sinkBob },
	}); err != nil {
		t.Fatalf("bob piped-stdin ExecuteSSH failed: %v", err)
	}
	if strings.Contains(sinkBob.Stdout(), "= "+pid1) {
		t.Fatalf("SECURITY VIOLATION: bob attached to alice's PID %s!", pid1)
	}
	if !strings.Contains(sinkBob.Stdout(), "= ") {
		t.Fatalf("bob piped stdin EOF did not receive pid reply: %q", sinkBob.Stdout())
	}

	_, _ = pw3.Write([]byte("quit\n"))
	_ = pw3.Close()
	select {
	case err := <-done3:
		if err != nil {
			t.Fatalf("sess3 exit error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("sess3 did not exit on quit")
	}
}

func TestSessionResumeSameUserEvictionAndGraceExpiry(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix shell mock test")
	}
	origCfg := config.GetConfig()
	defer config.SetConfig(origCfg)
	ResetForTest()
	defer ResetForTest()

	v := viper.New()
	v.Set("sessionResume.enable", true)
	v.Set("sessionResume.graceSeconds", 1)
	config.SetConfig(v)

	dir := t.TempDir()
	engine := writeFakeGTPEngine(t, dir, false)

	pr, pw := io.Pipe()
	sess := newTestMockSession("carol", pr)
	sink := &memStreamSink{}
	lkey := BuildLaunchKey(exec.Command(engine, "gtp"), nil)
	done := make(chan error, 1)
	go func() {
		done <- GetService().ExecuteSSH(sess, SessionSpec{
			Cmd:            exec.Command(engine, "gtp"),
			SubCommandType: "gtp",
			LaunchKey:      lkey,
			ResumeKey:      BuildResumeKey("carol", lkey),
			Username:       "carol",
			NewSink:        func() StreamSink { return sink },
		})
	}()
	_, _ = pw.Write([]byte("version\n"))
	waitForContains(t, sink.Stdout, "= 1.19.0-p2", 2*time.Second)

	sess.cancel()
	_ = pw.Close()
	<-done

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		GetService().mu.Lock()
		n := len(GetService().sessions)
		GetService().mu.Unlock()
		if n == 0 {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("detached session was not reaped after graceSeconds expiry")
}
