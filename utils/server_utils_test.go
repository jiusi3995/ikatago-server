package utils

import (
	"bytes"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"
)

type eofWithDataReader struct {
	data []byte
	done bool
}

func (r *eofWithDataReader) Read(p []byte) (int, error) {
	if r.done {
		return 0, io.EOF
	}
	r.done = true
	n := copy(p, r.data)
	return n, io.EOF
}

func TestIOReaderWrapperPreservesEOFTrailingBytes(t *testing.T) {
	closedCh := make(chan struct{}, 1)
	w := NewIOReaderWrapperWithCallback(&eofWithDataReader{data: []byte("version\n")}, func(err error) {
		select {
		case closedCh <- struct{}{}:
		default:
		}
	})
	defer w.Close()

	got, err := io.ReadAll(w)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "version\n" {
		t.Fatalf("EOF trailing bytes dropped: got %q", string(got))
	}
	select {
	case <-closedCh:
	case <-time.After(1 * time.Second):
		t.Fatal("onClientClosed callback did not fire")
	}
	if !w.IsClosed() {
		t.Fatal("expected IsClosed() true")
	}
}

func TestHardwareSysfsTPUAndNegativeIndexGuard(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("linux sysfs test")
	}
	origDir := sysfsPCIDir
	origDisable := disableNvidiaSMIForTest
	defer func() {
		sysfsPCIDir = origDir
		disableNvidiaSMIForTest = origDisable
		ResetHardwareCacheForTest()
	}()

	fakePCI := t.TempDir()
	addDev := func(slot, vendor, dev, cls string) {
		d := filepath.Join(fakePCI, slot)
		_ = os.MkdirAll(d, 0755)
		_ = os.WriteFile(filepath.Join(d, "vendor"), []byte(vendor+"\n"), 0644)
		_ = os.WriteFile(filepath.Join(d, "device"), []byte(dev+"\n"), 0644)
		_ = os.WriteFile(filepath.Join(d, "class"), []byte(cls+"\n"), 0644)
	}
	addDev("0000:00:03.0", "0x1ae0", "0x001f", "0x010802")
	addDev("0000:00:04.0", "0x1ae0", "0x0042", "0x020000")
	addDev("0000:00:05.0", "0x1ae0", "0x006f", "0x120000")
	addDev("0000:00:06.0", "0x1ae0", "0x0077", "0x120000")

	sysfsPCIDir = fakePCI
	disableNvidiaSMIForTest = true
	ResetHardwareCacheForTest()

	gpus := GetGPUInfo(nil)
	if len(gpus) != 2 || gpus[0] != "TPU v6e (PJRT)" || gpus[1] != "TPU 0x0077 (PJRT)" {
		t.Fatalf("unexpected TPU detection: %#v", gpus)
	}

	badFilter := "-1, 0, 99, "
	filtered := GetGPUInfoFilterByUseGPUs(false, &badFilter)
	if len(filtered) != 1 || filtered[0] != "TPU v6e (PJRT)" {
		t.Fatalf("unexpected filtered GPUs: %#v", filtered)
	}
}

func TestUtilsNegativeRoundingAndConcurrency(t *testing.T) {
	if v, err := GetJSONIntNumber(-1); err != nil || v != -1 {
		t.Fatalf("GetJSONIntNumber(-1) = %d, %v", v, err)
	}
	if v, err := GetJSONInt64Number(-2.6); err != nil || v != -3 {
		t.Fatalf("GetJSONInt64Number(-2.6) = %d, %v", v, err)
	}

	SetIgnoreEnvProxy(true)
	c := NewHTTPClient(5 * time.Second)
	if c.Timeout != 5*time.Second {
		t.Fatalf("unexpected timeout: %v", c.Timeout)
	}
	SetIgnoreEnvProxy(false)

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				if s := RandStringRunes(16); len(s) != 16 {
					t.Errorf("unexpected random string len: %d", len(s))
				}
			}
		}()
	}
	wg.Wait()
}

func TestCmdManagerExclusiveDeviceSerializationAndReap(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix process group test")
	}
	cm := GetCmdManager()

	cmd1 := exec.Command("/bin/sh", "-c", "sleep 30")
	ext1, err := cm.PrepareCommand(PrepareCommandArgs{
		CommandType:     "test",
		Cmd:             cmd1,
		ExclusiveDevice: true,
	})
	if err != nil {
		t.Fatal(err)
	}

	err1Ch := make(chan error, 1)
	go func() {
		err1Ch <- cm.RunCommand(ext1)
	}()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if cm.GetCmdByID(ext1.ID) != nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if cm.GetCmdByID(ext1.ID) == nil {
		t.Fatal("cmd1 never registered")
	}

	cm.MemoryAndCPUCheck()

	var out2 bytes.Buffer
	cmd2 := exec.Command("/bin/sh", "-c", "echo ok_exclusive")
	cmd2.Stdout = &out2
	ext2, err := cm.PrepareCommand(PrepareCommandArgs{
		CommandType:     "test",
		Cmd:             cmd2,
		ExclusiveDevice: true,
	})
	if err != nil {
		t.Fatal(err)
	}

	start := time.Now()
	if err := cm.RunCommand(ext2); err != nil {
		t.Fatalf("cmd2 failed: %v", err)
	}
	if time.Since(start) > 4*time.Second {
		t.Fatalf("exclusive takeover took too long: %v", time.Since(start))
	}
	if out2.String() != "ok_exclusive\n" {
		t.Fatalf("unexpected cmd2 stdout: %q", out2.String())
	}

	select {
	case err1 := <-err1Ch:
		if err1 != nil {
			t.Fatalf("expected nil error for server-killed cmd1, got: %v", err1)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("cmd1 did not exit after exclusive takeover")
	}
}
