package utils

import (
	"os"
	"os/exec"
	"runtime"
	"sync"
	"testing"
	"time"

	ps "github.com/mitchellh/go-ps"
)

type fakeCycleProc struct {
	pid  int
	ppid int
}

func (f fakeCycleProc) Pid() int           { return f.pid }
func (f fakeCycleProc) PPid() int          { return f.ppid }
func (f fakeCycleProc) Executable() string { return "fake" }

func TestProcessMetricsSelfChildAndCycleGuard(t *testing.T) {
	if _, _, err := SubProcessMaxMemory(0); err == nil {
		t.Fatal("expected error for pid=0 memory")
	}
	if _, _, err := SubProcessMaxCPU(-1); err == nil {
		t.Fatal("expected error for pid=-1 cpu")
	}

	selfPid := os.Getpid()
	mem, memPid, err := SubProcessMaxMemory(selfPid)
	if err != nil || mem <= 0 || memPid <= 0 {
		t.Fatalf("unexpected self memory metrics: mem=%v pid=%d err=%v", mem, memPid, err)
	}

	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 5; j++ {
				_, _, _ = SubProcessMaxCPU(selfPid)
				_, _, _ = SubProcessMaxMemory(selfPid)
			}
		}()
	}
	wg.Wait()

	procs := []ps.Process{
		fakeCycleProc{pid: selfPid, ppid: 999999},
		fakeCycleProc{pid: 999999, ppid: selfPid},
	}
	visited := make(map[int]bool)
	gotMem, _, err := _subProcessMaxMemory(selfPid, procs, visited)
	if err != nil || gotMem <= 0 {
		t.Fatalf("cycle guard test failed: mem=%v err=%v", gotMem, err)
	}

	if runtime.GOOS != "windows" {
		cmd := exec.Command("/bin/sh", "-c", "sleep 2")
		ConfigureCmdProcessGroup(cmd)
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		defer func() {
			_ = KillProcessAndChildren(cmd.Process.Pid)
			_ = cmd.Wait()
		}()
		time.Sleep(80 * time.Millisecond)
		cMem, _, err := SubProcessMaxMemory(cmd.Process.Pid)
		if err != nil || cMem <= 0 {
			t.Fatalf("child memory check failed: mem=%v err=%v", cMem, err)
		}
		if _, _, err := SubProcessMaxCPU(cmd.Process.Pid); err != nil {
			t.Fatalf("child cpu check failed: %v", err)
		}
	}
}
