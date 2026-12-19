//go:build !windows
// +build !windows

package utils

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"syscall"
	"time"

	ps "github.com/mitchellh/go-ps"
)

func ConfigureCmdProcessGroup(cmd *exec.Cmd) {
	if cmd == nil {
		return
	}
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	} else {
		cmd.SysProcAttr.Setpgid = true
	}
}

func isLinuxProcessZombie(pid int) bool {
	if runtime.GOOS != "linux" || pid <= 0 {
		return false
	}
	data, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return false
	}
	s := string(data)
	idx := strings.LastIndexByte(s, ')')
	if idx < 0 || idx+2 >= len(s) {
		return false
	}
	rest := strings.TrimSpace(s[idx+1:])
	return len(rest) > 0 && rest[0] == 'Z'
}

func hasLiveChildProcess(pid int) bool {
	processes, err := ps.Processes()
	if err != nil {
		return false
	}
	for _, p := range processes {
		if p.PPid() == pid && !isLinuxProcessZombie(p.Pid()) {
			return true
		}
	}
	return false
}

func signalIgnoreESRCH(target int, sig syscall.Signal) error {
	err := syscall.Kill(target, sig)
	if err != nil && errors.Is(err, syscall.ESRCH) {
		return nil
	}
	return err
}

func killTreeBestEffort(pid int, processes []ps.Process, sig syscall.Signal, visited map[int]bool) {
	if pid <= 0 || visited[pid] {
		return
	}
	visited[pid] = true
	for _, p := range processes {
		if p.PPid() == pid && !visited[p.Pid()] {
			killTreeBestEffort(p.Pid(), processes, sig, visited)
		}
	}
	_ = signalIgnoreESRCH(pid, sig)
}

func KillProcessAndChildren(pid int) error {
	if pid <= 0 {
		return nil
	}

	pgid, pgidErr := syscall.Getpgid(pid)
	useGroup := (pgidErr == nil && pgid == pid)

	if useGroup {
		_ = signalIgnoreESRCH(-pid, syscall.SIGTERM)
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			if err := syscall.Kill(-pid, 0); errors.Is(err, syscall.ESRCH) {
				evictCPUCache(int32(pid))
				return nil
			}
			if isLinuxProcessZombie(pid) && !hasLiveChildProcess(pid) {
				_ = signalIgnoreESRCH(-pid, syscall.SIGKILL)
				evictCPUCache(int32(pid))
				return nil
			}
			time.Sleep(50 * time.Millisecond)
		}
		_ = signalIgnoreESRCH(-pid, syscall.SIGKILL)
	} else {
		if processes, err := ps.Processes(); err == nil {
			killTreeBestEffort(pid, processes, syscall.SIGTERM, make(map[int]bool))
			time.Sleep(200 * time.Millisecond)
			killTreeBestEffort(pid, processes, syscall.SIGKILL, make(map[int]bool))
		} else {
			_ = signalIgnoreESRCH(pid, syscall.SIGTERM)
			time.Sleep(200 * time.Millisecond)
			_ = signalIgnoreESRCH(pid, syscall.SIGKILL)
		}
	}

	if processes, err := ps.Processes(); err == nil {
		killTreeBestEffort(pid, processes, syscall.SIGKILL, make(map[int]bool))
	}
	evictCPUCache(int32(pid))
	return nil
}
