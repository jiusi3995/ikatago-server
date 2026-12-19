//go:build windows
// +build windows

package utils

import (
	"os/exec"
	"strconv"

	ps "github.com/mitchellh/go-ps"
)

func ConfigureCmdProcessGroup(cmd *exec.Cmd) {
	// No-op on Windows; KillProcessAndChildren uses taskkill /T
}

func KillProcessAndChildren(pid int) error {
	if pid <= 0 {
		return nil
	}
	killCmd := exec.Command("taskkill", "/T", "/F", "/PID", strconv.Itoa(pid))
	err := killCmd.Run()
	evictCPUCache(int32(pid))
	if err != nil {
		if proc, findErr := ps.FindProcess(pid); findErr == nil && proc == nil {
			return nil
		}
		return err
	}
	return nil
}
