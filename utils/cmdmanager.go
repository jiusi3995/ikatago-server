package utils

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"log"
	"os"
	"os/exec"
	"strings"
	"sync"
	"time"

	"github.com/kinfkong/ikatago-server/event"
	uuid "github.com/satori/go.uuid"
)

const maxRetainedFailedCmds = 100

var ErrDeviceBusy = errors.New("device_busy")

var cmdManagerInstance *CmdManager
var cmdManagerMu sync.Mutex

type ExtendedCmd struct {
	ID           string
	CommandType  string `json:"commandType"`
	Ready        bool   `json:"ready"`
	Cmd          *exec.Cmd
	Username     *string
	StartedAt    *time.Time
	ReadyAt      *time.Time
	ClientClosed bool
	CmdError     error
	LastStderr   *string
	ClientID     *string
	ExtraInfo    map[string]interface{} `json:"extraInfo,omitempty"`

	ExclusiveDevice bool
	RejectIfBusy    bool
	OnStarted       func()
	WaitIO          func()
	ClosePipes      func()

	mu              sync.Mutex
	stdinWrapper    *IOReaderWrapper
	killedByServer  bool
	cancelled       bool
	doneCh          chan struct{}
	doneOnce        sync.Once
	pipesClosedOnce sync.Once
}

func (ecmd *ExtendedCmd) ensureDoneCh() chan struct{} {
	ecmd.mu.Lock()
	if ecmd.doneCh == nil {
		ecmd.doneCh = make(chan struct{})
	}
	ch := ecmd.doneCh
	ecmd.mu.Unlock()
	return ch
}

func (ecmd *ExtendedCmd) DoneCh() <-chan struct{} {
	return ecmd.ensureDoneCh()
}

func (ecmd *ExtendedCmd) markDone() {
	ch := ecmd.ensureDoneCh()
	ecmd.doneOnce.Do(func() {
		close(ch)
	})
}

func (ecmd *ExtendedCmd) closePipesOnce() {
	ecmd.pipesClosedOnce.Do(func() {
		if ecmd.ClosePipes != nil {
			ecmd.ClosePipes()
		}
	})
}

func (ecmd *ExtendedCmd) AppendStderr(chunk string) {
	if chunk == "" {
		return
	}
	ecmd.mu.Lock()
	defer ecmd.mu.Unlock()
	str := chunk
	if ecmd.LastStderr != nil {
		str = *ecmd.LastStderr + str
	}
	lines := strings.Split(str, "\n")
	if len(lines) > 3 {
		str = strings.Join(lines[len(lines)-3:], "\n")
	}
	if len(str) > 512 {
		str = str[len(str)-512:]
	}
	ecmd.LastStderr = &str
}

func (ecmd *ExtendedCmd) GetLastStderr() *string {
	ecmd.mu.Lock()
	defer ecmd.mu.Unlock()
	if ecmd.LastStderr == nil {
		return nil
	}
	v := *ecmd.LastStderr
	return &v
}

func (ecmd *ExtendedCmd) SetClientClosed() {
	ecmd.mu.Lock()
	ecmd.ClientClosed = true
	ecmd.mu.Unlock()
}

func (ecmd *ExtendedCmd) IsClientClosed() bool {
	ecmd.mu.Lock()
	defer ecmd.mu.Unlock()
	return ecmd.ClientClosed
}

func (ecmd *ExtendedCmd) MarkCancelled() {
	ecmd.mu.Lock()
	ecmd.cancelled = true
	ecmd.mu.Unlock()
}

func (ecmd *ExtendedCmd) IsCancelled() bool {
	ecmd.mu.Lock()
	defer ecmd.mu.Unlock()
	return ecmd.cancelled
}

func (ecmd *ExtendedCmd) MarkKilledByServer() {
	ecmd.mu.Lock()
	ecmd.killedByServer = true
	ecmd.mu.Unlock()
}

func (ecmd *ExtendedCmd) IsKilledByServer() bool {
	ecmd.mu.Lock()
	defer ecmd.mu.Unlock()
	return ecmd.killedByServer
}

type CommandInfo struct {
	ID            string                 `json:"id"`
	CommandType   string                 `json:"commandType"`
	ClientID      *string                `json:"clientId"`
	Ready         bool                   `json:"ready"`
	ParentCmdID   *string                `json:"parentCmdId"`
	AttachedCmdID *string                `json:"attachedCmdId"`
	Username      *string                `json:"username"`
	StartedAt     *time.Time             `json:"startedAt"`
	ReadyAt       *time.Time             `json:"readyAt"`
	Path          string                 `json:"path"`
	Args          []string               `json:"args"`
	Env           []string               `json:"env"`
	Dir           string                 `json:"dir"`
	Pid           *int                   `json:"pid"`
	CmdError      *string                `json:"-"`
	ExtraInfo     map[string]interface{} `json:"extraInfo,omitempty"`
}

type PrepareCommandArgs struct {
	ExtraInfo       *string
	Username        *string
	CommandType     string
	Cmd             *exec.Cmd
	ClientID        *string
	ExclusiveDevice bool
	RejectIfBusy    bool
	OnStarted       func()
	WaitIO          func()
	ClosePipes      func()
}

type CmdManager struct {
	exclusiveMu   sync.Mutex
	cmds          []*ExtendedCmd
	FailedCmds    []*ExtendedCmd
	cpuExceededAt map[string]time.Time
}

func GetCmdManager() *CmdManager {
	cmdManagerMu.Lock()
	defer cmdManagerMu.Unlock()

	if cmdManagerInstance == nil {
		cmdManagerInstance = &CmdManager{
			cmds:          make([]*ExtendedCmd, 0),
			FailedCmds:    make([]*ExtendedCmd, 0),
			cpuExceededAt: make(map[string]time.Time),
		}
		_ = event.GetService().Subscribe(event.EventCommandReady, cmdManagerInstance.CommandReadyHandler)
		_ = event.GetService().Subscribe(event.EventCommandStderrOutput, cmdManagerInstance.CommandStderrOutputHandler)
		go func() {
			for {
				time.Sleep(15 * time.Second)
				cmdManagerInstance.MemoryAndCPUCheck()
			}
		}()
	}
	return cmdManagerInstance
}

type monitorTarget struct {
	cmdID string
	pid   int
}

func parseLimitConfigs() (*float64, *float64, *float64) {
	var limitedMaxMem, limitedMaxCpu, limitedMaxCpuTime *float64
	if memEnv := os.Getenv("KATAGO_LIMITED_MEMORY"); memEnv != "" && memEnv != "unlimited" {
		if v, err := GetJSONNumber(memEnv); err != nil {
			log.Printf("ERROR: failed to parse KATAGO_LIMITED_MEMORY: %v", err)
		} else {
			limitedMaxMem = &v
		}
	}
	if cpuEnv := os.Getenv("KATAGO_LIMITED_CPU"); cpuEnv != "" && cpuEnv != "unlimited" {
		items := strings.Split(cpuEnv, ":")
		if len(items) != 2 {
			log.Printf("ERROR: failed to parse KATAGO_LIMITED_CPU: %v", cpuEnv)
		} else {
			if v, err := GetJSONNumber(items[0]); err != nil {
				log.Printf("ERROR: failed to parse KATAGO_LIMITED_CPU: %v", err)
			} else {
				limitedMaxCpu = &v
			}
			if v, err := GetJSONNumber(items[1]); err != nil {
				log.Printf("ERROR: failed to parse KATAGO_LIMITED_CPU: %v", err)
			} else {
				limitedMaxCpuTime = &v
			}
		}
	}
	return limitedMaxMem, limitedMaxCpu, limitedMaxCpuTime
}

func (cmdManager *CmdManager) MemoryAndCPUCheck() {
	limitedMaxMem, limitedMaxCpu, limitedMaxCpuTime := parseLimitConfigs()

	cmdManagerMu.Lock()
	targets := make([]monitorTarget, 0, len(cmdManager.cmds))
	for _, currentCmd := range cmdManager.cmds {
		if currentCmd == nil || currentCmd.Cmd == nil || currentCmd.Cmd.Process == nil {
			continue
		}
		pid := currentCmd.Cmd.Process.Pid
		if pid <= 0 {
			continue
		}
		targets = append(targets, monitorTarget{
			cmdID: currentCmd.ID,
			pid:   pid,
		})
	}
	cmdManagerMu.Unlock()

	for _, t := range targets {
		mem, maxMemPid, err := SubProcessMaxMemory(t.pid)
		if err != nil {
			log.Printf("ERROR: failed to get memory usage: %v", err)
		} else {
			log.Printf("INFO: memory usage: %v MB for pid: %v for command id: [%s]", mem, maxMemPid, t.cmdID)
			if limitedMaxMem != nil && mem > *limitedMaxMem {
				log.Printf("INFO: kill the command: %s because of memory limit", t.cmdID)
				go cmdManager.KillCommand(t.cmdID)
			}
		}

		cpu, maxCpuPid, err := SubProcessMaxCPU(t.pid)
		if err != nil {
			log.Printf("ERROR: failed to get cpu usage: %v", err)
		} else {
			log.Printf("INFO: cpu usage: %v for pid: %v for command id: %s", cpu, maxCpuPid, t.cmdID)
			if limitedMaxCpu != nil && cpu > *limitedMaxCpu {
				cmdManagerMu.Lock()
				cpuExceededAt, ok := cmdManager.cpuExceededAt[t.cmdID]
				if !ok {
					cpuExceededAt = time.Now()
					cmdManager.cpuExceededAt[t.cmdID] = cpuExceededAt
				}
				exceededSec := time.Since(cpuExceededAt).Seconds()
				cmdManagerMu.Unlock()

				log.Printf("INFO: the command: %s has been limited by cpu: %v for %v seconds", t.cmdID, *limitedMaxCpu, exceededSec)
				if limitedMaxCpuTime != nil && exceededSec > *limitedMaxCpuTime {
					log.Printf("INFO: kill the command: %s because of cpu limit", t.cmdID)
					go cmdManager.KillCommand(t.cmdID)
				}
			} else {
				cmdManagerMu.Lock()
				delete(cmdManager.cpuExceededAt, t.cmdID)
				cmdManagerMu.Unlock()
			}
		}
	}
}

func (cmdManager *CmdManager) SetSessionMeta(cmdID string, username *string, clientID *string) {
	cmdManagerMu.Lock()
	var snapshot []CommandInfo
	for _, c := range cmdManager.cmds {
		if c != nil && c.ID == cmdID {
			c.mu.Lock()
			if username != nil {
				u := *username
				c.Username = &u
			} else {
				c.Username = nil
			}
			if clientID != nil {
				cid := *clientID
				c.ClientID = &cid
			} else {
				c.ClientID = nil
			}
			c.mu.Unlock()
			snapshot = cmdManager.getAllCmdInfoWithoutLock(true)
			break
		}
	}
	cmdManagerMu.Unlock()
	if snapshot != nil {
		go event.GetService().Publish(event.EventRunningCommandStatusChanged, snapshot)
	}
}

func (cmdManager *CmdManager) CommandReadyHandler(cmd *exec.Cmd) {
	cmdManagerMu.Lock()
	var snapshot []CommandInfo
	now := time.Now()
	for i := range cmdManager.cmds {
		if cmdManager.cmds[i] != nil && cmdManager.cmds[i].Cmd == cmd {
			cmdManager.cmds[i].mu.Lock()
			cmdManager.cmds[i].Ready = true
			cmdManager.cmds[i].ReadyAt = &now
			cmdManager.cmds[i].mu.Unlock()
			snapshot = cmdManager.getAllCmdInfoWithoutLock(true)
			break
		}
	}
	cmdManagerMu.Unlock()
	if snapshot != nil {
		go event.GetService().Publish(event.EventRunningCommandStatusChanged, snapshot)
	}
}

func (cmdManager *CmdManager) CommandStderrOutputHandler(cmd *exec.Cmd, buf string) {
	cmdManagerMu.Lock()
	var target *ExtendedCmd
	for i := range cmdManager.cmds {
		if cmdManager.cmds[i] != nil && cmdManager.cmds[i].Cmd == cmd {
			target = cmdManager.cmds[i]
			break
		}
	}
	cmdManagerMu.Unlock()
	if target != nil {
		target.AppendStderr(buf)
	}
}

type killTarget struct {
	pid    int
	doneCh chan struct{}
}

func (cmdManager *CmdManager) killAllRunningAndWait(excludeID string, waitTimeout time.Duration) {
	cmdManagerMu.Lock()
	targets := make([]killTarget, 0, len(cmdManager.cmds))
	for _, c := range cmdManager.cmds {
		if c == nil || c.ID == excludeID {
			continue
		}
		c.MarkCancelled()
		c.MarkKilledByServer()
		pid := 0
		if c.Cmd != nil && c.Cmd.Process != nil {
			pid = c.Cmd.Process.Pid
		}
		targets = append(targets, killTarget{
			pid:    pid,
			doneCh: c.ensureDoneCh(),
		})
	}
	cmdManagerMu.Unlock()

	if len(targets) == 0 {
		return
	}

	var killWG sync.WaitGroup
	for _, t := range targets {
		if t.pid > 0 {
			killWG.Add(1)
			go func(p int) {
				defer killWG.Done()
				_ = KillProcessAndChildren(p)
			}(t.pid)
		}
	}
	killWG.Wait()

	deadline := time.NewTimer(waitTimeout)
	defer deadline.Stop()
	for _, t := range targets {
		if t.doneCh == nil {
			continue
		}
		select {
		case <-t.doneCh:
		case <-deadline.C:
			return
		}
	}
}

func (cmdManager *CmdManager) KillAllRunningCommandsAndWait(timeout time.Duration) {
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	cmdManager.killAllRunningAndWait("", timeout)
}

func isExpectedTerminationError(ecmd *ExtendedCmd, err error) bool {
	if err == nil {
		return true
	}
	if ecmd.IsKilledByServer() || ecmd.IsCancelled() {
		return true
	}
	msg := err.Error()
	return msg == "io: read/write on closed pipe" ||
		msg == "signal: killed" ||
		msg == "signal: terminated"
}

func (cmdManager *CmdManager) RunCommand(cmd *ExtendedCmd) error {
	if cmd == nil || cmd.Cmd == nil {
		return errors.New("cmd cannot be nil")
	}
	cmd.ensureDoneCh()
	defer cmd.markDone()

	if cmd.ExclusiveDevice {
		cmdManager.exclusiveMu.Lock()
		if !cmd.RejectIfBusy {
			cmdManager.killAllRunningAndWait(cmd.ID, 5*time.Second)
		}
	}

	cmdManagerMu.Lock()
	if cmd.RejectIfBusy && len(cmdManager.cmds) > 0 {
		cmdManagerMu.Unlock()
		if cmd.ExclusiveDevice {
			cmdManager.exclusiveMu.Unlock()
		}
		cmd.closePipesOnce()
		if cmd.stdinWrapper != nil {
			_ = cmd.stdinWrapper.Close()
		}
		return ErrDeviceBusy
	}
	if cmd.IsCancelled() {
		cmdManagerMu.Unlock()
		if cmd.ExclusiveDevice {
			cmdManager.exclusiveMu.Unlock()
		}
		cmd.closePipesOnce()
		if cmd.stdinWrapper != nil {
			_ = cmd.stdinWrapper.Close()
		}
		return nil
	}

	ConfigureCmdProcessGroup(cmd.Cmd)
	now := time.Now()
	cmd.mu.Lock()
	cmd.StartedAt = &now
	cmd.mu.Unlock()

	if err := cmd.Cmd.Start(); err != nil {
		cmdManagerMu.Unlock()
		if cmd.ExclusiveDevice {
			cmdManager.exclusiveMu.Unlock()
		}
		cmd.closePipesOnce()
		if cmd.stdinWrapper != nil {
			_ = cmd.stdinWrapper.Close()
		}
		cmdManager.addFailedCommand(cmd, err)
		return err
	}

	log.Printf("INFO CMD adding: %s", cmd.ID)
	cmdManager.cmds = append(cmdManager.cmds, cmd)
	snapshot := cmdManager.getAllCmdInfoWithoutLock(true)
	cmdManagerMu.Unlock()

	if cmd.ExclusiveDevice {
		cmdManager.exclusiveMu.Unlock()
	}

	go event.GetService().Publish(event.EventRunningCommandStatusChanged, snapshot)

	if cmd.OnStarted != nil {
		cmd.OnStarted()
	}
	if cmd.WaitIO != nil {
		cmd.WaitIO()
		if cmd.stdinWrapper != nil {
			_ = cmd.stdinWrapper.Close()
		}
	}

	err := cmd.Cmd.Wait()
	if cmd.stdinWrapper != nil {
		_ = cmd.stdinWrapper.Close()
	}

	if isExpectedTerminationError(cmd, err) {
		err = nil
	}
	if err != nil {
		cmdManager.addFailedCommand(cmd, err)
	}
	cmdManager.removeCmdByID(cmd.ID)
	return err
}

func (cmdManager *CmdManager) addFailedCommand(cmd *ExtendedCmd, err error) {
	cmdManagerMu.Lock()
	defer cmdManagerMu.Unlock()
	cmd.CmdError = err
	if len(cmdManager.FailedCmds) >= maxRetainedFailedCmds {
		copy(cmdManager.FailedCmds, cmdManager.FailedCmds[1:])
		cmdManager.FailedCmds[len(cmdManager.FailedCmds)-1] = cmd
	} else {
		cmdManager.FailedCmds = append(cmdManager.FailedCmds, cmd)
	}
}

func (cmdManager *CmdManager) FetchFailedCommands() []CommandInfo {
	cmdManagerMu.Lock()
	defer cmdManagerMu.Unlock()
	infos := make([]CommandInfo, 0, len(cmdManager.FailedCmds))
	for _, cmd := range cmdManager.FailedCmds {
		if cmd == nil || cmd.Cmd == nil {
			continue
		}
		var pid *int
		if cmd.Cmd.Process != nil {
			p := cmd.Cmd.Process.Pid
			pid = &p
		}
		var errMessage *string
		if cmd.CmdError != nil {
			msg := cmd.CmdError.Error()
			if lastErr := cmd.GetLastStderr(); lastErr != nil {
				msg = msg + ":" + *lastErr
			}
			errMessage = &msg
		}
		cmd.mu.Lock()
		ready := cmd.Ready
		startedAt := cmd.StartedAt
		readyAt := cmd.ReadyAt
		uname := cmd.Username
		cid := cmd.ClientID
		cmd.mu.Unlock()

		cmdInfo := &CommandInfo{
			ID:          cmd.ID,
			CommandType: cmd.CommandType,
			Ready:       ready,
			Username:    uname,
			StartedAt:   startedAt,
			ReadyAt:     readyAt,
			Path:        cmd.Cmd.Path,
			Args:        cmd.Cmd.Args,
			Env:         cmd.Cmd.Env,
			Dir:         cmd.Cmd.Dir,
			Pid:         pid,
			ExtraInfo:   cmd.ExtraInfo,
			CmdError:    errMessage,
			ClientID:    cid,
		}
		cmdInfo = simplifyCommandInfo(cmdInfo)
		if cmdInfo != nil {
			infos = append(infos, *cmdInfo)
		}
	}
	cmdManager.FailedCmds = make([]*ExtendedCmd, 0)
	return infos
}

func (cmdManager *CmdManager) PrepareCommand(args PrepareCommandArgs) (*ExtendedCmd, error) {
	if args.Cmd == nil {
		return nil, errors.New("cmd cannot be nil")
	}

	now := time.Now()
	cmdID := uuid.NewV4().String()
	result := &ExtendedCmd{
		ID:              cmdID,
		CommandType:     args.CommandType,
		Username:        args.Username,
		Cmd:             args.Cmd,
		ClientID:        args.ClientID,
		StartedAt:       &now,
		ExclusiveDevice: args.ExclusiveDevice,
		RejectIfBusy:    args.RejectIfBusy,
		OnStarted:       args.OnStarted,
		WaitIO:          args.WaitIO,
		ClosePipes:      args.ClosePipes,
		doneCh:          make(chan struct{}),
	}
	if args.ExtraInfo != nil {
		decoded, err := base64.StdEncoding.DecodeString(*args.ExtraInfo)
		if err != nil {
			log.Printf("ERROR: failed to decode base64: %v", err)
		} else {
			jsonV := make(map[string]interface{})
			if err := json.Unmarshal(decoded, &jsonV); err != nil {
				log.Printf("Error decoding json: %v", err)
			} else {
				result.ExtraInfo = jsonV
			}
		}
	}

	if args.Cmd.Stdin != nil {
		wrapper := NewIOReaderWrapperWithCallback(args.Cmd.Stdin, func(err error) {
			result.SetClientClosed()
		})
		result.stdinWrapper = wrapper
		args.Cmd.Stdin = wrapper
	}
	return result, nil
}

func (cmdManager *CmdManager) KillCommand(cmdID string) error {
	var targetPid int

	cmdManagerMu.Lock()
	for _, cmd := range cmdManager.cmds {
		if cmd == nil || cmd.ID != cmdID {
			continue
		}
		cmd.MarkCancelled()
		cmd.MarkKilledByServer()
		if cmd.Cmd != nil && cmd.Cmd.Process != nil {
			targetPid = cmd.Cmd.Process.Pid
		}
		break
	}
	cmdManagerMu.Unlock()

	if targetPid > 0 {
		if err := KillProcessAndChildren(targetPid); err != nil {
			log.Printf("ERROR: failed to kill command: %v, cmdID: %v", err, cmdID)
			return err
		}
	}
	return nil
}

func (cmdManager *CmdManager) getAllCmdInfoWithoutLock(simplify bool) []CommandInfo {
	infos := make([]CommandInfo, 0, len(cmdManager.cmds))
	for _, cmd := range cmdManager.cmds {
		if cmd == nil || cmd.Cmd == nil {
			continue
		}
		var pid *int
		if cmd.Cmd.Process != nil {
			p := cmd.Cmd.Process.Pid
			pid = &p
		}
		cmd.mu.Lock()
		ready := cmd.Ready
		startedAt := cmd.StartedAt
		readyAt := cmd.ReadyAt
		uname := cmd.Username
		cid := cmd.ClientID
		cmd.mu.Unlock()

		cmdInfo := &CommandInfo{
			ID:          cmd.ID,
			CommandType: cmd.CommandType,
			Ready:       ready,
			Username:    uname,
			StartedAt:   startedAt,
			ReadyAt:     readyAt,
			Path:        cmd.Cmd.Path,
			Args:        cmd.Cmd.Args,
			Env:         cmd.Cmd.Env,
			Dir:         cmd.Cmd.Dir,
			Pid:         pid,
			ClientID:    cid,
			ExtraInfo:   cmd.ExtraInfo,
		}
		if simplify {
			cmdInfo = simplifyCommandInfo(cmdInfo)
		}
		if cmdInfo != nil {
			infos = append(infos, *cmdInfo)
		}
	}
	return infos
}

func (cmdManager *CmdManager) GetAllCmdInfo(simplify bool) []CommandInfo {
	cmdManagerMu.Lock()
	defer cmdManagerMu.Unlock()
	return cmdManager.getAllCmdInfoWithoutLock(simplify)
}

func simplifyCommandInfo(cmdInfo *CommandInfo) *CommandInfo {
	if cmdInfo == nil {
		return nil
	}
	cmdInfo.Env = make([]string, 0)
	newArgs := make([]string, 0, len(cmdInfo.Args))
	for _, arg := range cmdInfo.Args {
		if len(arg) >= 64 {
			newArg := "..." + arg[len(arg)-64+3:]
			newArgs = append(newArgs, newArg)
		} else {
			newArgs = append(newArgs, arg)
		}
	}
	cmdInfo.Dir = ""
	cmdInfo.Args = newArgs
	return cmdInfo
}

func (cmdManager *CmdManager) removeCmdByID(ID string) {
	cmdManagerMu.Lock()
	log.Printf("INFO CMD removing: %s", ID)
	foundIndex := -1
	for i := range cmdManager.cmds {
		if cmdManager.cmds[i] != nil && cmdManager.cmds[i].ID == ID {
			foundIndex = i
			break
		}
	}
	if foundIndex < 0 {
		cmdManagerMu.Unlock()
		log.Printf("INFO CMD not found: %s", ID)
		return
	}
	cmdManager.cmds = append(cmdManager.cmds[:foundIndex], cmdManager.cmds[foundIndex+1:]...)
	delete(cmdManager.cpuExceededAt, ID)
	snapshot := cmdManager.getAllCmdInfoWithoutLock(true)
	cmdManagerMu.Unlock()

	go event.GetService().Publish(event.EventRunningCommandStatusChanged, snapshot)
	log.Printf("INFO CMD removed: %s", ID)
}

func (cmdManager *CmdManager) GetCmdByID(ID string) *ExtendedCmd {
	cmdManagerMu.Lock()
	defer cmdManagerMu.Unlock()
	for i := range cmdManager.cmds {
		if cmdManager.cmds[i] != nil && cmdManager.cmds[i].ID == ID {
			return cmdManager.cmds[i]
		}
	}
	return nil
}
