package preload

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"log"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/kinfkong/ikatago-server/event"
	"github.com/kinfkong/ikatago-server/katago"
	"github.com/kinfkong/ikatago-server/utils"
)

type SessionState int

const (
	StatePreloaded SessionState = iota
	StateAttached
	StateDetached
	StateClosed
)

type barrierStage int

const (
	barrierNone barrierStage = iota
	barrierWaitHeader
	barrierWaitBlank
)

const (
	maxBootStderrBytes   = 16 * 1024
	maxBarrierBufBytes   = 128 * 1024
	barrierSyncTimeout   = 5 * time.Second
	initialBarrierIDBase = uint64(999000)
)

var errSessionClosed = errors.New("engine_session_closed")

// EngineSession owns a live KataGo process and supports hot-swappable StreamSinks
// for both preload-katago attachment and GTP Session Resume.
//
// Strict global lock ordering: Service.mu -> EngineSession.mu -> EngineSession.stdinMu.
// Network I/O (sink writes/close) and CmdManager blocking calls are ALWAYS executed outside locks.
type EngineSession struct {
	ID              string
	LaunchKey       string
	ExclusiveDevice bool
	CreatedAt       time.Time

	onClosed func(es *EngineSession)

	mu              sync.Mutex
	state           SessionState
	username        string
	resumeKey       string
	attachGen       uint64
	sink            StreamSink
	kickOldSession  func()
	kickedCh        chan struct{}
	graceTimer      *time.Timer
	preloadTTLTimer *time.Timer
	detachedAt      time.Time

	// Bounded startup stderr (max 16 KiB) recorded until cap or first detach/takeover (R31)
	bootStderr     []byte
	bootStderrDone bool

	// GTP v2 numbered sync barrier state (\nclear_board\n<id> name\n -> =<id>... + blank line)
	nextBarrierID uint64
	barrierActive bool
	barrierID     uint64
	barrierHeader string
	barrierErrHdr string
	barrierStage  barrierStage
	barrierBuf    []byte
	barrierDone   chan struct{}
	barrierTimer  *time.Timer

	stdinMu   sync.Mutex
	stdinPipe io.WriteCloser

	extCmd       *utils.ExtendedCmd
	readyChecker *katago.ReadyChecker
	doneCh       chan struct{}
	doneOnce     sync.Once
	finalErr     error
}

func newEngineSession(launchKey string, exclusive bool, readyChecker *katago.ReadyChecker, onClosed func(*EngineSession)) *EngineSession {
	return &EngineSession{
		LaunchKey:       launchKey,
		ExclusiveDevice: exclusive,
		CreatedAt:       time.Now(),
		onClosed:        onClosed,
		state:           StatePreloaded,
		nextBarrierID:   initialBarrierIDBase,
		readyChecker:    readyChecker,
		doneCh:          make(chan struct{}),
	}
}

func (es *EngineSession) start(cmd *exec.Cmd, extraInfo *string, username *string, clientID *string, rejectIfBusy bool) error {
	// CRITICAL (R27): PrepareCommand MUST run while cmd.Stdin == nil so it does not wrap StdinPipe in IOReaderWrapper.
	cmd.Stdin = nil
	ecmd, err := utils.GetCmdManager().PrepareCommand(utils.PrepareCommandArgs{
		ExtraInfo:       extraInfo,
		Username:        username,
		CommandType:     "katago",
		Cmd:             cmd,
		ClientID:        clientID,
		ExclusiveDevice: es.ExclusiveDevice,
		RejectIfBusy:    rejectIfBusy,
	})
	if err != nil {
		return err
	}

	stdinPipe, err := cmd.StdinPipe()
	if err != nil {
		return err
	}
	stdoutReader, err := cmd.StdoutPipe()
	if err != nil {
		_ = stdinPipe.Close()
		return err
	}
	stderrReader, err := cmd.StderrPipe()
	if err != nil {
		_ = stdinPipe.Close()
		_ = stdoutReader.Close()
		return err
	}

	es.ID = ecmd.ID
	es.extCmd = ecmd
	es.stdinPipe = stdinPipe

	if es.readyChecker != nil {
		var readyOnce sync.Once
		es.readyChecker.OnReady = func() {
			readyOnce.Do(func() {
				log.Printf("INFO katago is ready: Detected by checker (session=%s)\n", es.ID)
				go event.GetService().Publish(event.EventCommandReady, cmd)
			})
		}
	}

	var pipesCloseOnce sync.Once
	closeAllPipes := func() {
		pipesCloseOnce.Do(func() {
			es.stdinMu.Lock()
			if es.stdinPipe != nil {
				_ = es.stdinPipe.Close()
			}
			es.stdinMu.Unlock()
			_ = stdoutReader.Close()
			_ = stderrReader.Close()
		})
	}

	var ioWG sync.WaitGroup
	startCh := make(chan error, 1)
	var startNotifyOnce sync.Once
	notifyStart := func(startErr error) {
		startNotifyOnce.Do(func() {
			startCh <- startErr
		})
	}

	ecmd.ClosePipes = closeAllPipes
	ecmd.WaitIO = ioWG.Wait
	ecmd.OnStarted = func() {
		ioWG.Add(2)
		go es.readStdoutLoop(&ioWG, stdoutReader)
		go es.readStderrLoop(&ioWG, stderrReader)
		notifyStart(nil)
	}

	go func() {
		runErr := utils.GetCmdManager().RunCommand(ecmd)
		notifyStart(runErr)
		closeAllPipes()
		es.markClosed(runErr)
	}()

	if err := <-startCh; err != nil {
		es.markClosed(err)
		return err
	}
	return nil
}

func (es *EngineSession) readStdoutLoop(wg *sync.WaitGroup, r io.ReadCloser) {
	defer wg.Done()
	defer es.abortActiveBarrier()

	buf := make([]byte, 32*1024)
	for {
		n, rerr := r.Read(buf)
		if n > 0 {
			chunk := buf[:n]
			es.feedReadyChecker("stdout", chunk)

			es.mu.Lock()
			if es.barrierActive {
				leftover := es.consumeBarrierLocked(chunk)
				sink := es.sink
				gen := es.attachGen
				es.mu.Unlock()
				if len(leftover) > 0 && sink != nil {
					if werr := sink.WriteStdout(leftover); werr != nil {
						es.dropBrokenSink(gen, sink)
					}
				}
			} else {
				sink := es.sink
				gen := es.attachGen
				es.mu.Unlock()
				if sink != nil {
					if werr := sink.WriteStdout(chunk); werr != nil {
						es.dropBrokenSink(gen, sink)
					}
				}
			}
		}
		if rerr != nil {
			if !errors.Is(rerr, io.EOF) {
				log.Printf("ERROR EngineSession[%s] stdout read failed: %v", es.ID, rerr)
			}
			return
		}
	}
}

func (es *EngineSession) readStderrLoop(wg *sync.WaitGroup, r io.ReadCloser) {
	defer wg.Done()

	buf := make([]byte, 16*1024)
	for {
		n, rerr := r.Read(buf)
		if n > 0 {
			chunk := buf[:n]
			str := string(chunk)
			es.feedReadyChecker("stderr", chunk)
			if es.extCmd != nil {
				es.extCmd.AppendStderr(str)
			}

			es.mu.Lock()
			if !es.bootStderrDone && len(es.bootStderr) < maxBootStderrBytes {
				remain := maxBootStderrBytes - len(es.bootStderr)
				if len(chunk) > remain {
					es.bootStderr = append(es.bootStderr, chunk[:remain]...)
				} else {
					es.bootStderr = append(es.bootStderr, chunk...)
				}
			}
			sink := es.sink
			gen := es.attachGen
			es.mu.Unlock()

			if sink != nil {
				if werr := sink.WriteStderr(chunk); werr != nil {
					es.dropBrokenSink(gen, sink)
				}
			}
		}
		if rerr != nil {
			if !errors.Is(rerr, io.EOF) {
				log.Printf("ERROR EngineSession[%s] stderr read failed: %v", es.ID, rerr)
			}
			return
		}
	}
}

func (es *EngineSession) feedReadyChecker(where string, chunk []byte) {
	if es.readyChecker == nil {
		return
	}
	es.readyChecker.AppendContent(where, string(chunk))
}

func (es *EngineSession) dropBrokenSink(gen uint64, broken StreamSink) {
	es.mu.Lock()
	if es.attachGen == gen && es.sink == broken {
		es.sink = nil
	}
	es.mu.Unlock()
}

func (es *EngineSession) armBarrierLocked() (uint64, chan struct{}) {
	if es.barrierDone != nil {
		close(es.barrierDone)
		es.barrierDone = nil
	}
	if es.barrierTimer != nil {
		es.barrierTimer.Stop()
		es.barrierTimer = nil
	}
	es.nextBarrierID++
	bid := es.nextBarrierID
	idStr := strconv.FormatUint(bid, 10)
	bCh := make(chan struct{})

	es.barrierActive = true
	es.barrierID = bid
	es.barrierHeader = "=" + idStr
	es.barrierErrHdr = "?" + idStr
	es.barrierStage = barrierWaitHeader
	es.barrierBuf = es.barrierBuf[:0]
	es.barrierDone = bCh
	es.barrierTimer = time.AfterFunc(barrierSyncTimeout, func() {
		es.onBarrierTimeout(bid)
	})
	return bid, bCh
}

func (es *EngineSession) onBarrierTimeout(bid uint64) {
	es.mu.Lock()
	if !es.barrierActive || es.barrierID != bid {
		es.mu.Unlock()
		return
	}
	log.Printf("WARN EngineSession[%s] GTP barrier %d timed out after %v, killing hung engine", es.ID, bid, barrierSyncTimeout)
	es.completeBarrierLocked()
	es.mu.Unlock()
	es.kill()
}

func (es *EngineSession) abortActiveBarrier() {
	es.mu.Lock()
	if es.barrierActive {
		es.completeBarrierLocked()
	}
	es.mu.Unlock()
}

func (es *EngineSession) completeBarrierLocked() {
	es.barrierActive = false
	es.barrierStage = barrierNone
	es.barrierBuf = nil
	if es.barrierTimer != nil {
		es.barrierTimer.Stop()
		es.barrierTimer = nil
	}
	if es.barrierDone != nil {
		close(es.barrierDone)
		es.barrierDone = nil
	}
}

func matchesBarrierPrefix(line string, prefix string) bool {
	if !strings.HasPrefix(line, prefix) {
		return false
	}
	if len(line) == len(prefix) {
		return true
	}
	next := line[len(prefix)]
	return next == ' ' || next == '\t'
}

func (es *EngineSession) consumeBarrierLocked(chunk []byte) []byte {
	es.barrierBuf = append(es.barrierBuf, chunk...)
	start := 0
	for {
		idx := bytes.IndexByte(es.barrierBuf[start:], '\n')
		if idx < 0 {
			break
		}
		nlPos := start + idx
		line := strings.TrimSuffix(string(es.barrierBuf[start:nlPos]), "\r")
		start = nlPos + 1

		switch es.barrierStage {
		case barrierWaitHeader:
			if matchesBarrierPrefix(line, es.barrierHeader) || matchesBarrierPrefix(line, es.barrierErrHdr) {
				es.barrierStage = barrierWaitBlank
			}
		case barrierWaitBlank:
			if line == "" {
				var leftover []byte
				if start < len(es.barrierBuf) {
					leftover = append([]byte(nil), es.barrierBuf[start:]...)
				}
				es.completeBarrierLocked()
				return leftover
			}
		}
	}

	if start > 0 {
		rem := copy(es.barrierBuf, es.barrierBuf[start:])
		es.barrierBuf = es.barrierBuf[:rem]
	}
	if len(es.barrierBuf) > maxBarrierBufBytes {
		es.barrierBuf = es.barrierBuf[len(es.barrierBuf)-64:]
	}
	return nil
}

func (es *EngineSession) sendBarrierCommand(bid uint64) {
	payload := fmt.Sprintf("\nclear_board\n%d name\n", bid)
	es.stdinMu.Lock()
	var err error
	if es.stdinPipe != nil {
		_, err = io.WriteString(es.stdinPipe, payload)
	} else {
		err = io.ErrClosedPipe
	}
	es.stdinMu.Unlock()
	if err != nil {
		es.abortActiveBarrier()
		es.kill()
	}
}

func (es *EngineSession) writeStdin(gen uint64, p []byte) bool {
	if len(p) == 0 {
		return true
	}
	es.mu.Lock()
	if es.state != StateAttached || es.attachGen != gen {
		es.mu.Unlock()
		return false
	}
	es.mu.Unlock()

	es.stdinMu.Lock()
	defer es.stdinMu.Unlock()

	es.mu.Lock()
	ok := (es.state == StateAttached && es.attachGen == gen)
	es.mu.Unlock()
	if !ok || es.stdinPipe == nil {
		return false
	}

	written := 0
	for written < len(p) {
		n, err := es.stdinPipe.Write(p[written:])
		if err != nil {
			return false
		}
		written += n
	}
	return true
}

func (es *EngineSession) unbindSink(gen uint64, target StreamSink) {
	var toClose StreamSink
	es.mu.Lock()
	if es.attachGen == gen {
		if es.sink == target {
			toClose = es.sink
			es.sink = nil
		}
		es.kickOldSession = nil
		es.kickedCh = nil
	}
	es.mu.Unlock()
	if toClose != nil {
		_ = toClose.Close()
	}
}

func (es *EngineSession) detachWithBarrier(gen uint64, graceDur time.Duration) {
	es.mu.Lock()
	if es.attachGen != gen || es.state != StateAttached {
		es.mu.Unlock()
		return
	}
	es.attachGen++
	detachGen := es.attachGen
	oldSink := es.sink
	es.sink = nil
	es.kickOldSession = nil
	es.kickedCh = nil
	es.state = StateDetached
	es.detachedAt = time.Now()
	// R31: Freeze bootStderr snapshot on first detach so full cold-start stderr (including "GTP ready") is captured
	es.bootStderrDone = true
	if es.graceTimer != nil {
		es.graceTimer.Stop()
	}
	es.graceTimer = time.AfterFunc(graceDur, func() {
		es.onGraceTimeout(detachGen)
	})
	bid, _ := es.armBarrierLocked()
	uname := es.username
	es.mu.Unlock()

	if oldSink != nil {
		_ = oldSink.Close()
	}
	log.Printf("INFO EngineSession[%s] detached (user=%q, grace=%v, barrier=%d)", es.ID, uname, graceDur, bid)
	es.sendBarrierCommand(bid)
}

func (es *EngineSession) onGraceTimeout(expectedGen uint64) {
	es.mu.Lock()
	if es.state != StateDetached || es.attachGen != expectedGen {
		es.mu.Unlock()
		return
	}
	es.state = StateClosed
	es.graceTimer = nil
	es.mu.Unlock()

	log.Printf("INFO EngineSession[%s] grace period expired, terminating warm engine", es.ID)
	es.kill()
}

func (es *EngineSession) onPreloadTTLTimeout() {
	es.mu.Lock()
	if es.state != StatePreloaded {
		es.mu.Unlock()
		return
	}
	es.state = StateClosed
	es.preloadTTLTimer = nil
	es.mu.Unlock()

	log.Printf("INFO EngineSession[%s] preload TTL expired, terminating unclaimed engine", es.ID)
	es.kill()
}

func (es *EngineSession) kill() {
	es.mu.Lock()
	if es.graceTimer != nil {
		es.graceTimer.Stop()
		es.graceTimer = nil
	}
	if es.preloadTTLTimer != nil {
		es.preloadTTLTimer.Stop()
		es.preloadTTLTimer = nil
	}
	oldSink := es.sink
	es.sink = nil
	oldKick := es.kickOldSession
	es.kickOldSession = nil
	es.kickedCh = nil
	ecmd := es.extCmd
	es.mu.Unlock()

	if oldSink != nil {
		_ = oldSink.Close()
	}
	if oldKick != nil {
		oldKick()
	}
	if ecmd != nil {
		ecmd.MarkCancelled()
		ecmd.MarkKilledByServer()
		_ = utils.GetCmdManager().KillCommand(ecmd.ID)
	}
}

func (es *EngineSession) markClosed(runErr error) {
	es.mu.Lock()
	if es.state == StateClosed && es.doneCh == nil {
		es.mu.Unlock()
		return
	}
	es.state = StateClosed
	es.finalErr = runErr
	if es.graceTimer != nil {
		es.graceTimer.Stop()
		es.graceTimer = nil
	}
	if es.preloadTTLTimer != nil {
		es.preloadTTLTimer.Stop()
		es.preloadTTLTimer = nil
	}
	if es.barrierActive {
		es.completeBarrierLocked()
	}
	oldSink := es.sink
	es.sink = nil
	es.kickOldSession = nil
	es.kickedCh = nil
	es.mu.Unlock()

	if oldSink != nil {
		_ = oldSink.Close()
	}
	es.doneOnce.Do(func() {
		close(es.doneCh)
	})
	if es.onClosed != nil {
		es.onClosed(es)
	}
}

func (es *EngineSession) exitErr() error {
	es.mu.Lock()
	defer es.mu.Unlock()
	return es.finalErr
}
