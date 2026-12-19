package preload

import (
	"errors"
	"io"
	"log"
	"sort"
	"sync"
	"time"

	"github.com/gliderlabs/ssh"
	"github.com/kinfkong/ikatago-server/event"
	"github.com/kinfkong/ikatago-server/utils"
)

type Service struct {
	mu       sync.Mutex
	sessions map[string]*EngineSession
}

var (
	serviceInstance *Service
	serviceMu       sync.Mutex
)

func GetService() *Service {
	serviceMu.Lock()
	defer serviceMu.Unlock()
	if serviceInstance == nil {
		serviceInstance = &Service{
			sessions: make(map[string]*EngineSession),
		}
	}
	return serviceInstance
}

func ResetForTest() {
	GetService().Shutdown()
}

func (s *Service) removeSession(es *EngineSession) {
	if es == nil {
		return
	}
	s.mu.Lock()
	if cur, ok := s.sessions[es.ID]; ok && cur == es {
		delete(s.sessions, es.ID)
	}
	s.mu.Unlock()
}

func (s *Service) Shutdown() {
	s.mu.Lock()
	all := make([]*EngineSession, 0, len(s.sessions))
	for _, es := range s.sessions {
		all = append(all, es)
	}
	s.sessions = make(map[string]*EngineSession)
	s.mu.Unlock()

	for _, es := range all {
		es.kill()
	}
	waitSessionsDone(all, 5*time.Second)
}

func waitSessionsDone(sessions []*EngineSession, timeout time.Duration) {
	if len(sessions) == 0 {
		return
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for _, es := range sessions {
		select {
		case <-es.doneCh:
		case <-timer.C:
			return
		}
	}
}

func (s *Service) PreloadCmd(args PreloadArgs) error {
	if args.Cmd == nil {
		return errors.New("preload cmd cannot be nil")
	}
	resumeCfg := LoadResumeConfig()
	ttl := resumeCfg.PreloadTTLDuration()

	s.mu.Lock()
	for _, existing := range s.sessions {
		existing.mu.Lock()
		if existing.state == StatePreloaded && existing.LaunchKey == args.LaunchKey {
			if existing.preloadTTLTimer != nil {
				existing.preloadTTLTimer.Stop()
			}
			existing.preloadTTLTimer = time.AfterFunc(ttl, existing.onPreloadTTLTimeout)
			existing.mu.Unlock()
			s.mu.Unlock()
			log.Printf("INFO PreloadCmd: refreshed existing preloaded session %s", existing.ID)
			return nil
		}
		existing.mu.Unlock()
	}
	s.mu.Unlock()

	es := newEngineSession(args.LaunchKey, args.ExclusiveDevice, args.ReadyChecker, s.removeSession)
	if err := es.start(args.Cmd, args.ExtraInfo, nil, args.ClientID, args.ExclusiveDevice); err != nil {
		return err
	}

	s.mu.Lock()
	es.mu.Lock()
	if es.state == StatePreloaded {
		es.preloadTTLTimer = time.AfterFunc(ttl, es.onPreloadTTLTimeout)
		s.sessions[es.ID] = es
	}
	es.mu.Unlock()
	s.mu.Unlock()

	log.Printf("INFO PreloadCmd: preloaded session %s (ttl=%v)", es.ID, ttl)
	return nil
}

func (s *Service) claimExistingLocked(spec SessionSpec, canResume bool) (
	es *EngineSession,
	waitBarrier chan struct{},
	oldSink StreamSink,
	oldKick func(),
	needSendBarrier uint64,
	isHotAttach bool,
) {
	if canResume {
		for _, cur := range s.sessions {
			cur.mu.Lock()
			if cur.state == StateDetached && cur.resumeKey == spec.ResumeKey {
				if cur.graceTimer != nil {
					cur.graceTimer.Stop()
					cur.graceTimer = nil
				}
				cur.state = StateAttached
				cur.attachGen++
				waitBarrier = cur.barrierDone
				cur.mu.Unlock()
				return cur, waitBarrier, nil, nil, 0, true
			}
			cur.mu.Unlock()
		}

		for _, cur := range s.sessions {
			cur.mu.Lock()
			if cur.state == StateAttached && cur.resumeKey == spec.ResumeKey {
				cur.attachGen++
				cur.bootStderrDone = true
				oldSink = cur.sink
				cur.sink = nil
				oldKick = cur.kickOldSession
				cur.kickOldSession = nil
				cur.kickedCh = nil
				bid, bCh := cur.armBarrierLocked()
				cur.mu.Unlock()
				return cur, bCh, oldSink, oldKick, bid, true
			}
			cur.mu.Unlock()
		}
	}

	for _, cur := range s.sessions {
		cur.mu.Lock()
		if cur.state == StatePreloaded && cur.LaunchKey == spec.LaunchKey {
			if cur.preloadTTLTimer != nil {
				cur.preloadTTLTimer.Stop()
				cur.preloadTTLTimer = nil
			}
			cur.state = StateAttached
			cur.username = spec.Username
			cur.resumeKey = spec.ResumeKey
			cur.attachGen++
			cur.mu.Unlock()
			return cur, nil, nil, nil, 0, true
		}
		cur.mu.Unlock()
	}

	return nil, nil, nil, nil, 0, false
}

func (s *Service) collectEvictionsLocked(spec SessionSpec, resumeCfg ResumeConfig) []*EngineSession {
	evict := make([]*EngineSession, 0)
	if spec.ExclusiveDevice {
		for id, cur := range s.sessions {
			cur.mu.Lock()
			st := cur.state
			cur.mu.Unlock()
			if st == StatePreloaded || st == StateDetached {
				evict = append(evict, cur)
				delete(s.sessions, id)
			}
		}
		return evict
	}

	detachedOthers := make([]*EngineSession, 0)
	for id, cur := range s.sessions {
		cur.mu.Lock()
		st := cur.state
		uname := cur.username
		cur.mu.Unlock()
		if st == StateDetached {
			if uname == spec.Username {
				evict = append(evict, cur)
				delete(s.sessions, id)
			} else {
				detachedOthers = append(detachedOthers, cur)
			}
		}
	}

	if resumeCfg.MaxDetachedSessions > 0 && len(detachedOthers) > resumeCfg.MaxDetachedSessions {
		sort.Slice(detachedOthers, func(i, j int) bool {
			detachedOthers[i].mu.Lock()
			ti := detachedOthers[i].detachedAt
			detachedOthers[i].mu.Unlock()
			detachedOthers[j].mu.Lock()
			tj := detachedOthers[j].detachedAt
			detachedOthers[j].mu.Unlock()
			return ti.Before(tj)
		})
		excess := len(detachedOthers) - resumeCfg.MaxDetachedSessions
		for i := 0; i < excess; i++ {
			evict = append(evict, detachedOthers[i])
			delete(s.sessions, detachedOthers[i].ID)
		}
	}
	return evict
}

func (s *Service) ExecuteSSH(sess ssh.Session, spec SessionSpec) error {
	if spec.Cmd == nil || spec.NewSink == nil {
		return errors.New("invalid session spec")
	}
	resumeCfg := LoadResumeConfig()
	canResume := resumeCfg.Enable && spec.SubCommandType == "gtp"

	s.mu.Lock()
	claimed, waitBarrier, oldSink, oldKick, barrierBid, hot := s.claimExistingLocked(spec, canResume)
	s.mu.Unlock()

	if claimed != nil {
		if oldSink != nil {
			_ = oldSink.Close()
		}
		if oldKick != nil {
			oldKick()
		}
		if barrierBid > 0 {
			claimed.sendBarrierCommand(barrierBid)
		}
		err := s.serveAttachedSession(sess, claimed, spec, canResume, resumeCfg.GraceDuration(), waitBarrier, hot)
		if !errors.Is(err, errSessionClosed) {
			return err
		}
		log.Printf("INFO EngineSession[%s] closed during re-attach, falling back to cold start", claimed.ID)
	}

	s.mu.Lock()
	toEvict := s.collectEvictionsLocked(spec, resumeCfg)
	s.mu.Unlock()
	if len(toEvict) > 0 {
		for _, es := range toEvict {
			es.kill()
		}
		waitSessionsDone(toEvict, 5*time.Second)
	}

	if !canResume {
		return runDirectFastPath(sess, spec)
	}

	es := newEngineSession(spec.LaunchKey, spec.ExclusiveDevice, spec.ReadyChecker, s.removeSession)
	es.mu.Lock()
	es.state = StateAttached
	es.username = spec.Username
	es.resumeKey = spec.ResumeKey
	es.mu.Unlock()

	uname := spec.Username
	if err := es.start(spec.Cmd, spec.ExtraInfo, &uname, spec.ClientID, false); err != nil {
		return err
	}

	s.mu.Lock()
	s.sessions[es.ID] = es
	s.mu.Unlock()

	err := s.serveAttachedSession(sess, es, spec, true, resumeCfg.GraceDuration(), nil, true)
	if errors.Is(err, errSessionClosed) {
		return es.exitErr()
	}
	return err
}

func (s *Service) serveAttachedSession(
	sess ssh.Session,
	es *EngineSession,
	spec SessionSpec,
	canResume bool,
	graceDur time.Duration,
	waitBarrier chan struct{},
	replayBootStderr bool,
) error {
	if waitBarrier != nil {
		select {
		case <-waitBarrier:
		case <-sess.Context().Done():
			if canResume {
				es.mu.Lock()
				if es.state == StateAttached && es.sink == nil {
					es.state = StateDetached
					es.detachedAt = time.Now()
					gen := es.attachGen
					if es.graceTimer != nil {
						es.graceTimer.Stop()
					}
					es.graceTimer = time.AfterFunc(graceDur, func() {
						es.onGraceTimeout(gen)
					})
				}
				es.mu.Unlock()
			}
			return nil
		case <-es.doneCh:
			return errSessionClosed
		}
	}

	sink := spec.NewSink()
	kickedCh := make(chan struct{})
	var kickOnce sync.Once
	kickFn := func() {
		kickOnce.Do(func() {
			close(kickedCh)
			_ = sess.Close()
		})
	}

	es.mu.Lock()
	if es.state == StateClosed {
		es.mu.Unlock()
		_ = sink.Close()
		return errSessionClosed
	}
	es.attachGen++
	myGen := es.attachGen
	es.state = StateAttached
	es.username = spec.Username
	es.resumeKey = spec.ResumeKey
	es.sink = sink
	es.kickOldSession = kickFn
	es.kickedCh = kickedCh
	// R31: Do NOT freeze bootStderrDone here! Cold-start KataGo prints "GTP ready" seconds after
	// Session 1 attaches; bootStderr keeps capturing up to 16 KiB until first detach or takeover.
	var bootCopy []byte
	if replayBootStderr && len(es.bootStderr) > 0 {
		bootCopy = append([]byte(nil), es.bootStderr...)
	}
	cmdID := es.ID
	es.mu.Unlock()

	uname := spec.Username
	utils.GetCmdManager().SetSessionMeta(cmdID, &uname, spec.ClientID)

	if len(bootCopy) > 0 {
		_ = sink.WriteStderr(bootCopy)
	}

	stdinEOFCh := make(chan struct{})
	go func() {
		defer close(stdinEOFCh)
		buf := make([]byte, 4096)
		for {
			n, rerr := sess.Read(buf)
			if n > 0 {
				if !es.writeStdin(myGen, buf[:n]) {
					return
				}
			}
			if rerr != nil {
				return
			}
		}
	}()

	for {
		select {
		case <-es.doneCh:
			es.unbindSink(myGen, sink)
			return es.exitErr()
		case <-kickedCh:
			return nil
		case <-sess.Context().Done():
			if canResume {
				es.detachWithBarrier(myGen, graceDur)
			} else {
				es.unbindSink(myGen, sink)
				es.kill()
			}
			return nil
		case <-stdinEOFCh:
			timer := time.NewTimer(50 * time.Millisecond)
			select {
			case <-sess.Context().Done():
				timer.Stop()
				if canResume {
					es.detachWithBarrier(myGen, graceDur)
				} else {
					es.unbindSink(myGen, sink)
					es.kill()
				}
				return nil
			case <-kickedCh:
				timer.Stop()
				return nil
			case <-es.doneCh:
				timer.Stop()
				es.unbindSink(myGen, sink)
				return es.exitErr()
			case <-timer.C:
				_ = es.writeStdin(myGen, []byte("\nquit\n"))
				stdinEOFCh = nil
			}
		}
	}
}

func runDirectFastPath(sess ssh.Session, spec SessionSpec) error {
	cmd := spec.Cmd
	readyChecker := spec.ReadyChecker
	if readyChecker != nil {
		var readyOnce sync.Once
		readyChecker.OnReady = func() {
			readyOnce.Do(func() {
				log.Printf("INFO katago is ready: Detected by checker\n")
				go event.GetService().Publish(event.EventCommandReady, cmd)
			})
		}
	}

	cmd.Stdin = sess
	stderrReader, err := cmd.StderrPipe()
	if err != nil {
		return err
	}
	stdoutReader, err := cmd.StdoutPipe()
	if err != nil {
		_ = stderrReader.Close()
		return err
	}

	sink := spec.NewSink()
	var ioWG sync.WaitGroup
	var closeOnce sync.Once
	closePipes := func() {
		closeOnce.Do(func() {
			_ = stdoutReader.Close()
			_ = stderrReader.Close()
			_ = sink.Close()
		})
	}

	uname := spec.Username
	extCmd, err := utils.GetCmdManager().PrepareCommand(utils.PrepareCommandArgs{
		ExtraInfo:       spec.ExtraInfo,
		Username:        &uname,
		Cmd:             cmd,
		ClientID:        spec.ClientID,
		CommandType:     "katago",
		ExclusiveDevice: spec.ExclusiveDevice,
		WaitIO:          ioWG.Wait,
		ClosePipes:      closePipes,
	})
	if err != nil {
		closePipes()
		return err
	}

	extCmd.OnStarted = func() {
		ioWG.Add(2)
		go func() {
			defer ioWG.Done()
			defer func() { _ = sink.Close() }()
			buffer := make([]byte, 32*1024)
			for {
				n, rerr := stdoutReader.Read(buffer)
				if n > 0 {
					chunk := buffer[:n]
					if readyChecker != nil {
						readyChecker.AppendContent("stdout", string(chunk))
					}
					if werr := sink.WriteStdout(chunk); werr != nil {
						return
					}
				}
				if rerr != nil {
					if !errors.Is(rerr, io.EOF) {
						log.Printf("ERROR failed read stdout pipe: %+v\n", rerr)
					}
					return
				}
			}
		}()

		go func() {
			defer ioWG.Done()
			buffer := make([]byte, 16*1024)
			for {
				n, rerr := stderrReader.Read(buffer)
				if n > 0 {
					chunk := buffer[:n]
					str := string(chunk)
					if readyChecker != nil {
						readyChecker.AppendContent("stderr", str)
					}
					extCmd.AppendStderr(str)
					_ = sink.WriteStderr(chunk)
				}
				if rerr != nil {
					if !errors.Is(rerr, io.EOF) {
						log.Printf("ERROR failed read stderr pipe: %+v\n", rerr)
					}
					return
				}
			}
		}()
	}

	runDone := make(chan struct{})
	var killOnce sync.Once
	go func() {
		select {
		case <-sess.Context().Done():
			killOnce.Do(func() {
				log.Printf("DETECTED client closed the connection, killing the command: %+v\n", extCmd.ID)
				extCmd.MarkCancelled()
				extCmd.MarkKilledByServer()
				_ = utils.GetCmdManager().KillCommand(extCmd.ID)
			})
		case <-runDone:
		}
	}()

	err = utils.GetCmdManager().RunCommand(extCmd)
	close(runDone)
	return err
}
