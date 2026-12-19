package sshd

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/gliderlabs/ssh"
	"github.com/kinfkong/ikatago-server/config"
	"github.com/kinfkong/ikatago-server/katago"
	"github.com/kinfkong/ikatago-server/preload"
)

var validUsernameRegex = regexp.MustCompile(`^[0-9a-zA-Z_\-]+$`)

type UserInfo struct {
	Username string `json:"username"`
	Password string `json:"password"`
}

type SSHCommandHandlerResult struct {
	ClientID    *string
	ExtraInfo   *string
	SessionSpec *preload.SessionSpec
}

var Users []UserInfo

type SSHCommandHandler func(ssh.Session, ...string) (*SSHCommandHandlerResult, error)

var Handlers map[string]SSHCommandHandler = make(map[string]SSHCommandHandler)

var (
	sshdMu     sync.Mutex
	sshServer  *ssh.Server
	sshLn      net.Listener
	listenAddr string
)

func RegisterCommandHandler(commandName string, handler SSHCommandHandler) {
	Handlers[commandName] = handler
}

func readUsers(filename string) ([]UserInfo, error) {
	if config.GetConfig() != nil && config.GetConfig().GetBool("clusterModeEnabled") {
		log.Println("LOCAL USER is ignored because it is in cluster mode")
		return make([]UserInfo, 0), nil
	}
	if strings.TrimSpace(filename) == "" {
		return make([]UserInfo, 0), nil
	}
	file, err := os.Open(filename)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	scanner := bufio.NewScanner(file)
	result := make([]UserInfo, 0)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if len(line) == 0 || strings.HasPrefix(line, "#") {
			continue
		}
		items := strings.SplitN(line, ":", 2)
		if len(items) != 2 || items[0] == "" {
			log.Printf("WARN: cannot read user line\n")
			continue
		}
		if !validUsernameRegex.MatchString(items[0]) {
			log.Printf("WARN: invalid user name (only digits, letters, _ and - allowed): %s\n", items[0])
			continue
		}
		result = append(result, UserInfo{
			Username: items[0],
			Password: items[1],
		})
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	return result, nil
}

func GetBoundAddr() string {
	sshdMu.Lock()
	defer sshdMu.Unlock()
	return listenAddr
}

func Shutdown() error {
	sshdMu.Lock()
	srv := sshServer
	ln := sshLn
	sshServer = nil
	sshLn = nil
	listenAddr = ""
	sshdMu.Unlock()

	if srv != nil {
		return srv.Close()
	}
	if ln != nil {
		return ln.Close()
	}
	return nil
}

func handleSSHSession(s ssh.Session) {
	exitCode := 0
	defer func() {
		_ = s.Exit(exitCode)
	}()

	cmds := s.Command()
	if len(cmds) == 0 {
		_, _ = io.WriteString(s, "No command found.\n")
		exitCode = 1
		return
	}
	cmdName := cmds[0]
	handler, ok := Handlers[cmdName]
	if !ok {
		_, _ = io.WriteString(s, fmt.Sprintf("command [%s] is not supported.\n", cmds[0]))
		exitCode = 1
		return
	}
	log.Printf("INFO user[%s] executing cmd: %+v\n", s.User(), cmds)

	handlerResult, err := handler(s, cmds[1:]...)
	if err != nil {
		_, _ = io.WriteString(s, fmt.Sprintf("Something error happens...\nerr:%+v\n", err))
		exitCode = 1
		log.Printf("INFO user [%s] session done\n", s.User())
		return
	}

	if handlerResult == nil || handlerResult.SessionSpec == nil {
		log.Printf("INFO user [%s] session done\n", s.User())
		return
	}

	sessCtx, sessCancel := context.WithCancel(context.Background())
	defer sessCancel()

	if cmdName == "run-katago" {
		if plErr := katago.ChangePowerLimit(); plErr != nil {
			fmt.Printf("WARNING: failed to change to power limit: %+v", plErr)
		}
		go func(ctx context.Context) {
			delays := []time.Duration{10 * time.Second, 20 * time.Second, 60 * time.Second}
			for _, d := range delays {
				timer := time.NewTimer(d)
				select {
				case <-ctx.Done():
					timer.Stop()
					return
				case <-timer.C:
					_ = katago.ChangePowerLimit()
				}
			}
		}(sessCtx)
	}

	if err := preload.GetService().ExecuteSSH(s, *handlerResult.SessionSpec); err != nil {
		log.Printf("run cmd done with error: %+v\n", err)
		exitCode = 1
	}
	log.Printf("INFO user [%s] session done\n", s.User())
}

func RunAsync() error {
	usersFile := ""
	hostKeyFile := ""
	if config.GetConfig() != nil {
		usersFile = config.GetConfig().GetString("users.file")
		hostKeyFile = config.GetConfig().GetString("server.hostKeyFile")
	}
	users, err := readUsers(usersFile)
	if err != nil {
		return fmt.Errorf("failed to read users file %q: %w", usersFile, err)
	}
	Users = users

	pubKeys, err := loadAuthorizedKeysFromConfig()
	if err != nil {
		return err
	}

	if len(users) == 0 && len(pubKeys) == 0 {
		log.Printf("WARN: no local users loaded and no auth.publicKey/publicKeyFile configured; all SSH logins will be rejected")
	}

	usersSnapshot := make([]UserInfo, len(users))
	copy(usersSnapshot, users)
	hasAnyBcrypt := false
	for _, u := range usersSnapshot {
		if isBcryptHash(u.Password) {
			hasAnyBcrypt = true
			break
		}
	}
	pubKeysSnapshot := make([]ssh.PublicKey, len(pubKeys))
	copy(pubKeysSnapshot, pubKeys)

	rateLimiter := NewAuthRateLimiter(LoadAuthRateLimitConfig())

	var hostKeySigner ssh.Signer
	if strings.TrimSpace(hostKeyFile) != "" {
		signer, hkErr := LoadOrGenerateHostKey(hostKeyFile)
		if hkErr != nil {
			return hkErr
		}
		hostKeySigner = signer
	}

	addr := config.GetServerListenAddr()
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("failed to listen sshd on %s: %w", addr, err)
	}

	srv := &ssh.Server{
		Addr:    ln.Addr().String(),
		Handler: handleSSHSession,
		PasswordHandler: func(ctx ssh.Context, password string) bool {
			ip := extractRemoteIP(ctx)
			if rateLimiter.IsBlocked(ip) {
				log.Printf("WARN rejected SSH password auth from rate-limited IP %s (user=%q)", ip, ctx.User())
				return false
			}
			if authenticatePassword(usersSnapshot, hasAnyBcrypt, ctx.User(), password) {
				rateLimiter.RecordSuccess(ip)
				return true
			}
			rateLimiter.RecordFailure(ip, "")
			log.Printf("WARN failed SSH password auth from IP %s (user=%q)", ip, ctx.User())
			return false
		},
		PublicKeyHandler: func(ctx ssh.Context, key ssh.PublicKey) bool {
			ip := extractRemoteIP(ctx)
			if rateLimiter.IsBlocked(ip) {
				log.Printf("WARN rejected SSH pubkey auth from rate-limited IP %s (user=%q)", ip, ctx.User())
				return false
			}
			if !validUsernameRegex.MatchString(ctx.User()) {
				log.Printf("WARN: rejected public key auth for invalid username: %q", ctx.User())
				return false
			}
			if len(pubKeysSnapshot) == 0 {
				return false
			}
			for _, allowed := range pubKeysSnapshot {
				if ssh.KeysEqual(allowed, key) {
					rateLimiter.RecordSuccess(ip)
					return true
				}
			}
			if len(usersSnapshot) == 0 {
				rateLimiter.RecordFailure(ip, ctx.SessionID())
			}
			return false
		},
	}

	if hostKeySigner != nil {
		srv.AddHostKey(hostKeySigner)
	}

	sshdMu.Lock()
	sshServer = srv
	sshLn = ln
	listenAddr = ln.Addr().String()
	sshdMu.Unlock()

	go func() {
		if err := srv.Serve(ln); err != nil && !errors.Is(err, ssh.ErrServerClosed) {
			log.Printf("ERROR sshd serve stopped: %v", err)
		}
	}()
	return nil
}
