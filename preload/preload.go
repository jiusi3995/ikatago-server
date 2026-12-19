package preload

import (
	"os/exec"
	"sort"
	"strings"
	"time"

	"github.com/kinfkong/ikatago-server/config"
	"github.com/kinfkong/ikatago-server/katago"
)

type StreamSink interface {
	WriteStdout(p []byte) error
	WriteStderr(p []byte) error
	Close() error
}

type ResumeConfig struct {
	Enable              bool
	GraceSeconds        int
	MaxDetachedSessions int
	PreloadTTLSeconds   int
}

func LoadResumeConfig() ResumeConfig {
	cfg := ResumeConfig{
		Enable:              false,
		GraceSeconds:        120,
		MaxDetachedSessions: 1,
		PreloadTTLSeconds:   600,
	}
	v := config.GetConfig()
	if v == nil {
		return cfg
	}
	cfg.Enable = v.GetBool("sessionResume.enable")
	if gs := v.GetInt("sessionResume.graceSeconds"); gs > 0 {
		cfg.GraceSeconds = gs
	}
	if md := v.GetInt("sessionResume.maxDetachedSessions"); md > 0 {
		cfg.MaxDetachedSessions = md
	}
	if ttl := v.GetInt("sessionResume.preloadTTLSeconds"); ttl > 0 {
		cfg.PreloadTTLSeconds = ttl
	}
	return cfg
}

func (c ResumeConfig) GraceDuration() time.Duration {
	if c.GraceSeconds <= 0 {
		return 120 * time.Second
	}
	return time.Duration(c.GraceSeconds) * time.Second
}

func (c ResumeConfig) PreloadTTLDuration() time.Duration {
	if c.PreloadTTLSeconds <= 0 {
		return 600 * time.Second
	}
	return time.Duration(c.PreloadTTLSeconds) * time.Second
}

type PreloadArgs struct {
	Cmd             *exec.Cmd
	LaunchKey       string
	ExtraInfo       *string
	ClientID        *string
	ExclusiveDevice bool
	ReadyChecker    *katago.ReadyChecker
}

type SessionSpec struct {
	Cmd             *exec.Cmd
	SubCommandType  string
	LaunchKey       string
	ResumeKey       string
	Username        string
	ExtraInfo       *string
	ClientID        *string
	ExclusiveDevice bool
	ReadyChecker    *katago.ReadyChecker
	NewSink         func() StreamSink
}

func BuildLaunchKey(cmd *exec.Cmd, extraEnvs []string) string {
	if cmd == nil {
		return ""
	}
	var b strings.Builder
	b.WriteString(cmd.Path)
	for _, a := range cmd.Args {
		b.WriteByte(0)
		b.WriteString(a)
	}
	if len(extraEnvs) > 0 {
		sorted := append([]string(nil), extraEnvs...)
		sort.Strings(sorted)
		b.WriteByte(0)
		b.WriteString("ENV")
		for _, e := range sorted {
			b.WriteByte(0)
			b.WriteString(e)
		}
	}
	return b.String()
}

func BuildResumeKey(username string, launchKey string) string {
	return username + "\x00" + launchKey
}
