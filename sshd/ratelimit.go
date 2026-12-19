package sshd

import (
	"log"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/gliderlabs/ssh"
	"github.com/kinfkong/ikatago-server/config"
)

const maxRateLimitEntries = 4096

type AuthRateLimitConfig struct {
	Enable         bool
	MaxFailures    int
	WindowSeconds  int
	BanSeconds     int
	ExemptLoopback bool
}

func LoadAuthRateLimitConfig() AuthRateLimitConfig {
	cfg := AuthRateLimitConfig{
		Enable:         true,
		MaxFailures:    5,
		WindowSeconds:  300,
		BanSeconds:     600,
		ExemptLoopback: true,
	}
	v := config.GetConfig()
	if v == nil {
		return cfg
	}
	if v.IsSet("server.authRateLimit.enable") {
		cfg.Enable = v.GetBool("server.authRateLimit.enable")
	}
	if v.IsSet("server.authRateLimit.exemptLoopback") {
		cfg.ExemptLoopback = v.GetBool("server.authRateLimit.exemptLoopback")
	}
	if mf := v.GetInt("server.authRateLimit.maxFailures"); mf > 0 {
		cfg.MaxFailures = mf
	}
	if ws := v.GetInt("server.authRateLimit.windowSeconds"); ws > 0 {
		cfg.WindowSeconds = ws
	}
	if bs := v.GetInt("server.authRateLimit.banSeconds"); bs > 0 {
		cfg.BanSeconds = bs
	}
	return cfg
}

type rateLimitEntry struct {
	failures              int
	firstFailAt           time.Time
	lastSeenAt            time.Time
	bannedUntil           time.Time
	lastPubKeyFailSession string
}

type AuthRateLimiter struct {
	cfg     AuthRateLimitConfig
	mu      sync.Mutex
	entries map[string]*rateLimitEntry
	nowFn   func() time.Time
}

func NewAuthRateLimiter(cfg AuthRateLimitConfig) *AuthRateLimiter {
	if cfg.MaxFailures <= 0 {
		cfg.MaxFailures = 5
	}
	if cfg.WindowSeconds <= 0 {
		cfg.WindowSeconds = 300
	}
	if cfg.BanSeconds <= 0 {
		cfg.BanSeconds = 600
	}
	return &AuthRateLimiter{
		cfg:     cfg,
		entries: make(map[string]*rateLimitEntry),
		nowFn:   time.Now,
	}
}

func extractRemoteIP(ctx ssh.Context) string {
	if ctx == nil || ctx.RemoteAddr() == nil {
		return ""
	}
	raw := strings.TrimSpace(ctx.RemoteAddr().String())
	if raw == "" {
		return ""
	}
	if host, _, err := net.SplitHostPort(raw); err == nil {
		return host
	}
	return raw
}

func isLoopbackIP(ipStr string) bool {
	ip := net.ParseIP(strings.TrimSpace(ipStr))
	if ip == nil {
		return strings.EqualFold(strings.TrimSpace(ipStr), "localhost")
	}
	return ip.IsLoopback()
}

func (rl *AuthRateLimiter) isExempt(ip string) bool {
	if rl == nil || !rl.cfg.Enable || ip == "" {
		return true
	}
	return rl.cfg.ExemptLoopback && isLoopbackIP(ip)
}

func (rl *AuthRateLimiter) IsBlocked(ip string) bool {
	if rl.isExempt(ip) {
		return false
	}
	now := rl.nowFn()
	rl.mu.Lock()
	defer rl.mu.Unlock()
	ent, ok := rl.entries[ip]
	if !ok {
		return false
	}
	if now.Before(ent.bannedUntil) {
		ent.lastSeenAt = now
		return true
	}
	return false
}

func (rl *AuthRateLimiter) RecordFailure(ip string, pubKeySessionID string) {
	if rl.isExempt(ip) {
		return
	}
	now := rl.nowFn()
	window := time.Duration(rl.cfg.WindowSeconds) * time.Second
	banDur := time.Duration(rl.cfg.BanSeconds) * time.Second

	rl.mu.Lock()
	defer rl.mu.Unlock()

	ent, ok := rl.entries[ip]
	if !ok {
		if len(rl.entries) >= maxRateLimitEntries {
			rl.evictLocked(now, window)
		}
		ent = &rateLimitEntry{}
		rl.entries[ip] = ent
	}

	if pubKeySessionID != "" && ent.lastPubKeyFailSession == pubKeySessionID {
		ent.lastSeenAt = now
		return
	}

	if ent.failures > 0 && now.Sub(ent.firstFailAt) > window {
		ent.failures = 0
	}
	if ent.failures == 0 {
		ent.firstFailAt = now
	}
	ent.failures++
	ent.lastSeenAt = now
	if pubKeySessionID != "" {
		ent.lastPubKeyFailSession = pubKeySessionID
	}
	if ent.failures >= rl.cfg.MaxFailures {
		ent.bannedUntil = now.Add(banDur)
		ent.failures = 0
		log.Printf("WARN SSH auth rate-limit triggered: banning IP %s for %v", ip, banDur)
	}
}

func (rl *AuthRateLimiter) RecordSuccess(ip string) {
	if rl == nil || !rl.cfg.Enable || ip == "" {
		return
	}
	rl.mu.Lock()
	delete(rl.entries, ip)
	rl.mu.Unlock()
}

func (rl *AuthRateLimiter) evictLocked(now time.Time, window time.Duration) {
	for ip, ent := range rl.entries {
		if now.After(ent.bannedUntil) && now.Sub(ent.lastSeenAt) > window {
			delete(rl.entries, ip)
		}
	}
	if len(rl.entries) < maxRateLimitEntries {
		return
	}
	var oldestIP string
	var oldestTime time.Time
	for ip, ent := range rl.entries {
		if oldestIP == "" || ent.lastSeenAt.Before(oldestTime) {
			oldestIP = ip
			oldestTime = ent.lastSeenAt
		}
	}
	if oldestIP != "" {
		delete(rl.entries, oldestIP)
	}
}
