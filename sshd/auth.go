package sshd

import (
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"fmt"
	"log"
	"os"
	"strings"
	"sync"

	"github.com/gliderlabs/ssh"
	"github.com/kinfkong/ikatago-server/config"
	"golang.org/x/crypto/bcrypt"
)

var (
	dummyBcryptOnce sync.Once
	dummyBcryptHash []byte
)

func getDummyBcryptHash() []byte {
	dummyBcryptOnce.Do(func() {
		h, err := bcrypt.GenerateFromPassword([]byte("ikatago-dummy-timing-guard"), bcrypt.DefaultCost)
		if err == nil {
			dummyBcryptHash = h
		}
	})
	return dummyBcryptHash
}

func isBcryptHash(s string) bool {
	if len(s) != 60 {
		return false
	}
	return strings.HasPrefix(s, "$2a$") || strings.HasPrefix(s, "$2b$") || strings.HasPrefix(s, "$2y$")
}

func HashPasswordBcrypt(password string) (string, error) {
	if len(password) == 0 {
		return "", errors.New("password cannot be empty")
	}
	if len(password) > 72 {
		return "", errors.New("password exceeds bcrypt 72-byte limit")
	}
	h, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.DefaultCost)
	if err != nil {
		return "", err
	}
	return string(h), nil
}

func constantTimePlainEqual(stored string, candidate string) bool {
	h1 := sha256.Sum256([]byte(stored))
	h2 := sha256.Sum256([]byte(candidate))
	return subtle.ConstantTimeCompare(h1[:], h2[:]) == 1
}

func verifyStoredPassword(stored string, candidate string) bool {
	if isBcryptHash(stored) {
		return bcrypt.CompareHashAndPassword([]byte(stored), []byte(candidate)) == nil
	}
	return constantTimePlainEqual(stored, candidate)
}

func authenticatePassword(users []UserInfo, hasAnyBcrypt bool, username string, password string) bool {
	for _, u := range users {
		if u.Username == username {
			return verifyStoredPassword(u.Password, password)
		}
	}
	if hasAnyBcrypt {
		if h := getDummyBcryptHash(); len(h) > 0 {
			_ = bcrypt.CompareHashAndPassword(h, []byte(password))
		}
	} else {
		_ = constantTimePlainEqual("ikatago-dummy-user-guard", password)
	}
	return false
}

func parseAuthorizedKeysText(raw string) []ssh.PublicKey {
	keys := make([]ssh.PublicKey, 0)
	for _, line := range strings.Split(raw, "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		pubKey, _, _, _, err := ssh.ParseAuthorizedKey([]byte(trimmed))
		if err != nil {
			log.Printf("WARN skipping invalid authorized_keys line: %v", err)
			continue
		}
		keys = append(keys, pubKey)
	}
	return keys
}

func loadAuthorizedKeysFromConfig() ([]ssh.PublicKey, error) {
	if config.GetConfig() == nil {
		return nil, nil
	}
	keys := make([]ssh.PublicKey, 0)
	if inline := strings.TrimSpace(config.GetConfig().GetString("auth.publicKey")); inline != "" {
		keys = append(keys, parseAuthorizedKeysText(inline)...)
	}
	if keyFile := strings.TrimSpace(config.GetConfig().GetString("auth.publicKeyFile")); keyFile != "" {
		data, err := os.ReadFile(keyFile)
		if err != nil {
			return nil, fmt.Errorf("failed to read auth.publicKeyFile %q: %w", keyFile, err)
		}
		keys = append(keys, parseAuthorizedKeysText(string(data))...)
	}
	return keys, nil
}
