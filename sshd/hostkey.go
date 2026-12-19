package sshd

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/pem"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"

	gossh "golang.org/x/crypto/ssh"
)

func LoadOrGenerateHostKey(keyPath string) (gossh.Signer, error) {
	cleanPath := strings.TrimSpace(keyPath)
	if cleanPath == "" {
		return nil, nil
	}

	existingBytes, err := os.ReadFile(cleanPath)
	if err == nil {
		signer, parseErr := gossh.ParsePrivateKey(existingBytes)
		if parseErr != nil {
			return nil, fmt.Errorf("failed to parse host key %q: %w", cleanPath, parseErr)
		}
		log.Printf("INFO loaded SSH host key from %s (fingerprint: %s)", cleanPath, gossh.FingerprintSHA256(signer.PublicKey()))
		return signer, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("failed to read host key %q: %w", cleanPath, err)
	}

	dir := filepath.Dir(cleanPath)
	if mkErr := os.MkdirAll(dir, 0755); mkErr != nil {
		return nil, fmt.Errorf("failed to create host key dir %q: %w", dir, mkErr)
	}

	_, priv, genErr := ed25519.GenerateKey(rand.Reader)
	if genErr != nil {
		return nil, fmt.Errorf("failed to generate ed25519 host key: %w", genErr)
	}
	pemBlock, marshalErr := gossh.MarshalPrivateKey(priv, "ikatago-server")
	if marshalErr != nil {
		return nil, fmt.Errorf("failed to marshal ed25519 host key: %w", marshalErr)
	}
	pemBytes := pem.EncodeToMemory(pemBlock)

	tmpFile, tmpErr := os.CreateTemp(dir, ".hostkey-*.tmp")
	if tmpErr != nil {
		return nil, fmt.Errorf("failed to create temp host key file: %w", tmpErr)
	}
	tmpName := tmpFile.Name()
	cleanupTmp := func() {
		_ = tmpFile.Close()
		_ = os.Remove(tmpName)
	}

	if _, wErr := tmpFile.Write(pemBytes); wErr != nil {
		cleanupTmp()
		return nil, fmt.Errorf("failed to write temp host key: %w", wErr)
	}
	if sErr := tmpFile.Sync(); sErr != nil {
		cleanupTmp()
		return nil, fmt.Errorf("failed to sync temp host key: %w", sErr)
	}
	if cErr := tmpFile.Close(); cErr != nil {
		_ = os.Remove(tmpName)
		return nil, fmt.Errorf("failed to close temp host key: %w", cErr)
	}
	_ = os.Chmod(tmpName, 0600)

	if rErr := os.Rename(tmpName, cleanPath); rErr != nil {
		_ = os.Remove(tmpName)
		if b2, readErr2 := os.ReadFile(cleanPath); readErr2 == nil {
			if signer2, parseErr2 := gossh.ParsePrivateKey(b2); parseErr2 == nil {
				log.Printf("INFO loaded SSH host key from %s (fingerprint: %s)", cleanPath, gossh.FingerprintSHA256(signer2.PublicKey()))
				return signer2, nil
			}
		}
		return nil, fmt.Errorf("failed to save host key %q: %w", cleanPath, rErr)
	}

	signer, parseErr := gossh.ParsePrivateKey(pemBytes)
	if parseErr != nil {
		return nil, fmt.Errorf("failed to parse generated host key: %w", parseErr)
	}
	log.Printf("INFO generated persistent Ed25519 SSH host key at %s (fingerprint: %s)", cleanPath, gossh.FingerprintSHA256(signer.PublicKey()))
	return signer, nil
}
