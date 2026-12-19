package platform

import (
	"crypto/aes"
	"crypto/cipher"
	"encoding/hex"
	"fmt"
	"testing"

	"github.com/mergermarket/go-pkcs7"
)

func encryptForTest(t *testing.T, plain string, secretKey string) string {
	t.Helper()
	paddedKey := []byte(fmt.Sprintf("%-32v", secretKey))
	block, err := aes.NewCipher(paddedKey)
	if err != nil {
		t.Fatal(err)
	}
	paddedPlain, err := pkcs7.Pad([]byte(plain), aes.BlockSize)
	if err != nil {
		t.Fatal(err)
	}
	iv := []byte("0123456789abcdef")
	ct := make([]byte, len(paddedPlain))
	cipher.NewCBCEncrypter(block, iv).CryptBlocks(ct, paddedPlain)
	return hex.EncodeToString(append(iv, ct...))
}

func TestPlatformDecryptSuccessAndErrorGuards(t *testing.T) {
	prefix := "testprefix"
	fullKey := prefix + "xxxxxxxx" // matches sanitized contract in platform.go
	payload := `{"user":{"accessKey":"AK_DEMO","accessSecret":"SK_DEMO"}}`

	p := &Platform{
		Name: "all",
		Oss: Oss{
			EncryptedData: encryptForTest(t, payload, fullKey),
		},
	}
	if err := p.Decrypt(prefix); err != nil {
		t.Fatalf("expected Decrypt success, got: %v", err)
	}
	if p.Oss.Data.User.AccessKey != "AK_DEMO" || p.Oss.Data.User.AccessSecret != "SK_DEMO" {
		t.Fatalf("unexpected decrypted user: %+v", p.Oss.Data.User)
	}

	// Wrong key -> random trailing byte (> len(data)) used to panic in go-pkcs7.Unpad (makeslice out of range).
	// Must return a clean error and NEVER panic.
	pWrongKey := &Platform{Oss: Oss{EncryptedData: encryptForTest(t, payload, "otherkeyxxxxxxxx")}}
	if err := pWrongKey.Decrypt(prefix); err == nil {
		t.Fatal("expected error with wrong decrypt key")
	}

	// Direct pkcs7Unpad edge cases: zero pad, > blockSize, > len(data), inconsistent pad bytes
	for _, badPad := range [][]byte{
		{},
		make([]byte, 16), // last byte = 0
		{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 0xff},   // padLen=255 > len(data)
		{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 0x01, 0x02}, // mismatched penultimate pad byte
	} {
		if _, err := pkcs7Unpad(badPad, aes.BlockSize); err == nil {
			t.Errorf("expected pkcs7Unpad error for %x", badPad)
		}
	}

	badCases := []struct {
		name string
		enc  string
	}{
		{"invalid_hex", "zzzzzz"},
		{"too_short", hex.EncodeToString([]byte("short"))},
		{"iv_only", hex.EncodeToString([]byte("0123456789abcdef"))},
		{"non_block_multiple", hex.EncodeToString([]byte("0123456789abcdef123"))},
		{"invalid_json", encryptForTest(t, "{broken-json", fullKey)},
	}
	for _, tc := range badCases {
		px := &Platform{Oss: Oss{EncryptedData: tc.enc}}
		if err := px.Decrypt(prefix); err == nil {
			t.Errorf("%s: expected error, got nil", tc.name)
		}
	}
}
