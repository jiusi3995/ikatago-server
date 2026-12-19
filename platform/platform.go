package platform

import (
	"crypto/aes"
	"crypto/cipher"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
)

type RAMUser struct {
	AccessKey    string `json:"accessKey"`
	AccessSecret string `json:"accessSecret"`
}

type OssData struct {
	User RAMUser `json:"user"`
}

type Oss struct {
	BucketEndpoint string  `json:"bucketEndpoint"`
	Bucket         string  `json:"bucket"`
	Data           OssData `json:"data"`
	EncryptedData  string  `json:"encryptedData"`
}

type Platform struct {
	Name string `json:"name"`
	Oss  Oss    `json:"oss"`
}

// pkcs7Unpad validates and removes RFC 5652 PKCS#7 padding safely without panicking
// on malformed data or wrong decryption keys (unlike github.com/mergermarket/go-pkcs7).
func pkcs7Unpad(data []byte, blockSize int) ([]byte, error) {
	if blockSize <= 0 || len(data) == 0 || len(data)%blockSize != 0 {
		return nil, errors.New("invalid pkcs7 padded length")
	}
	padLen := int(data[len(data)-1])
	if padLen == 0 || padLen > blockSize || padLen > len(data) {
		return nil, errors.New("invalid pkcs7 padding value")
	}
	for i := len(data) - padLen; i < len(data); i++ {
		if data[i] != byte(padLen) {
			return nil, errors.New("invalid pkcs7 padding bytes")
		}
	}
	return data[:len(data)-padLen], nil
}

func decrypt(encrypted string, secretKey string) (string, error) {
	padded := fmt.Sprintf("%-32v", secretKey)
	key := []byte(padded)
	cipherText, err := hex.DecodeString(encrypted)
	if err != nil {
		return "", fmt.Errorf("invalid hex ciphertext: %w", err)
	}

	block, err := aes.NewCipher(key)
	if err != nil {
		return "", err
	}

	if len(cipherText) < aes.BlockSize {
		return "", errors.New("too short")
	}

	iv := cipherText[:aes.BlockSize]
	cipherText = cipherText[aes.BlockSize:]
	if len(cipherText) == 0 || len(cipherText)%aes.BlockSize != 0 {
		return "", errors.New("cipherText is not a multiple of the block size")
	}

	mode := cipher.NewCBCDecrypter(block, iv)
	mode.CryptBlocks(cipherText, cipherText)

	unpadded, err := pkcs7Unpad(cipherText, aes.BlockSize)
	if err != nil {
		return "", fmt.Errorf("pkcs7 unpad failed: %w", err)
	}
	return string(unpadded), nil
}

func (p *Platform) Decrypt(dataEncryptKeyPrefix string) error {
	dataEncryptKey := dataEncryptKeyPrefix + "xxxxxxxx"
	decrypted, err := decrypt(p.Oss.EncryptedData, dataEncryptKey)
	if err != nil {
		return fmt.Errorf("decrypt platform data failed: %w", err)
	}
	ossData := OssData{}
	if err := json.Unmarshal([]byte(decrypted), &ossData); err != nil {
		return err
	}
	p.Oss.Data = ossData
	return nil
}
