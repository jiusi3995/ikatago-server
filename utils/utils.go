package utils

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io"
	"log"
	"math"
	"math/big"
	mrand "math/rand"
	"net/http"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	myerrors "github.com/kinfkong/ikatago-server/errors"
	"moul.io/http2curl"
)

const (
	defaultHTTPTimeout   = 20 * time.Second
	maxHTTPResponseBytes = 16 * 1024 * 1024
)

var (
	letterRunes    = []rune("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789")
	ignoreEnvProxy atomic.Bool
	fallbackRandMu sync.Mutex
	fallbackRand   = mrand.New(mrand.NewSource(time.Now().UnixNano()))
)

func SetIgnoreEnvProxy(ignore bool) {
	ignoreEnvProxy.Store(ignore)
}

func GetIgnoreEnvProxy() bool {
	return ignoreEnvProxy.Load()
}

func NewHTTPClient(timeout time.Duration) *http.Client {
	if timeout <= 0 {
		timeout = defaultHTTPTimeout
	}
	var tr *http.Transport
	if base, ok := http.DefaultTransport.(*http.Transport); ok {
		tr = base.Clone()
	} else {
		tr = &http.Transport{Proxy: http.ProxyFromEnvironment}
	}
	if ignoreEnvProxy.Load() {
		tr.Proxy = nil
	}
	return &http.Client{
		Transport: tr,
		Timeout:   timeout,
	}
}

func RandStringRunes(n int) string {
	if n <= 0 {
		return ""
	}
	b := make([]rune, n)
	maxIdx := big.NewInt(int64(len(letterRunes)))
	for i := range b {
		v, err := rand.Int(rand.Reader, maxIdx)
		if err != nil {
			fallbackRandMu.Lock()
			idx := fallbackRand.Intn(len(letterRunes))
			fallbackRandMu.Unlock()
			b[i] = letterRunes[idx]
			continue
		}
		b[i] = letterRunes[v.Int64()]
	}
	return string(b)
}

func formatCurlForError(req *http.Request) string {
	if req == nil {
		return ""
	}
	cmd, err := http2curl.GetCurlCommand(req)
	if err != nil || cmd == nil {
		return req.URL.String()
	}
	return cmd.String()
}

func doHTTPRequest(method string, reqURL string, headers map[string]string, body []byte, timeout time.Duration) (string, error) {
	httpClient := NewHTTPClient(timeout)
	var bodyReader io.Reader
	if body != nil {
		bodyReader = bytes.NewReader(body)
	}
	req, err := http.NewRequest(method, reqURL, bodyReader)
	if err != nil {
		log.Printf("ERROR invalid http request (%s %s): %v\n", method, reqURL, err)
		return "", errors.New("invalid_request")
	}
	req.Close = true
	for k, v := range headers {
		req.Header.Set(k, v)
	}

	response, err := httpClient.Do(req)
	if err != nil {
		log.Printf("ERROR error requesting with http: %s, error: %v\n", formatCurlForError(req), err)
		return "", errors.New("failed_do_request")
	}
	defer response.Body.Close()

	bodyBytes, err := io.ReadAll(io.LimitReader(response.Body, maxHTTPResponseBytes+1))
	if err != nil {
		log.Printf("ERROR error reading http response: %s, error: %v\n", formatCurlForError(req), err)
		return "", errors.New("failed_read_body")
	}
	if len(bodyBytes) > maxHTTPResponseBytes {
		log.Printf("ERROR http response exceeds %d bytes: %s\n", maxHTTPResponseBytes, reqURL)
		return "", errors.New("response_too_large")
	}

	responseBody := string(bodyBytes)
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		log.Printf("ERROR error requesting with http: %s, status code: %v, response: %s\n", formatCurlForError(req), response.StatusCode, responseBody)
		return responseBody, errors.New("invalid_status")
	}
	return responseBody, nil
}

func DoHTTPRequest(method string, url string, headers map[string]string, body []byte) (responseBody string, err error) {
	return doHTTPRequest(method, url, headers, body, defaultHTTPTimeout)
}

func DoHTTPRequestWithTimeout(method string, url string, headers map[string]string, body []byte, timeout float64) (responseBody string, err error) {
	dur := defaultHTTPTimeout
	if timeout > 0 {
		dur = time.Duration(timeout * float64(time.Second))
	}
	return doHTTPRequest(method, url, headers, body, dur)
}

func FileExists(filename string) bool {
	info, err := os.Stat(filename)
	if err != nil {
		return false
	}
	return !info.IsDir()
}

func DirectoryExists(filename string) bool {
	info, err := os.Stat(filename)
	if err != nil {
		return false
	}
	return info.IsDir()
}

func GetJSONNumber(val interface{}) (float64, error) {
	switch v := val.(type) {
	case bool:
		if v {
			return 1, nil
		}
		return 0, nil
	case json.Number:
		return v.Float64()
	case float64:
		return v, nil
	case float32:
		return float64(v), nil
	case int:
		return float64(v), nil
	case int64:
		return float64(v), nil
	case int8:
		return float64(v), nil
	case int16:
		return float64(v), nil
	case int32:
		return float64(v), nil
	case uint:
		return float64(v), nil
	case uint64:
		return float64(v), nil
	case uint8:
		return float64(v), nil
	case uint16:
		return float64(v), nil
	case uint32:
		return float64(v), nil
	case string:
		result, err := strconv.ParseFloat(v, 64)
		if err != nil {
			return 0, myerrors.CreateError(400, "invalid_val_type")
		}
		return result, nil
	case *json.Number:
		if v == nil {
			return 0, nil
		}
		return GetJSONNumber(*v)
	case *bool:
		if v != nil && *v {
			return 1, nil
		}
		return 0, nil
	case *float64:
		if v == nil {
			return 0, nil
		}
		return GetJSONNumber(*v)
	case *float32:
		if v == nil {
			return 0, nil
		}
		return GetJSONNumber(*v)
	case *int:
		if v == nil {
			return 0, nil
		}
		return GetJSONNumber(*v)
	case *int64:
		if v == nil {
			return 0, nil
		}
		return GetJSONNumber(*v)
	case *int8:
		if v == nil {
			return 0, nil
		}
		return GetJSONNumber(*v)
	case *int16:
		if v == nil {
			return 0, nil
		}
		return GetJSONNumber(*v)
	case *int32:
		if v == nil {
			return 0, nil
		}
		return GetJSONNumber(*v)
	case *uint:
		if v == nil {
			return 0, nil
		}
		return GetJSONNumber(*v)
	case *uint64:
		if v == nil {
			return 0, nil
		}
		return GetJSONNumber(*v)
	case *uint8:
		if v == nil {
			return 0, nil
		}
		return GetJSONNumber(*v)
	case *uint16:
		if v == nil {
			return 0, nil
		}
		return GetJSONNumber(*v)
	case *uint32:
		if v == nil {
			return 0, nil
		}
		return GetJSONNumber(*v)
	case *string:
		if v == nil {
			return 0, nil
		}
		return GetJSONNumber(*v)
	default:
		return 0, myerrors.CreateError(400, "invalid_val_type")
	}
}

func GetJSONIntNumber(val interface{}) (int, error) {
	f, err := GetJSONNumber(val)
	if err != nil {
		return 0, err
	}
	return int(math.Round(f)), nil
}

func GetJSONInt64Number(val interface{}) (int64, error) {
	f, err := GetJSONNumber(val)
	if err != nil {
		return 0, err
	}
	return int64(math.Round(f)), nil
}
