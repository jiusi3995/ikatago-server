package config

import (
	"strings"
	"testing"

	"github.com/spf13/viper"
)

func TestGetServerListenAddrAndPortIPv6AndBounds(t *testing.T) {
	orig := GetConfig()
	defer SetConfig(orig)

	SetConfig(nil)
	if addr := GetServerListenAddr(); addr != "0.0.0.0:2223" {
		t.Fatalf("expected default addr 0.0.0.0:2223, got %q", addr)
	}
	if port, err := GetServerListenPort(); err != nil || port != 2223 {
		t.Fatalf("expected default port 2223, got %d (%v)", port, err)
	}

	validCases := []struct {
		addr string
		port int
	}{
		{"0.0.0.0:2223", 2223},
		{"127.0.0.1:2224", 2224},
		{"[::1]:2225", 2225},
		{"[::]:65535", 65535},
	}
	for _, tc := range validCases {
		v := viper.New()
		v.Set("server.listen", tc.addr)
		SetConfig(v)
		gotPort, err := GetServerListenPort()
		if err != nil || gotPort != tc.port {
			t.Errorf("listen=%q: got (%d, %v), want (%d, nil)", tc.addr, gotPort, err, tc.port)
		}
	}

	for _, bad := range []string{"invalid", "0.0.0.0:0", "0.0.0.0:65536", "0.0.0.0:-1", "0.0.0.0:abc", "::1:2223"} {
		v := viper.New()
		v.Set("server.listen", bad)
		SetConfig(v)
		if port, err := GetServerListenPort(); err == nil {
			t.Errorf("listen=%q: expected error, got port=%d", bad, port)
		}
	}
}

func TestGetUseGPUsPrecedence(t *testing.T) {
	orig := GetConfig()
	defer SetConfig(orig)

	SetConfig(nil)
	if g := GetUseGPUs(); g != "" {
		t.Fatalf("expected empty for nil config, got %q", g)
	}

	v1 := viper.New()
	v1.SetConfigType("yaml")
	_ = v1.ReadConfig(strings.NewReader("server:\n  useGPUs: \"0,1\"\n"))
	SetConfig(v1)
	if g := GetUseGPUs(); g != "0,1" {
		t.Fatalf("expected fallback server.useGPUs='0,1', got %q", g)
	}

	v2 := viper.New()
	v2.SetConfigType("yaml")
	_ = v2.ReadConfig(strings.NewReader("useGPUs: \"2\"\nserver:\n  useGPUs: \"0,1\"\n"))
	SetConfig(v2)
	if g := GetUseGPUs(); g != "2" {
		t.Fatalf("expected top-level useGPUs='2', got %q", g)
	}
}
