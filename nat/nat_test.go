package nat

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	myconfig "github.com/kinfkong/ikatago-server/config"
	"github.com/spf13/viper"
)

func TestDirectInitWithConfigTypesAndBounds(t *testing.T) {
	validPorts := []interface{}{2223, float64(2224), "2225", int64(2226)}
	wantPorts := []int{2223, 2224, 2225, 2226}
	for i, pv := range validPorts {
		d := &Direct{}
		if err := d.InitWithConfig(map[string]interface{}{"host": "127.0.0.1", "port": pv}); err != nil {
			t.Fatalf("case %d (%T): unexpected err: %v", i, pv, err)
		}
		if err := d.RunAsync(); err != nil {
			t.Fatalf("RunAsync error: %v", err)
		}
		info, err := d.GetInfo()
		if err != nil || info.Host != "127.0.0.1" || info.Port != wantPorts[i] {
			t.Fatalf("case %d: got %+v %v", i, info, err)
		}
	}

	badConfigs := []map[string]interface{}{
		{"port": 2223},
		{"host": "", "port": 2223},
		{"host": 123, "port": 2223},
		{"host": "127.0.0.1"},
		{"host": "127.0.0.1", "port": 0},
		{"host": "127.0.0.1", "port": -5},
		{"host": "127.0.0.1", "port": 65536},
		{"host": "127.0.0.1", "port": "not-a-number"},
		{"host": "127.0.0.1", "port": []int{2223}},
	}
	for i, cfg := range badConfigs {
		d := &Direct{}
		if err := d.InitWithConfig(cfg); err == nil {
			t.Errorf("bad case %d (%+v): expected error, got nil", i, cfg)
		}
	}
}

func TestInitDirectFallbackAndGetNatProvider(t *testing.T) {
	origCfg := myconfig.GetConfig()
	defer func() {
		ResetNatProviderForTest()
		myconfig.SetConfig(origCfg)
	}()

	ResetNatProviderForTest()
	v := viper.New()
	v.Set("server.listen", "0.0.0.0:2299")
	myconfig.SetConfig(v)
	p, err := InitDirectFallback()
	if err != nil {
		t.Fatalf("InitDirectFallback failed: %v", err)
	}
	info, _ := p.GetInfo()
	if info.Host != "127.0.0.1" || info.Port != 2299 {
		t.Fatalf("expected 127.0.0.1:2299, got %+v", info)
	}

	ResetNatProviderForTest()
	v2 := viper.New()
	v2.Set("server.listen", "10.0.0.8:2300")
	myconfig.SetConfig(v2)
	p2, err := InitDirectFallback()
	if err != nil {
		t.Fatal(err)
	}
	info2, _ := p2.GetInfo()
	if info2.Host != "10.0.0.8" || info2.Port != 2300 {
		t.Fatalf("expected 10.0.0.8:2300, got %+v", info2)
	}

	ResetNatProviderForTest()
	v3 := viper.New()
	v3.SetConfigType("yaml")
	_ = v3.ReadConfig(strings.NewReader("server:\n  listen: 0.0.0.0:2223\nnats:\n  direct:\n    type: direct\n    host: example.com\n    port: 3333\n"))
	myconfig.SetConfig(v3)
	p3, err := InitDirectFallback()
	if err != nil {
		t.Fatal(err)
	}
	info3, _ := p3.GetInfo()
	if info3.Host != "example.com" || info3.Port != 3333 {
		t.Fatalf("expected example.com:3333, got %+v", info3)
	}

	for _, yamlStr := range []string{
		"use_nat: \"\"\n",
		"use_nat: missing\n",
		"use_nat: bad\nnats:\n  bad:\n    host: 1.2.3.4\n",
		"use_nat: bad\nnats:\n  bad:\n    type: unknown\n",
	} {
		ResetNatProviderForTest()
		vx := viper.New()
		vx.SetConfigType("yaml")
		_ = vx.ReadConfig(strings.NewReader(yamlStr))
		myconfig.SetConfig(vx)
		if _, err := GetNatProvider(); err == nil {
			t.Errorf("expected GetNatProvider error for %q", yamlStr)
		}
	}
}

func TestFRPSanitizationExternalEnvIdempotentInitAndIPv6(t *testing.T) {
	origAddr, hadAddr := os.LookupEnv("KNAT_SERVER_ADDR")
	origPort, hadPort := os.LookupEnv("KNAT_SERVER_PORT")
	origTok, hadTok := os.LookupEnv("KNAT_SERVER_TOKEN")
	defer func() {
		restore := func(k, v string, ok bool) {
			if ok {
				_ = os.Setenv(k, v)
			} else {
				_ = os.Unsetenv(k)
			}
		}
		restore("KNAT_SERVER_ADDR", origAddr, hadAddr)
		restore("KNAT_SERVER_PORT", origPort, hadPort)
		restore("KNAT_SERVER_TOKEN", origTok, hadTok)
	}()

	_ = os.Unsetenv("KNAT_SERVER_ADDR")
	if HasRealExternalFRPConfig() {
		t.Fatal("empty KNAT_SERVER_ADDR should not report external FRP config")
	}
	_ = os.Setenv("KNAT_SERVER_ADDR", "xx.xx.xx.xx")
	if HasRealExternalFRPConfig() {
		t.Fatal("sanitized placeholder xx.xx.xx.xx must not report external FRP config")
	}
	_ = os.Setenv("KNAT_SERVER_ADDR", "198.51.100.10")
	if !HasRealExternalFRPConfig() {
		t.Fatal("real KNAT_SERVER_ADDR should report external FRP config")
	}

	f := &FRP{}
	if err := f.InitWithConfig(map[string]interface{}{}); err == nil {
		t.Fatal("expected error for missing config_file")
	}
	if err := f.InitWithConfig(map[string]interface{}{"config_file": 12345}); err == nil {
		t.Fatal("expected error for non-string config_file")
	}
	if err := f.InitWithConfig(map[string]interface{}{"config_file": "/nonexistent/frpc.ini"}); err == nil {
		t.Fatal("expected error for missing file")
	}

	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "frpc.txt")
	_ = os.WriteFile(cfgPath, []byte("[common]\nserver_addr = 127.0.0.1\nserver_port = 7000\n"), 0644)

	f1 := &FRP{}
	if err := f1.InitWithConfig(map[string]interface{}{"config_file": cfgPath}); err != nil {
		t.Fatalf("1st InitWithConfig failed: %v", err)
	}
	f2 := &FRP{}
	if err := f2.InitWithConfig(map[string]interface{}{"config_file": cfgPath}); err != nil {
		t.Fatalf("2nd InitWithConfig failed: %v", err)
	}
	if err := f1.Close(); err != nil {
		t.Fatalf("1st Close failed: %v", err)
	}
	if err := f1.Close(); err != nil {
		t.Fatalf("idempotent 2nd Close failed: %v", err)
	}

	origServerAddr := serverAddr
	defer func() { serverAddr = origServerAddr }()
	serverAddr = "[::1]:7000"
	cfg, err := parseClientCommonCfgFromCmd()
	if err != nil || cfg.ServerAddr != "::1" || cfg.ServerPort != 7000 {
		t.Fatalf("IPv6 parseClientCommonCfgFromCmd failed: %+v %v", cfg, err)
	}
}
