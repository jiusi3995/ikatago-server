package sshd

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/kinfkong/ikatago-server/config"
	"github.com/kinfkong/ikatago-server/katago"
	"github.com/spf13/viper"
)

func TestCreateRunKatagoCmdTrustedEnvsPrecedence(t *testing.T) {
	katago.ResetManagersForTest()
	origCfg := config.GetConfig()
	defer func() {
		katago.ResetManagersForTest()
		config.SetConfig(origCfg)
	}()

	dir := t.TempDir()
	bin := filepath.Join(dir, "katago")
	w := filepath.Join(dir, "w.bin.gz")
	c := filepath.Join(dir, "c.cfg")
	_ = os.WriteFile(bin, []byte("#!/bin/sh\n"), 0755)
	_ = os.WriteFile(w, []byte("w"), 0644)
	_ = os.WriteFile(c, []byte("numSearchThreads = 8\n"), 0644)

	v := viper.New()
	v.SetConfigType("yaml")
	_ = v.ReadConfig(strings.NewReader(`
server:
  listen: 127.0.0.1:0
  useGPUs: "0"
katago:
  bins:
    - name: katago
      path: ` + bin + `
      backend: cuda
  weights:
    - name: default
      path: ` + w + `
  configs:
    - name: default_gtp
      path: ` + c + `
  runEnvs:
    - RUN_ENV_WINS=from_server
  defaultBinName: katago
  defaultWeightName: default
  defaultConfigName: default_gtp
  customConfigDir: ` + dir + `
`))
	config.SetConfig(v)

	_, cmd, err := CreateRunKatagoCmd("preload", nil, []string{
		"TRUSTED_PRELOAD_TAG=yes",
		"RUN_ENV_WINS=from_trusted",
		"CUDA_VISIBLE_DEVICES=9",
	})
	if err != nil {
		t.Fatalf("CreateRunKatagoCmd failed: %v", err)
	}

	envMap := make(map[string]string)
	for _, item := range cmd.Env {
		if k, val, ok := strings.Cut(item, "="); ok {
			envMap[k] = val
		}
	}
	if envMap["TRUSTED_PRELOAD_TAG"] != "yes" {
		t.Fatalf("expected TRUSTED_PRELOAD_TAG=yes, got %q", envMap["TRUSTED_PRELOAD_TAG"])
	}
	if envMap["RUN_ENV_WINS"] != "from_server" {
		t.Fatalf("server RunEnvs must take precedence over trustedEnvs, got %q", envMap["RUN_ENV_WINS"])
	}
	if envMap["CUDA_VISIBLE_DEVICES"] != "0" {
		t.Fatalf("GPU isolation ExtraEnvs must take precedence, got %q", envMap["CUDA_VISIBLE_DEVICES"])
	}
}
