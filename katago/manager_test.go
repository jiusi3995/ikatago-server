package katago

import (
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/kinfkong/ikatago-server/config"
	"github.com/spf13/viper"
)

func TestValidateCustomConfigName(t *testing.T) {
	if got, err := ValidateCustomConfigName("My Config.CFG"); err != nil || got != "My Config.CFG" {
		t.Fatalf("expected valid .CFG, got %q %v", got, err)
	}
	for _, bad := range []string{"", ".", "..", "../evil.cfg", "../../etc/passwd", "a/b.cfg", `a\b.cfg`, "evil.sh"} {
		if _, err := ValidateCustomConfigName(bad); err == nil {
			t.Errorf("expected error for %q", bad)
		}
	}
}

func TestModifyConfigFileEOFCRLFCommentsComputedAndAtomic(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join(dir, "base.cfg")
	content := "numSearchThreads = 64 # base threads\r\n" +
		"logFile = /tmp/leak.log\r\n" +
		"nnMaxBatchSize = 16\r\n" +
		"nnMaxBatchSize = 32\r\n" +
		"# trailing comment without newline"
	if err := os.WriteFile(src, []byte(content), 0644); err != nil {
		t.Fatal(err)
	}

	dest := filepath.Join(dir, "auto-gen", "out.cfg")
	overrides := map[string]string{
		"logAllGTPCommunication": "false",
		"nnMaxBatchSize":         "24",
	}
	computes := map[string]string{
		"bigPower": "nextPowerOfTwo(1000000)",
		"halfT":    "toInt(toFloat(numSearchThreads) / 2)",
		"quadT":    "toInt(toFloat(halfT) * 4)",
	}
	err := ModifyConfigFile(
		src,
		dest,
		[]string{"(?i)^logFile$"},
		overrides,
		computes,
		[]string{"logAllGTPCommunication"},
	)
	if err != nil {
		t.Fatalf("ModifyConfigFile failed: %v", err)
	}

	outBytes, err := os.ReadFile(dest)
	if err != nil {
		t.Fatal(err)
	}
	out := string(outBytes)

	if strings.Contains(out, "\r") {
		t.Fatalf("CRLF not stripped")
	}
	if strings.Contains(out, "logFile = /tmp/leak.log") {
		t.Fatalf("logFile was not stripped")
	}
	if !strings.Contains(out, "logAllGTPCommunication = false\n") {
		t.Fatalf("logAllGTPCommunication was not protected")
	}
	if strings.Count(out, "\nnnMaxBatchSize = ") != 1 || !strings.Contains(out, "\nnnMaxBatchSize = 24\n") {
		t.Fatalf("overridden duplicate key not collapsed cleanly:\n%s", out)
	}
	if !strings.Contains(out, "bigPower = 1048576\n") {
		t.Fatalf("expected non-scientific int64 1048576:\n%s", out)
	}
	if !strings.Contains(out, "halfT = 32\n") || !strings.Contains(out, "quadT = 128\n") {
		t.Fatalf("multi-hop @computed_ evaluation failed:\n%s", out)
	}
	if strings.Contains(out, "# trailing comment without newlinebigPower") || strings.Contains(out, "# trailing comment without newlinelogAllGTPCommunication") {
		t.Fatalf("appended key glued onto trailing comment without newline:\n%s", out)
	}

	src2 := filepath.Join(dir, "eof.cfg")
	if err := os.WriteFile(src2, []byte("rules = chinese\nnumSearchThreads = 48"), 0644); err != nil {
		t.Fatal(err)
	}
	dest2 := filepath.Join(dir, "auto-gen", "eof_out.cfg")
	if err := ModifyConfigFile(src2, dest2, nil, map[string]string{"logAllGTPCommunication": "false"}, nil, nil); err != nil {
		t.Fatal(err)
	}
	out2Bytes, _ := os.ReadFile(dest2)
	if !strings.Contains(string(out2Bytes), "numSearchThreads = 48\n") {
		t.Fatalf("EOF line without newline was dropped:\n%s", string(out2Bytes))
	}
}

func TestGPUSchedulingHumanSLSandboxAndRaceSafety(t *testing.T) {
	ResetManagersForTest()
	defer ResetManagersForTest()

	dir := t.TempDir()
	binFile := filepath.Join(dir, "katago")
	weightDir := filepath.Join(dir, "weights")
	humanDir := filepath.Join(dir, "human_weights")
	cfgDir := filepath.Join(dir, "configs")
	customDir := filepath.Join(dir, "user-data")
	for _, d := range []string{weightDir, humanDir, cfgDir, customDir} {
		_ = os.MkdirAll(d, 0755)
	}
	_ = os.WriteFile(binFile, []byte("#!/bin/sh\n"), 0755)
	mainW := filepath.Join(weightDir, "main.bin.gz")
	humanW := filepath.Join(humanDir, "humanv0.bin.gz")
	_ = os.WriteFile(mainW, []byte("w"), 0644)
	_ = os.WriteFile(humanW, []byte("h"), 0644)

	cfgPath := filepath.Join(cfgDir, "default_gtp.cfg")
	_ = os.WriteFile(cfgPath, []byte("numSearchThreads = 56\nnumNNServerThreadsPerModel = 2\n"), 0644)

	yamlCfg := `
server:
  listen: 127.0.0.1:0
  useGPUs: "0,1,"
katago:
  bins:
    - name: cuda_bin
      path: ` + binFile + `
      backend: cuda
      nnServerThreadsPerGPU: 2
    - name: single_cuda
      path: ` + binFile + `
      backend: cuda
      useGPUs: "0"
    - name: tpu_bin
      path: ` + binFile + `
      backend: pjrt
      useGPUs: "0"
      exclusiveDevice: true
  weights:
    - name: default
      path: ` + mainW + `
  humanWeights:
    - name: humanv0
      path: ` + humanW + `
  enableWeightsDetectionInDir: ` + weightDir + `
  enableHumanWeightsDetectionInDir: ` + humanDir + `
  configs:
    - name: default_gtp
      path: ` + cfgPath + `
    - name: human8d
      path: ` + cfgPath + `
      humanWeightName: humanv0
      maxGPUs: 1
      nnServerThreadsPerGPU: 1
  defaultBinName: cuda_bin
  defaultWeightName: default
  defaultConfigName: default_gtp
  customConfigDir: ` + customDir + `
`
	v := viper.New()
	v.SetConfigType("yaml")
	if err := v.ReadConfig(strings.NewReader(yamlCfg)); err != nil {
		t.Fatal(err)
	}
	config.SetConfig(v)

	user := "alice"

	parsed, err := ParseRunKatagoCmd(&user,
		"--name", "cuda_bin",
		"--force-node", "node-1",
		"--token", "tok-1",
		"--", "gtp",
		"-config", "/etc/passwd",
		"--model=/etc/shadow",
		"-human-model", "/etc/hosts",
		"-override-config=logFile=/tmp/x,openclGpuToUse=1,humanSLProfile=rank_5k",
	)
	if err != nil {
		t.Fatalf("ParseRunKatagoCmd failed: %v", err)
	}
	cmd, err := GetManager(nil).RunParsed(parsed)
	if err != nil {
		t.Fatal(err)
	}
	joinedArgs := strings.Join(cmd.Args, " ")
	for _, forbidden := range []string{"/etc/passwd", "/etc/shadow", "/etc/hosts", "logFile=", "openclGpuToUse="} {
		if strings.Contains(joinedArgs, forbidden) {
			t.Fatalf("security bypass leaked %q into args: %s", forbidden, joinedArgs)
		}
	}
	if !strings.Contains(joinedArgs, "humanSLProfile=rank_5k") {
		t.Fatalf("valid override dropped: %s", joinedArgs)
	}
	genCfgBytes, err := os.ReadFile(*parsed.ConfigFile)
	if err != nil {
		t.Fatal(err)
	}
	genCfg := string(genCfgBytes)
	for _, want := range []string{
		"numNNServerThreadsPerModel = 4",
		"cudaDeviceToUseThread0 = 0",
		"cudaDeviceToUseThread1 = 1",
		"cudaDeviceToUseThread2 = 0",
		"cudaDeviceToUseThread3 = 1",
	} {
		if !strings.Contains(genCfg, want) {
			t.Fatalf("dual-GPU 2NN config missing %q:\n%s", want, genCfg)
		}
	}
	if !strings.Contains(strings.Join(parsed.ExtraEnvs, ";"), "CUDA_VISIBLE_DEVICES=0,1") {
		t.Fatalf("expected process-level CUDA isolation env, got %v", parsed.ExtraEnvs)
	}

	parsedH, err := ParseRunKatagoCmd(&user, "--name", "cuda_bin", "--config", "human8d")
	if err != nil {
		t.Fatalf("human8d parse failed: %v", err)
	}
	if !strings.Contains(strings.Join(parsedH.Subcommands, " "), "-human-model "+humanW) {
		t.Fatalf("expected auto -human-model injection, got: %v", parsedH.Subcommands)
	}
	if !strings.Contains(strings.Join(parsedH.ExtraEnvs, ";"), "CUDA_VISIBLE_DEVICES=0") || strings.Contains(strings.Join(parsedH.ExtraEnvs, ";"), "0,1") {
		t.Fatalf("expected human8d locked to GPU 0, got %v", parsedH.ExtraEnvs)
	}
	genHBytes, _ := os.ReadFile(*parsedH.ConfigFile)
	if !strings.Contains(string(genHBytes), "cudaDeviceToUse = 0\n") || !strings.Contains(string(genHBytes), "numNNServerThreadsPerModel = 1\n") {
		t.Fatalf("human8d config mismatch:\n%s", string(genHBytes))
	}

	parsedC, err := ParseRunKatagoCmd(&user, "--name", "cuda_bin", "--config", "human8d", "--human-weight", "humanv0", "--", "contribute")
	if err != nil {
		t.Fatalf("contribute parse failed: %v", err)
	}
	if strings.Contains(strings.Join(parsedC.Subcommands, " "), "-human-model") {
		t.Fatalf("contribute must not receive -human-model: %v", parsedC.Subcommands)
	}

	parsedS, err := ParseRunKatagoCmd(&user, "--name", "single_cuda")
	if err != nil {
		t.Fatal(err)
	}
	genSBytes, _ := os.ReadFile(*parsedS.ConfigFile)
	if !strings.Contains(string(genSBytes), "cudaDeviceToUse = 0\n") || !strings.Contains(string(genSBytes), "numNNServerThreadsPerModel = 2\n") {
		t.Fatalf("single-GPU 2NN preservation failed:\n%s", string(genSBytes))
	}

	parsedT, err := ParseRunKatagoCmd(&user, "--name", "tpu_bin")
	if err != nil {
		t.Fatal(err)
	}
	if !parsedT.ExclusiveDevice || len(parsedT.ExtraEnvs) != 0 {
		t.Fatalf("TPU pjrt flags mismatch: excl=%v envs=%v", parsedT.ExclusiveDevice, parsedT.ExtraEnvs)
	}
	genTBytes, _ := os.ReadFile(*parsedT.ConfigFile)
	if !strings.Contains(string(genTBytes), "pjrtDeviceToUse = 0\n") || !strings.Contains(string(genTBytes), "numNNServerThreadsPerModel = 2\n") {
		t.Fatalf("TPU pjrt config mismatch:\n%s", string(genTBytes))
	}

	mgr := GetManager(nil)
	extraTxt := filepath.Join(weightDir, "extra_net.txt.gz")
	_ = os.WriteFile(extraTxt, []byte("t"), 0644)
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				mgr.syncAutoDetectedWeights(weightDir, false)
				_ = mgr.GetWeightsSnapshot()
			}
		}()
	}
	wg.Wait()
	foundExtra := false
	for _, w := range mgr.GetWeightsSnapshot() {
		if w.Name == "extra_net" {
			foundExtra = true
		}
	}
	if !foundExtra {
		t.Fatal("expected .txt.gz weight to be auto-detected")
	}
	_ = os.Remove(extraTxt)
	mgr.syncAutoDetectedWeights(weightDir, false)
	for _, w := range mgr.GetWeightsSnapshot() {
		if w.Name == "extra_net" {
			t.Fatal("deleted auto-detected weight was not removed")
		}
	}
}
