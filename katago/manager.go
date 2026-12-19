package katago

import (
	"bufio"
	"crypto/md5"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Knetic/govaluate"
	"github.com/kinfkong/ikatago-server/config"
	"github.com/kinfkong/ikatago-server/utils"
	"github.com/spf13/viper"
)

var configLineRegex = regexp.MustCompile(`^\s*([a-zA-Z0-9_\-]+)\s*=\s*(.*)`)

type BinConfig struct {
	Name                  string  `json:"name" yaml:"name" mapstructure:"name"`
	Path                  string  `json:"path" yaml:"path" mapstructure:"path"`
	Backend               *string `json:"backend" yaml:"backend" mapstructure:"backend"`
	OverrideConfig        *string `json:"overrideConfig" yaml:"overrideConfig" mapstructure:"overrideConfig"`
	Runner                *string `json:"runner" yaml:"runner" mapstructure:"runner"`
	Description           *string `json:"description" yaml:"description" mapstructure:"description"`
	Optional              bool    `json:"optional" yaml:"optional" mapstructure:"optional"`
	Display               *bool   `json:"display" yaml:"display" mapstructure:"display"`
	UseGPUs               *string `json:"useGPUs" yaml:"useGPUs" mapstructure:"useGPUs"`
	NNServerThreadsPerGPU *int    `json:"nnServerThreadsPerGPU" yaml:"nnServerThreadsPerGPU" mapstructure:"nnServerThreadsPerGPU"`
	ExclusiveDevice       *bool   `json:"exclusiveDevice" yaml:"exclusiveDevice" mapstructure:"exclusiveDevice"`
}

type WeightConfig struct {
	Name           string  `json:"name" yaml:"name" mapstructure:"name"`
	Path           string  `json:"path" yaml:"path" mapstructure:"path"`
	Description    *string `json:"description" yaml:"description" mapstructure:"description"`
	OverrideConfig *string `json:"overrideConfig" yaml:"overrideConfig" mapstructure:"overrideConfig"`
	Optional       bool    `json:"optional" yaml:"optional" mapstructure:"optional"`
	Display        *bool   `json:"display" yaml:"display" mapstructure:"display"`
	autoDetected   bool
}

type ConfigConfig struct {
	Name                  string   `json:"name" yaml:"name" mapstructure:"name"`
	Path                  string   `json:"path" yaml:"path" mapstructure:"path"`
	OverrideConfig        *string  `json:"overrideConfig" yaml:"overrideConfig" mapstructure:"overrideConfig"`
	IgnoreOverrideConfigs []string `json:"ignoreOverrideConfigs" yaml:"ignoreOverrideConfigs" mapstructure:"ignoreOverrideConfigs"`
	Description           *string  `json:"description" yaml:"description" mapstructure:"description"`
	Optional              bool     `json:"optional" yaml:"optional" mapstructure:"optional"`
	Display               *bool    `json:"display" yaml:"display" mapstructure:"display"`
	HumanWeightName       *string  `json:"humanWeightName" yaml:"humanWeightName" mapstructure:"humanWeightName"`
	MaxGPUs               *int     `json:"maxGPUs" yaml:"maxGPUs" mapstructure:"maxGPUs"`
	NNServerThreadsPerGPU *int     `json:"nnServerThreadsPerGPU" yaml:"nnServerThreadsPerGPU" mapstructure:"nnServerThreadsPerGPU"`
}

type ReadyCheckConfig struct {
	SubCommandType  string `json:"subCommandType" yaml:"subCommandType" mapstructure:"subCommandType"`
	Where           string `json:"Where" yaml:"where" mapstructure:"where"`
	Characteristics string `json:"characteristics" yaml:"characteristics" mapstructure:"characteristics"`
}

type EffectiveGPUConfig struct {
	PhysicalGPUs          []string
	CfgGPUs               []string
	ThreadsPerGPU         int
	ExplicitThreadsPerGPU bool
	BackendType           string
	UseGPUsActive         bool
	ManageNNThreads       bool
	IsolationEnvs         []string
	ExclusiveDevice       bool
}

type Manager struct {
	EngineType                       string             `json:"engineType" yaml:"engineType" mapstructure:"engineType"`
	Bins                             []BinConfig        `json:"bins" yaml:"bins" mapstructure:"bins"`
	Weights                          []WeightConfig     `json:"weights" yaml:"weights" mapstructure:"weights"`
	HumanWeights                     []WeightConfig     `json:"humanWeights" yaml:"humanWeights" mapstructure:"humanWeights"`
	Configs                          []ConfigConfig     `json:"configs" yaml:"configs" mapstructure:"configs"`
	DefaultBinName                   string             `json:"defaultBinName" yaml:"defaultBinName" mapstructure:"defaultBinName"`
	DefaultWeightName                string             `json:"defaultWeightName" yaml:"defaultWeightName" mapstructure:"defaultWeightName"`
	DefaultConfigName                string             `json:"defaultConfigName" yaml:"defaultConfigName" mapstructure:"defaultConfigName"`
	EnableWeightsDetectionInDir      *string            `json:"enableWeightsDetectionInDir" yaml:"enableWeightsDetectionInDir" mapstructure:"enableWeightsDetectionInDir"`
	EnableHumanWeightsDetectionInDir *string            `json:"enableHumanWeightsDetectionInDir" yaml:"enableHumanWeightsDetectionInDir" mapstructure:"enableHumanWeightsDetectionInDir"`
	CustomConfigDir                  string             `json:"customConfigDir" yaml:"customConfigDir" mapstructure:"customConfigDir"`
	UseGPUs                          *string            `json:"useGPUs" yaml:"useGPUs" mapstructure:"useGPUs"`
	NNServerThreadsPerGPU            *int               `json:"nnServerThreadsPerGPU" yaml:"nnServerThreadsPerGPU" mapstructure:"nnServerThreadsPerGPU"`
	GPUIsolationMode                 *string            `json:"gpuIsolationMode" yaml:"gpuIsolationMode" mapstructure:"gpuIsolationMode"`
	ExclusiveDevice                  bool               `json:"exclusiveDevice" yaml:"exclusiveDevice" mapstructure:"exclusiveDevice"`
	GPUDirectFormat                  *string            `json:"gpuDirectFormat" yaml:"gpuDirectFormat" mapstructure:"gpuDirectFormat"`
	CudaGpuDirectFormat              *string            `json:"cudaGpuDirectFormat" yaml:"cudaGpuDirectFormat" mapstructure:"cudaGpuDirectFormat"`
	RunEnvs                          []string           `json:"runEnvs" yaml:"runEnvs" mapstructure:"runEnvs"`
	ReadyChecks                      []ReadyCheckConfig `json:"readyChecks" yaml:"readyChecks" mapstructure:"readyChecks"`

	weightsMu        sync.RWMutex
	stopCh           chan struct{}
	stopOnce         sync.Once
	autoGenCleanOnce sync.Once
}

var (
	managerInstances = make(map[string]*Manager)
	managerMu        sync.Mutex
)

func (m *Manager) Stop() {
	if m == nil {
		return
	}
	m.stopOnce.Do(func() {
		if m.stopCh != nil {
			close(m.stopCh)
		}
	})
}

func StopAllManagers() {
	managerMu.Lock()
	defer managerMu.Unlock()
	for _, m := range managerInstances {
		if m != nil {
			m.Stop()
		}
	}
}

func ResetManagersForTest() {
	managerMu.Lock()
	defer managerMu.Unlock()
	for k, m := range managerInstances {
		if m != nil {
			m.Stop()
		}
		delete(managerInstances, k)
	}
}

func GetManager(engineType *string) *Manager {
	managerMu.Lock()
	defer managerMu.Unlock()
	finalEngineType := "go"
	if engineType != nil && len(*engineType) > 0 {
		finalEngineType = *engineType
	}
	managerInstance := managerInstances[finalEngineType]
	if managerInstance == nil {
		if config.GetConfig() == nil {
			return nil
		}
		configSub := config.GetConfig().Sub(finalEngineType)
		if configSub == nil && finalEngineType == "go" {
			configSub = config.GetConfig().Sub("katago")
		}
		if configSub == nil {
			return nil
		}
		managerInstance = NewManager(configSub)
		if managerInstance == nil {
			return nil
		}
		managerInstance.EngineType = finalEngineType
		if managerInstance.UseGPUs == nil || strings.TrimSpace(*managerInstance.UseGPUs) == "" {
			if useGPUs := config.GetUseGPUs(); len(useGPUs) > 0 {
				managerInstance.UseGPUs = &useGPUs
			}
		}
		if managerInstance.NNServerThreadsPerGPU == nil {
			if nn := config.GetConfig().GetInt("nnServerThreadsPerGPU"); nn > 0 {
				managerInstance.NNServerThreadsPerGPU = &nn
			} else if nn := config.GetConfig().GetInt("server.nnServerThreadsPerGPU"); nn > 0 {
				managerInstance.NNServerThreadsPerGPU = &nn
			}
		}
		managerInstance.CleanUpAutoGeneratedConfigsOnce()
		managerInstances[finalEngineType] = managerInstance
	}
	return managerInstance
}

func walkMatchWeights(root string) ([]string, error) {
	var matches []string
	err := filepath.Walk(root, func(p string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if info.IsDir() {
			return nil
		}
		low := strings.ToLower(filepath.Base(p))
		if strings.HasSuffix(low, ".bin.gz") || strings.HasSuffix(low, ".txt.gz") {
			matches = append(matches, p)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.Strings(matches)
	return matches, nil
}

func weightNameFromPath(p string) string {
	base := filepath.Base(p)
	low := strings.ToLower(base)
	if strings.HasSuffix(low, ".bin.gz") {
		return base[:len(base)-len(".bin.gz")]
	}
	if strings.HasSuffix(low, ".txt.gz") {
		return base[:len(base)-len(".txt.gz")]
	}
	return base
}

func NewManager(configObject *viper.Viper) *Manager {
	if configObject == nil {
		return nil
	}
	manager := Manager{
		stopCh: make(chan struct{}),
	}
	if err := configObject.Unmarshal(&manager); err != nil {
		log.Printf("Failed to unmarshal config. %+v\n", err)
		return nil
	}
	for _, bin := range manager.Bins {
		if bin.Runner != nil && *bin.Runner == "aistudio-runner" {
			if !utils.DirectoryExists(bin.Path) && !bin.Optional {
				log.Printf("ERROR the path %s does not exist or not a directory\n", bin.Path)
				return nil
			}
		} else if bin.Runner != nil && *bin.Runner == "cmd" {
		} else {
			if !utils.FileExists(bin.Path) && !bin.Optional {
				log.Printf("ERROR the path %s does not exist or not a file\n", bin.Path)
				return nil
			}
		}
	}

	if manager.EnableWeightsDetectionInDir != nil && manager.EnableHumanWeightsDetectionInDir != nil {
		a1, err1 := filepath.Abs(*manager.EnableWeightsDetectionInDir)
		a2, err2 := filepath.Abs(*manager.EnableHumanWeightsDetectionInDir)
		if err1 == nil && err2 == nil && a1 == a2 {
			log.Printf("WARN enableWeightsDetectionInDir and enableHumanWeightsDetectionInDir point to the same directory (%s); human weights should be isolated in a separate directory", a1)
		}
	}

	if manager.EnableWeightsDetectionInDir != nil && strings.TrimSpace(*manager.EnableWeightsDetectionInDir) != "" {
		dir := strings.TrimSpace(*manager.EnableWeightsDetectionInDir)
		manager.syncAutoDetectedWeights(dir, false)
		go func(scanDir string) {
			ticker := time.NewTicker(10 * time.Second)
			defer ticker.Stop()
			for {
				select {
				case <-manager.stopCh:
					return
				case <-ticker.C:
					manager.syncAutoDetectedWeights(scanDir, false)
				}
			}
		}(dir)
	}

	if manager.EnableHumanWeightsDetectionInDir != nil && strings.TrimSpace(*manager.EnableHumanWeightsDetectionInDir) != "" {
		dir := strings.TrimSpace(*manager.EnableHumanWeightsDetectionInDir)
		manager.syncAutoDetectedWeights(dir, true)
		go func(scanDir string) {
			ticker := time.NewTicker(10 * time.Second)
			defer ticker.Stop()
			for {
				select {
				case <-manager.stopCh:
					return
				case <-ticker.C:
					manager.syncAutoDetectedWeights(scanDir, true)
				}
			}
		}(dir)
	}

	for _, weight := range manager.GetWeightsSnapshot() {
		if !utils.FileExists(weight.Path) && !weight.Optional {
			log.Printf("ERROR the path %s does not exist or not a file\n", weight.Path)
			return nil
		}
	}
	for _, hw := range manager.GetHumanWeightsSnapshot() {
		if !utils.FileExists(hw.Path) && !hw.Optional {
			log.Printf("ERROR the human weight path %s does not exist or not a file\n", hw.Path)
			return nil
		}
	}
	for _, cfg := range manager.Configs {
		if !utils.FileExists(cfg.Path) && !cfg.Optional {
			log.Printf("ERROR the path %s does not exist or not a file\n", cfg.Path)
			return nil
		}
	}
	if len(manager.GetWeightsSnapshot()) == 0 {
		log.Printf("ERROR no model weights configured in this server")
		return nil
	}
	if len(manager.Bins) == 0 {
		log.Printf("ERROR no katago binaries configured in this server")
		return nil
	}
	if len(manager.Configs) == 0 {
		log.Printf("ERROR no katago config files configured in this server")
		return nil
	}
	if len(manager.DefaultBinName) == 0 {
		manager.DefaultBinName = manager.Bins[0].Name
	}
	if len(manager.DefaultWeightName) == 0 {
		manager.DefaultWeightName = manager.GetWeightsSnapshot()[0].Name
	}
	if len(manager.DefaultConfigName) == 0 {
		manager.DefaultConfigName = manager.Configs[0].Name
	}
	return &manager
}

func (m *Manager) GetWeightsSnapshot() []WeightConfig {
	m.weightsMu.RLock()
	defer m.weightsMu.RUnlock()
	res := make([]WeightConfig, len(m.Weights))
	copy(res, m.Weights)
	return res
}

func (m *Manager) GetHumanWeightsSnapshot() []WeightConfig {
	m.weightsMu.RLock()
	defer m.weightsMu.RUnlock()
	res := make([]WeightConfig, len(m.HumanWeights))
	copy(res, m.HumanWeights)
	return res
}

func (m *Manager) syncAutoDetectedWeights(dir string, isHuman bool) {
	files, err := walkMatchWeights(dir)
	if err != nil {
		return
	}
	diskByAbs := make(map[string]string, len(files))
	for _, f := range files {
		if abs, err := filepath.Abs(f); err == nil {
			diskByAbs[abs] = f
		}
	}

	m.weightsMu.Lock()
	defer m.weightsMu.Unlock()

	listPtr := &m.Weights
	label := "weight"
	if isHuman {
		listPtr = &m.HumanWeights
		label = "human weight"
	}

	existingAbs := make(map[string]bool)
	kept := make([]WeightConfig, 0, len(*listPtr))
	for _, w := range *listPtr {
		abs, err := filepath.Abs(w.Path)
		if w.autoDetected {
			if err != nil || diskByAbs[abs] == "" {
				log.Printf("Removed deleted auto-detected %s: %s", label, w.Path)
				continue
			}
		}
		kept = append(kept, w)
		if err == nil {
			existingAbs[abs] = true
		}
	}

	for _, f := range files {
		abs, err := filepath.Abs(f)
		if err != nil || existingAbs[abs] {
			continue
		}
		name := weightNameFromPath(f)
		log.Printf("Detected new %s %s with name [%s]", label, f, name)
		kept = append(kept, WeightConfig{
			Path:         f,
			Optional:     true,
			Name:         name,
			autoDetected: true,
		})
		existingAbs[abs] = true
	}
	*listPtr = kept
}

func parseOverrideConfigString(raw string, overrideConfigs map[string]string, computeConfigs map[string]string) {
	if strings.TrimSpace(raw) == "" {
		return
	}
	for _, override := range strings.Split(raw, ",") {
		kv := strings.SplitN(strings.TrimSpace(override), "=", 2)
		if len(kv) != 2 {
			continue
		}
		k := strings.TrimSpace(kv[0])
		v := strings.TrimSpace(kv[1])
		if k == "" {
			continue
		}
		if strings.HasPrefix(k, "@computed_") {
			computeConfigs[strings.TrimPrefix(k, "@computed_")] = v
		} else {
			overrideConfigs[k] = v
		}
	}
}

func stripInlineCommentForEval(val string) string {
	val = strings.TrimRight(val, "\r\n")
	if idx := strings.IndexByte(val, '#'); idx >= 0 {
		val = val[:idx]
	}
	return strings.TrimSpace(val)
}

func toFloat(v interface{}) (float64, error) {
	switch v := v.(type) {
	case int:
		return float64(v), nil
	case int32:
		return float64(v), nil
	case int64:
		return float64(v), nil
	case float64:
		return v, nil
	case float32:
		return float64(v), nil
	case string:
		v1, err := strconv.ParseFloat(strings.TrimSpace(v), 64)
		if err != nil {
			return 0, err
		}
		return v1, nil
	default:
		return 0, errors.New("unsupported type")
	}
}

func formatEvalResult(res interface{}) string {
	switch v := res.(type) {
	case int:
		return strconv.Itoa(v)
	case int64:
		return strconv.FormatInt(v, 10)
	case float64:
		if !math.IsNaN(v) && !math.IsInf(v, 0) && math.Trunc(v) == v && math.Abs(v) < 1e15 {
			return strconv.FormatInt(int64(v), 10)
		}
		return strconv.FormatFloat(v, 'f', -1, 64)
	default:
		return fmt.Sprintf("%v", v)
	}
}

func ComputeConfigs(srcFilePath string, inOverrides map[string]string, computeConfigs map[string]string) (map[string]string, error) {
	overrideConfigs := make(map[string]string, len(inOverrides)+len(computeConfigs))
	for k, v := range inOverrides {
		overrideConfigs[k] = v
	}
	if len(computeConfigs) == 0 {
		return overrideConfigs, nil
	}

	file, err := os.Open(srcFilePath)
	if err != nil {
		log.Printf("ERROR: Failed reading file %s: %v", srcFilePath, err)
		return nil, err
	}
	defer file.Close()

	rd := bufio.NewReader(file)
	added := make(map[string]bool)
	params := make(map[string]interface{})
	for {
		line, readErr := rd.ReadString('\n')
		if len(line) > 0 {
			cleanLine := strings.TrimRight(line, "\r\n")
			if regexResult := configLineRegex.FindStringSubmatch(cleanLine); len(regexResult) == 3 {
				key := regexResult[1]
				val := stripInlineCommentForEval(regexResult[2])
				if newValue, ok := overrideConfigs[key]; ok {
					added[key] = true
					params[key] = newValue
				} else {
					params[key] = val
				}
			}
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				break
			}
			log.Printf("ERROR: failed reading line: %+v", readErr)
			return nil, readErr
		}
	}
	for k, v := range overrideConfigs {
		if !added[k] {
			params[k] = v
		}
	}

	functions := map[string]govaluate.ExpressionFunction{
		"toInt": func(args ...interface{}) (interface{}, error) {
			if len(args) < 1 {
				return nil, errors.New("toInt requires 1 argument")
			}
			v1, err := toFloat(args[0])
			if err != nil {
				return nil, err
			}
			return int64(math.Round(v1)), nil
		},
		"toFloat": func(args ...interface{}) (interface{}, error) {
			if len(args) < 1 {
				return nil, errors.New("toFloat requires 1 argument")
			}
			return toFloat(args[0])
		},
		"nextPowerOfTwo": func(args ...interface{}) (interface{}, error) {
			if len(args) < 1 {
				return nil, errors.New("nextPowerOfTwo requires 1 argument")
			}
			v, err := toFloat(args[0])
			if err != nil {
				return nil, err
			}
			if v <= 0 {
				return int64(1), nil
			}
			return int64(math.Pow(2, math.Ceil(math.Log2(v)))), nil
		},
		"min": func(args ...interface{}) (interface{}, error) {
			if len(args) != 2 {
				return nil, errors.New("min function requires 2 arguments")
			}
			v1, err := toFloat(args[0])
			if err != nil {
				return nil, err
			}
			v2, err := toFloat(args[1])
			if err != nil {
				return nil, err
			}
			if v1 < v2 {
				return v1, nil
			}
			return v2, nil
		},
		"max": func(args ...interface{}) (interface{}, error) {
			if len(args) != 2 {
				return nil, errors.New("max function requires 2 arguments")
			}
			v1, err := toFloat(args[0])
			if err != nil {
				return nil, err
			}
			v2, err := toFloat(args[1])
			if err != nil {
				return nil, err
			}
			if v1 > v2 {
				return v1, nil
			}
			return v2, nil
		},
	}

	type compiledExpr struct {
		key  string
		expr *govaluate.EvaluableExpression
		vars []string
	}
	sortedKeys := make([]string, 0, len(computeConfigs))
	for k := range computeConfigs {
		sortedKeys = append(sortedKeys, k)
	}
	sort.Strings(sortedKeys)

	compiled := make(map[string]*compiledExpr, len(sortedKeys))
	for _, k := range sortedKeys {
		expr, err := govaluate.NewEvaluableExpressionWithFunctions(computeConfigs[k], functions)
		if err != nil {
			log.Printf("DEBUG: failed to create expression for %s: %v", k, err)
			continue
		}
		compiled[k] = &compiledExpr{key: k, expr: expr, vars: expr.Vars()}
	}

	evaluated := make(map[string]bool, len(compiled))
	maxPasses := len(compiled) + 1
	for pass := 0; pass < maxPasses && len(evaluated) < len(compiled); pass++ {
		progressed := false
		for _, k := range sortedKeys {
			if evaluated[k] {
				continue
			}
			ce, ok := compiled[k]
			if !ok {
				continue
			}
			ready := true
			for _, dep := range ce.vars {
				if dep != k && compiled[dep] != nil && !evaluated[dep] {
					ready = false
					break
				}
			}
			if !ready && pass < maxPasses-1 {
				continue
			}
			result, err := ce.expr.Evaluate(params)
			if err != nil {
				log.Printf("DEBUG: failed to evaluate expression %s: %v", k, err)
				evaluated[k] = true
				continue
			}
			v := formatEvalResult(result)
			overrideConfigs[k] = v
			params[k] = v
			evaluated[k] = true
			progressed = true
		}
		if !progressed && pass < maxPasses-1 {
			pass = maxPasses - 2
		}
	}
	return overrideConfigs, nil
}

func ModifyConfigFile(srcFilePath string, destFilePath string, ignoreKeyPatterns []string, inOverrides map[string]string, computeConfigs map[string]string, ignoreOverrideConfigs []string) error {
	overrideConfigs, err := ComputeConfigs(srcFilePath, inOverrides, computeConfigs)
	if err != nil {
		log.Printf("ERROR: failed to compute override configs: %v err:%v", computeConfigs, err)
		return err
	}
	for _, ioc := range ignoreOverrideConfigs {
		if strings.EqualFold(strings.TrimSpace(ioc), "logAllGTPCommunication") {
			continue
		}
		delete(overrideConfigs, ioc)
	}

	file, err := os.Open(srcFilePath)
	if err != nil {
		log.Printf("ERROR: Failed reading file %s: %v", srcFilePath, err)
		return err
	}
	defer file.Close()

	destDir := filepath.Dir(destFilePath)
	if err := os.MkdirAll(destDir, 0755); err != nil {
		log.Printf("ERROR: Failed creating directory %s: %v", destDir, err)
		return err
	}

	tmpFile, err := os.CreateTemp(destDir, ".autogen-*.tmp")
	if err != nil {
		log.Printf("ERROR: Failed creating temp file in %s: %v", destDir, err)
		return err
	}
	tmpName := tmpFile.Name()
	cleanupTmp := func() {
		_ = tmpFile.Close()
		_ = os.Remove(tmpName)
	}

	writer := bufio.NewWriter(tmpFile)
	writeStr := func(s string) error {
		_, werr := writer.WriteString(s)
		return werr
	}

	sortedOverrideKeys := make([]string, 0, len(overrideConfigs))
	for k := range overrideConfigs {
		sortedOverrideKeys = append(sortedOverrideKeys, k)
	}
	sort.Strings(sortedOverrideKeys)

	if err := writeStr("# AUTO GENERATED CONFIG by ikatago-server\n"); err != nil {
		cleanupTmp()
		return err
	}
	if err := writeStr("# BASED ON FILE: " + srcFilePath + "\n"); err != nil {
		cleanupTmp()
		return err
	}
	if err := writeStr(fmt.Sprintf("# IGNORED CONFIG PATTERNS: %s\n", strings.Join(ignoreKeyPatterns, " "))); err != nil {
		cleanupTmp()
		return err
	}
	if err := writeStr("# OVERRIDE CONFIGS:\n"); err != nil {
		cleanupTmp()
		return err
	}
	for _, k := range sortedOverrideKeys {
		if err := writeStr(fmt.Sprintf("# %s = %s\n", k, overrideConfigs[k])); err != nil {
			cleanupTmp()
			return err
		}
	}
	if err := writeStr("\n\n"); err != nil {
		cleanupTmp()
		return err
	}

	compiledIgnores := make([]*regexp.Regexp, 0, len(ignoreKeyPatterns))
	for _, pat := range ignoreKeyPatterns {
		if re, err := regexp.Compile(pat); err == nil {
			compiledIgnores = append(compiledIgnores, re)
		}
	}

	rd := bufio.NewReader(file)
	added := make(map[string]bool)
	lastEndedWithNewline := true

	for {
		line, readErr := rd.ReadString('\n')
		if len(line) > 0 {
			hadNewline := strings.HasSuffix(line, "\n")
			cleanLine := strings.TrimRight(line, "\r\n")
			regexResult := configLineRegex.FindStringSubmatch(cleanLine)
			if len(regexResult) != 3 {
				if err := writeStr(cleanLine); err != nil {
					cleanupTmp()
					return err
				}
				if hadNewline {
					if err := writeStr("\n"); err != nil {
						cleanupTmp()
						return err
					}
					lastEndedWithNewline = true
				} else {
					lastEndedWithNewline = false
				}
			} else {
				key := regexResult[1]
				value := regexResult[2]
				if newValue, ok := overrideConfigs[key]; ok {
					if !added[key] {
						added[key] = true
						if err := writeStr(key + " = " + newValue + "\n"); err != nil {
							cleanupTmp()
							return err
						}
						lastEndedWithNewline = true
					}
				} else {
					ignored := false
					for _, re := range compiledIgnores {
						if re.MatchString(key) {
							ignored = true
							break
						}
					}
					if !ignored {
						if err := writeStr(key + " = " + value + "\n"); err != nil {
							cleanupTmp()
							return err
						}
						lastEndedWithNewline = true
					}
				}
			}
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				break
			}
			cleanupTmp()
			log.Printf("ERROR: failed reading line: %+v", readErr)
			return readErr
		}
	}

	if !lastEndedWithNewline {
		if err := writeStr("\n"); err != nil {
			cleanupTmp()
			return err
		}
	}
	for _, k := range sortedOverrideKeys {
		if !added[k] {
			if err := writeStr(k + " = " + overrideConfigs[k] + "\n"); err != nil {
				cleanupTmp()
				return err
			}
		}
	}

	if err := writer.Flush(); err != nil {
		cleanupTmp()
		return err
	}
	if err := tmpFile.Sync(); err != nil {
		cleanupTmp()
		return err
	}
	if err := tmpFile.Close(); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	_ = os.Chmod(tmpName, 0644)
	if err := os.Rename(tmpName, destFilePath); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	return nil
}

func (m *Manager) runDirectly(binPath string, subcommands []string) (*exec.Cmd, error) {
	cmd := exec.Command(binPath, subcommands...)
	cmd.Env = os.Environ()
	return cmd, nil
}

func (m *Manager) runByCmd(cmdString string, subcommands []string) (*exec.Cmd, error) {
	cmd := exec.Command(cmdString, subcommands...)
	cmd.Env = os.Environ()
	return cmd, nil
}

func ignoreOverrideConfig(overrideConfig string, ignoredPatterns []string) string {
	compiled := make([]*regexp.Regexp, 0, len(ignoredPatterns))
	for _, pat := range ignoredPatterns {
		if re, err := regexp.Compile(pat); err == nil {
			compiled = append(compiled, re)
		}
	}
	overrides := strings.Split(overrideConfig, ",")
	newOverrides := make([]string, 0, len(overrides))
	for _, override := range overrides {
		kv := strings.SplitN(strings.TrimSpace(override), "=", 2)
		if len(kv) != 2 {
			continue
		}
		k := strings.TrimSpace(kv[0])
		v := strings.TrimSpace(kv[1])
		if k == "" {
			continue
		}
		ignored := false
		for _, re := range compiled {
			if re.MatchString(k) {
				ignored = true
				break
			}
		}
		if ignored {
			continue
		}
		newOverrides = append(newOverrides, fmt.Sprintf("%s=%s", k, v))
	}
	return strings.Join(newOverrides, ",")
}

func (m *Manager) modifySubcommandsWithGPU(subcommands []string, useGPUsActive bool, manageNNThreads bool) []string {
	patterns := []string{"(?i)^logFile$", "(?i)^logDir$", "(?i)^logDirDated$", "(?i)^logAllGTPCommunication$"}
	if useGPUsActive {
		patterns = append(patterns, "(?i).*DeviceToUse.*", "(?i).*gpuToUse.*")
	}
	if manageNNThreads {
		patterns = append(patterns, "(?i)^numNNServerThreadsPerModel$")
	}

	newSubCommands := make([]string, 0, len(subcommands))
	for i := 0; i < len(subcommands); i++ {
		tok := subcommands[i]
		if (tok == "-override-config" || tok == "--override-config") && i+1 < len(subcommands) {
			newOverride := ignoreOverrideConfig(subcommands[i+1], patterns)
			if len(newOverride) > 0 {
				newSubCommands = append(newSubCommands, "-override-config", newOverride)
			}
			i++
			continue
		}
		if strings.HasPrefix(tok, "-override-config=") {
			val := strings.TrimPrefix(tok, "-override-config=")
			newOverride := ignoreOverrideConfig(val, patterns)
			if len(newOverride) > 0 {
				newSubCommands = append(newSubCommands, "-override-config", newOverride)
			}
			continue
		}
		if strings.HasPrefix(tok, "--override-config=") {
			val := strings.TrimPrefix(tok, "--override-config=")
			newOverride := ignoreOverrideConfig(val, patterns)
			if len(newOverride) > 0 {
				newSubCommands = append(newSubCommands, "-override-config", newOverride)
			}
			continue
		}
		newSubCommands = append(newSubCommands, tok)
	}
	return newSubCommands
}

func (m *Manager) RunParsed(parsed *ParsedRunKatagoCmd) (*exec.Cmd, error) {
	if parsed == nil {
		return nil, errors.New("nil_parsed_cmd")
	}
	subcommands := m.modifySubcommandsWithGPU(parsed.Subcommands, parsed.UseGPUsActive, parsed.ManageNNThreads)
	return m.runBin(parsed.Bin, subcommands)
}

func (m *Manager) Run(binName string, subcommands []string) (*exec.Cmd, error) {
	gpuCfg := m.resolveEffectiveGPUConfig(&binName, nil)
	subcommands = m.modifySubcommandsWithGPU(subcommands, gpuCfg.UseGPUsActive, gpuCfg.ManageNNThreads)
	return m.runBin(binName, subcommands)
}

func (m *Manager) runBin(binName string, subcommands []string) (*exec.Cmd, error) {
	var binConfig *BinConfig
	for i := range m.Bins {
		if m.Bins[i].Name == binName {
			binConfig = &m.Bins[i]
			break
		}
	}
	if binConfig == nil {
		log.Printf("bin name: %s not found.", binName)
		return nil, errors.New("bin name: " + binName + " not found.")
	}
	if binConfig.Runner == nil || len(*binConfig.Runner) == 0 {
		return m.runDirectly(binConfig.Path, subcommands)
	}
	if *binConfig.Runner == "cmd" {
		return m.runByCmd(binConfig.Path, subcommands)
	}
	return nil, errors.New("not_support_runner")
}

func (m *Manager) CreateKatagoReadyCheker(subCommandType string) *ReadyChecker {
	for _, checkConfig := range m.ReadyChecks {
		if checkConfig.SubCommandType == subCommandType {
			return &ReadyChecker{
				Where:           checkConfig.Where,
				Characteristics: checkConfig.Characteristics,
			}
		}
	}
	if subCommandType == "analysis" {
		return &ReadyChecker{
			Where:           "stderr",
			Characteristics: "Started, ready to begin handling requests",
		}
	}
	return nil
}

func (m *Manager) IsAvailableResource(item interface{}) bool {
	if v, ok := item.(BinConfig); ok {
		if v.Runner != nil && *v.Runner == "cmd" {
			return true
		}
		return utils.FileExists(v.Path) || utils.DirectoryExists(v.Path)
	}
	if v, ok := item.(WeightConfig); ok {
		return utils.FileExists(v.Path)
	}
	if v, ok := item.(ConfigConfig); ok {
		return utils.FileExists(v.Path)
	}
	return false
}

func parseGPUList(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	gpus := make([]string, 0)
	for _, tok := range strings.Split(raw, ",") {
		t := strings.TrimSpace(tok)
		if t == "" {
			continue
		}
		idx, err := strconv.Atoi(t)
		if err != nil || idx < 0 {
			log.Printf("WARN ignoring invalid GPU index %q in useGPUs=%q", t, raw)
			continue
		}
		gpus = append(gpus, strconv.Itoa(idx))
	}
	return gpus
}

func (m *Manager) resolveEffectiveGPUConfig(engineNamePtr *string, cfgItem *ConfigConfig) EffectiveGPUConfig {
	engineName := m.DefaultBinName
	if engineNamePtr != nil && strings.TrimSpace(*engineNamePtr) != "" {
		engineName = strings.TrimSpace(*engineNamePtr)
	}

	rawUseGPUs := ""
	if m.UseGPUs != nil {
		rawUseGPUs = strings.TrimSpace(*m.UseGPUs)
	}
	threadsPerGPU := 1
	explicitThreads := false
	if m.NNServerThreadsPerGPU != nil && *m.NNServerThreadsPerGPU > 0 {
		threadsPerGPU = *m.NNServerThreadsPerGPU
		explicitThreads = true
	}
	backendType := "opencl"
	exclusiveDevice := m.ExclusiveDevice

	for i := range m.Bins {
		if m.Bins[i].Name == engineName {
			if m.Bins[i].Backend != nil && strings.TrimSpace(*m.Bins[i].Backend) != "" {
				backendType = strings.ToLower(strings.TrimSpace(*m.Bins[i].Backend))
			}
			if m.Bins[i].UseGPUs != nil && strings.TrimSpace(*m.Bins[i].UseGPUs) != "" {
				rawUseGPUs = strings.TrimSpace(*m.Bins[i].UseGPUs)
			}
			if m.Bins[i].NNServerThreadsPerGPU != nil && *m.Bins[i].NNServerThreadsPerGPU > 0 {
				threadsPerGPU = *m.Bins[i].NNServerThreadsPerGPU
				explicitThreads = true
			}
			if m.Bins[i].ExclusiveDevice != nil {
				exclusiveDevice = *m.Bins[i].ExclusiveDevice
			}
			break
		}
	}

	if cfgItem != nil && cfgItem.NNServerThreadsPerGPU != nil && *cfgItem.NNServerThreadsPerGPU > 0 {
		threadsPerGPU = *cfgItem.NNServerThreadsPerGPU
		explicitThreads = true
	}

	gpus := parseGPUList(rawUseGPUs)
	if cfgItem != nil && cfgItem.MaxGPUs != nil && *cfgItem.MaxGPUs > 0 && *cfgItem.MaxGPUs < len(gpus) {
		gpus = gpus[:*cfgItem.MaxGPUs]
	}

	res := EffectiveGPUConfig{
		PhysicalGPUs:          gpus,
		CfgGPUs:               gpus,
		ThreadsPerGPU:         threadsPerGPU,
		ExplicitThreadsPerGPU: explicitThreads,
		BackendType:           backendType,
		UseGPUsActive:         len(gpus) > 0,
		ExclusiveDevice:       exclusiveDevice,
	}

	if len(gpus) == 0 {
		return res
	}

	if len(gpus) == 1 {
		res.ManageNNThreads = explicitThreads
	} else {
		res.ManageNNThreads = true
	}

	isolationOff := m.GPUIsolationMode != nil && strings.EqualFold(strings.TrimSpace(*m.GPUIsolationMode), "off")
	if !isolationOff {
		switch backendType {
		case "cuda", "trt":
			res.IsolationEnvs = []string{
				"CUDA_DEVICE_ORDER=PCI_BUS_ID",
				"CUDA_VISIBLE_DEVICES=" + strings.Join(gpus, ","),
			}
			logical := make([]string, len(gpus))
			for i := range gpus {
				logical[i] = strconv.Itoa(i)
			}
			res.CfgGPUs = logical
		case "rocm":
			res.IsolationEnvs = []string{
				"ROCR_VISIBLE_DEVICES=" + strings.Join(gpus, ","),
			}
			logical := make([]string, len(gpus))
			for i := range gpus {
				logical[i] = strconv.Itoa(i)
			}
			res.CfgGPUs = logical
		}
	}
	return res
}

func (m *Manager) findConfigChanges(gpuCfg EffectiveGPUConfig, configOverrides map[string]string) (ignoreKeyPatterns []string, overrideConfigs map[string]string) {
	overrideConfigs = make(map[string]string, len(configOverrides)+8)
	ignoreKeyPatterns = make([]string, 0, 8)
	for k, v := range configOverrides {
		overrideConfigs[k] = v
	}

	for _, key := range []string{"logFile", "logDir", "logDirDated"} {
		delete(overrideConfigs, key)
	}
	ignoreKeyPatterns = append(ignoreKeyPatterns, "(?i)^logFile$", "(?i)^logDir$", "(?i)^logDirDated$")
	overrideConfigs["logAllGTPCommunication"] = "false"

	if !gpuCfg.UseGPUsActive || len(gpuCfg.PhysicalGPUs) == 0 {
		return ignoreKeyPatterns, overrideConfigs
	}

	ignoreKeyPatterns = append(ignoreKeyPatterns, "(?i).*DeviceToUse.*", "(?i).*gpuToUse.*")

	if gpuCfg.BackendType == "pjrt" {
		overrideConfigs["pjrtDeviceToUse"] = "0"
		if gpuCfg.ManageNNThreads {
			overrideConfigs["numNNServerThreadsPerModel"] = strconv.Itoa(gpuCfg.ThreadsPerGPU)
		}
	} else if len(gpuCfg.CfgGPUs) == 1 {
		overrideConfigs[gpuCfg.BackendType+"DeviceToUse"] = gpuCfg.CfgGPUs[0]
		if gpuCfg.ManageNNThreads {
			overrideConfigs["numNNServerThreadsPerModel"] = strconv.Itoa(gpuCfg.ThreadsPerGPU)
		}
	} else {
		overrideConfigs["numNNServerThreadsPerModel"] = strconv.Itoa(len(gpuCfg.CfgGPUs) * gpuCfg.ThreadsPerGPU)
		threadIdx := 0
		for r := 0; r < gpuCfg.ThreadsPerGPU; r++ {
			for _, gpu := range gpuCfg.CfgGPUs {
				overrideConfigs[gpuCfg.BackendType+"DeviceToUseThread"+strconv.Itoa(threadIdx)] = gpu
				threadIdx++
			}
		}
	}

	if m.GPUDirectFormat != nil && *m.GPUDirectFormat != "" {
		items := strings.Split(*m.GPUDirectFormat, "#")
		if len(items) == 2 {
			if threadNumPerGPU, err := strconv.Atoi(items[0]); err == nil && threadNumPerGPU > 0 {
				overrideConfigs["numGPUDirectServerThreadsPerModel"] = strconv.Itoa(threadNumPerGPU * len(gpuCfg.PhysicalGPUs))
				for i, gpu := range gpuCfg.PhysicalGPUs {
					for j := 0; j < threadNumPerGPU; j++ {
						overrideConfigs["gpuDirectToUseThread"+strconv.Itoa(i*threadNumPerGPU+j)] = fmt.Sprintf(items[1], gpu)
					}
				}
			}
		}
	}
	if m.CudaGpuDirectFormat != nil && *m.CudaGpuDirectFormat != "" {
		items := strings.Split(*m.CudaGpuDirectFormat, "#")
		if len(items) == 2 {
			if threadNumPerGPU, err := strconv.Atoi(items[0]); err == nil && threadNumPerGPU > 0 {
				overrideConfigs["cuda_numGPUDirectServerThreadsPerModel"] = strconv.Itoa(threadNumPerGPU * len(gpuCfg.PhysicalGPUs))
				for i, gpu := range gpuCfg.PhysicalGPUs {
					for j := 0; j < threadNumPerGPU; j++ {
						overrideConfigs["cuda_gpuDirectToUseThread"+strconv.Itoa(i*threadNumPerGPU+j)] = fmt.Sprintf(items[1], gpu)
					}
				}
			}
		}
		overrideConfigs["gpuDirectGpuSets"] = "default,cuda"
	}
	return ignoreKeyPatterns, overrideConfigs
}

func md5sumOfFile(filePath string) (string, error) {
	file, err := os.Open(filePath)
	if err != nil {
		return "", err
	}
	defer file.Close()
	hash := md5.New()
	if _, err := io.Copy(hash, file); err != nil {
		return "", err
	}
	return hex.EncodeToString(hash.Sum(nil)), nil
}

func getMD5Hash(text string) string {
	hash := md5.Sum([]byte(text))
	return hex.EncodeToString(hash[:])
}

func (m *Manager) collectOverrides(engineNamePtr *string, weightNamePtr *string, cfgItem *ConfigConfig) (map[string]string, map[string]string) {
	overrideConfigs := make(map[string]string)
	computeConfigs := make(map[string]string)

	engineName := m.DefaultBinName
	if engineNamePtr != nil && strings.TrimSpace(*engineNamePtr) != "" {
		engineName = strings.TrimSpace(*engineNamePtr)
	}
	weightName := m.DefaultWeightName
	if weightNamePtr != nil && strings.TrimSpace(*weightNamePtr) != "" {
		weightName = strings.TrimSpace(*weightNamePtr)
	}

	if cfgItem != nil && cfgItem.OverrideConfig != nil {
		parseOverrideConfigString(*cfgItem.OverrideConfig, overrideConfigs, computeConfigs)
	}
	for _, bin := range m.Bins {
		if bin.Name == engineName && bin.OverrideConfig != nil {
			parseOverrideConfigString(*bin.OverrideConfig, overrideConfigs, computeConfigs)
			break
		}
	}
	for _, weight := range m.GetWeightsSnapshot() {
		if weight.Name == weightName && weight.OverrideConfig != nil {
			parseOverrideConfigString(*weight.OverrideConfig, overrideConfigs, computeConfigs)
			break
		}
	}
	return overrideConfigs, computeConfigs
}

func (m *Manager) generateRealConfigFile(configFile string, gpuCfg EffectiveGPUConfig, overrideConfigs map[string]string, computeConfigs map[string]string, ignoreOverrideConfigs []string) (string, error) {
	ignoreKeyPatterns, finalOverrides := m.findConfigChanges(gpuCfg, overrideConfigs)
	if len(ignoreKeyPatterns) == 0 && len(finalOverrides) == 0 && len(computeConfigs) == 0 {
		return configFile, nil
	}
	md5File, err := md5sumOfFile(configFile)
	if err != nil {
		log.Printf("ERROR failed to get md5sum of file %s: %v", configFile, err)
		return "", err
	}
	fileKey := fmt.Sprintf("file:%s|ignore:%+v|override:%+v|compute:%+v|ignoreOverride:%+v",
		md5File, ignoreKeyPatterns, finalOverrides, computeConfigs, ignoreOverrideConfigs)
	md5short := getMD5Hash(fileKey)
	ext := filepath.Ext(configFile)
	baseName := strings.TrimSuffix(filepath.Base(configFile), ext)
	destFileName := filepath.Join(filepath.Dir(configFile), "auto-gen", baseName+"_"+md5short[:8]+ext)

	if utils.FileExists(destFileName) {
		return destFileName, nil
	}
	if err := ModifyConfigFile(configFile, destFileName, ignoreKeyPatterns, finalOverrides, computeConfigs, ignoreOverrideConfigs); err != nil {
		log.Printf("ERROR failed to modify configFile: %s err: %+v", configFile, err)
		return "", err
	}
	log.Printf("INFO generated configFile: %s", destFileName)
	return destFileName, nil
}

func (m *Manager) generalRealConfigForCustomWithGPU(engineNamePtr *string, weightNamePtr *string, configFile string, gpuCfg EffectiveGPUConfig) (string, error) {
	overrideConfigs, computeConfigs := m.collectOverrides(engineNamePtr, weightNamePtr, nil)
	return m.generateRealConfigFile(configFile, gpuCfg, overrideConfigs, computeConfigs, nil)
}

func (m *Manager) generalRealConfigWithGPU(engineNamePtr *string, weightNamePtr *string, configItem ConfigConfig, gpuCfg EffectiveGPUConfig) (string, error) {
	overrideConfigs, computeConfigs := m.collectOverrides(engineNamePtr, weightNamePtr, &configItem)
	return m.generateRealConfigFile(configItem.Path, gpuCfg, overrideConfigs, computeConfigs, configItem.IgnoreOverrideConfigs)
}

func (m *Manager) GeneralRealConfigForCustomConfigFile(engineNamePtr *string, weightNamePtr *string, configFile string) (string, error) {
	gpuCfg := m.resolveEffectiveGPUConfig(engineNamePtr, nil)
	return m.generalRealConfigForCustomWithGPU(engineNamePtr, weightNamePtr, configFile, gpuCfg)
}

func (m *Manager) GeneralRealConfig(engineNamePtr *string, weightNamePtr *string, configItem ConfigConfig) (string, error) {
	gpuCfg := m.resolveEffectiveGPUConfig(engineNamePtr, &configItem)
	return m.generalRealConfigWithGPU(engineNamePtr, weightNamePtr, configItem, gpuCfg)
}

func (m *Manager) CleanUpAutoGeneratedConfigsOnce() {
	m.autoGenCleanOnce.Do(func() {
		m.CleanUpAutoGeneratedConfigs()
	})
}

func (m *Manager) CleanUpAutoGeneratedConfigs() {
	dirs := make(map[string]struct{})
	for _, configItem := range m.Configs {
		if strings.TrimSpace(configItem.Path) != "" {
			dirs[filepath.Join(filepath.Dir(configItem.Path), "auto-gen")] = struct{}{}
		}
	}
	if strings.TrimSpace(m.CustomConfigDir) != "" {
		dirs[filepath.Join(m.CustomConfigDir, "auto-gen")] = struct{}{}
		if entries, err := os.ReadDir(m.CustomConfigDir); err == nil {
			for _, ent := range entries {
				if ent.IsDir() {
					dirs[filepath.Join(m.CustomConfigDir, ent.Name(), "auto-gen")] = struct{}{}
				}
			}
		}
	}
	for dirName := range dirs {
		if filepath.Base(dirName) != "auto-gen" {
			continue
		}
		if utils.DirectoryExists(dirName) {
			_ = os.RemoveAll(dirName)
		}
	}
}
