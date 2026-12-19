package katago

import (
	"errors"
	"log"
	"path/filepath"
	"strings"

	"github.com/jessevdk/go-flags"
	"github.com/kinfkong/ikatago-server/utils"
)

type RunkatagoOptsType struct {
	EngineType      *string `long:"engine-type" description:"the enginetype, go or gomoku" default:"go"`
	GpuType         *string `long:"gpu-type" description:"sets the gpu type"`
	ForceNode       *string `long:"force-node" description:"in cluster, force to a specific node"`
	Token           *string `long:"token" description:"sets the token"`
	Name            *string `long:"name" description:"the katago bin name"`
	Weight          *string `long:"weight" description:"the katago weight name"`
	HumanWeight     *string `long:"human-weight" description:"the katago human model weight name (for HumanSL)"`
	Config          *string `long:"config" description:"the katago config name"`
	CustomConfig    *string `long:"custom-config" description:"the katago custom config file name"`
	ExtraInfo       *string `long:"extra-info" description:"optional extra info, encoded in json with base64"`
	ClientID        *string `long:"client-id" description:"the client id"`
	Compress        bool    `long:"compress" description:"compress the data during transmission"`
	RefreshInterval int     `long:"refresh-interval" description:"sets the refresh interval in cent seconds" default:"30"`
	TransmitMoveNum int     `long:"transmit-move-num" description:"limits number of moves when transmission during analyze" default:"20"`
}

type ParsedRunKatagoCmd struct {
	RunkatagoOpts   RunkatagoOptsType
	Bin             string
	Subcommands     []string
	SubCommandType  string
	ConfigFile      *string
	ExtraEnvs       []string
	ExclusiveDevice bool
	UseGPUsActive   bool
	ManageNNThreads bool
}

func ValidateCustomConfigName(raw string) (string, error) {
	name := strings.TrimSpace(raw)
	if name == "" || name == "." || name == ".." {
		return "", errors.New("invalid_custom_config_name")
	}
	if strings.ContainsAny(name, `/\`) {
		return "", errors.New("invalid_custom_config_name")
	}
	if filepath.Base(name) != name {
		return "", errors.New("invalid_custom_config_name")
	}
	if !strings.EqualFold(filepath.Ext(name), ".cfg") {
		return "", errors.New("invalid_custom_config_extension")
	}
	return name, nil
}

func isValidArg(cmd string, arg string) bool {
	knownCmds := map[string][]string{
		"gtp":        {"-model", "-config", "-human-model"},
		"benchmark":  {"-model", "-config", "-human-model"},
		"genconfig":  {"-model"},
		"analysis":   {"-model", "-config", "-human-model"},
		"tuner":      {"-model", "-config"},
		"contribute": {"-config"},
		"selfplay":   {"-config"},
	}
	args, ok := knownCmds[cmd]
	if !ok {
		return false
	}
	for _, v := range args {
		if v == arg {
			return true
		}
	}
	return false
}

func isDisallowedClientPathFlag(tok string) (isFlag bool, hasInlineValue bool) {
	for _, base := range []string{"-model", "--model", "-config", "--config", "-human-model", "--human-model"} {
		if tok == base {
			return true, false
		}
		if strings.HasPrefix(tok, base+"=") {
			return true, true
		}
	}
	return false, false
}

func stripDisallowedClientPathArgs(subcommands []string) []string {
	if len(subcommands) <= 1 {
		return subcommands
	}
	cleaned := make([]string, 0, len(subcommands))
	cleaned = append(cleaned, subcommands[0])
	for i := 1; i < len(subcommands); i++ {
		isFlag, inline := isDisallowedClientPathFlag(subcommands[i])
		if isFlag {
			if !inline && i+1 < len(subcommands) {
				i++
			}
			continue
		}
		cleaned = append(cleaned, subcommands[i])
	}
	return cleaned
}

func ParseRunKatagoCmd(username *string, args ...string) (*ParsedRunKatagoCmd, error) {
	runKatagoOpts := RunkatagoOptsType{}
	subcommands, err := flags.ParseArgs(&runKatagoOpts, args)
	if err != nil {
		log.Printf("ERROR failed to parse katago args: %+v, err: %+v\n", args, err)
		return nil, errors.New("invalid_command_args")
	}

	katagoManager := GetManager(runKatagoOpts.EngineType)
	if katagoManager == nil {
		return nil, errors.New("invalid_engine_type")
	}

	nonEmpty := make([]string, 0, len(subcommands))
	for _, sc := range subcommands {
		if sc != "" {
			nonEmpty = append(nonEmpty, sc)
		}
	}
	subcommands = nonEmpty
	if len(subcommands) == 0 {
		subcommands = append(subcommands, "gtp")
	}

	subCommandType := subcommands[0]
	subcommands = stripDisallowedClientPathArgs(subcommands)

	if isValidArg(subCommandType, "-model") {
		subcommands = append(subcommands, "-model", "KATA_WEIGHT_PLACEHOLDER")
	}
	if isValidArg(subCommandType, "-config") {
		subcommands = append(subcommands, "-config", "KATA_CONFIG_PLACEHOLDER")
	}

	var selectedCfgItem *ConfigConfig
	if runKatagoOpts.CustomConfig == nil || strings.TrimSpace(*runKatagoOpts.CustomConfig) == "" {
		cfgName := katagoManager.DefaultConfigName
		if runKatagoOpts.Config != nil && strings.TrimSpace(*runKatagoOpts.Config) != "" {
			cfgName = strings.TrimSpace(*runKatagoOpts.Config)
		}
		for i := range katagoManager.Configs {
			if katagoManager.Configs[i].Name == cfgName && katagoManager.IsAvailableResource(katagoManager.Configs[i]) {
				itemCopy := katagoManager.Configs[i]
				selectedCfgItem = &itemCopy
				break
			}
		}
	}

	gpuCfg := katagoManager.resolveEffectiveGPUConfig(runKatagoOpts.Name, selectedCfgItem)

	subcommands, configFile, err := replaceKataConfigPlaceHolder(katagoManager, username, &runKatagoOpts, selectedCfgItem, gpuCfg, subcommands)
	if err != nil {
		return nil, err
	}
	subcommands, err = replaceKataWeightPlaceHolder(katagoManager, &runKatagoOpts, subcommands)
	if err != nil {
		return nil, err
	}

	if isValidArg(subCommandType, "-human-model") {
		humanWeightPath, err := resolveHumanWeightPath(katagoManager, &runKatagoOpts, selectedCfgItem)
		if err != nil {
			return nil, err
		}
		if humanWeightPath != "" {
			subcommands = append(subcommands, "-human-model", humanWeightPath)
		}
	}

	binName := katagoManager.DefaultBinName
	if runKatagoOpts.Name != nil && strings.TrimSpace(*runKatagoOpts.Name) != "" {
		binName = strings.TrimSpace(*runKatagoOpts.Name)
	}

	return &ParsedRunKatagoCmd{
		RunkatagoOpts:   runKatagoOpts,
		Bin:             binName,
		Subcommands:     subcommands,
		ConfigFile:      configFile,
		SubCommandType:  subCommandType,
		ExtraEnvs:       gpuCfg.IsolationEnvs,
		ExclusiveDevice: gpuCfg.ExclusiveDevice,
		UseGPUsActive:   gpuCfg.UseGPUsActive,
		ManageNNThreads: gpuCfg.ManageNNThreads,
	}, nil
}

func resolveHumanWeightPath(m *Manager, runKatagoOpts *RunkatagoOptsType, cfgItem *ConfigConfig) (string, error) {
	targetName := ""
	if runKatagoOpts.HumanWeight != nil && strings.TrimSpace(*runKatagoOpts.HumanWeight) != "" {
		targetName = strings.TrimSpace(*runKatagoOpts.HumanWeight)
	} else if cfgItem != nil && cfgItem.HumanWeightName != nil && strings.TrimSpace(*cfgItem.HumanWeightName) != "" {
		targetName = strings.TrimSpace(*cfgItem.HumanWeightName)
	}
	if targetName == "" {
		return "", nil
	}
	for _, item := range m.GetHumanWeightsSnapshot() {
		if item.Name == targetName && m.IsAvailableResource(item) {
			return item.Path, nil
		}
	}
	return "", errors.New("no_human_weight_file")
}

func replaceKataConfigPlaceHolder(m *Manager, username *string, runKatagoOpts *RunkatagoOptsType, cfgItem *ConfigConfig, gpuCfg EffectiveGPUConfig, subcommands []string) ([]string, *string, error) {
	var configFile *string
	if runKatagoOpts.CustomConfig != nil && strings.TrimSpace(*runKatagoOpts.CustomConfig) != "" {
		cleanName, err := ValidateCustomConfigName(*runKatagoOpts.CustomConfig)
		if err != nil {
			return nil, nil, err
		}
		uname := "IKATAGO-SYSTEM"
		if username != nil && strings.TrimSpace(*username) != "" {
			uname = strings.TrimSpace(*username)
		}
		theFile := filepath.Join(m.CustomConfigDir, uname, cleanName)
		if !utils.FileExists(theFile) {
			return nil, nil, errors.New("custom_config_not_found")
		}
		newConfigFile, err := m.generalRealConfigForCustomWithGPU(runKatagoOpts.Name, runKatagoOpts.Weight, theFile, gpuCfg)
		if err != nil {
			return nil, nil, err
		}
		configFile = &newConfigFile
	} else if cfgItem != nil {
		newConfigFile, err := m.generalRealConfigWithGPU(runKatagoOpts.Name, runKatagoOpts.Weight, *cfgItem, gpuCfg)
		if err != nil {
			return nil, nil, err
		}
		configFile = &newConfigFile
	}

	result := make([]string, len(subcommands))
	for i, command := range subcommands {
		if command == "KATA_CONFIG_PLACEHOLDER" {
			if configFile == nil {
				return nil, nil, errors.New("no_config_file")
			}
			log.Printf("INFO using config file: %s", *configFile)
			result[i] = *configFile
		} else {
			result[i] = command
		}
	}
	return result, configFile, nil
}

func replaceKataWeightPlaceHolder(m *Manager, runKatagoOpts *RunkatagoOptsType, subcommands []string) ([]string, error) {
	weightName := m.DefaultWeightName
	if runKatagoOpts.Weight != nil && strings.TrimSpace(*runKatagoOpts.Weight) != "" {
		weightName = strings.TrimSpace(*runKatagoOpts.Weight)
	}
	var weightFile *string
	for _, item := range m.GetWeightsSnapshot() {
		if item.Name == weightName && m.IsAvailableResource(item) {
			p := item.Path
			weightFile = &p
			break
		}
	}
	result := make([]string, len(subcommands))
	for i, command := range subcommands {
		if command == "KATA_WEIGHT_PLACEHOLDER" {
			if weightFile == nil {
				return nil, errors.New("no_weight_file")
			}
			result[i] = *weightFile
		} else {
			result[i] = command
		}
	}
	return result, nil
}
