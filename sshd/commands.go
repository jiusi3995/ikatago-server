package sshd

import (
	"encoding/json"
	"errors"
	"io"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"

	"github.com/gliderlabs/ssh"
	"github.com/jessevdk/go-flags"
	"github.com/kinfkong/ikatago-server/config"
	"github.com/kinfkong/ikatago-server/katago"
	"github.com/kinfkong/ikatago-server/model"
	"github.com/kinfkong/ikatago-server/preload"
	"github.com/kinfkong/ikatago-server/utils"
)

const maxUploadedConfigBytes = 256 * 1024

func init() {
	RegisterCommandHandler("run-katago", runKatago)
	RegisterCommandHandler("preload-katago", preloadKatagoWithSession)
	RegisterCommandHandler("query-server", queryServer)
	RegisterCommandHandler("scp-config", copyConfig)
	RegisterCommandHandler("view-config", viewConfig)
}

type gtpStreamSink struct {
	session   ssh.Session
	gtpWriter *katago.GTPWriter
	stderr    io.Writer
	closeOnce sync.Once
}

func (g *gtpStreamSink) WriteStdout(p []byte) error {
	return g.gtpWriter.Write(p)
}

func (g *gtpStreamSink) WriteStderr(p []byte) error {
	_, err := g.stderr.Write(p)
	return err
}

func (g *gtpStreamSink) Close() error {
	var err error
	g.closeOnce.Do(func() {
		err = g.gtpWriter.Close()
	})
	return err
}

type rawStreamSink struct {
	session ssh.Session
	stderr  io.Writer
}

func (r *rawStreamSink) WriteStdout(p []byte) error {
	_, err := r.session.Write(p)
	return err
}

func (r *rawStreamSink) WriteStderr(p []byte) error {
	_, err := r.stderr.Write(p)
	return err
}

func (r *rawStreamSink) Close() error {
	return nil
}

func preloadKatagoWithSession(session ssh.Session, args ...string) (*SSHCommandHandlerResult, error) {
	if _, err := PreloadKatago(nil, args...); err != nil {
		return nil, err
	}
	return nil, nil
}

type queryServerOptsType struct {
	EngineType *string `long:"engine-type" description:"the enginetype, go or gomoku" default:"go"`
	ForceNode  *string `long:"force-node" description:"cluster routing flag"`
	GpuType    *string `long:"gpu-type" description:"cluster gpu type flag"`
	Token      *string `long:"token" description:"cluster token flag"`
}

type scpOptsType struct {
	EngineType *string `long:"engine-type" description:"the enginetype, go or gomoku" default:"go"`
	ForceNode  *string `long:"force-node" description:"cluster routing flag"`
	GpuType    *string `long:"gpu-type" description:"cluster gpu type flag"`
	Token      *string `long:"token" description:"cluster token flag"`
}

func PreloadKatago(envs []string, args ...string) (*SSHCommandHandlerResult, error) {
	parsedOpts, cmd, err := CreateRunKatagoCmd("preload", nil, envs, args...)
	if err != nil {
		log.Printf("ERROR failed to create run katago cmd: %v", err)
		return nil, err
	}
	extraInfo := parsedOpts.RunkatagoOpts.ExtraInfo
	clientID := parsedOpts.RunkatagoOpts.ClientID
	katagoManager := katago.GetManager(parsedOpts.RunkatagoOpts.EngineType)
	if katagoManager == nil {
		return nil, errors.New("invalid_engine_type")
	}
	readyChecker := katagoManager.CreateKatagoReadyCheker(parsedOpts.SubCommandType)
	launchKey := preload.BuildLaunchKey(cmd, parsedOpts.ExtraEnvs)

	if err := preload.GetService().PreloadCmd(preload.PreloadArgs{
		Cmd:             cmd,
		LaunchKey:       launchKey,
		ExtraInfo:       extraInfo,
		ClientID:        clientID,
		ExclusiveDevice: parsedOpts.ExclusiveDevice,
		ReadyChecker:    readyChecker,
	}); err != nil {
		log.Printf("ERROR failed to preload run katago cmd: %v", err)
		return nil, err
	}
	return &SSHCommandHandlerResult{
		ExtraInfo: extraInfo,
		ClientID:  clientID,
	}, nil
}

func runKatago(session ssh.Session, args ...string) (*SSHCommandHandlerResult, error) {
	username := session.User()
	parsedOpts, cmd, err := CreateRunKatagoCmd("customer", &username, nil, args...)
	if err != nil {
		return nil, err
	}
	katagoManager := katago.GetManager(parsedOpts.RunkatagoOpts.EngineType)
	if katagoManager == nil {
		return nil, errors.New("invalid_engine_type")
	}
	readyChecker := katagoManager.CreateKatagoReadyCheker(parsedOpts.SubCommandType)
	launchKey := preload.BuildLaunchKey(cmd, parsedOpts.ExtraEnvs)
	resumeKey := preload.BuildResumeKey(username, launchKey)

	bypassGTP := parsedOpts.SubCommandType == "analysis" || parsedOpts.SubCommandType == "benchmark"
	refreshInterval := parsedOpts.RunkatagoOpts.RefreshInterval
	compress := parsedOpts.RunkatagoOpts.Compress
	transmitMoveNum := parsedOpts.RunkatagoOpts.TransmitMoveNum

	newSink := func() preload.StreamSink {
		if bypassGTP {
			return &rawStreamSink{
				session: session,
				stderr:  session.Stderr(),
			}
		}
		gw := katago.NewGTPWriter(session)
		gw.MinRefreshCentSecond = refreshInterval
		gw.Compression = compress
		gw.NumOfTransmitMoves = transmitMoveNum
		return &gtpStreamSink{
			session:   session,
			gtpWriter: gw,
			stderr:    session.Stderr(),
		}
	}

	spec := &preload.SessionSpec{
		Cmd:             cmd,
		SubCommandType:  parsedOpts.SubCommandType,
		LaunchKey:       launchKey,
		ResumeKey:       resumeKey,
		Username:        username,
		ExtraInfo:       parsedOpts.RunkatagoOpts.ExtraInfo,
		ClientID:        parsedOpts.RunkatagoOpts.ClientID,
		ExclusiveDevice: parsedOpts.ExclusiveDevice,
		ReadyChecker:    readyChecker,
		NewSink:         newSink,
	}

	return &SSHCommandHandlerResult{
		ExtraInfo:   parsedOpts.RunkatagoOpts.ExtraInfo,
		ClientID:    parsedOpts.RunkatagoOpts.ClientID,
		SessionSpec: spec,
	}, nil
}

func queryServer(session ssh.Session, args ...string) (*SSHCommandHandlerResult, error) {
	queryServerOpts := queryServerOptsType{}
	if _, err := flags.ParseArgs(&queryServerOpts, args); err != nil {
		log.Printf("ERROR: %v", err)
		return nil, err
	}
	katagoManager := katago.GetManager(queryServerOpts.EngineType)
	if katagoManager == nil {
		return nil, errors.New("invalid_engine_type")
	}
	kataNames := make([]model.ServerInfoItem, 0)
	kataConfigs := make([]model.ServerInfoItem, 0)
	kataWeights := make([]model.ServerInfoItem, 0)
	kataHumanWeights := make([]model.ServerInfoItem, 0)

	for _, bin := range katagoManager.Bins {
		if !katagoManager.IsAvailableResource(bin) {
			continue
		}
		if bin.Display != nil && !*bin.Display {
			continue
		}
		kataNames = append(kataNames, model.ServerInfoItem{
			Name:        bin.Name,
			Description: bin.Description,
		})
	}
	for _, weight := range katagoManager.GetWeightsSnapshot() {
		if !katagoManager.IsAvailableResource(weight) {
			continue
		}
		if weight.Display != nil && !*weight.Display {
			continue
		}
		kataWeights = append(kataWeights, model.ServerInfoItem{
			Name:        weight.Name,
			Description: weight.Description,
		})
	}
	for _, hw := range katagoManager.GetHumanWeightsSnapshot() {
		if !katagoManager.IsAvailableResource(hw) {
			continue
		}
		if hw.Display != nil && !*hw.Display {
			continue
		}
		kataHumanWeights = append(kataHumanWeights, model.ServerInfoItem{
			Name:        hw.Name,
			Description: hw.Description,
		})
	}
	for _, configItem := range katagoManager.Configs {
		if !katagoManager.IsAvailableResource(configItem) {
			continue
		}
		if configItem.Display != nil && !*configItem.Display {
			continue
		}
		kataConfigs = append(kataConfigs, model.ServerInfoItem{
			Name:        configItem.Name,
			Description: configItem.Description,
		})
	}

	useGPUs := config.GetUseGPUs()
	isCPU := false
	if config.GetConfig() != nil {
		isCPU = config.GetConfig().GetBool("isCPU")
	}
	serverInfo := model.ServerInfo{
		ServerVersion:           utils.ServerVersion,
		SupportKataNames:        kataNames,
		SupportKataConfigs:      kataConfigs,
		SupportKataWeights:      kataWeights,
		SupportKataHumanWeights: kataHumanWeights,
		DefaultKataWeight:       katagoManager.DefaultWeightName,
		DefaultKataConfig:       katagoManager.DefaultConfigName,
		DefaultKataName:         katagoManager.DefaultBinName,
		GPUs:                    utils.GetGPUInfoFilterByUseGPUs(isCPU, &useGPUs),
	}
	b, err := json.Marshal(serverInfo)
	if err != nil {
		log.Printf("ERROR failed to json the server info: %v\n", err)
		return nil, err
	}
	_, _ = io.WriteString(session, string(b))
	return nil, nil
}

func viewConfig(session ssh.Session, args ...string) (*SSHCommandHandlerResult, error) {
	username := session.User()
	parsedOpts, err := katago.ParseRunKatagoCmd(&username, args...)
	if err != nil {
		log.Printf("ERROR failed to parse katago command: %+v\n", err)
		return nil, err
	}
	if parsedOpts.ConfigFile == nil || strings.TrimSpace(*parsedOpts.ConfigFile) == "" {
		log.Printf("ERROR failed to get config file")
		return nil, errors.New("no_config_file")
	}
	b, err := os.ReadFile(*parsedOpts.ConfigFile)
	if err != nil {
		return nil, err
	}
	_, _ = session.Write(b)
	return nil, nil
}

func copyConfig(session ssh.Session, args ...string) (*SSHCommandHandlerResult, error) {
	if len(args) == 0 {
		return nil, errors.New("no_target_file_name")
	}
	scpOpts := scpOptsType{}
	posArgs, err := flags.ParseArgs(&scpOpts, args)
	if err != nil {
		log.Printf("ERROR failed to parse scp args: %+v\n", args)
		return nil, errors.New("invalid_command_args")
	}
	if len(posArgs) == 0 {
		return nil, errors.New("no_target_file_name")
	}
	cleanName, err := katago.ValidateCustomConfigName(posArgs[0])
	if err != nil {
		return nil, err
	}
	uname := strings.TrimSpace(session.User())
	if !validUsernameRegex.MatchString(uname) {
		return nil, errors.New("invalid_username")
	}

	katagoManager := katago.GetManager(scpOpts.EngineType)
	if katagoManager == nil {
		return nil, errors.New("invalid_engine_type")
	}
	outputDir := filepath.Join(katagoManager.CustomConfigDir, uname)
	if err := os.MkdirAll(outputDir, 0755); err != nil {
		log.Printf("ERROR failed to create custom config dir %s: %+v\n", outputDir, err)
		return nil, err
	}

	data, err := io.ReadAll(io.LimitReader(session, maxUploadedConfigBytes+1))
	if err != nil {
		log.Printf("ERROR failed to read session: %+v\n", err)
		return nil, err
	}
	if len(data) > maxUploadedConfigBytes {
		return nil, errors.New("file_too_large")
	}

	tmpFile, err := os.CreateTemp(outputDir, ".scp-*.tmp")
	if err != nil {
		return nil, err
	}
	tmpName := tmpFile.Name()
	if _, err := tmpFile.Write(data); err != nil {
		_ = tmpFile.Close()
		_ = os.Remove(tmpName)
		return nil, err
	}
	if err := tmpFile.Close(); err != nil {
		_ = os.Remove(tmpName)
		return nil, err
	}
	_ = os.Chmod(tmpName, 0644)

	outputFile := filepath.Join(outputDir, cleanName)
	if err := os.Rename(tmpName, outputFile); err != nil {
		_ = os.Remove(tmpName)
		log.Printf("ERROR failed to move uploaded file: %+v\n", err)
		return nil, err
	}
	return nil, nil
}

func mergeEnv(base []string, layers ...[]string) []string {
	index := make(map[string]int, len(base)+8)
	merged := make([]string, 0, len(base)+8)
	apply := func(items []string) {
		for _, item := range items {
			eq := strings.IndexByte(item, '=')
			if eq <= 0 {
				continue
			}
			key := item[:eq]
			if pos, ok := index[key]; ok {
				merged[pos] = item
			} else {
				index[key] = len(merged)
				merged = append(merged, item)
			}
		}
	}
	apply(base)
	for _, layer := range layers {
		apply(layer)
	}
	return merged
}

func CreateRunKatagoCmd(usage string, username *string, trustedEnvs []string, args ...string) (*katago.ParsedRunKatagoCmd, *exec.Cmd, error) {
	log.Printf("katago cmd args: %+v", args)
	parsedOpts, err := katago.ParseRunKatagoCmd(username, args...)
	if err != nil {
		log.Printf("ERROR failed to parse katago command: %+v\n", err)
		return nil, nil, err
	}
	katagoManager := katago.GetManager(parsedOpts.RunkatagoOpts.EngineType)
	if katagoManager == nil {
		return parsedOpts, nil, errors.New("invalid_engine_type")
	}
	cmd, err := katagoManager.RunParsed(parsedOpts)
	if err != nil {
		return parsedOpts, nil, err
	}

	log.Printf("INFO running command for [%s]: %s", usage, cmd.Args)
	cmd.Env = mergeEnv(cmd.Env, trustedEnvs, katagoManager.RunEnvs, parsedOpts.ExtraEnvs)
	return parsedOpts, cmd, nil
}
