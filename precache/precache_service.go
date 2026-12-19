package precache

import (
	"crypto/md5"
	"encoding/hex"
	"encoding/json"
	"io"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gofrs/flock"
	"github.com/kinfkong/ikatago-server/config"
	"github.com/kinfkong/ikatago-server/sshd"
	"github.com/kinfkong/ikatago-server/utils"
)

type Service struct {
	flock *flock.Flock
}

var serviceInstance *Service
var serviceMu sync.Mutex

func GetService() *Service {
	serviceMu.Lock()
	defer serviceMu.Unlock()
	if serviceInstance == nil {
		lockfile := filepath.Join(os.TempDir(), "ikatago-precache.lock")
		serviceInstance = &Service{
			flock: flock.New(lockfile),
		}
	}
	return serviceInstance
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

func (service *Service) getCmdKey(cmd PrecacheCommand, runnableCmd *exec.Cmd) string {
	key := cmd.Cmd + ":" + strings.Join(cmd.GtpCmds, ",")
	key += ":" + strings.Join(runnableCmd.Args, ",")
	for _, arg := range runnableCmd.Args {
		if _, err := os.Stat(arg); err == nil {
			if m, err := md5sumOfFile(arg); err == nil {
				key += ":" + m
			}
		}
	}
	hash := md5.Sum([]byte(key))
	return hex.EncodeToString(hash[:])
}

func (service *Service) runPrecacheCommand(cmd PrecacheCommand) error {
	log.Printf("waiting lock for precache command: %+v", cmd.Cmd)
	if err := service.flock.Lock(); err != nil {
		return err
	}
	defer service.flock.Unlock()

	_, runnableCmd, err := sshd.CreateRunKatagoCmd("precache", nil, nil, strings.Fields(cmd.Cmd)...)
	if err != nil {
		log.Printf("failed to create precache command: %+v", err)
		return err
	}
	log.Printf("Actual command: %+v", strings.Join(runnableCmd.Args, " "))
	key := service.getCmdKey(cmd, runnableCmd)
	log.Printf("precache command key: %+v", key)

	successFile := key + ".done"
	if fileInfo, err := os.Stat(successFile); err == nil {
		if time.Since(fileInfo.ModTime()) < time.Hour*24 {
			log.Printf("precache command is already done within 24 hours, skip it")
			return nil
		}
		_ = os.Remove(successFile)
	}
	outputReader, err := runnableCmd.StdoutPipe()
	if err != nil {
		log.Printf("failed to get stdout pipe: %+v", err)
		return err
	}
	stderrReader, err := runnableCmd.StderrPipe()
	if err != nil {
		_ = outputReader.Close()
		log.Printf("failed to get stderr pipe: %+v", err)
		return err
	}
	inputWriter, err := runnableCmd.StdinPipe()
	if err != nil {
		_ = outputReader.Close()
		_ = stderrReader.Close()
		log.Printf("failed to get stdin pipe: %+v", err)
		return err
	}

	utils.ConfigureCmdProcessGroup(runnableCmd)
	startedAt := time.Now()
	if err := runnableCmd.Start(); err != nil {
		_ = inputWriter.Close()
		_ = outputReader.Close()
		_ = stderrReader.Close()
		log.Printf("failed to start precache command: %+v", err)
		return err
	}

	var ioWG sync.WaitGroup
	ioWG.Add(2)
	go func() {
		defer ioWG.Done()
		buf := make([]byte, 4096)
		for {
			n, rerr := stderrReader.Read(buf)
			if n > 0 {
				log.Printf("precache stderr: %s", string(buf[:n]))
			}
			if rerr != nil {
				return
			}
		}
	}()
	go func() {
		defer ioWG.Done()
		buf := make([]byte, 4096)
		for {
			n, rerr := outputReader.Read(buf)
			if n > 0 {
				log.Printf("precache output: %s", string(buf[:n]))
			}
			if rerr != nil {
				return
			}
		}
	}()

	go func() {
		for _, gtpcmd := range cmd.GtpCmds {
			_, _ = inputWriter.Write([]byte(gtpcmd + "\n"))
		}
		_, _ = inputWriter.Write([]byte("quit\n"))
		_ = inputWriter.Close()
	}()

	var running atomic.Bool
	running.Store(true)
	doneCh := make(chan struct{})
	go func() {
		ticker := time.NewTicker(10 * time.Second)
		defer ticker.Stop()
		for running.Load() {
			select {
			case <-doneCh:
				return
			case <-ticker.C:
				if time.Since(startedAt) > time.Minute*60 {
					log.Printf("precache command is running for more than 60 minutes, kill it")
					if runnableCmd.Process != nil {
						_ = utils.KillProcessAndChildren(runnableCmd.Process.Pid)
					}
					return
				}
				log.Printf("precache command is still running: cmd=%+v", cmd.Cmd)
			}
		}
	}()

	ioWG.Wait()
	err = runnableCmd.Wait()
	endedAt := time.Now()
	running.Store(false)
	close(doneCh)

	if err != nil {
		log.Printf("failed to run precache command: %+v", err)
		return err
	}

	type FileContentObject struct {
		ServerConfig string        `json:"server_config"`
		Cmd          string        `json:"cmd"`
		GtpCmds      []string      `json:"gtp_cmds"`
		StartedAt    time.Time     `json:"started_at"`
		EndedAt      time.Time     `json:"ended_at"`
		Duration     time.Duration `json:"duration"`
	}
	fileContent := FileContentObject{
		ServerConfig: config.GetConfig().ConfigFileUsed(),
		Cmd:          cmd.Cmd,
		GtpCmds:      cmd.GtpCmds,
		StartedAt:    startedAt,
		EndedAt:      endedAt,
		Duration:     time.Duration(endedAt.Sub(startedAt).Milliseconds()),
	}
	content, _ := json.MarshalIndent(fileContent, "", "  ")
	if err := os.WriteFile(successFile, append(content, '\n'), 0644); err != nil {
		log.Printf("failed to write success file: %+v", err)
	}
	log.Printf("successfully run precache command: %+v", cmd.Cmd)
	return nil
}

func (service *Service) RunPrecaches() {
	enabled := config.GetConfig().GetBool("precache.enable")
	if !enabled {
		log.Printf("precache is not enabled")
		return
	}
	precacheConfigValue := config.GetConfig().Sub("precache")
	if precacheConfigValue == nil {
		log.Printf("no precache commands")
		return
	}
	type PrecacheConfig struct {
		Cmds []PrecacheCommand `yaml:"cmds"`
	}
	precacheConfig := PrecacheConfig{}
	if err := precacheConfigValue.Unmarshal(&precacheConfig); err != nil {
		log.Printf("ERROR failed to parse precache commands: %v", err)
		return
	}
	for {
		for _, cmd := range precacheConfig.Cmds {
			if err := service.runPrecacheCommand(cmd); err != nil {
				log.Printf("failed to run precache command[%s]: with error: %+v", cmd.Cmd, err)
			}
		}
		time.Sleep(time.Minute * 15)
	}
}
