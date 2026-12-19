package daemon

import (
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kinfkong/ikatago-server/config"
	"github.com/kinfkong/ikatago-server/event"
	"github.com/kinfkong/ikatago-server/nat"
	"github.com/kinfkong/ikatago-server/utils"
	uuid "github.com/satori/go.uuid"
)

type HeartBeatCommandHandler func(*ResponseCommand) error

type Service struct {
	canContribute  atomic.Bool
	openFilesMu    sync.Mutex
	numOfOpenFiles *int64
	queue          *utils.MB
	PlatformName   string
	workerID       string
	handlers       map[string]HeartBeatCommandHandler
}

var serviceInstance *Service
var serviceMu sync.Mutex

func GetService() *Service {
	serviceMu.Lock()
	defer serviceMu.Unlock()

	if serviceInstance == nil {
		serviceInstance = &Service{
			workerID: uuid.NewV4().String(),
			queue:    utils.NewMB(4096),
			handlers: make(map[string]HeartBeatCommandHandler),
		}
		serviceInstance.handlers["kill"] = KillCommandHandler
		serviceInstance.handlers["preload-katago"] = PreloadKatagoCommandHandler
		_ = event.GetService().Subscribe(event.EventRunningCommandStatusChanged, serviceInstance.RunningCommandStatusChangedHandler)
	}
	return serviceInstance
}

func (service *Service) RunningCommandStatusChangedHandler(runningCommands []utils.CommandInfo) {
	workerData, err := service.constructWorkerData(runningCommands)
	if err != nil || workerData == nil {
		log.Printf("ERROR failed to create worker data")
	} else {
		workerData.Important = true
		_ = service.AddToQueue(*workerData)
	}
}

func (service *Service) IsDaemonAvailable() bool {
	port := config.GetConfig().Get("daemon.port")
	if port == nil {
		return false
	}
	v, err := utils.GetJSONIntNumber(port)
	return err == nil && v > 0
}

func checkConnection(url string) error {
	client := utils.NewHTTPClient(20 * time.Second)
	res, err := client.Head(url)
	if err != nil {
		log.Printf("ERROR failed to check connection: %+v for url: %s", err, url)
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return errors.New("invalid_status")
	}
	return nil
}

func (service *Service) CheckCanContribute() (bool, error) {
	if err := checkConnection("https://katagotraining.org"); err != nil {
		service.canContribute.Store(false)
		return false, err
	}
	if err := checkConnection("https://media.katagotraining.org/uploaded/networks/models/kata1/kata1-b60c320-s6220126976-d2925574164.bin.gz"); err != nil {
		service.canContribute.Store(false)
		return false, err
	}
	service.canContribute.Store(true)
	return true, nil
}

func countOpenFiles() *int64 {
	if runtime.GOOS == "windows" {
		return nil
	}
	if runtime.GOOS == "linux" {
		if entries, err := os.ReadDir("/proc/self/fd"); err == nil {
			num := int64(len(entries))
			return &num
		}
	}
	out, err := exec.Command("lsof", "-p", strconv.Itoa(os.Getpid())).Output()
	if err != nil {
		log.Printf("failed to get fds: %+v\n", err)
		return nil
	}
	lines := strings.Split(string(out), "\n")
	num := int64(len(lines) - 1)
	return &num
}

func (service *Service) CountOpenFiles() {
	result := countOpenFiles()
	service.openFilesMu.Lock()
	service.numOfOpenFiles = result
	service.openFilesMu.Unlock()
}

func (service *Service) getNumOfOpenFiles() *int64 {
	service.openFilesMu.Lock()
	defer service.openFilesMu.Unlock()
	if service.numOfOpenFiles == nil {
		return nil
	}
	v := *service.numOfOpenFiles
	return &v
}

func (service *Service) constructWorkerData(runningCommands []utils.CommandInfo) (*WorkerData, error) {
	extraInfo := make(map[string]interface{})
	natProvider, err := nat.GetNatProvider()
	if err == nil {
		natInfo, err := natProvider.GetInfo()
		if err == nil {
			extraInfo["nat"] = map[string]interface{}{
				"host": natInfo.Host,
				"port": natInfo.Port,
			}
		}
	}
	useGPUs := config.GetUseGPUs()
	isCPU := config.GetConfig().GetBool("isCPU")
	if len(useGPUs) > 0 {
		extraInfo["useGPUs"] = useGPUs
	}
	extraInfo["canContribute"] = service.canContribute.Load()
	extraInfo["numOfOpenFiles"] = service.getNumOfOpenFiles()
	failedCommandInfos := utils.GetCmdManager().FetchFailedCommands()
	failedCommands := make([]string, 0, len(failedCommandInfos))
	for _, fcmd := range failedCommandInfos {
		errorMessage := ""
		if fcmd.CmdError != nil {
			errorMessage = *fcmd.CmdError
		}
		cmd := fmt.Sprintf("[%s] %s", errorMessage, strings.Join(fcmd.Args, " "))
		failedCommands = append(failedCommands, cmd)
	}
	workerData := WorkerData{
		ID:              service.workerID,
		WorkerType:      "ikatago-server",
		Timestamp:       time.Now(),
		GPUs:            utils.GetGPUInfoFilterByUseGPUs(isCPU, &useGPUs),
		RunningCommands: runningCommands,
		ExtraInfo:       extraInfo,
		FailedCommands:  failedCommands,
	}
	return &workerData, nil
}

func (service *Service) StartDaemonReport() {
	log.Printf("Daemon report started with worker: %s", service.workerID)
	var lastContributeCheckAt *time.Time
	go func() {
		c := 0
		for {
			now := time.Now()
			if lastContributeCheckAt == nil || lastContributeCheckAt.Before(time.Now().Add(-2*time.Hour)) {
				lastContributeCheckAt = &now
				go service.CheckCanContribute()
				go service.CountOpenFiles()
			}
			workerData, err := service.constructWorkerData(utils.GetCmdManager().GetAllCmdInfo(true))
			if err != nil || workerData == nil {
				log.Printf("ERROR failed to create worker data")
			} else {
				c++
				if c >= 20 {
					log.Printf("worker id: [%s] gpus[%s] still trying to add message to queue", service.workerID, config.GetUseGPUs())
					c = 0
				}
				_ = service.AddToQueue(*workerData)
			}
			time.Sleep(time.Second)
		}
	}()
	failedCount := 0
	c := 0
	for {
		batchData := service.queue.WaitTimeoutOrMax(time.Second, 100)
		if len(batchData) > 0 {
			c++
			if c >= 20 {
				log.Printf("worker id: [%s] gpus[%s] forwarding: %d messages", service.workerID, config.GetUseGPUs(), len(batchData))
				c = 0
			}
			data, _ := json.Marshal(batchData)
			response, err := service.doSendWithRetry(data)
			if err != nil {
				log.Printf("ERROR failed to send data by worker id: [%s] gpus[%s]", service.workerID, config.GetUseGPUs())
				failedCount++
			} else {
				_ = service.handleHeartbeatResponse(response)
				failedCount = 0
			}
			if failedCount >= 1 {
				for i := 0; i < failedCount; i++ {
					log.Printf("worker id: [%s] gpus[%s] left [%v] seconds to sleep", service.workerID, config.GetUseGPUs(), failedCount-i)
					time.Sleep(time.Second)
				}
			}
		} else {
			c++
			if c >= 20 {
				log.Printf("worker id: [%s] gpus[%s] forwarding: %d messages", service.workerID, config.GetUseGPUs(), len(batchData))
				c = 0
			}
		}
	}
}

func (service *Service) handleHeartbeatResponse(response string) error {
	workerResponse := WorkerResponse{}
	if err := json.Unmarshal([]byte(response), &workerResponse); err != nil {
		log.Printf("ERROR failed to unmarshal response: %v", err)
		return err
	}
	commands := workerResponse.Commands
	for i, command := range commands {
		if command.WorkerID != service.workerID {
			continue
		}
		handler := service.handlers[command.Command]
		if handler == nil {
			continue
		}
		cmdCopy := commands[i]
		go handler(&cmdCopy)
	}
	return nil
}

func (service *Service) doSendWithRetry(data []byte) (string, error) {
	daemonPort := config.GetConfig().GetInt("daemon.port")
	daemonReportUrl := "http://localhost:" + strconv.Itoa(daemonPort) + "/api/worker/data"
	response := ""
	for i := 0; i < 3; i++ {
		var err error
		response, err = utils.DoHTTPRequest("POST", daemonReportUrl, map[string]string{
			"Content-Type": "application/json",
		}, data)
		if err != nil {
			log.Printf("ERROR failed to send request")
			time.Sleep(100 * time.Millisecond)
		} else {
			return response, nil
		}
	}
	return response, errors.New("failed to send requests")
}

func (service *Service) AddToQueue(data interface{}) error {
	if err := service.queue.Add(data); err != nil {
		log.Printf("ERROR failed to add data to queue: data:%v error: %v", data, err)
		return errors.New("failed_add_data_to_queue")
	}
	return nil
}
