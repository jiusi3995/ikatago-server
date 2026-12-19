package utils

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jaypipes/ghw"
	"github.com/jaypipes/ghw/pkg/pci"
	"github.com/jaypipes/pcidb"
)

type HardwareInfo struct {
	GPU    *ghw.GPUInfo    `json:"gpu"`
	CPU    *ghw.CPUInfo    `json:"cpu"`
	Block  *ghw.BlockInfo  `json:"block"`
	Memory *ghw.MemoryInfo `json:"memory"`
}

type GPUInfo struct {
	GPUs []string `json:"gpus"`
}

var (
	hardwareMu              sync.Mutex
	gHardwareInfo           *HardwareInfo
	gGPUInfo                *GPUInfo
	gCPUInfo                *GPUInfo
	sysfsPCIDir             = "/sys/bus/pci/devices"
	disableNvidiaSMIForTest = false
)

func ResetHardwareCacheForTest() {
	hardwareMu.Lock()
	gHardwareInfo = nil
	gGPUInfo = nil
	gCPUInfo = nil
	hardwareMu.Unlock()
}

func makeSyntheticGraphicsCard(name string) *ghw.GraphicsCard {
	return &ghw.GraphicsCard{
		DeviceInfo: &pci.Device{
			Product:              &pcidb.Product{Name: name},
			Vendor:               &pcidb.Vendor{},
			Subsystem:            &pcidb.Product{},
			Class:                &pcidb.Class{},
			Subclass:             &pcidb.Subclass{},
			ProgrammingInterface: &pcidb.ProgrammingInterface{},
		},
	}
}

func GetGPUInfo(useGPUs *string) []string {
	hardwareMu.Lock()
	if gGPUInfo != nil {
		res := append([]string(nil), gGPUInfo.GPUs...)
		hardwareMu.Unlock()
		return res
	}
	hardwareMu.Unlock()

	hardwareInfo := GetHardwareInfo(useGPUs)
	gpus := make([]string, 0)
	if hardwareInfo != nil && hardwareInfo.GPU != nil && hardwareInfo.GPU.GraphicsCards != nil {
		for _, card := range hardwareInfo.GPU.GraphicsCards {
			if card == nil || card.DeviceInfo == nil || card.DeviceInfo.Product == nil {
				continue
			}
			gpus = append(gpus, card.DeviceInfo.Product.Name)
		}
	}

	hardwareMu.Lock()
	if gGPUInfo == nil {
		gGPUInfo = &GPUInfo{GPUs: gpus}
	}
	res := append([]string(nil), gGPUInfo.GPUs...)
	hardwareMu.Unlock()
	return res
}

func GetCPUInfo(useGPUs *string) []string {
	hardwareMu.Lock()
	if gCPUInfo != nil {
		res := append([]string(nil), gCPUInfo.GPUs...)
		hardwareMu.Unlock()
		return res
	}
	hardwareMu.Unlock()

	hardwareInfo := GetHardwareInfo(useGPUs)
	cpus := make([]string, 0)
	if hardwareInfo != nil && hardwareInfo.CPU != nil && hardwareInfo.CPU.Processors != nil {
		for _, processor := range hardwareInfo.CPU.Processors {
			for range processor.Cores {
				cpus = append(cpus, "CPU")
			}
		}
	}

	hardwareMu.Lock()
	if gCPUInfo == nil {
		gCPUInfo = &GPUInfo{GPUs: cpus}
	}
	res := append([]string(nil), gCPUInfo.GPUs...)
	hardwareMu.Unlock()
	return res
}

func GetGPUInfoFilterByUseGPUs(isCPU bool, useGPUs *string) []string {
	var gpus []string
	if isCPU {
		gpus = GetCPUInfo(useGPUs)
	} else {
		gpus = GetGPUInfo(useGPUs)
	}

	if useGPUs == nil || strings.TrimSpace(*useGPUs) == "" {
		return gpus
	}
	filteredGPUs := make([]string, 0)
	useGPUslice := strings.Split(*useGPUs, ",")
	for _, useGPU := range useGPUslice {
		tok := strings.TrimSpace(useGPU)
		if tok == "" {
			continue
		}
		gpuIndex, err := strconv.Atoi(tok)
		if err == nil && gpuIndex >= 0 && gpuIndex < len(gpus) {
			filteredGPUs = append(filteredGPUs, gpus[gpuIndex])
		}
	}
	return filteredGPUs
}

func GetHardwareInfo(useGPUs *string) *HardwareInfo {
	hardwareMu.Lock()
	if gHardwareInfo != nil {
		cached := gHardwareInfo
		hardwareMu.Unlock()
		return cached
	}
	hardwareMu.Unlock()

	hardwareInfo := &HardwareInfo{}
	gpu, err := interceptGPUInfo(useGPUs)
	if gpu == nil {
		gpu, err = ghw.GPU(ghw.WithDisableWarnings())
	}
	if err == nil && gpu != nil {
		hardwareInfo.GPU = gpu
	}

	if overrideName := os.Getenv("OVERRIDE_GPU_NAME"); overrideName != "" {
		if hardwareInfo.GPU != nil && hardwareInfo.GPU.GraphicsCards != nil {
			for _, card := range hardwareInfo.GPU.GraphicsCards {
				if card == nil || card.DeviceInfo == nil || card.DeviceInfo.Product == nil {
					continue
				}
				if strings.HasPrefix(card.DeviceInfo.Product.Name, "$") {
					continue
				}
				card.DeviceInfo.Product.Name = overrideName
			}
		}
	}

	if cpu, err := ghw.CPU(ghw.WithDisableWarnings()); err == nil {
		hardwareInfo.CPU = cpu
	}

	hardwareMu.Lock()
	if gHardwareInfo == nil {
		gHardwareInfo = hardwareInfo
	}
	cached := gHardwareInfo
	hardwareMu.Unlock()
	return cached
}

func detectLinuxNvidiaGPUs() []string {
	if disableNvidiaSMIForTest {
		return nil
	}
	smiPath, err := exec.LookPath("nvidia-smi")
	if err != nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, smiPath, "--query-gpu=name", "--format=csv,noheader")
	out, err := cmd.Output()
	if err != nil {
		return nil
	}
	names := make([]string, 0)
	for _, line := range strings.Split(string(out), "\n") {
		name := strings.TrimSpace(line)
		if name != "" {
			names = append(names, name)
		}
	}
	return names
}

func tpuNameFromDeviceID(devID string) string {
	switch strings.ToLower(strings.TrimSpace(devID)) {
	case "0x006e", "0x006f":
		return "TPU v6e (PJRT)"
	case "0x0063", "0x0064":
		return "TPU v5e (PJRT)"
	case "0x0062":
		return "TPU v5p (PJRT)"
	case "0x005e", "0x0056":
		return "TPU v4 (PJRT)"
	case "0x0027":
		return "TPU v2/v3 (PJRT)"
	default:
		return fmt.Sprintf("TPU %s (PJRT)", strings.ToLower(strings.TrimSpace(devID)))
	}
}

func detectLinuxTPUsFromSysfs(pciRoot string) []string {
	entries, err := os.ReadDir(pciRoot)
	if err != nil {
		return nil
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Name() < entries[j].Name() })
	tpus := make([]string, 0)
	for _, ent := range entries {
		devDir := filepath.Join(pciRoot, ent.Name())
		vendorBytes, err := os.ReadFile(filepath.Join(devDir, "vendor"))
		if err != nil {
			continue
		}
		if strings.ToLower(strings.TrimSpace(string(vendorBytes))) != "0x1ae0" {
			continue
		}
		if classBytes, err := os.ReadFile(filepath.Join(devDir, "class")); err == nil {
			cls := strings.ToLower(strings.TrimSpace(string(classBytes)))
			if strings.HasPrefix(cls, "0x01") || strings.HasPrefix(cls, "0x02") {
				continue
			}
		}
		devBytes, err := os.ReadFile(filepath.Join(devDir, "device"))
		if err != nil {
			continue
		}
		devID := strings.TrimSpace(string(devBytes))
		if devID == "" {
			continue
		}
		tpus = append(tpus, tpuNameFromDeviceID(devID))
	}
	return tpus
}

func interceptGPUInfo(useGPUs *string) (*ghw.GPUInfo, error) {
	if runtime.GOOS == "darwin" {
		return &ghw.GPUInfo{
			GraphicsCards: []*ghw.GraphicsCard{
				makeSyntheticGraphicsCard("Apple M1 2020"),
				makeSyntheticGraphicsCard("Apple M1 2020"),
			},
		}, nil
	}
	if runtime.GOOS == "linux" {
		if names := detectLinuxNvidiaGPUs(); len(names) > 0 {
			cards := make([]*ghw.GraphicsCard, 0, len(names))
			for _, name := range names {
				cards = append(cards, makeSyntheticGraphicsCard(name))
			}
			return &ghw.GPUInfo{GraphicsCards: cards}, nil
		}
		if tpus := detectLinuxTPUsFromSysfs(sysfsPCIDir); len(tpus) > 0 {
			cards := make([]*ghw.GraphicsCard, 0, len(tpus))
			for _, name := range tpus {
				cards = append(cards, makeSyntheticGraphicsCard(name))
			}
			return &ghw.GPUInfo{GraphicsCards: cards}, nil
		}
		return nil, nil
	}
	return nil, nil
}
