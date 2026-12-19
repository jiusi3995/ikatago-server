package utils

import (
	"errors"
	"log"
	"sync"

	ps "github.com/mitchellh/go-ps"
	processlib "github.com/shirou/gopsutil/v3/process"
)

type cachedCPUProc struct {
	mu   sync.Mutex
	proc *processlib.Process
}

var (
	cpuCacheMu   sync.Mutex
	cpuProcCache = make(map[int32]*cachedCPUProc)
)

func evictCPUCache(pid int32) {
	cpuCacheMu.Lock()
	delete(cpuProcCache, pid)
	cpuCacheMu.Unlock()
}

func evictCPUCacheEntry(pid int32, target *cachedCPUProc) {
	cpuCacheMu.Lock()
	if cur, ok := cpuProcCache[pid]; ok && cur == target {
		delete(cpuProcCache, pid)
	}
	cpuCacheMu.Unlock()
}

func _processMemory(pid int) (float64, error) {
	if pid <= 0 {
		return 0, errors.New("invalid pid")
	}
	p, err := processlib.NewProcess(int32(pid))
	if err != nil {
		return 0, err
	}
	memoryInfo, err := p.MemoryInfo()
	if err != nil {
		return 0, err
	}
	return float64(memoryInfo.RSS) / 1024 / 1024, nil
}

// _processCPU samples CPU% without blocking sleep by reusing gopsutil Process handles with Percent(0).
// Each cached handle has its own mutex because gopsutil's Process.Percent mutates internal fields without locking.
func _processCPU(pid int) (float64, error) {
	if pid <= 0 {
		return 0, errors.New("invalid pid")
	}
	pid32 := int32(pid)
	cpuCacheMu.Lock()
	entry, ok := cpuProcCache[pid32]
	if !ok {
		p, err := processlib.NewProcess(pid32)
		if err != nil {
			cpuCacheMu.Unlock()
			return 0, err
		}
		if len(cpuProcCache) > 512 {
			cpuProcCache = make(map[int32]*cachedCPUProc)
		}
		entry = &cachedCPUProc{proc: p}
		cpuProcCache[pid32] = entry
	}
	cpuCacheMu.Unlock()

	entry.mu.Lock()
	cpuInfo, err := entry.proc.Percent(0)
	entry.mu.Unlock()
	if err != nil {
		evictCPUCacheEntry(pid32, entry)
		return 0, err
	}
	return cpuInfo, nil
}

// SubProcessMaxMemory returns the peak RSS (MB) and owning PID across the process tree.
func SubProcessMaxMemory(pid int) (float64, int, error) {
	if pid <= 0 {
		return 0, 0, errors.New("invalid pid")
	}
	processes, err := ps.Processes()
	if err != nil {
		log.Printf("ERROR failed to get processes: %+v", err)
		return 0, 0, err
	}
	visited := make(map[int]bool, 16)
	return _subProcessMaxMemory(pid, processes, visited)
}

func _subProcessMaxMemory(pid int, processes []ps.Process, visited map[int]bool) (float64, int, error) {
	if pid <= 0 || visited[pid] {
		return 0, 0, errors.New("cycle or invalid pid")
	}
	visited[pid] = true

	maxMemoryPid := pid
	maxMem, err := _processMemory(pid)
	if err != nil {
		return 0, 0, err
	}
	for _, p := range processes {
		if p.PPid() == pid && !visited[p.Pid()] {
			mem, maxMemorySubPid, subErr := _subProcessMaxMemory(p.Pid(), processes, visited)
			if subErr != nil {
				continue
			}
			if mem > maxMem {
				maxMemoryPid = maxMemorySubPid
				maxMem = mem
			}
		}
	}
	return maxMem, maxMemoryPid, nil
}

// SubProcessMaxCPU returns the peak non-blocking CPU% and owning PID across the process tree.
func SubProcessMaxCPU(pid int) (float64, int, error) {
	if pid <= 0 {
		return 0, 0, errors.New("invalid pid")
	}
	processes, err := ps.Processes()
	if err != nil {
		log.Printf("ERROR failed to get processes: %+v", err)
		return 0, 0, err
	}
	visited := make(map[int]bool, 16)
	return _subProcessMaxCPU(pid, processes, visited)
}

func _subProcessMaxCPU(pid int, processes []ps.Process, visited map[int]bool) (float64, int, error) {
	if pid <= 0 || visited[pid] {
		return 0, 0, errors.New("cycle or invalid pid")
	}
	visited[pid] = true

	maxCPUPid := pid
	maxCPU, err := _processCPU(pid)
	if err != nil {
		return 0, 0, err
	}
	for _, p := range processes {
		if p.PPid() == pid && !visited[p.Pid()] {
			cpu, maxCPUSubPid, subErr := _subProcessMaxCPU(p.Pid(), processes, visited)
			if subErr != nil {
				continue
			}
			if cpu > maxCPU {
				maxCPUPid = maxCPUSubPid
				maxCPU = cpu
			}
		}
	}
	return maxCPU, maxCPUPid, nil
}
