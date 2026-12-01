
package telemetry

import (
	"context"
	"runtime"
	"time"
	"github.com/shirou/gopsutil/v3/cpu"
	"github.com/shirou/gopsutil/v3/process"
	"github.com/shirou/gopsutil/v3/mem"
	"github.com/shirou/gopsutil/v3/disk"
	"github.com/shirou/gopsutil/v3/net"
	"os"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"go-duck-hybrid-test/cache"
	"go-duck-hybrid-test/config"
)

var (
	cgroupCPULock     sync.Mutex
	lastCgroupTime    time.Time
	lastCgroupUsageNs uint64
)

type SystemMetrics struct {
	Uptime           string  `json:"uptime"`
	StartTime        string  `json:"start_time"`
	ProcessCPUUsage  float64 `json:"process_cpu_usage"`
	SystemCPUUsage   float64 `json:"system_cpu_usage"`
	PodCPULimitPct   float64 `json:"pod_cpu_limit_pct"`
	IsPodCPULimited  bool    `json:"is_pod_cpu_limited"`
	CPUThreadsUsage  []float64 `json:"cpu_threads_usage"`
	SystemCPUCount   int     `json:"system_cpu_count"`
	ProcessFilesOpen int32   `json:"process_files_open"`
	
	TotalMemMB       uint64  `json:"total_mem_mb"`
	HeapAllocMB      uint64  `json:"heap_alloc_mb"`
	HeapSysMB        uint64  `json:"heap_sys_mb"`
	NumGC            uint32  `json:"num_gc"`
	PauseTotalMs     uint64  `json:"gc_pause_total_ms"`
	Goroutines       int     `json:"goroutines"`

	RedisStatus      string  `json:"redis_status"`
	RedisVersion     string  `json:"redis_version"`
	RedisConnected   bool    `json:"redis_connected"`
	RedisMemoryUsed  string  `json:"redis_memory_used"`
	CacheHits        uint64  `json:"cache_hits"`
	CacheMisses      uint64  `json:"cache_misses"`
	CacheType        string  `json:"cache_type"`

	// Disk usage is sampled from the container's root filesystem -- in
	// Kubernetes this reflects the pod's writable layer/emptyDir, not host
	// disk capacity, which is exactly what an operator debugging a specific
	// pod wants to see.
	DiskTotalMB uint64  `json:"disk_total_mb"`
	DiskUsedMB  uint64  `json:"disk_used_mb"`
	DiskUsedPct float64 `json:"disk_used_pct"`

	// Network counters are cumulative since the process started (standard
	// /proc/net/dev semantics), not an instantaneous rate. A consumer that
	// wants throughput must sample this endpoint twice and divide the delta
	// by the elapsed time -- deliberately not computed here, since "rate"
	// implies a polling interval this package has no opinion on.
	NetBytesSent uint64 `json:"net_bytes_sent"`
	NetBytesRecv uint64 `json:"net_bytes_recv"`
}

func getContainerMemoryLimit() uint64 {
	// Check cgroup v2
	if data, err := os.ReadFile("/sys/fs/cgroup/memory.max"); err == nil {
		val := strings.TrimSpace(string(data))
		if val != "max" && val != "" {
			if limit, err := strconv.ParseUint(val, 10, 64); err == nil {
				return limit
			}
		}
	}
	// Check cgroup v1
	if data, err := os.ReadFile("/sys/fs/cgroup/memory/memory.limit_in_bytes"); err == nil {
		val := strings.TrimSpace(string(data))
		if limit, err := strconv.ParseUint(val, 10, 64); err == nil {
			// Some systems report an absurdly high number (e.g. 9223372036854771712) for "no limit"
			if limit < 9000000000000000000 {
				return limit
			}
		}
	}
	return 0
}

func getCgroupCPUUsageNs() (uint64, error) {
	// try v2
	if data, err := os.ReadFile("/sys/fs/cgroup/cpu.stat"); err == nil {
		lines := strings.Split(string(data), "\n")
		for _, line := range lines {
			if strings.HasPrefix(line, "usage_usec") {
				parts := strings.Fields(line)
				if len(parts) == 2 {
					if usec, err := strconv.ParseUint(parts[1], 10, 64); err == nil {
						return usec * 1000, nil // to nanoseconds
					}
				}
			}
		}
	}
	// try v1
	if data, err := os.ReadFile("/sys/fs/cgroup/cpuacct/cpuacct.usage"); err == nil {
		val := strings.TrimSpace(string(data))
		if ns, err := strconv.ParseUint(val, 10, 64); err == nil {
			return ns, nil
		}
	}
	return 0, fmt.Errorf("not found")
}

func getCgroupCPULimitCores() float64 {
	// check v2
	if data, err := os.ReadFile("/sys/fs/cgroup/cpu.max"); err == nil {
		parts := strings.Fields(strings.TrimSpace(string(data)))
		if len(parts) == 2 && parts[0] != "max" {
			max, err1 := strconv.ParseFloat(parts[0], 64)
			period, err2 := strconv.ParseFloat(parts[1], 64)
			if err1 == nil && err2 == nil && period > 0 {
				return max / period
			}
		}
	}
	// check v1
	if quotaData, err := os.ReadFile("/sys/fs/cgroup/cpu/cpu.cfs_quota_us"); err == nil {
		quotaStr := strings.TrimSpace(string(quotaData))
		if quotaStr != "-1" {
			if quota, err := strconv.ParseFloat(quotaStr, 64); err == nil {
				if periodData, err := os.ReadFile("/sys/fs/cgroup/cpu/cpu.cfs_period_us"); err == nil {
					if period, err := strconv.ParseFloat(strings.TrimSpace(string(periodData)), 64); err == nil && period > 0 {
						return quota / period
					}
				}
			}
		}
	}
	return 0
}

func CollectSystemMetrics() SystemMetrics {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)

	cpuPercent, _ := cpu.Percent(0, false)
	threadsPercent, _ := cpu.Percent(0, true)
	sysCPU := 0.0
	if len(cpuPercent) > 0 {
		sysCPU = cpuPercent[0]
	}
	
	p, err := process.NewProcess(int32(os.Getpid()))
	procCPU := 0.0
	var openFiles int32 = 0
	if err == nil {
		procCPU, _ = p.CPUPercent()
		files, _ := p.OpenFiles()
		openFiles = int32(len(files))
	}

	vMem, _ := mem.VirtualMemory()
	totalMemMB := uint64(0)
	
	// 1. Try Kubernetes / Docker Cgroup Limits first
	cgroupLimitBytes := getContainerMemoryLimit()
	if cgroupLimitBytes > 0 {
		totalMemMB = cgroupLimitBytes / 1024 / 1024
	} else if vMem != nil {
		// 2. Fallback to underlying physical host memory
		totalMemMB = vMem.Total / 1024 / 1024
	}

	appMetrics := GetGlobalMetrics()
	uptime := time.Since(appMetrics.StartTime)
	
	uptimeStr := fmt.Sprintf("%d days, %d hours, %d minutes", 
		int(uptime.Hours())/24, int(uptime.Hours())%24, int(uptime.Minutes())%60)

	podCPULimitPct := 0.0
	isPodCPULimited := false
	
	limitCores := getCgroupCPULimitCores()
	if limitCores > 0 {
		isPodCPULimited = true
		cgroupCPULock.Lock()
		usageNs, err := getCgroupCPUUsageNs()
		now := time.Now()
		if err == nil {
			if !lastCgroupTime.IsZero() && usageNs > lastCgroupUsageNs {
				timeDelta := float64(now.Sub(lastCgroupTime).Nanoseconds())
				usageDelta := float64(usageNs - lastCgroupUsageNs)
				if timeDelta > 0 {
					coresUsed := usageDelta / timeDelta
					podCPULimitPct = (coresUsed / limitCores) * 100.0
				}
			}
			lastCgroupUsageNs = usageNs
			lastCgroupTime = now
		}
		cgroupCPULock.Unlock()
	}

	redisStatus := "Disabled"
	redisVersion := "N/A"
	redisConnected := false
	redisMemoryUsed := "N/A"
	cacheType := "Redis"

	if config.GetConfig().GoDuck.Cache.Valkey.Enabled {
		cacheType = "Valkey"
	}

	if cache.RedisClient != nil {
		redisCtx, redisCancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		if err := cache.RedisClient.Ping(redisCtx).Err(); err == nil {
			redisConnected = true
			redisStatus = "Connected"
			if info, err := cache.RedisClient.Info(redisCtx, "all").Result(); err == nil {
				lines := strings.Split(info, "\r\n")
				for _, line := range lines {
					if strings.HasPrefix(line, "redis_version:") {
						redisVersion = strings.TrimPrefix(line, "redis_version:")
					}
					if strings.HasPrefix(line, "valkey_version:") {
						redisVersion = strings.TrimPrefix(line, "valkey_version:")
					}
					if strings.HasPrefix(line, "used_memory_human:") {
						redisMemoryUsed = strings.TrimPrefix(line, "used_memory_human:")
					}
				}
			}
		} else {
			redisStatus = "Disconnected"
		}
		redisCancel()
	}

	diskTotalMB := uint64(0)
	diskUsedMB := uint64(0)
	diskUsedPct := 0.0
	if diskStat, err := disk.Usage("/"); err == nil {
		diskTotalMB = diskStat.Total / 1024 / 1024
		diskUsedMB = diskStat.Used / 1024 / 1024
		diskUsedPct = diskStat.UsedPercent
	}

	netBytesSent := uint64(0)
	netBytesRecv := uint64(0)
	if netStats, err := net.IOCounters(false); err == nil && len(netStats) > 0 {
		netBytesSent = netStats[0].BytesSent
		netBytesRecv = netStats[0].BytesRecv
	}

	return SystemMetrics{
		Uptime:           uptimeStr,
		StartTime:        appMetrics.StartTime.Format(time.RFC1123),
		ProcessCPUUsage:  procCPU,
		SystemCPUUsage:   sysCPU,
		PodCPULimitPct:   podCPULimitPct,
		IsPodCPULimited:  isPodCPULimited,
		CPUThreadsUsage:  threadsPercent,
		SystemCPUCount:   runtime.NumCPU(),
		ProcessFilesOpen: openFiles,
		TotalMemMB:       totalMemMB,
		HeapAllocMB:      m.HeapAlloc / 1024 / 1024,
		HeapSysMB:        m.HeapSys / 1024 / 1024,
		NumGC:            m.NumGC,
		PauseTotalMs:     m.PauseTotalNs / 1000000,
		Goroutines:       runtime.NumGoroutine(),
		RedisStatus:      redisStatus,
		RedisVersion:     redisVersion,
		RedisConnected:   redisConnected,
		RedisMemoryUsed:  redisMemoryUsed,
		CacheHits:        atomic.LoadUint64(&cache.CacheHits),
		CacheMisses:      atomic.LoadUint64(&cache.CacheMisses),
		CacheType:        cacheType,
		DiskTotalMB:      diskTotalMB,
		DiskUsedMB:       diskUsedMB,
		DiskUsedPct:      diskUsedPct,
		NetBytesSent:     netBytesSent,
		NetBytesRecv:     netBytesRecv,
	}
}
