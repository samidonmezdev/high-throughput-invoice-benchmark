package invoices

import (
	"sync"
	"syscall"
	"time"
)

type Stats struct {
	Processed   int64
	Total       int64
	CurrentOps  float64
	AvgOps      float64
	Elapsed     time.Duration
	ETA         time.Duration
	ProgressPct float64
}

type ThroughputTracker struct {
	mu            sync.Mutex
	targetTotal   int64
	startTime     time.Time
	lastCheckTime time.Time
	processed     int64
}

func NewThroughputTracker(targetTotal int64) *ThroughputTracker {
	now := time.Now()
	return &ThroughputTracker{
		targetTotal:   targetTotal,
		startTime:     now,
		lastCheckTime: now,
		processed:     0,
	}
}

func (t *ThroughputTracker) Update(count int64) Stats {
	t.mu.Lock()
	defer t.mu.Unlock()

	t.processed += count
	now := time.Now()
	elapsed := now.Sub(t.startTime)
	windowElapsed := now.Sub(t.lastCheckTime)

	var currentOps float64
	if windowElapsed > 0 {
		currentOps = float64(count) / windowElapsed.Seconds()
	}

	var avgOps float64
	if elapsed > 0 {
		avgOps = float64(t.processed) / elapsed.Seconds()
	}

	var eta time.Duration
	remaining := t.targetTotal - t.processed
	if remaining > 0 && avgOps > 0 {
		eta = time.Duration(float64(remaining)/avgOps) * time.Second
	}

	var progressPct float64
	if t.targetTotal > 0 {
		progressPct = (float64(t.processed) / float64(t.targetTotal)) * 100
		if progressPct > 100 {
			progressPct = 100
		}
	} else {
		progressPct = 100
	}

	t.lastCheckTime = now

	return Stats{
		Processed:   t.processed,
		Total:       t.targetTotal,
		CurrentOps:  currentOps,
		AvgOps:      avgOps,
		Elapsed:     elapsed,
		ETA:         eta,
		ProgressPct: progressPct,
	}
}

type ResourceMonitor struct {
	startTime  time.Time
	startUsage syscall.Rusage
}

func NewResourceMonitor() *ResourceMonitor {
	var usage syscall.Rusage
	_ = syscall.Getrusage(syscall.RUSAGE_SELF, &usage)
	return &ResourceMonitor{
		startTime:  time.Now(),
		startUsage: usage,
	}
}

func (m *ResourceMonitor) Stop() (peakMemoryMB float64, avgCPUPercent float64) {
	elapsed := time.Since(m.startTime).Seconds()
	var usage syscall.Rusage
	_ = syscall.Getrusage(syscall.RUSAGE_SELF, &usage)

	// In Linux, Maxrss is reported in kilobytes
	peakMemoryMB = float64(usage.Maxrss) / 1024.0

	startCPUTime := float64(m.startUsage.Utime.Sec) + float64(m.startUsage.Utime.Usec)/1e6 +
		float64(m.startUsage.Stime.Sec) + float64(m.startUsage.Stime.Usec)/1e6
	endCPUTime := float64(usage.Utime.Sec) + float64(usage.Utime.Usec)/1e6 +
		float64(usage.Stime.Sec) + float64(usage.Stime.Usec)/1e6

	cpuDelta := endCPUTime - startCPUTime
	if elapsed > 0 {
		avgCPUPercent = (cpuDelta / elapsed) * 100.0
	}
	return peakMemoryMB, avgCPUPercent
}
