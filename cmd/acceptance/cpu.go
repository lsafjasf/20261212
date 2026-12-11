package main

import (
	"sync"
	"syscall"
	"time"
)

type cpuSampler struct {
	stop chan struct{}
	done chan struct{}
	peak float64
	once sync.Once
}

func startCPUSampler(interval time.Duration) *cpuSampler {
	sampler := &cpuSampler{
		stop: make(chan struct{}),
		done: make(chan struct{}),
	}
	go sampler.run(interval)
	return sampler
}

func (s *cpuSampler) run(interval time.Duration) {
	defer close(s.done)
	lastCPU := processCPUSeconds()
	lastWall := time.Now()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			s.sample(&lastCPU, &lastWall)
		case <-s.stop:
			s.sample(&lastCPU, &lastWall)
			return
		}
	}
}

func (s *cpuSampler) sample(lastCPU *float64, lastWall *time.Time) {
	cpu := processCPUSeconds()
	now := time.Now()
	elapsed := now.Sub(*lastWall).Seconds()
	if elapsed > 0 {
		cores := (cpu - *lastCPU) / elapsed
		if cores > s.peak {
			s.peak = cores
		}
	}
	*lastCPU = cpu
	*lastWall = now
}

func (s *cpuSampler) Stop() float64 {
	s.once.Do(func() {
		close(s.stop)
		<-s.done
	})
	return s.peak
}

func processCPUSeconds() float64 {
	var usage syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &usage); err != nil {
		return 0
	}
	user := time.Duration(usage.Utime.Sec)*time.Second +
		time.Duration(usage.Utime.Usec)*time.Microsecond
	system := time.Duration(usage.Stime.Sec)*time.Second +
		time.Duration(usage.Stime.Usec)*time.Microsecond
	return (user + system).Seconds()
}
