package main

import (
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"time"

	"stackbudget/internal/budget"
	"stackbudget/internal/protocol"
)

type LoadConfig struct {
	Address     string
	Connections int
	Requests    int
	Priority    budget.Priority
	Class       budget.Class
	WorkUS      uint16
	Depth       int
	Timeout     time.Duration
	StartDelay  time.Duration
}

func runLoad(cfg LoadConfig) ([]Outcome, []string) {
	if cfg.Requests <= 0 {
		cfg.Requests = cfg.Connections
	}
	if cfg.Connections > cfg.Requests {
		cfg.Connections = cfg.Requests
	}
	if cfg.Requests == cfg.Connections {
		if outcomes, errors, ok := runEpollLoad(cfg); ok {
			return outcomes, errors
		}
	}
	if cfg.Depth < 0 {
		cfg.Depth = maxDepthForClass(cfg.Class)
	}
	outcomes := make([]Outcome, cfg.Requests)
	starts := make([]int64, cfg.Requests)
	start := make(chan struct{})
	dialSlots := make(chan struct{}, 1024)
	var ready sync.WaitGroup
	var running sync.WaitGroup
	var errMu sync.Mutex
	errors := make([]string, 0, 10)

	ready.Add(cfg.Connections)
	running.Add(cfg.Connections)
	for i := range cfg.Connections {
		base, count := requestRange(i, cfg.Requests, cfg.Connections)
		go func() {
			defer running.Done()
			conn, err := connectAndPreflight(cfg, dialSlots)
			if err != nil {
				markFailed(outcomes, base, base+count)
				recordError(&errMu, &errors, fmt.Sprintf("connect %d: %v", i, err))
				ready.Done()
				return
			}
			defer conn.Close()
			ready.Done()
			<-start

			if err := conn.SetDeadline(time.Now().Add(cfg.Timeout)); err != nil {
				markFailed(outcomes, base, base+count)
				return
			}
			executeBatch(conn, cfg, base, count, outcomes, starts)
		}()
	}
	ready.Wait()
	if cfg.StartDelay > 0 {
		time.Sleep(cfg.StartDelay)
	}
	close(start)
	running.Wait()
	return outcomes, errors
}

func requestRange(shard, requests, shards int) (int, int) {
	base := requests * shard / shards
	end := requests * (shard + 1) / shards
	return base, end - base
}

func markFailed(outcomes []Outcome, start, end int) {
	for i := start; i < end; i++ {
		outcomes[i].Err = true
	}
}

func connectAndPreflight(cfg LoadConfig, slots chan struct{}) (net.Conn, error) {
	slots <- struct{}{}
	defer func() { <-slots }()
	conn, err := dialWithRetry(cfg.Address, cfg.Timeout)
	if err != nil {
		return nil, err
	}
	if err := preflight(conn, cfg.Timeout); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("preflight: %w", err)
	}
	return conn, nil
}

func executeBatch(conn net.Conn, cfg LoadConfig, base, count int, outcomes []Outcome, starts []int64) {
	req := protocol.Request{
		Opcode:   protocol.OpWork,
		Priority: cfg.Priority,
		Class:    cfg.Class,
		WorkUS:   cfg.WorkUS,
		Depth:    uint8(cfg.Depth),
	}
	var frame [protocol.FrameSize]byte
	for offset := 0; offset < count; offset++ {
		req.ID = uint64(base + offset + 1)
		if err := req.Encode(frame[:]); err != nil {
			markFailed(outcomes, base+offset, base+count)
			return
		}
		starts[base+offset] = time.Now().UnixNano()
		if err := writeFull(conn, frame[:]); err != nil {
			markFailed(outcomes, base+offset, base+count)
			return
		}
	}
	for offset := 0; offset < count; offset++ {
		if _, err := io.ReadFull(conn, frame[:]); err != nil {
			markFailed(outcomes, base+offset, base+count)
			return
		}
		resp, err := protocol.DecodeResponse(frame[:])
		if err != nil || resp.ID == 0 || resp.ID > uint64(len(outcomes)) {
			markFailed(outcomes, base+offset, base+count)
			return
		}
		index := int(resp.ID - 1)
		elapsed := time.Now().UnixNano() - starts[index]
		outcomes[index] = Outcome{
			LatencyNS:       elapsed,
			ServerLatencyNS: int64(resp.LatencyNS),
			Status:          uint8(resp.Status),
		}
	}
}

func preflight(conn net.Conn, timeout time.Duration) error {
	if err := conn.SetDeadline(time.Now().Add(timeout)); err != nil {
		return err
	}
	req := protocol.Request{Opcode: protocol.OpNoop, ID: 1}
	var frame [protocol.FrameSize]byte
	if err := req.Encode(frame[:]); err != nil {
		return err
	}
	if err := writeFull(conn, frame[:]); err != nil {
		return err
	}
	if _, err := io.ReadFull(conn, frame[:]); err != nil {
		return err
	}
	resp, err := protocol.DecodeResponse(frame[:])
	if err != nil {
		return err
	}
	if resp.Status != protocol.StatusOK {
		return fmt.Errorf("status %d", resp.Status)
	}
	return nil
}

func dialWithRetry(address string, timeout time.Duration) (net.Conn, error) {
	network, target := parseAddress(address)
	var lastErr error
	for attempt := range 30 {
		conn, err := net.DialTimeout(network, target, timeout)
		if err == nil {
			return conn, nil
		}
		lastErr = err
		delay := time.Duration(1<<min(attempt, 5)) * time.Millisecond
		time.Sleep(delay)
	}
	return nil, lastErr
}

func parseAddress(address string) (string, string) {
	switch {
	case strings.HasPrefix(address, "unix://"):
		return "unix", strings.TrimPrefix(address, "unix://")
	case strings.HasPrefix(address, "unix:"):
		return "unix", strings.TrimPrefix(address, "unix:")
	case strings.HasPrefix(address, "tcp://"):
		return "tcp", strings.TrimPrefix(address, "tcp://")
	default:
		return "tcp", address
	}
}

func writeFull(conn net.Conn, data []byte) error {
	for len(data) > 0 {
		n, err := conn.Write(data)
		if err != nil {
			return err
		}
		data = data[n:]
	}
	return nil
}

func recordError(mu *sync.Mutex, target *[]string, message string) {
	mu.Lock()
	if len(*target) < cap(*target) {
		*target = append(*target, message)
	}
	mu.Unlock()
}

func maxDepthForClass(class budget.Class) int {
	switch class {
	case budget.Compact:
		return 3
	case budget.Standard:
		return 12
	case budget.Deep:
		return 40
	default:
		return 0
	}
}
