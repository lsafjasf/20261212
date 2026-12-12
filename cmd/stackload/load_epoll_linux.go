//go:build linux

package main

import (
	"fmt"
	"net"
	"runtime"
	"sync"
	"syscall"
	"time"

	"stackbudget/internal/protocol"
)

type epollItem struct {
	fd       int
	id       uint64
	frame    [protocol.FrameSize]byte
	response [protocol.FrameSize]byte
	written  int
	read     int
	started  int64
	done     bool
	failed   bool
}

type epollShard struct {
	epfd  int
	items []*epollItem
	byFD  map[int]*epollItem
}

func runEpollLoad(cfg LoadConfig) ([]Outcome, []string, bool) {
	if cfg.Depth < 0 {
		cfg.Depth = maxDepthForClass(cfg.Class)
	}
	outcomes := make([]Outcome, cfg.Connections)
	for i := range outcomes {
		outcomes[i].Err = true
	}
	conns := make([]net.Conn, cfg.Connections)
	slots := make(chan struct{}, 1024)
	var ready sync.WaitGroup
	var errMu sync.Mutex
	loadErrors := make([]string, 0, 10)

	ready.Add(cfg.Connections)
	for i := range cfg.Connections {
		go func() {
			defer ready.Done()
			conn, err := connectAndPreflight(cfg, slots)
			if err != nil {
				recordError(&errMu, &loadErrors, fmt.Sprintf("connect %d: %v", i, err))
				return
			}
			conns[i] = conn
		}()
	}
	ready.Wait()

	shardCount := min(runtime.GOMAXPROCS(0), 16)
	shards := make([]epollShard, shardCount)
	for i := range shards {
		epfd, err := syscall.EpollCreate1(syscall.EPOLL_CLOEXEC)
		if err != nil {
			closeConnections(conns)
			return outcomes, loadErrors, false
		}
		shards[i] = epollShard{epfd: epfd, byFD: make(map[int]*epollItem)}
	}

	for i, conn := range conns {
		if conn == nil {
			continue
		}
		item := &epollItem{id: uint64(i + 1)}
		shard := &shards[i%shardCount]
		sc, ok := conn.(syscall.Conn)
		if !ok {
			item.failed = true
		} else {
			raw, err := sc.SyscallConn()
			if err != nil {
				item.failed = true
			} else {
				err = raw.Control(func(fd uintptr) {
					item.fd = int(fd)
					if err := syscall.SetNonblock(item.fd, true); err != nil {
						item.failed = true
						return
					}
					event := syscall.EpollEvent{
						Events: syscall.EPOLLIN | syscall.EPOLLRDHUP,
						Fd:     int32(item.fd),
					}
					if err := syscall.EpollCtl(shard.epfd, syscall.EPOLL_CTL_ADD, item.fd, &event); err != nil {
						item.failed = true
						return
					}
					shard.byFD[item.fd] = item
					shard.items = append(shard.items, item)
				})
				if err != nil {
					item.failed = true
				}
			}
		}
		if item.failed {
			outcomes[i].Err = true
		}
	}

	var workers sync.WaitGroup
	for i := range shards {
		workers.Add(1)
		go func(shard *epollShard) {
			defer workers.Done()
			runEpollShard(cfg, shard, outcomes)
			_ = syscall.Close(shard.epfd)
		}(&shards[i])
	}
	workers.Wait()
	closeConnections(conns)
	return outcomes, loadErrors, true
}

func runEpollShard(cfg LoadConfig, shard *epollShard, outcomes []Outcome) {
	deadline := time.Now().Add(cfg.Timeout)
	remaining := 0
	events := make([]syscall.EpollEvent, 1024)
	for index, item := range shard.items {
		if item.failed {
			continue
		}
		remaining++
		req := protocol.Request{
			Opcode: protocol.OpWork, Priority: cfg.Priority, Class: cfg.Class,
			WorkUS: cfg.WorkUS, Depth: uint8(cfg.Depth), ID: item.id,
		}
		if err := req.Encode(item.frame[:]); err != nil {
			item.failed = true
			remaining--
			continue
		}
		item.started = time.Now().UnixNano()
		complete, blocked := writeEpollItem(shard, item)
		if !complete && !blocked {
			remaining--
			outcomes[item.id-1].Err = true
		}
		if remaining > 0 && (index+1)%256 == 0 {
			if err := epollWaitOnce(shard, events, 0, outcomes, &remaining); err != nil {
				break
			}
		}
	}

	for remaining > 0 && time.Now().Before(deadline) {
		waitMS := int(time.Until(deadline) / time.Millisecond)
		if waitMS > 100 {
			waitMS = 100
		}
		if waitMS < 1 {
			waitMS = 1
		}
		if err := epollWaitOnce(shard, events, waitMS, outcomes, &remaining); err != nil {
			break
		}
	}
	for _, item := range shard.items {
		if item.failed || item.done {
			continue
		}
		outcome := &outcomes[item.id-1]
		if item.written < len(item.frame) {
			outcome.Err = true
			continue
		}
		if item.read == 0 {
			outcome.Err = true
		}
	}
}

func epollWaitOnce(
	shard *epollShard,
	events []syscall.EpollEvent,
	waitMS int,
	outcomes []Outcome,
	remaining *int,
) error {
	n, err := syscall.EpollWait(shard.epfd, events, waitMS)
	if err == syscall.EINTR {
		return nil
	}
	if err != nil {
		return err
	}
	for i := 0; i < n; i++ {
		item := shard.byFD[int(events[i].Fd)]
		if item == nil || item.done || item.failed {
			continue
		}
		if events[i].Events&syscall.EPOLLOUT != 0 && item.written < len(item.frame) {
			complete, blocked := writeEpollItem(shard, item)
			if !complete && !blocked {
				*remaining = *remaining - 1
				outcomes[item.id-1].Err = true
			} else if complete {
				modEpollRead(shard, item)
			}
		}
		if !item.failed && item.written == len(item.frame) &&
			events[i].Events&(syscall.EPOLLIN|syscall.EPOLLRDHUP|syscall.EPOLLHUP) != 0 {
			if finishEpollItem(item, outcomes) {
				*remaining = *remaining - 1
			}
		}
		if !item.failed && !item.done && events[i].Events&syscall.EPOLLERR != 0 {
			item.failed = true
			*remaining = *remaining - 1
		}
	}
	return nil
}

func writeEpollItem(shard *epollShard, item *epollItem) (complete, blocked bool) {
	for item.written < len(item.frame) {
		n, err := syscall.Write(item.fd, item.frame[item.written:])
		if n > 0 {
			item.written += n
		}
		if err == syscall.EINTR {
			continue
		}
		if err == syscall.EAGAIN {
			event := syscall.EpollEvent{
				Events: syscall.EPOLLIN | syscall.EPOLLOUT | syscall.EPOLLRDHUP,
				Fd:     int32(item.fd),
			}
			_ = syscall.EpollCtl(shard.epfd, syscall.EPOLL_CTL_MOD, item.fd, &event)
			return false, true
		}
		if err != nil {
			item.failed = true
			return false, false
		}
		if n == 0 {
			item.failed = true
			return false, false
		}
	}
	return true, false
}

func modEpollRead(shard *epollShard, item *epollItem) {
	event := syscall.EpollEvent{
		Events: syscall.EPOLLIN | syscall.EPOLLRDHUP,
		Fd:     int32(item.fd),
	}
	_ = syscall.EpollCtl(shard.epfd, syscall.EPOLL_CTL_MOD, item.fd, &event)
}

func finishEpollItem(item *epollItem, outcomes []Outcome) bool {
	for item.read < len(item.response) {
		n, err := syscall.Read(item.fd, item.response[item.read:])
		if n > 0 {
			item.read += n
		}
		if err == syscall.EINTR {
			continue
		}
		if err == syscall.EAGAIN {
			return false
		}
		if err != nil || n == 0 {
			item.failed = true
			return true
		}
	}
	resp, err := protocol.DecodeResponse(item.response[:])
	if err != nil || resp.ID != item.id {
		item.failed = true
		return true
	}
	item.done = true
	outcomes[item.id-1] = Outcome{
		LatencyNS:       time.Now().UnixNano() - item.started,
		ServerLatencyNS: int64(resp.LatencyNS),
		Status:          uint8(resp.Status),
	}
	return true
}

func closeConnections(conns []net.Conn) {
	var workers sync.WaitGroup
	work := make(chan net.Conn, 1024)
	for range 32 {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for conn := range work {
				if conn != nil {
					_ = conn.Close()
				}
			}
		}()
	}
	for _, conn := range conns {
		work <- conn
	}
	close(work)
	workers.Wait()
}
