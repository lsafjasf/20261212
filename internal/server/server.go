// Package server wires the frame protocol, adaptive buffer pool and priority
// scheduler into a TCP network service. Every connection owns independent
// reassembly state, so one connection can never observe another's bytes;
// truncated frames are always rejected rather than delivered.
package server

import (
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"

	"uid4/netd/internal/bufpool"
	"uid4/netd/internal/frame"
	"uid4/netd/internal/sched"
)

// Config holds server tuning parameters.
type Config struct {
	PoolCapBytes int
	Tier         string
	Workers      int
	MaxMessage   int // per-connection reassembly cap
}

// DefaultConfig returns conservative defaults fitting the RSS budget.
func DefaultConfig() Config {
	return Config{
		PoolCapBytes: 256 << 20,
		Tier:         bufpool.TierAdaptive,
		Workers:      8,
		MaxMessage:   64 << 20,
	}
}

// Server is the running network service.
type Server struct {
	cfg  Config
	pool *bufpool.Pool
	sch  *sched.Scheduler

	listener net.Listener
	wg       sync.WaitGroup
	closeMu  sync.Mutex
	closed   chan struct{}

	activeMu sync.Mutex
	active   map[net.Conn]struct{}

	conns       atomic.Int64
	msgs        atomic.Uint64
	truncated   atomic.Uint64
	protocolErr atomic.Uint64
}

// New constructs a service from cfg.
func New(cfg Config) *Server {
	if cfg.PoolCapBytes <= 0 || cfg.Workers <= 0 || cfg.MaxMessage <= 0 {
		panic("server: invalid config")
	}
	return &Server{
		cfg:    cfg,
		pool:   bufpool.New(cfg.PoolCapBytes, cfg.Tier),
		sch:    sched.New(cfg.Workers),
		closed: make(chan struct{}),
		active: make(map[net.Conn]struct{}),
	}
}

// Pool exposes the buffer pool for tier control and metrics.
func (s *Server) Pool() *bufpool.Pool { return s.pool }

// Scheduler exposes the scheduler for metrics.
func (s *Server) Scheduler() *sched.Scheduler { return s.sch }

// Serve accepts connections on ln until the server is closed.
func (s *Server) Serve(ln net.Listener) error {
	s.closeMu.Lock()
	s.listener = ln
	s.closeMu.Unlock()

	for {
		conn, err := ln.Accept()
		if err != nil {
			select {
			case <-s.closed:
				s.wg.Wait()
				return nil
			default:
				return err
			}
		}
		s.conns.Add(1)
		s.wg.Add(1)
		s.activeMu.Lock()
		s.active[conn] = struct{}{}
		s.activeMu.Unlock()
		go s.handle(conn)
	}
}

// Close stops listening, drops new work and waits for in-flight jobs.
func (s *Server) Close() error {
	s.closeMu.Lock()
	defer s.closeMu.Unlock()
	select {
	case <-s.closed:
		return nil
	default:
		close(s.closed)
	}
	var err error
	if s.listener != nil {
		err = s.listener.Close()
	}
	s.activeMu.Lock()
	for conn := range s.active {
		_ = conn.Close()
	}
	s.activeMu.Unlock()
	s.sch.Close()
	s.wg.Wait()
	return err
}

// connState is per-connection reassembly scratch; no field is shared.
type connState struct {
	server   *Server
	conn     net.Conn
	writeMu  sync.Mutex
	pending  [][]byte // frames of the message currently being assembled
	pendSize int
	pendLow  bool
	hdrBuf   []byte // reusable payload read buffer
}

func (s *Server) handle(conn net.Conn) {
	st := &connState{server: s, conn: conn}
	defer func() {
		for _, b := range st.pending {
			s.pool.Put(b)
		}
		if st.hdrBuf != nil {
			s.pool.Put(st.hdrBuf)
		}
		conn.Close()
		s.activeMu.Lock()
		delete(s.active, conn)
		s.activeMu.Unlock()
		s.conns.Add(-1)
		s.wg.Done()
	}()
	for {
		hdr, err := frame.ReadHeader(conn)
		if err != nil {
			if errors.Is(err, io.EOF) {
				return
			}
			if errors.Is(err, frame.ErrTruncated) {
				s.truncated.Add(1)
			} else {
				s.protocolErr.Add(1)
			}
			st.writeError(err)
			return
		}

		st.hdrBuf = s.pool.Get(int(hdr.Length))
		payload, err := frame.ReadPayload(conn, hdr, st.hdrBuf[:0])
		if err != nil {
			s.pool.Put(st.hdrBuf)
			st.hdrBuf = nil
			if errors.Is(err, frame.ErrTruncated) {
				s.truncated.Add(1)
			} else {
				s.protocolErr.Add(1)
			}
			st.writeError(err)
			return
		}

		ownedBuf := s.pool.Get(len(payload))
		owned := ownedBuf[:len(payload)]
		copy(owned, payload)
		s.pool.Put(st.hdrBuf)
		st.hdrBuf = nil

		if st.pendSize+len(owned) > s.cfg.MaxMessage {
			s.pool.Put(owned)
			s.protocolErr.Add(1)
			st.writeError(fmt.Errorf("%w: message larger than %d bytes",
				frame.ErrTooLarge, s.cfg.MaxMessage))
			return
		}

		isLow := hdr.Priority == frame.PriorityLow
		if len(st.pending) == 0 {
			st.pendLow = isLow
		}
		st.pending = append(st.pending, owned)
		st.pendSize += len(owned)

		if !hdr.EOF() {
			continue
		}

		parts := st.pending
		size := st.pendSize
		low := st.pendLow
		st.pending = nil
		st.pendSize = 0
		st.pendLow = false

		s.msgs.Add(1)
		s.sch.Submit(low, func() {
			st.dispatch(parts, size, low)
		})
	}
}

// dispatch runs on a scheduler worker and echoes the reassembled message back
// as a single frame, returning every borrowed buffer afterwards.
func (st *connState) dispatch(parts [][]byte, size int, low bool) {
	s := st.server
	priority := frame.PriorityHigh
	if low {
		priority = frame.PriorityLow
	}
	st.writeMu.Lock()
	var writeErr error
	stream := &messageStream{parts: parts, remain: size}
	for stream.remain > 0 {
		chunk := stream.take(frame.ChunkSize)
		resp := frame.EncodeFrame(nil,
			stream.flags()|frame.FlagChecksum, priority, chunk)
		if _, err := st.conn.Write(resp); err != nil {
			writeErr = err
			break
		}
	}
	st.writeMu.Unlock()

	for _, part := range parts {
		s.pool.Put(part)
	}
	if writeErr != nil {
		s.protocolErr.Add(1)
	}
}

// messageStream walks reassembled frame parts in fixed-size chunks without
// copying them into one oversized buffer.
type messageStream struct {
	parts   [][]byte
	partIdx int
	off     int
	remain  int
}

func (m *messageStream) take(n int) []byte {
	if n > m.remain {
		n = m.remain
	}

	part := m.parts[m.partIdx]
	if m.off+n <= len(part) {
		chunk := part[m.off : m.off+n]
		m.off += n
		m.remain -= n
		if m.off == len(part) {
			m.partIdx++
			m.off = 0
		}
		return chunk
	}

	buf := make([]byte, 0, n) // rare: only when a chunk straddles parts
	for n > 0 {
		avail := m.parts[m.partIdx][m.off:]
		take := min(len(avail), n)
		buf = append(buf, avail[:take]...)
		m.off += take
		n -= take
		m.remain -= take
		if m.off == len(m.parts[m.partIdx]) {
			m.partIdx++
			m.off = 0
		}
	}
	return buf
}

func (m *messageStream) flags() uint8 {
	if m.remain == 0 {
		return frame.FlagEOF
	}
	return 0
}

func (st *connState) writeError(err error) {
	msg := err.Error()
	resp := frame.EncodeFrame(nil, frame.FlagEOF|frame.FlagError, frame.PriorityHigh,
		[]byte(msg))
	st.writeMu.Lock()
	_, _ = st.conn.Write(resp)
	st.writeMu.Unlock()
}

// Stats is a metrics snapshot.
type Stats struct {
	Connections int64
	Messages    uint64
	Truncated   uint64
	ProtocolErr uint64
	Pool        bufpool.Stats
	Sched       sched.Stats
}

// Snapshot collects pool and scheduler counters.
func (s *Server) Snapshot() Stats {
	return Stats{
		Connections: s.conns.Load(),
		Messages:    s.msgs.Load(),
		Truncated:   s.truncated.Load(),
		ProtocolErr: s.protocolErr.Load(),
		Pool:        s.pool.Snapshot(),
		Sched:       s.sch.Snapshot(),
	}
}
