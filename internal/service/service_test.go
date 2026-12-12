package service

import (
	"context"
	"io"
	"net"
	"path/filepath"
	"testing"
	"time"

	"stackbudget/internal/budget"
	"stackbudget/internal/protocol"
)

func TestServiceWorkRequest(t *testing.T) {
	socket := filepath.Join(t.TempDir(), "service.sock")
	cfg := DefaultConfig()
	cfg.Listen = "unix://" + socket
	cfg.Control = ""
	cfg.BudgetBytes = 96 << 10
	cfg.Shares = budget.Shares{1, 0, 0}
	cfg.Adaptive = false
	srv, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- srv.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-runDone:
		case <-time.After(3 * time.Second):
			t.Error("service did not stop")
		}
	})

	conn := dialEventually(t, socket)
	defer conn.Close()
	sendRequest := func(req protocol.Request) protocol.Response {
		t.Helper()
		var frame [protocol.FrameSize]byte
		if err := req.Encode(frame[:]); err != nil {
			t.Fatal(err)
		}
		if _, err := conn.Write(frame[:]); err != nil {
			t.Fatal(err)
		}
		if _, err := io.ReadFull(conn, frame[:]); err != nil {
			t.Fatal(err)
		}
		resp, err := protocol.DecodeResponse(frame[:])
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}

	if resp := sendRequest(protocol.Request{Opcode: protocol.OpNoop, ID: 1}); resp.Status != protocol.StatusOK {
		t.Fatalf("noop status %d", resp.Status)
	}
	resp := sendRequest(protocol.Request{
		Opcode: protocol.OpWork, Priority: budget.High, Class: budget.Compact,
		WorkUS: 100, Depth: 3, ID: 2,
	})
	if resp.Status != protocol.StatusOK || resp.ID != 2 {
		t.Fatalf("work response %#v", resp)
	}
	if resp.LeaseBytes != uint32(budget.CompactBytes) {
		t.Fatalf("lease bytes %d", resp.LeaseBytes)
	}
	stats := srv.Stats()
	if stats.Requests.Total != 1 || stats.Requests.OK != 1 {
		t.Fatalf("request stats %#v", stats.Requests)
	}
	if stats.Connections.Active != 1 {
		t.Fatalf("active connections %d", stats.Connections.Active)
	}
}

func dialEventually(t *testing.T, socket string) net.Conn {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		conn, err := net.Dial("unix", socket)
		if err == nil {
			return conn
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("socket %s did not become ready", socket)
	return nil
}

func TestLowPriorityIsDeferredWhenBudgetIsFull(t *testing.T) {
	socket := filepath.Join(t.TempDir(), "priority.sock")
	cfg := DefaultConfig()
	cfg.Listen = "unix://" + socket
	cfg.Control = ""
	cfg.BudgetBytes = 8 * budget.CompactBytes
	cfg.Shares = budget.Shares{1, 0, 0}
	cfg.Adaptive = false
	cfg.LowPriorityWait = 5 * time.Millisecond
	cfg.HighPriorityWait = 2 * time.Second
	srv, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- srv.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-runDone:
		case <-time.After(3 * time.Second):
			t.Error("service did not stop")
		}
	})

	conns := make([]net.Conn, 8)
	for i := range conns {
		conns[i] = dialEventually(t, socket)
		defer conns[i].Close()
		var frame [protocol.FrameSize]byte
		req := protocol.Request{
			Opcode: protocol.OpWork, Priority: budget.High, Class: budget.Compact,
			WorkUS: 50_000, ID: uint64(i + 1),
		}
		if err := req.Encode(frame[:]); err != nil {
			t.Fatal(err)
		}
		if _, err := conns[i].Write(frame[:]); err != nil {
			t.Fatal(err)
		}
	}
	waitForUsedBudget(t, srv, 8*budget.CompactBytes)

	low := dialEventually(t, socket)
	defer low.Close()
	var frame [protocol.FrameSize]byte
	req := protocol.Request{
		Opcode: protocol.OpWork, Priority: budget.Low, Class: budget.Compact,
		ID: 99,
	}
	if err := req.Encode(frame[:]); err != nil {
		t.Fatal(err)
	}
	if _, err := low.Write(frame[:]); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(low, frame[:]); err != nil {
		t.Fatal(err)
	}
	resp, err := protocol.DecodeResponse(frame[:])
	if err != nil {
		t.Fatal(err)
	}
	if resp.Status != protocol.StatusTimeout {
		t.Fatalf("low-priority status %d, want timeout", resp.Status)
	}
	for i, conn := range conns {
		if _, err := io.ReadFull(conn, frame[:]); err != nil {
			t.Fatalf("response %d: %v", i, err)
		}
	}
}

func waitForUsedBudget(t *testing.T, srv *Service, want int64) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if srv.Stats().Budget.UsedBytes >= want {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("budget usage did not reach %d", want)
}
