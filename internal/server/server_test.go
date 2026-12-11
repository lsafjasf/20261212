package server

import (
	"bytes"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"uid4/netd/internal/bufpool"
	"uid4/netd/internal/client"
	"uid4/netd/internal/frame"
)

func startServer(t *testing.T, tier string) (*Server, string) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	cfg := DefaultConfig()
	cfg.Tier = tier
	srv := New(cfg)
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = srv.Close() })
	return srv, ln.Addr().String()
}

func TestEchoSmallAndBulk(t *testing.T) {
	_, addr := startServer(t, bufpool.TierAdaptive)
	c, err := client.Dial(addr)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	small := bytes.Repeat([]byte("x"), 3000)
	got, err := c.Send(frame.PriorityHigh, small)
	if err != nil || !bytes.Equal(got, small) {
		t.Fatalf("small echo: err=%v match=%v", err, bytes.Equal(got, small))
	}

	big := make([]byte, 5*frame.MaxPayload+123)
	for i := range big {
		big[i] = byte(i * 7)
	}
	got, err = c.Send(frame.PriorityLow, big)
	if err != nil || !bytes.Equal(got, big) {
		t.Fatalf("bulk echo: err=%v len=%d", err, len(got))
	}
}

func TestConnectionIsolation(t *testing.T) {
	_, addr := startServer(t, bufpool.TierAdaptive)

	c1, err := client.Dial(addr)
	if err != nil {
		t.Fatal(err)
	}
	defer c1.Close()
	c2, err := client.Dial(addr)
	if err != nil {
		t.Fatal(err)
	}
	defer c2.Close()

	marker1 := []byte("connection-one-payload-0001")
	marker2 := []byte("connection-two-payload-0002")
	part1 := marker1[:len(marker1)/2]
	part2 := marker1[len(marker1)/2:]

	// c1 sends the first frame of a multi-frame message and leaves it open.
	partial := frame.EncodeFrame(nil, frame.FlagChecksum, frame.PriorityHigh, part1)
	if err := c1.WriteRaw(partial); err != nil {
		t.Fatal(err)
	}

	// c2 completes a full message meanwhile; it must never see c1's bytes.
	got, err := c2.Send(frame.PriorityHigh, marker2)
	if err != nil || !bytes.Equal(got, marker2) {
		t.Fatalf("c2 echo corrupted: err=%v got=%q", err, got)
	}

	// Finish c1's message with EOF; it must reassemble only its own bytes.
	rest := frame.EncodeFrame(nil, frame.FlagEOF|frame.FlagChecksum,
		frame.PriorityHigh, part2)
	if err := c1.WriteRaw(rest); err != nil {
		t.Fatal(err)
	}

	hdr, err := frame.ReadHeader(c1.RawConn())
	if err != nil {
		t.Fatal(err)
	}
	got1, err := frame.ReadPayload(c1.RawConn(), hdr, nil)
	if err != nil || !bytes.Equal(got1, marker1) {
		t.Fatalf("c1 reassembled message leaked or corrupted: got=%q", got1)
	}

	got2, err := c1.Send(frame.PriorityHigh, marker1)
	if err != nil || !bytes.Equal(got2, marker1) {
		t.Fatalf("c1 follow-up: err=%v got=%q", err, got2)
	}
}

func TestTruncatedFrameRejected(t *testing.T) {
	srv, addr := startServer(t, bufpool.TierAdaptive)
	c, err := client.Dial(addr)
	if err != nil {
		t.Fatal(err)
	}
	raw := frame.EncodeFrame(nil, frame.FlagEOF, frame.PriorityHigh, make([]byte, 256))
	if err := c.WriteRaw(raw[:len(raw)-40]); err != nil {
		t.Fatal(err)
	}
	_ = c.DrainFor(time.Second)
	c.Close()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if srv.Snapshot().Truncated != 0 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("truncated frame not counted: %+v", srv.Snapshot())
}

func TestRuntimeTierSwitchNoRestart(t *testing.T) {
	srv, addr := startServer(t, bufpool.TierAdaptive)
	c, err := client.Dial(addr)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	for _, tier := range []string{bufpool.TierSmall, bufpool.TierLarge,
		bufpool.TierAdaptive} {
		if err := srv.Pool().SetTier(tier); err != nil {
			t.Fatal(err)
		}
		payload := bytes.Repeat([]byte(tier[0:1]), 700)
		got, err := c.Send(frame.PriorityHigh, payload)
		if err != nil || !bytes.Equal(got, payload) {
			t.Fatalf("traffic after switch to %s failed: err=%v", tier, err)
		}
		if srv.Pool().Tier() != tier {
			t.Fatalf("tier=%s want %s", srv.Pool().Tier(), tier)
		}
	}
}

func TestManyConcurrentConnections(t *testing.T) {
	_, addr := startServer(t, bufpool.TierAdaptive)
	var wg sync.WaitGroup
	errs := make(chan error, 32)
	for range 32 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			c, err := client.Dial(addr)
			if err != nil {
				errs <- err
				return
			}
			defer c.Close()
			payload := bytes.Repeat([]byte{byte(id)}, 512)
			for range 20 {
				got, err := c.Send(frame.PriorityHigh, payload)
				if err != nil || !bytes.Equal(got, payload) {
					errs <- io.ErrUnexpectedEOF
					return
				}
			}
		}(wgCount())
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}

func TestCloseUnblocksIdleConnections(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := New(DefaultConfig())
	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(ln) }()

	c, err := client.Dial(ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	done := make(chan error, 1)
	go func() { done <- srv.Close() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("close: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Close hung while an idle connection was open")
	}
	select {
	case err := <-serveErr:
		if err != nil {
			t.Fatalf("serve: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Serve did not return after Close")
	}
}

var connCounter int64

func wgCount() int {
	connCounter++
	return int(connCounter)
}
