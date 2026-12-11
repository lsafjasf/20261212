package gateway

import (
	"context"
	"errors"
	"testing"
	"time"
)

func testGateway(t *testing.T) (*Gateway, chan Push) {
	t.Helper()
	pushed := make(chan Push, 8)
	gateway, err := NewGateway(GatewayConfig{
		Handshake: smallConfig(),
		Push: PushConfig{
			Workers: 1,
			Queue:   8,
			Handler: func(_ context.Context, push Push) error {
				pushed <- push
				return nil
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = gateway.Close(ctx)
	})
	return gateway, pushed
}

func TestHandshakeFailureDoesNotCreateSession(t *testing.T) {
	gateway, _ := testGateway(t)
	want := errors.New("bad client certificate")
	_, err := gateway.Handshake(context.Background(), TierPremium,
		func(context.Context, *Lease) error { return want })
	if !errors.Is(err, want) {
		t.Fatalf("got %v, want %v", err, want)
	}
	if gateway.SessionCount() != 0 {
		t.Fatal("failed handshake created a session")
	}
	if gateway.Snapshot().Active != 0 {
		t.Fatal("failed handshake leaked its lease")
	}
}

func TestReconfigureKeepsExistingSessionPushable(t *testing.T) {
	gateway, pushed := testGateway(t)
	session, err := gateway.Handshake(context.Background(), TierPremium,
		func(context.Context, *Lease) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	if err := gateway.Reconfigure(ModeAdaptive, smallConfig().Tiers); err != nil {
		t.Fatal(err)
	}
	if _, ok := gateway.Session(session.ID); !ok {
		t.Fatal("reconfigure removed an existing session")
	}
	if err := gateway.Push(context.Background(), session.ID, []byte("hello")); err != nil {
		t.Fatal(err)
	}
	select {
	case push := <-pushed:
		if push.SessionID != session.ID || string(push.Payload) != "hello" {
			t.Fatalf("unexpected push: %+v", push)
		}
	case <-time.After(time.Second):
		t.Fatal("push did not reach existing session")
	}
}

func TestPushLaneSurvivesSaturatedHandshakes(t *testing.T) {
	cfg := smallConfig()
	cfg.MaxConcurrent = 1
	cfg.HandshakeBudgetBytes = 2 << 20
	pushed := make(chan Push, 4)
	gateway, err := NewGateway(GatewayConfig{
		Handshake: cfg,
		Push: PushConfig{
			Workers: 1,
			Queue:   4,
			Handler: func(_ context.Context, push Push) error {
				pushed <- push
				return nil
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer gateway.Close(context.Background())

	session, err := gateway.Handshake(context.Background(), TierPremium,
		func(context.Context, *Lease) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	held, err := gateway.admission.Acquire(context.Background(), TierPremium)
	if err != nil {
		t.Fatal(err)
	}
	if err := gateway.Push(context.Background(), session.ID, []byte("still-live")); err != nil {
		t.Fatal(err)
	}
	select {
	case push := <-pushed:
		if string(push.Payload) != "still-live" {
			t.Fatalf("unexpected payload %q", push.Payload)
		}
	case <-time.After(time.Second):
		t.Fatal("handshake saturation blocked server push")
	}
	if _, ok := gateway.Session(session.ID); !ok {
		t.Fatal("handshake saturation removed existing session")
	}
	held.Release(time.Millisecond, true)
}

func TestPushToUnknownSessionIsRejected(t *testing.T) {
	gateway, _ := testGateway(t)
	if err := gateway.Push(context.Background(), "missing", nil); err == nil {
		t.Fatal("push to unknown session succeeded")
	}
}
