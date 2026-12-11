package gate

import (
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type workloadCPU struct {
	work atomic.Uint64
	cost float64
}

func (c *workloadCPU) Read() (float64, error) {
	return float64(c.work.Load()) * c.cost, nil
}

func versionWithWork(id string, cpu *workloadCPU, status int, delay time.Duration) *Version {
	return &Version{
		ID: id,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			cpu.work.Add(1)
			if delay > 0 {
				time.Sleep(delay)
			}
			w.Header().Set("X-App-Version", id)
			if status >= 500 {
				w.WriteHeader(status)
				_, _ = w.Write([]byte("failed"))
				return
			}
			_, _ = w.Write([]byte("ok"))
		}),
	}
}

func testConfig(cpu CPUReader) Config {
	cfg := DefaultConfig()
	cfg.Limits.MinSamples = 100
	cfg.Limits.MaxDuration = 5 * time.Second
	cfg.SampleRate = 0.05
	cfg.ShadowWorkers = 2
	cfg.ShadowQueue = 256
	cfg.ShadowTimeout = time.Second
	cfg.EvalInterval = 10 * time.Millisecond
	cfg.CalibrationTick = 10 * time.Millisecond
	cfg.CPUReader = cpu
	return cfg
}

func startBackgroundRequests(m *Manager, stop <-chan struct{}, wg *sync.WaitGroup) {
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				m.Handle(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/", nil))
			}
		}
	}()
}

func waitForBaseline(t *testing.T, m *Manager) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for m.cpuBaselinePerRequest() <= 0 {
		if time.Now().After(deadline) {
			t.Fatal("CPU baseline did not calibrate")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func waitForPhase(t *testing.T, m *Manager, phase Phase) Status {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		status := m.Status()
		if status.Phase == phase {
			return status
		}
		if time.Now().After(deadline) {
			t.Fatalf("phase %s not reached; got %+v", phase, status)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestAcceptancePromoteAndRollback(t *testing.T) {
	cpu := &workloadCPU{cost: 1e-6}
	stable := versionWithWork("v1", cpu, 200, 0)
	candidate := versionWithWork("v2", cpu, 200, 0)
	manager := NewManager(stable, candidate, testConfig(cpu))
	defer manager.Close()

	stop := make(chan struct{})
	var load sync.WaitGroup
	startBackgroundRequests(manager, stop, &load)
	waitForBaseline(t, manager)
	if _, err := manager.StartAcceptance(); err != nil {
		t.Fatal(err)
	}

	status := waitForPhase(t, manager, PhaseReady)
	if !status.CanPromote || status.ErrorRate != 0 {
		t.Fatalf("unexpected ready status: %+v", status)
	}
	if _, err := manager.Promote(); err != nil {
		t.Fatal(err)
	}
	recorder := httptest.NewRecorder()
	manager.Handle(recorder, httptest.NewRequest(http.MethodPost, "/", nil))
	if got := recorder.Header().Get("X-App-Version"); got != "v2" {
		t.Fatalf("promotion did not activate v2: %q", got)
	}

	statusAfterRollback, elapsed, err := manager.Rollback()
	if err != nil {
		t.Fatal(err)
	}
	if elapsed > 2*time.Second || !statusAfterRollback.RollbackWithinSLA {
		t.Fatalf("rollback exceeded deadline: %s %+v", elapsed, statusAfterRollback)
	}
	recorder = httptest.NewRecorder()
	manager.Handle(recorder, httptest.NewRequest(http.MethodPost, "/", nil))
	if got := recorder.Header().Get("X-App-Version"); got != "v1" {
		t.Fatalf("rollback did not restore v1: %q", got)
	}
	close(stop)
	load.Wait()
}

func TestAcceptanceRejectsCandidateBusinessErrors(t *testing.T) {
	cpu := &workloadCPU{cost: 1e-6}
	stable := versionWithWork("v1", cpu, 200, 0)
	candidate := versionWithWork("v2", cpu, 503, 0)
	cfg := testConfig(cpu)
	cfg.SampleRate = 0.5
	manager := NewManager(stable, candidate, cfg)
	defer manager.Close()

	stop := make(chan struct{})
	var load sync.WaitGroup
	startBackgroundRequests(manager, stop, &load)
	waitForBaseline(t, manager)
	if _, err := manager.StartAcceptance(); err != nil {
		t.Fatal(err)
	}
	status := waitForPhase(t, manager, PhaseFailed)
	if status.ErrorRate < 0.05 {
		t.Fatalf("expected business error gate to fail: %+v", status)
	}
	if status.ActiveVersion != "v1" {
		t.Fatalf("failed candidate must not be active: %+v", status)
	}
	close(stop)
	load.Wait()
}

func TestShadowQueueNeverBlocksProduction(t *testing.T) {
	cpu := &workloadCPU{cost: 1e-6}
	stable := versionWithWork("v1", cpu, 200, 0)
	candidate := versionWithWork("v2", cpu, 200, 200*time.Millisecond)
	cfg := testConfig(cpu)
	cfg.SampleRate = 1
	cfg.ShadowWorkers = 1
	cfg.ShadowQueue = 1
	manager := NewManager(stable, candidate, cfg)
	defer manager.Close()

	stop := make(chan struct{})
	var warm sync.WaitGroup
	startBackgroundRequests(manager, stop, &warm)
	waitForBaseline(t, manager)
	close(stop)
	warm.Wait()
	if _, err := manager.StartAcceptance(); err != nil {
		t.Fatal(err)
	}

	for i := 0; i < 50; i++ {
		start := time.Now()
		recorder := httptest.NewRecorder()
		manager.Handle(recorder, httptest.NewRequest(http.MethodPost, "/", nil))
		if recorder.Code != http.StatusOK {
			t.Fatalf("healthy request rejected: status=%d", recorder.Code)
		}
		if elapsed := time.Since(start); elapsed > 100*time.Millisecond {
			t.Fatalf("production request blocked behind shadow work: %s", elapsed)
		}
	}
	deadline := time.Now().Add(time.Second)
	for manager.Status().DroppedSamples == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if manager.Status().DroppedSamples == 0 {
		t.Fatal("expected the bounded shadow queue to drop samples")
	}
}

func TestCalibrationTimesOutWithoutTraffic(t *testing.T) {
	cpu := &workloadCPU{cost: 1e-6}
	stable := versionWithWork("v1", cpu, 200, 0)
	candidate := versionWithWork("v2", cpu, 200, 0)
	cfg := testConfig(cpu)
	cfg.Limits.MaxDuration = 50 * time.Millisecond
	cfg.EvalInterval = 5 * time.Millisecond
	manager := NewManager(stable, candidate, cfg)
	defer manager.Close()

	if _, err := manager.StartAcceptance(); err != nil {
		t.Fatal(err)
	}
	status := waitForPhase(t, manager, PhaseFailed)
	if status.ActiveVersion != "v1" {
		t.Fatalf("timeout must keep stable active: %+v", status)
	}
}
