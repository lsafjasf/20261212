package gate

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"time"
)

type shadowJob struct {
	run        *runState
	request    *http.Request
	cancel     context.CancelFunc
	prodStatus int
	prodBody   []byte
}

// Handle serves every business request from exactly one Version snapshot.
// Shadow work is copied into a bounded queue and can never block or reject the
// production request.
func (m *Manager) Handle(w http.ResponseWriter, r *http.Request) {
	snapshot := m.switcher.Current()
	start := time.Now()
	run := m.run.Load()
	probe := run != nil && run.sampled() && r.ContentLength <= int64(m.cfg.MaxBodyBytes)

	if !probe {
		snapshot.Version.Handler.ServeHTTP(w, r)
		m.recordProduction(run, time.Since(start), false)
		return
	}

	cw := newCaptureWriter(w, true, m.cfg.MaxBodyBytes)
	var tee *bodyTee
	if r.Body != nil {
		tee = newBodyTee(r.Body, m.cfg.MaxBodyBytes)
		r.Body = tee
	}

	panicked := false
	func() {
		defer func() {
			if recovered := recover(); recovered != nil {
				panicked = true
				cw.Fail()
			}
		}()
		snapshot.Version.Handler.ServeHTTP(cw, r)
	}()

	m.recordProduction(run, time.Since(start), isBusinessError(cw.Status(), cw.Header()))
	if panicked || cw.overflow || (tee != nil && tee.overflow) {
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), m.cfg.ShadowTimeout)
	shadowReq := r.Clone(ctx)
	if tee != nil {
		shadowReq.Body = io.NopCloser(bytes.NewReader(tee.BodyBytes()))
	} else {
		shadowReq.Body = http.NoBody
	}
	job := &shadowJob{
		run:        run,
		request:    shadowReq,
		cancel:     cancel,
		prodStatus: cw.Status(),
		prodBody:   cw.BodyBytes(),
	}
	select {
	case m.queue <- job:
	default:
		cancel()
		run.dropped.Add(1)
	}
}

func (m *Manager) recordProduction(run *runState, elapsed time.Duration, businessError bool) {
	m.prodWindow.Observe(elapsed)
	m.prodTotal.Add(1)
	if run != nil {
		run.prodRequests.Add(1)
		if run.open.Load() {
			run.prodLatency.Observe(elapsed)
		} else if run.calibrating.Load() {
			run.calLatency.Observe(elapsed)
		}
		if businessError {
			run.prodErrors.Add(1)
		}
	}
}

func (m *Manager) String() string {
	st := m.Status()
	return fmt.Sprintf("phase=%s active=%s", st.Phase, st.ActiveVersion)
}
