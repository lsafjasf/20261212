package gate

import (
	"net/http/httptest"
	"time"
)

func (m *Manager) shadowWorker() {
	defer m.workers.Done()
	for {
		select {
		case job := <-m.queue:
			m.executeShadow(job)
		case <-m.stop:
			return
		}
	}
}

func (m *Manager) executeShadow(job *shadowJob) {
	defer job.cancel()
	if job.run == nil || !job.run.open.Load() {
		return
	}

	recorder := httptest.NewRecorder()
	start := time.Now()
	panicked := false
	func() {
		defer func() {
			if recover() != nil {
				panicked = true
			}
		}()
		job.run.candidate.Handler.ServeHTTP(recorder, job.request)
	}()

	job.run.candidateCalls.Add(1)
	job.run.candLatency.Observe(time.Since(start))
	if panicked {
		job.run.candidatePanics.Add(1)
		job.run.candidateFailed.Add(1)
		return
	}

	status := recorder.Code
	if status == 0 {
		status = 200
	}
	failed := false
	if isBusinessError(status, recorder.Header()) {
		job.run.candidateErrors.Add(1)
		failed = true
	}
	if status != job.prodStatus ||
		!equivalentResponse(recorder.Body.Bytes(), job.prodBody) {
		job.run.mismatches.Add(1)
		failed = true
	}
	if failed {
		job.run.candidateFailed.Add(1)
	}
}
