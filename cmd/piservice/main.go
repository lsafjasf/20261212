package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"log"
	"math"
	"net/http"
	"os"
	"os/signal"
	"runtime"
	"syscall"
	"time"

	"github.com/lsafjasf/20261212/scheduler"
)

func main() {
	addr := flag.String("addr", ":8080", "HTTP listen address")
	lowDeadline := flag.Duration("low-deadline", 7*time.Second, "maximum low-priority deferral")
	flag.Parse()

	parallelism := runtime.NumCPU()
	if parallelism > scheduler.MaxWorkers {
		parallelism = scheduler.MaxWorkers
	}
	runtime.GOMAXPROCS(parallelism)

	engine := scheduler.New(scheduler.Config{
		Workers:             parallelism,
		LowPriorityDeadline: *lowDeadline,
	})
	engine.Start(context.Background())
	defer engine.Close()

	handler := &apiServer{engine: engine}
	server := &http.Server{
		Addr:              *addr,
		Handler:           handler,
		ReadHeaderTimeout: 2 * time.Second,
		IdleTimeout:       30 * time.Second,
	}

	signals, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	go func() {
		<-signals.Done()
		shutdownContext, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdownContext)
	}()

	log.Printf("priority-inheritance service listening on %s with %d workers", *addr, parallelism)
	if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Printf("server stopped: %v", err)
		os.Exit(1)
	}
}

type apiServer struct {
	engine *scheduler.Engine
}

func (s *apiServer) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	switch {
	case request.Method == http.MethodGet && request.URL.Path == "/healthz":
		s.health(writer)
	case request.Method == http.MethodGet && request.URL.Path == "/v1/config":
		s.config(writer)
	case request.Method == http.MethodGet && request.URL.Path == "/v1/metrics":
		s.metrics(writer)
	case request.Method == http.MethodPut && request.URL.Path == "/v1/inheritance":
		s.setInheritance(writer, request)
	case request.Method == http.MethodPost && request.URL.Path == "/v1/jobs":
		s.submitJob(writer, request)
	default:
		writeJSON(writer, http.StatusNotFound, map[string]string{"error": "not found"})
	}
}

func (s *apiServer) health(writer http.ResponseWriter) {
	writeJSON(writer, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *apiServer) config(writer http.ResponseWriter) {
	metrics, err := s.engine.Snapshot(context.Background())
	if err != nil {
		writeEngineError(writer, err)
		return
	}
	writeJSON(writer, http.StatusOK, map[string]any{
		"scope":                    metrics.Scope.String(),
		"workers":                  metrics.Workers,
		"cpu_parallelism_limit":    metrics.CPUParallelismLimit,
		"low_priority_deadline_ms": durationMS(metrics.LowPriorityDeadline),
		"high_priority_budget_ms":  95,
	})
}

func (s *apiServer) metrics(writer http.ResponseWriter) {
	metrics, err := s.engine.Snapshot(context.Background())
	if err != nil {
		writeEngineError(writer, err)
		return
	}
	writeJSON(writer, http.StatusOK, map[string]any{
		"metrics":                  metrics,
		"high_priority_p99_ms":     durationMS(metrics.HighPriorityP99),
		"high_priority_max_ms":     durationMS(metrics.HighPriorityMax),
		"low_priority_deadline_ms": durationMS(metrics.LowPriorityDeadline),
		"cpu_parallelism_limit":    metrics.CPUParallelismLimit,
	})
}

type scopePayload struct {
	Scope string `json:"scope"`
}

func (s *apiServer) setInheritance(writer http.ResponseWriter, request *http.Request) {
	var payload scopePayload
	if err := decodeJSON(request, &payload); err != nil {
		writeJSON(writer, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	scope, err := scheduler.ParseScope(payload.Scope)
	if err != nil {
		writeJSON(writer, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if err := s.engine.SetInheritanceScope(request.Context(), scope); err != nil {
		writeEngineError(writer, err)
		return
	}
	writeJSON(writer, http.StatusOK, map[string]string{"scope": scope.String()})
}

type jobPayload struct {
	ID       string        `json:"id"`
	Priority string        `json:"priority"`
	Steps    []stepPayload `json:"steps"`
}

type stepPayload struct {
	Name    string  `json:"name"`
	Lock    string  `json:"lock"`
	Release bool    `json:"release"`
	WorkMS  float64 `json:"work_ms"`
}

func (s *apiServer) submitJob(writer http.ResponseWriter, request *http.Request) {
	var payload jobPayload
	if err := decodeJSON(request, &payload); err != nil {
		writeJSON(writer, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	priority, err := scheduler.ParsePriority(payload.Priority)
	if err != nil {
		writeJSON(writer, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	steps := make([]scheduler.Step, 0, len(payload.Steps))
	for _, step := range payload.Steps {
		if step.WorkMS < 0 || math.IsNaN(step.WorkMS) || math.IsInf(step.WorkMS, 0) {
			writeJSON(writer, http.StatusBadRequest, map[string]string{"error": "work_ms must be non-negative"})
			return
		}
		steps = append(steps, scheduler.Step{
			Name:    step.Name,
			Lock:    step.Lock,
			Release: step.Release,
			Work:    time.Duration(step.WorkMS * float64(time.Millisecond)),
		})
	}
	_, err = s.engine.Submit(request.Context(), scheduler.JobSpec{
		ID:       payload.ID,
		Priority: priority,
		Steps:    steps,
	})
	if err != nil {
		writeEngineError(writer, err)
		return
	}
	writeJSON(writer, http.StatusAccepted, map[string]string{"id": payload.ID, "status": "accepted"})
}

func decodeJSON(request *http.Request, target any) error {
	decoder := json.NewDecoder(io.LimitReader(request.Body, 1<<20))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return err
	}
	if decoder.Decode(&struct{}{}) != io.EOF {
		return errors.New("request body must contain one JSON object")
	}
	return nil
}

func writeEngineError(writer http.ResponseWriter, err error) {
	status := http.StatusInternalServerError
	switch {
	case errors.Is(err, scheduler.ErrDuplicateJob):
		status = http.StatusConflict
	case errors.Is(err, scheduler.ErrClosed), errors.Is(err, scheduler.ErrNotStarted):
		status = http.StatusServiceUnavailable
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		status = http.StatusRequestTimeout
	}
	writeJSON(writer, status, map[string]string{"error": err.Error()})
}

func writeJSON(writer http.ResponseWriter, status int, payload any) {
	writer.Header().Set("Content-Type", "application/json")
	writer.WriteHeader(status)
	_ = json.NewEncoder(writer).Encode(payload)
}

func durationMS(value time.Duration) float64 {
	return float64(value) / float64(time.Millisecond)
}
