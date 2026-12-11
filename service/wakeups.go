package service

import (
	"errors"
	"net/http"
	"time"

	"github.com/lsafjasf/20261212/clock"
)

type wakeupPayload struct {
	Deadline       time.Time      `json:"deadline"`
	DeadlineUnixMS *int64         `json:"deadline_unix_ms"`
	Priority       clock.Priority `json:"priority"`
	Wait           *bool          `json:"wait"`
}

type wakeupResponse struct {
	ID         uint64         `json:"id"`
	Deadline   time.Time      `json:"deadline"`
	Priority   clock.Priority `json:"priority"`
	Mode       clock.Mode     `json:"mode"`
	Dispatched time.Time      `json:"dispatched"`
	LatenessMS float64        `json:"lateness_ms"`
	Missed     bool           `json:"missed"`
}

type batchPayload struct {
	Wakeups []wakeupPayload `json:"wakeups"`
}

func (h *Handler) scheduleWakeup(w http.ResponseWriter, r *http.Request) {
	var payload wakeupPayload
	if err := decodeJSON(w, r, &payload); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	deadline, err := parseDeadline(payload.Deadline, payload.DeadlineUnixMS)
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	if payload.Priority == "" {
		payload.Priority = clock.PriorityBatch
	}
	if !payload.Priority.Valid() {
		writeError(w, http.StatusBadRequest, clock.ErrInvalidPriority)
		return
	}
	wait := true
	if payload.Wait != nil {
		wait = *payload.Wait
	}

	events := make(chan clock.Event, 1)
	request := clock.Request{Deadline: deadline, Priority: payload.Priority}
	if wait {
		request.Callback = func(event clock.Event) { events <- event }
	}
	id, err := h.scheduler.Schedule(request)
	if err != nil {
		status := http.StatusBadRequest
		if errors.Is(err, clock.ErrClosed) {
			status = http.StatusServiceUnavailable
		}
		writeError(w, status, err)
		return
	}
	if !wait {
		writeJSON(w, http.StatusAccepted, map[string]any{
			"id":       id,
			"accepted": true,
			"deadline": deadline,
			"priority": payload.Priority,
		})
		return
	}

	select {
	case event := <-events:
		cfg := h.scheduler.Config()
		slo := cfg.InteractiveSLO
		if event.Priority == clock.PriorityBatch {
			slo = cfg.BatchSLO
		}
		writeJSON(w, http.StatusOK, wakeupResponse{
			ID:         event.ID,
			Deadline:   event.Deadline,
			Priority:   event.Priority,
			Mode:       event.Mode,
			Dispatched: event.Dispatched,
			LatenessMS: float64(event.Lateness) / float64(time.Millisecond),
			Missed:     event.Lateness > slo,
		})
	case <-r.Context().Done():
		h.scheduler.Cancel(id)
	}
}

func (h *Handler) scheduleBatch(w http.ResponseWriter, r *http.Request) {
	var payload batchPayload
	if err := decodeJSON(w, r, &payload); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	if len(payload.Wakeups) == 0 {
		writeError(w, http.StatusBadRequest, errors.New("wakeups must not be empty"))
		return
	}

	requests := make([]clock.Request, len(payload.Wakeups))
	for i, item := range payload.Wakeups {
		deadline, err := parseDeadline(item.Deadline, item.DeadlineUnixMS)
		if err != nil {
			writeError(w, http.StatusBadRequest, err)
			return
		}
		priority := item.Priority
		if priority == "" {
			priority = clock.PriorityBatch
		}
		if !priority.Valid() {
			writeError(w, http.StatusBadRequest, clock.ErrInvalidPriority)
			return
		}
		requests[i] = clock.Request{Deadline: deadline, Priority: priority}
	}

	ids, err := h.scheduler.ScheduleMany(requests)
	if err != nil {
		status := http.StatusBadRequest
		if errors.Is(err, clock.ErrClosed) {
			status = http.StatusServiceUnavailable
		}
		writeError(w, status, err)
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]any{
		"accepted": len(ids),
		"ids":      ids,
	})
}
