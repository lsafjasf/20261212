package clock

import (
	"fmt"
	"time"
)

const scheduleChunk = 512

type commandKind uint8

const (
	commandSchedule commandKind = iota
	commandCancel
	commandSetMode
	commandStats
	commandClose
)

type schedulerCommand struct {
	kind     commandKind
	requests []Request
	id       uint64
	mode     Mode
	reply    chan commandResult
}

type commandResult struct {
	ids   []uint64
	ok    bool
	stats Stats
}

// Schedule registers one wakeup and waits until it is visible to the timer loop.
func (s *Scheduler) Schedule(req Request) (uint64, error) {
	ids, err := s.ScheduleMany([]Request{req})
	if err != nil {
		return 0, err
	}
	return ids[0], nil
}

// ScheduleMany registers a group of wakeups with one control-plane round trip.
// This is the preferred path for batch producers.
func (s *Scheduler) ScheduleMany(reqs []Request) ([]uint64, error) {
	if len(reqs) == 0 {
		return nil, nil
	}
	for i := range reqs {
		if reqs[i].Deadline.IsZero() {
			return nil, fmt.Errorf("%w at index %d", ErrInvalidDeadline, i)
		}
		if reqs[i].Priority == "" {
			reqs[i].Priority = PriorityBatch
		}
		if !reqs[i].Priority.Valid() {
			return nil, fmt.Errorf("%w at index %d", ErrInvalidPriority, i)
		}
	}
	result, err := s.submit(schedulerCommand{kind: commandSchedule, requests: reqs})
	if err != nil {
		return nil, err
	}
	return result.ids, nil
}

// SetMode switches the quantization policy while the scheduler is running.
// Pending batch wakeups are re-bucketed immediately.
func (s *Scheduler) SetMode(mode Mode) error {
	if !mode.Valid() {
		return ErrInvalidMode
	}
	_, err := s.submit(schedulerCommand{kind: commandSetMode, mode: mode})
	return err
}

// Cancel removes a pending wakeup. It returns false for unknown or dispatched IDs.
func (s *Scheduler) Cancel(id uint64) bool {
	result, err := s.submit(schedulerCommand{kind: commandCancel, id: id})
	if err != nil {
		return false
	}
	return result.ok
}

// Stats returns a consistent snapshot from the scheduler loop.
func (s *Scheduler) Stats() Stats {
	result, err := s.submit(schedulerCommand{kind: commandStats})
	if err != nil {
		return Stats{Mode: s.cfg.Mode}
	}
	return result.stats
}

// Close releases the scheduler. Pending wakeups are not flushed.
func (s *Scheduler) Close() error {
	s.closeOnce.Do(func() {
		s.submitMu.Lock()
		s.closed.Store(true)
		reply := make(chan commandResult, 1)
		s.commands <- schedulerCommand{kind: commandClose, reply: reply}
		<-reply
		s.submitMu.Unlock()
		<-s.done
	})
	return nil
}

func (s *Scheduler) submit(cmd schedulerCommand) (commandResult, error) {
	s.submitMu.RLock()
	defer s.submitMu.RUnlock()
	if s.closed.Load() {
		return commandResult{}, ErrClosed
	}
	cmd.reply = make(chan commandResult, 1)
	s.commands <- cmd
	return <-cmd.reply, nil
}

func (s *Scheduler) handleCommand(high, batch *jobHeap, stats *Stats, cmd schedulerCommand) {
	switch cmd.kind {
	case commandSchedule:
		s.handleSchedule(high, batch, stats, cmd)
	case commandCancel:
		_, ok := high.remove(cmd.id)
		if !ok {
			_, ok = batch.remove(cmd.id)
		}
		if ok {
			stats.Cancelled++
		}
		stats.Pending = high.Len() + batch.Len()
		cmd.reply <- commandResult{ok: ok}
	case commandSetMode:
		s.handleSetMode(high, batch, stats, cmd.mode)
		cmd.reply <- commandResult{}
	case commandStats:
		stats.Pending = high.Len() + batch.Len()
		cmd.reply <- commandResult{stats: *stats}
	case commandClose:
		cmd.reply <- commandResult{}
	}
}

func (s *Scheduler) handleSchedule(high, batch *jobHeap, stats *Stats, cmd schedulerCommand) {
	now := time.Now()
	ids := make([]uint64, len(cmd.requests))
	items := make([]*job, len(cmd.requests))
	for i, req := range cmd.requests {
		id := s.nextID.Add(1)
		items[i] = &job{id: id, req: req, due: s.dueFor(req, stats.Mode, now)}
		ids[i] = id

		stats.Scheduled++
		if req.Priority == PriorityInteractive {
			stats.InteractiveScheduled++
		} else {
			stats.BatchScheduled++
		}
	}

	added := 0
	for _, item := range items {
		if item.req.Priority != PriorityInteractive {
			continue
		}
		high.add(item)
		added++
		if added%scheduleChunk == 0 {
			s.dispatchDue(high, stats, time.Now())
		}
	}
	for _, item := range items {
		if item.req.Priority == PriorityInteractive {
			continue
		}
		if stats.Mode == ModePrecise {
			high.add(item)
		} else {
			batch.add(item)
		}
		added++
		if added%scheduleChunk == 0 {
			s.dispatchDue(high, stats, time.Now())
		}
	}
	stats.Pending = high.Len() + batch.Len()
	cmd.reply <- commandResult{ids: ids}
}

func (s *Scheduler) handleSetMode(high, batch *jobHeap, stats *Stats, mode Mode) {
	if stats.Mode == mode {
		return
	}
	stats.Mode = mode
	stats.ModeSwitches++

	items := make([]*job, 0, high.Len()+batch.Len())
	items = append(items, high.items...)
	items = append(items, batch.items...)
	*high = *newJobHeap()
	*batch = *newJobHeap()

	now := time.Now()
	for _, item := range items {
		item.due = s.dueFor(item.req, mode, now)
		if item.req.Priority == PriorityInteractive || mode == ModePrecise {
			high.add(item)
		} else {
			batch.add(item)
		}
	}
	stats.Pending = high.Len() + batch.Len()
}

func (s *Scheduler) dueFor(req Request, mode Mode, now time.Time) time.Time {
	bucket := s.cfg.PreciseBucket
	if req.Priority == PriorityBatch && mode == ModeCoarse {
		bucket = s.cfg.CoarseBucket
		if s.cfg.BatchSLO < bucket {
			bucket = s.cfg.BatchSLO
		}
		if bucket > coarseJitterReserve {
			bucket -= coarseJitterReserve
		}
	}
	due := ceilTo(req.Deadline, bucket)
	if due.Before(now) {
		return now
	}
	return due
}

func ceilTo(t time.Time, quantum time.Duration) time.Time {
	remainder := time.Duration(t.UnixNano() % int64(quantum))
	if remainder < 0 {
		remainder += quantum
	}
	if remainder == 0 {
		return t
	}
	return t.Add(quantum - remainder)
}
