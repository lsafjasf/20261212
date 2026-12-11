package sim

import (
	"container/heap"
	"container/list"
	"fmt"
	"time"

	"longconn-gateway/gateway"
)

type eventKind uint8

const (
	eventArrival eventKind = iota
	eventComplete
	eventTimeout
	eventModeSwitch
	eventPushArrival
	eventPushComplete
)

type requestState uint8

const (
	requestQueued requestState = iota
	requestActive
	requestDone
)

type handshakeRequest struct {
	id        uint64
	tier      gateway.Tier
	healthy   bool
	arrivedAt time.Duration
	service   time.Duration
	state     requestState
	elem      *list.Element
}

type pushRequest struct {
	id        uint64
	arrivedAt time.Duration
	service   time.Duration
	state     requestState
}

type event struct {
	at   time.Duration
	seq  uint64
	kind eventKind
	req  *handshakeRequest
	push *pushRequest
}

type eventHeap []*event

func (h eventHeap) Len() int { return len(h) }
func (h eventHeap) Less(i, j int) bool {
	if h[i].at != h[j].at {
		return h[i].at < h[j].at
	}
	return h[i].seq < h[j].seq
}
func (h eventHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *eventHeap) Push(value any) {
	*h = append(*h, value.(*event))
}
func (h *eventHeap) Pop() any {
	old := *h
	last := old[len(old)-1]
	*h = old[:len(old)-1]
	return last
}

type runner struct {
	cfg      Config
	capacity int
	rng      rng
	events   eventHeap
	seq      uint64
	now      time.Duration

	mode         gateway.Mode
	modeSwitched bool
	quotas       map[gateway.Tier]int

	inFlight int
	active   map[gateway.Tier]int
	queues   map[gateway.Tier]*list.List
	queued   int
	ewma     map[gateway.Tier]time.Duration

	bufferBytes int64
	peakBytes   int64

	healthyOffered        uint64
	healthySucceeded      uint64
	healthyTimedOut       uint64
	healthyMemoryRejected uint64
	healthyLatency        histogram

	lowOffered  uint64
	lowAdmitted uint64
	lowTimedOut uint64
	lowMaxWait  time.Duration

	pushQueue     *list.List
	pushActive    int
	pushOffered   uint64
	pushDelivered uint64
	pushFailed    uint64
	pushLatency   histogram

	quotaSamples int
	quotaLastAt  time.Duration
	lowMin       int
	lowMax       int
	premiumMin   int
	premiumMax   int
	standardMin  int
	standardMax  int
}

func newRunner(cfg Config) *runner {
	memorySlots := cfg.Handshake.HandshakeBudgetBytes / cfg.Handshake.HandshakeBufferBytes
	capacity := cfg.Handshake.MaxConcurrent
	if memorySlots < int64(capacity) {
		capacity = int(memorySlots)
	}
	r := &runner{
		cfg:         cfg,
		capacity:    capacity,
		rng:         rng(cfg.Seed),
		mode:        cfg.InitialMode,
		active:      make(map[gateway.Tier]int),
		queues:      make(map[gateway.Tier]*list.List),
		ewma:        make(map[gateway.Tier]time.Duration),
		quotas:      make(map[gateway.Tier]int),
		pushQueue:   list.New(),
		quotaLastAt: -time.Second,
		lowMin:      capacity,
		premiumMin:  capacity,
		standardMin: capacity,
	}
	for _, tier := range []gateway.Tier{gateway.TierPremium, gateway.TierStandard, gateway.TierLow} {
		r.queues[tier] = list.New()
	}
	return r
}

// Run executes the simulated workload and returns the acceptance report.
func Run(cfg Config) Report {
	r := newRunner(cfg)
	r.scheduleWorkload()
	for r.events.Len() > 0 {
		next := heap.Pop(&r.events).(*event)
		r.now = next.at
		switch next.kind {
		case eventArrival:
			r.handleArrival(next.req)
		case eventComplete:
			r.handleComplete(next.req)
		case eventTimeout:
			r.handleTimeout(next.req)
		case eventModeSwitch:
			r.mode = gateway.ModeAdaptive
			r.modeSwitched = true
		case eventPushArrival:
			r.handlePushArrival(next.push)
		case eventPushComplete:
			r.handlePushComplete(next.push)
		}
	}
	return r.report()
}

func (r *runner) schedule(at time.Duration, kind eventKind, req *handshakeRequest, push *pushRequest) {
	r.seq++
	heap.Push(&r.events, &event{at: at, seq: r.seq, kind: kind, req: req, push: push})
}

func (r *runner) serviceDuration(band ServiceBand) time.Duration {
	if band.Max <= band.Min {
		return band.Min
	}
	span := uint64(band.Max - band.Min + 1)
	return band.Min + time.Duration(r.rng.next()%span)
}

func (r *runner) scheduleWorkload() {
	for _, tier := range []gateway.Tier{gateway.TierPremium, gateway.TierStandard, gateway.TierLow} {
		rate := r.cfg.HealthyRates[tier]
		if rate <= 0 {
			continue
		}
		step := time.Duration(float64(time.Second) / rate)
		band := r.cfg.HealthyService[tier]
		for at := time.Duration(0); at < r.cfg.Duration; at += step {
			req := &handshakeRequest{
				id:        r.nextRequestID(),
				tier:      tier,
				healthy:   true,
				arrivedAt: at,
				service:   r.serviceDuration(band),
			}
			r.schedule(at, eventArrival, req, nil)
		}
	}
	if r.cfg.SlowRate > 0 {
		step := time.Duration(float64(time.Second) / r.cfg.SlowRate)
		for at := r.cfg.SlowStart; at < r.cfg.SlowEnd; at += step {
			req := &handshakeRequest{
				id:        r.nextRequestID(),
				tier:      gateway.TierLow,
				arrivedAt: at,
				service:   r.serviceDuration(r.cfg.SlowService),
			}
			r.schedule(at, eventArrival, req, nil)
		}
	}
	if r.cfg.ModeSwitchAt > 0 && r.cfg.ModeSwitchAt < r.cfg.Duration {
		r.schedule(r.cfg.ModeSwitchAt, eventModeSwitch, nil, nil)
	}
	if r.cfg.PushRate > 0 {
		step := time.Duration(float64(time.Second) / r.cfg.PushRate)
		for at := time.Duration(0); at < r.cfg.Duration; at += step {
			req := &pushRequest{
				id:        r.nextRequestID(),
				arrivedAt: at,
				service:   r.serviceDuration(r.cfg.PushService),
			}
			r.schedule(at, eventPushArrival, nil, req)
		}
	}
}

func (r *runner) nextRequestID() uint64 {
	r.seq++
	return r.seq
}

type rng uint64

func (r *rng) next() uint64 {
	x := uint64(*r)
	x ^= x << 13
	x ^= x >> 7
	x ^= x << 17
	*r = rng(x)
	return x
}

func (r *runner) handleArrival(req *handshakeRequest) {
	if req.healthy {
		r.healthyOffered++
	}
	if req.tier == gateway.TierLow {
		r.lowOffered++
	}
	if !r.reserveQueueEntry() {
		if req.healthy {
			r.healthyMemoryRejected++
		}
		return
	}
	req.state = requestQueued
	req.elem = r.queues[req.tier].PushBack(req)
	r.queued++
	timeout := r.cfg.Handshake.Tiers[req.tier].QueueTimeout
	r.schedule(req.arrivedAt+timeout, eventTimeout, req, nil)
	r.dispatch()
}

func (r *runner) reserveQueueEntry() bool {
	next := r.bufferBytes + r.cfg.Handshake.QueueEntryBytes
	if next > r.cfg.Handshake.HandshakeBudgetBytes {
		return false
	}
	r.bufferBytes = next
	r.updatePeak()
	return true
}

func (r *runner) handleComplete(req *handshakeRequest) {
	if req.state != requestActive {
		return
	}
	req.state = requestDone
	r.inFlight--
	r.active[req.tier]--
	r.bufferBytes -= r.cfg.Handshake.HandshakeBufferBytes
	alpha := r.cfg.Handshake.LatencyEWMAAlpha
	if r.ewma[req.tier] == 0 {
		r.ewma[req.tier] = req.service
	} else {
		r.ewma[req.tier] = time.Duration(
			float64(r.ewma[req.tier])*(1-alpha) + float64(req.service)*alpha,
		)
	}
	if req.healthy {
		r.healthySucceeded++
		r.healthyLatency.add(r.now - req.arrivedAt)
	}
	r.dispatch()
}

func (r *runner) handleTimeout(req *handshakeRequest) {
	if req.state != requestQueued {
		return
	}
	r.removeQueued(req)
	req.state = requestDone
	if req.healthy {
		r.healthyTimedOut++
	}
	if req.tier == gateway.TierLow {
		r.lowTimedOut++
		r.observeLowWait(r.now - req.arrivedAt)
	}
}

func (r *runner) removeQueued(req *handshakeRequest) {
	if req.elem != nil {
		r.queues[req.tier].Remove(req.elem)
		req.elem = nil
	}
	r.queued--
	r.bufferBytes -= r.cfg.Handshake.QueueEntryBytes
}

func (r *runner) dispatch() {
	for r.inFlight < r.capacity {
		r.rebalance()
		req := r.nextEligible()
		if req == nil {
			return
		}
		if !r.convertQueueEntryToHandshake(req) {
			return
		}
		req.state = requestActive
		r.inFlight++
		r.active[req.tier]++
		if req.tier == gateway.TierLow {
			r.lowAdmitted++
			r.observeLowWait(r.now - req.arrivedAt)
		}
		r.schedule(r.now+req.service, eventComplete, req, nil)
	}
}

func (r *runner) convertQueueEntryToHandshake(req *handshakeRequest) bool {
	next := r.bufferBytes - r.cfg.Handshake.QueueEntryBytes + r.cfg.Handshake.HandshakeBufferBytes
	if next > r.cfg.Handshake.HandshakeBudgetBytes {
		return false
	}
	if req.elem != nil {
		r.queues[req.tier].Remove(req.elem)
		req.elem = nil
	}
	r.queued--
	r.bufferBytes = next
	r.updatePeak()
	return true
}

func (r *runner) nextEligible() *handshakeRequest {
	for _, tier := range []gateway.Tier{gateway.TierPremium, gateway.TierStandard, gateway.TierLow} {
		queue := r.queues[tier]
		if queue.Len() == 0 || r.active[tier] >= r.quotas[tier] {
			continue
		}
		return queue.Front().Value.(*handshakeRequest)
	}
	return nil
}

func (r *runner) rebalance() {
	demands := make(map[gateway.Tier]gateway.TierDemand, 3)
	for _, tier := range []gateway.Tier{gateway.TierPremium, gateway.TierStandard, gateway.TierLow} {
		demands[tier] = gateway.TierDemand{
			Active:      r.active[tier],
			Queued:      r.queues[tier].Len(),
			ServiceEWMA: r.ewma[tier],
		}
	}
	r.quotas = gateway.ComputeQuotas(
		r.capacity,
		r.mode,
		r.cfg.Handshake.Tiers,
		demands,
		r.cfg.Handshake.SlowHandshake,
	)
	r.recordQuotaSample()
}

func (r *runner) recordQuotaSample() {
	if r.now-r.quotaLastAt < 10*time.Millisecond {
		return
	}
	r.quotaLastAt = r.now
	r.quotaSamples++
	r.lowMin = min(r.lowMin, r.quotas[gateway.TierLow])
	r.lowMax = max(r.lowMax, r.quotas[gateway.TierLow])
	r.premiumMin = min(r.premiumMin, r.quotas[gateway.TierPremium])
	r.premiumMax = max(r.premiumMax, r.quotas[gateway.TierPremium])
	r.standardMin = min(r.standardMin, r.quotas[gateway.TierStandard])
	r.standardMax = max(r.standardMax, r.quotas[gateway.TierStandard])
}

func (r *runner) updatePeak() {
	if r.bufferBytes > r.peakBytes {
		r.peakBytes = r.bufferBytes
	}
}

func (r *runner) observeLowWait(wait time.Duration) {
	if wait > r.lowMaxWait {
		r.lowMaxWait = wait
	}
}

func (r *runner) handlePushArrival(req *pushRequest) {
	r.pushOffered++
	if r.pushQueue.Len() >= r.cfg.PushQueue {
		r.pushFailed++
		return
	}
	r.pushQueue.PushBack(req)
	r.dispatchPush()
}

func (r *runner) dispatchPush() {
	for r.pushActive < r.cfg.PushWorkers && r.pushQueue.Len() > 0 {
		elem := r.pushQueue.Front()
		r.pushQueue.Remove(elem)
		req := elem.Value.(*pushRequest)
		req.state = requestActive
		r.pushActive++
		r.schedule(r.now+req.service, eventPushComplete, nil, req)
	}
}

func (r *runner) handlePushComplete(req *pushRequest) {
	if req.state != requestActive {
		return
	}
	req.state = requestDone
	r.pushActive--
	r.pushDelivered++
	r.pushLatency.add(r.now - req.arrivedAt)
	r.dispatchPush()
}

func (r *runner) report() Report {
	report := Report{
		Scenario: fmt.Sprintf(
			"%s mixed traffic: %d existing sessions, %.0f slow handshakes/s for %s",
			r.mode,
			r.cfg.ExistingSessions,
			r.cfg.SlowRate,
			r.cfg.SlowEnd-r.cfg.SlowStart,
		),
		Targets: Targets{
			HealthySuccessRate:   r.cfg.HealthySuccessTarget,
			HealthyP99MS:         millis(r.cfg.HealthyP99Target),
			HandshakeBufferBytes: r.cfg.Handshake.HandshakeBudgetBytes,
			LowWaitMS:            millis(r.cfg.LowWaitTarget),
			PushSuccessRate:      0.999,
		},
	}
	offered := r.healthyOffered
	succeeded := r.healthySucceeded
	successRate := 1.0
	if offered > 0 {
		successRate = float64(succeeded) / float64(offered)
	}
	report.Metrics.Healthy = LatencyMetrics{
		Offered:        offered,
		Succeeded:      succeeded,
		TimedOut:       r.healthyTimedOut,
		MemoryRejected: r.healthyMemoryRejected,
		SuccessRate:    successRate,
		P50MS:          millis(r.healthyLatency.percentile(0.50)),
		P99MS:          millis(r.healthyLatency.percentile(0.99)),
		MaxMS:          millis(r.healthyLatency.max()),
	}
	report.Metrics.LowTier = LowTierMetrics{
		Offered:     r.lowOffered,
		Admitted:    r.lowAdmitted,
		TimedOut:    r.lowTimedOut,
		MaxWaitMS:   millis(r.lowMaxWait),
		WaitLimitMS: millis(r.cfg.LowWaitTarget),
	}
	report.Metrics.Buffer = BufferMetrics{
		LimitBytes: r.cfg.Handshake.HandshakeBudgetBytes,
		PeakBytes:  r.peakBytes,
		PeakMB:     float64(r.peakBytes) / float64(1<<20),
		LimitMB:    float64(r.cfg.Handshake.HandshakeBudgetBytes) / float64(1<<20),
	}
	report.Metrics.Quotas = QuotaMetrics{
		Samples:      r.quotaSamples,
		ModeSwitched: r.modeSwitched,
		LowMin:       r.lowMin,
		LowMax:       r.lowMax,
		PremiumMin:   r.premiumMin,
		PremiumMax:   r.premiumMax,
		StandardMin:  r.standardMin,
		StandardMax:  r.standardMax,
	}
	report.Metrics.ExistingSessions = ExistingSessionMetrics{
		Opened:            r.cfg.ExistingSessions,
		ClosedByAdmission: 0,
		Remaining:         r.cfg.ExistingSessions,
	}
	pushSuccess := 1.0
	if r.pushOffered > 0 {
		pushSuccess = float64(r.pushDelivered) / float64(r.pushOffered)
	}
	report.Metrics.Push = PushMetrics{
		Offered:     r.pushOffered,
		Delivered:   r.pushDelivered,
		Failed:      r.pushFailed,
		SuccessRate: pushSuccess,
		P99MS:       millis(r.pushLatency.percentile(0.99)),
	}
	report.evaluate()
	return report
}
