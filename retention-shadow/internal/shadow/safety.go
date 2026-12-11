package shadow

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"time"

	"retention-shadow/internal/digest"
	"retention-shadow/internal/planfile"
	"retention-shadow/internal/resource"
	"retention-shadow/internal/retention"
)

// recheck recomputes every decision from the source stream and proves three
// invariants against the frozen plan before returning:
//
//  1. the source digest matches the shadow run (no source drift);
//  2. the decision digest matches (same policy, same inputs, same outcomes);
//  3. every frozen plan bit equals the freshly recomputed decision (no plan
//     drift or on-disk corruption).
//
// It streams the whole window and allocates only fixed-size scratch buffers.
func (e *Engine) recheck() (Report, resource.Snapshot, Reasons, error) {
	mon := resource.Start()
	start := time.Now()

	planHasher := sha256.New()
	reader, err := planfile.Open(e.planPath(), planHeader(e.cfg, policyHashBytes(e.cfg.Policy)), planHasher)
	if err != nil {
		mon.Stop(0)
		if errors.Is(err, planfile.ErrPlanMismatch) || errors.Is(err, planfile.ErrCorruptPlan) {
			return Report{}, resource.Snapshot{}, Reasons{}, errors.Join(ErrPlanDrift, err)
		}
		return Report{}, resource.Snapshot{}, Reasons{}, err
	}

	sourceHasher := digest.New()
	decisionHasher := digest.New()
	var reasons Reasons
	var msgBuf []byte
	var decBuf []byte
	var sequence int64

	recheckErr := e.gen.StreamE(func(m retention.Message) bool {
		if e.cfg.TamperSource && sequence == e.cfg.Window.Count()/2 {
			m.TenantID++
		}
		msgBuf = retention.EncodeMessage(msgBuf[:0], m)
		sourceHasher.Write(msgBuf)

		d := e.cfg.Policy.Evaluate(m, e.cfg.Window.WatermarkUnixNano)
		decBuf = retention.EncodeDecision(decBuf[:0], d)
		decisionHasher.Write(decBuf)
		reasons.add(d.Reason)

		bit, perr := reader.Next()
		if perr != nil {
			err = errors.Join(ErrPlanDrift, perr)
			return false
		}
		if bit != d.Delete() {
			err = errors.Join(ErrPlanDrift, errors.New("plan bit disagrees with recomputed decision"))
			return false
		}
		sequence++
		return true
	})
	if recheckErr != nil {
		reader.Close()
		mon.Stop(0)
		return Report{}, resource.Snapshot{}, Reasons{}, recheckErr
	}
	if err != nil {
		reader.Close()
		mon.Stop(0)
		return Report{}, resource.Snapshot{}, Reasons{}, err
	}
	if cerr := reader.Close(); cerr != nil {
		mon.Stop(0)
		return Report{}, resource.Snapshot{}, Reasons{}, errors.Join(ErrPlanDrift, cerr)
	}

	res := mon.Stop(e.cfg.Window.Count())
	sourceDigestHex := sourceHasher.Hex()
	decisionDigestHex := decisionHasher.Hex()
	planHeader := reader.Header()
	frozenSource := hex.EncodeToString(planHeader.SourceDigest[:])
	frozenDecision := hex.EncodeToString(planHeader.DecisionDigest[:])
	if sourceDigestHex != frozenSource {
		return Report{}, resource.Snapshot{}, Reasons{}, errors.Join(ErrSourceDrift,
			errors.New("recomputed source digest differs from frozen plan"))
	}
	if decisionDigestHex != frozenDecision {
		return Report{}, resource.Snapshot{}, Reasons{}, errors.Join(ErrPolicyDrift,
			errors.New("recomputed decision digest differs from frozen plan"))
	}
	report := e.buildReport(ModeVerify, reasons, sourceDigestHex,
		decisionDigestHex, hex.EncodeToString(planHasher.Sum(nil)),
		0, time.Since(start))
	report.PlanBytes = e.planSize()
	return report, res, reasons, nil
}

// Verify runs the full recheck and compares its digests to the frozen plan.
// It never touches the delete sink.
func (e *Engine) Verify() (*StageResult, error) {
	report, res, _, err := e.recheck()
	if err != nil {
		return nil, err
	}
	return &StageResult{Report: report, Resources: res}, nil
}

// Apply first performs the entire recheck; only when every invariant holds
// does it stream the frozen bitmap and issue deletes for the set bits. A
// delete call is therefore impossible after any source, policy or plan
// drift.
func (e *Engine) Apply(sink DeleteSink) (*StageResult, error) {
	verified, _, _, err := e.recheck()
	if err != nil {
		return nil, err
	}

	mon := resource.Start()
	start := time.Now()
	planHasher := sha256.New()
	reader, err := planfile.Open(e.planPath(), planHeader(e.cfg, policyHashBytes(e.cfg.Policy)), planHasher)
	if err != nil {
		mon.Stop(0)
		return nil, errors.Join(ErrPlanDrift, err)
	}

	var seq int64
	for {
		bit, perr := reader.Next()
		if perr != nil {
			reader.Close()
			mon.Stop(0)
			return nil, errors.Join(ErrPlanDrift, perr)
		}
		if bit {
			if derr := sink.Delete(e.cfg.Window.StartSequence + seq); derr != nil {
				reader.Close()
				mon.Stop(0)
				return nil, derr
			}
		}
		seq++
		if seq == e.cfg.Window.Count() {
			break
		}
	}
	if cerr := reader.Close(); cerr != nil {
		mon.Stop(0)
		return nil, errors.Join(ErrPlanDrift, cerr)
	}

	res := mon.Stop(e.cfg.Window.Count())
	report := Report{
		Mode:              ModeApply,
		Window:            e.cfg.Window,
		PolicyVersion:     e.cfg.Policy.Version,
		PolicyHash:        digest.Of(retention.CanonicalPolicy(e.cfg.Policy)),
		MessageCount:      e.cfg.Window.Count(),
		DeleteCount:       verified.DeleteCount,
		KeepCount:         verified.KeepCount,
		SourceDigest:      verified.SourceDigest,
		DecisionDigest:    verified.DecisionDigest,
		PlanDigest:        hex.EncodeToString(planHasher.Sum(nil)),
		PlanPath:          e.planPath(),
		PlanBytes:         e.planSize(),
		Reasons:           verified.Reasons,
		ElapsedMS:         time.Since(start).Milliseconds(),
		MessagesPerSecond: throughput(e.cfg.Window.Count(), time.Since(start)),
	}
	return &StageResult{Report: report, Resources: res}, nil
}

func throughput(count int64, elapsed time.Duration) float64 {
	if elapsed <= 0 {
		return 0
	}
	return float64(count) / elapsed.Seconds()
}
