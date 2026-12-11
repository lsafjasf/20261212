package shadow

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"retention-shadow/internal/digest"
	"retention-shadow/internal/planfile"
	"retention-shadow/internal/resource"
	"retention-shadow/internal/retention"
	"retention-shadow/internal/synth"
)

// Drift errors are returned before any delete call is issued.
var (
	ErrSourceDrift = errors.New("source stream drifted between stages")
	ErrPolicyDrift = errors.New("policy drifted between stages")
	ErrPlanDrift   = errors.New("frozen plan drifted or is corrupt")
)

// Engine runs the shadow/verify/apply pipeline against a deterministic
// synthetic stream that stands in for the online message feed.
type Engine struct {
	cfg Config
	gen *synth.Generator
}

func NewEngine(cfg Config) *Engine {
	return &Engine{
		cfg: cfg,
		gen: synth.NewGenerator(cfg.Window, cfg.Policy.TTLSeconds),
	}
}

func policyHashBytes(p *retention.Policy) [32]byte {
	var out [32]byte
	sum, _ := hex.DecodeString(digest.Of(retention.CanonicalPolicy(p)))
	copy(out[:], sum)
	return out
}

func (e *Engine) planPath() string {
	return filepath.Join(e.cfg.PlanDir, e.cfg.PlanName)
}

func (e *Engine) planSize() int64 {
	info, err := os.Stat(e.planPath())
	if err != nil {
		return 0
	}
	return info.Size()
}

// stampDigests writes the shadow stage's frozen source and decision digests
// into the plan header extension (bytes 72..136) without touching the bitmap.
func (e *Engine) stampDigests(sourceDigestHex, decisionDigestHex string) error {
	src, err := hex.DecodeString(sourceDigestHex)
	if err != nil {
		return err
	}
	dec, err := hex.DecodeString(decisionDigestHex)
	if err != nil {
		return err
	}
	f, err := os.OpenFile(e.planPath(), os.O_RDWR, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()
	if _, err := f.WriteAt(src, int64(planfile.HeaderSize()+40)); err != nil {
		return err
	}
	if _, err := f.WriteAt(dec, int64(planfile.HeaderSize()+72)); err != nil {
		return err
	}
	return f.Sync()
}

// hashPlanFile streams the whole plan through SHA-256 and returns the digest
// plus the file size, using a fixed-size read buffer.
func (e *Engine) hashPlanFile() (string, int64, error) {
	f, err := os.Open(e.planPath())
	if err != nil {
		return "", 0, err
	}
	defer f.Close()
	h := sha256.New()
	buf := make([]byte, 1<<20)
	if _, err := io.CopyBuffer(h, f, buf); err != nil {
		return "", 0, err
	}
	info, err := f.Stat()
	if err != nil {
		return "", 0, err
	}
	return hex.EncodeToString(h.Sum(nil)), info.Size(), nil
}

// Run executes the configured mode and returns the per-stage results.
func (e *Engine) Run(sink DeleteSink) (map[Mode]*StageResult, error) {
	switch e.cfg.Mode {
	case ModeShadow:
		r, err := e.Shadow()
		return map[Mode]*StageResult{ModeShadow: r}, err
	case ModeVerify:
		r, err := e.Verify()
		return map[Mode]*StageResult{ModeVerify: r}, err
	case ModeApply:
		r, err := e.Apply(sink)
		return map[Mode]*StageResult{ModeApply: r}, err
	case ModeAll:
		return e.runAll(sink)
	default:
		return nil, fmt.Errorf("unknown mode %q", e.cfg.Mode)
	}
}

func (e *Engine) runAll(sink DeleteSink) (map[Mode]*StageResult, error) {
	out := map[Mode]*StageResult{}
	sh, err := e.Shadow()
	if err != nil {
		return out, err
	}
	out[ModeShadow] = sh
	vf, err := e.Verify()
	if err != nil {
		return out, err
	}
	out[ModeVerify] = vf
	ap, err := e.Apply(sink)
	if err != nil {
		return out, err
	}
	out[ModeApply] = ap
	return out, nil
}

// Shadow evaluates the policy over the whole window without any side effect
// on the online stream, persisting the frozen deletion bitmap.
func (e *Engine) Shadow() (*StageResult, error) {
	mon := resource.Start()
	start := time.Now()

	if err := os.MkdirAll(e.cfg.PlanDir, 0o755); err != nil {
		return nil, fmt.Errorf("create plan dir: %w", err)
	}
	header := planHeader(e.cfg, policyHashBytes(e.cfg.Policy))
	planHasher := sha256.New()
	writer, err := planfile.Create(e.planPath(), header, planHasher)
	if err != nil {
		return nil, err
	}

	sourceHasher := digest.New()
	decisionHasher := digest.New()
	// First pass: evaluate every message, accumulate the source and decision
	// digests, and record the deletion bits in memory-sized scratch space via
	// the writer. The frozen digests are stamped into a sidecar header after
	// the pass; until then the bitmap alone is on disk.
	var reasons Reasons
	var msgBuf []byte
	var decBuf []byte

	e.gen.Stream(func(m retention.Message) bool {
		msgBuf = retention.EncodeMessage(msgBuf[:0], m)
		sourceHasher.Write(msgBuf)

		d := e.cfg.Policy.Evaluate(m, e.cfg.Window.WatermarkUnixNano)
		decBuf = retention.EncodeDecision(decBuf[:0], d)
		decisionHasher.Write(decBuf)

		if err = writer.Append(d.Delete()); err != nil {
			return false
		}
		reasons.add(d.Reason)
		return true
	})
	if err != nil {
		writer.Close()
		return nil, err
	}
	sourceDigestHex := sourceHasher.Hex()
	decisionDigestHex := decisionHasher.Hex()
	planBytes, err := writer.Close()
	if err != nil {
		return nil, err
	}

	// Second tiny step: persist the frozen digests into the plan header so a
	// later verify/apply stage can prove source and decision identity.
	if err := e.stampDigests(sourceDigestHex, decisionDigestHex); err != nil {
		return nil, err
	}
	planHasher.Reset()
	planDigestHex, planBytes, err := e.hashPlanFile()
	if err != nil {
		return nil, err
	}

	elapsed := time.Since(start)
	res := mon.Stop(e.cfg.Window.Count())
	report := e.buildReport(ModeShadow, reasons, sourceDigestHex,
		decisionDigestHex, planDigestHex,
		planBytes, elapsed)
	return &StageResult{Report: report, Resources: res}, nil
}

func (r *Reasons) add(reason retention.Reason) {
	switch reason {
	case retention.ReasonLegalHold:
		r.LegalHold++
	case retention.ReasonProtectedTenant:
		r.ProtectedTenant++
	case retention.ReasonTTLExpired:
		r.TTLExpired++
	case retention.ReasonWithinRetention:
		r.WithinRetention++
	}
}

func (e *Engine) buildReport(mode Mode, reasons Reasons, sourceDigest,
	decisionDigest, planDigest string, planBytes int64, elapsed time.Duration) Report {
	count := e.cfg.Window.Count()
	secs := elapsed.Seconds()
	mps := 0.0
	if secs > 0 {
		mps = float64(count) / secs
	}
	return Report{
		Mode:              mode,
		Window:            e.cfg.Window,
		PolicyVersion:     e.cfg.Policy.Version,
		PolicyHash:        digest.Of(retention.CanonicalPolicy(e.cfg.Policy)),
		MessageCount:      count,
		DeleteCount:       reasons.TTLExpired,
		KeepCount:         count - reasons.TTLExpired,
		SourceDigest:      sourceDigest,
		DecisionDigest:    decisionDigest,
		PlanDigest:        planDigest,
		PlanPath:          e.planPath(),
		PlanBytes:         planBytes,
		Reasons:           reasons,
		ElapsedMS:         elapsed.Milliseconds(),
		MessagesPerSecond: mps,
	}
}
