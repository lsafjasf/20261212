package main

import (
	"encoding/binary"
	"flag"
	"fmt"
	"os"
	"runtime"
	"sort"
	"time"

	"github.com/lsafjasf/20261212/internal/tmib"
)

type benchResult struct {
	ElementCount   uint64  `json:"element_count"`
	InputBytes     uint64  `json:"input_bytes"`
	InputMiB       float64 `json:"input_mib"`
	Repeats        int     `json:"repeats"`
	RestartMarkers uint64  `json:"restart_markers"`

	BaselineSeconds   float64 `json:"baseline_median_seconds"`
	ValidatedSeconds  float64 `json:"validated_median_seconds"`
	BaselineMiBPerS   float64 `json:"baseline_median_mib_per_second"`
	ValidatedMiBPerS  float64 `json:"validated_median_mib_per_second"`
	ValidatedOverBase float64 `json:"validated_over_baseline"`

	ThroughputFloor float64 `json:"throughput_floor"`
	ThroughputPass  bool    `json:"throughput_pass"`

	MemoryScaleMiB float64 `json:"memory_scale_mib"`
	PeakRSSMiB     float64 `json:"peak_rss_mib"`
	MemoryLimitMiB float64 `json:"memory_limit_mib"`
	MemoryPass     bool    `json:"memory_pass"`

	OverallPass bool `json:"overall_pass"`
}

func runBench(args []string) {
	fs := flag.NewFlagSet("bench", flag.ContinueOnError)
	elements := fs.Uint64("elements", 67108864, "index elements in the synthetic buffer")
	width := fs.Uint("width", 4, "index width in bytes (1, 2 or 4)")
	vertices := fs.Uint64("vertices", 1<<20, "vertex count bound")
	repeats := fs.Int("repeats", 7, "timed repeats per mode")
	restartEvery := fs.Uint64("restart-every", 0, "insert a restart marker every N elements (0 disables)")
	memLimit := fs.Float64("memory-limit", 320, "peak RSS limit in MiB")
	floor := fs.Float64("throughput-floor", 0.82, "minimum validated/baseline throughput ratio")
	out := fs.String("out", "-", "JSON report path (- for stdout)")
	if err := fs.Parse(args); err != nil {
		fail(err)
	}

	buf, restarts := buildBenchBuffer(*elements, uint8(*width), *vertices, *restartEvery)
	inputBytes := uint64(len(buf)) - tmib.HeaderSize
	inputMiB := float64(inputBytes) / (1024 * 1024)

	baseTimes := make([]float64, *repeats)
	validTimes := make([]float64, *repeats)
	for i := 0; i < *repeats; i++ {
		runtime.GC()
		start := time.Now()
		baselineScan(buf, uint8(*width))
		baseTimes[i] = time.Since(start).Seconds()

		runtime.GC()
		start = time.Now()
		report, err := tmib.ValidateWithOptions(buf, tmib.Options{
			CollectPoints: false,
			MaxErrors:     1024,
		})
		if err != nil {
			fail(err)
		}
		validTimes[i] = time.Since(start).Seconds()
		if report.ElementCount != uint32(*elements) {
			fail(fmt.Errorf("bench: element count mismatch"))
		}
	}

	baseMed := median(baseTimes)
	validMed := median(validTimes)
	baseRate := inputMiB / baseMed
	validRate := inputMiB / validMed
	ratio := validRate / baseRate
	peakRSS := peakRSSMiB()

	res := benchResult{
		ElementCount:      *elements,
		InputBytes:        inputBytes,
		InputMiB:          round3(inputMiB),
		Repeats:           *repeats,
		RestartMarkers:    restarts,
		BaselineSeconds:   baseMed,
		ValidatedSeconds:  validMed,
		BaselineMiBPerS:   round3(baseRate),
		ValidatedMiBPerS:  round3(validRate),
		ValidatedOverBase: round6(ratio),
		ThroughputFloor:   *floor,
		ThroughputPass:    ratio >= *floor,
		MemoryScaleMiB:    round3(inputMiB),
		PeakRSSMiB:        round3(peakRSS),
		MemoryLimitMiB:    *memLimit,
		MemoryPass:        peakRSS <= *memLimit,
	}
	res.OverallPass = res.ThroughputPass && res.MemoryPass
	writeJSON(*out, res)
	if !res.OverallPass {
		os.Exit(1)
	}
}

// buildBenchBuffer constructs a valid in-range strip buffer. The restart
// marker value is written directly so a width-4 buffer never needs extra
// allocations beyond the single backing array.
func buildBenchBuffer(elements uint64, width uint8, vertices uint64, restartEvery uint64) ([]byte, uint64) {
	marker := tmib.DefaultRestart(width)
	opts := tmib.EncodeOptions{
		Topology:       tmib.TopologyStrip,
		RestartEnabled: restartEvery > 0,
		IndexWidth:     width,
		Flags:          tmib.FlagJoint,
		VertexCount:    uint32(vertices),
		Restart:        marker,
	}
	buf := make([]byte, tmib.HeaderSize+elements*uint64(width))
	tmib.WriteHeader(buf, opts, uint32(elements))
	restarts := uint64(0)
	for i := uint64(0); i < elements; i++ {
		v := uint32(i % vertices)
		if restartEvery > 0 && i > 0 && i%restartEvery == 0 {
			v = marker
			restarts++
		}
		off := tmib.HeaderSize + i*uint64(width)
		switch width {
		case 1:
			buf[off] = byte(v)
		case 2:
			binary.LittleEndian.PutUint16(buf[off:], uint16(v))
		default:
			binary.LittleEndian.PutUint32(buf[off:], v)
		}
	}
	return buf, restarts
}

// baselineScan is the plain decode path without any joint validation: it
// only sums the raw element values so the compiler cannot elide the loop.
func baselineScan(buf []byte, width uint8) uint64 {
	var sink uint64
	n := uint64(len(buf)-tmib.HeaderSize) / uint64(width)
	body := buf[tmib.HeaderSize:]
	switch width {
	case 1:
		for i := uint64(0); i < n; i++ {
			sink += uint64(body[i])
		}
	case 2:
		for i := uint64(0); i < n; i++ {
			sink += uint64(binary.LittleEndian.Uint16(body[i*2:]))
		}
	default:
		for i := uint64(0); i < n; i++ {
			sink += uint64(binary.LittleEndian.Uint32(body[i*4:]))
		}
	}
	return sink
}

func median(xs []float64) float64 {
	cp := append([]float64(nil), xs...)
	sort.Float64s(cp)
	return cp[len(cp)/2]
}

func round3(v float64) float64 { return float64(int64(v*1000+0.5)) / 1000 }
func round6(v float64) float64 { return float64(int64(v*1000000+0.5)) / 1000000 }
