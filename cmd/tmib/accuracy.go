package main

import (
	"flag"
	"fmt"
	"os"

	"github.com/lsafjasf/20261212/internal/tmib"
)

type accuracyReport struct {
	TestCases            int     `json:"test_cases"`
	Checks               int     `json:"checks"`
	Failures             int     `json:"failures"`
	PointsRestored       int     `json:"points_restored"`
	PointsExpected       int     `json:"points_expected"`
	PointRestoreRate     float64 `json:"point_restore_rate"`
	BadIndicesAccepted   int     `json:"bad_indices_accepted"`
	LocalizationOK       int     `json:"localization_ok"`
	LocalizationTotal    int     `json:"localization_total"`
	ErrorLocalizationAcc float64 `json:"error_localization_accuracy"`
}

type generatedCase struct {
	name string
	buf  []byte
}

type oracleResult struct {
	points      []uint32
	badElements []uint32
	listMarkers []uint32
	accepted    uint32
	restarts    uint32
	triangles   uint32
}

// oracleDecode is an independent reference decoder written straight from the
// TMIB specification, used to cross-check the production validator.
func oracleDecode(buf []byte) (*oracleResult, tmib.Header, error) {
	h, err := tmib.ParseHeader(buf)
	if err != nil {
		return nil, tmib.Header{}, err
	}
	marker, enabled := h.RestartValue()
	width := uint64(h.IndexWidth)
	body := buf[tmib.HeaderSize:]

	o := &oracleResult{}
	var win [3]uint32
	winLen := 0
	stripLen := 0

	emit := func(a, b, c uint32) {
		if a == b || b == c || a == c {
			return
		}
		o.triangles++
		o.points = append(o.points, a, b, c)
	}

	for i := uint32(0); i < h.ElementCount; i++ {
		off := uint64(i) * width
		v := tmib.DecodeElement(body, off, h.IndexWidth)
		if enabled && h.Flags&tmib.FlagRestart != 0 && v == marker {
			if h.Topology == tmib.TopologyList {
				o.listMarkers = append(o.listMarkers, i)
				continue
			}
			o.restarts++
			winLen, stripLen = 0, 0
			continue
		}
		if h.Flags&tmib.FlagBoundary != 0 && v >= h.VertexCount {
			o.badElements = append(o.badElements, i)
			winLen, stripLen = 0, 0
			continue
		}
		o.accepted++
		if h.Topology == tmib.TopologyList {
			win[winLen] = v
			winLen++
			if winLen == 3 {
				emit(win[0], win[1], win[2])
				winLen = 0
			}
		} else {
			if winLen == 3 {
				win[0], win[1], win[2] = win[1], win[2], v
			} else {
				win[winLen] = v
				winLen++
			}
			if winLen == 3 {
				emit(win[0], win[1], win[2])
			}
			stripLen++
		}
	}
	return o, h, nil
}

func runAccuracy(args []string) {
	fs := flag.NewFlagSet("accuracy", flag.ContinueOnError)
	out := fs.String("out", "-", "JSON report path (- for stdout)")
	if err := fs.Parse(args); err != nil {
		fail(err)
	}

	cases := buildAccuracyCases()
	rep := accuracyReport{TestCases: len(cases)}

	for _, tc := range cases {
		o, h, err := oracleDecode(tc.buf)
		if err != nil {
			rep.Checks++
			rep.Failures++
			continue
		}
		report, err := tmib.Validate(tc.buf)
		if err != nil {
			rep.Checks++
			rep.Failures++
			continue
		}

		rep.Checks++
		if h.ElementCount != report.ElementCount {
			rep.Failures++
		}

		// 1. Point-by-point restoration of every legal triangle.
		rep.PointsExpected += len(o.points)
		rep.PointsRestored += len(report.TrianglePoints)
		rep.Checks++
		if len(o.points) != len(report.TrianglePoints) {
			rep.Failures++
		}
		for idx, want := range o.points {
			rep.Checks++
			if idx >= len(report.TrianglePoints) || report.TrianglePoints[idx] != want {
				rep.Failures++
			}
		}

		// 2. Bad indices must never reach the output.
		badSet := map[uint32]bool{}
		for _, e := range o.badElements {
			badSet[e] = true
		}
		for _, p := range report.TrianglePoints {
			rep.Checks++
			if p >= h.VertexCount {
				rep.BadIndicesAccepted++
				rep.Failures++
			}
		}
		rep.Checks++
		if report.AcceptedIndices != o.accepted {
			rep.Failures++
		}

		// 3. Error localization at exact element positions.
		gotBad := map[uint32]bool{}
		for _, e := range report.Errors {
			if e.Kind == tmib.KindBadIndex {
				gotBad[e.Element] = true
			}
		}
		for _, want := range o.badElements {
			rep.LocalizationTotal++
			rep.Checks++
			if gotBad[want] {
				rep.LocalizationOK++
			} else {
				rep.Failures++
			}
		}
		for _, got := range report.Errors {
			rep.Checks++
			if got.Kind == tmib.KindBadIndex && !badSet[got.Element] {
				rep.Failures++
			}
		}
	}

	if rep.PointsExpected > 0 {
		rep.PointRestoreRate = float64(rep.PointsRestored) / float64(rep.PointsExpected)
	}
	if rep.LocalizationTotal > 0 {
		rep.ErrorLocalizationAcc = float64(rep.LocalizationOK) / float64(rep.LocalizationTotal)
	}
	writeJSON(*out, rep)
	if rep.Failures != 0 || rep.BadIndicesAccepted != 0 ||
		rep.PointRestoreRate != 1.0 || rep.ErrorLocalizationAcc != 1.0 {
		fmt.Fprintln(os.Stderr, "accuracy: quality gates failed")
		os.Exit(1)
	}
}
