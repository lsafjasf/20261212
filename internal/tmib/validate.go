package tmib

// ErrorKind classifies a validation failure.
type ErrorKind string

const (
	KindBadIndex        ErrorKind = "bad_index"
	KindRestartInList   ErrorKind = "restart_in_list"
	KindRestartBoundary ErrorKind = "restart_at_boundary"
	KindDegenerate      ErrorKind = "degenerate_triangle"
)

// ElementError localizes a problem to a single element position.
type ElementError struct {
	Kind    ErrorKind `json:"kind"`
	Element uint32    `json:"element"`
	Value   uint32    `json:"value"`
	Vertex  uint32    `json:"vertex_count"`
	Message string    `json:"message"`
}

// Report is the full validation outcome.
type Report struct {
	OK              bool           `json:"ok"`
	Command         string         `json:"command,omitempty"`
	Header          Header         `json:"-"`
	Width           uint8          `json:"width"`
	Topology        string         `json:"topology"`
	Flags           uint8          `json:"flags,omitempty"`
	VertexCount     uint32         `json:"vertex_count"`
	ElementCount    uint32         `json:"element_count"`
	Triangles       uint32         `json:"triangles"`
	Strips          uint32         `json:"strips"`
	Restarts        uint32         `json:"restarts"`
	AcceptedIndices uint32         `json:"accepted_indices"`
	Bytes           uint32         `json:"bytes"`
	ErrorCount      int            `json:"error_count,omitempty"`
	TrianglePoints  []uint32       `json:"triangle_points,omitempty"`
	Errors          []ElementError `json:"errors,omitempty"`
}

// Options tunes a validation run.
type Options struct {
	// CollectPoints keeps every restored triangle point in the report. It is
	// required for point-level accuracy checks but should stay disabled on
	// multi-hundred-million element streams where the points slice alone would
	// dominate memory.
	CollectPoints bool
	// MaxErrors caps the retained error list. Localization counters remain
	// exact even when individual errors are dropped.
	MaxErrors int
}

// Validate fully decodes a TMIB buffer under the joint validation mode:
// restart markers, index width and boundary elements are checked together.
// Every emitted triangle contains only accepted in-range indices; bad
// indices never enter the result and each failure is localized by element
// position.
func Validate(buf []byte) (*Report, error) {
	return ValidateWithOptions(buf, Options{CollectPoints: true})
}

// ValidateWithOptions runs joint validation with explicit collection options.
func ValidateWithOptions(buf []byte, opts Options) (*Report, error) {
	h, err := ParseHeader(buf)
	if err != nil {
		return nil, err
	}
	marker, restartEnabled := h.RestartValue()

	r := &Report{
		Command:      "validate",
		Header:       h,
		Topology:     topologyName(h.Topology),
		Width:        h.IndexWidth,
		Flags:        h.Flags,
		VertexCount:  h.VertexCount,
		ElementCount: h.ElementCount,
		Bytes:        h.ElementCount * uint32(h.IndexWidth),
	}

	body := buf[HeaderSize:]
	width := h.IndexWidth
	var window [3]uint32
	windowLen := 0
	stripLen := 0

	emit := func(a, b, c uint32) {
		if a == b || b == c || a == c {
			return
		}
		r.Triangles++
		if opts.CollectPoints {
			r.TrianglePoints = append(r.TrianglePoints, a, b, c)
		}
	}

	addError := func(e ElementError) {
		r.ErrorCount++
		if opts.MaxErrors == 0 || len(r.Errors) < opts.MaxErrors {
			r.Errors = append(r.Errors, e)
		}
	}

	if r.fastScan(h, body, opts) {
		r.OK = true
		return r, nil
	}

	// Slow path: full per-element error localization. Reset counters that the
	// fast path may have partially populated.
	r.Triangles, r.Strips, r.Restarts, r.AcceptedIndices = 0, 0, 0, 0
	r.TrianglePoints = nil

	for i := uint32(0); i < h.ElementCount; i++ {
		off := uint64(i) * uint64(width)
		v := readElement(body, off, width)

		isMarker := restartEnabled && h.Flags&FlagRestart != 0 && v == marker
		if isMarker {
			if h.Topology != TopologyStrip {
				addError(ElementError{
					Kind: KindRestartInList, Element: i, Value: v,
					Vertex:  h.VertexCount,
					Message: "restart marker is only valid in strip topology",
				})
				continue
			}
			// In strip topology markers are legal at every boundary:
			// leading, consecutive and trailing markers delimit possibly
			// empty strips and never emit triangles on their own.
			r.Restarts++
			if stripLen > 0 {
				r.Strips++
			}
			windowLen, stripLen = 0, 0
			continue
		}

		if h.Flags&FlagBoundary != 0 && v >= h.VertexCount {
			addError(ElementError{
				Kind: KindBadIndex, Element: i, Value: v,
				Vertex:  h.VertexCount,
				Message: "index exceeds vertex count boundary",
			})
			windowLen, stripLen = 0, 0
			continue
		}

		r.AcceptedIndices++
		switch h.Topology {
		case TopologyList:
			window[windowLen] = v
			windowLen++
			if windowLen == 3 {
				emit(window[0], window[1], window[2])
				windowLen = 0
			}
		case TopologyStrip:
			if windowLen == 3 {
				window[0], window[1] = window[1], window[2]
				window[2] = v
			} else {
				window[windowLen] = v
				windowLen++
			}
			if windowLen == 3 {
				emit(window[0], window[1], window[2])
			}
			stripLen++
		}
	}

	if h.Topology == TopologyStrip && stripLen > 0 {
		r.Strips++
	}
	if h.Topology == TopologyList && windowLen != 0 {
		addError(ElementError{
			Kind: KindRestartBoundary, Element: h.ElementCount - 1,
			Value: window[windowLen-1], Vertex: h.VertexCount,
			Message: "trailing partial triangle in list topology",
		})
	}

	r.OK = r.ErrorCount == 0
	return r, nil
}

func topologyName(t uint8) string {
	if t == TopologyStrip {
		return "strip"
	}
	return "list"
}
