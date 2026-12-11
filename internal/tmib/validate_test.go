package tmib

import "testing"

func stripOpts(width uint8, vertices uint32, marker uint32) EncodeOptions {
	return EncodeOptions{
		Topology:       TopologyStrip,
		RestartEnabled: true,
		IndexWidth:     width,
		Flags:          FlagJoint,
		VertexCount:    vertices,
		Restart:        marker,
	}
}

func listOpts(width uint8, vertices uint32) EncodeOptions {
	return EncodeOptions{
		Topology:    TopologyList,
		IndexWidth:  width,
		Flags:       FlagJoint,
		VertexCount: vertices,
	}
}

func TestSampleFileRoundTrip(t *testing.T) {
	marker := DefaultRestart(4)
	elements := []uint32{
		0, 1, 2, 3,
		marker, 4, 5, 6,
		marker, 7, 8, 9, 10,
	}
	buf := Encode(stripOpts(4, 16, marker), elements)
	r, err := Validate(buf)
	if err != nil {
		t.Fatal(err)
	}
	if !r.OK {
		t.Fatalf("expected valid buffer, got errors %+v", r.Errors)
	}
	if r.Triangles != 5 || r.Strips != 3 || r.Restarts != 2 ||
		r.AcceptedIndices != 11 || r.Bytes != 52 {
		t.Fatalf("unexpected counts: %+v", r)
	}
	want := []uint32{0, 1, 2, 1, 2, 3, 4, 5, 6, 7, 8, 9, 8, 9, 10}
	if len(r.TrianglePoints) != len(want) {
		t.Fatalf("points = %v, want %v", r.TrianglePoints, want)
	}
	for i := range want {
		if r.TrianglePoints[i] != want[i] {
			t.Fatalf("point[%d] = %d, want %d", i, r.TrianglePoints[i], want[i])
		}
	}
}

func TestWidths1And2(t *testing.T) {
	for _, w := range []uint8{1, 2} {
		marker := DefaultRestart(w)
		elements := []uint32{0, 1, 2, marker, 3, 4, 5}
		buf := Encode(stripOpts(w, 8, marker), elements)
		r, err := Validate(buf)
		if err != nil {
			t.Fatalf("width %d: %v", w, err)
		}
		if !r.OK || r.Triangles != 2 || r.Restarts != 1 || r.Strips != 2 {
			t.Fatalf("width %d: %+v", w, r)
		}
		if r.Bytes != uint32(len(elements))*uint32(w) {
			t.Fatalf("width %d: bad byte count %d", w, r.Bytes)
		}
	}
}

func TestBadIndexNeverEmitted(t *testing.T) {
	marker := DefaultRestart(4)
	elements := []uint32{0, 1, 2, 99, 3, 4, marker, 5, 6, 7}
	buf := Encode(stripOpts(4, 8, marker), elements)
	r, err := Validate(buf)
	if err != nil {
		t.Fatal(err)
	}
	if r.OK {
		t.Fatal("expected failure for out-of-range index")
	}
	if len(r.Errors) != 1 || r.Errors[0].Kind != KindBadIndex || r.Errors[0].Element != 3 {
		t.Fatalf("bad localization: %+v", r.Errors)
	}
	for _, p := range r.TrianglePoints {
		if p >= 8 {
			t.Fatalf("bad index leaked into output points: %v", r.TrianglePoints)
		}
	}
	if r.AcceptedIndices != 8 {
		t.Fatalf("accepted = %d, want 8", r.AcceptedIndices)
	}
	want := []uint32{0, 1, 2, 5, 6, 7}
	if len(r.TrianglePoints) != len(want) {
		t.Fatalf("points = %v, want %v", r.TrianglePoints, want)
	}
}

func TestMarkersAtStripBoundariesAreLegal(t *testing.T) {
	marker := DefaultRestart(4)
	elements := []uint32{marker, marker, 0, 1, 2, marker, marker}
	buf := Encode(stripOpts(4, 8, marker), elements)
	r, err := Validate(buf)
	if err != nil {
		t.Fatal(err)
	}
	if !r.OK {
		t.Fatalf("boundary markers must be legal, got %+v", r.Errors)
	}
	if r.Triangles != 1 || r.Strips != 1 || r.Restarts != 4 {
		t.Fatalf("counts = %+v", r)
	}
}

func TestRestartRejectedInList(t *testing.T) {
	marker := DefaultRestart(4)
	opts := listOpts(4, 8)
	opts.RestartEnabled = true
	opts.Restart = marker
	buf := Encode(opts, []uint32{0, 1, 2, marker, 3, 4, 5})
	r, err := Validate(buf)
	if err != nil {
		t.Fatal(err)
	}
	if len(r.Errors) != 1 || r.Errors[0].Kind != KindRestartInList {
		t.Fatalf("errors = %+v", r.Errors)
	}
}

func TestListTopology(t *testing.T) {
	buf := Encode(listOpts(2, 16), []uint32{0, 1, 2, 3, 4, 5, 6, 7, 8})
	r, err := Validate(buf)
	if err != nil {
		t.Fatal(err)
	}
	if !r.OK || r.Triangles != 3 || r.Topology != "list" {
		t.Fatalf("report = %+v", r)
	}
}

func TestPartialListTriangle(t *testing.T) {
	buf := Encode(listOpts(1, 16), []uint32{0, 1, 2, 3})
	r, err := Validate(buf)
	if err != nil {
		t.Fatal(err)
	}
	if r.OK || r.Triangles != 1 {
		t.Fatalf("report = %+v", r)
	}
	if r.Errors[len(r.Errors)-1].Kind != KindRestartBoundary {
		t.Fatalf("errors = %+v", r.Errors)
	}
}

func TestHeaderRejections(t *testing.T) {
	good := Encode(stripOpts(4, 8, DefaultRestart(4)), []uint32{0, 1, 2})
	cases := map[string]func([]byte) []byte{
		"magic":       func(b []byte) []byte { b[0] = 'X'; return b },
		"version":     func(b []byte) []byte { b[4] = 9; return b },
		"header_size": func(b []byte) []byte { b[6] = 28; return b },
		"topology":    func(b []byte) []byte { b[8] = 9; return b },
		"width":       func(b []byte) []byte { b[10] = 3; return b },
		"flags":       func(b []byte) []byte { b[11] = 0x08; return b },
		"reserved":    func(b []byte) []byte { b[13] = 1; return b },
	}
	for name, mutate := range cases {
		b := mutate(append([]byte(nil), good...))
		if _, err := ParseHeader(b); err == nil {
			t.Fatalf("case %s: expected header error", name)
		}
	}
}

func TestMarkerWidthMismatch(t *testing.T) {
	opts := stripOpts(1, 8, 0xffff)
	buf := Encode(opts, []uint32{0, 1, 2})
	if _, err := ParseHeader(buf); err != ErrBadMarker {
		t.Fatalf("err = %v, want ErrBadMarker", err)
	}
}

func TestBodyTruncated(t *testing.T) {
	buf := Encode(listOpts(4, 8), []uint32{0, 1, 2})
	if _, err := ParseHeader(buf[:len(buf)-4]); err != ErrBodyTruncated {
		t.Fatalf("err = %v, want ErrBodyTruncated", err)
	}
}

func TestDegenerateTrianglesDropped(t *testing.T) {
	buf := Encode(listOpts(4, 8), []uint32{0, 0, 1, 2, 3, 4})
	r, err := Validate(buf)
	if err != nil {
		t.Fatal(err)
	}
	if r.Triangles != 1 || !r.OK {
		t.Fatalf("report = %+v", r)
	}
}
