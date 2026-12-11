package tmib

import "testing"

func TestFastAndGenericPathsAgree(t *testing.T) {
	marker := DefaultRestart(4)
	cases := []struct {
		name     string
		opts     EncodeOptions
		elements []uint32
	}{
		{
			name: "strip_clean",
			opts: stripOpts(4, 32, marker),
			elements: []uint32{
				0, 1, 2, 3, marker, 4, 5, 6, 7, marker, 8, 9, 10,
			},
		},
		{
			name: "strip_with_bad",
			opts: stripOpts(4, 8, marker),
			elements: []uint32{
				0, 1, 2, 40, 3, marker, 4, 5, 6, 7,
			},
		},
		{
			name:     "list_clean",
			opts:     listOpts(4, 16),
			elements: []uint32{0, 1, 2, 3, 4, 5, 6, 7, 8},
		},
		{
			name:     "list_with_bad",
			opts:     listOpts(2, 16),
			elements: []uint32{0, 1, 99, 3, 4, 5},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			buf := Encode(tc.opts, tc.elements)
			withPoints, err := ValidateWithOptions(buf, Options{CollectPoints: true})
			if err != nil {
				t.Fatal(err)
			}
			stream, err := ValidateWithOptions(buf, Options{CollectPoints: false, MaxErrors: 64})
			if err != nil {
				t.Fatal(err)
			}
			if stream.OK != withPoints.OK ||
				stream.AcceptedIndices != withPoints.AcceptedIndices ||
				stream.Restarts != withPoints.Restarts ||
				stream.ErrorCount != withPoints.ErrorCount {
				t.Fatalf("path mismatch\npoints=%+v\nstream=%+v", withPoints, stream)
			}
			if len(stream.TrianglePoints) != 0 {
				t.Fatalf("stream mode retained points: %v", stream.TrianglePoints)
			}
			for _, p := range withPoints.TrianglePoints {
				if p >= tc.opts.VertexCount {
					t.Fatalf("bad index leaked: %d", p)
				}
			}
		})
	}
}

func TestStreamModeKeepsNoPoints(t *testing.T) {
	marker := DefaultRestart(4)
	buf := Encode(stripOpts(4, 32, marker), []uint32{0, 1, 2, 3, 4, 5})
	r, err := ValidateWithOptions(buf, Options{CollectPoints: false})
	if err != nil {
		t.Fatal(err)
	}
	if len(r.TrianglePoints) != 0 {
		t.Fatalf("stream mode must not retain points: %v", r.TrianglePoints)
	}
	if !r.OK || r.AcceptedIndices != 6 {
		t.Fatalf("stream validation report = %+v", r)
	}
}

func TestPointModeCountsTriangles(t *testing.T) {
	marker := DefaultRestart(4)
	buf := Encode(stripOpts(4, 32, marker), []uint32{0, 1, 2, 3, 4, 5})
	r, err := ValidateWithOptions(buf, Options{CollectPoints: true})
	if err != nil {
		t.Fatal(err)
	}
	if r.Triangles != 4 || len(r.TrianglePoints) != 12 {
		t.Fatalf("triangles = %d, points = %v", r.Triangles, r.TrianglePoints)
	}
}
