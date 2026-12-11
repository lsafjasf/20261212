package tmib

import "encoding/binary"

// fastScan runs width/topology-specialized flat loops. It is the hot path for
// large buffers: no per-element interface calls, no closures, and no slice
// growth when point collection is disabled. The boolean return is false when
// the generic path must take over (unsupported specialization or a malformed
// element that needs full error localization).
func (r *Report) fastScan(h Header, body []byte, opts Options) bool {
	n := int(h.ElementCount)
	marker, restartOn := h.RestartValue()
	boundaryOn := h.Flags&FlagBoundary != 0
	collect := opts.CollectPoints

	if h.Topology == TopologyStrip {
		switch h.IndexWidth {
		case 4:
			if !r.scanStrip32Fast(body, n, marker, restartOn, boundaryOn, h.VertexCount, collect) {
				return false
			}
			return true
		case 2:
			if !r.validateStrip16(body, n, marker, restartOn, boundaryOn, h.VertexCount) {
				return false
			}
			if collect {
				r.rebuildStrip16(body, n, marker, restartOn)
			}
			return true
		case 1:
			if !r.validateStrip8(body, n, marker, restartOn, boundaryOn, h.VertexCount) {
				return false
			}
			if collect {
				r.rebuildStrip8(body, n, marker, restartOn)
			}
			return true
		}
	}
	if h.Topology == TopologyList && !restartOn {
		if n%3 != 0 {
			return false
		}
		switch h.IndexWidth {
		case 4:
			return r.scanList32(body, n, boundaryOn, h.VertexCount, collect)
		case 2:
			return r.scanList16(body, n, boundaryOn, h.VertexCount, collect)
		case 1:
			return r.scanList8(body, n, boundaryOn, h.VertexCount, collect)
		}
	}
	return false
}

func (r *Report) scanList32(body []byte, n int, boundaryOn bool, vertices uint32, collect bool) bool {
	accepted := uint32(0)
	for i := 0; i < n; i++ {
		v := binary.LittleEndian.Uint32(body[i*4:])
		if boundaryOn && v >= vertices {
			return false
		}
		accepted++
	}
	r.AcceptedIndices = accepted
	if collect {
		r.TrianglePoints = make([]uint32, 0, (n/3)*3)
		for t := 0; t+2 < n; t += 3 {
			a := binary.LittleEndian.Uint32(body[t*4:])
			b := binary.LittleEndian.Uint32(body[(t+1)*4:])
			c := binary.LittleEndian.Uint32(body[(t+2)*4:])
			if a != b && b != c && a != c {
				r.Triangles++
				r.TrianglePoints = append(r.TrianglePoints, a, b, c)
			}
		}
	} else {
		for t := 0; t+2 < n; t += 3 {
			a := binary.LittleEndian.Uint32(body[t*4:])
			b := binary.LittleEndian.Uint32(body[(t+1)*4:])
			c := binary.LittleEndian.Uint32(body[(t+2)*4:])
			if a != b && b != c && a != c {
				r.Triangles++
			}
		}
	}
	return true
}

func (r *Report) scanList16(body []byte, n int, boundaryOn bool, vertices uint32, collect bool) bool {
	accepted := uint32(0)
	for i := 0; i < n; i++ {
		v := uint32(binary.LittleEndian.Uint16(body[i*2:]))
		if boundaryOn && v >= vertices {
			return false
		}
		accepted++
	}
	r.AcceptedIndices = accepted
	for t := 0; t+2 < n; t += 3 {
		a := uint32(binary.LittleEndian.Uint16(body[t*2:]))
		b := uint32(binary.LittleEndian.Uint16(body[(t+1)*2:]))
		c := uint32(binary.LittleEndian.Uint16(body[(t+2)*2:]))
		if a != b && b != c && a != c {
			r.Triangles++
			if collect {
				r.TrianglePoints = append(r.TrianglePoints, a, b, c)
			}
		}
	}
	return true
}

func (r *Report) scanList8(body []byte, n int, boundaryOn bool, vertices uint32, collect bool) bool {
	accepted := uint32(0)
	for i := 0; i < n; i++ {
		v := uint32(body[i])
		if boundaryOn && v >= vertices {
			return false
		}
		accepted++
	}
	r.AcceptedIndices = accepted
	for t := 0; t+2 < n; t += 3 {
		a, b, c := uint32(body[t]), uint32(body[t+1]), uint32(body[t+2])
		if a != b && b != c && a != c {
			r.Triangles++
			if collect {
				r.TrianglePoints = append(r.TrianglePoints, a, b, c)
			}
		}
	}
	return true
}

// validateStrip32 is the compact first pass: one branch per element, no
// topology bookkeeping. It proves every element is either a legal marker or
// an in-range index.
//
// scanStrip32Fast combines that validation with single-pass triangle/strip
// bookkeeping, so bulk scans still read the body exactly once.
func (r *Report) scanStrip32Fast(body []byte, n int, marker uint32, restartOn, boundaryOn bool, vertices uint32, collect bool) bool {
	if !collect {
		return r.validateStrip32(body, n, marker, restartOn, boundaryOn, vertices)
	}
	var w0, w1, w2 uint32
	windowLen, stripLen := 0, 0
	var accepted, restarts, strips, triangles uint32
	if !restartOn {
		for i := 0; i < n; i++ {
			v := binary.LittleEndian.Uint32(body[i*4:])
			if boundaryOn && v >= vertices {
				return false
			}
			accepted++
			if windowLen == 2 {
				w2 = v
				if w0 != w1 && w1 != w2 && w0 != w2 {
					triangles++
					if collect {
						r.TrianglePoints = append(r.TrianglePoints, w0, w1, w2)
					}
				}
				w0, w1, windowLen = w1, w2, 2
			} else if windowLen == 0 {
				w0, windowLen = v, 1
			} else {
				w1, windowLen = v, 2
			}
			stripLen++
		}
	} else {
		for i := 0; i < n; i++ {
			v := binary.LittleEndian.Uint32(body[i*4:])
			if v == marker {
				restarts++
				if stripLen > 0 {
					strips++
				}
				windowLen, stripLen = 0, 0
				continue
			}
			if boundaryOn && v >= vertices {
				return false
			}
			accepted++
			if windowLen == 2 {
				w2 = v
				if w0 != w1 && w1 != w2 && w0 != w2 {
					triangles++
					if collect {
						r.TrianglePoints = append(r.TrianglePoints, w0, w1, w2)
					}
				}
				w0, w1, windowLen = w1, w2, 2
			} else if windowLen == 0 {
				w0, windowLen = v, 1
			} else {
				w1, windowLen = v, 2
			}
			stripLen++
		}
	}
	if stripLen > 0 {
		strips++
	}
	r.AcceptedIndices, r.Restarts, r.Triangles, r.Strips = accepted, restarts, triangles, strips
	return true
}

func (r *Report) validateStrip32(body []byte, n int, marker uint32, restartOn, boundaryOn bool, vertices uint32) bool {
	var accepted, restarts uint32
	if !restartOn {
		if boundaryOn {
			for i := 0; i < n; i++ {
				if binary.LittleEndian.Uint32(body[i*4:]) >= vertices {
					return false
				}
			}
		}
		accepted = uint32(n)
		r.AcceptedIndices, r.Restarts = accepted, restarts
		return true
	}
	for i := 0; i < n; i++ {
		v := binary.LittleEndian.Uint32(body[i*4:])
		if v == marker {
			restarts++
			continue
		}
		if boundaryOn && v >= vertices {
			return false
		}
		accepted++
	}
	r.AcceptedIndices, r.Restarts = accepted, restarts
	return true
}

func (r *Report) validateStrip16(body []byte, n int, marker uint32, restartOn, boundaryOn bool, vertices uint32) bool {
	var accepted, restarts uint32
	if !restartOn {
		if boundaryOn {
			for i := 0; i < n; i++ {
				if uint32(binary.LittleEndian.Uint16(body[i*2:])) >= vertices {
					return false
				}
			}
		}
		accepted = uint32(n)
		r.AcceptedIndices, r.Restarts = accepted, restarts
		return true
	}
	for i := 0; i < n; i++ {
		v := uint32(binary.LittleEndian.Uint16(body[i*2:]))
		if v == marker {
			restarts++
			continue
		}
		if boundaryOn && v >= vertices {
			return false
		}
		accepted++
	}
	r.AcceptedIndices, r.Restarts = accepted, restarts
	return true
}

func (r *Report) validateStrip8(body []byte, n int, marker uint32, restartOn, boundaryOn bool, vertices uint32) bool {
	var accepted, restarts uint32
	if !restartOn {
		if boundaryOn {
			for i := 0; i < n; i++ {
				if uint32(body[i]) >= vertices {
					return false
				}
			}
		}
		accepted = uint32(n)
		r.AcceptedIndices, r.Restarts = accepted, restarts
		return true
	}
	for i := 0; i < n; i++ {
		v := uint32(body[i])
		if v == marker {
			restarts++
			continue
		}
		if boundaryOn && v >= vertices {
			return false
		}
		accepted++
	}
	r.AcceptedIndices, r.Restarts = accepted, restarts
	return true
}

func (r *Report) rebuildStrip16(body []byte, n int, marker uint32, restartOn bool) {
	r.countStripN(body, n, marker, restartOn, 2, true)
}

func (r *Report) rebuildStrip8(body []byte, n int, marker uint32, restartOn bool) {
	r.countStripN(body, n, marker, restartOn, 1, true)
}

func (r *Report) countStripN(body []byte, n int, marker uint32, restartOn bool, width uint8, collect bool) {
	windowLen, stripLen, strips, triangles := 0, 0, uint32(0), uint32(0)
	var w0, w1, w2 uint32
	for i := 0; i < n; i++ {
		off := i * int(width)
		v := readElement(body, uint64(off), width)
		if restartOn && v == marker {
			if stripLen > 0 {
				strips++
			}
			windowLen, stripLen = 0, 0
			continue
		}
		switch windowLen {
		case 0:
			w0, windowLen = v, 1
		case 1:
			w1, windowLen = v, 2
		default:
			w2 = v
			if w0 != w1 && w1 != w2 && w0 != w2 {
				triangles++
				if collect {
					r.TrianglePoints = append(r.TrianglePoints, w0, w1, w2)
				}
			}
			w0, w1, windowLen = w1, w2, 2
		}
		stripLen++
	}
	if stripLen > 0 {
		strips++
	}
	r.Triangles, r.Strips = triangles, strips
}
