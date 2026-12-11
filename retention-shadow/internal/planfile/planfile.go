// Package planfile stores a shadow run's deletion decisions as a frozen
// bitmap on disk. The bitmap is the single source of truth shared by verify
// and apply: apply never recomputes decisions, it only re-reads the frozen
// bits after verify has proven them correct.
package planfile

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"
)

const (
	magic      = "RTPL"
	version    = uint16(1)
	headerSize = 32
)

// HeaderSize returns the fixed leading header size in bytes.
func HeaderSize() int { return headerSize }

var (
	// ErrCorruptPlan means the on-disk plan failed its structural checks.
	ErrCorruptPlan = errors.New("retention plan is corrupt")
	// ErrPlanMismatch means the plan header does not match the window/policy.
	ErrPlanMismatch = errors.New("retention plan header mismatch")
)

// Header is the fixed prefix of every plan file (32-byte head plus 40-byte
// extension carrying the watermark and policy hash).
type Header struct {
	Count             int64
	WindowStart       int64
	WindowEnd         int64
	WatermarkUnixNano int64
	PolicyHash        [32]byte
	SourceDigest      [32]byte
	DecisionDigest    [32]byte
}

func encodeHeader(b []byte, h Header) {
	copy(b[0:4], magic)
	binary.BigEndian.PutUint16(b[4:6], version)
	binary.BigEndian.PutUint64(b[8:16], uint64(h.Count))
	binary.BigEndian.PutUint64(b[16:24], uint64(h.WindowStart))
	binary.BigEndian.PutUint64(b[24:32], uint64(h.WindowEnd))
}

// Writer streams decision bits into a plan file one byte (8 messages) at a
// time. It simultaneously feeds every written byte to a hasher so the plan
// digest covers header plus bitmap without a second pass.
type Writer struct {
	file   *os.File
	bw     *bufio.Writer
	hasher hash.Hash
	count  int64
	cur    byte
	filled uint
}

// Create opens a new plan file and writes its header. The file is created
// in a fresh directory supplied by the caller.
func Create(path string, h Header, hasher hash.Hash) (*Writer, error) {
	f, err := os.Create(path)
	if err != nil {
		return nil, fmt.Errorf("create plan: %w", err)
	}
	head := make([]byte, headerSize)
	encodeHeader(head, h)
	extra := make([]byte, 104)
	binary.BigEndian.PutUint64(extra[0:8], uint64(h.WatermarkUnixNano))
	copy(extra[8:40], h.PolicyHash[:])
	copy(extra[40:72], h.SourceDigest[:])
	copy(extra[72:104], h.DecisionDigest[:])
	if _, err := f.Write(head); err != nil {
		f.Close()
		return nil, err
	}
	if _, err := f.Write(extra); err != nil {
		f.Close()
		return nil, err
	}
	hasher.Write(head)
	hasher.Write(extra)
	return &Writer{file: f, bw: bufio.NewWriterSize(f, 1<<20), hasher: hasher}, nil
}

// Append records the deletion decision for the next message, in sequence.
func (w *Writer) Append(delete bool) error {
	if delete {
		w.cur |= 1 << w.filled
	}
	w.filled++
	w.count++
	if w.filled == 8 {
		if err := w.flushByte(); err != nil {
			return err
		}
	}
	return nil
}

func (w *Writer) flushByte() error {
	if err := w.bw.WriteByte(w.cur); err != nil {
		return err
	}
	w.hasher.Write([]byte{w.cur})
	w.cur = 0
	w.filled = 0
	return nil
}

// Close flushes any partial final byte, syncs the file and returns its size.
func (w *Writer) Close() (int64, error) {
	if w.filled > 0 {
		if err := w.flushByte(); err != nil {
			return 0, err
		}
	}
	if err := w.bw.Flush(); err != nil {
		return 0, err
	}
	if err := w.file.Sync(); err != nil {
		return 0, err
	}
	info, err := w.file.Stat()
	if err != nil {
		return 0, err
	}
	return info.Size(), w.file.Close()
}

// Count reports how many decisions have been appended so far.
func (w *Writer) Count() int64 { return w.count }

// Reader streams decision bits back from a frozen plan file in order.
type Reader struct {
	file   *os.File
	br     *bufio.Reader
	hasher hash.Hash
	header Header
	cur    byte
	filled uint
	read   int64
}

// Open validates the plan header against the expected window and policy and
// returns a streaming reader. Every byte read is fed to hasher so the plan
// digest can be recomputed during verify/apply.
func Open(path string, expect Header, hasher hash.Hash) (*Reader, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open plan: %w", err)
	}
	r := &Reader{file: f, br: bufio.NewReaderSize(f, 1<<20), hasher: hasher}
	head := make([]byte, headerSize)
	if _, err := io.ReadFull(r.br, head); err != nil {
		f.Close()
		return nil, fmt.Errorf("%w: short header", ErrCorruptPlan)
	}
	extra := make([]byte, 104)
	if _, err := io.ReadFull(r.br, extra); err != nil {
		f.Close()
		return nil, fmt.Errorf("%w: short header", ErrCorruptPlan)
	}
	if string(head[0:4]) != magic || binary.BigEndian.Uint16(head[4:6]) != version {
		f.Close()
		return nil, fmt.Errorf("%w: bad magic/version", ErrCorruptPlan)
	}
	r.header = Header{
		Count:             int64(binary.BigEndian.Uint64(head[8:16])),
		WindowStart:       int64(binary.BigEndian.Uint64(head[16:24])),
		WindowEnd:         int64(binary.BigEndian.Uint64(head[24:32])),
		WatermarkUnixNano: int64(binary.BigEndian.Uint64(extra[0:8])),
	}
	copy(r.header.PolicyHash[:], extra[8:40])
	copy(r.header.SourceDigest[:], extra[40:72])
	copy(r.header.DecisionDigest[:], extra[72:104])
	hasher.Write(head)
	hasher.Write(extra)
	if !headerMatches(r.header, expect) {
		f.Close()
		return nil, fmt.Errorf("%w: stored=%+v expected=%+v", ErrPlanMismatch, r.header, expect)
	}
	return r, nil
}

// headerMatches compares every field the caller can know before reading the
// plan. The frozen source and decision digests are produced by the shadow
// pass, so they are validated by the engine rather than the structural open.
func headerMatches(got, want Header) bool {
	return got.Count == want.Count &&
		got.WindowStart == want.WindowStart &&
		got.WindowEnd == want.WindowEnd &&
		got.WatermarkUnixNano == want.WatermarkUnixNano &&
		got.PolicyHash == want.PolicyHash
}

// Header returns the validated plan header.
func (r *Reader) Header() Header { return r.header }

// Next returns the deletion bit of the next message in sequence order.
func (r *Reader) Next() (bool, error) {
	if r.read >= r.header.Count {
		return false, io.EOF
	}
	if r.filled == 0 {
		b, err := r.br.ReadByte()
		if err != nil {
			return false, fmt.Errorf("%w: short bitmap: %v", ErrCorruptPlan, err)
		}
		r.cur = b
		r.hasher.Write([]byte{b})
	}
	bit := r.cur&(1<<r.filled) != 0
	r.filled = (r.filled + 1) % 8
	r.read++
	return bit, nil
}

// Close verifies that exactly Count decisions were consumed and no trailing
// bitmap bytes remain, then closes the file.
func (r *Reader) Close() error {
	defer r.file.Close()
	if r.read != r.header.Count {
		return fmt.Errorf("%w: consumed %d of %d", ErrCorruptPlan, r.read, r.header.Count)
	}
	if _, err := r.br.ReadByte(); !errors.Is(err, io.EOF) {
		return fmt.Errorf("%w: trailing bytes", ErrCorruptPlan)
	}
	return nil
}
