package protocol

import (
	"encoding/binary"
	"errors"
	"fmt"

	"stackbudget/internal/budget"
)

const (
	FrameSize = 32
	Version   = 1
)

var magic = [4]byte{'S', 'T', 'K', '1'}

type Opcode uint8

const (
	OpWork  Opcode = 1
	OpNoop  Opcode = 2
	OpClose Opcode = 3
)

type Status uint8

const (
	StatusOK Status = iota
	StatusTimeout
	StatusBadRequest
	StatusUnavailable
	StatusInternal
)

type Request struct {
	Opcode   Opcode
	Priority budget.Priority
	Class    budget.Class
	WorkUS   uint16
	Depth    uint8
	ID       uint64
}

type Response struct {
	Status     Status
	Priority   budget.Priority
	Class      budget.Class
	ID         uint64
	LatencyNS  uint64
	LeaseBytes uint32
}

func (r Request) Encode(dst []byte) error {
	if len(dst) < FrameSize {
		return fmt.Errorf("frame buffer too small: %d", len(dst))
	}
	clear(dst[:FrameSize])
	copy(dst[0:4], magic[:])
	dst[4] = Version
	dst[5] = byte(r.Opcode)
	dst[6] = byte(r.Priority)
	dst[7] = byte(r.Class)
	binary.LittleEndian.PutUint16(dst[8:10], r.WorkUS)
	dst[10] = r.Depth
	binary.LittleEndian.PutUint64(dst[12:20], r.ID)
	return nil
}

func DecodeRequest(src []byte) (Request, error) {
	if len(src) < FrameSize {
		return Request{}, fmt.Errorf("short frame: %d", len(src))
	}
	if !hasMagic(src) {
		return Request{}, errors.New("bad frame magic")
	}
	if src[4] != Version {
		return Request{}, fmt.Errorf("unsupported version %d", src[4])
	}
	req := Request{
		Opcode:   Opcode(src[5]),
		Priority: budget.Priority(src[6]),
		Class:    budget.Class(src[7]),
		WorkUS:   binary.LittleEndian.Uint16(src[8:10]),
		Depth:    src[10],
		ID:       binary.LittleEndian.Uint64(src[12:20]),
	}
	if req.Priority > budget.High || req.Class >= 3 {
		return Request{}, errors.New("invalid priority or class")
	}
	if req.Opcode < OpWork || req.Opcode > OpClose {
		return Request{}, fmt.Errorf("invalid opcode %d", req.Opcode)
	}
	return req, nil
}

func (r Response) Encode(dst []byte) error {
	if len(dst) < FrameSize {
		return fmt.Errorf("frame buffer too small: %d", len(dst))
	}
	clear(dst[:FrameSize])
	copy(dst[0:4], magic[:])
	dst[4] = Version
	dst[5] = byte(r.Status)
	dst[6] = byte(r.Priority)
	dst[7] = byte(r.Class)
	binary.LittleEndian.PutUint64(dst[8:16], r.ID)
	binary.LittleEndian.PutUint64(dst[16:24], r.LatencyNS)
	binary.LittleEndian.PutUint32(dst[24:28], r.LeaseBytes)
	return nil
}

func DecodeResponse(src []byte) (Response, error) {
	if len(src) < FrameSize {
		return Response{}, fmt.Errorf("short frame: %d", len(src))
	}
	if !hasMagic(src) {
		return Response{}, errors.New("bad frame magic")
	}
	if src[4] != Version {
		return Response{}, fmt.Errorf("unsupported version %d", src[4])
	}
	return Response{
		Status:     Status(src[5]),
		Priority:   budget.Priority(src[6]),
		Class:      budget.Class(src[7]),
		ID:         binary.LittleEndian.Uint64(src[8:16]),
		LatencyNS:  binary.LittleEndian.Uint64(src[16:24]),
		LeaseBytes: binary.LittleEndian.Uint32(src[24:28]),
	}, nil
}

func hasMagic(src []byte) bool {
	return src[0] == magic[0] && src[1] == magic[1] && src[2] == magic[2] && src[3] == magic[3]
}
