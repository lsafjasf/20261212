package wal

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
)

const scanBufferBytes = 1 << 20

var payloadPool = sync.Pool{
	New: func() any {
		buf := make([]byte, 0, 64<<10)
		return &buf
	},
}

type sequenceState struct {
	lastLSN       uint64
	layout        Layout
	seenData      bool
	dataRecords   uint64
	switchRecords uint64
}

type fileScan struct {
	records        uint64
	switches       uint64
	consumed       int64
	lastGoodOffset int64
	lastLayout     Layout
	lastLSN        uint64
}

type scanOutcome struct {
	info           RecoveryInfo
	damaged        bool
	damageErr      error
	damagedPath    string
	lastGoodOffset int64
}

type callbackError struct{ err error }

func (e *callbackError) Error() string { return e.err.Error() }
func (e *callbackError) Unwrap() error { return e.err }

func applyRecord(hdr recordHeader, payload []byte, state *sequenceState, consume func(Record) error) error {
	switch hdr.kind {
	case KindLayoutSwitch:
		meta, err := decodeSwitchMeta(payload)
		if err != nil {
			return err
		}
		if state.layout != LayoutAuto && meta.From != state.layout {
			return fmt.Errorf("switch from %s, active %s", meta.From, state.layout)
		}
		if meta.To != hdr.layout {
			return fmt.Errorf("switch target %s, record layout %s", meta.To, hdr.layout)
		}
		if meta.PrevLSN != state.lastLSN {
			return fmt.Errorf("switch boundary %d, last lsn %d", meta.PrevLSN, state.lastLSN)
		}
		if hdr.lsn != meta.PrevLSN+1 {
			return fmt.Errorf("switch lsn %d, expected %d", hdr.lsn, meta.PrevLSN+1)
		}
		state.layout = meta.To
		state.switchRecords++
	case KindData:
		if hdr.lsn != state.lastLSN+1 {
			return fmt.Errorf("lsn %d, expected %d", hdr.lsn, state.lastLSN+1)
		}
		if state.seenData && state.layout != hdr.layout {
			return fmt.Errorf("data layout %s, active %s", hdr.layout, state.layout)
		}
		if !state.seenData {
			if state.layout != LayoutAuto && state.layout != hdr.layout {
				return fmt.Errorf("first data layout %s, active %s", hdr.layout, state.layout)
			}
			state.layout = hdr.layout
			state.seenData = true
		}
		state.lastLSN = hdr.lsn
		state.dataRecords++
		if consume != nil {
			record := Record{
				LSN:       hdr.lsn,
				TxnID:     hdr.txnID,
				Kind:      hdr.kind,
				Layout:    hdr.layout,
				Timestamp: hdr.timestamp,
				Payload:   payload,
			}
			if err := consume(record); err != nil {
				return &callbackError{err: err}
			}
		}
	}
	return nil
}

func scanSegment(path string, state *sequenceState, consume func(Record) error) (fileScan, error) {
	var result fileScan
	file, err := os.Open(path)
	if err != nil {
		return result, err
	}
	defer file.Close()

	info, err := file.Stat()
	if err != nil {
		return result, err
	}
	result.lastGoodOffset = info.Size()

	reader := bufio.NewReaderSize(file, scanBufferBytes)
	var first [4]byte
	var header [headerV2]byte
	offset := int64(0)
	for {
		n, err := io.ReadFull(reader, first[:])
		if err != nil {
			if errors.Is(err, io.EOF) && n == 0 {
				return result, nil
			}
			return result, fmt.Errorf("%w at %s:%d: %v", ErrTruncated, path, offset, err)
		}
		layout, err := magicOf(first[:])
		if err != nil {
			return result, fmt.Errorf("%w at %s:%d", err, path, offset)
		}
		hsize := headerLen(layout)
		copy(header[:4], first[:])
		if _, err := io.ReadFull(reader, header[4:hsize]); err != nil {
			return result, fmt.Errorf("%w at %s:%d: %v", ErrTruncated, path, offset, err)
		}
		hdr, err := decodeHeader(layout, header[:hsize])
		if err != nil {
			return result, fmt.Errorf("%w at %s:%d", err, path, offset)
		}

		var payload []byte
		var pooled *[]byte
		if hdr.payloadLen > 0 {
			pooled = payloadPool.Get().(*[]byte)
			if cap(*pooled) < hdr.payloadLen {
				*pooled = make([]byte, hdr.payloadLen)
			} else {
				*pooled = (*pooled)[:hdr.payloadLen]
			}
			payload = *pooled
			if _, err := io.ReadFull(reader, payload); err != nil {
				payloadPool.Put(pooled)
				return result, fmt.Errorf("%w at %s:%d: %v", ErrTruncated, path, offset, err)
			}
			if err := verifyPayload(hdr, payload); err != nil {
				payloadPool.Put(pooled)
				return result, fmt.Errorf("%w at %s:%d", err, path, offset)
			}
		}

		processErr := applyRecord(hdr, payload, state, consume)
		if pooled != nil {
			payloadPool.Put(pooled)
		}
		if processErr != nil {
			var cbErr *callbackError
			if errors.As(processErr, &cbErr) {
				return result, cbErr
			}
			return result, fmt.Errorf("%w at %s:%d: %v", ErrCorrupt, path, offset, processErr)
		}

		if hdr.kind == KindData {
			result.records++
		} else {
			result.switches++
		}
		offset += int64(hsize + hdr.payloadLen)
		result.lastGoodOffset = offset
		result.consumed = offset
		result.lastLayout = state.layout
		result.lastLSN = state.lastLSN
	}
}

func scanDirectory(dir string, consume func(Record) error, allowTailDamage bool) (scanOutcome, error) {
	var outcome scanOutcome
	segments, err := listSegments(dir)
	if err != nil {
		return outcome, err
	}
	outcome.info.Segments = len(segments)
	if len(segments) == 0 {
		outcome.info.LastLayout = LayoutAuto
		return outcome, nil
	}
	outcome.info.FirstSegment = filepath.Base(segments[0].path)
	outcome.info.LastSegment = filepath.Base(segments[len(segments)-1].path)

	state := sequenceState{}
	for i, segment := range segments {
		fileResult, scanErr := scanSegment(segment.path, &state, consume)
		outcome.info.Bytes += fileResult.consumed
		outcome.info.DataRecords += fileResult.records
		outcome.info.SwitchRecords += fileResult.switches
		outcome.info.LastLSN = state.lastLSN
		outcome.info.LastLayout = state.layout
		if scanErr == nil {
			continue
		}
		var cbErr *callbackError
		if errors.As(scanErr, &cbErr) {
			return outcome, cbErr.err
		}
		if i == len(segments)-1 && allowTailDamage && errors.Is(scanErr, ErrTruncated) {
			outcome.damaged = true
			outcome.damageErr = scanErr
			outcome.damagedPath = segment.path
			outcome.lastGoodOffset = fileResult.lastGoodOffset
			outcome.info.TornTailBytes = segment.size - fileResult.lastGoodOffset
			return outcome, nil
		}
		return outcome, scanErr
	}
	return outcome, nil
}

// Replay walks every segment in LSN order and invokes fn for each committed
// data record. Layout-switch control records update recovery metadata but are
// not passed to fn.
func Replay(dir string, fn func(Record) error) (RecoveryInfo, error) {
	outcome, err := scanDirectory(dir, fn, false)
	if err != nil {
		return outcome.info, err
	}
	return outcome.info, nil
}

func truncateTail(path string, offset int64) error {
	if err := os.Truncate(path, offset); err != nil {
		return err
	}
	file, err := os.OpenFile(path, os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	defer file.Close()
	if err := file.Sync(); err != nil {
		return err
	}
	return syncDir(filepath.Dir(path))
}
