package takeover

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/crc32"
	"strings"
)

const (
	tableMagic   = "LSMT"
	tableVersion = uint32(1)
	keyWidth     = 24
	valueWidth   = 100
	tableSize    = 148
)

var (
	// ErrInvalidTable is returned for malformed or non-canonical tables.
	ErrInvalidTable = errors.New("takeover: invalid table")
	tableCRC        = crc32.MakeTable(crc32.Castagnoli)
)

// TaskTable encodes the deterministic output of one compaction task.
//
// Layout: magic(4) version(4) taskLen(2) reserved(2) count(4) valueLen(4)
// key(24) value(100) crc(4). Generation and wall-clock time are deliberately
// absent so a retry by a newer worker produces exactly the same bytes.
func TaskTable(taskID string) ([]byte, string, error) {
	if taskID == "" || len(taskID) > keyWidth {
		return nil, "", fmt.Errorf("%w: task id length %d", ErrInvalidTable, len(taskID))
	}
	buf := make([]byte, tableSize)
	copy(buf[0:4], tableMagic)
	binary.LittleEndian.PutUint32(buf[4:8], tableVersion)
	binary.LittleEndian.PutUint16(buf[8:10], uint16(len(taskID)))
	binary.LittleEndian.PutUint32(buf[12:16], 1)
	binary.LittleEndian.PutUint32(buf[16:20], valueWidth)
	copy(buf[20:20+keyWidth], taskID)
	fillTaskValue(buf[44:144], taskID)
	binary.LittleEndian.PutUint32(buf[144:148], crc32.Checksum(buf[:144], tableCRC))
	sum := sha256.Sum256(buf)
	return buf, hex.EncodeToString(sum[:]), nil
}

func fillTaskValue(dst []byte, taskID string) {
	seed := sha256.Sum256([]byte(taskID))
	for i := range dst {
		dst[i] = seed[i%len(seed)] ^ byte(i*31)
	}
}

// DecodeTaskTable validates the framing, checksum and canonical padding.
func DecodeTaskTable(data []byte) (string, error) {
	if len(data) != tableSize || string(data[0:4]) != tableMagic {
		return "", ErrInvalidTable
	}
	if binary.LittleEndian.Uint32(data[4:8]) != tableVersion {
		return "", ErrInvalidTable
	}
	n := int(binary.LittleEndian.Uint16(data[8:10]))
	if n == 0 || n > keyWidth {
		return "", ErrInvalidTable
	}
	if binary.LittleEndian.Uint32(data[12:16]) != 1 ||
		binary.LittleEndian.Uint32(data[16:20]) != valueWidth {
		return "", ErrInvalidTable
	}
	if crc32.Checksum(data[:144], tableCRC) != binary.LittleEndian.Uint32(data[144:148]) {
		return "", ErrInvalidTable
	}
	task := string(data[20 : 20+n])
	for _, b := range data[20+n : 20+keyWidth] {
		if b != 0 {
			return "", ErrInvalidTable
		}
	}
	canonical, _, err := TaskTable(task)
	if err != nil || string(canonical) != string(data) {
		return "", ErrInvalidTable
	}
	return task, nil
}

// OutputName is content addressed and stable across worker generations.
func OutputName(taskID, outputID string) string {
	return taskID + "__" + outputID + ".sst"
}

// ParseOutputName extracts the task and digest from a final output name.
func ParseOutputName(name string) (string, string, error) {
	if !strings.HasSuffix(name, ".sst") {
		return "", "", ErrInvalidTable
	}
	base := strings.TrimSuffix(name, ".sst")
	parts := strings.Split(base, "__")
	if len(parts) != 2 || parts[0] == "" || len(parts[1]) != 64 {
		return "", "", ErrInvalidTable
	}
	if _, err := hex.DecodeString(parts[1]); err != nil {
		return "", "", ErrInvalidTable
	}
	return parts[0], parts[1], nil
}
