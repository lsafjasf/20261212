package counterstore

import (
	"fmt"
	"os"
)

type parsedSegment struct {
	header    FragmentHeader
	records   []Record
	validSize int
	tornTail  bool
}

func parseSegmentFile(path string, tolerateTail bool) (*parsedSegment, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	header, err := decodeFragmentHeader(data)
	if err != nil {
		return nil, err
	}
	parsed := &parsedSegment{header: header, validSize: len(data)}
	offset := fragmentHeaderSize
	for offset < len(data) {
		record, next, decodeErr := decodeRecord(data, offset)
		if decodeErr != nil {
			if tolerateTail {
				parsed.validSize = offset
				parsed.tornTail = true
				break
			}
			return nil, fmt.Errorf("%s: %w", path, decodeErr)
		}
		parsed.records = append(parsed.records, record)
		offset = next
	}
	return parsed, nil
}

func truncateSegmentTail(path string, size int) error {
	file, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	defer file.Close()
	if err := file.Truncate(int64(size)); err != nil {
		return err
	}
	return file.Sync()
}

func createFragmentFile(path string, header FragmentHeader) (*os.File, error) {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	headerBytes := encodeFragmentHeader(header)
	if _, err := file.Write(headerBytes[:]); err != nil {
		_ = file.Close()
		_ = os.Remove(path)
		return nil, err
	}
	return file, nil
}

func rewriteFragmentHeader(file *os.File, header FragmentHeader) error {
	headerBytes := encodeFragmentHeader(header)
	_, err := file.WriteAt(headerBytes[:], 0)
	return err
}

func aggregateRecords(records []Record) map[string]int64 {
	totals := make(map[string]int64, len(records))
	for _, record := range records {
		totals[record.Key] += record.Delta
	}
	return totals
}

func mergeTotals(dst map[string]int64, records []Record) {
	for _, record := range records {
		dst[record.Key] += record.Delta
	}
}
