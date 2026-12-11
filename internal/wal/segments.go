package wal

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

const (
	segmentSuffix    = ".wal"
	segmentNameWidth = 20
)

type segmentInfo struct {
	base uint64
	path string
	size int64
}

func segmentPath(dir string, base uint64) string {
	name := fmt.Sprintf("%0*d%s", segmentNameWidth, base, segmentSuffix)
	return filepath.Join(dir, name)
}

func listSegments(dir string) ([]segmentInfo, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	segments := make([]segmentInfo, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), segmentSuffix) {
			continue
		}
		raw := strings.TrimSuffix(entry.Name(), segmentSuffix)
		base, err := strconv.ParseUint(raw, 10, 64)
		if err != nil || len(raw) != segmentNameWidth {
			return nil, fmt.Errorf("wal: invalid segment name %q", entry.Name())
		}
		info, err := entry.Info()
		if err != nil {
			return nil, err
		}
		segments = append(segments, segmentInfo{
			base: base,
			path: filepath.Join(dir, entry.Name()),
			size: info.Size(),
		})
	}
	sort.Slice(segments, func(i, j int) bool { return segments[i].base < segments[j].base })
	for i := 1; i < len(segments); i++ {
		if segments[i-1].base == segments[i].base {
			return nil, fmt.Errorf("wal: duplicate segment base %d", segments[i].base)
		}
	}
	return segments, nil
}

type segmentWriter struct {
	path string
	file *os.File
	size int64
}

func createSegment(dir string, base uint64) (*segmentWriter, error) {
	path := segmentPath(dir, base)
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return nil, err
	}
	if err := syncDir(dir); err != nil {
		file.Close()
		return nil, err
	}
	return &segmentWriter{path: path, file: file}, nil
}

func openSegment(path string, size int64) (*segmentWriter, error) {
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return nil, err
	}
	return &segmentWriter{path: path, file: file, size: size}, nil
}

func (s *segmentWriter) append(buf []byte) error {
	for len(buf) > 0 {
		n, err := s.file.Write(buf)
		if err != nil {
			return err
		}
		if n == 0 {
			return fmt.Errorf("wal: short write to %s", s.path)
		}
		s.size += int64(n)
		buf = buf[n:]
	}
	return nil
}

func (s *segmentWriter) sync() error {
	return s.file.Sync()
}

func (s *segmentWriter) close() error {
	return s.file.Close()
}

func syncDir(dir string) error {
	file, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer file.Close()
	return file.Sync()
}
