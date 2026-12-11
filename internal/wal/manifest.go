package wal

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"time"
)

const manifestVersion = 1

// SegmentState is the catalog state machine for one segment.
type SegmentState string

const (
	// SegmentActive is the open segment receiving appends.
	SegmentActive SegmentState = "active"
	// SegmentSealed is immutable and authoritative at SegmentInfo.Tier.
	SegmentSealed SegmentState = "sealed"
	// SegmentMigrating has a copy in flight; reads still use Tier (source).
	SegmentMigrating SegmentState = "migrating"
	// SegmentMigrated has been verified and repointed to Tier (destination).
	SegmentMigrated SegmentState = "migrated"
)

// SegmentInfo is the single catalog record for one WAL segment. Only Tier is
// used by the read path; SourceTier/TargetTier support recovery and rollback.
type SegmentInfo struct {
	ID          uint64       `json:"id"`
	Name        string       `json:"name"`
	StartSeq    uint64       `json:"start_seq"`
	EndSeq      uint64       `json:"end_seq"`
	RecordCount uint64       `json:"record_count,omitempty"`
	Size        int64        `json:"size"`
	SHA256      string       `json:"sha256,omitempty"`
	Tier        string       `json:"tier"`
	State       SegmentState `json:"state"`
	SourceTier  string       `json:"source_tier,omitempty"`
	TargetTier  string       `json:"target_tier,omitempty"`
	TempName    string       `json:"temp_name,omitempty"`
	CreatedAt   time.Time    `json:"created_at"`
	SealedAt    time.Time    `json:"sealed_at,omitempty"`
	UpdatedAt   time.Time    `json:"updated_at"`
}

// Manifest is the durable, atomically replaced WAL catalog.
type Manifest struct {
	Version       int           `json:"version"`
	NextSegmentID uint64        `json:"next_segment_id"`
	NextSeq       uint64        `json:"next_seq"`
	WriteTier     string        `json:"write_tier"`
	Epoch         uint64        `json:"epoch"`
	Segments      []SegmentInfo `json:"segments"`
}

func newManifest(writeTier string) *Manifest {
	return &Manifest{Version: manifestVersion, WriteTier: writeTier, Segments: []SegmentInfo{}, Epoch: 0, NextSegmentID: 1, NextSeq: 0}
}

func manifestPath(metaDir string) string {
	return filepath.Join(metaDir, "manifest.json")
}

// LoadManifest reads the catalog. A missing catalog is a valid empty WAL.
func LoadManifest(metaDir string) (*Manifest, error) {
	data, err := os.ReadFile(manifestPath(metaDir))
	if err != nil {
		if os.IsNotExist(err) {
			return newManifest(""), nil
		}
		return nil, fmt.Errorf("%w: read: %v", ErrManifest, err)
	}
	var manifest Manifest
	if err := json.Unmarshal(data, &manifest); err != nil {
		return nil, fmt.Errorf("%w: decode: %v", ErrManifest, err)
	}
	if manifest.Version != manifestVersion {
		return nil, fmt.Errorf("%w: unsupported version %d", ErrManifest, manifest.Version)
	}
	sort.Slice(manifest.Segments, func(i, j int) bool {
		return manifest.Segments[i].ID < manifest.Segments[j].ID
	})
	return &manifest, nil
}

// SaveManifest atomically replaces the catalog and fsyncs the directory.
func SaveManifest(metaDir string, manifest *Manifest) error {
	if err := os.MkdirAll(metaDir, 0o755); err != nil {
		return fmt.Errorf("%w: mkdir: %v", ErrManifest, err)
	}
	data, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return fmt.Errorf("%w: encode: %v", ErrManifest, err)
	}
	path := manifestPath(metaDir)
	tmp := path + ".tmp"
	file, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return fmt.Errorf("%w: create temp: %v", ErrManifest, err)
	}
	if _, err := file.Write(data); err != nil {
		_ = file.Close()
		return fmt.Errorf("%w: write temp: %v", ErrManifest, err)
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return fmt.Errorf("%w: sync temp: %v", ErrManifest, err)
	}
	if err := file.Close(); err != nil {
		return fmt.Errorf("%w: close temp: %v", ErrManifest, err)
	}
	if err := os.Rename(tmp, path); err != nil {
		return fmt.Errorf("%w: rename: %v", ErrManifest, err)
	}
	dir, err := os.Open(metaDir)
	if err != nil {
		return fmt.Errorf("%w: open dir: %v", ErrManifest, err)
	}
	if err := dir.Sync(); err != nil {
		_ = dir.Close()
		return fmt.Errorf("%w: sync dir: %v", ErrManifest, err)
	}
	return dir.Close()
}

func (m *Manifest) find(id uint64) (int, *SegmentInfo) {
	for i := range m.Segments {
		if m.Segments[i].ID == id {
			return i, &m.Segments[i]
		}
	}
	return -1, nil
}

func (m *Manifest) snapshot() []SegmentInfo {
	if len(m.Segments) == 0 {
		return []SegmentInfo{}
	}
	out := make([]SegmentInfo, len(m.Segments))
	copy(out, m.Segments)
	return out
}
