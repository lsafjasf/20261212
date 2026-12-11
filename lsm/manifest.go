package lsm

import (
	"encoding/json"
	"os"
	"path/filepath"
	"time"
)

const manifestFileName = "MANIFEST.json"

// IngestRecord is the durable idempotency record for one external ingest.
type IngestRecord struct {
	ID          string    `json:"id"`
	SegmentID   uint64    `json:"segment_id"`
	Seq         uint64    `json:"seq"`
	CommittedAt time.Time `json:"committed_at"`
}

// ManifestData is the atomically replaced database metadata.
type ManifestData struct {
	Version        uint64                  `json:"version"`
	NextSegmentID  uint64                  `json:"next_segment_id"`
	Segments       []SegmentMeta           `json:"segments"`
	Ingests        map[string]IngestRecord `json:"ingests,omitempty"`
	NextMemTableID uint64                  `json:"next_memtable_id,omitempty"`
}

func manifestPath(dir string) string { return filepath.Join(dir, manifestFileName) }

func LoadManifest(dir string) (ManifestData, error) {
	var data ManifestData
	raw, err := os.ReadFile(manifestPath(dir))
	if err != nil {
		if os.IsNotExist(err) {
			data.Ingests = make(map[string]IngestRecord)
			return data, nil
		}
		return data, err
	}
	if err := json.Unmarshal(raw, &data); err != nil {
		return data, err
	}
	if data.Ingests == nil {
		data.Ingests = make(map[string]IngestRecord)
	}
	return data, nil
}

// SaveManifest writes a complete snapshot and atomically renames it into place.
func SaveManifest(dir string, data ManifestData, fsync bool) error {
	raw, err := json.MarshalIndent(data, "", "  ")
	if err != nil {
		return err
	}
	tmp := manifestPath(dir) + ".tmp"
	f, err := os.OpenFile(tmp, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(raw); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if fsync {
		if err := f.Sync(); err != nil {
			_ = f.Close()
			_ = os.Remove(tmp)
			return err
		}
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, manifestPath(dir)); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if fsync {
		return fsyncDir(dir)
	}
	return nil
}
