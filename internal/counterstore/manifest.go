package counterstore

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
)

const manifestFileName = "manifest.json"

type Manifest struct {
	Version        int            `json:"version"`
	NextFragmentID uint64         `json:"next_fragment_id"`
	ActiveID       uint64         `json:"active_id"`
	ActivePath     string         `json:"active_path"`
	Fragments      []FragmentMeta `json:"fragments"`
}

type FragmentMeta struct {
	ID            uint64 `json:"id"`
	Path          string `json:"path"`
	Kind          uint32 `json:"kind"`
	Flags         uint32 `json:"flags"`
	CreatedAtNano int64  `json:"created_at_unix_nano"`
	MinSeq        uint64 `json:"min_lsn"`
	MaxSeq        uint64 `json:"max_lsn"`
	RecordCount   int64  `json:"record_count"`
	SizeBytes     int64  `json:"size_bytes"`
}

func fragmentFileName(id uint64) string {
	return fmt.Sprintf("fragment-%020d.seg", id)
}

func fragmentPath(dir string, id uint64) string {
	return filepath.Join(dir, fragmentFileName(id))
}

func manifestPath(dir string) string {
	return filepath.Join(dir, manifestFileName)
}

func loadManifest(dir string) (*Manifest, error) {
	data, err := os.ReadFile(manifestPath(dir))
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var manifest Manifest
	if err := json.Unmarshal(data, &manifest); err != nil {
		return nil, fmt.Errorf("%w: manifest: %v", ErrCorrupt, err)
	}
	if manifest.Version != 1 || manifest.ActiveID == 0 || manifest.ActivePath == "" {
		return nil, fmt.Errorf("%w: invalid manifest", ErrCorrupt)
	}
	if manifest.Fragments == nil {
		manifest.Fragments = []FragmentMeta{}
	}
	return &manifest, nil
}

func writeManifestAtomic(dir string, manifest *Manifest) error {
	data, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	tmpPath := manifestPath(dir) + ".tmp"
	file, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if _, err := file.Write(data); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, manifestPath(dir)); err != nil {
		return err
	}
	return syncDirectory(dir)
}

func syncDirectory(dir string) error {
	file, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer file.Close()
	return file.Sync()
}

type storeLock struct {
	file *os.File
}

func acquireStoreLock(dir string) (*storeLock, error) {
	file, err := os.OpenFile(filepath.Join(dir, ".store.lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX); err != nil {
		_ = file.Close()
		return nil, err
	}
	return &storeLock{file: file}, nil
}

func (lock *storeLock) release() {
	if lock == nil || lock.file == nil {
		return
	}
	_ = syscall.Flock(int(lock.file.Fd()), syscall.LOCK_UN)
	_ = lock.file.Close()
	lock.file = nil
}
