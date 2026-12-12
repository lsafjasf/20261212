package lsm

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"time"
)

const (
	backupFormat  = "pitbackup/1"
	backupMagic   = "PBACK01"
	backupBlockTx = 8 // length[4] + crc[4] header before each block payload
)

// BackupShardMeta describes one exported shard.
type BackupShardMeta struct {
	Name     string `json:"name"`
	Records  int64  `json:"records"`
	Bytes    int64  `json:"bytes"`
	FirstKey []byte `json:"first_key,omitempty"`
	LastKey  []byte `json:"last_key,omitempty"`
}

// BackupManifest is the commit marker of a complete backup directory.
type BackupManifest struct {
	Format       string            `json:"format"`
	CreatedAt    string            `json:"created_at"`
	SnapshotSeq  uint64            `json:"snapshot_seq"`
	KeyCount     int64             `json:"key_count"`
	LogicalBytes int64             `json:"logical_bytes"`
	BackupBytes  int64             `json:"backup_bytes"`
	ExtraRatio   float64           `json:"extra_ratio"`
	BlockBytes   int               `json:"block_bytes"`
	Shards       []BackupShardMeta `json:"shards"`
}

// BackupInfo is the result of an export.
type BackupInfo struct {
	Dir          string
	SnapshotSeq  uint64
	KeyCount     int64
	LogicalBytes int64
	BackupBytes  int64
	ExtraRatio   float64
	Shards       int
	Duration     time.Duration
	Manifest     BackupManifest
}

// BackupOption customises one export.
type BackupOption func(*backupConfig)

type backupConfig struct {
	snapshot   *Snapshot
	shardBytes int64
}

// WithSnapshot exports an existing snapshot instead of fencing a new one. The
// caller keeps ownership of the snapshot and must close it after the export.
func WithSnapshot(snapshot *Snapshot) BackupOption {
	return func(c *backupConfig) { c.snapshot = snapshot }
}

// WithShardBytes bounds exported shard file size.
func WithShardBytes(bytes int64) BackupOption {
	return func(c *backupConfig) { c.shardBytes = bytes }
}

// Backup exports one consistent key version per live key at a fresh snapshot
// fence. Writes and compaction may run concurrently; the export reads only
// immutable, pinned sources.
func (e *Engine) Backup(dir string, options ...BackupOption) (*BackupInfo, error) {
	config := backupConfig{shardBytes: 64 << 20}
	for _, option := range options {
		option(&config)
	}
	snapshot := config.snapshot
	owned := false
	if snapshot == nil {
		var err error
		snapshot, err = e.Snapshot()
		if err != nil {
			return nil, err
		}
		owned = true
	}
	defer func() {
		if owned {
			_ = snapshot.Close()
		}
	}()
	return e.exportSnapshot(dir, snapshot, config.shardBytes)
}

// BackupWithSnapshot exports a caller-owned snapshot without fencing a new
// one. The snapshot must remain open until the returned backup is complete.
func (e *Engine) BackupWithSnapshot(dir string, snapshot *Snapshot) (*BackupInfo, error) {
	return e.Backup(dir, WithSnapshot(snapshot))
}

func (e *Engine) exportSnapshot(dir string, snapshot *Snapshot, shardBytes int64) (*BackupInfo, error) {
	if _, err := os.Stat(filepath.Join(dir, "MANIFEST")); err == nil {
		return nil, fmt.Errorf("%w: %s", ErrBackupExists, dir)
	} else if !os.IsNotExist(err) {
		return nil, err
	}
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return nil, err
	}
	start := time.Now()

	writer, err := newBackupWriter(dir, e.opts.BlockBytes, shardBytes)
	if err != nil {
		return nil, err
	}
	iterator, err := snapshot.Iterate()
	if err != nil {
		writer.abort()
		return nil, err
	}
	var keyCount, logicalBytes int64
	for iterator.Next() {
		winner := iterator.Winner()
		if !winner.alive {
			continue // tombstone at the fence: the key is absent from the export
		}
		if err := writer.add(winner.key, winner.value); err != nil {
			_ = iterator.Close()
			writer.abort()
			return nil, err
		}
		keyCount++
		logicalBytes += int64(len(winner.key) + len(winner.value))
	}
	if err := iterator.Err(); err != nil {
		_ = iterator.Close()
		writer.abort()
		return nil, err
	}
	if err := iterator.Close(); err != nil {
		writer.abort()
		return nil, err
	}

	manifest, err := writer.finish(snapshot.Seq(), keyCount, logicalBytes)
	if err != nil {
		return nil, err
	}
	manifest.CreatedAt = time.Now().UTC().Format(time.RFC3339Nano)
	if logicalBytes > 0 {
		manifest.ExtraRatio = float64(manifest.BackupBytes-logicalBytes) / float64(logicalBytes)
	}
	if err := writeManifestAtomic(dir, manifest); err != nil {
		return nil, err
	}

	e.mu.Lock()
	e.backupCount++
	e.mu.Unlock()

	return &BackupInfo{
		Dir:          dir,
		SnapshotSeq:  manifest.SnapshotSeq,
		KeyCount:     manifest.KeyCount,
		LogicalBytes: manifest.LogicalBytes,
		BackupBytes:  manifest.BackupBytes,
		ExtraRatio:   manifest.ExtraRatio,
		Shards:       len(manifest.Shards),
		Duration:     time.Since(start),
		Manifest:     manifest,
	}, nil
}

func writeManifestAtomic(dir string, manifest BackupManifest) error {
	data, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return err
	}
	tmp := filepath.Join(dir, "MANIFEST.tmp")
	if err := os.WriteFile(tmp, append(data, '\n'), 0o640); err != nil {
		return err
	}
	return os.Rename(tmp, filepath.Join(dir, "MANIFEST"))
}

// backupWriter streams compact winner records into bounded, CRC-protected
// shards. Block layout: [payloadLen u32][crc32c payload u32][payload].
type backupWriter struct {
	dir         string
	blockTarget int
	shardMax    int64
	shardIndex  int
	file        *os.File
	tmpPath     string
	shardBytes  int64
	block       []byte
	shards      []BackupShardMeta
	curRecords  int64
	curFirst    []byte
	curLast     []byte
	totalBackup int64
}

func newBackupWriter(dir string, blockTarget int, shardMax int64) (*backupWriter, error) {
	if blockTarget <= 0 {
		blockTarget = 64 << 10
	}
	if shardMax <= 0 {
		shardMax = 64 << 20
	}
	w := &backupWriter{dir: dir, blockTarget: blockTarget, shardMax: shardMax}
	if err := w.rollShard(); err != nil {
		return nil, err
	}
	return w, nil
}

func (w *backupWriter) rollShard() error {
	name := fmt.Sprintf("shard-%06d.dat", w.shardIndex)
	w.shardIndex++
	w.tmpPath = filepath.Join(w.dir, name+".tmp")
	f, err := os.OpenFile(w.tmpPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o640)
	if err != nil {
		return err
	}
	if _, err := f.WriteString(backupMagic); err != nil {
		f.Close()
		os.Remove(w.tmpPath)
		return err
	}
	w.file = f
	w.shardBytes = int64(len(backupMagic))
	w.curRecords = 0
	w.curFirst = nil
	w.curLast = nil
	return nil
}

func encodeBackupRecord(block []byte, key, value []byte) []byte {
	var lenBuf [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(lenBuf[:], uint64(len(key)))
	block = append(block, lenBuf[:n]...)
	block = append(block, key...)
	n = binary.PutUvarint(lenBuf[:], uint64(len(value)))
	block = append(block, lenBuf[:n]...)
	block = append(block, value...)
	return block
}

func (w *backupWriter) add(key, value []byte) error {
	if w.curRecords == 0 {
		w.curFirst = append(w.curFirst, key...)
	}
	w.curLast = append(w.curLast[:0], key...)
	w.block = encodeBackupRecord(w.block, key, value)
	w.curRecords++
	if len(w.block) >= w.blockTarget {
		return w.flushBlock()
	}
	return nil
}

func (w *backupWriter) flushBlock() error {
	if len(w.block) == 0 {
		return nil
	}
	payload := w.block
	crc := crc32.Checksum(payload, crcTable)
	var header [backupBlockTx]byte
	binary.LittleEndian.PutUint32(header[0:4], uint32(len(payload)))
	binary.LittleEndian.PutUint32(header[4:8], crc)
	if _, err := w.file.Write(header[:]); err != nil {
		return err
	}
	if _, err := w.file.Write(payload); err != nil {
		return err
	}
	w.shardBytes += int64(backupBlockTx + len(payload))
	w.block = w.block[:0]
	if w.shardBytes >= w.shardMax {
		if err := w.finishShard(); err != nil {
			return err
		}
		return w.rollShard()
	}
	return nil
}

func (w *backupWriter) finishShard() error {
	if w.file == nil {
		return nil
	}
	if err := w.flushBlock(); err != nil {
		return err
	}
	if w.curRecords == 0 {
		_ = w.file.Close()
		os.Remove(w.tmpPath)
		w.file = nil
		return nil
	}
	if err := w.file.Sync(); err != nil {
		w.file.Close()
		os.Remove(w.tmpPath)
		w.file = nil
		return err
	}
	if err := w.file.Close(); err != nil {
		w.file = nil
		return err
	}
	w.file = nil
	name := fmt.Sprintf("shard-%06d.dat", w.shardIndex-1)
	finalPath := filepath.Join(w.dir, name)
	if err := os.Rename(w.tmpPath, finalPath); err != nil {
		os.Remove(w.tmpPath)
		return err
	}
	info, err := os.Stat(finalPath)
	if err != nil {
		return err
	}
	w.totalBackup += info.Size()
	w.shards = append(w.shards, BackupShardMeta{
		Name:     name,
		Records:  w.curRecords,
		Bytes:    info.Size(),
		FirstKey: append([]byte(nil), w.curFirst...),
		LastKey:  append([]byte(nil), w.curLast...),
	})
	return nil
}

func (w *backupWriter) finish(seq uint64, keyCount, logicalBytes int64) (BackupManifest, error) {
	if err := w.finishShard(); err != nil {
		w.abort()
		return BackupManifest{}, err
	}
	manifest := BackupManifest{
		Format:       backupFormat,
		SnapshotSeq:  seq,
		KeyCount:     keyCount,
		LogicalBytes: logicalBytes,
		BlockBytes:   w.blockTarget,
		Shards:       w.shards,
	}
	// Manifest bytes are part of the backup footprint measured by the gate.
	manifestData, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return BackupManifest{}, err
	}
	manifest.BackupBytes = w.totalBackup + int64(len(manifestData)+1)
	return manifest, nil
}

func (w *backupWriter) abort() {
	if w.file != nil {
		_ = w.file.Close()
		w.file = nil
	}
	_ = os.Remove(w.tmpPath)
	for _, shard := range w.shards {
		_ = os.Remove(filepath.Join(w.dir, shard.Name))
	}
}
