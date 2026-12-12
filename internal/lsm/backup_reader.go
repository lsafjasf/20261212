package lsm

import (
	"encoding/binary"
	"encoding/json"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
)

// BackupReader streams the compact winner records of a completed backup.
type BackupReader struct {
	dir      string
	manifest BackupManifest
	shardNo  int
	file     *os.File
	block    []byte
	pos      int
	started  bool
}

// OpenBackup reads and validates the manifest of a backup directory.
func OpenBackup(dir string) (*BackupReader, error) {
	data, err := os.ReadFile(filepath.Join(dir, "MANIFEST"))
	if err != nil {
		return nil, fmtBackupMissing(err)
	}
	var manifest BackupManifest
	if err := json.Unmarshal(data, &manifest); err != nil {
		return nil, err
	}
	if manifest.Format != backupFormat || len(manifest.Shards) == 0 {
		return nil, ErrBadBackup
	}
	reader := &BackupReader{dir: dir, manifest: manifest}
	if err := reader.openShard(0); err != nil {
		return nil, err
	}
	return reader, nil
}

func fmtBackupMissing(err error) error {
	if os.IsNotExist(err) {
		return ErrBadBackup
	}
	return err
}

func (r *BackupReader) Manifest() BackupManifest { return r.manifest }

func (r *BackupReader) openShard(index int) error {
	if r.file != nil {
		_ = r.file.Close()
	}
	path := filepath.Join(r.dir, r.manifest.Shards[index].Name)
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	magic := make([]byte, len(backupMagic))
	if _, err := io.ReadFull(f, magic); err != nil {
		f.Close()
		return err
	}
	if string(magic) != backupMagic {
		f.Close()
		return ErrBadBackup
	}
	r.file = f
	r.shardNo = index
	r.block = nil
	r.pos = 0
	return nil
}

// Next returns the next key/value pair. At the end of the backup it returns
// io.EOF. Returned slices are valid until the next Next call.
func (r *BackupReader) Next() (key, value []byte, err error) {
	for {
		if r.pos < len(r.block) {
			return r.readRecord()
		}
		if err := r.loadNextBlock(); err != nil {
			if err == io.EOF && r.shardNo+1 < len(r.manifest.Shards) {
				if openErr := r.openShard(r.shardNo + 1); openErr != nil {
					return nil, nil, openErr
				}
				continue
			}
			return nil, nil, err
		}
	}
}

func (r *BackupReader) readRecord() (key, value []byte, err error) {
	klen, n := binary.Uvarint(r.block[r.pos:])
	if n <= 0 {
		return nil, nil, ErrBadBackup
	}
	r.pos += n
	if uint64(r.pos)+klen > uint64(len(r.block)) {
		return nil, nil, ErrBadBackup
	}
	key = r.block[r.pos : r.pos+int(klen)]
	r.pos += int(klen)
	vlen, n := binary.Uvarint(r.block[r.pos:])
	if n <= 0 {
		return nil, nil, ErrBadBackup
	}
	r.pos += n
	if uint64(r.pos)+vlen > uint64(len(r.block)) {
		return nil, nil, ErrBadBackup
	}
	value = r.block[r.pos : r.pos+int(vlen)]
	r.pos += int(vlen)
	return key, value, nil
}

func (r *BackupReader) loadNextBlock() error {
	var header [backupBlockTx]byte
	if _, err := io.ReadFull(r.file, header[:]); err != nil {
		return err
	}
	length := binary.LittleEndian.Uint32(header[0:4])
	wantCRC := binary.LittleEndian.Uint32(header[4:8])
	if length > 1<<30 {
		return ErrBadBackup
	}
	payload := make([]byte, length)
	if _, err := io.ReadFull(r.file, payload); err != nil {
		return err
	}
	if crc32.Checksum(payload, crcTable) != wantCRC {
		return ErrBadBackup
	}
	r.block = payload
	r.pos = 0
	return nil
}

func (r *BackupReader) Close() error {
	if r.file != nil {
		err := r.file.Close()
		r.file = nil
		return err
	}
	return nil
}

// BackupDiff summarises a streaming comparison against an expected map.
type BackupDiff struct {
	Compared    int
	Missing     int // expected keys absent from backup
	Extra       int // backup keys absent from expected (includes resurrected deletes)
	Mismatch    int // same key, different value
	Resurrected int // backup keys that the oracle recorded as deleted at the fence
}

// CompareBackupToMap streams the backup and compares every record with want.
// deletedAt, when non-nil, lists keys whose winning operation at the fence was
// a tombstone; any occurrence in the backup is counted as resurrection.
func CompareBackupToMap(dir string, want map[string][]byte, deletedAt map[string]struct{}) (BackupDiff, error) {
	reader, err := OpenBackup(dir)
	if err != nil {
		return BackupDiff{}, err
	}
	defer reader.Close()
	diff := BackupDiff{}
	seen := make(map[string]struct{}, len(want))
	for {
		key, value, err := reader.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return diff, err
		}
		diff.Compared++
		keyStr := string(key)
		seen[keyStr] = struct{}{}
		expected, ok := want[keyStr]
		if !ok {
			diff.Extra++
			if deletedAt != nil {
				if _, deleted := deletedAt[keyStr]; deleted {
					diff.Resurrected++
				}
			}
			continue
		}
		if string(expected) != string(value) {
			diff.Mismatch++
		}
	}
	for key := range want {
		if _, ok := seen[key]; !ok {
			diff.Missing++
		}
	}
	return diff, nil
}

// RestoreBackupWithOptions loads a backup into a fresh engine directory through
// the normal Put production path (WAL, memtable, flush and compaction).
func RestoreBackupWithOptions(backupDir string, opts Options) (*Engine, error) {
	reader, err := OpenBackup(backupDir)
	if err != nil {
		return nil, err
	}
	defer reader.Close()
	engine, err := Open(opts)
	if err != nil {
		return nil, err
	}
	for {
		key, value, err := reader.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			_ = engine.Close()
			return nil, err
		}
		if err := engine.Put(append([]byte(nil), key...), append([]byte(nil), value...)); err != nil {
			_ = engine.Close()
			return nil, err
		}
	}
	if err := engine.Flush(); err != nil {
		_ = engine.Close()
		return nil, err
	}
	return engine, nil
}

// RestoreBackup is the default-options convenience wrapper.
func RestoreBackup(backupDir, engineDir string) (*Engine, error) {
	return RestoreBackupWithOptions(backupDir, DefaultOptions(engineDir))
}
