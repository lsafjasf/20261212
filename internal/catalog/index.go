// Package catalog stores the per-block SHA-256 digests that make every
// foreground read verifiable without trusting the data file.
package catalog

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

const (
	Version       = uint32(1)
	HeaderSize    = int64(64)
	DigestSize    = int64(sha256.Size)
	FooterSize    = int64(sha256.Size)
	sidecarSuffix = ".tvg"
)

var (
	magic             = [8]byte{'T', 'V', 'G', 'I', 'D', 'X', '0', '1'}
	ErrCatalogChanged = errors.New("catalog does not match data file")
	ErrMetadataLimit  = errors.New("catalog metadata limit exceeded")
)

type Digest [sha256.Size]byte

type Index struct {
	DataPath     string
	FileSize     int64
	BlockSize    int
	Digests      []Digest
	ManifestSize int64
}

func SidecarPath(dataPath string) string {
	return dataPath + sidecarSuffix
}

func (idx *Index) BlockCount() int {
	return len(idx.Digests)
}

func (idx *Index) BlockLength(block int) int {
	if block < 0 || block >= len(idx.Digests) {
		return 0
	}
	if block == len(idx.Digests)-1 {
		remainder := idx.FileSize - int64(block)*int64(idx.BlockSize)
		if remainder < int64(idx.BlockSize) {
			return int(remainder)
		}
	}
	return idx.BlockSize
}

func (idx *Index) MemoryBytes() int64 {
	return int64(len(idx.Digests)) * DigestSize
}

func (idx *Index) VerifyBlock(block int, data []byte) bool {
	if block < 0 || block >= len(idx.Digests) {
		return false
	}
	return sha256.Sum256(data) == idx.Digests[block]
}

// Create hashes an existing data file and atomically installs its sidecar.
func Create(dataPath string, blockSize int) (*Index, error) {
	if blockSize <= 0 {
		return nil, fmt.Errorf("block size must be positive")
	}
	file, err := os.Open(dataPath)
	if err != nil {
		return nil, fmt.Errorf("open data file: %w", err)
	}
	defer file.Close()

	info, err := file.Stat()
	if err != nil {
		return nil, fmt.Errorf("stat data file: %w", err)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("data file is not regular")
	}
	blocks64 := (info.Size() + int64(blockSize) - 1) / int64(blockSize)
	if blocks64 > int64(^uint(0)>>1) {
		return nil, fmt.Errorf("too many blocks")
	}

	idx := &Index{
		DataPath:  dataPath,
		FileSize:  info.Size(),
		BlockSize: blockSize,
		Digests:   make([]Digest, int(blocks64)),
	}
	buffer := make([]byte, blockSize)
	for block := range idx.Digests {
		want := idx.BlockLength(block)
		chunk := buffer[:want]
		if _, err := io.ReadFull(file, chunk); err != nil {
			return nil, fmt.Errorf("read block %d: %w", block, err)
		}
		idx.Digests[block] = sha256.Sum256(chunk)
	}
	if err := Write(idx); err != nil {
		return nil, err
	}
	return idx, nil
}

// Write atomically replaces the sidecar for idx.
func Write(idx *Index) error {
	if idx.BlockSize <= 0 || idx.FileSize < 0 {
		return fmt.Errorf("invalid catalog geometry")
	}
	manifestSize := HeaderSize + int64(len(idx.Digests))*DigestSize + FooterSize
	if manifestSize < HeaderSize+FooterSize {
		return fmt.Errorf("catalog size overflow")
	}

	payload := make([]byte, manifestSize)
	copy(payload[:8], magic[:])
	binary.LittleEndian.PutUint32(payload[8:12], Version)
	binary.LittleEndian.PutUint32(payload[12:16], uint32(HeaderSize))
	binary.LittleEndian.PutUint32(payload[16:20], uint32(idx.BlockSize))
	binary.LittleEndian.PutUint32(payload[20:24], uint32(DigestSize))
	binary.LittleEndian.PutUint64(payload[24:32], uint64(idx.FileSize))
	binary.LittleEndian.PutUint64(payload[32:40], uint64(len(idx.Digests)))

	offset := int(HeaderSize)
	for _, digest := range idx.Digests {
		copy(payload[offset:offset+int(DigestSize)], digest[:])
		offset += int(DigestSize)
	}
	sum := sha256.Sum256(payload[:offset])
	copy(payload[offset:], sum[:])

	path := SidecarPath(idx.DataPath)
	tmp, err := os.CreateTemp(filepath.Dir(path), ".tvg-*.tmp")
	if err != nil {
		return fmt.Errorf("create catalog temp: %w", err)
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if _, err := tmp.Write(payload); err != nil {
		tmp.Close()
		return fmt.Errorf("write catalog: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return fmt.Errorf("sync catalog: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close catalog: %w", err)
	}
	if err := os.Rename(tmpName, path); err != nil {
		return fmt.Errorf("install catalog: %w", err)
	}
	idx.ManifestSize = manifestSize
	return nil
}

func Load(dataPath string, maxDigestBytes int64) (*Index, error) {
	info, err := os.Stat(dataPath)
	if err != nil {
		return nil, fmt.Errorf("stat data file: %w", err)
	}
	path := SidecarPath(dataPath)
	manifestInfo, err := os.Stat(path)
	if err != nil {
		return nil, fmt.Errorf("stat catalog: %w", err)
	}
	if manifestInfo.Size() < HeaderSize+FooterSize {
		return nil, fmt.Errorf("catalog is truncated")
	}
	header := make([]byte, HeaderSize)
	file, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open catalog: %w", err)
	}
	defer file.Close()
	if _, err := io.ReadFull(file, header); err != nil {
		return nil, fmt.Errorf("read catalog header: %w", err)
	}
	if string(header[:8]) != string(magic[:]) {
		return nil, fmt.Errorf("catalog magic mismatch")
	}
	if binary.LittleEndian.Uint32(header[8:12]) != Version {
		return nil, fmt.Errorf("unsupported catalog version")
	}
	if binary.LittleEndian.Uint32(header[12:16]) != uint32(HeaderSize) {
		return nil, fmt.Errorf("unsupported catalog header size")
	}
	blockSize := binary.LittleEndian.Uint32(header[16:20])
	digestSize := binary.LittleEndian.Uint32(header[20:24])
	fileSize := binary.LittleEndian.Uint64(header[24:32])
	blocks := binary.LittleEndian.Uint64(header[32:40])
	if blockSize == 0 || digestSize != uint32(DigestSize) {
		return nil, fmt.Errorf("unsupported catalog geometry")
	}
	if fileSize != uint64(info.Size()) {
		return nil, fmt.Errorf("%w: data size %d, catalog %d", ErrCatalogChanged, info.Size(), fileSize)
	}
	if blocks > uint64((manifestInfo.Size()-HeaderSize-FooterSize)/DigestSize) {
		return nil, fmt.Errorf("catalog block count overflows file")
	}
	digestBytes := int64(blocks) * DigestSize
	if digestBytes > maxDigestBytes {
		return nil, fmt.Errorf("%w: need %d digest bytes, limit %d",
			ErrMetadataLimit, digestBytes, maxDigestBytes)
	}
	expectedSize := HeaderSize + digestBytes + FooterSize
	if manifestInfo.Size() != expectedSize {
		return nil, fmt.Errorf("catalog size mismatch")
	}

	rest := make([]byte, manifestInfo.Size()-HeaderSize)
	if _, err := io.ReadFull(file, rest); err != nil {
		return nil, fmt.Errorf("read catalog payload: %w", err)
	}
	hash := sha256.New()
	hash.Write(header)
	hash.Write(rest[:len(rest)-int(FooterSize)])
	var want Digest
	copy(want[:], hash.Sum(nil))
	if string(want[:]) != string(rest[len(rest)-int(FooterSize):]) {
		return nil, fmt.Errorf("catalog checksum mismatch")
	}

	idx := &Index{
		DataPath:     dataPath,
		FileSize:     int64(fileSize),
		BlockSize:    int(blockSize),
		Digests:      make([]Digest, int(blocks)),
		ManifestSize: manifestInfo.Size(),
	}
	offset := 0
	for block := range idx.Digests {
		copy(idx.Digests[block][:], rest[offset:offset+int(DigestSize)])
		offset += int(DigestSize)
	}
	return idx, nil
}
