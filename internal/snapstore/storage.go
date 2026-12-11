package snapstore

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

var blockSequence atomic.Uint64

func prepareDirectories(root string) error {
	return os.MkdirAll(filepath.Join(root, DefaultBlocksDirectory), 0o755)
}

func contentID(payload []byte) string {
	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:])
}

// createBlockFile is called with the store's write lock held. Content
// addressing identifies the content; the unique suffix lets a new instance be
// created while a previous instance is being deleted outside the store lock.
func createBlockFile(root, id string, payload []byte) (string, int64, error) {
	temp, err := os.CreateTemp(filepath.Join(root, DefaultBlocksDirectory), ".block-*")
	if err != nil {
		return "", 0, err
	}
	tempName := temp.Name()
	cleanup := func() {
		_ = temp.Close()
		_ = os.Remove(tempName)
	}
	if _, err := temp.Write(payload); err != nil {
		cleanup()
		return "", 0, err
	}
	if err := temp.Sync(); err != nil {
		cleanup()
		return "", 0, err
	}
	if err := temp.Close(); err != nil {
		_ = os.Remove(tempName)
		return "", 0, err
	}
	token := strconv.FormatInt(time.Now().UnixNano(), 36) + "-" + strconv.FormatUint(blockSequence.Add(1), 36)
	finalPath := filepath.Join(root, DefaultBlocksDirectory, id+"."+token+".blk")
	if err := os.Rename(tempName, finalPath); err != nil {
		_ = os.Remove(tempName)
		return "", 0, err
	}
	if err := syncDir(filepath.Join(root, DefaultBlocksDirectory)); err != nil {
		return "", 0, err
	}
	return finalPath, int64(len(payload)), nil
}

func parseBlockID(name string) string {
	if filepath.Ext(name) != ".blk" {
		return ""
	}
	base := name[:len(name)-4]
	if dot := strings.IndexByte(base, '.'); dot >= 0 {
		base = base[:dot]
	}
	return base
}

func readBlockFile(path string) ([]byte, error) {
	return os.ReadFile(path)
}

func removeBlockFile(path string) {
	if path != "" {
		_ = os.Remove(path)
	}
}

func walkBlockFiles(root string) (count int, bytes int64, err error) {
	entries, err := os.ReadDir(filepath.Join(root, DefaultBlocksDirectory))
	if err != nil {
		return 0, 0, err
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		info, infoErr := entry.Info()
		if infoErr != nil {
			return 0, 0, infoErr
		}
		count++
		bytes += info.Size()
	}
	return count, bytes, nil
}
