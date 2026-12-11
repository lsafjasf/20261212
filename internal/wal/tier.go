package wal

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
)

// File is the small file subset used by WAL segment operations. *os.File
// satisfies it; test doubles can wrap or replace it.
type File interface {
	io.Reader
	io.Writer
	io.Seeker
	io.Closer
	Sync() error
	Stat() (os.FileInfo, error)
	Truncate(size int64) error
}

// Tier is one storage layer, such as local NVMe, replicated disk, or object
// storage exposed through a file-like adapter. Segment names are stable and
// identical across tiers.
type Tier interface {
	Name() string
	OpenFile(name string, flag int) (File, error)
	Stat(name string) (os.FileInfo, error)
	Rename(oldName, newName string) error
	Remove(name string) error
	SyncDirectory() error
}

// FSTier is a directory-backed storage tier.
type FSTier struct {
	name string
	root string
}

// NewFSTier creates root if needed and returns a directory tier.
func NewFSTier(name, root string) (*FSTier, error) {
	if name == "" {
		return nil, fmt.Errorf("%w: tier name is empty", ErrInvalidConfig)
	}
	if root == "" {
		return nil, fmt.Errorf("%w: tier root is empty", ErrInvalidConfig)
	}
	if err := os.MkdirAll(root, 0o755); err != nil {
		return nil, err
	}
	return &FSTier{name: name, root: filepath.Clean(root)}, nil
}

func (t *FSTier) Name() string { return t.name }

func (t *FSTier) path(name string) (string, error) {
	if name == "" || strings.Contains(name, "\x00") {
		return "", fmt.Errorf("%w: empty segment name", ErrInvalidConfig)
	}
	clean := filepath.Clean(name)
	if clean == "." || filepath.IsAbs(clean) || strings.HasPrefix(clean, ".."+string(filepath.Separator)) || clean == ".." {
		return "", fmt.Errorf("%w: segment name escapes tier root: %s", ErrInvalidConfig, name)
	}
	return filepath.Join(t.root, clean), nil
}

func (t *FSTier) OpenFile(name string, flag int) (File, error) {
	path, err := t.path(name)
	if err != nil {
		return nil, err
	}
	return os.OpenFile(path, flag, 0o644)
}

func (t *FSTier) Stat(name string) (os.FileInfo, error) {
	path, err := t.path(name)
	if err != nil {
		return nil, err
	}
	return os.Stat(path)
}

func (t *FSTier) Rename(oldName, newName string) error {
	oldPath, err := t.path(oldName)
	if err != nil {
		return err
	}
	newPath, err := t.path(newName)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(newPath), 0o755); err != nil {
		return err
	}
	return os.Rename(oldPath, newPath)
}

func (t *FSTier) Remove(name string) error {
	path, err := t.path(name)
	if err != nil {
		return err
	}
	err = os.Remove(path)
	if os.IsNotExist(err) {
		return nil
	}
	return err
}

func (t *FSTier) SyncDirectory() error {
	dir, err := os.Open(t.root)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}

// hashTierFile streams a tier file and returns its lowercase SHA-256 digest.
func hashTierFile(tier Tier, name string) (string, int64, error) {
	file, err := tier.OpenFile(name, os.O_RDONLY)
	if err != nil {
		return "", 0, err
	}
	defer file.Close()
	hasher := sha256.New()
	size, err := io.CopyBuffer(hasher, file, make([]byte, defaultCopyBuffer))
	if err != nil {
		return "", 0, err
	}
	return hex.EncodeToString(hasher.Sum(nil)), size, nil
}

// copyTierFile copies one segment within or between tiers while hashing the
// source bytes. The returned digest is the source content digest.
func copyTierFile(ctx context.Context, srcTier Tier, srcName string, dstTier Tier, dstName string, limiter *RateLimiter) (string, int64, error) {
	src, err := srcTier.OpenFile(srcName, os.O_RDONLY)
	if err != nil {
		return "", 0, err
	}
	defer src.Close()

	dst, err := dstTier.OpenFile(dstName, os.O_WRONLY|os.O_CREATE|os.O_TRUNC)
	if err != nil {
		return "", 0, err
	}
	closeDst := true
	defer func() {
		if closeDst {
			_ = dst.Close()
		}
	}()

	hasher := sha256.New()
	buf := make([]byte, defaultCopyBuffer)
	var total int64
	for {
		n, readErr := src.Read(buf)
		if n > 0 {
			if limiter != nil {
				if err := limiter.Wait(ctx, n); err != nil {
					_ = dst.Close()
					closeDst = false
					return "", total, err
				}
			}
			if _, err := hasher.Write(buf[:n]); err != nil {
				return "", total, err
			}
			if _, err := dst.Write(buf[:n]); err != nil {
				_ = dst.Close()
				closeDst = false
				return "", total, err
			}
			total += int64(n)
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return "", total, readErr
		}
	}
	if err := dst.Sync(); err != nil {
		_ = dst.Close()
		closeDst = false
		return "", total, err
	}
	if err := dst.Close(); err != nil {
		closeDst = false
		return "", total, err
	}
	closeDst = false
	return hex.EncodeToString(hasher.Sum(nil)), total, nil
}
