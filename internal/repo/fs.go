package repo

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"layerhandover/internal/oci"
)

type FSStore struct {
	id      string
	root    string
	limiter *SpaceLimiter
}

func NewFSStore(id, root string, limiter *SpaceLimiter) (*FSStore, error) {
	for _, dir := range []string{
		filepath.Join(root, "blobs", "sha256"),
		filepath.Join(root, "staging"),
	} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, err
		}
	}
	return &FSStore{id: id, root: root, limiter: limiter}, nil
}

func (s *FSStore) ID() string {
	return s.id
}

func (s *FSStore) TempLimiter() *SpaceLimiter {
	return s.limiter
}

func (s *FSStore) blobPath(digest oci.Digest) string {
	hexPart := digest.Hex()
	return filepath.Join(s.root, "blobs", "sha256", hexPart[:2], hexPart)
}

func (s *FSStore) Open(_ context.Context, digest oci.Digest, size int64) (io.ReadCloser, error) {
	file, err := os.Open(s.blobPath(digest))
	if err != nil {
		if os.IsNotExist(err) {
			return nil, fmt.Errorf("%w: %s", ErrNotFound, digest)
		}
		return nil, err
	}
	info, err := file.Stat()
	if err != nil {
		file.Close()
		return nil, err
	}
	if info.Size() != size {
		file.Close()
		return nil, fmt.Errorf("%w: want %d got %d", ErrSizeMismatch, size, info.Size())
	}
	return file, nil
}

func (s *FSStore) Stat(_ context.Context, digest oci.Digest) (int64, error) {
	info, err := os.Stat(s.blobPath(digest))
	if err != nil {
		if os.IsNotExist(err) {
			return 0, fmt.Errorf("%w: %s", ErrNotFound, digest)
		}
		return 0, err
	}
	return info.Size(), nil
}

func (s *FSStore) Verify(ctx context.Context, digest oci.Digest, size int64) error {
	reader, err := s.Open(ctx, digest, size)
	if err != nil {
		return err
	}
	defer reader.Close()
	return VerifyReader(ctx, reader, digest, size)
}

func (s *FSStore) Install(ctx context.Context, digest oci.Digest, size int64, src io.Reader) error {
	if err := digest.Validate(); err != nil {
		return err
	}
	if size < 0 {
		return ErrSizeMismatch
	}
	if _, err := s.Stat(ctx, digest); err == nil {
		if err := s.Verify(ctx, digest, size); err == nil {
			return nil
		}
	}
	if s.limiter != nil {
		if err := s.limiter.Reserve(ctx, size); err != nil {
			return fmt.Errorf("%w: layer size %d, limit %d", err, size, s.limiter.Limit())
		}
		defer s.limiter.Release(size)
	}

	temp, err := os.CreateTemp(filepath.Join(s.root, "staging"), digest.Hex()+"-*.part")
	if err != nil {
		return err
	}
	tempPath := temp.Name()
	committed := false
	defer func() {
		temp.Close()
		if !committed {
			os.Remove(tempPath)
		}
	}()

	if err := temp.Chmod(0o600); err != nil {
		return err
	}
	if _, err := CopyAndVerify(ctx, temp, src, digest, size); err != nil {
		return err
	}
	if err := temp.Sync(); err != nil {
		return err
	}
	if err := temp.Close(); err != nil {
		return err
	}
	dest := s.blobPath(digest)
	if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
		return err
	}
	if err := os.Rename(tempPath, dest); err != nil {
		return err
	}
	committed = true
	if err := os.Chmod(dest, 0o444); err != nil {
		return err
	}
	return syncDir(filepath.Dir(dest))
}

func syncDir(dir string) error {
	handle, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer handle.Close()
	return handle.Sync()
}
