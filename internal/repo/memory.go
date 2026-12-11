package repo

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"sync"

	"layerhandover/internal/oci"
)

type MemoryStore struct {
	id    string
	mu    sync.RWMutex
	blobs map[oci.Digest][]byte
}

func NewMemoryStore(id string) *MemoryStore {
	return &MemoryStore{id: id, blobs: make(map[oci.Digest][]byte)}
}

func (s *MemoryStore) ID() string {
	return s.id
}

func (s *MemoryStore) Open(_ context.Context, digest oci.Digest, size int64) (io.ReadCloser, error) {
	s.mu.RLock()
	data, ok := s.blobs[digest]
	s.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrNotFound, digest)
	}
	if int64(len(data)) != size {
		return nil, fmt.Errorf("%w: want %d got %d", ErrSizeMismatch, size, len(data))
	}
	return io.NopCloser(bytes.NewReader(data)), nil
}

func (s *MemoryStore) Install(ctx context.Context, digest oci.Digest, size int64, src io.Reader) error {
	var buf bytes.Buffer
	if _, err := CopyAndVerify(ctx, &buf, src, digest, size); err != nil {
		return err
	}
	s.mu.Lock()
	s.blobs[digest] = append([]byte(nil), buf.Bytes()...)
	s.mu.Unlock()
	return nil
}

func (s *MemoryStore) Stat(_ context.Context, digest oci.Digest) (int64, error) {
	s.mu.RLock()
	data, ok := s.blobs[digest]
	s.mu.RUnlock()
	if !ok {
		return 0, fmt.Errorf("%w: %s", ErrNotFound, digest)
	}
	return int64(len(data)), nil
}

func (s *MemoryStore) Verify(ctx context.Context, digest oci.Digest, size int64) error {
	reader, err := s.Open(ctx, digest, size)
	if err != nil {
		return err
	}
	defer reader.Close()
	return VerifyReader(ctx, reader, digest, size)
}

func (s *MemoryStore) Replace(digest oci.Digest, data []byte) {
	s.mu.Lock()
	s.blobs[digest] = append([]byte(nil), data...)
	s.mu.Unlock()
}

func (s *MemoryStore) Delete(digest oci.Digest) {
	s.mu.Lock()
	delete(s.blobs, digest)
	s.mu.Unlock()
}

func (s *MemoryStore) Count() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.blobs)
}
