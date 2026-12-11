package repo

import (
	"context"
	"errors"
	"io"
	"sync"

	"layerhandover/internal/oci"
)

var copyBufferPool = sync.Pool{
	New: func() any {
		buffer := make([]byte, 128*1024)
		return &buffer
	},
}

var (
	ErrNotFound       = errors.New("blob not found")
	ErrSizeMismatch   = errors.New("blob size mismatch")
	ErrDigestMismatch = errors.New("blob digest mismatch")
)

type Store interface {
	ID() string
	Open(ctx context.Context, digest oci.Digest, size int64) (io.ReadCloser, error)
	Install(ctx context.Context, digest oci.Digest, size int64, src io.Reader) error
	Stat(ctx context.Context, digest oci.Digest) (int64, error)
	Verify(ctx context.Context, digest oci.Digest, size int64) error
}

func CopyAndVerify(ctx context.Context, dst io.Writer, src io.Reader, want oci.Digest, wantSize int64) (int64, error) {
	buffer := copyBufferPool.Get().(*[]byte)
	defer copyBufferPool.Put(buffer)
	buf := *buffer
	hasher := newSHA256()
	var total int64
	for {
		if err := ctx.Err(); err != nil {
			return total, err
		}
		n, readErr := src.Read(buf)
		if n > 0 {
			total += int64(n)
			if total > wantSize {
				return total, ErrSizeMismatch
			}
			if _, err := hasher.Write(buf[:n]); err != nil {
				return total, err
			}
			if _, err := dst.Write(buf[:n]); err != nil {
				return total, err
			}
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return total, readErr
		}
	}
	if total != wantSize {
		return total, ErrSizeMismatch
	}
	if got := oci.Digest("sha256:" + hexString(hasher.Sum(nil))); got != want {
		return total, ErrDigestMismatch
	}
	return total, nil
}
