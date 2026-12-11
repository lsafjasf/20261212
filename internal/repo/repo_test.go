package repo

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"layerhandover/internal/oci"
)

func TestFSInstallIsInvisibleUntilVerified(t *testing.T) {
	store, err := NewFSStore("test", t.TempDir(), NewSpaceLimiter(1024*1024))
	if err != nil {
		t.Fatal(err)
	}
	data := []byte("layer-data")
	digest := oci.DigestBytes(data)
	if err := store.Install(context.Background(), digest, int64(len(data)), bytes.NewReader(data)); err != nil {
		t.Fatal(err)
	}
	if err := store.Verify(context.Background(), digest, int64(len(data))); err != nil {
		t.Fatal(err)
	}

	badData := []byte("layer-DATA")
	badDigest := oci.DigestBytes(badData)
	if err := store.Install(context.Background(), badDigest, int64(len(badData)), bytes.NewReader(data)); !errors.Is(err, ErrDigestMismatch) {
		t.Fatalf("Install error = %v, want ErrDigestMismatch", err)
	}
	if _, err := store.Stat(context.Background(), badDigest); !errors.Is(err, ErrNotFound) {
		t.Fatalf("failed install exposed a blob: %v", err)
	}
	staging, err := os.ReadDir(filepath.Join(store.root, "staging"))
	if err != nil {
		t.Fatal(err)
	}
	if len(staging) != 0 {
		t.Fatalf("staging contains %d partial files", len(staging))
	}
}

func TestFSRepairsExistingCorruptBlob(t *testing.T) {
	store, err := NewFSStore("test", t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	data := []byte("correct-layer")
	digest := oci.DigestBytes(data)
	if err := store.Install(context.Background(), digest, int64(len(data)), bytes.NewReader(data)); err != nil {
		t.Fatal(err)
	}
	path := store.blobPath(digest)
	if err := os.Chmod(path, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("corrupt-layer"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := store.Install(context.Background(), digest, int64(len(data)), bytes.NewReader(data)); err != nil {
		t.Fatal(err)
	}
	if err := store.Verify(context.Background(), digest, int64(len(data))); err != nil {
		t.Fatal(err)
	}
}

func TestSpaceLimiterNeverExceedsLimit(t *testing.T) {
	const limit = 64 * 1024
	limiter := NewSpaceLimiter(limit)
	var group sync.WaitGroup
	for range 64 {
		group.Add(1)
		go func() {
			defer group.Done()
			for range 100 {
				if err := limiter.Reserve(context.Background(), 4096); err != nil {
					t.Error(err)
					return
				}
				if used := limiter.Used(); used > limit {
					t.Errorf("used %d exceeds limit %d", used, limit)
				}
				limiter.Release(4096)
			}
		}()
	}
	group.Wait()
	if limiter.Peak() > limit {
		t.Fatalf("peak %d exceeds limit %d", limiter.Peak(), limit)
	}
	if limiter.Used() != 0 {
		t.Fatalf("limiter leaked %d bytes", limiter.Used())
	}
}

func TestCopyAndVerifyRejectsSizeAndDigest(t *testing.T) {
	data := []byte("abc")
	digest := oci.DigestBytes(data)
	if _, err := CopyAndVerify(context.Background(), &bytes.Buffer{}, bytes.NewReader(data), digest, 4); !errors.Is(err, ErrSizeMismatch) {
		t.Fatalf("size error = %v", err)
	}
	if _, err := CopyAndVerify(context.Background(), &bytes.Buffer{}, bytes.NewReader(data), oci.DigestBytes([]byte("abd")), 3); !errors.Is(err, ErrDigestMismatch) {
		t.Fatalf("digest error = %v", err)
	}
}
