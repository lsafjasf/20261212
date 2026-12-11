package catalog

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"testing"

	"layerhandover/internal/oci"
	"layerhandover/internal/repo"
)

func makeGeneration(t *testing.T, id string, sequence uint64, layers int) (*Generation, [][]byte) {
	t.Helper()
	store := repo.NewMemoryStore(id)
	manifest := oci.Manifest{
		SchemaVersion: 2,
		MediaType:     oci.ManifestMediaType,
		Generation:    sequence,
		Repository:    id,
	}
	contents := make([][]byte, 0, layers)
	for index := range layers {
		data := []byte(fmt.Sprintf("%s-generation-%d-layer-%d", id, sequence, index))
		digest := oci.DigestBytes(data)
		if err := store.Install(context.Background(), digest, int64(len(data)), bytes.NewReader(data)); err != nil {
			t.Fatal(err)
		}
		manifest.Layers = append(manifest.Layers, oci.Layer{
			MediaType: "application/vnd.oci.image.layer.v1.tar+gzip",
			Digest:    digest,
			Size:      int64(len(data)),
		})
		contents = append(contents, data)
	}
	generation, err := NewGeneration(sequence, store, manifest)
	if err != nil {
		t.Fatal(err)
	}
	return generation, contents
}

func joined(contents [][]byte) []byte {
	var result []byte
	for _, content := range contents {
		result = append(result, content...)
	}
	return result
}

type blockingStore struct {
	*repo.MemoryStore
	once    sync.Once
	opened  chan struct{}
	release chan struct{}
}

func (s *blockingStore) Open(ctx context.Context, digest oci.Digest, size int64) (io.ReadCloser, error) {
	s.once.Do(func() { close(s.opened) })
	select {
	case <-s.release:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return s.MemoryStore.Open(ctx, digest, size)
}

func TestPullIsPinnedAcrossSwitch(t *testing.T) {
	oldGeneration, oldContents := makeGeneration(t, "repo-old", 1, 4)
	blocked := &blockingStore{
		MemoryStore: oldGeneration.store.(*repo.MemoryStore),
		opened:      make(chan struct{}),
		release:     make(chan struct{}),
	}
	oldGeneration.store = blocked
	catalog, err := New(oldGeneration)
	if err != nil {
		t.Fatal(err)
	}
	newGeneration, newContents := makeGeneration(t, "repo-new", 2, 4)

	type result struct {
		pull PullResult
		data []byte
		err  error
	}
	done := make(chan result, 1)
	go func() {
		var output bytes.Buffer
		pull, err := catalog.Pull(context.Background(), &output)
		done <- result{pull: pull, data: output.Bytes(), err: err}
	}()

	<-blocked.opened
	if _, err := catalog.Switch(context.Background(), newGeneration); err != nil {
		t.Fatal(err)
	}
	close(blocked.release)
	first := <-done
	if first.err != nil {
		t.Fatal(first.err)
	}
	if first.pull.Generation != 1 {
		t.Fatalf("in-flight pull moved to generation %d", first.pull.Generation)
	}
	if !bytes.Equal(first.data, joined(oldContents)) {
		t.Fatal("in-flight pull returned bytes from more than one generation")
	}

	var output bytes.Buffer
	second, err := catalog.Pull(context.Background(), &output)
	if err != nil {
		t.Fatal(err)
	}
	if second.Generation != 2 || !bytes.Equal(output.Bytes(), joined(newContents)) {
		t.Fatalf("new pull did not bind generation 2: %+v", second)
	}
}

func TestConcurrentPullsNeverMixGenerations(t *testing.T) {
	const generationCount = 12
	generations := make([]*Generation, generationCount)
	expectedBytes := make(map[uint64]int64, generationCount)
	expectedRepo := make(map[uint64]string, generationCount)
	for index := range generations {
		sequence := uint64(index + 1)
		generation, contents := makeGeneration(t, fmt.Sprintf("repo-%02d", sequence), sequence, 3)
		generations[index] = generation
		expectedBytes[sequence] = int64(len(joined(contents)))
		expectedRepo[sequence] = generation.repository
	}
	catalog, err := New(generations[0])
	if err != nil {
		t.Fatal(err)
	}

	var writers sync.WaitGroup
	writers.Add(1)
	switchErr := make(chan error, 1)
	go func() {
		defer writers.Done()
		for _, generation := range generations[1:] {
			if _, err := catalog.Switch(context.Background(), generation); err != nil {
				switchErr <- err
				return
			}
		}
	}()

	var readers sync.WaitGroup
	readErr := make(chan error, 16)
	for worker := range 8 {
		readers.Add(1)
		go func(worker int) {
			defer readers.Done()
			for iteration := range 300 {
				pull, err := catalog.Pull(context.Background(), io.Discard)
				if err != nil {
					readErr <- err
					return
				}
				if pull.Bytes != expectedBytes[pull.Generation] {
					readErr <- fmt.Errorf("worker %d pull %d: generation %d bytes %d, want %d",
						worker, iteration, pull.Generation, pull.Bytes, expectedBytes[pull.Generation])
					return
				}
				if pull.Repository != expectedRepo[pull.Generation] {
					readErr <- fmt.Errorf("worker %d: generation %d used repository %s",
						worker, pull.Generation, pull.Repository)
					return
				}
			}
		}(worker)
	}
	readers.Wait()
	writers.Wait()
	close(readErr)
	close(switchErr)
	for err := range switchErr {
		t.Fatal(err)
	}
	for err := range readErr {
		t.Fatal(err)
	}
	if catalog.ActiveGeneration() != generationCount {
		t.Fatalf("active generation is %d", catalog.ActiveGeneration())
	}
}

func TestPrepareRejectsIncompleteGeneration(t *testing.T) {
	initial, _ := makeGeneration(t, "repo-a", 1, 2)
	catalog, err := New(initial)
	if err != nil {
		t.Fatal(err)
	}
	broken, _ := makeGeneration(t, "repo-b", 2, 3)
	missing := broken.manifest.Layers[2]
	broken.store.(*repo.MemoryStore).Delete(missing.Digest)

	_, err = catalog.Prepare(context.Background(), broken)
	if !errors.Is(err, ErrIncompleteGeneration) {
		t.Fatalf("Prepare error = %v, want ErrIncompleteGeneration", err)
	}
	if catalog.ActiveGeneration() != 1 {
		t.Fatalf("failed prepare changed active generation to %d", catalog.ActiveGeneration())
	}
}

func TestPrepareRejectsStaleGeneration(t *testing.T) {
	initial, _ := makeGeneration(t, "repo-a", 2, 1)
	catalog, err := New(initial)
	if err != nil {
		t.Fatal(err)
	}
	stale, _ := makeGeneration(t, "repo-b", 2, 1)
	if _, err := catalog.Prepare(context.Background(), stale); !errors.Is(err, ErrStaleGeneration) {
		t.Fatalf("Prepare error = %v, want ErrStaleGeneration", err)
	}
}

func TestPreparedGenerationActivatesOnce(t *testing.T) {
	initial, _ := makeGeneration(t, "repo-a", 1, 1)
	catalog, err := New(initial)
	if err != nil {
		t.Fatal(err)
	}
	next, _ := makeGeneration(t, "repo-b", 2, 1)
	prepared, err := catalog.Prepare(context.Background(), next)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := prepared.Activate(); err != nil {
		t.Fatal(err)
	}
	if _, err := prepared.Activate(); !errors.Is(err, ErrPreparedConsumed) {
		t.Fatalf("second Activate error = %v", err)
	}
}

func TestCorruptLayerFailsPull(t *testing.T) {
	generation, _ := makeGeneration(t, "repo-a", 1, 2)
	catalog, err := New(generation)
	if err != nil {
		t.Fatal(err)
	}
	layer := generation.manifest.Layers[0]
	generation.store.(*repo.MemoryStore).Replace(layer.Digest, bytes.Repeat([]byte{'x'}, int(layer.Size)))
	if _, err := catalog.Pull(context.Background(), io.Discard); !errors.Is(err, repo.ErrDigestMismatch) {
		t.Fatalf("Pull error = %v, want ErrDigestMismatch", err)
	}
}
