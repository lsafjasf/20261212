package bench

import (
	"bytes"
	"context"
	"fmt"
	"sync"

	"layerhandover/internal/oci"
	"layerhandover/internal/repo"
)

func seedLayers(ctx context.Context, store repo.Store, count, size, workers int) (oci.Manifest, error) {
	manifest := oci.Manifest{
		SchemaVersion: 2,
		MediaType:     oci.ManifestMediaType,
		Generation:    1,
		Repository:    store.ID(),
		Layers:        make([]oci.Layer, count),
	}
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	jobs := make(chan int)
	errCh := make(chan error, 1)
	var group sync.WaitGroup
	for range workers {
		group.Add(1)
		go func() {
			defer group.Done()
			for index := range jobs {
				data := layerData(index, size)
				digest := oci.DigestBytes(data)
				if err := store.Install(runCtx, digest, int64(size), bytes.NewReader(data)); err != nil {
					select {
					case errCh <- fmt.Errorf("seed layer %d: %w", index, err):
						cancel()
					default:
					}
					return
				}
				manifest.Layers[index] = oci.Layer{
					MediaType: "application/vnd.oci.image.layer.v1.tar+gzip",
					Digest:    digest,
					Size:      int64(size),
				}
			}
		}()
	}
feed:
	for index := range count {
		select {
		case jobs <- index:
		case <-runCtx.Done():
			break feed
		}
	}
	close(jobs)
	group.Wait()
	select {
	case err := <-errCh:
		return oci.Manifest{}, err
	default:
	}
	if err := manifest.Validate(); err != nil {
		return oci.Manifest{}, err
	}
	return manifest, nil
}
