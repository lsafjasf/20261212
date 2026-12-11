package migrate

import (
	"context"
	"fmt"
	"sync"

	"layerhandover/internal/oci"
	"layerhandover/internal/repo"
)

func copyLayers(ctx context.Context, source, target repo.Store, layers []oci.Layer, workers int) error {
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	jobs := make(chan oci.Layer)
	errCh := make(chan error, workers)
	var group sync.WaitGroup

	for range workers {
		group.Add(1)
		go func() {
			defer group.Done()
			for layer := range jobs {
				if err := copyLayer(runCtx, source, target, layer); err != nil {
					select {
					case errCh <- err:
						cancel()
					default:
					}
					return
				}
			}
		}()
	}

feed:
	for _, layer := range layers {
		select {
		case jobs <- layer:
		case <-runCtx.Done():
			break feed
		}
	}
	close(jobs)
	group.Wait()
	select {
	case err := <-errCh:
		return err
	default:
		return nil
	}
}

func copyLayer(ctx context.Context, source, target repo.Store, layer oci.Layer) error {
	reader, err := source.Open(ctx, layer.Digest, layer.Size)
	if err != nil {
		return fmt.Errorf("open source %s: %w", layer.Digest, err)
	}
	defer reader.Close()
	if err := target.Install(ctx, layer.Digest, layer.Size, reader); err != nil {
		return fmt.Errorf("install %s: %w", layer.Digest, err)
	}
	return nil
}

func verifyLayers(ctx context.Context, target repo.Store, layers []oci.Layer, workers int) error {
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	jobs := make(chan oci.Layer)
	errCh := make(chan error, workers)
	var group sync.WaitGroup

	for range workers {
		group.Add(1)
		go func() {
			defer group.Done()
			for layer := range jobs {
				if err := target.Verify(runCtx, layer.Digest, layer.Size); err != nil {
					select {
					case errCh <- fmt.Errorf("verify %s: %w", layer.Digest, err):
						cancel()
					default:
					}
					return
				}
			}
		}()
	}

feed:
	for _, layer := range layers {
		select {
		case jobs <- layer:
		case <-runCtx.Done():
			break feed
		}
	}
	close(jobs)
	group.Wait()
	select {
	case err := <-errCh:
		return err
	default:
		return nil
	}
}
