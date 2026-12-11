package catalog

import (
	"context"
	"fmt"
	"io"

	"layerhandover/internal/oci"
	"layerhandover/internal/repo"
)

type PullResult struct {
	Generation     uint64
	Repository     string
	ManifestDigest oci.Digest
	Layers         int
	Bytes          int64
}

func (c *Catalog) Pull(ctx context.Context, dst io.Writer) (PullResult, error) {
	lease, err := c.Pin()
	if err != nil {
		return PullResult{}, err
	}
	defer lease.Release()
	return lease.Pull(ctx, dst)
}

func (l *Lease) Pull(ctx context.Context, dst io.Writer) (PullResult, error) {
	if dst == nil {
		dst = io.Discard
	}
	generation := l.source.generation
	if err := generation.manifest.Validate(); err != nil {
		return PullResult{}, err
	}
	computedManifestDigest, err := generation.manifest.Digest()
	if err != nil {
		return PullResult{}, err
	}
	if computedManifestDigest != generation.manifestDigest {
		return PullResult{}, fmt.Errorf("%w: manifest digest", ErrGenerationMismatch)
	}

	result := PullResult{
		Generation:     generation.sequence,
		Repository:     generation.repository,
		ManifestDigest: generation.manifestDigest,
		Layers:         len(generation.manifest.Layers),
	}
	for _, layer := range generation.manifest.Layers {
		written, err := l.PullLayer(ctx, dst, layer.Digest)
		if err != nil {
			return result, err
		}
		result.Bytes += written
	}
	if l.source.generation.sequence != result.Generation {
		return result, fmt.Errorf("%w: in-flight generation changed", ErrGenerationMismatch)
	}
	return result, nil
}

func (l *Lease) PullLayer(ctx context.Context, dst io.Writer, digest oci.Digest) (int64, error) {
	if dst == nil {
		dst = io.Discard
	}
	generation := l.source.generation
	layer, ok := generation.Layer(digest)
	if !ok {
		return 0, fmt.Errorf("%w: layer %s is not in generation %d",
			ErrGenerationMismatch, digest, generation.sequence)
	}
	reader, err := generation.store.Open(ctx, digest, layer.Size)
	if err != nil {
		return 0, err
	}
	defer reader.Close()
	return repo.CopyAndVerify(ctx, dst, reader, digest, layer.Size)
}
