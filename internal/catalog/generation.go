package catalog

import (
	"context"
	"errors"
	"fmt"

	"layerhandover/internal/oci"
	"layerhandover/internal/repo"
)

var (
	ErrIncompleteGeneration = errors.New("generation is incomplete")
	ErrGenerationMismatch   = errors.New("generation metadata mismatch")
	ErrStaleGeneration      = errors.New("generation is not newer than active")
)

type Generation struct {
	sequence       uint64
	repository     string
	manifest       oci.Manifest
	manifestDigest oci.Digest
	manifestBytes  []byte
	layers         map[oci.Digest]oci.Layer
	store          repo.Store
}

func NewGeneration(sequence uint64, store repo.Store, manifest oci.Manifest) (*Generation, error) {
	if store == nil {
		return nil, fmt.Errorf("%w: nil store", ErrIncompleteGeneration)
	}
	if err := manifest.Validate(); err != nil {
		return nil, err
	}
	if manifest.Generation != sequence {
		return nil, fmt.Errorf("%w: manifest generation %d, wanted %d",
			ErrGenerationMismatch, manifest.Generation, sequence)
	}
	if manifest.Repository != store.ID() {
		return nil, fmt.Errorf("%w: manifest repository %q, store %q",
			ErrGenerationMismatch, manifest.Repository, store.ID())
	}
	manifestBytes, err := manifest.CanonicalBytes()
	if err != nil {
		return nil, err
	}
	manifest.Layers = append([]oci.Layer(nil), manifest.Layers...)
	layers := make(map[oci.Digest]oci.Layer, len(manifest.Layers))
	for _, layer := range manifest.UniqueLayers() {
		layers[layer.Digest] = layer
	}
	return &Generation{
		sequence:       sequence,
		repository:     store.ID(),
		manifest:       manifest,
		manifestDigest: oci.DigestBytes(manifestBytes),
		manifestBytes:  manifestBytes,
		layers:         layers,
		store:          store,
	}, nil
}

func (g *Generation) Verify(ctx context.Context) error {
	for _, layer := range g.manifest.Layers {
		if err := g.store.Verify(ctx, layer.Digest, layer.Size); err != nil {
			return fmt.Errorf("%w: layer %s: %v", ErrIncompleteGeneration, layer.Digest, err)
		}
	}
	return nil
}

func (g *Generation) Layer(digest oci.Digest) (oci.Layer, bool) {
	layer, ok := g.layers[digest]
	return layer, ok
}

func (g *Generation) Sequence() uint64 {
	return g.sequence
}

func (g *Generation) Repository() string {
	return g.repository
}

func (g *Generation) ManifestDigest() oci.Digest {
	return g.manifestDigest
}

func (g *Generation) ManifestBytes() []byte {
	return append([]byte(nil), g.manifestBytes...)
}

func (g *Generation) LayerCount() int {
	return len(g.manifest.Layers)
}

func (g *Generation) LayerAt(index int) (oci.Layer, bool) {
	if index < 0 || index >= len(g.manifest.Layers) {
		return oci.Layer{}, false
	}
	return g.manifest.Layers[index], true
}
