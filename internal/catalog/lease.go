package catalog

import (
	"fmt"
	"sync/atomic"

	"layerhandover/internal/oci"
)

type Lease struct {
	source   *source
	released atomic.Bool
}

func (c *Catalog) Pin() (*Lease, error) {
	src := c.current.Load()
	if src == nil {
		return nil, ErrNoActiveGeneration
	}
	src.acquire()
	return &Lease{source: src}, nil
}

func (l *Lease) Generation() *Generation {
	return l.source.generation
}

func (l *Lease) GenerationID() uint64 {
	return l.source.generation.sequence
}

func (l *Lease) Repository() string {
	return l.source.generation.repository
}

func (l *Lease) ManifestDigest() oci.Digest {
	return l.source.generation.manifestDigest
}

func (l *Lease) LayerCount() int {
	return len(l.source.generation.manifest.Layers)
}

func (l *Lease) LayerAt(index int) (oci.Layer, bool) {
	return l.source.generation.LayerAt(index)
}

func (l *Lease) Release() {
	if l.released.CompareAndSwap(false, true) {
		l.source.release()
	}
}

func (l *Lease) ManifestBytes() []byte {
	return l.source.generation.ManifestBytes()
}

func (l *Lease) Layer(digest oci.Digest) (oci.Layer, error) {
	layer, ok := l.source.generation.Layer(digest)
	if !ok {
		return oci.Layer{}, fmt.Errorf("%w: layer %s is not in generation %d",
			ErrGenerationMismatch, digest, l.source.generation.sequence)
	}
	return layer, nil
}
