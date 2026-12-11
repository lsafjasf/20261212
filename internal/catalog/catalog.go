package catalog

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"layerhandover/internal/oci"
)

var (
	ErrNoActiveGeneration = errors.New("no active generation")
	ErrPreparedConsumed   = errors.New("prepared generation already activated")
	ErrActiveChanged      = errors.New("active generation changed during preparation")
)

type source struct {
	generation *Generation
	refs       atomic.Int64
	retired    atomic.Bool
	drained    chan struct{}
	closeOnce  sync.Once
}

func newSource(generation *Generation) *source {
	src := &source{generation: generation, drained: make(chan struct{})}
	src.refs.Store(1)
	return src
}

func (s *source) acquire() {
	s.refs.Add(1)
}

func (s *source) release() {
	if s.refs.Add(-1) == 0 && s.retired.Load() {
		s.closeOnce.Do(func() { close(s.drained) })
	}
}

func (s *source) retire() {
	s.retired.Store(true)
	s.release()
}

type Catalog struct {
	mu       sync.Mutex
	current  atomic.Pointer[source]
	switches atomic.Uint64
}

func New(generation *Generation) (*Catalog, error) {
	if generation == nil {
		return nil, ErrNoActiveGeneration
	}
	c := &Catalog{}
	c.current.Store(newSource(generation))
	return c, nil
}

func (c *Catalog) ActiveGeneration() uint64 {
	src := c.current.Load()
	if src == nil {
		return 0
	}
	return src.generation.sequence
}

func (c *Catalog) SwitchCount() uint64 {
	return c.switches.Load()
}

type Prepared struct {
	base    *source
	next    *source
	used    atomic.Bool
	catalog *Catalog
}

func (c *Catalog) Prepare(ctx context.Context, generation *Generation) (*Prepared, error) {
	if generation == nil {
		return nil, ErrIncompleteGeneration
	}
	base := c.current.Load()
	if base == nil {
		return nil, ErrNoActiveGeneration
	}
	if generation.sequence <= base.generation.sequence {
		return nil, ErrStaleGeneration
	}
	if err := generation.Verify(ctx); err != nil {
		return nil, err
	}
	return &Prepared{base: base, next: newSource(generation), catalog: c}, nil
}

func (p *Prepared) Activate() (time.Duration, error) {
	if !p.used.CompareAndSwap(false, true) {
		return 0, ErrPreparedConsumed
	}
	c := p.catalog
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.current.Load() != p.base {
		p.next.retire()
		return 0, ErrActiveChanged
	}
	start := time.Now()
	c.current.Store(p.next)
	p.base.retire()
	elapsed := time.Since(start)
	c.switches.Add(1)
	return elapsed, nil
}

func (c *Catalog) Switch(ctx context.Context, generation *Generation) (time.Duration, error) {
	prepared, err := c.Prepare(ctx, generation)
	if err != nil {
		return 0, err
	}
	return prepared.Activate()
}

func (c *Catalog) ActiveManifestDigest() oci.Digest {
	src := c.current.Load()
	if src == nil {
		return ""
	}
	return src.generation.manifestDigest
}
