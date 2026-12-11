package migration

import (
	"context"
	"sync/atomic"

	"vectoridx/internal/vector"
)

type generation struct {
	name  string
	index vector.Searcher
}

// Router serves every query from exactly one immutable generation. Switching
// the pointer is atomic, so no query can observe a mixed old/new result.
type Router struct {
	active atomic.Pointer[generation]
}

func NewRouter(initial vector.Searcher) *Router {
	router := &Router{}
	router.active.Store(&generation{name: "single-volume", index: initial})
	return router
}

func (r *Router) Search(ctx context.Context, query []float32, k int) ([]vector.Hit, error) {
	return r.active.Load().index.Search(ctx, query, k)
}

func (r *Router) Generation() string {
	return r.active.Load().name
}

func (r *Router) switchTo(name string, index vector.Searcher) {
	r.active.Store(&generation{name: name, index: index})
}
