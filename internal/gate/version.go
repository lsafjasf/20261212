package gate

import "net/http"

// Version is an immutable, complete production implementation.
// A request must load one Version and use it for its entire lifetime.
type Version struct {
	ID       string
	Revision string
	Handler  http.Handler
}
