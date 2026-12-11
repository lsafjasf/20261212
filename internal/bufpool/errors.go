package bufpool

import "errors"

// ErrUnknownTier is returned by SetTier for unrecognized tier names.
var ErrUnknownTier = errors.New("bufpool: unknown tier")
