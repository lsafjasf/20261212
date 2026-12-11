package snapstore

import "errors"

var (
	ErrClosed            = errors.New("snapstore: store closed")
	ErrSnapshotExists    = errors.New("snapstore: snapshot already exists")
	ErrSnapshotNotFound  = errors.New("snapstore: snapshot not found")
	ErrSnapshotRetired   = errors.New("snapstore: snapshot retired")
	ErrSnapshotExpired   = errors.New("snapstore: snapshot expired")
	ErrSnapshotClosed    = errors.New("snapstore: snapshot observer closed")
	ErrKeyNotFound       = errors.New("snapstore: key not found")
	ErrObserverTimeout   = errors.New("snapstore: observers still active")
	ErrCleanupIncomplete = errors.New("snapstore: cleanup incomplete")
	ErrCorruptCatalog    = errors.New("snapstore: corrupt catalog")
)
