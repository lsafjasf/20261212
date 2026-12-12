package tailreplica

import "errors"

var (
	ErrShortFrame     = errors.New("short log frame")
	ErrCorruptFrame   = errors.New("corrupt log frame")
	ErrIncompleteTxn  = errors.New("incomplete transaction")
	ErrDuplicateLSN   = errors.New("duplicate or regressing LSN")
	ErrCheckpoint     = errors.New("invalid replica checkpoint")
	ErrTransactionBig = errors.New("transaction exceeds configured memory window")
)
