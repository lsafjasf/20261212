package engine

import "errors"

var errEOF = errors.New("engine: scan completed")

// ScanEOF is returned by Scanner.Next when every requested byte was scanned.
var ScanEOF = errEOF
