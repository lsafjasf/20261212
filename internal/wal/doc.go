// Package wal implements a segmented write-ahead log whose record header can
// switch between two incompatible layouts while writes continue.
//
// Every record is self-describing. A layout-switch control record establishes
// an explicit boundary between V1 and V2 data records, so recovery never has
// to guess a layout from file position. Append and AppendBatch return only
// after the containing file has been synced. Recovery validates CRCs, record
// sequencing, and switch boundaries before exposing data to Replay.
package wal
