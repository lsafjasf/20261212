package engine

import "sync/atomic"

// Stats is a point-in-time snapshot of engine counters.
type Stats struct {
	Mode              Mode   `json:"mode"`
	OnlineReads       uint64 `json:"online_reads"`
	ScanReads         uint64 `json:"scan_reads"`
	FastPathReads     uint64 `json:"fast_path_reads"`
	DirectReads       uint64 `json:"direct_reads"`
	UnsupportedEvents uint64 `json:"unsupported_alignment_events"`
	ModeSwitches      uint64 `json:"mode_switches"`
	DuplicateRereads  uint64 `json:"duplicate_rereads"`
	PhysicalReads     uint64 `json:"physical_reads"`
	PhysicalBytes     uint64 `json:"physical_bytes"`
	ResidentBytes     int64  `json:"resident_bytes"`
}

type counters struct {
	onlineReads      atomic.Uint64
	scanReads        atomic.Uint64
	fastPathReads    atomic.Uint64
	directReads      atomic.Uint64
	unsupported      atomic.Uint64
	modeSwitches     atomic.Uint64
	duplicateRereads atomic.Uint64
}

func (c *counters) snapshot(mode Mode, physicalReads, physicalBytes uint64, resident int64) Stats {
	return Stats{
		Mode:              mode,
		OnlineReads:       c.onlineReads.Load(),
		ScanReads:         c.scanReads.Load(),
		FastPathReads:     c.fastPathReads.Load(),
		DirectReads:       c.directReads.Load(),
		UnsupportedEvents: c.unsupported.Load(),
		ModeSwitches:      c.modeSwitches.Load(),
		DuplicateRereads:  c.duplicateRereads.Load(),
		PhysicalReads:     physicalReads,
		PhysicalBytes:     physicalBytes,
		ResidentBytes:     resident,
	}
}
