package app

import (
	"fallbackread/internal/engine"
	"fallbackread/internal/storage"
)

// VolumeConfig describes the simulated volume used by the service and bench.
type VolumeConfig struct {
	Size              int64
	ModernExtents     int64
	LegacyExtents     int64
	OnlineLanePermits int
	ScanLanePermits   int
	MaxResidentBytes  int64
}

// DefaultVolumeConfig produces a 128 MiB mixed-alignment volume.
func DefaultVolumeConfig() VolumeConfig {
	return VolumeConfig{
		Size:              128 << 20,
		ModernExtents:     4,
		LegacyExtents:     4,
		OnlineLanePermits: 8,
		ScanLanePermits:   16,
		MaxResidentBytes:  320 << 20,
	}
}

// Build constructs the device, extent table and engine for one volume.
func Build(cfg VolumeConfig) (*storage.Device, *storage.ExtentTable, *engine.Engine, error) {
	extents, err := storage.BuildMixedExtents(cfg.Size, cfg.ModernExtents, cfg.LegacyExtents)
	if err != nil {
		return nil, nil, nil, err
	}
	table, err := storage.NewExtentTable(extents)
	if err != nil {
		return nil, nil, nil, err
	}
	deviceCfg := storage.DefaultDeviceConfig(cfg.Size)
	if cfg.MaxResidentBytes > 0 {
		deviceCfg.MaxResidentBytes = cfg.MaxResidentBytes
	}
	device, err := storage.NewDevice(deviceCfg)
	if err != nil {
		return nil, nil, nil, err
	}
	eng := engine.New(engine.Config{
		Device:            device,
		Table:             table,
		OnlineLanePermits: cfg.OnlineLanePermits,
		ScanLanePermits:   cfg.ScanLanePermits,
	})
	return device, table, eng, nil
}
