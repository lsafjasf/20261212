package main

import (
	"fmt"
	"time"

	reg "github.com/lsafjasf/20261212/subregistry/internal/registry"
)

// ScaleBlock is the scale scenario section of the report.
type ScaleBlock struct {
	Config struct {
		Subscriptions int `json:"Subscriptions"`
		Topics        int `json:"Topics"`
		ChunkRows     int `json:"ChunkRows"`
	} `json:"config"`
	SeedDurationMS     float64             `json:"seed_duration_ms"`
	BaselineRowsPerSec float64             `json:"baseline_rows_per_sec"`
	ThrottleRowsPerSec float64             `json:"throttle_rows_per_sec"`
	WallMS             float64             `json:"wall_ms"`
	Migration          reg.MigrationReport `json:"migration"`
	SrcStats           reg.ClusterStats    `json:"src_stats"`
	DstStats           reg.ClusterStats    `json:"dst_stats"`
}

func seedCluster(c *reg.Cluster, n, topics int) time.Duration {
	start := time.Now()
	var opID uint64 = 1
	chunk := 4096
	for lo := 0; lo < n; lo += chunk {
		hi := lo + chunk
		if hi > n {
			hi = n
		}
		for id := lo; id < hi; id++ {
			row := reg.Row{
				ID:       uint64(id),
				Topic:    uint32(id % topics),
				Revision: 1,
				Active:   true,
			}
			var err error
			for attempt := 0; attempt < 16; attempt++ {
				if _, err = c.Append(opID, reg.OpRegister, row); err == nil {
					break
				}
				if err == reg.ErrFenced {
					panic(err)
				}
			}
			if err != nil {
				panic(fmt.Sprintf("seed append: %v", err))
			}
			opID++
		}
	}
	return time.Since(start)
}

// measureThroughput times pure row materialization on a throwaway cluster so
// the throttled path can be compared against an unthrottled baseline.
func measureThroughput(rows, topics int, throttle float64) (baseline, throttled float64) {
	probe := reg.NewCluster("probe", nil, nil)
	baseStart := time.Now()
	seedCluster(probe, rows, topics)
	baseElapsed := time.Since(baseStart).Seconds()
	baseline = float64(rows) / baseElapsed

	target := baseline * throttle
	throttledStart := time.Now()
	probe2 := reg.NewCluster("probe-throttle", nil, nil)
	var opID uint64 = uint64(rows) + 1
	next := time.Now()
	for id := 0; id < rows; id++ {
		for {
			now := time.Now()
			if !now.Before(next) {
				break
			}
			time.Sleep(time.Until(next))
		}
		row := reg.Row{ID: uint64(id), Topic: uint32(id % topics), Revision: 1, Active: true}
		_, _ = probe2.Append(opID, reg.OpRegister, row)
		opID++
		interval := time.Duration(float64(time.Second) / target)
		next = next.Add(interval)
	}
	throttled = float64(rows) / time.Since(throttledStart).Seconds()
	return baseline, throttled
}

func runScale(cfg Config) ScaleBlock {
	var block ScaleBlock
	block.Config.Subscriptions = cfg.Subscriptions
	block.Config.Topics = cfg.Topics
	block.Config.ChunkRows = cfg.ChunkRows

	// A small probe (100k rows) measures relative throughput without paying
	// the 1M-row pacing cost of a fully throttled run.
	const probeRows = 100_000
	baseline, throttled := measureThroughput(probeRows, cfg.Topics, 0.6)
	block.BaselineRowsPerSec = baseline
	block.ThrottleRowsPerSec = throttled

	src := reg.NewCluster("old", nil, nil)
	dst := reg.NewCluster("new", nil, nil)
	router := reg.NewRouter()

	block.SeedDurationMS = seedCluster(src, cfg.Subscriptions, cfg.Topics).Seconds() * 1000

	wallStart := time.Now()
	mcfg := reg.MigrationConfig{
		Subscriptions: cfg.Subscriptions,
		Topics:        cfg.Topics,
		ChunkRows:     cfg.ChunkRows,
		Workers:       cfg.Workers,
		BatchRows:     cfg.BatchRows,
	}
	mg := reg.NewMigrator(src, dst, mcfg)
	block.Migration.Snapshot = mg.Snapshot()
	block.Migration.PreDrain = mg.Drain(0)
	block.Migration.Cutover = mg.Cutover(router)
	block.WallMS = time.Since(wallStart).Seconds() * 1000

	// Scale projection uses the full unthrottled baseline against the 20-min
	// deadline and the contractual 60% floor.
	block.Migration.CapacityModel = reg.ModelCapacity(
		cfg.Subscriptions, cfg.BatchRows, cfg.Workers, baseline, 1200)

	block.SrcStats = src.Stats()
	block.DstStats = dst.Stats()
	return block
}
