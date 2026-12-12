package main

import "fmt"

const (
	checkRestartName    = "重启前后总量完全一致"
	checkRebuildName    = "并发压缩后全量重建一致"
	checkFinalRestart   = "最终重启总量完全一致"
	checkHotReadName    = "并发合并读无中间零值/回退"
	checkLatencyName    = "合并读取中位数 <= 45 ms"
	checkThroughputName = "写入吞吐 >= 基线 78%"
	checkMemoryName     = "进程峰值内存 <= 448 MB"
)

func buildChecks(cfg Config, correctness Correctness, latency LatencyReport, throughput ThroughputReport, memory MemoryReport) []Check {
	hotDetail := fmt.Sprintf("hot_samples=%d zero=%d regression=%d out_of_range=%d",
		correctness.ConcurrentHotSamples, correctness.ZeroHotReads,
		correctness.RegressionHotReads, correctness.OutOfRangeHotReads)
	latencyDetail := fmt.Sprintf("n=%d median=%.3f ms p95=%.3f ms p99=%.3f ms max=%.3f ms",
		latency.Count, latency.MedianMS, latency.P95MS, latency.P99MS, latency.MaxMS)
	throughputDetail := fmt.Sprintf("baseline_median=%.0f ops/s feature_median=%.0f ops/s ratio=%.3f (limit 0.78)",
		throughput.BaselineMedianOpsPerSec, throughput.FeatureMedianOpsPerSec, throughput.Ratio)
	memoryDetail := fmt.Sprintf("peak_rss=%.1f MB limit=%d MB", memory.PeakRSSMB, memory.LimitMB)

	return []Check{
		{
			Name:   checkRestartName,
			Pass:   correctness.RestartMatchAfterSetup,
			Detail: fmt.Sprintf("setup=%d updates; map equality=%v", cfg.SetupUpdates, correctness.RestartMatchAfterSetup),
		},
		{
			Name: checkRebuildName,
			Pass: correctness.FinalMapMatch && correctness.CompactionCount > 0 && correctness.FragmentCount == 1,
			Detail: fmt.Sprintf("compactions=%d fragments=%d",
				correctness.CompactionCount, correctness.FragmentCount),
		},
		{
			Name:   checkFinalRestart,
			Pass:   correctness.FinalRestartMatch,
			Detail: "reopen MergeAll equals expected",
		},
		{
			Name: checkHotReadName,
			Pass: correctness.ZeroHotReads == 0 &&
				correctness.RegressionHotReads == 0 &&
				correctness.OutOfRangeHotReads == 0,
			Detail: hotDetail,
		},
		{
			Name:   checkLatencyName,
			Pass:   latency.Pass,
			Detail: latencyDetail,
		},
		{
			Name:   checkThroughputName,
			Pass:   throughput.Pass,
			Detail: throughputDetail,
		},
		{
			Name:   checkMemoryName,
			Pass:   memory.Pass,
			Detail: memoryDetail,
		},
	}
}

func printReport(report *Report, jsonPath string) {
	c := report.Correctness
	l := report.ReadLatency
	t := report.WriteThroughput
	m := report.Memory
	fmt.Println("=== Counter Merge Acceptance ===")
	fmt.Printf("workdir: %s\n", report.Config.Dir)
	fmt.Printf("correctness: restart1=%v final_map=%v final_restart=%v\n",
		c.RestartMatchAfterSetup, c.FinalMapMatch, c.FinalRestartMatch)
	fmt.Printf("concurrency: %s compactions=%d fragments=%d\n",
		fmt.Sprintf("hot_samples=%d zero=%d regression=%d out_of_range=%d",
			c.ConcurrentHotSamples, c.ZeroHotReads, c.RegressionHotReads, c.OutOfRangeHotReads),
		c.CompactionCount, c.FragmentCount)
	fmt.Printf("read latency: n=%d median=%.3fms p95=%.3fms p99=%.3fms max=%.3fms\n",
		l.Count, l.MedianMS, l.P95MS, l.P99MS, l.MaxMS)
	fmt.Printf("write throughput: baseline=%.0f/s feature=%.0f/s ratio=%.3f (limit %.2f)\n",
		t.BaselineMedianOpsPerSec, t.FeatureMedianOpsPerSec, t.Ratio, t.MinimumRatio)
	fmt.Printf("memory: peak_rss=%.1f MB / %d MB\n", m.PeakRSSMB, m.LimitMB)
	for _, check := range report.Checks {
		status := "PASS"
		if !check.Pass {
			status = "FAIL"
		}
		fmt.Printf("[%s] %s — %s\n", status, check.Name, check.Detail)
	}
	if report.Pass {
		fmt.Println("OVERALL: PASS")
	} else {
		fmt.Println("OVERALL: FAIL")
	}
	if jsonPath != "" {
		fmt.Printf("JSON report: %s\n", jsonPath)
	}
}
