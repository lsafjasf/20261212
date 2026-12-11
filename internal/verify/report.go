package verify

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

func recoveryStats(values []float64) (float64, float64) {
	if len(values) == 0 {
		return 0, 0
	}
	sorted := append([]float64(nil), values...)
	sort.Float64s(sorted)
	max := sorted[len(sorted)-1]
	idx := int(math.Ceil(0.95*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	return rounded(max), rounded(sorted[idx])
}

func evaluate(rep *Report, cfg Config, chaos phaseMetrics) {
	add := func(format string, args ...any) {
		rep.Failures = append(rep.Failures, fmt.Sprintf(format, args...))
	}
	if rep.Kills != cfg.Kills {
		add("observed %d forced kills, want %d", rep.Kills, cfg.Kills)
	}
	if rep.DuplicateValidOutputs != 0 {
		add("duplicate valid outputs: %d", rep.DuplicateValidOutputs)
	}
	if rep.OrphanOutputs != 0 {
		add("orphan outputs: %d", rep.OrphanOutputs)
	}
	if rep.CorruptOutputs != 0 {
		add("corrupt outputs: %d", rep.CorruptOutputs)
	}
	if rep.MissingOutputs != 0 {
		add("missing outputs: %d", rep.MissingOutputs)
	}
	if rep.RecoveryMaxMS > float64(cfg.RecoveryLimit)/float64(1e6) {
		add("max recovery %.3f ms exceeds limit %s", rep.RecoveryMaxMS, cfg.RecoveryLimit)
	}
	if rep.DrainRatio < cfg.DrainRatioMin {
		add("backlog drain ratio %.3f below %.3f", rep.DrainRatio, cfg.DrainRatioMin)
	}
	if rep.WriteRatio < cfg.WriteRatioMin {
		add("write throughput ratio %.3f below %.3f", rep.WriteRatio, cfg.WriteRatioMin)
	}
	if rep.AckedLost != 0 {
		add("acknowledged writes lost: %d", rep.AckedLost)
	}
	if rep.RecoveredSeq < rep.LastAckedSeq {
		add("recovered sequence %d below last ack %d", rep.RecoveredSeq, rep.LastAckedSeq)
	}
	if rep.TasksCompleted != cfg.ChaosTasks {
		add("completed %d takeover tasks, want %d", rep.TasksCompleted, cfg.ChaosTasks)
	}
	if rep.BacklogRemaining != 0 {
		add("backlog remaining: %d", rep.BacklogRemaining)
	}
	if chaos.Completed != cfg.ChaosTasks && rep.TasksCompleted != cfg.ChaosTasks {
		add("takeover backlog did not drain")
	}
}

// WriteArtifacts emits the machine-readable JSON and human-readable report.
func WriteArtifacts(rep Report, jsonPath, markdownPath string) error {
	if err := os.MkdirAll(filepath.Dir(jsonPath), 0o700); err != nil {
		return err
	}
	data, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	if err := os.WriteFile(jsonPath, data, 0o600); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(markdownPath), 0o700); err != nil {
		return err
	}
	return os.WriteFile(markdownPath, []byte(markdown(rep)), 0o600)
}

func markdown(rep Report) string {
	status := "PASS"
	if !rep.Passed {
		status = "FAIL"
	}
	var b strings.Builder
	fmt.Fprintf(&b, "# LSM 工作代际接管验收报告\n\n")
	fmt.Fprintf(&b, "结论：**%s**\n\n", status)
	fmt.Fprintf(&b, "命令：`%s`\n\n", rep.Command)
	fmt.Fprintf(&b, "| 指标 | 实测 | 门禁 |\n| --- | ---: | ---: |\n")
	fmt.Fprintf(&b, "| 连续 `SIGKILL` 次数 | %d | %d |\n", rep.Kills, rep.Config.Kills)
	fmt.Fprintf(&b, "| 重复有效产物 | %d | 0 |\n", rep.DuplicateValidOutputs)
	fmt.Fprintf(&b, "| 孤儿 / 损坏 / 缺失产物 | %d / %d / %d | 0 / 0 / 0 |\n",
		rep.OrphanOutputs, rep.CorruptOutputs, rep.MissingOutputs)
	fmt.Fprintf(&b, "| 最大恢复时间 | %.3f ms | <= %s |\n",
		rep.RecoveryMaxMS, timeLimit(rep.Config.RecoveryLimit))
	fmt.Fprintf(&b, "| 恢复 P95 | %.3f ms | - |\n", rep.RecoveryP95MS)
	fmt.Fprintf(&b, "| 积压下降速度（接管 / 正常） | %.2f / %.2f tasks/s | - |\n",
		rep.TakeoverDrainPerSec, rep.BaselineDrainPerSec)
	fmt.Fprintf(&b, "| 积压下降比例 | %.3f | >= %.3f |\n",
		rep.DrainRatio, rep.Config.DrainRatioMin)
	fmt.Fprintf(&b, "| 写吞吐（接管 / 基线） | %.2f / %.2f writes/s | - |\n",
		rep.TakeoverWritePerSec, rep.BaselineWritePerSec)
	fmt.Fprintf(&b, "| 写吞吐比例 | %.3f | >= %.3f |\n",
		rep.WriteRatio, rep.Config.WriteRatioMin)
	fmt.Fprintf(&b, "| 已确认写 | %d | 全部可恢复 |\n", rep.AckedWrites)
	fmt.Fprintf(&b, "| 丢失的确认写 | %d | 0 |\n", rep.AckedLost)
	fmt.Fprintf(&b, "| 恢复序号 / 最后确认序号 | %d / %d | 相等或覆盖 |\n",
		rep.RecoveredSeq, rep.LastAckedSeq)
	fmt.Fprintf(&b, "| 接管任务完成 / 剩余积压 | %d / %d | %d / 0 |\n",
		rep.TasksCompleted, rep.BacklogRemaining, rep.Config.ChaosTasks)
	fmt.Fprintf(&b, "| 总耗时 | %s | - |\n\n", rep.Elapsed)
	if len(rep.Failures) > 0 {
		fmt.Fprintf(&b, "## 失败项\n\n")
		for _, failure := range rep.Failures {
			fmt.Fprintf(&b, "- %s\n", failure)
		}
		b.WriteString("\n")
	}
	fmt.Fprintf(&b, "完整机器可读报告见 `%s`。\n", rep.Config.JSONOut)
	return b.String()
}

func timeLimit(ns int64) string {
	d := timeDuration(ns)
	if d == "0s" {
		return "20s"
	}
	return d
}

func timeDuration(ns int64) string {
	if ns <= 0 {
		return "0s"
	}
	if ns%int64(1e9) == 0 {
		return fmt.Sprintf("%ds", ns/int64(1e9))
	}
	return fmt.Sprintf("%dns", ns)
}
