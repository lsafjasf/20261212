package verify

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"lsmtakeover/internal/takeover"
)

type inspection struct {
	Expected             int
	Completed            int
	Backlog              int
	Duplicates           int
	Orphans              int
	Corrupt              int
	Missing              int
	CommitRecords        int
	DuplicateCommitLines int
	StagingLeftovers     int
	ValidOutputs         int
	Failures             []string
}

func inspectRun(dir string, tasks []string) (inspection, error) {
	ins := inspection{Expected: len(tasks)}
	expected := make(map[string]bool, len(tasks))
	for _, task := range tasks {
		expected[task] = true
	}

	commits, err := readCommitLines(filepath.Join(dir, "commits.log"))
	if err != nil {
		return ins, err
	}
	ins.CommitRecords = len(commits)
	byTask := make(map[string]takeover.Commit)
	for _, c := range commits {
		task := c.Output.TaskID
		if _, exists := byTask[task]; exists {
			ins.DuplicateCommitLines++
			continue
		}
		byTask[task] = c
		wantName := takeover.OutputName(task, c.Output.OutputID)
		if !expected[task] || c.Output.Path != wantName || c.Output.SHA256 != c.Output.OutputID {
			ins.Corrupt++
			ins.Failures = append(ins.Failures, "invalid commit for "+task)
		}
	}
	ins.Completed = len(byTask)
	ins.Backlog = len(tasks) - ins.Completed
	if ins.Backlog < 0 {
		ins.Backlog = 0
	}

	counts := make(map[string]int)
	outputDir := filepath.Join(dir, "outputs")
	entries, err := os.ReadDir(outputDir)
	if err != nil {
		return ins, err
	}
	for _, ent := range entries {
		if ent.IsDir() {
			continue
		}
		task, digest, err := takeover.ParseOutputName(ent.Name())
		if err != nil {
			ins.Corrupt++
			continue
		}
		data, err := os.ReadFile(filepath.Join(outputDir, ent.Name()))
		if err != nil {
			ins.Corrupt++
			continue
		}
		gotTask, err := takeover.DecodeTaskTable(data)
		if err != nil || gotTask != task {
			ins.Corrupt++
			continue
		}
		sum := sha256.Sum256(data)
		if hex.EncodeToString(sum[:]) != digest {
			ins.Corrupt++
			continue
		}
		counts[task]++
		ins.ValidOutputs++
		if !expected[task] {
			ins.Orphans++
			continue
		}
		if _, committed := byTask[task]; !committed {
			ins.Orphans++
		}
	}
	for task, count := range counts {
		if count > 1 {
			ins.Duplicates += count - 1
			ins.Failures = append(ins.Failures, fmt.Sprintf("%s has %d outputs", task, count))
		}
	}
	for _, task := range tasks {
		if counts[task] == 0 {
			ins.Missing++
			continue
		}
		if _, ok := byTask[task]; !ok {
			ins.Missing++
		}
	}
	if ins.DuplicateCommitLines > 0 {
		ins.Duplicates += ins.DuplicateCommitLines
		ins.Failures = append(ins.Failures,
			fmt.Sprintf("%d duplicate commit lines", ins.DuplicateCommitLines))
	}

	staging := filepath.Join(dir, "staging")
	_ = filepath.WalkDir(staging, func(path string, ent os.DirEntry, err error) error {
		if err != nil || ent.IsDir() {
			return nil
		}
		ins.StagingLeftovers++
		return nil
	})
	if ins.StagingLeftovers > 0 {
		ins.Failures = append(ins.Failures,
			fmt.Sprintf("%d files left in staging", ins.StagingLeftovers))
	}
	return ins, nil
}

func readCommitLines(path string) ([]takeover.Commit, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	lines := strings.Split(string(data), "\n")
	out := make([]takeover.Commit, 0, len(lines))
	for i, line := range lines {
		if line == "" {
			continue
		}
		var c takeover.Commit
		if err := json.Unmarshal([]byte(line), &c); err != nil {
			if i == len(lines)-1 {
				break
			}
			return nil, fmt.Errorf("commits.log line %d: %w", i+1, err)
		}
		out = append(out, c)
	}
	return out, nil
}
