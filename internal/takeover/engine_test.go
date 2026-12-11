package takeover

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func testTasks(n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = "task-" + pad4(i)
	}
	return out
}

func pad4(n int) string {
	const digits = "0123456789"
	return string([]byte{
		digits[(n/1000)%10],
		digits[(n/100)%10],
		digits[(n/10)%10],
		digits[n%10],
	})
}

func TestRunWorkerDrainsAndCleansStaging(t *testing.T) {
	dir := t.TempDir()
	tasks := testTasks(4)
	e, err := Open(Config{Dir: dir, Generation: 1, WorkerID: "worker-0001"})
	if err != nil {
		t.Fatal(err)
	}
	res, err := e.Run(context.Background(), tasks)
	if err != nil {
		t.Fatal(err)
	}
	if res.Committed != len(tasks) {
		t.Fatalf("committed=%d want %d", res.Committed, len(tasks))
	}
	if _, err := os.Stat(filepath.Join(dir, "staging", "gen-0001")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("staging not cleaned: %v", err)
	}
	if got := countOutputs(t, dir); got != len(tasks) {
		t.Fatalf("outputs=%d want %d", got, len(tasks))
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}

	e, err = Open(Config{Dir: dir, Generation: 2, WorkerID: "worker-0002"})
	if err != nil {
		t.Fatal(err)
	}
	res, err = e.Run(context.Background(), tasks)
	if err != nil {
		t.Fatal(err)
	}
	if res.Reused != len(tasks) || res.Committed != 0 {
		t.Fatalf("restart result committed=%d reused=%d", res.Committed, res.Reused)
	}
	if got := countOutputs(t, dir); got != len(tasks) {
		t.Fatalf("duplicate outputs after restart: %d", got)
	}
	commits, byTask, _, err := loadCommits(filepath.Join(dir, "commits.log"))
	if err != nil {
		t.Fatal(err)
	}
	if len(commits) != len(tasks) || len(byTask) != len(tasks) {
		t.Fatalf("duplicate commit records: lines=%d unique=%d", len(commits), len(byTask))
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestGenerationFenceBlocksSecondWorkerAndRestartIsIdempotent(t *testing.T) {
	dir := t.TempDir()
	e1, err := Open(Config{Dir: dir, Generation: 1, WorkerID: "worker-0001"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Open(Config{Dir: dir, Generation: 2, WorkerID: "worker-0002"}); !errors.Is(err, ErrWorkerActive) {
		t.Fatalf("second live worker err=%v want ErrWorkerActive", err)
	}
	tasks := testTasks(1)
	if _, err := e1.Run(context.Background(), tasks); err != nil {
		t.Fatal(err)
	}
	if err := e1.Close(); err != nil {
		t.Fatal(err)
	}

	e2, err := Open(Config{Dir: dir, Generation: 2, WorkerID: "worker-0002"})
	if err != nil {
		t.Fatal(err)
	}
	res, err := e2.Run(context.Background(), tasks)
	if err != nil {
		t.Fatal(err)
	}
	if res.Reused != 1 || countOutputs(t, dir) != 1 {
		t.Fatalf("restart was not idempotent: reused=%d outputs=%d", res.Reused, countOutputs(t, dir))
	}
	if err := e2.Close(); err != nil {
		t.Fatal(err)
	}

	if _, err := Open(Config{Dir: dir, Generation: 1, WorkerID: "worker-0001"}); !errors.Is(err, ErrStaleGeneration) {
		t.Fatalf("old generation err=%v want ErrStaleGeneration", err)
	}
}

func TestCommittedTaskOutputIsRepairedWithoutNewCommit(t *testing.T) {
	dir := t.TempDir()
	tasks := testTasks(2)
	e, err := Open(Config{Dir: dir, Generation: 1, WorkerID: "worker-0001"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.Run(context.Background(), tasks); err != nil {
		t.Fatal(err)
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	commits, _, _, err := loadCommits(filepath.Join(dir, "commits.log"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(dir, "outputs", commits[0].Output.Path)); err != nil {
		t.Fatal(err)
	}

	e, err = Open(Config{Dir: dir, Generation: 2, WorkerID: "worker-0002"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.Run(context.Background(), tasks); err != nil {
		t.Fatal(err)
	}
	if got := countOutputs(t, dir); got != len(tasks) {
		t.Fatalf("outputs=%d want %d", got, len(tasks))
	}
	after, _, _, err := loadCommits(filepath.Join(dir, "commits.log"))
	if err != nil {
		t.Fatal(err)
	}
	if len(after) != len(tasks) {
		t.Fatalf("repair appended a duplicate commit: %d", len(after))
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestTornCommitTailIsTruncatedBeforeAppend(t *testing.T) {
	dir := t.TempDir()
	tasks := testTasks(2)
	e, err := Open(Config{Dir: dir, Generation: 1, WorkerID: "worker-0001"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.Run(context.Background(), tasks); err != nil {
		t.Fatal(err)
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(filepath.Join(dir, "commits.log"), os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString(`{"seq":999,"output":{"task_id":"torn`); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	e, err = Open(Config{Dir: dir, Generation: 2, WorkerID: "worker-0002"})
	if err != nil {
		t.Fatal(err)
	}
	res, err := e.Run(context.Background(), testTasks(3))
	if err != nil {
		t.Fatal(err)
	}
	if res.Committed != 1 || res.Reused != 2 {
		t.Fatalf("committed=%d reused=%d", res.Committed, res.Reused)
	}
	commits, byTask, _, err := loadCommits(filepath.Join(dir, "commits.log"))
	if err != nil {
		t.Fatal(err)
	}
	if len(commits) != 3 || len(byTask) != 3 {
		t.Fatalf("commits=%d unique=%d", len(commits), len(byTask))
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
}

func countOutputs(t *testing.T, dir string) int {
	t.Helper()
	entries, err := os.ReadDir(filepath.Join(dir, "outputs"))
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, ent := range entries {
		if !ent.IsDir() {
			n++
		}
	}
	return n
}
