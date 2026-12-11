package verify

import (
	"fmt"
	"os"
	"path/filepath"
)

func makeTasks(prefix string, n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("%s-%06d", prefix, i)
	}
	return out
}

func writeTaskFile(path string, tasks []string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	for _, task := range tasks {
		if _, err := fmt.Fprintln(f, task); err != nil {
			f.Close()
			return err
		}
	}
	return f.Close()
}

func prepareRunDir(dir string) error {
	if err := os.RemoveAll(dir); err != nil {
		return err
	}
	for _, sub := range []string{"outputs", "staging", "workers"} {
		if err := os.MkdirAll(filepath.Join(dir, sub), 0o700); err != nil {
			return err
		}
	}
	return nil
}
