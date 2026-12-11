package takeover

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"os"
)

func loadCommits(path string) ([]Commit, map[string]Commit, uint64, error) {
	if err := repairCommitTail(path); err != nil {
		return nil, nil, 0, err
	}
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, map[string]Commit{}, 0, nil
	}
	if err != nil {
		return nil, nil, 0, err
	}
	defer f.Close()

	var (
		all    []Commit
		byTask = make(map[string]Commit)
		maxSeq uint64
	)
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 64<<10), 4<<20)
	line := 0
	for scanner.Scan() {
		line++
		raw := scanner.Bytes()
		var c Commit
		if err := json.Unmarshal(raw, &c); err != nil {
			// A crash can leave one partial final line. Everything before it
			// is still a valid durable prefix.
			info, statErr := f.Stat()
			if statErr == nil && info.Size() > 0 {
				if data, readErr := os.ReadFile(path); readErr == nil &&
					len(data) > 0 && data[len(data)-1] != '\n' {
					break
				}
			}
			return nil, nil, 0, err
		}
		if c.Output.TaskID == "" || c.Output.OutputID == "" {
			return nil, nil, 0, errors.New("takeover: invalid commit record")
		}
		if _, exists := byTask[c.Output.TaskID]; !exists {
			byTask[c.Output.TaskID] = c
		}
		all = append(all, c)
		if c.Seq > maxSeq {
			maxSeq = c.Seq
		}
	}
	if err := scanner.Err(); err != nil {
		return nil, nil, 0, err
	}
	return all, byTask, maxSeq, nil
}

// repairCommitTail makes O_APPEND safe after a mid-record SIGKILL. A complete
// JSON record without its newline gets the newline restored; a torn record is
// truncated at the previous newline.
func repairCommitTail(path string) error {
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) || len(data) == 0 {
		return nil
	}
	if err != nil {
		return err
	}
	if data[len(data)-1] == '\n' {
		return nil
	}
	cut := bytes.LastIndexByte(data, '\n') + 1
	tail := data[cut:]
	var c Commit
	if json.Unmarshal(tail, &c) == nil && c.Output.TaskID != "" {
		f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o600)
		if err != nil {
			return err
		}
		if _, err = f.Write([]byte{'\n'}); err == nil {
			err = f.Sync()
		}
		if closeErr := f.Close(); err == nil {
			err = closeErr
		}
		return err
	}
	f, err := os.OpenFile(path, os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	if err = f.Truncate(int64(cut)); err == nil {
		err = f.Sync()
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	return err
}

func appendCommit(f *os.File, c Commit) error {
	data, err := json.Marshal(c)
	if err != nil {
		return err
	}
	data = append(data, '\n')
	if _, err = f.Write(data); err != nil {
		return err
	}
	return nil
}
