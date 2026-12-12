package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"time"
)

func childCommand(ctx context.Context, args ...string) ([]byte, error) {
	exe, err := os.Executable()
	if err != nil {
		return nil, err
	}
	cmd := exec.CommandContext(ctx, exe, args...)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	output, err := cmd.Output()
	if err != nil {
		return output, fmt.Errorf("%s: %w: %s", filepath.Base(args[0]), err, stderr.String())
	}
	return output, nil
}

func startChild(ctx context.Context, args ...string) (*exec.Cmd, *bytes.Buffer, error) {
	exe, err := os.Executable()
	if err != nil {
		return nil, nil, err
	}
	cmd := exec.CommandContext(ctx, exe, args...)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		return nil, nil, err
	}
	return cmd, &stderr, nil
}

func readJSON(path string, value any) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, value)
}

func sameFileContent(a, b string) (bool, error) {
	left, err := os.Open(a)
	if err != nil {
		return false, err
	}
	defer left.Close()
	right, err := os.Open(b)
	if err != nil {
		return false, err
	}
	defer right.Close()
	leftHash := sha256.New()
	rightHash := sha256.New()
	if _, err := io.Copy(leftHash, left); err != nil {
		return false, err
	}
	if _, err := io.Copy(rightHash, right); err != nil {
		return false, err
	}
	return bytes.Equal(leftHash.Sum(nil), rightHash.Sum(nil)), nil
}

func mibPerSecond(bytes int64, nanos int64) float64 {
	if nanos <= 0 {
		return 0
	}
	return float64(bytes) / (1024 * 1024) / (float64(nanos) / float64(time.Second))
}

func bytesPerMiB(value int64) float64 {
	return float64(value) / (1024 * 1024)
}

func check(name string, actual, limit float64, operator, unit, detail string) acceptanceCheck {
	pass := false
	switch operator {
	case "==":
		pass = actual == limit
	case "<=":
		pass = actual <= limit
	case ">=":
		pass = actual >= limit
	}
	return acceptanceCheck{
		Name: name, Pass: pass, Actual: actual, Limit: limit,
		Operator: operator, Unit: unit, Detail: detail,
	}
}
