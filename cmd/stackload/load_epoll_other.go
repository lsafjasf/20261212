//go:build !linux

package main

func runEpollLoad(LoadConfig) ([]Outcome, []string, bool) {
	return nil, nil, false
}
