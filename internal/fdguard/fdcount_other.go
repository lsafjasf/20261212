//go:build !linux

package fdguard

import "errors"

func countProcessFDs() (int, error) {
	return 0, errors.New("process file descriptor counting requires /proc")
}
