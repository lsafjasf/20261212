package fdguard

import (
	"io"
	"os"
	"sync"
)

// Lease owns one successfully opened file descriptor. The governor never
// closes or evicts a lease; only the caller that received it may Close it.
type Lease struct {
	governor *Governor
	file     *os.File
	once     sync.Once
	closeErr error
}

func (l *Lease) Read(p []byte) (int, error) {
	return l.file.Read(p)
}

func (l *Lease) ReadAt(p []byte, off int64) (int, error) {
	return l.file.ReadAt(p, off)
}

func (l *Lease) ReadFrom(r io.Reader) (int64, error) {
	return l.file.ReadFrom(r)
}

func (l *Lease) Seek(offset int64, whence int) (int64, error) {
	return l.file.Seek(offset, whence)
}

func (l *Lease) Stat() (os.FileInfo, error) {
	return l.file.Stat()
}

func (l *Lease) Name() string {
	return l.file.Name()
}

func (l *Lease) FD() uintptr {
	return l.file.Fd()
}

func (l *Lease) Close() error {
	l.once.Do(func() {
		l.closeErr = l.file.Close()
		l.governor.releaseHandle()
	})
	return l.closeErr
}
