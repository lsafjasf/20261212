package tailreplica

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

func BenchmarkFrameScan(b *testing.B) {
	dir := b.TempDir()
	if _, err := WriteTransactions(WriteOptions{
		Dir: dir, Transactions: 50000, Records: 4, PayloadBytes: 256,
	}); err != nil {
		b.Fatal(err)
	}
	path := filepath.Join(dir, "wal.log")
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, err := MeasurePrefixScan(path); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkReplicateCold(b *testing.B) {
	dir := b.TempDir()
	source := filepath.Join(dir, "primary", "wal.log")
	if _, err := WriteTransactions(WriteOptions{
		Dir: filepath.Dir(source), Transactions: 50000, Records: 4, PayloadBytes: 256,
	}); err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		replicaDir := filepath.Join(dir, "replica", fmt.Sprint(i))
		_ = os.RemoveAll(replicaDir)
		replica, err := OpenReplica(replicaDir, source)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := replica.Apply(ReplicaOptions{}); err != nil {
			b.Fatal(err)
		}
		if err := replica.Close(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkCopyIO(b *testing.B) {
	benchmarkCopy(b, func(dst, src *os.File, count int64) error {
		_, err := io.CopyN(dst, src, count)
		return err
	})
}

func BenchmarkCopySendfile(b *testing.B) {
	benchmarkCopy(b, func(dst, src *os.File, count int64) error {
		offset := int64(0)
		for count > 0 {
			n, err := syscall.Sendfile(int(dst.Fd()), int(src.Fd()), &offset, int(count))
			if err != nil {
				return err
			}
			if n == 0 {
				return io.ErrUnexpectedEOF
			}
			count -= int64(n)
		}
		return nil
	})
}

func BenchmarkCopyReadWrite(b *testing.B) {
	benchmarkCopy(b, func(dst, src *os.File, count int64) error {
		buffer := make([]byte, 1<<20)
		remaining := count
		for remaining > 0 {
			chunk := int64(len(buffer))
			if remaining < chunk {
				chunk = remaining
			}
			n, err := io.ReadFull(src, buffer[:chunk])
			if err != nil {
				return err
			}
			if err := writeAll(dst, buffer[:n]); err != nil {
				return err
			}
			remaining -= int64(n)
		}
		return nil
	})
}

func benchmarkCopy(b *testing.B, copyFn func(*os.File, *os.File, int64) error) {
	dir := b.TempDir()
	sourcePath := filepath.Join(dir, "source")
	if _, err := WriteTransactions(WriteOptions{
		Dir: filepath.Dir(sourcePath), Transactions: 50000, Records: 4, PayloadBytes: 256,
	}); err != nil {
		b.Fatal(err)
	}
	source, err := os.Open(filepath.Join(filepath.Dir(sourcePath), "wal.log"))
	if err != nil {
		b.Fatal(err)
	}
	defer source.Close()
	info, err := source.Stat()
	if err != nil {
		b.Fatal(err)
	}
	dst, err := os.Create(filepath.Join(dir, "dst"))
	if err != nil {
		b.Fatal(err)
	}
	defer dst.Close()
	b.SetBytes(info.Size())
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		dst.Truncate(0)
		dst.Seek(0, io.SeekStart)
		source.Seek(0, io.SeekStart)
		if err := copyFn(dst, source, info.Size()); err != nil {
			b.Fatal(err)
		}
	}
}
