package tailreplica

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func testTransaction(txnID uint64, startLSN uint64, records int, payloadBytes int) []byte {
	buf := make([]byte, 0, (records+2)*FrameHeaderSize+records*payloadBytes)
	payload := make([]byte, payloadBytes)
	fillPayload(payload, txnID, 1)
	var err error
	buf, err = appendFrame(buf, FrameHeader{Type: FrameBegin, LSN: startLSN, TxnID: txnID}, nil)
	if err != nil {
		panic(err)
	}
	lsn := startLSN + 1
	for i := 1; i <= records; i++ {
		buf, err = appendFrame(buf, FrameHeader{
			Type: FrameData, LSN: lsn, TxnID: txnID, RecordIndex: uint32(i),
			PayloadLength: uint32(len(payload)),
		}, payload)
		if err != nil {
			panic(err)
		}
		lsn++
	}
	buf, err = appendFrame(buf, FrameHeader{
		Type: FrameCommit, LSN: lsn, TxnID: txnID, RecordIndex: uint32(records + 1),
		CommitUnixNano: time.Now().UnixNano(),
	}, nil)
	if err != nil {
		panic(err)
	}
	return buf
}

func TestFrameRoundTrip(t *testing.T) {
	txn := testTransaction(7, 1, 2, 32)
	prefix, err := ReadPrefixBytes(txn)
	if err != nil {
		t.Fatal(err)
	}
	if prefix.Stats.Transactions != 1 || prefix.Stats.Frames != 4 || prefix.Stats.LastLSN != 4 {
		t.Fatalf("unexpected stats: %+v", prefix.Stats)
	}
	if prefix.Transactions[0].TxnID != 7 || prefix.Transactions[0].Records != 2 {
		t.Fatalf("unexpected transaction: %+v", prefix.Transactions[0])
	}
}

func TestFrameTruncationAndCorruption(t *testing.T) {
	txn := testTransaction(1, 1, 2, 32)
	half := txn[:FrameHeaderSize+10]
	prefix, err := ReadPrefixBytes(half)
	if err != nil {
		t.Fatalf("partial tail should be retryable: %v", err)
	}
	if prefix.Stats.Transactions != 0 || prefix.Stats.PartialTxnBytes == 0 {
		t.Fatalf("partial txn became visible: %+v", prefix.Stats)
	}
	corrupt := append([]byte(nil), txn...)
	corrupt[FrameHeaderSize+5] ^= 0xff
	if _, err := ReadPrefixBytes(corrupt); !errors.Is(err, ErrCorruptFrame) {
		t.Fatalf("want corrupt frame, got %v", err)
	}
}

func TestReadPrefixHidesUncommittedTransaction(t *testing.T) {
	complete := testTransaction(1, 1, 2, 16)
	uncommitted := testTransaction(2, 5, 2, 16)
	uncommitted = uncommitted[:len(uncommitted)-FrameHeaderSize]
	data := append(complete, uncommitted...)
	prefix, err := ReadPrefixBytes(data)
	if err != nil {
		t.Fatal(err)
	}
	if len(prefix.Transactions) != 1 || prefix.Stats.LastLSN != 4 {
		t.Fatalf("uncommitted transaction leaked: %+v", prefix.Stats)
	}
	if prefix.Stats.CommittedOffset != int64(len(complete)) {
		t.Fatalf("committed offset=%d want=%d", prefix.Stats.CommittedOffset, len(complete))
	}
}

func TestConcurrentFollowExactLSNPrefix(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	file, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	const count = 40
	go func() {
		for i := 1; i <= count; i++ {
			txn := testTransaction(uint64(i), uint64((i-1)*4+1), 2, 32)
			if _, err := file.Write(txn); err != nil {
				return
			}
			time.Sleep(time.Millisecond)
		}
	}()
	stats, err := Follow(path, 0, ScanExpectation{}, FollowOptions{
		Interval:    time.Millisecond,
		IdleTimeout: 200 * time.Millisecond,
		StopAfter:   count,
	}, nil, func(Followed) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	if stats.Transactions != count || stats.LastLSN != count*4 {
		t.Fatalf("follow missed prefix: %+v", stats)
	}
}

func TestReplicaIdempotentBatchAndRestart(t *testing.T) {
	dir := t.TempDir()
	source := filepath.Join(dir, "primary", "wal.log")
	summary, err := WriteTransactions(WriteOptions{
		Dir: filepath.Dir(source), Transactions: 25, Records: 2, PayloadBytes: 32,
	})
	if err != nil {
		t.Fatal(err)
	}
	replicaDir := filepath.Join(dir, "replica")
	replica, err := OpenReplica(replicaDir, source)
	if err != nil {
		t.Fatal(err)
	}
	result, err := replica.Apply(ReplicaOptions{BatchBytes: 4096})
	if err != nil {
		t.Fatal(err)
	}
	if result.Metrics.AppliedTransactions != 25 || result.Checkpoint.AppliedLSN != summary.LastCommitLSN {
		t.Fatalf("unexpected replica result: %+v", result)
	}
	if err := replica.Close(); err != nil {
		t.Fatal(err)
	}
	matches, err := sameFileContent(source, filepath.Join(replicaDir, "replica.log"))
	if err != nil || !matches {
		t.Fatalf("replica mismatch: matches=%t err=%v", matches, err)
	}
	replica, err = OpenReplica(replicaDir, source)
	if err != nil {
		t.Fatal(err)
	}
	defer replica.Close()
	result, err = replica.Apply(ReplicaOptions{BatchBytes: 4096})
	if err != nil {
		t.Fatal(err)
	}
	if result.Metrics.AppliedTransactions != 0 || result.Metrics.DuplicateLSN != 0 {
		t.Fatalf("restart replayed committed bytes: %+v", result.Metrics)
	}
}

func TestWriterAppendsWithContinuousLSN(t *testing.T) {
	dir := t.TempDir()
	first, err := WriteTransactions(WriteOptions{
		Dir: dir, Transactions: 5, Records: 2, PayloadBytes: 16,
	})
	if err != nil {
		t.Fatal(err)
	}
	second, err := WriteTransactions(WriteOptions{
		Dir: dir, Transactions: 3, Records: 2, PayloadBytes: 16,
	})
	if err != nil {
		t.Fatal(err)
	}
	if second.LastCommitLSN != first.LastCommitLSN+3*4 || second.LastTxnID != 8 {
		t.Fatalf("append did not continue sequence: first=%+v second=%+v", first, second)
	}
	prefix, err := ReadPrefix(filepath.Join(dir, "wal.log"))
	if err != nil {
		t.Fatal(err)
	}
	if prefix.Stats.Transactions != 8 || prefix.Stats.LastLSN != 32 || prefix.Stats.LastTxnID != 8 {
		t.Fatalf("unexpected appended prefix: %+v", prefix.Stats)
	}
}

func sameFileContent(a, b string) (bool, error) {
	left, err := os.ReadFile(a)
	if err != nil {
		return false, err
	}
	right, err := os.ReadFile(b)
	if err != nil {
		return false, err
	}
	return bytes.Equal(left, right), nil
}
