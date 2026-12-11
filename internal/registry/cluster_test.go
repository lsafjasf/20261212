package registry

import (
	"sync"
	"testing"
)

func TestAppendIdempotentByOpID(t *testing.T) {
	c := NewCluster("c", nil, nil)
	row := Row{ID: 1, Topic: 7, Revision: 1, Active: true}
	lsn1, err := c.Append(100, OpRegister, row)
	if err != nil || lsn1 != 0 {
		t.Fatalf("first append lsn=%d err=%v", lsn1, err)
	}
	lsn2, err := c.Append(100, OpRegister, row)
	if err != nil || lsn2 != lsn1 {
		t.Fatalf("retry must return original lsn: %d vs %d", lsn2, lsn1)
	}
	if c.TableSize() != 1 {
		t.Fatalf("table size = %d, want 1", c.TableSize())
	}
	st := c.Stats()
	if st.AppendsCommitted != 1 || st.AppendDuplicates != 1 || st.AppendAttempts != 2 {
		t.Fatalf("unexpected stats: %+v", st)
	}
}

func TestStaleRevisionRejected(t *testing.T) {
	c := NewCluster("c", nil, nil)
	_, _ = c.Append(1, OpRegister, Row{ID: 9, Revision: 5, Active: true})
	_, _ = c.Append(2, OpRegister, Row{ID: 9, Revision: 3, Active: true})
	row, _ := c.RowAt(9)
	if row.Revision != 5 {
		t.Fatalf("stale revision applied: %+v", row)
	}
}

func TestRevokeAndReRegister(t *testing.T) {
	c := NewCluster("c", nil, nil)
	_, _ = c.Append(1, OpRegister, Row{ID: 4, Revision: 1, Active: true})
	_, _ = c.Append(2, OpRevoke, Row{ID: 4, Revision: 2})
	if cs := c.Checksum(); cs.Count != 0 {
		t.Fatalf("revoked row still active: %+v", cs)
	}
	_, _ = c.Append(3, OpRegister, Row{ID: 4, Revision: 3, Active: true})
	if cs := c.Checksum(); cs.Count != 1 {
		t.Fatalf("re-register failed: %+v", cs)
	}
}

func TestFenceRejectsAppends(t *testing.T) {
	c := NewCluster("c", nil, nil)
	c.Fence()
	if _, err := c.Append(1, OpRegister, Row{ID: 1}); err != ErrFenced {
		t.Fatalf("want ErrFenced, got %v", err)
	}
	if st := c.Stats(); st.AppendAttempts != 0 {
		t.Fatalf("fenced append must not count as attempt: %+v", st)
	}
}

func TestChecksumOrderIndependent(t *testing.T) {
	a := NewCluster("a", nil, nil)
	b := NewCluster("b", nil, nil)
	rows := []Row{
		{ID: 1, Topic: 1, Revision: 1, Active: true},
		{ID: 2, Topic: 2, Revision: 1, Active: true},
		{ID: 3, Topic: 3, Revision: 1, Active: true},
	}
	for _, r := range rows {
		_, _ = a.Append(r.ID, OpRegister, r)
	}
	for i := len(rows) - 1; i >= 0; i-- {
		_, _ = b.Append(rows[i].ID, OpRegister, rows[i])
	}
	if a.Checksum() != b.Checksum() {
		t.Fatalf("checksum depends on insertion order: %+v vs %+v", a.Checksum(), b.Checksum())
	}
}

func TestConcurrentAppendsNoRace(t *testing.T) {
	c := NewCluster("c", nil, nil)
	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(base int) {
			defer wg.Done()
			for i := 0; i < 500; i++ {
				opID := uint64(base*500 + i + 1)
				row := Row{ID: opID, Revision: 1, Active: true}
				_, _ = c.Append(opID, OpRegister, row)
				_, _ = c.Append(opID, OpRegister, row)
			}
		}(w)
	}
	wg.Wait()
	if c.TableSize() != 4000 {
		t.Fatalf("table size = %d, want 4000", c.TableSize())
	}
}
