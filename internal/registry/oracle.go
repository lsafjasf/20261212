package registry

// SubOp is one logical client operation: register or revoke a subscription.
type SubOp struct {
	OpID uint64
	Kind OpKind
	Row  Row
}

// Oracle is an independent single-threaded reference model. Applying the same
// logical operation stream must reproduce the target cluster's final table.
type Oracle struct {
	table map[uint64]Row
}

func NewOracle() *Oracle {
	return &Oracle{table: make(map[uint64]Row)}
}

// Seed loads the pre-migration baseline table.
func (o *Oracle) Seed(row Row) {
	o.table[row.ID] = row
}

// Apply evaluates one operation under the same revision/active rules.
func (o *Oracle) Apply(op SubOp) {
	cur, exists := o.table[op.Row.ID]
	if exists && cur.Revision > op.Row.Revision {
		return
	}
	row := op.Row
	if op.Kind == OpRevoke {
		row.Active = false
	} else {
		row.Active = true
	}
	o.table[op.Row.ID] = row
}

// Checksum mirrors Cluster.Checksum over the oracle's expected state.
func (o *Oracle) Checksum() Checksum {
	var sum Checksum
	for _, row := range o.table {
		if !row.Active {
			continue
		}
		sum.Count++
		sum.Hash += rowHash(row)
	}
	return sum
}

// Count returns the full materialized row count including revoked rows.
func (o *Oracle) Count() int { return len(o.table) }
