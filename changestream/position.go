package changestream

import "slices"

// Copying reports whether rows are still to be copied at a position.
func (p *Position) Copying() bool {
	return slices.ContainsFunc(p.GetParts(), func(part *Position_Part) bool {
		return slices.ContainsFunc(part.Ranges, func(r *Position_Range) bool { return r.Copying })
	})
}

// Forget has a table begin again, as StreamRequest.Start says, after
// codes.OutOfRange for example. It reports whether the position had the table.
// A position of a stream with a TableRequest.Match may lack it, if the table was
// found since: it begins again all the same.
func (p *Position) Forget(keyspace, table string) bool {
	found := false
	p.Parts = slices.DeleteFunc(p.Parts, func(part *Position_Part) bool {
		n := len(part.Tables)
		part.Tables = slices.DeleteFunc(part.Tables, func(t *Position_Table) bool { return t.Keyspace == keyspace && t.Table == table })
		found = found || len(part.Tables) < n
		// (Without tables, a part would be of all that are left.)
		return n > 0 && len(part.Tables) == 0
	})
	if p.MatchEpoch != 0 {
		// Were it just not there, it would be taken for a new table, whose
		// changes are read from the first.
		p.Parts = append(p.Parts, &Position_Part{Tables: []*Position_Table{{Keyspace: keyspace, Table: table}}})
	}
	return found
}
