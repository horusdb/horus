// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

package changestream

import "slices"

// Copying reports whether rows are still to be copied at a position.
func (p *Position) Copying() bool {
	return slices.ContainsFunc(p.GetParts(), func(part *Position_Part) bool {
		return slices.ContainsFunc(part.Ranges, func(r *Position_Range) bool { return r.Copying })
	})
}

// Forget has a table begin again, as StreamRequest.Start says, after
// codes.OutOfRange for example. It reports whether the position had the table,
// by name or in a part without tables, which is of all that have none. A
// position of a stream with a TableRequest.Match may lack it, if the table was
// found since: it begins again all the same.
func (p *Position) Forget(keyspace, table string) bool {
	found, forgotten, rest := false, false, false
	p.Parts = slices.DeleteFunc(p.Parts, func(part *Position_Part) bool {
		n := len(part.Tables)
		if n == 0 {
			rest = true
			return false // (of the tables that are left)
		}
		part.Tables = slices.DeleteFunc(part.Tables, func(t *Position_Table) bool { return t.Keyspace == keyspace && t.Table == table })
		if len(part.Tables) < n && len(part.Ranges) > 0 {
			found = true
		} else if len(part.Tables) < n {
			forgotten = true
		}
		return len(part.Tables) == 0
	})
	if p.MatchEpoch != 0 || rest {
		// Were it just not there, it would be taken for a new table, whose
		// changes are read from the first, or begin where the rest does.
		p.Parts = append(p.Parts, &Position_Part{Tables: []*Position_Table{{Keyspace: keyspace, Table: table}}})
	}
	return found || rest && !forgotten
}
