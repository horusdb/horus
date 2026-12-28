// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

package db

import (
	"errors"
	"fmt"
	"regexp"
	"slices"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/horusdb/horus/internal/cql"
	"github.com/horusdb/horus/internal/types"
)

// What a stream has of its tables: the columns and rows that a CQL SELECT
// names (TableRequest.select), and the tables a regular expression finds
// (TableRequest.match).

// parseStreamSelect reads which columns and rows of a table to stream.
func parseStreamSelect(query string) (*streamTable, error) {
	st, err := cql.Parse(query)
	if err != nil {
		return nil, err
	}
	sel, ok := st.Statement.(*cql.Select)
	if !ok {
		return nil, errors.New("not a SELECT")
	}
	if sel.Keyspace == "" {
		return nil, errors.New("the table needs its keyspace: SELECT ... FROM keyspace.table")
	}
	if sel.Distinct || sel.JSON || len(sel.GroupBy) > 0 || len(sel.OrderBy) > 0 || sel.PerPartitionLimit != nil || sel.Limit != nil {
		return nil, errors.New("a stream selects columns and rows only: SELECT columns FROM keyspace.table WHERE conditions")
	}
	if len(st.Markers) > 0 {
		return nil, errors.New("a stream has no values to bind: write them in the statement")
	}
	t := &streamTable{cdcTokenTable: cdcTokenTable{keyspace: sel.Keyspace, name: sel.Table}, where: sel.Where}
	for _, x := range sel.Selectors {
		c, ok := x.Expr.(*cql.ColumnSel)
		if !ok || x.Alias != "" {
			return nil, errors.New("a stream selects columns only, without functions or aliases")
		}
		t.columns = append(t.columns, c.Name)
	}
	return t, nil
}

// rowFilter is a stream's WHERE on a definition of its table.
type rowFilter struct {
	filters []filter
	// none: it has a column that this definition lacks, which is null in
	// every row.
	none bool
	e    *execCtx
}

// filterOf returns the table's WHERE, nil if it has none.
func (t *streamTable) filterOf(d *DB, def *Table) (*rowFilter, error) {
	if len(t.where) == 0 {
		return nil, nil
	}
	if t.filterDef == def {
		return t.filter, nil
	}
	f, err := newRowFilter(d, def, t.where)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "table %s: %v", tableName(t.keyspace, t.name), err)
	}
	t.filter, t.filterDef = f, def
	return f, nil
}

func newRowFilter(d *DB, def *Table, where []cql.Relation) (*rowFilter, error) {
	now := d.opts.Now()
	w := &rowFilter{e: &execCtx{d: d, now: now, nowSec: now.Unix()}}
	vs := newVars(nil)
	for _, r := range where {
		if r.Token || r.Multi {
			return nil, fmt.Errorf("a stream's WHERE has conditions on single columns only (StreamRequest.ranges selects tokens): %s", relationString(r))
		}
		c := def.Column(r.Columns[0])
		if c == nil {
			w.none = true
			continue
		}
		if c.Kind == Static {
			return nil, fmt.Errorf("a stream's WHERE cannot use the static column %s: the changes of a row do not have it", c.Name)
		}
		f := filter{col: c, op: r.Op}
		var err error
		switch {
		case r.MapKey != nil:
			if c.Type.Kind != types.Map || r.Op != "=" {
				return nil, fmt.Errorf("unsupported condition: %s", relationString(r))
			}
			f.op = "ENTRY="
			if f.key, err = vs.prepareTerm(r.MapKey, "key("+c.Name+")", c.Type.Elems[0]); err == nil {
				f.t, err = vs.prepareTerm(r.Value, "value("+c.Name+")", c.Type.Elems[1])
			}
		case r.Op == "=" || r.Op == "IN":
			f.in, err = prepareValues(vs, c, r)
		case slices.Contains([]string{"<", "<=", ">", ">=", "!="}, r.Op):
			f.t, err = vs.prepareTerm(r.Value, c.Name, c.Type)
		case (r.Op == "CONTAINS" || r.Op == "CONTAINS KEY") && c.Type.IsCollection() && (r.Op == "CONTAINS" || c.Type.Kind == types.Map):
			et := c.Type.Elems[0]
			if c.Type.Kind == types.Map && r.Op == "CONTAINS" {
				et = c.Type.Elems[1]
			}
			f.t, err = vs.prepareTerm(r.Value, c.Name, et)
		default:
			return nil, fmt.Errorf("unsupported condition: %s", relationString(r))
		}
		if err != nil {
			return nil, err
		}
		// Values that do not do, such as null, are refused now.
		if f.key != nil {
			if _, st, err := f.key.bind(w.e); err != nil || st != vSet {
				return nil, fmt.Errorf("unsupported map key: %s", relationString(r))
			}
		}
		none := &rowData{pk: make([][]byte, len(def.PartitionKey)), ck: make([][]byte, len(def.Clustering))}
		if _, err := f.matches(w.e, none); err != nil {
			return nil, err
		}
		w.filters = append(w.filters, f)
	}
	if vs.nondet {
		return nil, errors.New("a stream's WHERE cannot use a function whose value changes")
	}
	return w, nil
}

// has reports whether WHERE selects a row; of a static row, whether it may
// select one of its partition; if only its key is known, whether it may
// select it.
func (w *rowFilter) has(r *rowData, static, keyOnly bool) (bool, error) {
	if w == nil {
		return true, nil
	}
	if w.none && !static {
		return false, nil
	}
	for _, f := range w.filters {
		if static && f.col.Kind != PartitionKey || keyOnly && f.col.Kind != PartitionKey && f.col.Kind != Clustering {
			continue
		}
		if ok, err := f.matches(w.e, r); err != nil || !ok {
			return false, err
		}
	}
	return true, nil
}

// checkWhere refuses conditions on columns that neither the definition the
// stream reads nor the table's last one has.
func (t *streamTable) checkWhere(d *DB, sc *Schema, def *Table) error {
	if len(t.where) == 0 {
		return nil
	}
	last, _ := sc.table(t.keyspace, t.name)
	for _, r := range t.where {
		for _, n := range r.Columns {
			if def.Column(n) == nil && (last == nil || last.Column(n) == nil) {
				return status.Errorf(codes.InvalidArgument, "table %s has no column %s, which WHERE uses", tableName(t.keyspace, t.name), n)
			}
		}
	}
	_, err := t.filterOf(d, def)
	return err
}

// uses reports whether WHERE has a condition on a column.
func (t *streamTable) uses(c *Column) bool {
	return slices.ContainsFunc(t.where, func(r cql.Relation) bool { return slices.Contains(r.Columns, c.Name) })
}

// ---- tables found by their names ----

// parseStreamMatch compiles an expression that is to match whole names.
func parseStreamMatch(expr string) (*regexp.Regexp, error) {
	if _, err := regexp.Compile(expr); err != nil {
		return nil, err
	}
	return regexp.Compile(`^(?:` + expr + `)$`)
}

// matched returns the tables with a CDC log, also an ended one, that the
// stream's expressions match and that it does not have, and those of more.
func (s *cdcStream) matched(sc *Schema, more []*cdcTokenTable) (out []*streamTable) {
	add := func(ks, name string) {
		same := func(t *streamTable) bool { return t.keyspace == ks && t.name == name }
		if slices.ContainsFunc(s.tables, same) || slices.ContainsFunc(out, same) ||
			!slices.ContainsFunc(s.matches, func(m *regexp.Regexp) bool { return m.MatchString(tableName(ks, name)) }) {
			return
		}
		out = append(out, &streamTable{cdcTokenTable: cdcTokenTable{keyspace: ks, name: name}, matched: true})
	}
	if len(s.matches) == 0 {
		return nil
	}
	for _, t := range sc.byCDC {
		add(t.Keyspace, t.Name)
	}
	for _, t := range more {
		add(t.keyspace, t.name)
	}
	slices.SortFunc(out, func(a, b *streamTable) int {
		return slices.Compare([]string{a.keyspace, a.name}, []string{b.keyspace, b.name})
	})
	return out
}

// mayRead reports whether the user may read a table that was found.
func (s *cdcStream) mayRead(t *streamTable, sc *Schema) bool {
	def, err := sc.table(t.keyspace, t.name)
	if err != nil {
		def = sc.logAfter(t.keyspace, t.name, 0)
	}
	return def == nil || s.allowed(t, def) == nil
}

// isNew has a table begin its first log since an epoch, and reports whether
// there is one.
func (s *cdcStream) isNew(t *streamTable, sc *Schema, epoch int64) bool {
	t.done, t.end, t.pieces = true, epoch+1, s.begin(s.ranges)
	s.next(t, sc)
	return !t.done
}

// openMatched has a new stream begin the tables that match finds, or go on
// with them.
func (s *cdcStream) openMatched(tok *cdcToken, sc *Schema, clip bool) error {
	for _, t := range s.matched(sc, tok.tables) {
		if !s.mayRead(t, sc) {
			continue
		}
		def, _ := sc.table(t.keyspace, t.name)
		at := tok.table(t.keyspace, t.name)
		switch {
		case at != nil && len(at.pieces) > 0:
		case at == nil && tok.rest != nil:
			// (Not a table that was gone at that time.)
			if hlc, err := cdcPositionHLC(tok.rest.pieces[0].cursor); err != nil || (def == nil || def.CDCLog == 0) && sc.logAt(t.keyspace, t.name, hlc) == nil {
				continue
			}
		case at == nil && tok.looked > 0 && s.isNew(t, sc, tok.looked):
			s.tables = append(s.tables, t)
			continue
		case def == nil || def.CDCLog == 0:
			continue
		}
		t = &streamTable{cdcTokenTable: cdcTokenTable{keyspace: t.keyspace, name: t.name}, matched: true}
		if err := s.open(t, tok, sc, clip); err != nil {
			return err
		}
	}
	s.looked = sc.Epoch
	return nil
}

// look adds the tables that match finds since it last looked.
func (s *cdcStream) look(sc *Schema) {
	if len(s.matches) == 0 || sc.Epoch <= s.looked {
		return
	}
	for _, t := range s.matched(sc, nil) {
		if s.mayRead(t, sc) && s.isNew(t, sc, s.looked) {
			s.tables = append(s.tables, t)
		}
	}
	s.looked = sc.Epoch
}
