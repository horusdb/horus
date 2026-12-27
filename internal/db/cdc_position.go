package db

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/horusdb/horus/changestream"
	"github.com/horusdb/horus/internal/accord"
	"github.com/horusdb/horus/internal/storage/lsm"
)

// The position of a stream as clients see it (changestream.Position), and
// may write it: how far each token range of each table is read, as the
// timestamp whose changes, and later ones, are to come.
//
// A cursor (cdcPosition, or the key of a change) is the timestamp's epoch
// and HLC, and what follows them only when it lies within a transaction's
// changes: watermarks are taken as positions without their node.

// cdcToken is a stream's position.
type cdcToken struct {
	tables []*cdcTokenTable
	// rest, if set, is where the tables that are not there begin.
	rest *cdcTokenTable
}

type cdcTokenTable struct {
	keyspace, name string
	// columns are those selected by name, nil if all: one of them that was
	// dropped since is no mistake of the client's.
	columns []string
	// log is 0 if the client chose a time to begin at: then it is that of
	// the cursor of every piece.
	log lsm.TableID
	// done: the log was read to its end, at the epoch end, and there was
	// none after it.
	done   bool
	end    int64
	pieces []*cdcPiece
}

// common returns the lowest cursor of the ranges that are up to date, nil if
// there are none. Most had no change since, and are as well given with it:
// a position has then little more than the ranges that change at the moment.
func (t *cdcToken) common() (low []byte) {
	for _, tb := range t.tables {
		for _, p := range tb.pieces {
			if !tb.done && p.plain() && (low == nil || bytes.Compare(p.cursor, low) < 0) {
				low = p.cursor
			}
		}
	}
	return low
}

// plain reports whether the piece is just at a watermark.
func (p *cdcPiece) plain() bool {
	return !p.copying && p.since == 0 && len(p.cursor) == cdcPlainCursor
}

func (t *cdcToken) encode() *changestream.Position {
	out := &changestream.Position{}
	low := t.common()
	// Tables that were read equally far, as those read with the same
	// requests are, share a part.
	parts := map[string]*changestream.Position_Part{}
	for _, tb := range t.tables {
		pieces := slices.Clone(tb.pieces)
		for i, p := range pieces {
			if !tb.done && p.plain() && bytes.Compare(p.floor, low) <= 0 {
				c := *p
				c.cursor = low
				pieces[i] = &c
			}
		}
		pieces = mergePieces(pieces)
		var same []byte
		for _, p := range pieces {
			same = binary.BigEndian.AppendUint64(same, uint64(p.Lo))
			same = binary.BigEndian.AppendUint64(same, uint64(p.Hi))
			same = binary.AppendVarint(appendBytes(appendBytes(same, p.cursor), p.after), p.since)
			if p.copying {
				same = append(same, 1)
			} else {
				same = append(same, 0)
			}
		}
		part := parts[string(same)]
		if part == nil {
			part = &changestream.Position_Part{}
			for _, p := range pieces {
				part.Ranges = append(part.Ranges, p.encode())
			}
			parts[string(same)] = part
			out.Parts = append(out.Parts, part)
		}
		part.Tables = append(part.Tables, &changestream.Position_Table{Keyspace: tb.keyspace, Table: tb.name, Columns: tb.columns,
			Log: uint64(tb.log), Ended: tb.done, EndEpoch: tb.end})
	}
	return out
}

func (p *cdcPiece) encode() *changestream.Position_Range {
	r := &changestream.Position_Range{Copying: p.copying, Copied: p.after}
	if p.Lo != math.MinInt64 || p.Hi != math.MaxInt64 {
		r.Tokens = &changestream.TokenRange{First: p.Lo, Last: p.Hi}
	}
	if len(p.cursor) > 0 {
		r.Epoch = int64(binary.BigEndian.Uint64(p.cursor))
		r.Timestamp = int64(binary.BigEndian.Uint64(p.cursor[8:]))
		if len(p.cursor) > cdcPlainCursor {
			r.Within = p.cursor[16:]
		}
		if r.Epoch > 0 {
			r.Since = p.since
		}
	}
	return r
}

// cdcPlainCursor is the length of the cursor of an epoch and an HLC only.
const cdcPlainCursor = 17

func decodeRange(r *changestream.Position_Range) (*cdcPiece, error) {
	p := &cdcPiece{tokens: tokens{math.MinInt64, math.MaxInt64}, copying: r.Copying}
	if r.Tokens != nil {
		p.tokens = tokens{r.Tokens.First, r.Tokens.Last}
	}
	if len(r.Copied) > 0 {
		if _, _, _, err := parsePartition(r.Copied); err != nil || !r.Copying {
			return nil, errors.New("copied is not where a copy was")
		}
		p.after = r.Copied
	}
	switch {
	case p.Lo > p.Hi:
		return nil, errors.New("a token range ends before it starts")
	case r.Timestamp < 0 || r.Epoch < 0 || r.Since < 0:
		return nil, errors.New("a negative timestamp")
	case r.Timestamp > 0:
		p.cursor = cdcPosition(accord.Timestamp{Epoch: r.Epoch, HLC: r.Timestamp})
		if len(r.Within) > 0 {
			p.cursor = append(p.cursor[:16], r.Within...)
		}
		if p.since = r.Since; r.Epoch == 0 {
			p.since = r.Timestamp
		}
	case !r.Copying || len(r.Copied) > 0 || r.Epoch > 0 || len(r.Within) > 0:
		return nil, errors.New("a range has no timestamp")
	}
	return p, nil
}

// decodePosition reads a position a client sent, which may have changed or
// written it.
func decodePosition(pos *changestream.Position, now time.Time) (*cdcToken, error) {
	tok := &cdcToken{}
	if pos == nil {
		return tok, nil
	}
	for _, part := range pos.Parts {
		var pieces []*cdcPiece
		for _, r := range part.Ranges {
			p, err := decodeRange(r)
			if err != nil {
				return nil, err
			}
			pieces = append(pieces, p)
		}
		if len(pieces) == 0 {
			return nil, errors.New("a part has no ranges")
		}
		slices.SortFunc(pieces, func(a, b *cdcPiece) int { return cmp.Compare(a.Lo, b.Lo) })
		for i, p := range pieces[1:] {
			if p.Lo <= pieces[i].Hi {
				return nil, errors.New("token ranges overlap")
			}
		}
		table := func(t *changestream.Position_Table) (*cdcTokenTable, error) {
			tb := &cdcTokenTable{keyspace: t.Keyspace, name: t.Table, columns: t.Columns, log: lsm.TableID(t.Log), done: t.Ended, end: t.EndEpoch}
			for _, p := range pieces {
				c := *p
				tb.pieces = append(tb.pieces, &c)
			}
			if tb.log != 0 {
				return tb, nil
			}
			for _, r := range part.Ranges {
				if r.Timestamp == 0 || r.Timestamp != part.Ranges[0].Timestamp || r.Copying || r.Epoch != 0 || len(r.Within) > 0 || t.Ended {
					return nil, errors.New("a table without its log begins at a time: one timestamp for all its ranges, and nothing else")
				}
			}
			if at := time.UnixMicro(part.Ranges[0].Timestamp); at.After(now.Add(time.Minute)) {
				return nil, fmt.Errorf("the timestamp %d is in the future (they are microseconds since 1970)", at.UnixMicro())
			}
			return tb, nil
		}
		if len(part.Tables) == 0 {
			if tok.rest != nil {
				return nil, errors.New("two parts have no tables")
			}
			var err error
			if tok.rest, err = table(&changestream.Position_Table{}); err != nil {
				return nil, err
			}
		}
		for _, t := range part.Tables {
			tb, err := table(t)
			if err != nil {
				return nil, err
			}
			if tok.table(tb.keyspace, tb.name) != nil {
				return nil, fmt.Errorf("table %s is there twice", tableName(tb.keyspace, tb.name))
			}
			tok.tables = append(tok.tables, tb)
		}
	}
	return tok, nil
}

// table is what the position has of a table; nil if nothing.
func (t *cdcToken) table(ks, name string) *cdcTokenTable {
	for _, tb := range t.tables {
		if tb.keyspace == ks && tb.name == name {
			return tb
		}
	}
	return nil
}

// logAt returns the table of the CDC log a table had at a time (microseconds
// since 1970), or of the first one after it. It is nil if changes made since
// then may be missing.
func (s *Schema) logAt(ks, name string, at int64) *Table {
	var first *Table
	ended := 0
	for id, t := range s.byCDC {
		if t.Keyspace != ks || t.Name != name {
			continue
		}
		if l := s.EndedLogs[id]; l != nil {
			if ended++; l.at < at {
				continue
			}
		}
		if first == nil || t.CDCStart.Epoch < first.CDCStart.Epoch {
			first = t
		}
	}
	// A log that starts later has all there is of the table only if it had
	// no rows then, and no log before that was forgotten.
	if first != nil && first.CDCStart.At > at && (!first.CDCStart.Whole || ended >= maxEndedLogs && s.logAfter(ks, name, 0) == first) {
		return nil
	}
	return first
}
