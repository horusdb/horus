// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

package db

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/horusdb/horus/changestream"
	"github.com/horusdb/horus/internal/accord"
	"github.com/horusdb/horus/internal/storage/lsm"
	"github.com/horusdb/horus/internal/types"
)

// The position of a stream as clients see it (changestream.Position), and
// may write it: how far each token range of each table is read, as the
// timestamp whose changes, and later ones, are to come.
//
// A cursor (cdcPosition, or the key of a change) is given as its epoch and
// HLC. If it lies within a transaction's changes, as a request had enough of
// them, those of the transaction are sent again to a client that resumes.

// cdcToken is a stream's position.
type cdcToken struct {
	tables []*cdcTokenTable
	// rest, if set, is where the tables that are not there begin.
	rest *cdcTokenTable
	// looked is the epoch up to which expressions looked for tables; 0 if
	// there were none.
	looked int64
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
	done bool
	end  int64
	// pieces: none if the client has the table begin again.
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
	return !p.copying && p.since == 0 && p.node == "" && len(p.cursor) == cdcPlainCursor
}

// encode returns the position for the client; sc has the definitions of the
// tables being copied.
func (t *cdcToken) encode(sc *Schema) *changestream.Position {
	out := &changestream.Position{MatchEpoch: t.looked}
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
		ranges := make([]*changestream.Position_Range, len(pieces))
		for i, p := range pieces {
			ranges[i] = p.encode(sc.byCDC[tb.log])
			same = binary.BigEndian.AppendUint64(same, uint64(p.Lo))
			same = binary.BigEndian.AppendUint64(same, uint64(p.Hi))
			same = binary.AppendVarint(appendBytes(appendBytes(same, p.cursor), []byte(ranges[i].Copied)), p.since)
			same = appendBytes(same, []byte(p.node))
			if p.copying {
				same = append(same, 1)
			} else {
				same = append(same, 0)
			}
		}
		part := parts[string(same)]
		if part == nil {
			part = &changestream.Position_Part{Ranges: ranges}
			parts[string(same)] = part
			out.Parts = append(out.Parts, part)
		}
		var end int64
		if tb.done {
			end = tb.end
		}
		part.Tables = append(part.Tables, &changestream.Position_Table{Keyspace: tb.keyspace, Table: tb.name, Columns: tb.columns,
			Log: uint64(tb.log), EndEpoch: end})
	}
	return out
}

func (p *cdcPiece) encode(t *Table) *changestream.Position_Range {
	r := &changestream.Position_Range{Copying: p.copying, Node: p.node}
	if len(p.after) > 0 {
		r.Copied = keyText(t, p.after)
	}
	if p.Lo != math.MinInt64 || p.Hi != math.MaxInt64 {
		r.Tokens = &changestream.TokenRange{First: p.Lo, Last: p.Hi}
	}
	if len(p.cursor) > 0 {
		r.Epoch = int64(binary.BigEndian.Uint64(p.cursor))
		r.Timestamp = int64(binary.BigEndian.Uint64(p.cursor[8:]))
		if r.Epoch > 0 {
			r.Since = p.since
		}
	}
	return r
}

// cdcPlainCursor is the length of the cursor of an epoch and an HLC only.
const cdcPlainCursor = 17

// keyText is a row's key as clients see it: its primary key as JSON, or 0x
// and its bytes if that would not lead back to the same key. (A copy may also
// have stopped at a range tombstone.)
func keyText(t *Table, key []byte) string {
	if t != nil {
		if s, err := keyJSON(t, key); err == nil {
			if back, err := parseKeyText(t, s); err == nil && bytes.Equal(back, key) {
				return s
			}
		}
	}
	return "0x" + hex.EncodeToString(key)
}

func keyJSON(t *Table, key []byte) (string, error) {
	_, pk, suffix, err := parsePartition(key)
	if err != nil {
		return "", err
	}
	vals, err := splitPartitionKey(pk, len(t.PartitionKey))
	if err != nil {
		return "", err
	}
	columns := t.PartitionKey
	if len(suffix) != 1 || suffix[0] != headerSuffix {
		ck, err := parseClustering(t, suffix)
		if err != nil {
			return "", err
		}
		vals, columns = append(slices.Clone(vals), ck...), append(slices.Clone(columns), t.Clustering...)
	}
	return jsonRow(columns, vals), nil
}

// jsonRow is a JSON object of columns' values.
func jsonRow(columns []*Column, vals [][]byte) string {
	var b strings.Builder
	b.WriteByte('{')
	for i, c := range columns {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(types.ExactJSON(types.TextType, []byte(c.Name)))
		b.WriteString(": ")
		b.WriteString(types.ExactJSON(c.Type, vals[i]))
	}
	b.WriteByte('}')
	return b.String()
}

// errOtherKey: the columns of a key are not the table's primary key.
var errOtherKey = errors.New("copied has other columns than the primary key")

// parseKeyText is the key of keyText.
func parseKeyText(t *Table, s string) ([]byte, error) {
	if h, ok := strings.CutPrefix(s, "0x"); ok {
		key, err := hex.DecodeString(h)
		if err == nil {
			_, _, _, err = parsePartition(key)
		}
		return key, err
	}
	v, err := types.ParseJSON(s)
	if err != nil {
		return nil, err
	}
	fields, ok := v.(map[string]any)
	if !ok {
		return nil, errors.New("copied is not a JSON object")
	}
	static := len(fields) == len(t.PartitionKey) && len(t.Clustering) > 0
	if !static && len(fields) != len(t.PartitionKey)+len(t.Clustering) {
		return nil, errOtherKey
	}
	value := func(c *Column) ([]byte, error) {
		f, ok := fields[c.Name]
		if !ok {
			return nil, errOtherKey
		}
		b, err := types.FromJSON(c.Type, f)
		if err == nil && b == nil {
			err = fmt.Errorf("copied has no value of %s", c.Name)
		}
		return b, err
	}
	pk := make([][]byte, len(t.PartitionKey))
	for i, c := range t.PartitionKey {
		if pk[i], err = value(c); err != nil {
			return nil, err
		}
	}
	key := partitionPrefix(serializePartitionKey(pk))
	if static {
		return append(key, headerSuffix), nil
	}
	ck := make([][]byte, len(t.Clustering))
	for i, c := range t.Clustering {
		if ck[i], err = value(c); err != nil {
			return nil, err
		}
	}
	return appendClustering(key, t, ck)
}

// find sets where the copy was, from what the client sent, in the table as
// it is now. If its primary key's columns have other names since, the range
// is copied again.
func (p *cdcPiece) find(t *Table) error {
	if p.copied == "" {
		return nil
	}
	key, err := parseKeyText(t, p.copied)
	if errors.Is(err, errOtherKey) {
		key, err = nil, nil
	}
	if err != nil {
		return fmt.Errorf("copied is not a key of table %s: %v", tableName(t.Keyspace, t.Name), err)
	}
	if key != nil && !p.contains(tokenOf(key)) {
		return errors.New("copied is not in the token range")
	}
	p.after, p.copied = key, ""
	return nil
}

func decodeRange(r *changestream.Position_Range) (*cdcPiece, error) {
	p := &cdcPiece{tokens: tokens{math.MinInt64, math.MaxInt64}, copying: r.Copying, copied: r.Copied, node: r.Node}
	if r.Tokens != nil {
		p.tokens = tokens{r.Tokens.First, r.Tokens.Last}
	}
	switch {
	case r.Copied != "" && !r.Copying:
		return nil, errors.New("copied in a range that is not being copied")
	case p.Lo > p.Hi:
		return nil, errors.New("a token range ends before it starts")
	case r.Timestamp < 0 || r.Epoch < 0 || r.Since < 0:
		return nil, errors.New("a negative timestamp")
	case r.Timestamp > 0:
		p.cursor = cdcPosition(accord.Timestamp{Epoch: r.Epoch, HLC: r.Timestamp})
		if p.since = r.Since; r.Epoch == 0 {
			p.since = r.Timestamp
		}
	case !r.Copying || len(r.Copied) > 0 || r.Epoch > 0:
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
	if tok.looked = pos.MatchEpoch; tok.looked < 0 {
		return nil, errors.New("a negative match_epoch")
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
			if len(part.Tables) == 0 {
				return nil, errors.New("a part has neither tables nor ranges")
			}
			for _, t := range part.Tables {
				if tok.table(t.Keyspace, t.Table) != nil {
					return nil, fmt.Errorf("table %s is there twice", tableName(t.Keyspace, t.Table))
				}
				tok.tables = append(tok.tables, &cdcTokenTable{keyspace: t.Keyspace, name: t.Table})
			}
			continue
		}
		slices.SortFunc(pieces, func(a, b *cdcPiece) int { return cmp.Compare(a.Lo, b.Lo) })
		for i, p := range pieces[1:] {
			if p.Lo <= pieces[i].Hi {
				return nil, errors.New("token ranges overlap")
			}
		}
		table := func(t *changestream.Position_Table) (*cdcTokenTable, error) {
			tb := &cdcTokenTable{keyspace: t.Keyspace, name: t.Table, columns: t.Columns, log: lsm.TableID(t.Log), done: t.EndEpoch > 0, end: t.EndEpoch}
			for _, p := range pieces {
				c := *p
				tb.pieces = append(tb.pieces, &c)
			}
			if tb.log != 0 {
				return tb, nil
			}
			for _, r := range part.Ranges {
				if r.Timestamp == 0 || r.Timestamp != part.Ranges[0].Timestamp || r.Copying || r.Epoch != 0 || t.EndEpoch != 0 {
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
