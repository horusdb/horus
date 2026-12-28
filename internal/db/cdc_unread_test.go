// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

package db

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/horusdb/horus/changestream"
	"github.com/horusdb/horus/internal/storage/row"
)

// TestCDCUnread: an INSERT of all the columns does not read the row that it
// replaces, and is executed by each replica; other writes read them, also a
// DELETE by primary key. The streams of every node, and the replicas' records,
// are the same.
func TestCDCUnread(t *testing.T) {
	c := newCDCCluster(t, 3, nil)
	c.createTable(3, `p int, c int, v int, m map<text, int>, s int STATIC, PRIMARY KEY (p, c)`)
	s := c.latest(1)
	executed := func() (n uint64) {
		for _, d := range c.nodes {
			n += uint64(d.proxy.accord.Stats().ExecutedHere)
		}
		return n
	}
	for _, step := range []struct {
		q      string
		unread bool
		want   []string
	}{
		{`INSERT INTO ks.t (p, c, v, m) VALUES (1, 1, 1, {'a': 1})`, true, []string{`WRITE {p=1 c=1}: {-} -> {p=1 c=1 m={"a": 1} v=1}`}},
		// What the row had is gone, and not told.
		{`INSERT INTO ks.t (p, c, v, m) VALUES (1, 1, 2, {'b': 2})`, true, []string{`WRITE {p=1 c=1}: {-} -> {p=1 c=1 m={"b": 2} v=2}`}},
		// The rows of the columns not set are still told, also nulls.
		{`UPDATE ks.t SET m['c'] = 3 WHERE p = 1 AND c = 1`, false, []string{`UPDATE {p=1 c=1}: {p=1 c=1 m={"b": 2} v=2} -> {p=1 c=1 m={"b": 2, "c": 3} v=2}`}},
		{`INSERT INTO ks.t (p, c, v) VALUES (1, 1, 3)`, false, []string{`UPDATE {p=1 c=1}: {p=1 c=1 m={"b": 2, "c": 3} v=2} -> {p=1 c=1 m={"b": 2, "c": 3} v=3}`}},
		{`UPDATE ks.t SET v = 4, m = {'d': 4} WHERE p = 1 AND c = 1`, false, []string{`UPDATE {p=1 c=1}: {p=1 c=1 m={"b": 2, "c": 3} v=3} -> {p=1 c=1 m={"d": 4} v=4}`}},
		{`INSERT INTO ks.t (p, c, v, m) VALUES (1, 1, null, null)`, true, []string{`WRITE {p=1 c=1}: {-} -> {p=1 c=1}`}},
		{`INSERT INTO ks.t (p, c, v, m, s) VALUES (1, 1, 5, null, 5)`, false, []string{`INSERT STATIC {p=1}: {-} -> {p=1 s=5}`, `UPDATE {p=1 c=1}: {p=1 c=1} -> {p=1 c=1 v=5}`}},
		{`BEGIN BATCH INSERT INTO ks.t (p, c, v, m) VALUES (1, 2, 2, null); DELETE FROM ks.t WHERE p = 1 AND c IN (1, 3); APPLY BATCH`, false, []string{
			`DELETE {p=1 c=1}: {p=1 c=1 v=5} -> {-}`, `INSERT {p=1 c=2}: {-} -> {p=1 c=2 v=2}`}}, // (there was no 3)
		{`BEGIN BATCH INSERT INTO ks.t (p, c, v, m) VALUES (1, 7, 7, {'a': 1}); INSERT INTO ks.t (p, c, v, m) VALUES (1, 8, 8, null); APPLY BATCH`, true, []string{
			`WRITE {p=1 c=7}: {-} -> {p=1 c=7 m={"a": 1} v=7}`, `WRITE {p=1 c=8}: {-} -> {p=1 c=8 v=8}`}},
		{`DELETE FROM ks.t WHERE p = 1 AND c = 7`, false, []string{`DELETE {p=1 c=7}: {p=1 c=7 m={"a": 1} v=7} -> {-}`}},
		{`DELETE FROM ks.t WHERE p = 1 AND c IN (7, 8, 9)`, false, []string{`DELETE {p=1 c=8}: {p=1 c=8 v=8} -> {-}`}},
		// One of them reads: so do all.
		{`BEGIN BATCH INSERT INTO ks.t (p, c, v, m) VALUES (1, 3, 3, null); UPDATE ks.t SET v = 6 WHERE p = 1 AND c = 2; APPLY BATCH`, false, []string{
			`UPDATE {p=1 c=2}: {p=1 c=2 v=2} -> {p=1 c=2 v=6}`, `INSERT {p=1 c=3}: {-} -> {p=1 c=3 v=3}`}},
		{`DELETE FROM ks.t WHERE p = 1 AND c = 3 IF EXISTS`, false, []string{`DELETE {p=1 c=3}: {p=1 c=3 v=3} -> {-}`}},
		{`DELETE FROM ks.t WHERE p = 1`, false, []string{`DELETE STATIC {p=1}: {p=1 s=5} -> {-}`, `DELETE {p=1 c=2}: {p=1 c=2 v=6} -> {-}`}},
	} {
		before := executed()
		c.ok(0, one, step.q)
		require.Equal(t, step.want, s.next(len(step.want)), step.q)
		if !step.unread {
			require.Equal(t, before, executed(), "%s: executed without a read", step.q)
		}
	}
	require.Positive(t, executed(), "every write was read")
	require.Empty(t, s.queue)
	c.checkLogs(3)
}

// TestCDCUnreadWhere: a stream with a WHERE is told that a row is gone when it
// may have had it, not when its key is not selected.
func TestCDCUnreadWhere(t *testing.T) {
	c := newCDCCluster(t, 1, nil)
	c.createTable(1, `p int, c int, v int, PRIMARY KEY (p, c)`)
	s := c.stream(0, &changestream.StreamRequest{Start: changestream.Start_START_LATEST,
		Tables: []*changestream.TableRequest{{Select: `SELECT * FROM ks.t WHERE v > 5 AND c < 3`}}})
	s.recv()
	for _, q := range []string{
		`INSERT INTO ks.t (p, c, v) VALUES (1, 1, 9)`,
		`INSERT INTO ks.t (p, c, v) VALUES (1, 1, 1)`, // no more
		`INSERT INTO ks.t (p, c, v) VALUES (1, 3, 9)`, // never
		`DELETE FROM ks.t WHERE p = 1 AND c = 3`,
		`DELETE FROM ks.t WHERE p = 1 AND c = 1`, // it was not selected
		`INSERT INTO ks.t (p, c, v) VALUES (1, 2, 8)`,
		`DELETE FROM ks.t WHERE p = 1 AND c = 2`,
	} {
		c.ok(0, one, q)
	}
	require.Equal(t, []string{
		`WRITE {p=1 c=1}: {-} -> {p=1 c=1 v=9}`,
		`DELETE {p=1 c=1}: {p=1 c=1} -> {-}`,
		`WRITE {p=1 c=2}: {-} -> {p=1 c=2 v=8}`,
		`DELETE {p=1 c=2}: {p=1 c=2 v=8} -> {-}`,
	}, s.next(4))
	require.Empty(t, s.queue)
}

// TestCDCRecord: a change is recorded with the row after it and what it
// changed, and read back with both rows.
func TestCDCRecord(t *testing.T) {
	cell := func(col uint32, path, v string, ts int64) row.Cell {
		c := row.Cell{Column: col, Timestamp: ts, LocalDeletionTime: row.NoDeletionTime, Value: []byte(v)}
		if path != "" {
			c.Path = []byte(path)
		}
		return c
	}
	of := func(cells ...row.Cell) *row.Row {
		return &row.Row{Deletion: row.Deletion{MarkedForDeleteAt: row.NoTimestamp}, Cells: cells}
	}
	values := func(r *row.Row) (out []string) {
		if r == nil {
			return nil
		}
		for _, c := range r.Cells {
			out = append(out, fmt.Sprintf("%d/%s=%s", c.Column, c.Path, c.Value))
		}
		return out
	}
	wide := strings.Repeat("x", 10_000)
	for _, x := range []struct {
		name          string
		before, after *row.Row
		unread        bool
		most          int // bytes
	}{
		{"one of many columns", of(cell(0, "", "", 1), cell(1, "", wide, 1), cell(2, "", "new", 1)), of(cell(0, "", "", 1), cell(1, "", wide, 1), cell(2, "", "paid", 2)), false, 10_100},
		{"written again", of(cell(1, "", wide, 1)), of(cell(1, "", wide, 2)), false, 10_100},
		{"added and removed", of(cell(1, "", "a", 1), cell(3, "k1", "1", 1), cell(3, "k3", "3", 1), cell(9, "", "z", 1)),
			of(cell(0, "", "", 2), cell(2, "", "b", 2), cell(3, "k1", "1", 1), cell(3, "k2", "2", 2), cell(3, "k3", "4", 2)), false, 200},
		{"inserted", nil, of(cell(1, "", "a", 1)), false, 100},
		{"deleted", of(cell(1, "", "a", 1), cell(2, "", "b", 1)), nil, false, 100},
		{"unread", nil, of(cell(1, "", "a", 1)), true, 100},
		{"deleted unread", nil, nil, true, 100},
	} {
		t.Run(x.name, func(t *testing.T) {
			b := (&cdcChange{epoch: 7, suffix: []byte("s"), before: x.before, after: x.after, unread: x.unread}).encode()
			require.LessOrEqual(t, len(b), x.most)
			c, err := decodeCDCChange(b)
			require.NoError(t, err)
			require.Equal(t, values(x.before), values(c.before))
			require.Equal(t, values(x.after), values(c.after))
			require.Equal(t, x.unread, c.unread)
			require.Equal(t, int64(7), c.epoch)
			for n := range len(b) {
				if n < 20 || n > len(b)-20 {
					_, err := decodeCDCChange(b[:n])
					require.Error(t, err, "%d of %d bytes", n, len(b))
				}
			}
		})
	}
}
