// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

package db

import (
	"fmt"
	"strings"
	"testing"

	"github.com/datastax/go-cassandra-native-protocol/message"
	"github.com/datastax/go-cassandra-native-protocol/primitive"
	"github.com/stretchr/testify/require"

	"github.com/horusdb/horus/internal/storage/row"
)

// TestCDCOption: the values of cdc, and how a table's is told.
func TestCDCOption(t *testing.T) {
	c := newCDCCluster(t, 1, nil)
	c.createTable(1, `p int PRIMARY KEY, v int`)
	described := func() string { return strings.Join(c.values(0, one, `DESCRIBE TABLE ks.t`), " ") }
	require.Contains(t, described(), "cdc = 'order'")
	for q, why := range map[string]string{
		`CREATE TABLE ks.a (p int PRIMARY KEY) WITH transactional_mode = 'full' AND cdc = 'yes'`: "true, false or 'order'",
		`CREATE TABLE ks.a (p int PRIMARY KEY) WITH transactional_mode = 'full' AND cdc = true`:  "use cdc = 'order'",
		`ALTER TABLE ks.t WITH cdc = true`: "cdc = false first",
	} {
		e, ok := c.exec(0, one, q).(message.Error)
		require.True(t, ok, q)
		require.Contains(t, e.GetErrorMessage(), why, q)
	}
	require.Contains(t, described(), "cdc = 'order'")
	c.ok(0, one, `ALTER TABLE ks.t WITH cdc = false`)
	require.Contains(t, described(), "cdc = false")
	c.ok(0, one, `ALTER TABLE ks.t WITH cdc = 'ORDER'`)
	require.Contains(t, described(), "cdc = 'order'")
}

// TestCDCAnsweredEarly: a write that is answered before replicas have applied
// it is seen by every kind of read that begins after it, on any node; the
// writes of other tables are not answered early.
func TestCDCAnsweredEarly(t *testing.T) {
	c := newCDCCluster(t, 3, nil)
	c.createTable(3, `p int, c int, v int, PRIMARY KEY (p, c)`)
	c.ok(0, one, `CREATE TABLE ks.plain (p int PRIMARY KEY, v int) WITH transactional_mode = 'full'`)
	early := func() (n int64) {
		for _, d := range c.nodes {
			n += d.proxy.accord.Stats().Early
		}
		return n
	}
	quorum := primitive.ConsistencyLevelQuorum
	before := early()
	for i := range 10 {
		c.ok(i%3, quorum, `INSERT INTO ks.plain (p, v) VALUES (?, ?)`, i, i)
	}
	require.Equal(t, before, early())
	for p := range 4 {
		c.ok(0, quorum, `INSERT INTO ks.t (p, c, v) VALUES (?, 0, -1)`, p)
	}
	for i := range 60 {
		p := i % 4
		switch i % 3 {
		case 0: // executed by the replicas
			c.ok(i%3, quorum, `INSERT INTO ks.t (p, c, v) VALUES (?, 0, ?)`, p, i)
		case 1:
			c.ok(i%3, quorum, `UPDATE ks.t SET v = ? WHERE p = ? AND c = 0`, i, p)
		case 2:
			c.ok(i%3, quorum, `UPDATE ks.t SET v = ? WHERE p = ? AND c = 0 IF v < ?`, i, p, i)
		}
		node, want := (i+1)%3, fmt.Sprint(i)
		switch i % 5 {
		case 0:
			require.Equal(t, []string{want}, c.values(node, quorum, `SELECT v FROM ks.t WHERE p = ?`, p))
		case 1:
			require.Contains(t, c.values(node, quorum, `SELECT v FROM ks.t WHERE p IN (?, ?)`, p, (p+1)%4), want)
		case 2:
			require.Contains(t, c.values(node, quorum, `SELECT v FROM ks.t`), want)
		case 3:
			require.Equal(t, []string{want}, c.values(node, quorum, `SELECT max(v) FROM ks.t`))
		case 4:
			require.Contains(t, strings.Join(c.values(node, quorum, `SELECT JSON max(v) FROM ks.t`), " "), want)
		}
	}
	require.Greater(t, early(), before+30)
}

// TestTxnStatements: a transaction's statements are prepared once, again after
// the schema changed, and not all are kept.
func TestTxnStatements(t *testing.T) {
	c := newCDCCluster(t, 1, nil)
	c.createTable(1, `p int PRIMARY KEY, v int`)
	d := c.nodes[0]
	const q = `UPDATE ks.t SET v = ? WHERE p = ?`
	get := func(sc *Schema, q string) *prepState {
		t.Helper()
		ps, err := d.txnStatements.prepare(d, sc, "", q)
		require.NoError(t, err)
		return ps
	}
	old := d.schema.Load()
	first := get(old, q)
	require.Same(t, first, get(old, q))
	c.ok(0, one, `ALTER TABLE ks.t ADD w int`)
	cur := d.schema.Load()
	require.NotSame(t, old, cur)
	again := get(cur, q)
	require.NotSame(t, first, again)
	require.NotNil(t, again.stmt.(*modification).t.Column("w"))
	// One of an earlier schema does not replace those of the current one.
	require.Nil(t, get(old, q).stmt.(*modification).t.Column("w"))
	require.Same(t, again, get(cur, q))
	for i := range maxTxnStatements + 10 {
		get(cur, fmt.Sprintf(`UPDATE ks.t SET v = %d WHERE p = 1`, i))
	}
	require.LessOrEqual(t, len(d.txnStatements.stmts), maxTxnStatements)
	_, err := d.txnStatements.prepare(d, cur, "", `UPDATE ks.none SET v = 1 WHERE p = 1`)
	require.Error(t, err)
}

// TestCDCRereads: whether a change is to be read again is known without
// decoding it.
func TestCDCRereads(t *testing.T) {
	r := &row.Row{Deletion: row.Deletion{MarkedForDeleteAt: row.NoTimestamp}, Cells: []row.Cell{{Column: 1, Timestamp: 5, Value: []byte{3, 3, 3}}}}
	for _, ch := range []*cdcChange{
		{epoch: 3, suffix: []byte{3}}, {epoch: 300, after: r}, {before: r}, {before: r, after: r}, {after: r, unread: true},
		{suffix: []byte("ab"), reread: true}, {epoch: 1 << 40, reread: true},
	} {
		b := ch.encode()
		got, err := decodeCDCChange(b)
		require.NoError(t, err)
		require.Equal(t, ch.reread, got.reread)
		require.Equal(t, ch.reread, cdcRereads(b), "%+v", ch)
		require.False(t, cdcRereads(b[:0]))
	}
}
