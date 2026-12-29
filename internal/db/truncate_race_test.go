// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

package db

import (
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/datastax/go-cassandra-native-protocol/message"
	"github.com/stretchr/testify/require"
)

// TestTruncatedMeanwhile: a table is truncated after a statement was planned and
// before its transaction is made. The statement fails for Execute to run it again,
// on the table there is now. (It succeeded and wrote nothing, or timed out.)
func TestTruncatedMeanwhile(t *testing.T) {
	for _, cdc := range []string{"false", "'order'"} {
		t.Run("cdc "+cdc, func(t *testing.T) {
			c := newCDCCluster(t, 3, nil)
			c.ok(0, one, `CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}`)
			for _, name := range []string{"t", "u"} {
				c.ok(0, one, `CREATE TABLE ks.`+name+` (p int PRIMARY KEY, v int) WITH transactional_mode = 'full' AND cdc = `+cdc)
			}
			d := c.nodes[0]
			for _, q := range []string{
				`INSERT INTO ks.t (p, v) VALUES (1, 1)`,
				`INSERT INTO ks.t (p, v) VALUES (1, 1) IF NOT EXISTS`,
				`BEGIN BATCH INSERT INTO ks.u (p, v) VALUES (1, 1); INSERT INTO ks.t (p, v) VALUES (1, 1); APPLY BATCH`,
				`BEGIN TRANSACTION INSERT INTO ks.u (p, v) VALUES (1, 1); INSERT INTO ks.t (p, v) VALUES (1, 1); COMMIT TRANSACTION`,
				`SELECT * FROM ks.t WHERE p = 1`,
			} {
				p, err := d.Prepare("", q)
				require.NoError(t, err)
				st, err := d.current(p)
				require.NoError(t, err)
				o := &RequestOptions{Consistency: quorum}
				e, err := d.newCtx(o, st)
				require.NoError(t, err)
				e.src = &stmtSource{Query: p.Query, Keyspace: p.Keyspace}
				c.ok(0, one, `TRUNCATE ks.t`)
				_, err = st.stmt.execute(e)
				require.ErrorIs(t, err, errTableReplaced, q)
				_, bad := d.Execute(p, o).(message.Error)
				require.False(t, bad, q)
			}
		})
	}
}

// TestTruncatedUnderLoad: what runs while a table is truncated runs again on the
// table there is now, or times out: a client is not told that it was dropped.
func TestTruncatedUnderLoad(t *testing.T) {
	c := newCDCCluster(t, 3, nil)
	c.ok(0, one, `CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}`)
	c.ok(0, one, `CREATE TABLE ks.t (p int PRIMARY KEY, v int) WITH transactional_mode = 'full'`)
	c.waitConverged()
	var stop atomic.Bool
	var ok atomic.Int64
	var done [12]atomic.Int64 // statements, by who makes them
	var wg sync.WaitGroup
	for w := range done {
		wg.Go(func() {
			for i := 0; !stop.Load(); i++ {
				q := []string{
					fmt.Sprintf(`SELECT v FROM ks.t WHERE p = %d`, i%9),
					fmt.Sprintf(`UPDATE ks.t SET v = %d WHERE p = %d IF v = null`, i, i%9),
					`SELECT v FROM ks.t`,
					fmt.Sprintf(`SELECT v FROM ks.t WHERE p IN (%d, %d)`, i%9, (i+1)%9),
				}[w%4]
				switch e := c.exec(w%3, quorum, q).(type) {
				case *message.ReadTimeout, *message.WriteTimeout:
				case message.Error:
					t.Errorf("%s: %s", q, e.GetErrorMessage())
				default:
					ok.Add(1)
				}
				done[w].Add(1)
			}
		})
	}
	for range 10 {
		c.ok(0, one, `TRUNCATE ks.t`)
		// (A statement is only made again so often: each meets one TRUNCATE, or two.)
		for w := range done {
			n := done[w].Load()
			require.True(t, assertEventually(30*time.Second, func() bool { return done[w].Load() > n+1 }))
		}
	}
	stop.Store(true)
	wg.Wait()
	require.Greater(t, ok.Load(), int64(0))
}

// TestReadOfSlowReplica: a read of a table with transactional_mode 'full' has
// what was written before it at any consistency level, also on a replica that has
// not applied it yet.
func TestReadOfSlowReplica(t *testing.T) {
	c := newCDCCluster(t, 3, nil)
	c.createTable(3, `p int PRIMARY KEY, v int`)
	c.waitConverged()
	c.ok(0, quorum, `INSERT INTO ks.t (p, v) VALUES (100, 1)`)
	require.True(t, assertEventually(10*time.Second, func() bool {
		return c.localValue(2, `SELECT v FROM ks.t WHERE p = 100`) != ""
	}))
	slow := func(kind string) bool { return strings.Contains(kind, "Apply") }
	c.nodes[2].proxy.testAccord.Store(&slow)
	for p := range 3 {
		c.ok(0, quorum, fmt.Sprintf(`UPDATE ks.t SET v = 1 WHERE p = %d`, p)) // (an INSERT it would apply by itself)
		rows := c.ok(2, one, fmt.Sprintf(`SELECT v FROM ks.t WHERE p IN (%d, 101)`, p)).(*message.RowsResult)
		require.Len(t, rows.Data, 1)
		rows = c.ok(2, one, `SELECT JSON count(*) FROM ks.t`).(*message.RowsResult)
		require.Equal(t, fmt.Sprintf(`{"count": %d}`, p+2), string(rows.Data[0][0]))
	}
}
