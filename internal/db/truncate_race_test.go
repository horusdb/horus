// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

package db

import (
	"testing"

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
