// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

package db

import (
	"testing"

	"github.com/datastax/go-cassandra-native-protocol/message"
	"github.com/stretchr/testify/require"
)

// TestClusterAccordBinaryKeys: transactions on partition keys whose bytes
// are not text (not valid UTF-8), coordinated by nodes that are not their
// replicas.
func TestClusterAccordBinaryKeys(t *testing.T) {
	c := newTestCluster(t, 3)
	c.waitConverged()
	c.ok(0, one, `CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}`)
	c.ok(0, one, `CREATE TABLE ks.t (p int PRIMARY KEY, v int) WITH transactional_mode = 'full'`)
	const n = 100
	for i := range n {
		p := i * 37
		c.ok(i%3, one, `INSERT INTO ks.t (p, v) VALUES (?, 1)`, p)
		require.Len(t, c.values((i+1)%3, one, `SELECT v FROM ks.t WHERE p = ?`, p), 1, p)
		res := c.ok((i+2)%3, one, `UPDATE ks.t SET v = 2 WHERE p = ? IF v = 1`, p).(*message.RowsResult)
		require.Equal(t, []byte{1}, []byte(res.Data[0][0]), p)
	}
	require.Len(t, c.values(1, one, `SELECT p FROM ks.t`), n)
}
