// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

package db

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/datastax/go-cassandra-native-protocol/message"
	"github.com/datastax/go-cassandra-native-protocol/primitive"
	"github.com/stretchr/testify/require"
)

// TestLoggedBatchAtomic: a LOGGED batch over several partitions is all or
// nothing (there is no batchlog: it runs as an Accord transaction). With
// the replica of one partition down, it fails and writes nothing. So does an
// UNLOGGED one. USING TIMESTAMP is kept.
func TestLoggedBatchAtomic(t *testing.T) {
	c := newTestCluster(t, 3)
	c.ok(0, quorum, "CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}")
	c.ok(0, quorum, "CREATE TABLE ks.kv (k int PRIMARY KEY, v text)")
	k := c.nodes[0].schema.Load().Keyspaces["ks"]
	owner := func(i int) string {
		pk := []byte{byte(i >> 24), byte(i >> 16), byte(i >> 8), byte(i)}
		return c.nodes[0].proxy.ring.Load().Replicas(k.Replication, Token(pk))[0].Addr
	}
	// a on node 0 or 1, b and b2 on node 2.
	a, b, b2 := -1, -1, -1
	for i := 0; i < 1000 && (a < 0 || b2 < 0); i++ {
		switch o := owner(i); {
		case o == c.addrs[2] && b < 0:
			b = i
		case o == c.addrs[2] && b2 < 0:
			b2 = i
		case o != c.addrs[2] && a < 0:
			a = i
		}
	}
	require.True(t, a >= 0 && b2 >= 0)

	// All up: the batch applies, with its timestamp.
	// The cluster's first Accord transaction may time out under load (as
	// any write may): a client retries it, as here.
	require.Eventually(t, func() bool {
		_, failed := c.exec(0, one, fmt.Sprintf("BEGIN BATCH USING TIMESTAMP 1000 INSERT INTO ks.kv (k, v) VALUES (%d, 'a') INSERT INTO ks.kv (k, v) VALUES (%d, 'b') APPLY BATCH", a, b)).(message.Error)
		return !failed
	}, 30*time.Second, 100*time.Millisecond)
	require.Equal(t, []string{"a"}, c.values(1, quorum, fmt.Sprintf("SELECT v FROM ks.kv WHERE k = %d", a)))
	require.Equal(t, []string{"b"}, c.values(1, quorum, fmt.Sprintf("SELECT v FROM ks.kv WHERE k = %d", b)))
	wt := c.values(1, quorum, fmt.Sprintf("SELECT WRITETIME(v) FROM ks.kv WHERE k = %d", b))
	require.Equal(t, []string{"\x00\x00\x00\x00\x00\x00\x03\xe8"}, wt, "the batch's timestamp, 1000")

	// An unlogged one is a transaction too.
	c.ok(0, one, fmt.Sprintf("BEGIN UNLOGGED BATCH INSERT INTO ks.kv (k, v) VALUES (%d, 'both') INSERT INTO ks.kv (k, v) VALUES (%d, 'both') APPLY BATCH", a, b2))
	require.Equal(t, []string{"both"}, c.values(0, one, fmt.Sprintf("SELECT v FROM ks.kv WHERE k = %d", a)))
	require.Equal(t, []string{"both"}, c.values(0, one, fmt.Sprintf("SELECT v FROM ks.kv WHERE k = %d", b2)))
	// If the replica of one of its rows refuses it, there is none of it.
	refuse := func(string) bool { return true }
	c.nodes[2].proxy.testAccord.Store(&refuse)
	res := c.exec(0, one, fmt.Sprintf("BEGIN BATCH INSERT INTO ks.kv (k, v) VALUES (%d, 'half') INSERT INTO ks.kv (k, v) VALUES (%d, 'half') APPLY BATCH", a, b2))
	require.Implements(t, (*message.Error)(nil), res)
	require.Equal(t, []string{"both"}, c.values(0, one, fmt.Sprintf("SELECT v FROM ks.kv WHERE k = %d", a)))
}

// TestClientTimestamp: cells have the timestamp of USING TIMESTAMP, 0 too, of a
// statement and of a batch, and an older one does not win. The one that drivers
// send with every request is not used: writes are ordered by Accord.
func TestClientTimestamp(t *testing.T) {
	c := newTestCluster(t, 3)
	c.ok(0, quorum, "CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}")
	c.ok(0, quorum, "CREATE TABLE ks.kv (k int PRIMARY KEY, v text)")
	written := func(k int) []string {
		return c.values(1, quorum, fmt.Sprintf("SELECT WRITETIME(v) FROM ks.kv WHERE k = %d", k))
	}
	zero := []string{"\x00\x00\x00\x00\x00\x00\x00\x00"}
	c.ok(0, quorum, "INSERT INTO ks.kv (k, v) VALUES (1, 'a') USING TIMESTAMP 0")
	c.ok(0, quorum, "BEGIN BATCH USING TIMESTAMP 0 INSERT INTO ks.kv (k, v) VALUES (2, 'a'); INSERT INTO ks.kv (k, v) VALUES (3, 'a'); APPLY BATCH")
	for k := 1; k <= 3; k++ {
		require.Equal(t, zero, written(k), "key %d", k)
	}
	c.ok(0, quorum, "UPDATE ks.kv SET v = 'b' WHERE k = 1")
	c.ok(0, quorum, "UPDATE ks.kv USING TIMESTAMP 5 SET v = 'old' WHERE k = 1")
	require.Equal(t, []string{"b"}, c.values(1, quorum, "SELECT v FROM ks.kv WHERE k = 1"))
	d, at := c.nodes[0], int64(0)
	res := d.Execute(mustPrepare(t, d, "INSERT INTO ks.kv (k, v) VALUES (4, 'a')"), &RequestOptions{Consistency: quorum, Timestamp: &at})
	require.NotImplements(t, (*message.Error)(nil), res)
	require.NotEqual(t, zero, written(4))
}

// TestWriteConsistency: a write is answered once as many replicas as its
// consistency level asks for have applied it, not only a quorum of all, as reads
// of transactional_mode 'mixed_reads' ask some of them only.
func TestWriteConsistency(t *testing.T) {
	c := newTestCluster(t, 4, "dc1", "dc1", "dc2", "dc2")
	c.ok(0, quorum, "CREATE KEYSPACE ks WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 2, 'dc2': 2}")
	c.ok(0, quorum, "CREATE TABLE ks.kv (k int PRIMARY KEY, v text)")
	c.ok(0, quorum, "CREATE TABLE ks.acc (k int PRIMARY KEY, v text) WITH transactional_mode = 'full'")
	local, each := primitive.ConsistencyLevelLocalQuorum, primitive.ConsistencyLevelEachQuorum
	fails := func(node int, cl primitive.ConsistencyLevel, q string) bool {
		res := c.exec(node, cl, q)
		_, bad := res.(message.Error)
		return bad
	}
	c.ok(0, all, "INSERT INTO ks.kv (k, v) VALUES (1, '0')")
	// A replica in dc1 gets no outcomes: a quorum of all (3 of 4) has them, one of
	// dc1 (2 of 2) has not.
	slow := func(kind string) bool { return strings.Contains(kind, "Apply") || strings.Contains(kind, "Commit") }
	c.nodes[1].proxy.testAccord.Store(&slow)
	for _, x := range []struct {
		node int
		cl   primitive.ConsistencyLevel
		ok   bool
	}{{0, quorum, true}, {0, one, true}, {2, local, true}, {0, local, false}, {0, each, false}, {2, all, false}} {
		for _, q := range []string{"UPDATE ks.kv SET v = '1' WHERE k = 1", "UPDATE ks.kv SET v = '1' WHERE k = 1 IF v IN ('0', '1')"} {
			require.Equal(t, !x.ok, fails(x.node, x.cl, q), "%s from node %d at %v", q, x.node, x.cl)
		}
	}
	require.False(t, fails(0, local, "UPDATE ks.acc SET v = '1' WHERE k = 1"), "reads of it are transactions")
	c.nodes[1].proxy.testAccord.Store(nil)
	for i := range 20 {
		c.ok(0, local, "INSERT INTO ks.kv (k, v) VALUES (?, '7')", 100+i)
		require.Equal(t, "7", c.localValue(1, fmt.Sprintf("SELECT v FROM ks.kv WHERE k = %d", 100+i)))
	}
	c.stop(1)
	require.Eventually(t, func() bool { return !c.nodes[0].proxy.g.IsAlive(c.addrs[1]) }, 5*time.Second, 10*time.Millisecond)
	require.IsType(t, (*message.Unavailable)(nil), c.exec(0, local, "UPDATE ks.kv SET v = '2' WHERE k = 1"))
	c.ok(0, quorum, "UPDATE ks.kv SET v = '2' WHERE k = 1")
}
