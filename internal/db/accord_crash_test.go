package db

import (
	"testing"
	"time"

	"github.com/cockroachdb/pebble/vfs"
	"github.com/datastax/go-cassandra-native-protocol/message"
	"github.com/stretchr/testify/require"
)

// TestClusterAccordPowerLoss: a replica that loses power, with the writes
// its commit log had not synced, has all those it had applied once it is
// back, though the others do not send them again, and though durability
// rounds had Accord forget transactions meanwhile.
func TestClusterAccordPowerLoss(t *testing.T) {
	c := newTestCluster(t, 0)
	c.tweak = func(o *ClusterOptions) { o.AccordDurabilityInterval = 100 * time.Millisecond }
	for i := range 3 {
		c.add()
		fs := vfs.NewCrashableMem()
		require.NoError(t, fs.MkdirAll("db", 0o755)) // (it exists, as a volume does)
		root, err := fs.OpenDir("/")
		require.NoError(t, err)
		require.NoError(t, root.Sync())
		c.fs[i] = fs
		c.start(i)
	}
	c.waitConverged()
	c.ok(0, one, `CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}`)
	c.ok(0, one, `CREATE TABLE ks.t (p int PRIMARY KEY, v int) WITH transactional_mode = 'full'`)
	const n = 300
	for i := range n {
		c.ok(i%3, quorum, `INSERT INTO ks.t (p, v) VALUES (?, ?)`, i, i)
		if i%50 == 0 {
			time.Sleep(100 * time.Millisecond)
		}
	}
	// What this replica holds, without the others.
	local := func(d *DB) int {
		tb := d.schema.Load().Keyspaces["ks"].Tables["t"]
		lt, err := d.engine.Table(tb.Storage)
		require.NoError(t, err)
		it, err := lt.NewIter(nil, nil)
		require.NoError(t, err)
		defer it.Close()
		rows := 0
		for ok := it.First(); ok; ok = it.Next() {
			rows++
		}
		return rows
	}
	require.Eventually(t, func() bool { return local(c.nodes[2]) == n }, 10*time.Second, 10*time.Millisecond)
	left := c.fs[2].(*vfs.MemFS).CrashClone(vfs.CrashCloneCfg{})
	c.stop(2)
	c.fs[2] = left
	c.start(2)
	// (The last one may not have been in the journal yet, nor acknowledged by
	// this replica: it gets that from the others.)
	require.GreaterOrEqual(t, local(c.nodes[2]), n-1)
	require.Eventually(t, func() bool { return local(c.nodes[2]) == n }, 30*time.Second, 10*time.Millisecond)
	res := c.ok(2, one, `SELECT p FROM ks.t`).(*message.RowsResult)
	require.Len(t, res.Data, n)
}
