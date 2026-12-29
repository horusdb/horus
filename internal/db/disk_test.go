// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

package db

import (
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/vfs"
	"github.com/datastax/go-cassandra-native-protocol/message"
	"github.com/datastax/go-cassandra-native-protocol/primitive"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	changestream "github.com/horusdb/horus/changestream"
	"github.com/horusdb/horus/internal/cluster"
	"github.com/horusdb/horus/internal/storage/lsm"
)

// diskFS is a file system in memory on a disk of 1000 GiB, of which free are
// free: with room, as much more as was deleted from cdc_raw.
type diskFS struct {
	*vfs.MemFS
	free    atomic.Int64 // GiB
	perFile atomic.Int64 // GiB that deleting a CDC segment frees
	deleted atomic.Int64
}

func (f *diskFS) GetDiskUsage(string) (vfs.DiskUsage, error) {
	return vfs.DiskUsage{TotalBytes: 1000 << 30, AvailBytes: uint64(f.free.Load()) << 30}, nil
}

func (f *diskFS) Remove(name string) error {
	err := f.MemFS.Remove(name)
	if err == nil && strings.Contains(name, "cdc_raw") && strings.HasSuffix(name, ".wal") {
		f.deleted.Add(1)
		f.free.Add(f.perFile.Load())
	}
	return err
}

func newDiskFS(free int64) *diskFS {
	f := &diskFS{MemFS: vfs.NewMem()}
	f.free.Store(free)
	return f
}

func isFull(d *DB) bool { return d.disk.full.Load() }

// TestDiskFull checks that new writes are refused while a disk is nearly
// full, and nothing else is.
func TestDiskFull(t *testing.T) {
	fs := newDiskFS(500)
	d, err := Open("db", Options{FS: fs, MinFreeDisk: 10})
	require.NoError(t, err)
	defer d.Close()
	s := &session{t: t, d: d}
	s.ok("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}")
	s.ok("CREATE TABLE ks.t (k int PRIMARY KEY, v int)")
	s.ok("CREATE TABLE ks.tx (k int PRIMARY KEY, v int) WITH transactional_mode = 'full'")
	s.ok("INSERT INTO ks.t (k, v) VALUES (1, 1)")
	s.ok("INSERT INTO ks.t (k, v) VALUES (2, 2)")

	fs.free.Store(60) // less than 10%, more than half of it
	d.checkDisk()
	require.False(t, isFull(d))
	s.ok("INSERT INTO ks.t (k, v) VALUES (3, 3)")

	fs.free.Store(49)
	d.checkDisk()
	require.True(t, isFull(d))
	require.True(t, d.LocalNode().DiskFull)
	for _, q := range []string{
		"INSERT INTO ks.t (k, v) VALUES (4, 4)",
		"UPDATE ks.t SET v = 4 WHERE k = 1",
		"INSERT INTO ks.t (k, v) VALUES (4, 4) IF NOT EXISTS",
		"BEGIN BATCH INSERT INTO ks.t (k, v) VALUES (4, 4); DELETE FROM ks.t WHERE k = 1; APPLY BATCH",
		"BEGIN TRANSACTION INSERT INTO ks.tx (k, v) VALUES (4, 4); COMMIT TRANSACTION",
	} {
		s.fails(q, "nearly full")
	}
	require.ErrorContains(t, d.Import("ks", "t", nil), "nearly full")
	require.Len(t, s.rows("SELECT * FROM ks.t"), 3)
	s.ok("DELETE FROM ks.t WHERE k = 1")
	s.ok("DELETE FROM ks.t WHERE k = 2 IF EXISTS")

	fs.free.Store(55) // not enough more to go on
	d.checkDisk()
	require.True(t, isFull(d))
	s.ok("TRUNCATE ks.t")
	fs.free.Store(61)
	d.checkDisk()
	require.False(t, isFull(d))
	s.ok("INSERT INTO ks.t (k, v) VALUES (4, 4)")
}

// TestDiskFullReplica checks that every coordinator refuses writes to the
// data of a node whose disk is full, and to no other.
func TestDiskFullReplica(t *testing.T) {
	var disks []*diskFS
	c := newCDCClusterOn(t, 3, func() vfs.FS {
		disks = append(disks, newDiskFS(500))
		return disks[len(disks)-1]
	}, nil, func(o *Options) { o.MinFreeDisk = 10 })
	c.session(0).ok("CREATE KEYSPACE one WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}")
	c.session(0).ok("CREATE TABLE one.t (k int PRIMARY KEY, v int)")
	c.session(0).ok("CREATE TABLE one.tx (k int PRIMARY KEY, v int) WITH transactional_mode = 'full'")
	c.waitConverged()
	write := func(table string) (ok, refused int) {
		for k := range 60 {
			switch m := c.session(k%3).run("INSERT INTO one."+table+" (k, v) VALUES (?, 1)", k).(type) {
			case *message.Invalid:
				require.Contains(t, m.ErrorMessage, c.addrs[1])
				refused++
			case message.Error:
				t.Fatal(m)
			default:
				ok++
			}
		}
		return ok, refused
	}
	for _, table := range []string{"t", "tx"} {
		_, refused := write(table)
		require.Zero(t, refused)
	}
	full := func(want bool) {
		require.Eventually(t, func() bool {
			for _, d := range c.nodes {
				if (d.disk.fullNodes.Load() != nil) != want {
					return false
				}
			}
			return true
		}, 20*time.Second, 10*time.Millisecond)
	}
	disks[1].free.Store(10)
	full(true)
	for _, table := range []string{"t", "tx"} {
		ok, refused := write(table)
		require.NotZero(t, ok)
		require.NotZero(t, refused)
	}
	for _, n := range c.nodes[0].Nodes() {
		require.Equal(t, n.Address == c.addrs[1], n.DiskFull)
	}
	disks[1].free.Store(500)
	full(false)
	for _, table := range []string{"t", "tx"} {
		_, refused := write(table)
		require.Zero(t, refused)
	}
}

// TestCDCDiskFull checks that changes that a node deleted to make room are
// read from another, and that a stream that no node has them for any more
// ends, and does not go on without them.
func TestCDCDiskFull(t *testing.T) {
	var disks []*diskFS
	var ahead atomic.Int64 // of the clock
	now := func() time.Time { return time.Now().Add(time.Duration(ahead.Load())) }
	c := newCDCClusterOn(t, 3, func() vfs.FS {
		disks = append(disks, newDiskFS(500))
		return disks[len(disks)-1]
	}, nil, func(o *Options) {
		o.MinFreeDisk, o.Now = 10, now
		o.Engine = lsm.Options{WALSegmentSize: 32 << 10}
	})
	c.createTable(3, "k int PRIMARY KEY, v text")
	st := c.latest(0)
	st.next(0)
	pos := st.pos
	pad := strings.Repeat("x", 1000)
	const n = 300
	for k := range n {
		c.session(k%3).ok("INSERT INTO ks.t (k, v) VALUES (?, ?)", k, pad)
	}
	require.Len(t, st.next(n), n)
	// (Its position has passed them all once every range moved on, as they do
	// with each heartbeat.)
	for end := time.Now().Add(2 * time.Second); time.Now().Before(end); {
		st.recv()
	}
	for _, d := range c.nodes {
		require.NoError(t, d.Flush())
	}
	// Too young to delete, however full the disk.
	for i, d := range c.nodes {
		require.Eventually(t, func() bool { return d.engine.LogBytes() > 200<<10 }, 10*time.Second, 10*time.Millisecond)
		disks[i].perFile.Store(5)
	}
	disks[0].free.Store(60)
	time.Sleep(2 * diskInterval)
	require.Zero(t, disks[0].deleted.Load())

	ahead.Store(int64(10 * time.Minute))
	dropped := func(i int) {
		require.Eventually(t, func() bool { return disks[i].free.Load() >= 100 || c.nodes[i].engine.LogBytes() < 64<<10 }, 20*time.Second, 10*time.Millisecond)
		require.NotZero(t, disks[i].deleted.Load())
		require.NotZero(t, c.nodes[i].disk.cdcDropped.Load())
	}
	resume := func(node int) *testStream { return c.stream(node, &changestream.StreamRequest{Position: pos}) }
	dropped(0)
	require.Len(t, resume(0).next(n), n)
	disks[1].free.Store(60)
	dropped(1)
	require.Len(t, resume(0).next(n), n)

	// They stay known as missing.
	c.kill(0)
	c.restart(0)
	c.waitConverged()
	require.Len(t, resume(0).next(n), n)

	disks[2].free.Store(60)
	dropped(2)
	err := resume(0).err()
	require.Equal(t, codes.OutOfRange, status.Code(err), "%v", err)
	// One that is far enough goes on.
	c.session(1).ok("INSERT INTO ks.t (k, v) VALUES (1000, 'a')")
	require.Len(t, c.stream(1, &changestream.StreamRequest{Position: st.pos}).next(1), 1)
}

func (c *cdcCluster) session(node int) *session {
	return &session{t: c.t.(*testing.T), d: c.nodes[node], cl: primitive.ConsistencyLevelQuorum}
}

// TestDiskFullJoining: the disk of a node that a range is moving to counts too,
// as it gets the writes.
func TestDiskFullJoining(t *testing.T) {
	nodes := map[string]*cluster.Node{
		"a": {Addr: "a", HostID: "a", Tokens: []int64{0}, Status: cluster.StatusNormal},
		"b": {Addr: "b", HostID: "b", Tokens: []int64{1000}, Status: cluster.StatusJoining},
	}
	tbl := &Table{Keyspace: "ks", Name: "t", Storage: 7}
	s := &Schema{Nodes: nodes, byStorage: map[lsm.TableID]*Table{7: tbl}, Keyspaces: map[string]*Keyspace{
		"ks": {Name: "ks", Replication: map[string]string{"class": "SimpleStrategy", "replication_factor": "1"}}}}
	d := &DB{proxy: &proxy{}}
	d.schema.Store(s)
	pl := placementOf(s)
	d.proxy.place.Store(pl)
	d.proxy.ring.Store(pl.ring)
	d.disk.fullNodes.Store(&map[string]bool{"b": true})
	require.ErrorContains(t, d.checkRoom(7, 500), "node b") // (0, 1000] moves to b
	require.NoError(t, d.checkRoom(7, 2000))
	d.disk.fullNodes.Store(nil)
	require.NoError(t, d.checkRoom(7, 500))
}
