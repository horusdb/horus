// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

package db

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/horusdb/horus/changestream"
)

// pauseExpiry stops the nodes from recording what expires, or lets them again.
func (c *cdcCluster) pauseExpiry(paused bool) {
	for _, d := range c.nodes {
		if d != nil {
			d.expiry.paused.Store(paused)
		}
	}
	if paused {
		time.Sleep(50 * time.Millisecond)
		for _, d := range c.nodes {
			if d == nil {
				continue
			}
			for _, l := range d.expiry.all() {
				require.Eventually(c.t, func() bool { return !l.passing.Load() && !l.scanning.Load() }, 10*time.Second, time.Millisecond)
			}
		}
	}
}

func (x *cdcExpiry) all() (out []*logExpiry) {
	x.mu.Lock()
	defer x.mu.Unlock()
	for _, l := range x.logs {
		out = append(out, l)
	}
	return out
}

// noNotes waits until no node has a note left, nor keeps what expired.
func (c *cdcCluster) noNotes() {
	c.t.Helper()
	left := ""
	require.Eventually(c.t, func() bool {
		left = ""
		for i, d := range c.nodes {
			if d == nil {
				continue
			}
			for id, t := range d.schema.Load().byStorage {
				if t.CDCLog == 0 {
					continue
				}
				d.tableMu.RLock()
				lt, err := d.engine.Table(expiryTables + t.CDCLog)
				if err == nil {
					it, err := lt.NewIter(nil, nil)
					require.NoError(c.t, err)
					for ok := it.First(); ok; ok = it.Next() {
						if isNote(it.Value()) && string(it.Key()) != string(expiryScanned) {
							left += fmt.Sprintf("node %d: %x; ", i, it.Key())
						}
					}
					it.Close()
				}
				d.tableMu.RUnlock()
				if kept := d.expiry.keptFrom(id); kept < time.Now().Unix()-4 {
					left += fmt.Sprintf("node %d keeps from %d; ", i, kept)
				}
			}
		}
		return left == ""
	}, 30*time.Second, 50*time.Millisecond, "%s", &lateText{&left})
}

type lateText struct{ s *string }

func (l *lateText) String() string { return *l.s }

// TestCDCExpiry: what expires is a change, an update or a deletion, once.
func TestCDCExpiry(t *testing.T) {
	t.Parallel()
	c := newCDCCluster(t, 3, nil)
	c.createTable(3, `p int, c int, v int, w text, s text STATIC, m map<text, int>, PRIMARY KEY (p, c)`)
	s := c.latest(1)
	for _, step := range []struct {
		q    []string
		want []string
	}{
		{[]string{`INSERT INTO ks.t (p, c, v, w, m) VALUES (1, 1, 1, 'a', null) USING TTL 1`}, []string{
			`WRITE {p=1 c=1}: {-} -> {p=1 c=1 v=1 w=a}`,
			`DELETE {p=1 c=1}: {p=1 c=1 v=1 w=a} -> {-}`}},
		{[]string{`INSERT INTO ks.t (p, c, v) VALUES (1, 2, 1)`, `UPDATE ks.t USING TTL 1 SET w = 'x' WHERE p = 1 AND c = 2`}, []string{
			`INSERT {p=1 c=2}: {-} -> {p=1 c=2 v=1}`,
			`UPDATE {p=1 c=2}: {p=1 c=2 v=1} -> {p=1 c=2 v=1 w=x}`,
			`UPDATE {p=1 c=2}: {p=1 c=2 v=1 w=x} -> {p=1 c=2 v=1}`}},
		// A row without a marker goes with its last column.
		{[]string{`UPDATE ks.t USING TTL 1 SET v = 1, w = 'x' WHERE p = 1 AND c = 3`}, []string{
			`INSERT {p=1 c=3}: {-} -> {p=1 c=3 v=1 w=x}`,
			`DELETE {p=1 c=3}: {p=1 c=3 v=1 w=x} -> {-}`}},
		{[]string{`UPDATE ks.t USING TTL 1 SET m['a'] = 1 WHERE p = 1 AND c = 2`, `UPDATE ks.t USING TTL 3 SET m['b'] = 2 WHERE p = 1 AND c = 2`}, []string{
			`UPDATE {p=1 c=2}: {p=1 c=2 v=1} -> {p=1 c=2 m={"a": 1} v=1}`,
			`UPDATE {p=1 c=2}: {p=1 c=2 m={"a": 1} v=1} -> {p=1 c=2 m={"a": 1, "b": 2} v=1}`,
			`UPDATE {p=1 c=2}: {p=1 c=2 m={"a": 1, "b": 2} v=1} -> {p=1 c=2 m={"b": 2} v=1}`,
			`UPDATE {p=1 c=2}: {p=1 c=2 m={"b": 2} v=1} -> {p=1 c=2 v=1}`}},
		{[]string{`UPDATE ks.t USING TTL 1 SET s = 'st' WHERE p = 1`}, []string{
			`INSERT STATIC {p=1}: {-} -> {p=1 s=st}`,
			`DELETE STATIC {p=1}: {p=1 s=st} -> {-}`}},
		// Written again, or deleted, before it expires.
		{[]string{`UPDATE ks.t USING TTL 1 SET w = 'y' WHERE p = 1 AND c = 2`, `UPDATE ks.t SET w = 'z' WHERE p = 1 AND c = 2`}, []string{
			`UPDATE {p=1 c=2}: {p=1 c=2 v=1} -> {p=1 c=2 v=1 w=y}`,
			`UPDATE {p=1 c=2}: {p=1 c=2 v=1 w=y} -> {p=1 c=2 v=1 w=z}`}},
		{[]string{`UPDATE ks.t USING TTL 1 SET v = 1 WHERE p = 1 AND c = 4`, `DELETE FROM ks.t WHERE p = 1 AND c >= 4`}, []string{
			`INSERT {p=1 c=4}: {-} -> {p=1 c=4 v=1}`,
			`DELETE {p=1 c=4}: {p=1 c=4 v=1} -> {-}`}},
		// The row's marker alone: nobody sees it go.
		{[]string{`INSERT INTO ks.t (p, c, v) VALUES (1, 5, 1) USING TTL 1`, `UPDATE ks.t SET v = 2 WHERE p = 1 AND c = 5`}, []string{
			`INSERT {p=1 c=5}: {-} -> {p=1 c=5 v=1}`,
			`UPDATE {p=1 c=5}: {p=1 c=5 v=1} -> {p=1 c=5 v=2}`}},
		{[]string{`BEGIN BATCH INSERT INTO ks.t (p, c, v) VALUES (2, 1, 1) USING TTL 1; INSERT INTO ks.t (p, c, v) VALUES (2, 2, 2) USING TTL 1; APPLY BATCH`}, []string{
			`INSERT {p=2 c=1}: {-} -> {p=2 c=1 v=1}`, `INSERT {p=2 c=2}: {-} -> {p=2 c=2 v=2}`,
			`DELETE {p=2 c=1}: {p=2 c=1 v=1} -> {-}`, `DELETE {p=2 c=2}: {p=2 c=2 v=2} -> {-}`}},
	} {
		for _, q := range step.q {
			c.ok(0, one, q)
		}
		require.Equal(t, step.want, s.next(len(step.want)), step.q)
	}
	c.noNotes()
	// Nothing more came, of what was written again: this is the next change.
	c.ok(0, one, `INSERT INTO ks.t (p, c, v, w, m) VALUES (9, 9, 9, null, null)`)
	require.Equal(t, []string{`WRITE {p=9 c=9}: {-} -> {p=9 c=9 v=9}`}, s.next(1))
	require.Empty(t, s.queue)
	c.checkLogs(20)
}

// TestCDCExpiredBefore: a write to a row that expired, and is not recorded
// yet, records both, and "before" is what the change before it left.
func TestCDCExpiredBefore(t *testing.T) {
	t.Parallel()
	c := newCDCCluster(t, 3, nil)
	c.createTable(3, `p int, c int, v int, w text, PRIMARY KEY (p, c)`)
	s := c.latest(1)
	insert := func(k int) {
		c.ok(0, one, fmt.Sprintf(`INSERT INTO ks.t (p, c, v) VALUES (1, %d, 1)`, k))
		c.ok(0, one, fmt.Sprintf(`UPDATE ks.t USING TTL 1 SET w = 'x' WHERE p = 1 AND c = %d`, k))
		s.next(2)
	}
	c.pauseExpiry(true)
	for k := range 4 {
		insert(k)
	}
	c.ok(0, one, `UPDATE ks.t USING TTL 1 SET w = 'x' WHERE p = 1 AND c = 7`)
	c.ok(0, one, `UPDATE ks.t USING TTL 1 SET w = 'x' WHERE p = 1 AND c = 8`)
	s.next(2)
	time.Sleep(2100 * time.Millisecond)
	for _, step := range []struct{ q, want string }{
		{`UPDATE ks.t SET v = 2 WHERE p = 1 AND c = 0`, `UPDATE {p=1 c=0}: {p=1 c=0 v=1 w=x} -> {p=1 c=0 v=2}`},
		{`UPDATE ks.t SET v = 3 WHERE p = 1 AND c = 0`, `UPDATE {p=1 c=0}: {p=1 c=0 v=2} -> {p=1 c=0 v=3}`},
		{`INSERT INTO ks.t (p, c, v, w) VALUES (1, 1, 2, null)`, `WRITE {p=1 c=1}: {-} -> {p=1 c=1 v=2}`},
		{`DELETE FROM ks.t WHERE p = 1 AND c = 2 IF EXISTS`, `DELETE {p=1 c=2}: {p=1 c=2 v=1 w=x} -> {-}`},
		{`INSERT INTO ks.t (p, c, v) VALUES (1, 7, 7) IF NOT EXISTS`, `UPDATE {p=1 c=7}: {p=1 c=7 w=x} -> {p=1 c=7 v=7}`},
		{`DELETE FROM ks.t WHERE p = 1 AND c > 7`, `DELETE {p=1 c=8}: {p=1 c=8 w=x} -> {-}`},
	} {
		c.ok(0, one, step.q)
		require.Equal(t, []string{step.want}, s.next(1), step.q)
	}
	c.pauseExpiry(false)
	require.Equal(t, []string{`UPDATE {p=1 c=3}: {p=1 c=3 v=1 w=x} -> {p=1 c=3 v=1}`}, s.next(1))
	c.noNotes()
	c.ok(0, one, `DELETE FROM ks.t WHERE p = 1 AND c = 99`)
	require.Equal(t, []string{`DELETE {p=1 c=99}: {p=1 c=99} -> {-}`}, s.next(1))
	require.Empty(t, s.queue)
	c.checkLogs(10)
}

// TestCDCExpiryKept: values that expired stay until they are recorded, also
// if every node compacts and restarts meanwhile, and go after.
func TestCDCExpiryKept(t *testing.T) {
	t.Parallel()
	c := newCDCCluster(t, 3, nil)
	c.createTable(3, `p int PRIMARY KEY, v text`)
	c.ok(0, one, `ALTER TABLE ks.t WITH gc_grace_seconds = 0`)
	s := c.latest(1)
	pos := s.pos
	c.pauseExpiry(true)
	c.ok(0, one, `INSERT INTO ks.t (p, v) VALUES (1, 'one') USING TTL 1`)
	time.Sleep(2100 * time.Millisecond)
	compact := func() {
		for _, d := range c.nodes {
			require.NoError(t, d.engine.Flush())
			lt, err := d.engine.Table(d.schema.Load().Keyspaces["ks"].Tables["t"].Storage)
			require.NoError(t, err)
			require.NoError(t, lt.Compact())
		}
	}
	compact()
	for i, d := range c.nodes { // (after a restart, Accord may apply it again)
		require.Equal(t, 1, engineKeys(t, d, "ks", "t"), "node %d", i)
	}
	for i := range c.nodes {
		c.kill(i)
	}
	for i := range c.nodes {
		c.restart(i)
	}
	c.waitConverged()
	s = c.stream(1, &changestream.StreamRequest{Position: pos})
	require.Equal(t, []string{`WRITE {p=1}: {-} -> {p=1 v=one}`, `DELETE {p=1}: {p=1 v=one} -> {-}`}, s.next(2))
	c.noNotes()
	time.Sleep(2 * time.Second)
	compact()
	for i := range c.nodes {
		require.Zero(t, engineKeys(t, c.nodes[i], "ks", "t"), "node %d", i)
	}
}

// TestCDCExpiryFromBefore: rows from before the table captured its changes expire
// too, those that had not then.
func TestCDCExpiryFromBefore(t *testing.T) {
	t.Parallel()
	c := newCDCCluster(t, 3, nil)
	c.ok(0, one, `CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}`)
	c.ok(0, one, `CREATE TABLE ks.t (p int PRIMARY KEY, v int) WITH transactional_mode = 'full'`)
	c.ok(0, one, `INSERT INTO ks.t (p, v) VALUES (1, 1) USING TTL 1`)
	for p := 2; p < 2500; p++ {
		c.ok(0, one, fmt.Sprintf(`INSERT INTO ks.t (p, v) VALUES (%d, %d)`, p, p))
	}
	time.Sleep(1100 * time.Millisecond)
	c.ok(0, one, `INSERT INTO ks.t (p, v) VALUES (0, 0) USING TTL 6`)
	c.ok(0, one, `ALTER TABLE ks.t WITH cdc = true`)
	s := c.latest(1)
	require.Equal(t, []string{`DELETE {p=0}: {p=0 v=0} -> {-}`}, s.next(1))
	c.noNotes()
	require.Empty(t, s.queue)
	// Those of the next log are its own.
	c.ok(0, one, `INSERT INTO ks.t (p, v) VALUES (5, 5) USING TTL 1`)
	c.ok(0, one, `TRUNCATE ks.t`)
	c.ok(0, one, `INSERT INTO ks.t (p, v) VALUES (6, 6) USING TTL 1`)
	require.Equal(t, []string{`WRITE {p=5}: {-} -> {p=5 v=5}`, `TRUNCATED`, `WRITE {p=6}: {-} -> {p=6 v=6}`, `DELETE {p=6}: {p=6 v=6} -> {-}`}, s.next(4))
	c.noNotes()
	for _, d := range c.nodes {
		require.Eventually(t, func() bool {
			n := 0
			for _, id := range d.engine.Tables() {
				if id >= expiryTables {
					n++
				}
			}
			return n == 1
		}, 10*time.Second, 50*time.Millisecond, "the notes of the log that ended")
	}
}

// TestCDCExpiryNodes: another replica records what expires while the first one
// is down, and a node that joined, which got the rows as files, records those
// it is the first of.
func TestCDCExpiryNodes(t *testing.T) {
	t.Parallel()
	c := newCDCCluster(t, 3, nil)
	c.createTable(3, `p int PRIMARY KEY, v int`)
	const n = 60
	expired := func(s *testStream, from int) {
		t.Helper()
		var want []string
		for p := from; p < from+n; p++ {
			want = append(want, fmt.Sprintf(`WRITE {p=%d}: {-} -> {p=%d v=1}`, p, p), fmt.Sprintf(`DELETE {p=%d}: {p=%d v=1} -> {-}`, p, p))
		}
		require.ElementsMatch(t, want, s.next(len(want)))
		require.Empty(t, s.queue)
	}
	insert := func(from, ttl int) {
		for p := from; p < from+n; p++ {
			c.ok(0, one, fmt.Sprintf(`INSERT INTO ks.t (p, v) VALUES (%d, 1) USING TTL %d`, p, ttl))
		}
	}
	s := c.latest(1)
	insert(0, 3)
	c.kill(2)
	expired(s, 0)
	c.restart(2)
	c.waitConverged()
	c.noNotes()

	s = c.latest(1)
	insert(n, 15)
	for _, d := range c.nodes {
		require.NoError(t, d.engine.Flush()) // so that it gets them as files
	}
	c.mu.Lock()
	i := c.add()
	c.mu.Unlock()
	c.restart(i)
	c.waitConverged()
	expired(s, n)
	c.noNotes()
	c.checkLogs(4 * n)
}
