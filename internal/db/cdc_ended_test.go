// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

package db

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/datastax/go-cassandra-native-protocol/message"
	"github.com/horusdb/horus/changestream"
	"github.com/horusdb/horus/internal/storage/lsm"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// refuse has a node refuse the Accord messages of others that no is true of.
func (c *cdcCluster) refuse(i int, no func(kind string) bool) {
	c.nodes[i].proxy.testAccord.Store(&no)
}

// TestCDCEndedUnfinished: a transaction that only its coordinator applied,
// before it died, is finished by the others with the same outcome, though its
// table was truncated or dropped meanwhile: also what it wrote to another
// table.
func TestCDCEndedUnfinished(t *testing.T) {
	for _, stmt := range []string{`TRUNCATE ks.t0`, `DROP TABLE ks.t0`, `DROP KEYSPACE ks2`, `DROP TYPE ks2.u`} {
		for _, restart := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s restart=%t", stmt, restart), func(t *testing.T) {
				testCDCEndedUnfinished(t, stmt, restart)
			})
		}
	}
}

func testCDCEndedUnfinished(t *testing.T, stmt string, restart bool) {
	c := newCDCCluster(t, 3, nil)
	c.createTables(3, 2, cdcTestTable)
	c.ok(0, one, `CREATE KEYSPACE ks2 WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}`)
	c.ok(0, one, `CREATE TYPE ks2.u (a int)`)
	c.ok(0, one, `CREATE TABLE ks2.t (p int, c int, v int, u frozen<u>, PRIMARY KEY (p, c)) WITH transactional_mode = 'full' AND cdc = 'order'`)
	first, let := "ks.t0", ""
	switch stmt {
	case `DROP KEYSPACE ks2`:
		first = "ks2.t"
	case `DROP TYPE ks2.u`: // after the table, by a type the statement names
		first, let = "ks2.t", `LET r = (SELECT mask_null((frozen<u>) {a: 1}) AS m FROM ks2.t WHERE p = 1 AND c = 1); `
	}
	c.ok(0, quorum, `INSERT INTO `+first+` (p, c, v) VALUES (1, 1, 1)`)
	id := func(ks, name string) lsm.TableID {
		tb, err := c.nodes[1].schema.Load().table(ks, name)
		require.NoError(t, err)
		return tb.Storage
	}
	other := id("ks", "t1")
	old := id("ks", "t0")
	if first == "ks2.t" {
		old = id("ks2", "t")
	}
	rows := func(d *DB, id lsm.TableID) (n int) {
		lt, err := d.engine.Table(id)
		require.NoError(t, err)
		it, err := lt.NewIter(nil, nil)
		require.NoError(t, err)
		defer it.Close()
		for ok := it.First(); ok; ok = it.Next() {
			n++
		}
		return n
	}
	require.Eventually(t, func() bool { return rows(c.nodes[0], old) > 0 && rows(c.nodes[1], old) > 0 }, 10*time.Second, 10*time.Millisecond)
	before := rows(c.nodes[2], other)
	var silent atomic.Bool
	refuse := func() {
		for i := range 2 {
			c.refuse(i, func(kind string) bool { return kind == "Apply" || silent.Load() })
		}
	}
	refuse()
	done := make(chan struct{})
	go func() {
		defer close(done)
		c.exec(2, quorum, fmt.Sprintf(`BEGIN TRANSACTION %sUPDATE %s SET v += 1 WHERE p = 1 AND c = 1; INSERT INTO ks.t1 (p, c, v) VALUES (1, 1, 1); COMMIT TRANSACTION`, let, first))
	}()
	require.Eventually(t, func() bool { return rows(c.nodes[2], other) > before }, 10*time.Second, time.Millisecond)
	silent.Store(true)
	<-done
	c.kill(2)
	require.Zero(t, rows(c.nodes[0], other)+rows(c.nodes[1], other))
	if let != "" {
		c.ok(0, one, `DROP TABLE ks2.t`)
	}
	c.ok(0, one, stmt)
	epoch := c.nodes[0].schema.Load().Epoch
	require.Eventually(t, func() bool { return c.nodes[1].schema.Load().Epoch >= epoch }, 10*time.Second, 10*time.Millisecond)
	if restart {
		// What they knew of the metadata before is gone.
		for i := range 2 {
			c.kill(i)
			c.restart(i)
			refuse()
		}
	}
	silent.Store(false)
	for i := range 2 {
		c.refuse(i, func(string) bool { return false })
	}
	// The next transaction on the partition waits for it to be finished.
	require.Eventually(t, func() bool {
		_, bad := c.exec(0, quorum, `INSERT INTO ks.t1 (p, c, v) VALUES (1, 2, 1)`).(message.Error)
		return !bad
	}, 60*time.Second, 10*time.Millisecond)
	c.restart(2)
	c.waitConverged()
	require.Eventually(t, func() bool {
		return !slices.ContainsFunc(c.nodes, func(d *DB) bool { return rows(d, other) != 2 })
	}, 30*time.Second, 50*time.Millisecond, "a replica lacks the row the others have")
	c.checkLogs(3)
	// Then the old rows go.
	require.Eventually(t, func() bool {
		return !slices.ContainsFunc(c.nodes, func(d *DB) bool { _, err := d.engine.Table(old); return !errors.Is(err, lsm.ErrUnknownTable) })
	}, 30*time.Second, 50*time.Millisecond, "the storage of a table that is no more was not freed")
}

// TestCDCForgetMatched: a table that match found begins again after
// OUT_OF_RANGE, as the request says, though it was truncated, or created,
// while the client was away.
func TestCDCForgetMatched(t *testing.T) {
	c := newCDCCluster(t, 3, func(o *ClusterOptions) { o.CDCRetention = time.Second })
	c.createTables(3, 2, cdcTestTable)
	insert := func(name string, p int) string {
		c.ok(0, quorum, fmt.Sprintf(`INSERT INTO ks.%s (p, c, v) VALUES (%d, 1, 1)`, name, p))
		return fmt.Sprintf("{-} -> {p=%d c=1 v=1}", p)
	}
	insert("t0", 1)
	insert("t1", 1)
	open := func(start changestream.Start, pos *changestream.Position) *testStream {
		return c.stream(0, &changestream.StreamRequest{Start: start, Position: pos, Tables: []*changestream.TableRequest{{Match: `ks\.t\d`}}})
	}
	s := open(changestream.Start_START_COPY, nil)
	for !s.copied {
		s.recv()
	}
	saved := s.pos
	c.ok(0, one, `TRUNCATE ks.t0`)
	c.createAgain(2, cdcTestTable)
	insert("t0", 2)
	insert("t2", 2)
	time.Sleep(3 * time.Second)
	for _, start := range []changestream.Start{changestream.Start_START_COPY, changestream.Start_START_LATEST} {
		pos := proto.Clone(saved).(*changestream.Position)
		for range 3 {
			err := open(start, pos).err()
			require.Equal(t, codes.OutOfRange, status.Code(err), err)
			name := regexp.MustCompile(`ks\.(t\d) `).FindStringSubmatch(err.Error())[1]
			require.Equal(t, name != "t2", pos.Forget("ks", name)) // (t2 is new to it)
		}
		s := open(start, pos)
		if start == changestream.Start_START_COPY {
			require.ElementsMatch(t, []string{"t0: COPY {p=2 c=1}: {-} -> {p=2 c=1 v=1}", "t1: COPY {p=1 c=1}: {-} -> {p=1 c=1 v=1}",
				"t2: COPY {p=2 c=1}: {-} -> {p=2 c=1 v=1}"}, s.next(3))
		} else {
			s.recv()
			want := []string{}
			for _, name := range []string{"t0", "t1", "t2"} {
				want = append(want, name+": WRITE {p=9 c=1}: "+insert(name, 9))
			}
			require.ElementsMatch(t, want, s.next(3))
		}
		require.Len(t, slices.DeleteFunc(s.pos.Parts, func(p *changestream.Position_Part) bool { return len(p.Ranges) > 0 }), 0)
	}
}

// TestCDCForgetSince: so does one of a position that is only a time.
func TestCDCForgetSince(t *testing.T) {
	c := newCDCCluster(t, 3, nil)
	c.createTables(3, 2, cdcTestTable)
	c.ok(0, quorum, `INSERT INTO ks.t0 (p, c, v) VALUES (1, 1, 1)`)
	c.ok(0, quorum, `INSERT INTO ks.t1 (p, c, v) VALUES (1, 1, 1)`)
	pos := since(time.Now().UnixMicro())
	require.True(t, pos.Forget("ks", "t0"))
	require.False(t, pos.Forget("ks", "t0"), "again")
	require.Len(t, pos.Parts, 2)
	s := c.stream(0, &changestream.StreamRequest{Position: pos, Tables: selects("t0", "t1")})
	require.Equal(t, []string{"t0: COPY {p=1 c=1}: {-} -> {p=1 c=1 v=1}"}, s.next(1))
	c.ok(0, quorum, `INSERT INTO ks.t1 (p, c, v) VALUES (2, 1, 1)`)
	require.Equal(t, []string{"t1: WRITE {p=2 c=1}: {-} -> {p=2 c=1 v=1}"}, s.next(1))
}

// TestCDCSinceLater: a stream from a time a little in the future has no
// change from before, no rows, and no word of a TRUNCATE before, also if
// capture stops and starts again meanwhile.
func TestCDCSinceLater(t *testing.T) {
	truncate := []string{`TRUNCATE ks.t0`}
	restart := []string{`ALTER TABLE ks.t0 WITH cdc = false`, `ALTER TABLE ks.t0 WITH cdc = 'order'`}
	for _, m := range []struct {
		transactions bool
		stmts        []string
	}{{false, truncate}, {true, truncate}, {false, restart}} {
		transactions := m.transactions
		t.Run(fmt.Sprintf("%s transactions=%t", m.stmts[0], transactions), func(t *testing.T) {
			c := newCDCCluster(t, 3, nil)
			c.createTables(3, 1, cdcTestTable)
			at := time.Now().Add(4 * time.Second)
			s := c.stream(0, &changestream.StreamRequest{Tables: selects("t0"), Position: since(at.UnixMicro()), Transactions: transactions})
			stop := make(chan struct{})
			var wg sync.WaitGroup
			wg.Go(func() {
				for i := 0; ; i++ {
					select {
					case <-stop:
						return
					case <-time.After(50 * time.Millisecond):
					}
					if i == 20 {
						for _, stmt := range m.stmts {
							c.ok(0, one, stmt)
						}
					}
					c.ok(0, quorum, `INSERT INTO ks.t0 (p, c, v) VALUES (?, 1, 1)`, i)
				}
			})
			defer wg.Wait()
			defer close(stop)
			resumed := false
			for got := 0; got < 5; {
				r, err := s.s.Recv()
				require.NoError(t, err)
				for _, tb := range r.Tables {
					// (Capture may not have started again yet.)
					require.Contains(t, []changestream.Event{0, changestream.Event_CAPTURE_STOPPED}, tb.Event)
					for _, ch := range tb.Changes {
						require.NotEqual(t, changestream.Operation_COPY, ch.Operation)
						require.GreaterOrEqual(t, ch.Timestamp, at.UnixMicro())
						got++
					}
				}
				if !resumed && time.Now().After(at.Add(-2*time.Second)) {
					resumed = true // the position has the time as well
					s = c.stream(1, &changestream.StreamRequest{Tables: selects("t0"), Position: r.Position, Transactions: transactions})
				}
			}
		})
	}
}

// TestCDCSinceMissed: a client that asked for a time at which the table's
// changes were not captured is told so, though capture stopped before, and
// some ranges of its position were read to the end of the log then.
func TestCDCSinceMissed(t *testing.T) {
	c := newCDCCluster(t, 3, nil)
	c.createTables(1, 1, cdcTestTable)
	at := time.Now().Add(4 * time.Second)
	req := &changestream.StreamRequest{Start: changestream.Start_START_LATEST, Tables: selects("t0"), Position: since(at.UnixMicro())}
	s := c.stream(0, req)
	s.recv()
	c.kill(2) // its ranges stay behind
	c.ok(0, one, `ALTER TABLE ks.t0 WITH cdc = false`)
	end := c.nodes[0].schema.Load().Epoch
	ranges := func() (ended, behind int) {
		for _, p := range s.pos.GetParts() {
			for _, r := range p.Ranges {
				if r.Epoch >= end {
					ended++
				} else {
					behind++
				}
			}
		}
		return ended, behind
	}
	for ended, _ := ranges(); ended == 0; ended, _ = ranges() {
		s.recv()
	}
	_, behind := ranges()
	require.NotZero(t, behind)
	req.Position = s.pos
	require.True(t, time.Now().Before(at), "too slow to test it")
	time.Sleep(time.Until(at) + 100*time.Millisecond)
	c.ok(0, one, `ALTER TABLE ks.t0 WITH cdc = 'order'`)
	c.restart(2)
	s = c.stream(0, req)
	require.Eventually(t, func() bool {
		r, err := s.s.Recv()
		require.NoError(t, err)
		return slices.ContainsFunc(r.Tables, func(tb *changestream.TableChanges) bool {
			return tb.Event == changestream.Event_CAPTURE_STOPPED
		})
	}, 15*time.Second, time.Millisecond, "changes were missed without a word")
}
