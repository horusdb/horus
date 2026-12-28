// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

package db

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/datastax/go-cassandra-native-protocol/message"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/horusdb/horus/changestream"
)

func (c *cdcCluster) createUnordered(rf int, def string) {
	c.ok(0, one, fmt.Sprintf(`CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': %d}`, rf))
	c.ok(0, one, `CREATE TABLE ks.t (`+def+`) WITH cdc = true`)
}

// TestCDCUnordered: what each kind of statement records with cdc = true, on
// each replica.
func TestCDCUnordered(t *testing.T) {
	c := newCDCCluster(t, 3, nil)
	c.createUnordered(3, `p int, c int, v int, w text, s text STATIC, m map<text, int>, PRIMARY KEY (p, c)`)
	var streams []*testStream
	for i := range c.nodes {
		streams = append(streams, c.latest(i)) // (each reads its own node)
	}
	for _, step := range []struct {
		q    string
		want []string
	}{
		{`INSERT INTO ks.t (p, c, v) VALUES (1, 1, 10)`, []string{`INSERT {p=1 c=1}: {-} -> {p=1 c=1 v=10}`}},
		{`UPDATE ks.t SET w = 'x' WHERE p = 1 AND c = 1`, []string{`UPDATE {p=1 c=1}: {p=1 c=1 v=10} -> {p=1 c=1 v=10 w=x}`}},
		{`UPDATE ks.t SET s = 'st' WHERE p = 1`, []string{`INSERT STATIC {p=1}: {-} -> {p=1 s=st}`}},
		{`UPDATE ks.t SET m = {'a': 1} WHERE p = 1 AND c = 2`, []string{`INSERT {p=1 c=2}: {-} -> {p=1 c=2 m={"a": 1}}`}},
		{`UPDATE ks.t SET m = m - {'a'} WHERE p = 1 AND c = 2`, []string{`DELETE {p=1 c=2}: {p=1 c=2 m={"a": 1}} -> {-}`}},
		{`DELETE FROM ks.t WHERE p = 1 AND c = 77`, nil},
		// (One with a condition is a transaction, on any table.)
		{`UPDATE ks.t SET v = 11 WHERE p = 1 AND c = 1 IF v = 10`, []string{`UPDATE {p=1 c=1}: {p=1 c=1 v=10 w=x} -> {p=1 c=1 v=11 w=x}`}},
		{`DELETE w FROM ks.t WHERE p = 1 AND c = 1`, []string{`UPDATE {p=1 c=1}: {p=1 c=1 v=11 w=x} -> {p=1 c=1 v=11}`}},
		{`BEGIN BATCH INSERT INTO ks.t (p, c, v) VALUES (1, 4, 40); INSERT INTO ks.t (p, c, v) VALUES (1, 5, 50); APPLY BATCH`, []string{
			`INSERT {p=1 c=4}: {-} -> {p=1 c=4 v=40}`, `INSERT {p=1 c=5}: {-} -> {p=1 c=5 v=50}`}},
		{`DELETE FROM ks.t WHERE p = 1 AND c >= 4`, []string{`DELETE {p=1 c=4}: {p=1 c=4 v=40} -> {-}`, `DELETE {p=1 c=5}: {p=1 c=5 v=50} -> {-}`}},
		// All the columns: the row before is known all the same.
		{`INSERT INTO ks.t (p, c, v, w, m) VALUES (1, 1, 12, 'y', null)`, []string{`UPDATE {p=1 c=1}: {p=1 c=1 v=11} -> {p=1 c=1 v=12 w=y}`}},
		// Older than what there is: only what it changes is told.
		{`INSERT INTO ks.t (p, c, v, w) VALUES (1, 1, 0, 'old') USING TIMESTAMP 1`, nil},
		{`UPDATE ks.t USING TIMESTAMP 5 SET v = 1, w = 'a' WHERE p = 2 AND c = 1`, []string{`INSERT {p=2 c=1}: {-} -> {p=2 c=1 v=1 w=a}`}},
		{`UPDATE ks.t USING TIMESTAMP 4 SET v = 0, m = {'k': 1} WHERE p = 2 AND c = 1`, []string{`UPDATE {p=2 c=1}: {p=2 c=1 v=1 w=a} -> {p=2 c=1 m={"k": 1} v=1 w=a}`}},
		{`DELETE FROM ks.t USING TIMESTAMP 4 WHERE p = 2 AND c = 1`, []string{`UPDATE {p=2 c=1}: {p=2 c=1 m={"k": 1} v=1 w=a} -> {p=2 c=1 v=1 w=a}`}},
		{`UPDATE ks.t USING TIMESTAMP 5 SET v = 1 WHERE p = 2 AND c = 1`, nil}, // again
		{`DELETE FROM ks.t WHERE p = 1`, []string{`DELETE STATIC {p=1}: {p=1 s=st} -> {-}`, `DELETE {p=1 c=1}: {p=1 c=1 v=12 w=y} -> {-}`}},
		{`INSERT INTO ks.t (p, c, v) VALUES (3, 1, 1) USING TTL 1`, []string{`INSERT {p=3 c=1}: {-} -> {p=3 c=1 v=1}`, `DELETE {p=3 c=1}: {p=3 c=1 v=1} -> {-}`}},
		{`TRUNCATE ks.t`, []string{`TRUNCATED`}},
		{`UPDATE ks.t SET v = 1 WHERE p = 1 AND c = 1`, []string{`INSERT {p=1 c=1}: {-} -> {p=1 c=1 v=1}`}},
	} {
		if e, bad := c.exec(rand.IntN(3), all, step.q).(message.Error); bad {
			t.Fatalf("%s: %s", step.q, e.GetErrorMessage())
		}
		for i, s := range streams {
			if len(step.want) > 0 {
				require.Equal(t, step.want, s.next(len(step.want)), "%s: node %d", step.q, i)
			}
		}
	}
}

// TestCDCUnorderedRefused: what does not go with cdc = true.
func TestCDCUnorderedRefused(t *testing.T) {
	c := newCDCCluster(t, 1, nil)
	c.createUnordered(1, `p int PRIMARY KEY, v int`)
	for q, why := range map[string]string{
		`ALTER TABLE ks.t WITH cdc = 'order' AND transactional_mode = 'full'`:                          "cdc = false first",
		`ALTER TABLE ks.t WITH transactional_mode = 'full'`:                                            "cdc = false first",
		`CREATE TABLE ks.a (p int PRIMARY KEY) WITH cdc = true AND transactional_mode = 'full'`:        "use cdc = 'order'",
		`CREATE TABLE ks.a (p int PRIMARY KEY) WITH cdc = true AND transactional_mode = 'mixed_reads'`: "transactional_mode 'off'",
		`CREATE TABLE ks.a (p int PRIMARY KEY, n counter) WITH cdc = true`:                             "counter",
	} {
		e, ok := c.exec(0, one, q).(message.Error)
		require.True(t, ok, q)
		require.Contains(t, e.GetErrorMessage(), why, q)
	}
	err := c.stream(0, &changestream.StreamRequest{Transactions: true}).err()
	require.Equal(t, codes.InvalidArgument, status.Code(err), err)
	require.Contains(t, strings.Join(c.values(0, one, `DESCRIBE TABLE ks.t`), " "), "cdc = true")
	c.ok(0, one, `ALTER TABLE ks.t WITH cdc = false`)
	c.ok(0, one, `ALTER TABLE ks.t WITH cdc = 'order' AND transactional_mode = 'full'`)
}

// tableFollower keeps a copy of ks.t (p, c, v) from a stream, resumed from its
// last position whenever it breaks.
type tableFollower struct {
	c      *cdcCluster
	cancel context.CancelFunc
	done   chan struct{}

	mu    sync.Mutex
	rows  map[string]string
	moved time.Time // when a position last came
	nodes map[string]bool
	n     int
}

func (c *cdcCluster) keepCopy(start changestream.Start) *tableFollower {
	ctx, cancel := context.WithCancel(context.Background())
	f := &tableFollower{c: c, cancel: cancel, done: make(chan struct{}), rows: map[string]string{}, nodes: map[string]bool{}}
	c.t.Cleanup(func() { cancel(); <-f.done })
	go func() {
		defer close(f.done)
		var pos *changestream.Position
		rng := rand.New(rand.NewPCG(1, 2))
		for ctx.Err() == nil {
			_, d := c.node(rng)
			sctx, stop := context.WithCancel(ctx)
			s, err := c.client(d).Stream(sctx, &changestream.StreamRequest{Tables: selects("t"), Start: start, Position: pos})
			for err == nil {
				var r *changestream.StreamResponse
				if r, err = s.Recv(); err != nil {
					break
				}
				f.apply(r)
				pos = r.Position
				if rng.IntN(200) == 0 {
					break // the client starts again
				}
			}
			stop()
			if code := status.Code(err); err != nil && (code == codes.OutOfRange || code == codes.InvalidArgument) {
				c.t.Errorf("the stream: %v", err)
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
	}()
	return f
}

func (f *tableFollower) apply(r *changestream.StreamResponse) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.moved = time.Now()
	for _, p := range r.Position.Parts {
		for _, rg := range p.Ranges {
			f.nodes[rg.Node] = true
		}
	}
	text := func(r string, n int) string {
		var out []string
		for _, f := range rowFields(r)[:n] {
			out = append(out, f.value)
		}
		return strings.Join(out, " ")
	}
	for _, t := range r.Tables {
		if t.Event == changestream.Event_TRUNCATED {
			clear(f.rows)
		}
		for _, ch := range t.Changes {
			f.n++
			if ch.After == "" {
				delete(f.rows, text(ch.Before, 2))
			} else {
				f.rows[text(ch.After, 2)] = text(ch.After, 3)
			}
		}
	}
}

func (f *tableFollower) copy() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := []string{}
	for _, r := range f.rows {
		out = append(out, r)
	}
	sort.Strings(out)
	return out
}

// same waits until the copy is what the table has.
func (f *tableFollower) same() {
	f.c.t.Helper()
	var want, got []string
	if !assertEventually(60*time.Second, func() bool {
		i, _ := f.c.node(rand.New(rand.NewPCG(3, 4)))
		m, ok := f.c.exec(i, quorum, `SELECT p, c, v FROM ks.t`).(*message.RowsResult)
		if !ok {
			return false
		}
		want = []string{}
		for _, r := range m.Data {
			want = append(want, fmt.Sprintf("%d %d %d", int32At(r[0]), int32At(r[1]), int32At(r[2])))
		}
		sort.Strings(want)
		got = f.copy()
		return slices.Equal(want, got)
	}) {
		require.Equal(f.c.t, want, got, "the copy is not the table")
	}
	require.NotEmpty(f.c.t, want)
}

func int32At(b []byte) int32 {
	return int32(b[0])<<24 | int32(b[1])<<16 | int32(b[2])<<8 | int32(b[3])
}

func assertEventually(d time.Duration, f func() bool) bool {
	for end := time.Now().Add(d); time.Now().Before(end); time.Sleep(50 * time.Millisecond) {
		if f() {
			return true
		}
	}
	return false
}

// writeRandomly writes the table from several clients, until stopped.
func (c *cdcCluster) writeRandomly(workers int) (stop func()) {
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	for w := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(uint64(w), 9))
			for i := 0; ctx.Err() == nil; i++ {
				_, d := c.node(rng)
				p, r, v := rng.IntN(20), rng.IntN(5), w*1_000_000+i
				q := fmt.Sprintf(`UPDATE ks.t SET v = %d WHERE p = %d AND c = %d`, v, p, r)
				switch rng.IntN(10) {
				case 0:
					q = fmt.Sprintf(`DELETE FROM ks.t WHERE p = %d AND c = %d`, p, r)
				case 1:
					q = fmt.Sprintf(`DELETE FROM ks.t WHERE p = %d AND c > %d`, p, r)
				case 2, 3, 4:
					q = fmt.Sprintf(`INSERT INTO ks.t (p, c, v) VALUES (%d, %d, %d)`, p, r, v)
				}
				if pr, err := d.Prepare("", q); err == nil {
					d.Execute(pr, &RequestOptions{Consistency: quorum}) // (some fail)
				}
			}
		}()
	}
	return func() { cancel(); wg.Wait() }
}

func switchSoon(o *ClusterOptions) { o.CDCSwitchAfter = 200 * time.Millisecond }

// TestCDCUnorderedKills: clients that apply what they receive in order end with
// the table's rows, though replicas get writes in different orders, or late,
// and those that streams read from stop.
func TestCDCUnorderedKills(t *testing.T) {
	c := newCDCCluster(t, 3, switchSoon)
	c.createUnordered(3, `p int, c int, v int, PRIMARY KEY (p, c)`)
	latest := c.keepCopy(changestream.Start_START_LATEST)
	require.True(t, assertEventually(10*time.Second, func() bool { latest.mu.Lock(); defer latest.mu.Unlock(); return !latest.moved.IsZero() }))
	stop := c.writeRandomly(6)
	time.Sleep(300 * time.Millisecond)
	copies := c.keepCopy(changestream.Start_START_COPY)
	for i := range 6 {
		c.kill(i % 3)
		time.Sleep(time.Duration(300+100*i) * time.Millisecond)
		c.restart(i % 3)
		c.waitConverged()
	}
	stop()
	latest.same()
	copies.same()
	t.Logf("%d and %d changes, from %d nodes", latest.n, copies.n, len(latest.nodes))
	require.Greater(t, len(latest.nodes), 1, "no stream went on with another replica")
}

// TestCDCUnorderedRepair: what a replica missed and only a repair brings it is
// a change there.
func TestCDCUnorderedRepair(t *testing.T) {
	for _, incremental := range []bool{false, true} {
		t.Run(fmt.Sprintf("incremental %v", incremental), func(t *testing.T) {
			c := newCDCCluster(t, 3, func(o *ClusterOptions) { o.CDCSwitchAfter, o.DisableHints = time.Hour, true })
			c.createUnordered(3, `p int, c int, v int, PRIMARY KEY (p, c)`)
			s := c.latest(0)
			refuse := true
			c.nodes[0].proxy.testRefuseMutations.Store(&refuse)
			c.ok(1, quorum, `INSERT INTO ks.t (p, c, v) VALUES (1, 1, 1)`)
			c.ok(1, quorum, `INSERT INTO ks.t (p, c, v) VALUES (2, 2, 2)`)
			time.Sleep(200 * time.Millisecond)
			c.nodes[0].proxy.testRefuseMutations.Store(nil)
			require.Empty(t, s.queue)
			var err error
			if incremental {
				_, err = c.nodes[1].RepairIncremental("ks")
			} else {
				_, err = c.nodes[1].Repair("ks")
			}
			require.NoError(t, err)
			got := s.next(2)
			sort.Strings(got)
			require.Equal(t, []string{`INSERT {p=1 c=1}: {-} -> {p=1 c=1 v=1}`, `INSERT {p=2 c=2}: {-} -> {p=2 c=2 v=2}`}, got)
		})
	}
}

// TestCDCUnorderedMoves: streams go on as nodes join and leave.
func TestCDCUnorderedMoves(t *testing.T) {
	c := newCDCCluster(t, 3, switchSoon)
	c.createUnordered(2, `p int, c int, v int, PRIMARY KEY (p, c)`)
	f := c.keepCopy(changestream.Start_START_COPY)
	stop := c.writeRandomly(4)
	time.Sleep(500 * time.Millisecond)
	c.mu.Lock()
	i := c.add()
	c.mu.Unlock()
	c.restart(i)
	c.waitConverged()
	time.Sleep(500 * time.Millisecond)
	leaving := c.nodes[1]
	for try := 0; ; try++ {
		c.nodes[0].proxy.cms.CatchUp(c.addrs[i])
		err := leaving.Decommission()
		if err == nil {
			break
		}
		require.Less(t, try, 20, err)
		time.Sleep(200 * time.Millisecond)
	}
	c.kill(1)
	time.Sleep(500 * time.Millisecond)
	stop()
	f.same()
}
