// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

package db

import (
	"fmt"
	"math/rand/v2"
	"slices"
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

// TestCDCWhere: a stream has the rows its WHERE selects, as if the table had
// no others.
func TestCDCWhere(t *testing.T) {
	c := newCDCCluster(t, 1, nil)
	c.createTable(1, `p int, c int, state text, n int, s int STATIC, tags set<text>, PRIMARY KEY (p, c)`)
	open := func(where string, start changestream.Start, pos *changestream.Position) *testStream {
		return c.stream(0, &changestream.StreamRequest{Start: start, Position: pos, Tables: []*changestream.TableRequest{{Select: `SELECT n FROM ks.t WHERE ` + where}}})
	}
	c.ok(0, one, `INSERT INTO ks.t (p, c, state, n) VALUES (9, 1, 'paid', 1)`)
	c.ok(0, one, `INSERT INTO ks.t (p, c, state, n) VALUES (9, 2, 'new', 1)`)
	c.ok(0, one, `UPDATE ks.t SET s = 1 WHERE p = 9`)
	s := open(`state = 'paid' AND p IN (1, 9)`, changestream.Start_START_COPY, nil)
	require.Equal(t, []string{"COPY STATIC {p=9}: {-} -> {p=9}", "COPY {p=9 c=1}: {-} -> {p=9 c=1 n=1}"}, s.next(2))
	for !s.copied {
		s.recv()
	}
	many := open(`c >= 2 AND tags CONTAINS 'x'`, changestream.Start_START_LATEST, nil)
	many.recv()
	for _, q := range []string{
		`INSERT INTO ks.t (p, c, state, n) VALUES (1, 1, 'new', 1)`,  // not selected
		`UPDATE ks.t SET state = 'paid' WHERE p = 1 AND c = 1`,       // now it is
		`UPDATE ks.t SET n = 2 WHERE p = 1 AND c = 1`,                // still
		`UPDATE ks.t SET state = 'done' WHERE p = 1 AND c = 1`,       // no more
		`DELETE FROM ks.t WHERE p = 1 AND c = 1`,                     // (of a row it may have known)
		`INSERT INTO ks.t (p, c, state, n) VALUES (2, 1, 'paid', 1)`, // another partition
		`UPDATE ks.t SET s = 2 WHERE p = 2`,
		`UPDATE ks.t SET s = 3 WHERE p = 1`,
		`UPDATE ks.t SET tags = {'x', 'y'}, n = 5 WHERE p = 7 AND c = 2`,
		`UPDATE ks.t SET tags = {'x', 'y'}, n = 5 WHERE p = 7 AND c = 1`,
		`INSERT INTO ks.t (p, c, state, n) VALUES (1, 3, 'paid', 3)`,
	} {
		c.ok(0, one, q)
	}
	require.Equal(t, []string{
		"INSERT {p=1 c=1}: {-} -> {p=1 c=1 n=1}",
		"UPDATE {p=1 c=1}: {p=1 c=1 n=1} -> {p=1 c=1 n=2}",
		"DELETE {p=1 c=1}: {p=1 c=1 n=2} -> {-}",
		"DELETE {p=1 c=1}: {p=1 c=1} -> {-}",
		"INSERT STATIC {p=1}: {-} -> {p=1}",
		"INSERT {p=1 c=3}: {-} -> {p=1 c=3 n=3}",
	}, s.next(6))
	require.Empty(t, s.queue)
	// (Static rows of every partition: any may have rows it selects.)
	require.Equal(t, []string{"UPDATE STATIC", "INSERT STATIC", "INSERT {p=7 c"}[1:], func() (out []string) {
		for _, x := range many.next(3) {
			if out = append(out, x[:13]); len(out) > 1 && out[len(out)-1] == out[len(out)-2] {
				out = out[1:]
			}
		}
		return out
	}())

	// A column added since: rows from before do not have it.
	pos := s.pos
	c.ok(0, one, `INSERT INTO ks.t (p, c, n) VALUES (1, 4, 4)`)
	c.ok(0, one, `ALTER TABLE ks.t ADD extra int`)
	c.ok(0, one, `UPDATE ks.t SET extra = 7 WHERE p = 1 AND c = 4`)
	s = open(`extra > 6 ALLOW FILTERING`, changestream.Start_START_LATEST, pos)
	require.Equal(t, []string{"INSERT {p=1 c=4}: {-} -> {p=1 c=4 n=4}"}, s.next(1))

	for _, bad := range []string{
		`s = 1`, `nope = 1`, `n = 'x'`, `n = null`, `n = ?`, `token(p) > 1`, `(c) > (1)`, `state LIKE 'a%'`, `n CONTAINS 1`, `n = 1 LIMIT 3`,
	} {
		err := open(bad, changestream.Start_START_LATEST, nil).err()
		require.Equal(t, codes.InvalidArgument, status.Code(err), "%s: %v", bad, err)
	}
	// The column goes: the stream says so, instead of sending nothing.
	c.ok(0, one, `ALTER TABLE ks.t DROP extra`)
	err := s.err()
	require.Equal(t, codes.InvalidArgument, status.Code(err), err)
	require.Contains(t, err.Error(), "extra")
}

// TestCDCMatch: tables are found by their names, also those made while the
// stream runs, and while it does not.
func TestCDCMatch(t *testing.T) {
	c := newCDCCluster(t, 3, nil)
	c.createTables(3, 2, cdcTestTable)
	create := func(name string) {
		c.ok(0, one, `CREATE TABLE ks.`+name+` (`+cdcTestTable+`) WITH transactional_mode = 'full' AND cdc = true`)
	}
	insert := func(name string, v int) string {
		c.ok(rand.IntN(3), quorum, fmt.Sprintf(`INSERT INTO ks.%s (p, c, v) VALUES (%d, 1, %d)`, name, v, v))
		return fmt.Sprintf("%s: WRITE {p=%d c=1}: {-} -> {p=%d c=1 v=%d}", name, v, v, v)
	}
	create("other")
	c.ok(0, one, `CREATE TABLE ks.t8 (`+cdcTestTable+`)`) // without cdc
	for _, start := range []changestream.Start{changestream.Start_START_LATEST, changestream.Start_START_COPY} {
		t.Run(start.String(), func(t *testing.T) {
			open := func(pos *changestream.Position) *testStream {
				return c.stream(rand.IntN(3), &changestream.StreamRequest{Start: start, Position: pos, Tables: []*changestream.TableRequest{{Match: `ks\.t\d`}}})
			}
			s := open(nil)
			s.recv()
			for !s.copied {
				s.recv()
			}
			require.Len(t, s.schema, 2)
			s.queue = nil
			n := int(start)*100 + 10
			insert("other", n)
			want := []string{insert("t0", n), insert("t1", n)}
			require.ElementsMatch(t, want, s.next(2))
			// Made while it runs.
			create("t2")
			want = []string{insert("t2", n+1)}
			require.Equal(t, want, s.next(1))
			// Made, and one gone again, while it does not.
			create("t3")
			want = []string{insert("t3", n+2), "t3: DROPPED", insert("t0", n+2)}
			c.ok(0, one, `DROP TABLE ks.t3`)
			s = open(s.pos)
			require.ElementsMatch(t, want, s.next(3))
			// Dropped: it is of the stream no more, until it is there again.
			c.ok(0, one, `DROP TABLE ks.t2`)
			require.Equal(t, []string{"t2: DROPPED"}, s.next(1))
			for slices.ContainsFunc(s.pos.Parts, func(p *changestream.Position_Part) bool {
				return slices.ContainsFunc(p.Tables, func(tb *changestream.Position_Table) bool { return tb.Table == "t2" })
			}) {
				s.recv()
			}
			create("t2")
			want = []string{insert("t2", n+3), "t2: DROPPED"}
			c.ok(0, one, `DROP TABLE ks.t2`)
			require.Equal(t, want, s.next(2))
			require.Empty(t, s.queue)
		})
	}
	// None yet.
	s := c.stream(0, &changestream.StreamRequest{Start: changestream.Start_START_LATEST, Tables: []*changestream.TableRequest{{Match: `ks\.n.*`}}})
	s.recv()
	require.Empty(t, s.pos.Parts)
	create("new1")
	want := insert("new1", 1)
	s = c.stream(1, &changestream.StreamRequest{Start: changestream.Start_START_LATEST, Position: s.pos, Tables: []*changestream.TableRequest{{Match: `ks\.n.*`}}})
	require.Equal(t, []string{want}, s.next(1))
	for _, bad := range []*changestream.TableRequest{{Match: `(`}, {Match: `a)|(b`}, {}, {Match: "a", Select: "SELECT * FROM ks.t0"}} {
		err := c.stream(0, &changestream.StreamRequest{Tables: []*changestream.TableRequest{bad}}).err()
		require.Equal(t, codes.InvalidArgument, status.Code(err), err)
	}
}

// TestCDCTransactions: whole transactions in order, across tables and
// ranges, with nodes killed, clients that resume, and little room to hold
// changes.
func TestCDCTransactions(t *testing.T) {
	for _, hold := range []int{cdcHoldBytes, 1} {
		t.Run(fmt.Sprintf("hold=%d", hold), func(t *testing.T) {
			old := cdcHoldBytes
			cdcHoldBytes = hold
			defer func() { cdcHoldBytes = old }() // (once the cluster is gone)
			t.Run("", testCDCTransactions)
		})
	}
}

func testCDCTransactions(t *testing.T) {
	c := newCDCCluster(t, 3, nil)
	c.createTables(3, 3, cdcTestTable)
	c.ok(0, quorum, `INSERT INTO ks.t0 (p, c, v) VALUES (-1, 1, 1)`)
	var mu sync.Mutex
	acked := map[string]bool{}
	stop := make(chan struct{})
	var wg sync.WaitGroup
	halt := sync.OnceFunc(func() { close(stop); wg.Wait() })
	t.Cleanup(halt) // (before the nodes are closed, if it fails)
	for w := range 3 {
		wg.Go(func() {
			rng := rand.New(rand.NewPCG(uint64(w), 1))
			for n := 0; ; n++ {
				select {
				case <-stop:
					return
				default:
				}
				// A row of each table, of partitions anywhere, and two of one.
				v := w*1_000_000 + n
				q := fmt.Sprintf(`BEGIN TRANSACTION INSERT INTO ks.t0 (p, c, v) VALUES (%d, 1, %d); INSERT INTO ks.t1 (p, c, v) VALUES (%d, 1, %d); INSERT INTO ks.t2 (p, c, v) VALUES (%d, 1, %d); INSERT INTO ks.t2 (p, c, v) VALUES (%d, 2, %d); COMMIT TRANSACTION`,
					rng.IntN(50), v, rng.IntN(50), v, v%50, v, v%50, v)
				_, d := c.node(rng)
				if p, err := d.Prepare("", q); err == nil {
					if _, bad := d.Execute(p, &RequestOptions{Consistency: quorum}).(message.Error); !bad {
						mu.Lock()
						acked[fmt.Sprint(v)] = true
						mu.Unlock()
					}
				}
			}
		})
	}
	got := map[string]int{}
	resumes, copied := 0, 0
	// Transactions made during the copy lack what the copy has.
	var whole int64
	read := func(s *changestream.StreamRequest, node int, until func() bool) {
		st := c.stream(node, s)
		schema := map[string]*changestream.Schema{}
		order := [2]int64{}
		for !until() {
			r, err := st.s.Recv()
			if err != nil {
				return // (its node was killed)
			}
			require.InDelta(t, time.Now().UnixMicro(), r.CurrentTime, 5e6)
			byTxn := map[string][]string{}
			ended := map[string]bool{}
			last := ""
			for _, tb := range r.Tables {
				if tb.Schema != nil {
					schema[tb.Table] = tb.Schema
				}
				if tb.Transaction == "" {
					for _, ch := range tb.Changes {
						require.Equal(t, changestream.Operation_COPY, ch.Operation)
						copied++
					}
					continue
				}
				if tb.Transaction != last {
					ended[last], last = true, tb.Transaction
				}
				require.False(t, ended[last], "a transaction goes on after another")
				var at [2]int64
				_, err := fmt.Sscanf(tb.Transaction, "%d-%d-", &at[1], &at[0])
				require.NoError(t, err)
				require.LessOrEqual(t, slices.Compare(order[:], at[:]), 0, "out of order")
				order = at
				for _, ch := range tb.Changes {
					require.Equal(t, at[1], ch.Timestamp)
					text := streamText(schema[tb.Table], ch.After, false)
					byTxn[last] = append(byTxn[last], tb.Table+" "+text[strings.Index(text, "v="):])
				}
			}
			if whole == 0 && !r.Position.Copying() {
				whole = r.CurrentTime
			}
			for id, rows := range byTxn {
				var at int64
				fmt.Sscan(id[:strings.Index(id, "-")], &at)
				if whole == 0 || at <= whole {
					continue
				}
				v := rows[0][strings.Index(rows[0], "v=")+2:]
				slices.Sort(rows)
				require.Equal(t, []string{"t0 v=" + v, "t1 v=" + v, "t2 v=" + v, "t2 v=" + v}, rows, id)
				got[v]++
			}
			s.Position = r.Position
		}
	}
	req := &changestream.StreamRequest{Start: changestream.Start_START_COPY, Transactions: true, Tables: selects("t0", "t1", "t2")}
	began := false
	read(req, 0, func() bool { began = began || req.Position != nil && !req.Position.Copying(); return began })
	require.GreaterOrEqual(t, copied, 1)
	for round := range 6 {
		if round == 2 {
			c.kill(2)
		}
		if round == 4 {
			c.restart(2)
		}
		end := time.Now().Add(500 * time.Millisecond)
		read(req, round%2, func() bool { return time.Now().After(end) })
		resumes++
	}
	enough := time.Now().Add(30 * time.Second) // (a slow machine takes longer)
	read(req, 0, func() bool { return len(got) > 20 || time.Now().After(enough) })
	require.Greater(t, len(got), 20)
	halt()
	// Every one that was acknowledged after the copy. Those the copy has
	// are not sent, so the first of each writer are missing.
	lowest := map[string]int{}
	deadline := time.Now().Add(30 * time.Second)
	read(req, 0, func() bool {
		for v := range got {
			var x int
			fmt.Sscan(v, &x)
			w := fmt.Sprint(x / 1_000_000)
			if l, ok := lowest[w]; !ok || x < l {
				lowest[w] = x
			}
		}
		for v := range acked {
			var x int
			fmt.Sscan(v, &x)
			if l, ok := lowest[fmt.Sprint(x/1_000_000)]; ok && x >= l && got[v] == 0 {
				require.True(t, time.Now().Before(deadline), "transaction %s is missing", v)
				return false
			}
		}
		return true
	})
	require.Len(t, lowest, 3)
	for v, times := range got {
		require.Equal(t, 1, times, "%s came again, from a position after it", v)
	}
	t.Logf("%d transactions acknowledged, %d received, %d resumes", len(acked), len(got), resumes)
}

// TestCDCTransactionsEnded: tables truncated and dropped have their place in
// the order of the transactions, also from every position on the way.
func TestCDCTransactionsEnded(t *testing.T) {
	c := newCDCCluster(t, 3, nil)
	c.createTables(3, 2, cdcTestTable)
	req := func(pos *changestream.Position) *changestream.StreamRequest {
		return &changestream.StreamRequest{Start: changestream.Start_START_LATEST, Position: pos, Transactions: true, Tables: []*changestream.TableRequest{{Match: `ks\.t\d`}}}
	}
	s := c.stream(0, req(nil))
	s.recv()
	var want []string
	insert := func(table string, v int) {
		c.ok(rand.IntN(3), quorum, fmt.Sprintf(`INSERT INTO ks.%s (p, c, v) VALUES (%d, 1, %d)`, table, v, v))
		want = append(want, fmt.Sprintf("%s: WRITE {p=%d c=1}: {-} -> {p=%d c=1 v=%d}", table, v, v, v))
	}
	ddl := func(q, event string) {
		c.ok(rand.IntN(3), one, q)
		want = append(want, event)
	}
	v := 0
	some := func(tables ...string) {
		for range 3 {
			for _, tb := range tables {
				v++
				insert(tb, v)
			}
		}
	}
	some("t0", "t1")
	ddl(`TRUNCATE ks.t0`, "t0: TRUNCATED")
	some("t0", "t1")
	ddl(`TRUNCATE ks.t0`, "t0: TRUNCATED")
	ddl(`TRUNCATE ks.t1`, "t1: TRUNCATED")
	some("t1", "t0")
	ddl(`DROP TABLE ks.t0`, "t0: DROPPED")
	some("t1")
	type place struct {
		pos  *changestream.Position
		sent int
	}
	var places []place
	var got []string
	for len(got) < len(want) {
		s.recv()
		got = append(got, s.queue...)
		s.queue = nil
		places = append(places, place{s.pos, len(got)})
	}
	require.Equal(t, want, got)
	for i, p := range places {
		s := c.stream(i%3, req(p.pos))
		require.Equal(t, want[p.sent:], append([]string{}, s.next(len(want)-p.sent)...), "from %v", p.pos)
	}
	t.Logf("resumed from %d positions", len(places))
}

// TestCDCMergeGate: what a reader is told of its ranges is of one moment, and
// a change after it wakes the reader.
func TestCDCMergeGate(t *testing.T) {
	at := func(n int64) []byte { return cdcPosition(tableTime(n)) }
	m := newCDCMerge(nil)
	m.bytes = cdcHoldBytes
	m.set(txnOf(at(1)))
	waits, changed := m.gate()
	require.False(t, waits(at(1)))
	require.True(t, waits(at(2)))
	m.set(txnOf(at(2))) // while the reader goes through its ranges
	require.True(t, waits(at(2)))
	select {
	case <-changed:
	default:
		t.Fatal("the reader would not wake")
	}
	waits, _ = m.gate()
	require.False(t, waits(at(2)))
}
