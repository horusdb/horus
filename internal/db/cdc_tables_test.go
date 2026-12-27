package db

import (
	"context"
	"encoding/base64"
	"fmt"
	"math"
	"math/rand/v2"
	"strings"
	"testing"
	"time"

	"github.com/datastax/go-cassandra-native-protocol/message"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/horusdb/horus/changestream"
	"github.com/horusdb/horus/internal/accord"
)

// createTables makes n followed tables, t0 and so on.
func (c *cdcCluster) createTables(rf, n int, def string) {
	c.ok(0, one, fmt.Sprintf(`CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': %d}`, rf))
	for i := range n {
		c.tables = append(c.tables, fmt.Sprintf("t%d", i))
		c.createAgain(i, def)
	}
}

// tableTime is a timestamp for positions.
func tableTime(n int64) accord.Timestamp { return accord.Timestamp{Epoch: 1, HLC: n} }

func (c *cdcCluster) createAgain(i int, def string) {
	c.ok(0, one, fmt.Sprintf(`CREATE TABLE ks.t%d (%s) WITH transactional_mode = 'full' AND cdc = true`, i, def))
}

// TestCDCTables: a stream of several tables, to which others are added, and
// taken away, with its position kept.
func TestCDCTables(t *testing.T) {
	c := newCDCCluster(t, 3, nil)
	c.createTables(3, 4, cdcTestTable)
	insert := func(table, v int) {
		c.ok(rand.IntN(3), quorum, fmt.Sprintf(`INSERT INTO ks.t%d (p, c, v) VALUES (1, 1, %d)`, table, v))
	}
	text := func(table, before, after int) string {
		if before == 0 {
			return fmt.Sprintf("t%d: INSERT {p=1 c=1}: {-} -> {p=1 c=1 v=%d}", table, after)
		}
		return fmt.Sprintf("t%d: UPDATE {p=1 c=1}: {p=1 c=1 v=%d} -> {p=1 c=1 v=%d}", table, before, after)
	}
	insert(2, 1) // before the stream
	s := c.stream(0, &changestream.StreamRequest{Tables: selects("t0", "t1"), Start: changestream.Start_START_LATEST})
	s.recv()
	insert(0, 1)
	require.Equal(t, []string{text(0, 0, 1)}, s.next(1))
	insert(1, 1)
	require.Equal(t, []string{text(1, 0, 1)}, s.next(1))

	// t2 joins, with a copy, and t0 goes on where it was.
	insert(0, 2)
	s = c.stream(1, &changestream.StreamRequest{Tables: selects("t0", "t1", "t2"), Position: s.pos})
	require.ElementsMatch(t, []string{text(0, 1, 2), "t2: COPY {p=1 c=1}: {-} -> {p=1 c=1 v=1}"}, s.next(2))
	for !s.copied {
		s.recv()
	}
	insert(2, 2)
	require.Equal(t, []string{text(2, 1, 2)}, s.next(1))

	// t1 leaves, and joins again: only what is new of it now.
	s = c.stream(2, &changestream.StreamRequest{Tables: selects("t2", "t0"), Position: s.pos})
	insert(1, 2)
	insert(0, 3)
	require.Equal(t, []string{text(0, 2, 3)}, s.next(1))
	s = c.stream(0, &changestream.StreamRequest{Tables: selects("t0", "t1", "t2"), Position: s.pos, Start: changestream.Start_START_LATEST})
	s.recv()
	insert(1, 3)
	require.Equal(t, []string{text(1, 2, 3)}, s.next(1))
	require.Empty(t, s.queue)

	// Begun again, though the position has it.
	again := selects("t0", "t1")
	again[1].Restart = true
	s = c.stream(1, &changestream.StreamRequest{Tables: again, Position: s.pos})
	require.Equal(t, []string{"t1: COPY {p=1 c=1}: {-} -> {p=1 c=1 v=3}"}, s.next(1))
}

// TestCDCColumns: only the columns selected are sent, with the key, and
// every change of the table all the same.
func TestCDCColumns(t *testing.T) {
	c := newCDCCluster(t, 1, nil)
	c.createTable(1, `p int, c int, v int, w int, s int STATIC, PRIMARY KEY (p, c)`)
	c.ok(0, one, `INSERT INTO ks.t (p, c, v, w) VALUES (1, 1, 1, 1)`)
	only := func(q string) []*changestream.TableRequest { return []*changestream.TableRequest{{Select: q}} }
	s := c.stream(0, &changestream.StreamRequest{Tables: only(`SELECT v FROM ks.t`)})
	require.Equal(t, []string{"COPY {p=1 c=1}: {-} -> {p=1 c=1 v=1}"}, s.next(1))
	for !s.copied {
		s.recv()
	}
	var names []string
	for _, col := range s.schema["t"].Columns {
		names = append(names, col.Name)
	}
	require.Equal(t, []string{"p", "c", "v"}, names)
	for _, q := range []string{
		`UPDATE ks.t SET v = 2 WHERE p = 1 AND c = 1`,
		`UPDATE ks.t SET w = 2 WHERE p = 1 AND c = 1`, // not sent, but the row changed
		`UPDATE ks.t SET w = 3 WHERE p = 1 AND c = 2`, // a row without v
		`UPDATE ks.t SET s = 3 WHERE p = 1`,
		`DELETE FROM ks.t WHERE p = 1 AND c = 2`,
	} {
		c.ok(0, one, q)
	}
	require.Equal(t, []string{
		"UPDATE {p=1 c=1}: {p=1 c=1 v=1} -> {p=1 c=1 v=2}",
		"UPDATE {p=1 c=1}: {p=1 c=1 v=2} -> {p=1 c=1 v=2}",
		"INSERT {p=1 c=2}: {-} -> {p=1 c=2}",
		"INSERT STATIC {p=1}: {-} -> {p=1}",
		"DELETE {p=1 c=2}: {p=1 c=2} -> {-}",
	}, s.next(5))
	// A selected column is dropped: the stream goes on without, also when
	// resumed.
	c.ok(0, one, `ALTER TABLE ks.t DROP v`)
	c.ok(0, one, `UPDATE ks.t SET w = 9 WHERE p = 1 AND c = 1`)
	require.Equal(t, []string{"UPDATE {p=1 c=1}: {p=1 c=1} -> {p=1 c=1}"}, s.next(1))
	s = c.stream(0, &changestream.StreamRequest{Tables: only(`SELECT v FROM ks.t`), Position: s.pos})
	c.ok(0, one, `UPDATE ks.t SET w = 10 WHERE p = 1 AND c = 1`)
	require.Equal(t, []string{"UPDATE {p=1 c=1}: {p=1 c=1} -> {p=1 c=1}"}, s.next(1))
	err := c.stream(0, &changestream.StreamRequest{Tables: only(`SELECT v FROM ks.t`)}).err()
	require.Equal(t, codes.InvalidArgument, status.Code(err), err)
	// More columns, from a position.
	s = c.stream(0, &changestream.StreamRequest{Tables: only(`SELECT * FROM ks.t`), Position: s.pos})
	c.ok(0, one, `UPDATE ks.t SET w = 11 WHERE p = 1 AND c = 1`)
	require.Equal(t, []string{"UPDATE {p=1 c=1}: {p=1 c=1 w=10} -> {p=1 c=1 w=11}"}, s.next(1))
}

// TestCDCTruncate: what was changed before a table was truncated, dropped or
// had cdc turned off is sent, then that it was, then what came after, to a
// stream that keeps up as to one that comes later.
func TestCDCTruncate(t *testing.T) {
	for _, rf := range []int{1, 3} {
		t.Run(fmt.Sprintf("rf=%d", rf), func(t *testing.T) {
			// (A write may wait a while for the nodes to agree on the new
			// definition.)
			c := newCDCCluster(t, 3, func(o *ClusterOptions) { o.WriteTimeout = 5 * time.Second })
			c.createTables(rf, 2, cdcTestTable)
			live := c.stream(0, &changestream.StreamRequest{Start: changestream.Start_START_LATEST})
			live.recv()
			early := live.pos
			v := 0
			insert := func(n int) (want []string) {
				for range n {
					v++
					c.ok(rand.IntN(3), quorum, fmt.Sprintf(`INSERT INTO ks.t0 (p, c, v) VALUES (%d, 1, %d)`, v, v))
					want = append(want, fmt.Sprintf("t0: INSERT {p=%d c=1}: {-} -> {p=%d c=1 v=%d}", v, v, v))
				}
				return want
			}
			var steps [][]string
			for _, step := range []struct {
				qs    []string
				event string
			}{
				{[]string{`TRUNCATE ks.t0`}, "TRUNCATED"},
				{[]string{`TRUNCATE ks.t0`}, "TRUNCATED"},
				{[]string{`DROP TABLE ks.t0`, `CREATE TABLE ks.t0 (` + cdcTestTable + `) WITH transactional_mode = 'full' AND cdc = true`}, "DROPPED"},
				{[]string{`ALTER TABLE ks.t0 WITH cdc = false`, `ALTER TABLE ks.t0 WITH cdc = true`}, "CAPTURE_STOPPED"},
				{[]string{`TRUNCATE ks.t0`, `TRUNCATE ks.t0`}, "TRUNCATED TRUNCATED"},
			} {
				steps = append(steps, insert(5))
				var events []string
				for _, e := range strings.Fields(step.event) {
					events = append(events, "t0: "+e)
				}
				steps = append(steps, events)
				for _, q := range step.qs {
					c.ok(0, one, q)
				}
			}
			steps = append(steps, insert(3))
			dropped := 0 // t1
			check := func(s *testStream) {
				t.Helper()
				// (In order for each table: t1 may be ahead.)
				other := 0
				for _, want := range steps {
					var got []string
					for len(got) < len(want) {
						if next := s.next(1)[0]; next == "t1: DROPPED" {
							other++
						} else {
							got = append(got, next)
						}
					}
					require.ElementsMatch(t, want, got)
				}
				require.Empty(t, s.queue)
				require.Equal(t, dropped, other)
			}
			check(live)
			check(c.stream(1, &changestream.StreamRequest{Position: early, Start: changestream.Start_START_LATEST}))
			// The keyspace is dropped with all in it, and made again.
			c.ok(0, one, `DROP KEYSPACE ks`)
			require.ElementsMatch(t, []string{"t0: DROPPED", "t1: DROPPED"}, live.next(2))
			steps, dropped = append(steps, []string{"t0: DROPPED"}), 1
			// Resumed where there is nothing: it waits for the tables.
			later := c.stream(2, &changestream.StreamRequest{Position: live.pos, Start: changestream.Start_START_LATEST})
			later.recv()
			tables := c.tables
			c.tables = nil
			c.createTables(rf, 2, cdcTestTable)
			c.tables = tables
			steps = append(steps, insert(2))
			require.ElementsMatch(t, steps[len(steps)-1], live.next(2))
			require.ElementsMatch(t, steps[len(steps)-1], later.next(2))
			check(c.stream(2, &changestream.StreamRequest{Position: early, Start: changestream.Start_START_LATEST}))
			c.checkLogs(0)
		})
	}
}

// TestCDCCopyTruncated: a table is truncated while it is copied.
func TestCDCCopyTruncated(t *testing.T) {
	c := newCDCCluster(t, 1, nil)
	c.createTable(1, `p int, c int, v text, PRIMARY KEY (p, c)`)
	big := strings.Repeat("x", 100<<10)
	for i := range 60 { // several pages
		c.ok(0, one, fmt.Sprintf(`INSERT INTO ks.t (p, c, v) VALUES (%d, 1, '%s')`, i, big))
	}
	s := c.stream(0, &changestream.StreamRequest{})
	s.next(1)
	require.False(t, s.copied)
	pos := s.pos
	c.ok(0, one, `TRUNCATE ks.t`)
	c.ok(0, one, `INSERT INTO ks.t (p, c, v) VALUES (1, 1, 'y')`)
	for _, s := range []*testStream{s, c.stream(0, &changestream.StreamRequest{Position: pos})} {
		for {
			if next := s.next(1)[0]; next == "TRUNCATED" {
				break
			} else {
				require.True(t, strings.HasPrefix(next, "COPY"), "%.60s", next)
			}
		}
		require.Equal(t, []string{"INSERT {p=1 c=1}: {-} -> {p=1 c=1 v=y}"}, s.next(1))
		require.True(t, s.copied)
	}
}

// TestCDCTablesKills: tables are truncated and dropped, and nodes killed and
// restarted, under writes to several: a consumer that crashes too receives
// every write acknowledged, and ends up with the tables.
func TestCDCTablesKills(t *testing.T) {
	c := newCDCCluster(t, 3, nil)
	c.createTables(3, 4, cdcTestTable)
	early := c.latest(0)
	f := c.follow(changestream.Start_START_LATEST, 0.9)
	copied := c.follow(changestream.Start_START_COPY, 0.5)
	stop := c.load(6)
	ddl := func(node int, q string) {
		t.Helper()
		require.Eventually(t, func() bool {
			e, bad := c.exec(node, one, q).(message.Error)
			if bad {
				t.Logf("%s: %s", q, e.GetErrorMessage())
			}
			return !bad
		}, 20*time.Second, 50*time.Millisecond, q)
	}
	for round := range 5 {
		time.Sleep(400 * time.Millisecond)
		at := (round + 1) % 3
		ddl(at, `TRUNCATE ks.t0`)
		c.kill(round % 3)
		time.Sleep(300 * time.Millisecond)
		again := func() {
			if round%2 == 0 {
				ddl(at, `DROP TABLE IF EXISTS ks.t1`)
				ddl(at, `CREATE TABLE IF NOT EXISTS ks.t1 (`+cdcTestTable+`) WITH transactional_mode = 'full' AND cdc = true`)
			} else {
				ddl(at, `TRUNCATE ks.t2`)
			}
		}
		if round%3 != 0 { // (node 0 has the metadata)
			again()
		}
		time.Sleep(300 * time.Millisecond)
		f.broken.Store(true)
		copied.broken.Store(true)
		c.restart(round % 3)
		c.waitConverged()
		if round%3 == 0 {
			again()
		}
	}
	acked := stop()
	c.wait(f)
	c.wait(copied)
	c.received(acked, f)
	c.checkLogs(len(acked))
	c.replay(1, early.pos, f)
	f.mu.Lock()
	defer f.mu.Unlock()
	t.Logf("%d writes acknowledged, %d changes received, %d again, %d resumes, %d truncated or dropped", len(acked), len(f.seen), f.repeats, f.resumes, f.events)
	require.GreaterOrEqual(t, f.events, 10)
	require.NotZero(t, f.repeats)
}

// TestCDCEndedMoves: nodes join and leave after a table was truncated and
// another dropped: those that take over have the changes from before too.
func TestCDCEndedMoves(t *testing.T) {
	c := newCDCCluster(t, 3, nil)
	c.createTables(2, 3, cdcTestTable)
	early := c.latest(0)
	f := c.follow(changestream.Start_START_LATEST, 0.5)
	stop := c.load(4)
	time.Sleep(300 * time.Millisecond)
	c.ok(0, one, `TRUNCATE ks.t0`)
	time.Sleep(200 * time.Millisecond)
	acked := stop()
	c.wait(f)
	c.received(acked, f)
	c.ok(0, one, `DROP TABLE ks.t1`)
	c.tables = []string{"t0", "t2"}
	stop = c.load(4)
	c.mu.Lock()
	i := c.add()
	c.mu.Unlock()
	c.restart(i)
	c.waitConverged()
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
	acked = stop()
	c.wait(f)
	c.received(acked, f)
	c.checkLogs(len(acked))
	c.tables = []string{"t0", "t1", "t2"}
	c.replay(i, early.pos, f)
}

// TestCDCTablesAuth: a stream needs the permissions of each of its tables,
// and that to see masked columns only if it selects them.
func TestCDCTablesAuth(t *testing.T) {
	c := &cdcCluster{testCluster: newTestClusterWith(t, 1, func(o *Options) { o.Authenticator, o.Authorizer, o.DynamicDataMasking = true, true, true }), conns: map[*DB]*cdcConn{}}
	d := c.nodes[0]
	admin := func(q string) {
		t.Helper()
		p, err := d.Prepare("", q)
		require.NoError(t, err)
		if e, ok := d.Execute(p, &RequestOptions{User: "cassandra"}).(message.Error); ok {
			t.Fatalf("%s: %s", q, e.GetErrorMessage())
		}
	}
	admin(`CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}`)
	admin(`CREATE TABLE ks.a (p int PRIMARY KEY, v int, m int MASKED WITH DEFAULT) WITH transactional_mode = 'full' AND cdc = true`)
	admin(`CREATE TABLE ks.b (p int PRIMARY KEY) WITH transactional_mode = 'full' AND cdc = true`)
	admin(`CREATE ROLE reader WITH PASSWORD = 'pw' AND LOGIN = true`)
	admin(`GRANT SELECT ON ks.a TO reader`)
	open := func(pos []byte, qs ...string) ([]byte, codes.Code) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Basic "+base64.StdEncoding.EncodeToString([]byte("reader:pw")))
		req := &changestream.StreamRequest{Position: pos}
		for _, q := range qs {
			req.Tables = append(req.Tables, &changestream.TableRequest{Select: q})
		}
		s, err := c.client(d).Stream(ctx, req)
		require.NoError(t, err)
		r, err := s.Recv()
		return r.GetPosition(), status.Code(err)
	}
	const a, b = `SELECT v FROM ks.a`, `SELECT * FROM ks.b`
	pos, code := open(nil, a)
	require.Equal(t, codes.OK, code)
	_, code = open(nil, `SELECT * FROM ks.a`)
	require.Equal(t, codes.PermissionDenied, code)
	_, code = open(pos, `SELECT m FROM ks.a`)
	require.Equal(t, codes.PermissionDenied, code)
	_, code = open(nil, a, b)
	require.Equal(t, codes.PermissionDenied, code)
	_, code = open(pos, a, b)
	require.Equal(t, codes.PermissionDenied, code)
	admin(`GRANT SELECT ON ks.b TO reader`)
	_, code = open(pos, a, b)
	require.Equal(t, codes.OK, code)
	conn := c.conns[d]
	conn.cc.Close()
	conn.srv.Stop()
}

// TestCDCToken: positions of many tables are read back, and are small when
// the tables were read equally far.
func TestCDCToken(t *testing.T) {
	tok := &cdcToken{}
	for i := range 50 {
		tb := &cdcTokenTable{keyspace: "ks", name: fmt.Sprintf("table_%d", i), columns: []string{"a", "b"}[:i%3], log: 77}
		for n := range int64(16) {
			lo, hi := int64(math.MinInt64)+n<<60, int64(math.MinInt64)+(n+1)<<60-1
			tb.pieces = append(tb.pieces, &cdcPiece{tokens: tokens{lo, hi}, cursor: fmt.Appendf(cdcPosition(tableTime(1)), "%d", n%4)})
		}
		tok.tables = append(tok.tables, tb)
	}
	tok.tables[3].pieces = []*cdcPiece{{tokens: tokens{-5, 5}, copying: true, cursor: cdcPosition(tableTime(2)), after: []byte("x")},
		{tokens: tokens{6, 9}, copying: true}, {tokens: tokens{100, math.MaxInt64}, cursor: cdcPosition(tableTime(3))}}
	tok.tables[4].done, tok.tables[4].end = true, 12
	b := tok.encode()
	require.Less(t, len(b), 2000)
	back, err := decodeCDCToken(b)
	require.NoError(t, err)
	require.Len(t, back.tables, 50)
	for i, tb := range tok.tables {
		got := back.tables[i]
		require.Equal(t, [2]string{tb.keyspace, tb.name}, [2]string{got.keyspace, got.name})
		require.Equal(t, tb.log, got.log)
		require.ElementsMatch(t, tb.columns, got.columns)
		require.Equal(t, [2]any{tb.done, tb.end}, [2]any{got.done, got.end})
		require.Len(t, got.pieces, len(tb.pieces))
		for j, pc := range tb.pieces {
			require.Equal(t, pc.tokens, got.pieces[j].tokens)
			require.Equal(t, pc.copying, got.pieces[j].copying)
			require.Equal(t, string(pc.cursor), string(got.pieces[j].cursor))
			require.Equal(t, string(pc.after), string(got.pieces[j].after))
		}
	}
	for i := range len(b) {
		_, err := decodeCDCToken(b[:i])
		require.Error(t, err)
		bad := append([]byte(nil), b...)
		bad[i] ^= byte(1 + rand.IntN(255))
		_, _ = decodeCDCToken(bad) // (does not panic)
	}
}

// TestCDCManyTables: the tables of a stream share the watermarks, and its
// requests between the nodes: while nothing changes, 50 cost what one does.
func TestCDCManyTables(t *testing.T) {
	c := newCDCCluster(t, 3, nil)
	c.createTables(3, 50, cdcTestTable)
	f := c.follow(changestream.Start_START_LATEST, 0)
	rounds := func() (n int64) {
		for _, d := range c.nodes {
			n += d.proxy.accord.Stats().Watermarks
		}
		return n
	}
	before, start := rounds(), time.Now()
	time.Sleep(3 * time.Second)
	// (A heartbeat is 500 ms here; each node has ranges to serve.)
	took := int64(time.Since(start)/(500*time.Millisecond)) + 1
	require.Less(t, rounds()-before, 2*3*took+10, "watermarks of idle tables")
	stop := c.load(2)
	time.Sleep(time.Second)
	acked := stop()
	c.wait(f)
	c.received(acked, f)
	require.Less(t, len(f.position), 10_000)
}
