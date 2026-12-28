// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

package db

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"maps"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/datastax/go-cassandra-native-protocol/message"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/horusdb/horus/changestream"
	"github.com/horusdb/horus/internal/accord"
	"github.com/horusdb/horus/internal/storage/lsm"
	"github.com/horusdb/horus/internal/types"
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
	c.ok(0, one, fmt.Sprintf(`CREATE TABLE ks.t%d (%s) WITH transactional_mode = 'full' AND cdc = 'order'`, i, def))
}

// TestCDCTables: a stream of several tables, to which others are added, and
// taken away, with its position kept.
func TestCDCTables(t *testing.T) {
	c := newCDCCluster(t, 3, nil)
	c.createTables(3, 4, cdcTestTable)
	insert := func(table, v int) {
		c.ok(rand.IntN(3), quorum, fmt.Sprintf(`UPDATE ks.t%d SET v = %d WHERE p = 1 AND c = 1`, table, v))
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
	require.True(t, s.pos.Forget("ks", "t1"))
	require.False(t, s.pos.Forget("ks", "t1"))
	s = c.stream(1, &changestream.StreamRequest{Tables: selects("t0", "t1"), Position: s.pos})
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
					want = append(want, fmt.Sprintf("t0: WRITE {p=%d c=1}: {-} -> {p=%d c=1 v=%d}", v, v, v))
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
				{[]string{`DROP TABLE ks.t0`, `CREATE TABLE ks.t0 (` + cdcTestTable + `) WITH transactional_mode = 'full' AND cdc = 'order'`}, "DROPPED"},
				{[]string{`ALTER TABLE ks.t0 WITH cdc = false`, `ALTER TABLE ks.t0 WITH cdc = 'order'`}, "CAPTURE_STOPPED"},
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

// TestCDCTruncateClockBehind: a node whose clock is behind, and which is no
// replica of most rows, writes to a table just truncated: its writes are refused
// below the watermarks, and made again above them, not until they time out.
func TestCDCTruncateClockBehind(t *testing.T) {
	c := newCDCCluster(t, 3, nil)
	c.kill(2)
	c.options = func(o *Options) { o.Now = func() time.Time { return time.Now().Add(-time.Minute) } }
	c.start(2)
	c.waitConverged()
	c.createTables(1, 1, cdcTestTable)
	f := c.follow(changestream.Start_START_LATEST, 0)
	insert := func(node, v int) {
		t.Helper()
		for p := range 30 {
			c.ok(node, quorum, fmt.Sprintf(`INSERT INTO ks.t0 (p, c, v) VALUES (%d, 1, %d)`, p, v))
		}
	}
	insert(0, 1)
	c.wait(f)
	c.ok(0, one, `TRUNCATE ks.t0`)
	insert(2, 2)
	c.wait(f)
}

// TestCDCFollowTruncated: a row written as its table is truncated may have a
// lower timestamp than it had before, or the same (they are transactions on two tables, for
// Accord). By the rule of docs/cdc.md, a copy has it, also if all comes again.
func TestCDCFollowTruncated(t *testing.T) {
	f := &follower{rows: map[string]string{}, at: map[string]int64{}, seen: map[string]string{}, before: map[string]string{}, last: map[string]int64{}, values: map[string]bool{}}
	insert := func(v, at int64) *changestream.StreamResponse {
		return &changestream.StreamResponse{Tables: []*changestream.TableChanges{{Table: "t0",
			Schema:  &changestream.Schema{Columns: []*changestream.Column{{Name: "p", Kind: changestream.Column_PARTITION_KEY}, {Name: "v"}}},
			Changes: []*changestream.Change{{Operation: changestream.Operation_INSERT, After: fmt.Sprintf(`{"p": 1, "v": %d}`, v), Timestamp: at}}}}}
	}
	for range 2 {
		f.handle(map[string]*changestream.Schema{}, insert(1, 20))
		f.handle(map[string]*changestream.Schema{}, &changestream.StreamResponse{Tables: []*changestream.TableChanges{{Table: "t0", Event: changestream.Event_TRUNCATED,
			Schema: &changestream.Schema{}}}})
		f.handle(map[string]*changestream.Schema{}, insert(2, 10))
		require.Empty(t, f.problem)
		require.Len(t, f.rows, 1)
		for _, row := range f.rows {
			require.Contains(t, row, "v=2")
		}
	}
	// At the time of the first, of before the table was truncated: it is what a
	// client that begins after that sees, and all may still come again.
	f.handle(map[string]*changestream.Schema{}, insert(3, 20))
	require.Empty(t, f.problem)
	require.Len(t, f.seen, 2)
	require.Contains(t, slices.Collect(maps.Values(f.seen)), "INSERT {p=1}: {-} -> {p=1 v=3}")
	require.Equal(t, []int64{20}, slices.Collect(maps.Values(f.last)))
	f.handle(map[string]*changestream.Schema{}, insert(1, 20))
	require.Empty(t, f.problem)
	f.handle(map[string]*changestream.Schema{}, insert(4, 20))
	require.Contains(t, f.problem, "is now")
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
		require.Equal(t, []string{"WRITE {p=1 c=1}: {-} -> {p=1 c=1 v=y}"}, s.next(1))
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
				ddl(at, `CREATE TABLE IF NOT EXISTS ks.t1 (`+cdcTestTable+`) WITH transactional_mode = 'full' AND cdc = 'order'`)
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
	admin(`CREATE TABLE ks.a (p int PRIMARY KEY, v int, m int MASKED WITH DEFAULT) WITH transactional_mode = 'full' AND cdc = 'order'`)
	admin(`CREATE TABLE ks.b (p int PRIMARY KEY) WITH transactional_mode = 'full' AND cdc = 'order'`)
	admin(`CREATE ROLE reader WITH PASSWORD = 'pw' AND LOGIN = true`)
	admin(`GRANT SELECT ON ks.a TO reader`)
	open := func(pos *changestream.Position, qs ...string) (*changestream.Position, codes.Code) {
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
	_, code = open(pos, `SELECT v FROM ks.a WHERE m > 5`)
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

// TestCDCPosition: positions are read back as they were, those of tables
// that were read equally far have one part, and what clients write is checked.
func TestCDCPosition(t *testing.T) {
	now := time.UnixMicro(1_000_000)
	tok := &cdcToken{}
	for i := range 50 {
		tb := &cdcTokenTable{keyspace: "ks", name: fmt.Sprintf("table_%d", i), columns: []string{"a", "b"}[:i%3], log: 77}
		for n := range int64(16) {
			lo, hi := int64(math.MinInt64)+n<<60, int64(math.MinInt64)+(n+1)<<60-1
			tb.pieces = append(tb.pieces, &cdcPiece{tokens: tokens{lo, hi}, cursor: cdcPosition(tableTime(1 + n%4))})
		}
		tok.tables = append(tok.tables, tb)
	}
	intKey := partitionPrefix(int32Bytes(1)) // (a negative token)
	def := &Table{PartitionKey: []*Column{{Name: "id", Type: types.IntType}}}
	sc := &Schema{byCDC: map[lsm.TableID]*Table{77: def}}
	row1, err := appendClustering(intKey, def, nil)
	require.NoError(t, err)
	tok.tables[3].pieces = []*cdcPiece{{tokens: tokens{math.MinInt64, 5}, copying: true, cursor: cdcPosition(tableTime(2)), after: row1},
		{tokens: tokens{6, 9}, copying: true}, {tokens: tokens{100, math.MaxInt64}, cursor: cdcPosition(accord.Timestamp{Epoch: 3, HLC: 9}), since: 7}}
	tok.tables[4].done, tok.tables[4].end = true, 12
	tok.tables[5].pieces = []*cdcPiece{{tokens: tokens{math.MinInt64, math.MaxInt64}, cursor: cdcPosition(accord.Timestamp{HLC: 8}), since: 8}}
	for _, tb := range tok.tables {
		for _, pc := range tb.pieces {
			pc.floor = pc.cursor
		}
	}
	tok.looked = 6
	pos := tok.encode(sc)
	require.Len(t, pos.Parts, 3)
	require.Less(t, proto.Size(pos), 4000)
	require.Equal(t, `{"id": 1}`, pos.Parts[1].Ranges[0].Copied)
	// A cursor within a transaction is given as the transaction's time.
	cut := &cdcPiece{tokens: tokens{0, 1}, cursor: cdcKey(accord.Timestamp{Epoch: 3, HLC: 9, Node: "n1"}, []byte("pk"), 2)}
	require.Equal(t, [2]int64{3, 9}, [2]int64{cut.encode(nil).Epoch, cut.encode(nil).Timestamp})
	js, err := protojson.Marshal(pos)
	require.NoError(t, err)
	sent := &changestream.Position{}
	require.NoError(t, protojson.Unmarshal(js, sent))
	back, err := decodePosition(sent, now)
	require.NoError(t, err)
	require.Len(t, back.tables, 50)
	require.Equal(t, int64(6), back.looked)
	for _, tb := range tok.tables {
		got := back.table(tb.keyspace, tb.name)
		require.ElementsMatch(t, tb.columns, got.columns)
		require.Equal(t, [3]any{tb.log, tb.done, tb.end}, [3]any{got.log, got.done, got.end})
		require.Len(t, got.pieces, len(tb.pieces))
		for j, pc := range tb.pieces {
			require.NoError(t, got.pieces[j].find(def))
			require.Equal(t, pc.tokens, got.pieces[j].tokens)
			require.True(t, pc.sameState(&cdcPiece{copying: got.pieces[j].copying, cursor: got.pieces[j].cursor, since: got.pieces[j].since}) || len(pc.after) > 0)
			require.Equal(t, string(pc.cursor), string(got.pieces[j].cursor))
			require.Equal(t, string(pc.after), string(got.pieces[j].after))
		}
	}

	// Ranges without a change since the lowest are given with it.
	at := func(n int64) []byte { return cdcPosition(tableTime(n)) }
	quiet := &cdcToken{tables: []*cdcTokenTable{{keyspace: "ks", name: "a", log: 1, pieces: []*cdcPiece{
		{tokens: tokens{math.MinInt64, 0}, cursor: at(5), floor: at(1)}, {tokens: tokens{1, 9}, cursor: at(8), floor: at(6)},
		{tokens: tokens{10, math.MaxInt64}, cursor: at(7), floor: at(5)}}},
		{keyspace: "ks", name: "b", log: 2, done: true, pieces: []*cdcPiece{{tokens: tokens{0, 1}, cursor: at(2)}}}}}
	var times []int64
	for _, p := range quiet.encode(sc).Parts {
		for _, r := range p.Ranges {
			times = append(times, r.Timestamp)
		}
	}
	require.Equal(t, []int64{5, 8, 5, 2}, times)

	type (
		part  = changestream.Position_Part
		table = changestream.Position_Table
		rng   = changestream.Position_Range
	)
	of := func(tb *table, rs ...*rng) *part {
		p := &part{Ranges: rs}
		if tb != nil {
			p.Tables = []*table{tb}
		}
		return p
	}
	ks := &table{Keyspace: "ks", Table: "t", Log: 3}
	for name, parts := range map[string][]*part{
		"empty":           {of(nil)},
		"begun twice":     {of(ks), of(ks)},
		"no timestamp":    {of(ks, &rng{})},
		"negative":        {of(ks, &rng{Timestamp: -1})},
		"overlap":         {of(ks, &rng{Timestamp: 1}, &rng{Timestamp: 1})},
		"backwards":       {of(ks, &rng{Timestamp: 1, Tokens: &changestream.TokenRange{First: 2, Last: 1}})},
		"copied alone":    {of(ks, &rng{Timestamp: 1, Epoch: 1, Copied: `{"id": 7}`})},
		"copied, no time": {of(ks, &rng{Copying: true, Copied: `{"id": 7}`})},
		"twice":           {of(ks, &rng{Timestamp: 1}), of(ks, &rng{Timestamp: 2})},
		"two rests":       {of(nil, &rng{Timestamp: 1}), of(nil, &rng{Timestamp: 2})},
		"rest with epoch": {of(nil, &rng{Timestamp: 1, Epoch: 1})},
		"future":          {of(nil, &rng{Timestamp: now.Add(time.Hour).UnixMicro()})},
		"two times": {of(nil, &rng{Timestamp: 1, Tokens: &changestream.TokenRange{First: 1, Last: 1}},
			&rng{Timestamp: 2, Tokens: &changestream.TokenRange{First: 2, Last: 2}})},
	} {
		_, err := decodePosition(&changestream.Position{Parts: parts}, now)
		require.Error(t, err, name)
	}
}

// TestCDCKeyText: the keys of copied rows are read back from their text.
func TestCDCKeyText(t *testing.T) {
	col := func(name string, typ *types.Type, desc bool) *Column {
		return &Column{Name: name, Type: typ, Desc: desc}
	}
	def := &Table{Keyspace: "ks", Name: "t", PartitionKey: []*Column{col("a", types.TextType, false), col("B", types.IntType, false)},
		Clustering: []*Column{col("c", types.TimestampType, true), col("d", types.BlobType, false), col("e", types.DoubleType, false)}}
	key := func(a string, b int, e float64) []byte {
		p := partitionPrefix(serializePartitionKey([][]byte{[]byte(a), int32Bytes(b)}))
		k, err := appendClustering(p, def, [][]byte{binary.BigEndian.AppendUint64(nil, 1769853600123), {0, 0xff}, binary.BigEndian.AppendUint64(nil, math.Float64bits(e))})
		require.NoError(t, err)
		return k
	}
	static := append(partitionPrefix(serializePartitionKey([][]byte{[]byte("x"), int32Bytes(1)})), headerSuffix)
	whole := tokens{math.MinInt64, math.MaxInt64}
	for want, k := range map[string][]byte{
		`{"a": "x\"y", "B": -1, "c": "2026-01-31 10:00:00.123Z", "d": "0x00ff", "e": 1.5}`: key("x\"y", -1, 1.5),
		`{"a": "x", "B": 1}`: static,
		`{"a": "<é>", "B": 1, "c": "2026-01-31 10:00:00.123Z", "d": "0x00ff", "e": "-Infinity"}`: key("<é>", 1, math.Inf(-1)),
		// What JSON has no form of.
		"0x" + hex.EncodeToString(key("\xff", 1, 1)): key("\xff", 1, 1),
	} {
		require.Equal(t, want, keyText(def, k))
		p := &cdcPiece{tokens: whole, copying: true, copied: want}
		require.NoError(t, p.find(def))
		require.Equal(t, k, p.after)
	}
	for _, bad := range []string{"x", "7", "0xzz", "0x00", `{"a": "x", "B": "y"}`, `{"a": "x", "B": null}`} {
		require.Error(t, (&cdcPiece{tokens: whole, copied: bad}).find(def), bad)
	}
	require.Error(t, (&cdcPiece{tokens: tokens{0, 0}, copied: `{"a": "x", "B": 1}`}).find(def), "another range's")
	// Columns renamed since: the range is copied again.
	p := &cdcPiece{tokens: whole, copying: true, copied: `{"old": "x", "B": 1}`}
	require.NoError(t, p.find(def))
	require.Empty(t, p.after)
}

// TestCDCCopyResumed: a copy goes on after the last row it says it copied.
func TestCDCCopyResumed(t *testing.T) {
	c := newCDCCluster(t, 3, nil)
	c.ok(0, one, `CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}`)
	c.ok(0, one, `CREATE TABLE ks.big (p int, c text, v text, PRIMARY KEY (p, c)) WITH transactional_mode = 'full' AND cdc = 'order'`)
	big := strings.Repeat("x", 100_000)
	const rows = 60
	for i := range rows {
		c.ok(i%3, quorum, `INSERT INTO ks.big (p, c, v) VALUES (?, ?, '`+big+`')`, i%2, fmt.Sprint("k", i))
	}
	seen := map[string]int{}
	var pos *changestream.Position
	resumed := 0
	for copying := true; copying; {
		s := c.stream(resumed%3, &changestream.StreamRequest{Tables: []*changestream.TableRequest{{Select: "SELECT * FROM ks.big"}}, Position: pos})
		var sc *changestream.Schema
		for at := ""; copying && at == ""; { // until within a range
			r, err := s.s.Recv()
			require.NoError(t, err)
			for _, tb := range r.Tables {
				if tb.Schema != nil {
					sc = tb.Schema
				}
				for _, ch := range tb.Changes {
					seen[changedKey(sc, ch)]++
				}
			}
			pos, copying = r.Position, r.Position.Copying()
			for _, p := range pos.Parts {
				for _, rg := range p.Ranges {
					at += rg.Copied
				}
			}
			if at != "" {
				require.Regexp(t, `^\{"p": \d, "c": "k\d+"\}`, at)
				resumed++
			}
		}
	}
	require.Greater(t, resumed, 1)
	require.Len(t, seen, rows)
	for k, n := range seen {
		require.Equal(t, 1, n, k)
	}
}

// since is a position of a time a client chose.
func since(at int64) *changestream.Position {
	return &changestream.Position{Parts: []*changestream.Position_Part{{Ranges: []*changestream.Position_Range{{Timestamp: at}}}}}
}

// TestCDCSince: streams that begin at a time have the changes made since,
// and no others, across schema changes and TRUNCATE.
func TestCDCSince(t *testing.T) {
	c := newCDCCluster(t, 3, nil)
	c.createTables(3, 2, cdcTestTable)
	s := c.latest(0)
	var at []int64 // of the changes, each of t0 and t1
	insert := func(n int) {
		for i := range 2 {
			c.ok(n%3, quorum, fmt.Sprintf(`INSERT INTO ks.t%d (p, c, v) VALUES (?, 1, 1)`, i), n)
			for got := false; !got; {
				r, err := s.s.Recv()
				require.NoError(t, err)
				for _, tb := range r.Tables {
					for _, ch := range tb.Changes {
						at, got = append(at, ch.Timestamp), true
					}
				}
			}
		}
	}
	insert(1)
	insert(2)
	c.ok(0, one, `ALTER TABLE ks.t0 ADD w int`) // a new epoch
	insert(3)
	c.ok(0, one, `TRUNCATE ks.t0`)
	insert(4)
	change := func(tb, n int) string {
		op := "WRITE"
		if tb == 0 && n > 2 {
			op = "INSERT" // (without w, a part of the row)
		}
		return fmt.Sprintf("t%d: %s {p=%d c=1}: {-} -> {p=%d c=1 v=1}", tb, op, n, n)
	}
	marks := 100
	read := func(node int, at int64) (out []string) {
		s := c.stream(node, &changestream.StreamRequest{Position: since(at)})
		// All until a change of each table made now.
		marks++
		for i := range 2 {
			c.ok(0, quorum, fmt.Sprintf(`INSERT INTO ks.t%d (p, c, v) VALUES (?, 1, 1)`, i), marks)
		}
		for left := 2; left > 0; {
			switch x := s.next(1)[0]; {
			case x == change(0, marks) || x == change(1, marks):
				left--
			case !strings.Contains(x, "{p=1"+fmt.Sprint(marks)[1:2]): // (another read's)
				out = append(out, x)
			}
		}
		return out
	}
	truncated := "t0: TRUNCATED"
	require.ElementsMatch(t, []string{change(0, 1), change(0, 2), change(0, 3), change(0, 4), truncated,
		change(1, 1), change(1, 2), change(1, 3), change(1, 4)}, read(0, at[0]))
	// The time itself is included, one after it is not.
	require.ElementsMatch(t, []string{change(0, 2), change(0, 3), change(0, 4), truncated,
		change(1, 2), change(1, 3), change(1, 4)}, read(1, at[2]))
	require.ElementsMatch(t, []string{change(0, 3), change(0, 4), truncated,
		change(1, 2), change(1, 3), change(1, 4)}, read(2, at[2]+1))
	// After the TRUNCATE.
	require.ElementsMatch(t, []string{change(0, 4), change(1, 4)}, read(0, at[6]))

	code := func(pos *changestream.Position, tables ...string) codes.Code {
		return status.Code(c.stream(0, &changestream.StreamRequest{Tables: selects(tables...), Position: pos}).err())
	}
	// Older than what is kept, or than the first change captured.
	require.Equal(t, codes.OutOfRange, code(since(1), "t0"))
	c.ok(0, one, `CREATE TABLE ks.late (p int PRIMARY KEY) WITH transactional_mode = 'full'`)
	require.Equal(t, codes.FailedPrecondition, code(since(at[0]), "late"))
	c.ok(0, one, `ALTER TABLE ks.late WITH cdc = 'order'`)
	require.Equal(t, codes.OutOfRange, code(since(at[0]), "late"))
	require.Equal(t, codes.NotFound, code(since(at[0]), "none"))
	require.Equal(t, codes.InvalidArgument, code(since(time.Now().Add(time.Hour).UnixMicro()), "t0"))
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
	f.mu.Lock()
	require.Len(t, f.position.Parts, 1, "tables that do not change share a timestamp")
	require.Len(t, f.position.Parts[0].Ranges, 1)
	f.mu.Unlock()
	stop := c.load(2)
	time.Sleep(time.Second)
	acked := stop()
	c.wait(f)
	c.received(acked, f)
	f.mu.Lock()
	defer f.mu.Unlock()
	require.Less(t, proto.Size(f.position), 40_000)
}
