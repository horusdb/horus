// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

package db

import (
	"cmp"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"math/rand/v2"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/vfs"
	"github.com/datastax/go-cassandra-native-protocol/message"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/horusdb/horus/changestream"
)

// cdcCluster is a cluster whose nodes serve change streams.
type cdcCluster struct {
	*testCluster
	// tables are those of keyspace ks that are written and followed, t if
	// none are set.
	tables []string
	mu     sync.Mutex
	conns  map[*DB]*cdcConn
}

type cdcConn struct {
	srv *grpc.Server
	cc  *grpc.ClientConn
}

func newCDCCluster(t *testing.T, n int, tweak func(*ClusterOptions)) *cdcCluster {
	return newCDCClusterOn(t, n, func() vfs.FS { return vfs.NewMem() }, tweak)
}

// newCDCClusterOn is newCDCCluster with the nodes' file systems.
func newCDCClusterOn(t *testing.T, n int, fs func() vfs.FS, tweak func(*ClusterOptions), options ...func(*Options)) *cdcCluster {
	c := &cdcCluster{testCluster: &testCluster{t: t}, conns: map[*DB]*cdcConn{}}
	c.tweak = func(o *ClusterOptions) {
		o.CDCHeartbeat = 500 * time.Millisecond
		if tweak != nil {
			tweak(o)
		}
	}
	for _, f := range options {
		c.options = f
	}
	for i := range n {
		c.add()
		c.fs[i] = fs()
	}
	for i := range c.nodes {
		c.start(i)
	}
	t.Cleanup(func() {
		for i, d := range c.nodes {
			if d != nil {
				c.kill(i)
			}
		}
	})
	c.waitConverged()
	return c
}

func (c *cdcCluster) all() []string {
	if c.tables == nil {
		return []string{"t"}
	}
	return c.tables
}

// selects are requests of tables of ks, with all their columns.
func selects(tables ...string) (out []*changestream.TableRequest) {
	for _, t := range tables {
		out = append(out, &changestream.TableRequest{Select: "SELECT * FROM ks." + t})
	}
	return out
}

// client returns a client of a node's change streams.
func (c *cdcCluster) client(d *DB) changestream.ChangeStreamClient {
	c.mu.Lock()
	defer c.mu.Unlock()
	if conn := c.conns[d]; conn != nil {
		return changestream.NewChangeStreamClient(conn.cc)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(c.t, err)
	srv := grpc.NewServer(grpc.WaitForHandlers(true))
	changestream.RegisterChangeStreamServer(srv, d.ChangeStreams())
	go func() { _ = srv.Serve(ln) }()
	cc, err := grpc.NewClient(ln.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(c.t, err)
	c.conns[d] = &cdcConn{srv, cc}
	return changestream.NewChangeStreamClient(cc)
}

// kill stops a node and its streams.
func (c *cdcCluster) kill(i int) { require.NoError(c.t, c.shut(i)) }

func (c *cdcCluster) shut(i int) error {
	c.mu.Lock()
	d := c.nodes[i]
	conn := c.conns[d]
	delete(c.conns, d)
	c.nodes[i] = nil
	c.mu.Unlock()
	if conn != nil {
		conn.srv.Stop()
		conn.cc.Close()
	}
	return d.Close()
}

func (c *cdcCluster) restart(i int) {
	d, err := c.open(i, "", nil)
	require.NoError(c.t, err)
	c.mu.Lock()
	c.nodes[i] = d
	c.mu.Unlock()
}

// node returns a running node.
func (c *cdcCluster) node(rng *rand.Rand) (int, *DB) {
	for {
		c.mu.Lock()
		i := rng.IntN(len(c.nodes))
		d := c.nodes[i]
		c.mu.Unlock()
		if d != nil {
			return i, d
		}
		time.Sleep(time.Millisecond)
	}
}

func (c *cdcCluster) createTable(rf int, def string) {
	c.ok(0, one, fmt.Sprintf(`CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': %d}`, rf))
	c.ok(0, one, `CREATE TABLE ks.t (`+def+`) WITH transactional_mode = 'full' AND cdc = 'order'`)
}

// rowField is a column of a row a stream sent.
type rowField struct{ name, value string }

func rowFields(r string) (out []rowField) {
	d := json.NewDecoder(strings.NewReader(r))
	_, err := d.Token()
	for err == nil && d.More() {
		var name json.Token
		var v json.RawMessage
		if name, err = d.Token(); err == nil {
			err = d.Decode(&v)
		}
		var s string
		if json.Unmarshal(v, &s) != nil {
			s = string(v)
		}
		out = append(out, rowField{fmt.Sprint(name), s})
	}
	if err != nil {
		panic(fmt.Sprintf("the row %s: %v", r, err))
	}
	return out
}

// streamText formats a row's values, or those of the primary key only.
func streamText(sc *changestream.Schema, r string, key bool) string {
	if r == "" {
		return "-"
	}
	var out []string
	for _, f := range rowFields(r) {
		i := slices.IndexFunc(sc.Columns, func(c *changestream.Column) bool { return c.Name == f.name })
		if k := sc.Columns[i].Kind; !key || k == changestream.Column_PARTITION_KEY || k == changestream.Column_CLUSTERING {
			out = append(out, f.name+"="+f.value)
		}
	}
	return strings.Join(out, " ")
}

// changedKey is the primary key of the row that a change is of.
func changedKey(sc *changestream.Schema, c *changestream.Change) string {
	return streamText(sc, cmp.Or(c.After, c.Before), true)
}

// isStatic reports whether a change is of static columns: it lacks the
// clustering columns.
func isStatic(sc *changestream.Schema, c *changestream.Change) bool {
	n := 0
	for _, col := range sc.Columns {
		if col.Kind == changestream.Column_PARTITION_KEY || col.Kind == changestream.Column_CLUSTERING {
			n++
		}
	}
	return strings.Count(changedKey(sc, c), "=") < n
}

func changeText(sc *changestream.Schema, c *changestream.Change) string {
	op := c.Operation.String()
	if isStatic(sc, c) {
		op += " STATIC"
	}
	return fmt.Sprintf("%s {%s}: {%s} -> {%s}", op, changedKey(sc, c), streamText(sc, c.Before, false), streamText(sc, c.After, false))
}

// testStream is a stream, read in the test's goroutine.
type testStream struct {
	t      testing.TB
	s      changestream.ChangeStream_StreamClient
	schema map[string]*changestream.Schema
	pos    *changestream.Position
	// queue are the changes and events received, those of other tables than
	// t with its name before them.
	queue  []string
	copied bool
}

func (c *cdcCluster) stream(node int, req *changestream.StreamRequest) *testStream {
	ctx, cancel := context.WithCancel(context.Background())
	c.t.Cleanup(cancel)
	if req.Tables == nil {
		req.Tables = selects(c.all()...)
	}
	s, err := c.client(c.nodes[node]).Stream(ctx, req)
	require.NoError(c.t, err)
	return &testStream{t: c.t, s: s, schema: map[string]*changestream.Schema{}}
}

// latest starts a stream of the changes from now on.
func (c *cdcCluster) latest(node int) *testStream {
	s := c.stream(node, &changestream.StreamRequest{Start: changestream.Start_START_LATEST})
	s.recv()
	require.Empty(c.t, s.queue)
	require.Len(c.t, s.schema, len(c.all()))
	return s
}

func (s *testStream) recv() {
	s.t.Helper()
	timer := time.AfterFunc(20*time.Second, func() { panic("no response on the change stream for 20 s") })
	defer timer.Stop()
	r, err := s.s.Recv()
	require.NoError(s.t, err)
	require.NotNil(s.t, r.Position)
	s.pos, s.copied = r.Position, !r.Position.Copying()
	for _, t := range r.Tables {
		if t.Schema != nil {
			s.schema[t.Table] = t.Schema
		}
		require.NotNil(s.t, s.schema[t.Table])
		prefix := ""
		if t.Table != "t" {
			prefix = t.Table + ": "
		}
		for _, ch := range t.Changes {
			s.queue = append(s.queue, prefix+changeText(s.schema[t.Table], ch))
		}
		if t.Event != changestream.Event_NONE {
			s.queue = append(s.queue, prefix+t.Event.String())
		}
	}
}

// next returns the next n changes.
func (s *testStream) next(n int) []string {
	s.t.Helper()
	for len(s.queue) < n {
		s.recv()
	}
	out := s.queue[:n:n]
	s.queue = s.queue[n:]
	return out
}

func (s *testStream) err() error {
	for {
		if _, err := s.s.Recv(); err != nil {
			return err
		}
	}
}

// TestCDCChanges: what each kind of statement records.
func TestCDCChanges(t *testing.T) {
	c := newCDCCluster(t, 3, nil)
	c.createTable(3, `p int, c int, v int, w text, s text STATIC, m map<text, int>, PRIMARY KEY (p, c)`)
	s := c.latest(1)
	for _, step := range []struct {
		q    string
		want []string
	}{
		{`INSERT INTO ks.t (p, c, v) VALUES (1, 1, 10)`, []string{`INSERT {p=1 c=1}: {-} -> {p=1 c=1 v=10}`}},
		{`UPDATE ks.t SET w = 'x' WHERE p = 1 AND c = 1`, []string{`UPDATE {p=1 c=1}: {p=1 c=1 v=10} -> {p=1 c=1 v=10 w=x}`}},
		{`UPDATE ks.t SET s = 'st' WHERE p = 1`, []string{`INSERT STATIC {p=1}: {-} -> {p=1 s=st}`}},
		{`UPDATE ks.t SET m = {'a': 1} WHERE p = 1 AND c = 2`, []string{`INSERT {p=1 c=2}: {-} -> {p=1 c=2 m={"a": 1}}`}},
		{`UPDATE ks.t SET m = m - {'a'} WHERE p = 1 AND c = 2`, []string{`DELETE {p=1 c=2}: {p=1 c=2 m={"a": 1}} -> {-}`}},
		{`INSERT INTO ks.t (p, c, v) VALUES (1, 1, 99) IF NOT EXISTS`, nil},
		{`UPDATE ks.t SET v = 11 WHERE p = 1 AND c = 1 IF v = 10`, []string{`UPDATE {p=1 c=1}: {p=1 c=1 v=10 w=x} -> {p=1 c=1 v=11 w=x}`}},
		{`DELETE w FROM ks.t WHERE p = 1 AND c = 1`, []string{`UPDATE {p=1 c=1}: {p=1 c=1 v=11 w=x} -> {p=1 c=1 v=11}`}},
		{`DELETE FROM ks.t WHERE p = 1 AND c = 77`, nil}, // there is none
		{`DELETE FROM ks.t WHERE p = 1 AND c > 77`, nil},
		{`BEGIN BATCH INSERT INTO ks.t (p, c, v) VALUES (1, 3, 30); INSERT INTO ks.t (p, c, v) VALUES (1, 4, 40); INSERT INTO ks.t (p, c, v) VALUES (1, 5, 50); APPLY BATCH`, []string{
			`INSERT {p=1 c=3}: {-} -> {p=1 c=3 v=30}`, `INSERT {p=1 c=4}: {-} -> {p=1 c=4 v=40}`, `INSERT {p=1 c=5}: {-} -> {p=1 c=5 v=50}`}},
		{`DELETE FROM ks.t WHERE p = 1 AND c >= 4`, []string{`DELETE {p=1 c=4}: {p=1 c=4 v=40} -> {-}`, `DELETE {p=1 c=5}: {p=1 c=5 v=50} -> {-}`}},
		{`BEGIN TRANSACTION LET r = (SELECT v FROM ks.t WHERE p = 1 AND c = 3); IF r.v = 30 THEN UPDATE ks.t SET v = r.v WHERE p = 1 AND c = 6; DELETE FROM ks.t WHERE p = 1 AND c = 3; END IF COMMIT TRANSACTION`, []string{
			`DELETE {p=1 c=3}: {p=1 c=3 v=30} -> {-}`, `INSERT {p=1 c=6}: {-} -> {p=1 c=6 v=30}`}},
		{`BEGIN TRANSACTION LET r = (SELECT v FROM ks.t WHERE p = 1 AND c = 1); UPDATE ks.t SET v = 7 WHERE p = 1 AND c = r.v; COMMIT TRANSACTION`, []string{`INSERT {p=1 c=11}: {-} -> {p=1 c=11 v=7}`}},
		{`BEGIN TRANSACTION UPDATE ks.t SET v += 1 WHERE p = 1 AND c = 6; COMMIT TRANSACTION`, []string{`UPDATE {p=1 c=6}: {p=1 c=6 v=30} -> {p=1 c=6 v=31}`}},
		{`UPDATE ks.t SET v = null WHERE p = 1 AND c = 6`, []string{`DELETE {p=1 c=6}: {p=1 c=6 v=31} -> {-}`}},
		{`DELETE FROM ks.t WHERE p = 1`, []string{`DELETE STATIC {p=1}: {p=1 s=st} -> {-}`, `DELETE {p=1 c=1}: {p=1 c=1 v=11} -> {-}`, `DELETE {p=1 c=11}: {p=1 c=11 v=7} -> {-}`}},
		{`INSERT INTO ks.t (p, c, v) VALUES (1, 1, 12)`, []string{`INSERT {p=1 c=1}: {-} -> {p=1 c=1 v=12}`}},
		{`INSERT INTO ks.t (p, s) VALUES (1, 'a') IF NOT EXISTS`, []string{`INSERT STATIC {p=1}: {-} -> {p=1 s=a}`}},
		{`INSERT INTO ks.t (p, s) VALUES (1, 'b') IF NOT EXISTS`, nil},
		{`INSERT INTO ks.t (p, s) VALUES (1, 'c')`, []string{`UPDATE STATIC {p=1}: {p=1 s=a} -> {p=1 s=c}`}},
		{`BEGIN TRANSACTION INSERT INTO ks.t (p, s) VALUES (1, 'd'); COMMIT TRANSACTION`, []string{`UPDATE STATIC {p=1}: {p=1 s=c} -> {p=1 s=d}`}},
	} {
		res := c.exec(rand.IntN(3), one, step.q)
		if e, bad := res.(message.Error); bad {
			t.Fatalf("%s: %s", step.q, e.GetErrorMessage())
		}
		if len(step.want) > 0 {
			require.Equal(t, step.want, s.next(len(step.want)), step.q)
		}
	}
	// A new column: its definition comes before its values.
	c.ok(2, one, `ALTER TABLE ks.t ADD a int`)
	c.ok(0, one, `UPDATE ks.t SET a = 5 WHERE p = 1 AND c = 1`)
	require.Equal(t, []string{`UPDATE {p=1 c=1}: {p=1 c=1 v=12} -> {p=1 c=1 a=5 v=12}`}, s.next(1))
	require.Empty(t, s.queue)
	c.checkLogs(1)
}

// TestCDCDroppedColumn: changes recorded before a column was dropped are
// streamed as if it had never been, as a copy of the table is.
func TestCDCDroppedColumn(t *testing.T) {
	c := newCDCCluster(t, 1, nil)
	c.createTable(1, `p int, c int, v int, w int, s int STATIC, PRIMARY KEY (p, c)`)
	early := c.latest(0)
	for _, q := range []string{
		`UPDATE ks.t SET s = 1 WHERE p = 1`,              // nothing is left of it
		`UPDATE ks.t SET w = 1 WHERE p = 1 AND c = 1`,    // nor of it
		`UPDATE ks.t SET v = 2 WHERE p = 1 AND c = 1`,    // makes the row
		`UPDATE ks.t SET w = 3 WHERE p = 1 AND c = 1`,    // changes nothing any more
		`UPDATE ks.t SET v = null WHERE p = 1 AND c = 1`, // deletes it
		`UPDATE ks.t SET s = null WHERE p = 1`,           // nothing
		`INSERT INTO ks.t (p, c, w) VALUES (1, 2, 4)`,    // a row all the same
		`UPDATE ks.t SET w = 5 WHERE p = 1 AND c = 3`,    // nothing
		`UPDATE ks.t SET v = 6, w = 6 WHERE p = 1 AND c = 4`,
	} {
		c.ok(0, one, q)
	}
	c.ok(0, one, `ALTER TABLE ks.t DROP w`)
	c.ok(0, one, `ALTER TABLE ks.t DROP s`)
	c.ok(0, one, `INSERT INTO ks.t (p, c, v) VALUES (9, 9, 9)`)
	s := c.stream(0, &changestream.StreamRequest{Position: early.pos})
	require.Equal(t, []string{
		`INSERT {p=1 c=1}: {-} -> {p=1 c=1 v=2}`,
		`UPDATE {p=1 c=1}: {p=1 c=1 v=2} -> {p=1 c=1 v=2}`,
		`DELETE {p=1 c=1}: {p=1 c=1 v=2} -> {-}`,
		`INSERT {p=1 c=2}: {-} -> {p=1 c=2}`,
		`INSERT {p=1 c=4}: {-} -> {p=1 c=4 v=6}`,
		`WRITE {p=9 c=9}: {-} -> {p=9 c=9 v=9}`,
	}, s.next(6))
}

// checkLogs checks that every replica holds the same CDC log, and, if
// min is not 0, at least that many changes.
func (c *cdcCluster) checkLogs(min int) {
	c.t.Helper()
	read := func(d *DB) map[string]string {
		out := map[string]string{}
		for id := range d.schema.Load().byCDC { // (ended ones too)
			require.NoError(c.t, d.engine.ReadLog(id, nil, nil, func(k, v []byte) bool {
				out[fmt.Sprintf("%08x", uint64(id))+string(k)] = string(v)
				return true
			}))
		}
		return out
	}
	var lacks []string // of the last try that ended
	defer func() {
		for _, l := range lacks {
			c.t.Log(l)
		}
	}()
	require.Eventually(c.t, func() bool {
		var lack []string
		all := map[string]map[string]string{}
		merged := map[string]string{}
		var p *proxy
		for _, d := range c.nodes {
			if d != nil {
				p = d.proxy
				all[d.local.HostID] = read(d)
				for k, v := range all[d.local.HostID] {
					if old, ok := merged[k]; ok {
						require.Equal(c.t, old, v, "replicas recorded different changes at a position")
					}
					merged[k] = v
				}
			}
		}
		if len(merged) < min {
			return false
		}
		repl := p.d.schema.Load().Keyspaces["ks"].Replication
		for k := range merged {
			tok, err := cdcKeyToken([]byte(k[8:]))
			require.NoError(c.t, err)
			for _, n := range p.ring.Load().Replicas(repl, tok) {
				if m := all[n.HostID]; m != nil {
					if _, ok := m[k]; !ok {
						lack = append(lack, fmt.Sprintf("node %s lacks change %x", n.HostID, k))
					}
				}
			}
		}
		lacks = lack
		return len(lack) == 0
	}, 30*time.Second, 200*time.Millisecond, "a replica lacks changes the others have")
}

// TestCDCRefused: where changes are not captured, and what is refused while
// they are.
func TestCDCRefused(t *testing.T) {
	c := newCDCCluster(t, 1, nil)
	c.ok(0, one, `CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}`)
	refused := func(q, why string) {
		t.Helper()
		e, ok := c.exec(0, one, q).(message.Error)
		require.True(t, ok, q)
		require.Contains(t, e.GetErrorMessage(), why, q)
	}
	refused(`CREATE TABLE ks.t (p int PRIMARY KEY) WITH cdc = 'order'`, "transactional_mode 'full'")
	refused(`CREATE TABLE ks.t (p int PRIMARY KEY) WITH cdc = 'order' AND transactional_mode = 'mixed_reads'`, "transactional_mode 'full'")
	c.ok(0, one, `CREATE TABLE ks.t (p int, c int, v int, PRIMARY KEY (p, c)) WITH transactional_mode = 'full'`)
	notOn := c.stream(0, &changestream.StreamRequest{}).err()
	require.Equal(t, codes.FailedPrecondition, status.Code(notOn), notOn)
	c.ok(0, one, `CREATE TABLE ks.u (p int PRIMARY KEY, v int) WITH transactional_mode = 'full' AND cdc = 'order'`)
	for q, code := range map[string]codes.Code{
		`SELECT * FROM ks.nope`:             codes.NotFound,
		`SELECT * FROM nope.u`:              codes.NotFound,
		`SELECT nope FROM ks.u`:             codes.InvalidArgument,
		`SELECT * FROM u`:                   codes.InvalidArgument,
		`SELECT * FROM ks.u WHERE nope = 1`: codes.InvalidArgument,
		`SELECT * FROM ks.u LIMIT 1`:        codes.InvalidArgument,
		`SELECT DISTINCT p FROM ks.u`:       codes.InvalidArgument,
		`SELECT JSON * FROM ks.u`:           codes.InvalidArgument,
		`SELECT v AS w FROM ks.u`:           codes.InvalidArgument,
		`SELECT writetime(v) FROM ks.u`:     codes.InvalidArgument,
		`SELECT count(*) FROM ks.u`:         codes.InvalidArgument,
		`INSERT INTO ks.u (p) VALUES (1)`:   codes.InvalidArgument,
		`nonsense`:                          codes.InvalidArgument,
	} {
		err := c.stream(0, &changestream.StreamRequest{Tables: []*changestream.TableRequest{{Select: q}}}).err()
		require.Equal(t, code, status.Code(err), "%s: %v", q, err)
	}
	require.Equal(t, codes.InvalidArgument, status.Code(c.stream(0, &changestream.StreamRequest{Tables: selects("u", "u")}).err()))
	require.Equal(t, codes.InvalidArgument, status.Code(c.stream(0, &changestream.StreamRequest{Tables: []*changestream.TableRequest{}}).err()))
	c.ok(0, one, `ALTER TABLE ks.t WITH cdc = 'order'`)
	refused(`ALTER TABLE ks.t WITH transactional_mode = 'mixed_reads'`, "cdc = false first")
	refused(`ALTER KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}`, "has cdc enabled")
	require.Equal(t, codes.InvalidArgument, status.Code(c.stream(0, &changestream.StreamRequest{Position: &changestream.Position{Parts: []*changestream.Position_Part{{}}}}).err()))

	// A deletion of too many rows at once, whose changes would be a huge
	// transaction.
	for i := 0; i < maxCDCRows+1; i += 500 {
		var b strings.Builder
		for j := i; j < min(i+500, maxCDCRows+1); j++ {
			fmt.Fprintf(&b, "INSERT INTO ks.t (p, c, v) VALUES (1, %d, 0); ", j)
		}
		c.ok(0, one, `BEGIN UNLOGGED BATCH `+b.String()+`APPLY BATCH`)
	}
	refused(`DELETE FROM ks.t WHERE p = 1`, "at most 10000 rows")
	c.ok(0, one, `DELETE FROM ks.t WHERE p = 1 AND c < 5000`)
	c.ok(0, one, `DELETE FROM ks.t WHERE p = 1`)

	// Positions whose changes may be gone: of the log there is, and of one
	// that ended and was forgotten. The error names the table, which begins
	// again alone.
	c.nodes[0].proxy.opts.CDCRetention = time.Second
	c.ok(0, one, `ALTER TABLE ks.t WITH cdc = false`)
	c.ok(0, one, `ALTER TABLE ks.t WITH cdc = 'order'`)
	both := &changestream.StreamRequest{Tables: selects("t", "u"), Start: changestream.Start_START_LATEST}
	s := c.stream(0, both)
	s.recv()
	time.Sleep(1200 * time.Millisecond)
	both.Position = s.pos
	tooOld := func() {
		t.Helper()
		err := c.stream(0, both).err()
		require.Equal(t, codes.OutOfRange, status.Code(err), err)
		require.Contains(t, err.Error(), "ks.t ")
	}
	tooOld()
	c.ok(0, one, `TRUNCATE ks.t`)
	d := c.nodes[0]
	require.Len(t, d.schema.Load().EndedLogs, 2) // (and that of cdc = false)
	now := d.opts.Now
	d.opts.Now = func() time.Time { return now().Add(2 * time.Hour) }
	c.ok(0, one, `CREATE TABLE ks.other (p int PRIMARY KEY)`) // forgets those that expired
	d.opts.Now = now
	require.Len(t, d.schema.Load().EndedLogs, 1)
	tooOld()
	require.True(t, both.Position.Forget("ks", "t"))
	s = c.stream(0, both)
	c.ok(0, one, `INSERT INTO ks.u (p) VALUES (5)`)
	require.Equal(t, []string{"u: INSERT {p=5}: {-} -> {p=5}"}, s.next(1))
}

// TestCDCAuth: a stream needs the credentials and permissions a SELECT of
// the table does.
func TestCDCAuth(t *testing.T) {
	c := &cdcCluster{testCluster: newTestClusterWith(t, 1, func(o *Options) { o.Authenticator, o.Authorizer = true, true }), conns: map[*DB]*cdcConn{}}
	d := c.nodes[0]
	admin := func(q string) {
		t.Helper()
		p, err := d.Prepare("", q)
		require.NoError(t, err)
		res := d.Execute(p, &RequestOptions{User: "cassandra"})
		if e, ok := res.(message.Error); ok {
			t.Fatalf("%s: %s", q, e.GetErrorMessage())
		}
	}
	admin(`CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}`)
	admin(`CREATE TABLE ks.t (p int PRIMARY KEY) WITH transactional_mode = 'full' AND cdc = 'order'`)
	admin(`CREATE ROLE reader WITH PASSWORD = 'pw' AND LOGIN = true`)
	open := func(user, pw string) error {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		if user != "" {
			ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Basic "+base64.StdEncoding.EncodeToString([]byte(user+":"+pw)))
		}
		s, err := c.client(d).Stream(ctx, &changestream.StreamRequest{Tables: selects("t")})
		require.NoError(t, err)
		_, err = s.Recv()
		return err
	}
	require.Equal(t, codes.Unauthenticated, status.Code(open("", "")))
	require.Equal(t, codes.Unauthenticated, status.Code(open("reader", "wrong")))
	require.Equal(t, codes.PermissionDenied, status.Code(open("reader", "pw")))
	admin(`GRANT SELECT ON ks.t TO reader`)
	require.NoError(t, open("reader", "pw"))
	conn := c.conns[d]
	conn.cc.Close()
	conn.srv.Stop()
}

// follower consumes a table's stream as an application does: it keeps the
// table it makes of the changes and the position after them, and, when the
// stream breaks, goes on from there on another node. It checks that what it
// receives again is what it received before, at the same positions, and that
// a row's changes only go forward.
type follower struct {
	c      *cdcCluster
	ranges []*changestream.TokenRange
	// lag is the share of responses after which it forgets the last ones'
	// positions, as if it had crashed before saving them.
	lag    float64
	broken atomic.Bool // drop the connection now

	mu       sync.Mutex
	rows     map[string]string // key -> row, as of the changes
	at       map[string]int64  // key -> timestamp of its last change or copy
	seen     map[string]string // key and timestamp -> change
	before   map[string]string // what seen had when their table was first truncated or dropped
	last     map[string]int64  // key -> timestamp of its last new change
	values   map[string]bool   // key=value of every row state received
	position *changestream.Position
	copied   bool
	repeats  int
	resumes  int
	events   int
	problem  string
	wg       sync.WaitGroup
	cancel   context.CancelFunc
}

func (c *cdcCluster) follow(start changestream.Start, lag float64, ranges ...*changestream.TokenRange) *follower {
	ctx, cancel := context.WithCancel(context.Background())
	f := &follower{c: c, lag: lag, ranges: ranges, rows: map[string]string{}, at: map[string]int64{}, seen: map[string]string{},
		before: map[string]string{}, last: map[string]int64{}, values: map[string]bool{}, cancel: cancel}
	c.t.Cleanup(func() { cancel(); f.wg.Wait() })
	started := make(chan struct{})
	var once sync.Once
	f.wg.Add(1)
	go func() {
		defer f.wg.Done()
		rng := rand.New(rand.NewPCG(1, 2))
		var saved *changestream.Position
		for ctx.Err() == nil {
			_, d := c.node(rng)
			sctx, stop := context.WithCancel(ctx)
			s, err := c.client(d).Stream(sctx, &changestream.StreamRequest{Tables: selects(c.all()...), Position: saved, Start: start, Ranges: ranges})
			schemas := map[string]*changestream.Schema{}
			for err == nil {
				var r *changestream.StreamResponse
				if r, err = s.Recv(); err != nil {
					break
				}
				f.handle(schemas, r)
				once.Do(func() { close(started) })
				// (The first is always saved: without one, the latest changes
				// start again from when it comes back.)
				if saved == nil || rng.Float64() >= f.lag {
					saved = r.Position
				}
				if f.broken.Swap(false) {
					break
				}
			}
			stop()
			f.mu.Lock()
			f.resumes++
			switch status.Code(err) {
			case codes.OK, codes.Unavailable, codes.Canceled:
			default:
				if !errors.Is(err, io.EOF) && ctx.Err() == nil {
					f.problem = err.Error()
				}
			}
			f.mu.Unlock()
			select {
			case <-ctx.Done():
			case <-time.After(20 * time.Millisecond):
			}
		}
	}()
	if start == changestream.Start_START_LATEST {
		select {
		case <-started:
		case <-time.After(20 * time.Second):
			c.t.Fatal("the stream did not start")
		}
	}
	return f
}

func (f *follower) handle(schemas map[string]*changestream.Schema, r *changestream.StreamResponse) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, t := range r.Tables {
		if t.Schema != nil {
			schemas[t.Table] = t.Schema
		}
		sc := schemas[t.Table]
		if sc == nil {
			f.problem = "changes before the schema"
			return
		}
		for _, c := range t.Changes {
			f.change(t.Table, sc, c)
		}
		switch t.Event {
		case changestream.Event_TRUNCATED, changestream.Event_DROPPED:
			f.events++
			// (The timestamps begin anew too: docs/cdc.md.)
			maps.DeleteFunc(f.rows, func(k, _ string) bool { return strings.HasPrefix(k, t.Table+" ") })
			for _, m := range []map[string]int64{f.at, f.last} {
				maps.DeleteFunc(m, func(k string, _ int64) bool { return strings.HasPrefix(k, t.Table+" ") })
			}
			for id, text := range f.seen {
				if _, ok := f.before[id]; !ok && strings.HasPrefix(id, t.Table+" ") {
					f.before[id] = text
				}
			}
		}
	}
	f.position, f.copied = r.Position, !r.Position.Copying()
}

func (f *follower) change(table string, sc *changestream.Schema, c *changestream.Change) {
	key := table + " " + changedKey(sc, c)
	if isStatic(sc, c) {
		key = table + " static " + changedKey(sc, c)
	}
	after := table + " " + streamText(sc, c.After, false)
	if c.Operation == changestream.Operation_COPY {
		if c.Timestamp >= f.at[key] {
			f.rows[key], f.at[key] = after, c.Timestamp
		}
		f.values[after] = true
		return
	}
	id, text := fmt.Sprintf("%s at %d", key, c.Timestamp), changeText(sc, c)
	old, ok := f.seen[id]
	before, truncated := f.before[id]
	if ok && (old == text || !truncated || old != before) {
		f.repeats++
		if old != text && !(truncated && text == before) {
			f.problem = fmt.Sprintf("the change of %s was %s, is now %s", id, old, text)
		}
	} else {
		// (New, or the first at a timestamp that the row had before its table
		// was truncated.)
		f.seen[id] = text
		if last, ok := f.last[key]; ok && c.Timestamp <= last {
			f.problem = fmt.Sprintf("%s: timestamp %d came after %d", text, c.Timestamp, last)
		}
		f.last[key] = c.Timestamp
	}
	if c.After != "" {
		f.values[after] = true
	}
	// The rule for changes received again, or copied already.
	if c.Timestamp < f.at[key] {
		return
	}
	f.at[key] = c.Timestamp
	if c.After == "" {
		delete(f.rows, key)
	} else {
		f.rows[key] = after
	}
}

// table reads the table as the follower's rows.
//
// A read waits for the writes a node just killed left halfway: until the others
// know that it is down, and have finished them. That may take longer than its
// timeout.
func (c *cdcCluster) table() map[string]string {
	c.t.Helper()
	rows := map[string]string{}
	for i, d := range c.nodes {
		if d == nil {
			continue
		}
		for _, t := range c.all() {
			q := `SELECT p, c, v FROM ks.` + t
			var res *message.RowsResult
			for deadline := time.Now().Add(10 * time.Second); res == nil; {
				m := c.exec(i, quorum, q)
				if _, slow := m.(*message.ReadTimeout); slow && time.Now().Before(deadline) {
					continue
				}
				if e, bad := m.(message.Error); bad {
					c.t.Fatalf("node %d: %s: %T %s", i, q, e, e.GetErrorMessage())
				}
				res = m.(*message.RowsResult)
			}
			for _, r := range res.Data {
				n := func(b []byte) int32 { return int32(binary.BigEndian.Uint32(b)) }
				k := fmt.Sprintf("%s p=%d c=%d", t, n(r[0]), n(r[1]))
				rows[k] = fmt.Sprintf("%s v=%d", k, n(r[2]))
			}
		}
		return rows
	}
	return nil
}

// wait waits until the followers' rows are the table's. (Read again each
// time: a write whose client was not answered, its coordinator killed, may
// be completed after a first read.)
func (c *cdcCluster) wait(fs ...*follower) {
	c.t.Helper()
	deadline := time.Now().Add(40 * time.Second)
	for {
		want := c.table()
		got := map[string]string{}
		copied := true
		for _, f := range fs {
			f.mu.Lock()
			maps.Copy(got, f.rows)
			copied = copied && f.copied
			problem := f.problem
			f.mu.Unlock()
			require.Empty(c.t, problem)
		}
		if copied && maps.Equal(want, got) {
			return
		}
		if time.Now().After(deadline) {
			n := 0
			for k := range want {
				if got[k] != want[k] && n < 10 {
					n++
					c.t.Logf("%s: the table has %q, the stream %q", k, want[k], got[k])
				}
			}
			for k := range got {
				if _, ok := want[k]; !ok && n < 20 {
					n++
					c.t.Logf("%s: only the stream has %q", k, got[k])
				}
			}
			c.t.Fatalf("the stream did not catch up: %d rows, %d in the table (copied: %t)", len(got), len(want), copied)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// load writes to random rows from several clients until stopped, and
// returns the row states whose writes were acknowledged.
func (c *cdcCluster) load(clients int) (stop func() []string) {
	done := make(chan struct{})
	var mu sync.Mutex
	var acked []string
	var value atomic.Int64
	var wg sync.WaitGroup
	for cl := range clients {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(uint64(cl), 7))
			for {
				select {
				case <-done:
					return
				default:
				}
				_, d := c.node(rng)
				tb := c.all()[rng.IntN(len(c.all()))]
				p, k, v := 37*rng.IntN(20), rng.IntN(5), value.Add(1)
				q := fmt.Sprintf(`INSERT INTO ks.%s (p, c, v) VALUES (%d, %d, %d)`, tb, p, k, v)
				switch rng.IntN(12) {
				case 0:
					q = fmt.Sprintf(`DELETE FROM ks.%s WHERE p = %d AND c = %d`, tb, p, k)
				case 1:
					q = fmt.Sprintf(`DELETE FROM ks.%s WHERE p = %d`, tb, p)
				case 2:
					q = fmt.Sprintf(`DELETE FROM ks.%s WHERE p = %d AND c > %d`, tb, p, k)
				}
				st, err := d.Prepare("", q)
				if err != nil {
					continue
				}
				if _, bad := d.Execute(st, &RequestOptions{Consistency: quorum}).(message.Error); !bad && strings.HasPrefix(q, "INSERT") {
					mu.Lock()
					acked = append(acked, fmt.Sprintf("%s p=%d c=%d v=%d", tb, p, k, v))
					mu.Unlock()
				}
			}
		}()
	}
	return func() []string {
		close(done)
		wg.Wait()
		return acked
	}
}

// received checks that followers received the state every acknowledged write
// left. (The last may be on their way still when the rows are the table's:
// a row inserted, then deleted.)
func (c *cdcCluster) received(acked []string, fs ...*follower) {
	c.t.Helper()
	missing := slices.Clone(acked)
	for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		missing = slices.DeleteFunc(missing, func(a string) bool {
			return slices.ContainsFunc(fs, func(f *follower) bool {
				f.mu.Lock()
				defer f.mu.Unlock()
				return f.values[a]
			})
		})
		if len(missing) == 0 {
			return
		}
		if time.Now().After(deadline) {
			c.t.Fatalf("no change for %d of %d acknowledged writes: %v", len(missing), len(acked), missing[:min(10, len(missing))])
		}
	}
}

const cdcTestTable = `p int, c int, v int, PRIMARY KEY (p, c)`

// TestCDCKills: nodes are killed and restarted, and connections cut, under
// writes: consumers that resume from the position they saved miss no
// change, and what they receive again has the same position.
func TestCDCKills(t *testing.T) {
	c := newCDCCluster(t, 3, nil)
	c.createTable(3, cdcTestTable)
	f := c.follow(changestream.Start_START_LATEST, 0.95)
	stop := c.load(6)
	for round := range 5 {
		time.Sleep(700 * time.Millisecond)
		c.kill(round % 3)
		time.Sleep(700 * time.Millisecond)
		f.broken.Store(true)
		c.restart(round % 3)
		c.waitConverged()
	}
	acked := stop()
	c.wait(f)
	c.received(acked, f)
	c.checkLogs(len(acked))
	f.mu.Lock()
	defer f.mu.Unlock()
	t.Logf("%d writes acknowledged, %d changes received, %d again, %d resumes", len(acked), len(f.seen), f.repeats, f.resumes)
	require.NotZero(t, f.repeats, "nothing was sent again: the test checks nothing")
	require.Greater(t, f.resumes, 3)
}

// TestCDCCopy: a stream that starts with a copy of the table, under writes
// and with its connection cut, ends up with the table; so do two that share
// its tokens.
func TestCDCCopy(t *testing.T) {
	c := newCDCCluster(t, 3, nil)
	c.createTable(2, cdcTestTable)
	c.ok(0, one, `ALTER TABLE ks.t WITH cdc = false`)
	stop := c.load(4)
	time.Sleep(500 * time.Millisecond)
	// Turned on under writes: those made with the older definition are in
	// the copy, or recorded.
	c.ok(0, one, `ALTER TABLE ks.t WITH cdc = 'order'`)
	whole := c.follow(changestream.Start_START_COPY, 0.5)
	half := int64(math.MinInt64 / 5)
	low := c.follow(changestream.Start_START_COPY, 0, &changestream.TokenRange{First: math.MinInt64, Last: half})
	high := c.follow(changestream.Start_START_COPY, 0, &changestream.TokenRange{First: half + 1, Last: math.MaxInt64})
	for range 10 {
		time.Sleep(100 * time.Millisecond)
		whole.broken.Store(true)
	}
	stop()
	c.wait(whole)
	c.wait(low, high)
	for k := range low.rows {
		_, both := high.rows[k]
		require.False(t, both, "%s in both halves", k)
	}
	// A position of the whole table goes on in halves.
	whole.cancel()
	whole.wg.Wait()
	s := c.stream(1, &changestream.StreamRequest{Position: whole.position, Ranges: []*changestream.TokenRange{{First: math.MinInt64, Last: half}}})
	s.recv()
	err := c.stream(1, &changestream.StreamRequest{Position: s.pos}).s.CloseSend()
	require.NoError(t, err)
	err = c.stream(1, &changestream.StreamRequest{Position: s.pos, Ranges: []*changestream.TokenRange{{First: half, Last: half + 1}}}).err()
	require.Equal(t, codes.InvalidArgument, status.Code(err), err)
}

// TestCDCDrop: the commit log segments with changes stay while their table
// keeps them, though all it wrote is flushed, also once it captures no more.
func TestCDCDrop(t *testing.T) {
	c := newCDCCluster(t, 3, func(o *ClusterOptions) { o.CDCRetention = 3 * time.Hour })
	c.createTable(3, cdcTestTable)
	for i := range 20 {
		c.ok(0, quorum, fmt.Sprintf(`INSERT INTO ks.t (p, c, v) VALUES (%d, 1, 1)`, i))
	}
	c.checkLogs(20)
	c.kill(1)
	c.restart(1) // moves on to a new segment
	c.waitConverged()
	d := c.nodes[1]
	kept := func(after time.Duration) bool {
		require.NoError(t, d.dropCDCSegments(time.Now().Add(after)))
		return d.engine.LogBytes() > 0
	}
	require.Eventually(t, func() bool { return kept(0) }, 10*time.Second, 10*time.Millisecond)
	require.True(t, kept(3*time.Hour+30*time.Minute))
	c.checkLogs(20)
	c.ok(0, one, `ALTER TABLE ks.t WITH cdc = false`)
	require.Eventually(t, func() bool { return len(d.schema.Load().EndedLogs) == 1 }, 10*time.Second, 10*time.Millisecond)
	require.True(t, kept(3*time.Hour+30*time.Minute))
	require.Eventually(t, func() bool { return !kept(4*time.Hour + 30*time.Minute) }, 10*time.Second, 10*time.Millisecond)
}

// TestCDCMoves: a node joins, another leaves, and a dead one is removed,
// under writes: the streams go on, and the nodes that take over ranges have
// their changes.
func TestCDCMoves(t *testing.T) {
	c := newCDCCluster(t, 3, nil)
	c.createTable(2, cdcTestTable)
	f := c.follow(changestream.Start_START_LATEST, 0.8)
	early := c.latest(0)
	stop := c.load(4)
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
	acked := stop()
	c.wait(f)
	c.received(acked, f)
	c.checkLogs(len(acked))
	// The changes from before all this, from the nodes there are now.
	c.replay(i, early.pos, f)
}

// TestCDCPowerLoss: every node loses power at once, with what it had not
// synced: the tables' writes and the CDC logs since the last sync of
// the commit log are gone, but the transactions are in Accord's journal,
// and applied again at the start. A consumer that had received changes of
// them, and those that had not, go on without a gap.
func TestCDCPowerLoss(t *testing.T) {
	c := newCDCClusterOn(t, 3, func() vfs.FS { return newPowerFS(t) }, func(o *ClusterOptions) {
		// Accord forgets transactions meanwhile.
		o.AccordDurabilityInterval = 200 * time.Millisecond
	})
	c.createTable(3, cdcTestTable)
	c.ok(0, one, `CREATE TABLE ks.other (p int PRIMARY KEY)`) // syncs the definitions
	time.Sleep(time.Second)
	early := c.latest(0)
	f := c.follow(changestream.Start_START_LATEST, 0.8)
	stop := c.load(6)
	time.Sleep(1500 * time.Millisecond)
	// The power goes at every node in turn, while the others write on.
	for i := range c.nodes {
		c.cutPower(i)
	}
	acked := func() []string {
		for i := range c.nodes {
			c.restart(i)
		}
		return stop()
	}()
	c.waitConverged()
	// Reads wait for the transactions that the outage left halfway, which
	// takes some seconds to settle.
	require.Eventually(t, func() bool {
		_, bad := c.exec(0, quorum, `SELECT p, c, v FROM ks.t`).(message.Error)
		return !bad
	}, 30*time.Second, 10*time.Millisecond)
	c.wait(f)
	c.received(acked, f)
	c.checkLogs(len(acked))
	c.replay(0, early.pos, f)
	t.Logf("%d writes acknowledged, %d changes received, %d again", len(acked), len(f.seen), f.repeats)
}

// TestCDCFetchDurable: the changes a node copies with ranges it takes over
// are durable once it has them, although the commit log is synced
// periodically: it could not get them back from Accord's journal.
func TestCDCFetchDurable(t *testing.T) {
	c := newCDCClusterOn(t, 2, func() vfs.FS { return newPowerFS(t) }, nil)
	c.createTable(1, cdcTestTable)
	for i := range 50 {
		c.ok(0, one, fmt.Sprintf(`INSERT INTO ks.t (p, c) VALUES (%d, 0)`, i))
	}
	count := func(d *DB) (n int) {
		log := d.schema.Load().Keyspaces["ks"].Tables["t"].CDCLog
		require.NoError(t, d.engine.ReadLog(log, nil, nil, func(_, _ []byte) bool { n++; return true }))
		return n
	}
	require.Eventually(t, func() bool { return count(c.nodes[0])+count(c.nodes[1]) == 50 }, 10*time.Second, 10*time.Millisecond)
	from, to := c.nodes[0], c.nodes[1]
	require.Positive(t, count(from))
	// (What it had is durable: only what it copies is in question.)
	require.NoError(t, to.engine.SyncWAL())
	log := to.schema.Load().Keyspaces["ks"].Tables["t"].CDCLog
	require.NoError(t, to.proxy.fetchCDCLog(context.Background(), from.proxy.self, log, []tokens{{math.MinInt64, math.MaxInt64}}))
	require.Equal(t, 50, count(to))

	c.cutPower(1)
	c.restart(1)
	require.Equal(t, 50, count(c.nodes[1]), "changes copied were lost with the power")
}

// TestCDCReplace: a dead node is replaced, under writes: the node that
// takes its place has the changes of its ranges.
func TestCDCReplace(t *testing.T) {
	c := newCDCCluster(t, 4, nil)
	c.createTable(3, cdcTestTable)
	early := c.latest(0)
	f := c.follow(changestream.Start_START_LATEST, 0.8)
	stop := c.load(3)
	time.Sleep(500 * time.Millisecond)
	c.kill(3)
	require.Eventually(t, func() bool { return !c.nodes[0].proxy.g.IsAlive(c.addrs[3]) }, 20*time.Second, 50*time.Millisecond)
	time.Sleep(500 * time.Millisecond)
	c.mu.Lock()
	i := c.add()
	c.mu.Unlock()
	d, err := c.open(i, c.addrs[3], nil)
	require.NoError(t, err)
	c.mu.Lock()
	c.nodes[i] = d
	c.mu.Unlock()
	time.Sleep(500 * time.Millisecond)
	acked := stop()
	c.wait(f)
	c.received(acked, f)
	c.checkLogs(len(acked))
	c.replay(i, early.pos, f)
}

// replay reads the stream from an early position again, and checks that it
// has the changes f received, at the same positions.
func (c *cdcCluster) replay(node int, pos *changestream.Position, f *follower) {
	c.t.Helper()
	again := &follower{c: c, rows: map[string]string{}, at: map[string]int64{}, before: map[string]string{}, seen: map[string]string{}, last: map[string]int64{}, values: map[string]bool{}}
	s := c.stream(node, &changestream.StreamRequest{Position: pos})
	timer := time.AfterFunc(30*time.Second, func() { panic(fmt.Sprintf("replay: %d changes of %d", len(again.seen), len(f.seen))) })
	defer timer.Stop()
	for {
		r, err := s.s.Recv()
		require.NoError(c.t, err)
		again.handle(s.schema, r)
		require.Empty(c.t, again.problem)
		f.mu.Lock()
		same := maps.Equal(again.seen, f.seen)
		f.mu.Unlock()
		if same {
			return
		}
	}
}
