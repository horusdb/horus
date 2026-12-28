// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

package db

import (
	"encoding/binary"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/vfs"
	"github.com/datastax/go-cassandra-native-protocol/message"
	"github.com/datastax/go-cassandra-native-protocol/primitive"
	"github.com/horusdb/horus/internal/types"
	"github.com/stretchr/testify/require"
)

type session struct {
	t  *testing.T
	d  *DB
	ks string
	cl primitive.ConsistencyLevel
}

func openTest(t *testing.T, fs vfs.FS) *session {
	if fs == nil {
		fs = vfs.NewMem()
	}
	d, err := Open("db", Options{FS: fs})
	require.NoError(t, err)
	t.Cleanup(func() { d.Close() })
	return &session{t: t, d: d}
}

// run executes a query, binding values given as CQL literal text with their
// types inferred from the prepared statement.
func (s *session) run(q string, args ...any) message.Message {
	s.t.Helper()
	p, err := s.d.Prepare(s.ks, q)
	if err != nil {
		return ErrorMessage(err)
	}
	vm, _, _ := p.Metadata()
	vals := make([]*primitive.Value, len(args))
	for i, a := range args {
		typ := p.state.Load().vars[i].typ
		switch v := a.(type) {
		case nil:
			vals[i] = &primitive.Value{Type: primitive.ValueTypeNull}
		case []byte:
			vals[i] = primitive.NewValue(v)
		default:
			kind := types.LitString
			switch v.(type) {
			case int, int64:
				kind = types.LitInteger
			case float64:
				kind = types.LitFloat
			case bool:
				kind = types.LitBoolean
			}
			b, err := types.FromLiteral(typ, kind, fmt.Sprint(v))
			if err != nil {
				b, err = types.FromString(typ, fmt.Sprint(v))
			}
			require.NoError(s.t, err, "%v as %s", v, typ)
			vals[i] = primitive.NewValue(b)
		}
	}
	_ = vm
	res := s.d.Execute(p, &RequestOptions{Values: vals, Version: primitive.ProtocolVersion4, Consistency: s.cl})
	if sk, ok := res.(*message.SetKeyspaceResult); ok {
		s.ks = sk.Keyspace
	}
	return res
}

func (s *session) ok(q string, args ...any) message.Message {
	s.t.Helper()
	res := s.run(q, args...)
	if e, ok := res.(message.Error); ok {
		s.t.Fatalf("%s: %s", q, e.GetErrorMessage())
	}
	return res
}

func (s *session) fails(q, substr string, args ...any) {
	s.t.Helper()
	res := s.run(q, args...)
	e, ok := res.(message.Error)
	require.True(s.t, ok, "%s: expected an error, got %v", q, res)
	require.Contains(s.t, e.GetErrorMessage(), substr, q)
}

// rows runs a query and renders its rows as CQL text, one string per row.
func (s *session) rows(q string, args ...any) []string {
	s.t.Helper()
	res := s.ok(q, args...).(*message.RowsResult)
	var out []string
	for _, r := range res.Data {
		var cols []string
		for i, v := range r {
			typ := s.colType(res.Metadata.Columns[i])
			if v == nil {
				cols = append(cols, "null")
			} else {
				cols = append(cols, formatValue(typ, v))
			}
		}
		out = append(out, strings.Join(cols, " "))
	}
	return out
}

func (s *session) colType(c *message.ColumnMetadata) *types.Type {
	t, err := types.Parse(strings.ToLower(c.Type.AsCql()))
	if err != nil {
		return types.BlobType
	}
	return t
}

func TestBasicCRUD(t *testing.T) {
	s := openTest(t, nil)
	s.ok("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}")
	s.fails("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}", "already exists")
	s.ok("CREATE KEYSPACE IF NOT EXISTS ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}")
	s.ok("USE ks")
	s.ok("CREATE TABLE kv (k text PRIMARY KEY, v int, w text)")
	s.ok("INSERT INTO kv (k, v, w) VALUES ('a', 1, 'x')")
	s.ok("INSERT INTO kv (k, v) VALUES (?, ?)", "b", 2)
	require.Equal(t, []string{"a 1 x"}, s.rows("SELECT * FROM kv WHERE k = 'a'"))
	require.Equal(t, []string{"2 null"}, s.rows("SELECT v, w FROM kv WHERE k = ?", "b"))
	s.ok("UPDATE kv SET w = 'y' WHERE k = 'b'")
	require.Equal(t, []string{"b 2 y"}, s.rows("SELECT k, v, w FROM kv WHERE k = 'b'"))
	s.ok("DELETE w FROM kv WHERE k = 'b'")
	require.Equal(t, []string{"b 2 null"}, s.rows("SELECT k, v, w FROM kv WHERE k = 'b'"))
	s.ok("DELETE FROM kv WHERE k = 'b'")
	require.Empty(t, s.rows("SELECT * FROM kv WHERE k = 'b'"))
	// An UPDATE creates no row marker: deleting its only column removes it.
	s.ok("UPDATE kv SET v = 3 WHERE k = 'c'")
	require.Equal(t, []string{"c 3 null"}, s.rows("SELECT * FROM kv WHERE k = 'c'"))
	s.ok("DELETE v FROM kv WHERE k = 'c'")
	require.Empty(t, s.rows("SELECT * FROM kv WHERE k = 'c'"))
	// An INSERT does: the row stays with null columns.
	s.ok("INSERT INTO kv (k, v) VALUES ('d', 4)")
	s.ok("DELETE v FROM kv WHERE k = 'd'")
	require.Equal(t, []string{"d null null"}, s.rows("SELECT * FROM kv WHERE k = 'd'"))
	require.Len(t, s.rows("SELECT * FROM kv"), 2)
	require.Equal(t, []string{"2"}, s.rows("SELECT count(*) FROM kv"))
	s.fails("SELECT * FROM kv WHERE v = 1", "ALLOW FILTERING")
	require.Equal(t, []string{"a 1 x"}, s.rows("SELECT * FROM kv WHERE v = 1 ALLOW FILTERING"))
	s.fails("SELECT nope FROM kv", "Undefined column name nope")
	s.fails("INSERT INTO kv (k, v) VALUES ('e', 'str')", "Invalid STRING constant")
	s.fails("INSERT INTO kv (v) VALUES (1)", "Some partition key parts are missing: k")
	s.fails("SELECT * FROM nosuch", "does not exist")
}

func TestClustering(t *testing.T) {
	s := openTest(t, nil)
	s.ok("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}")
	s.ok("USE ks")
	s.ok("CREATE TABLE ts (p int, c1 int, c2 text, v text, s int static, PRIMARY KEY (p, c1, c2)) WITH CLUSTERING ORDER BY (c1 DESC, c2 ASC)")
	for i := 0; i < 5; i++ {
		for _, c2 := range []string{"a", "b"} {
			s.ok("INSERT INTO ts (p, c1, c2, v) VALUES (1, ?, ?, ?)", i, c2, fmt.Sprintf("v%d%s", i, c2))
		}
	}
	s.ok("UPDATE ts SET s = 7 WHERE p = 1")
	require.Equal(t, []string{"4 a", "4 b", "3 a", "3 b"}, s.rows("SELECT c1, c2 FROM ts WHERE p = 1 LIMIT 4"))
	require.Equal(t, []string{"2 a", "2 b", "1 a", "1 b"}, s.rows("SELECT c1, c2 FROM ts WHERE p = 1 AND c1 >= 1 AND c1 < 3"))
	// Reversing the first clustering column reverses the whole clustering.
	require.Equal(t, []string{"1 b", "1 a", "2 b", "2 a"}, s.rows("SELECT c1, c2 FROM ts WHERE p = 1 AND c1 >= 1 AND c1 < 3 ORDER BY c1 ASC"))
	require.Equal(t, []string{"1 b", "1 a", "2 b", "2 a"}, s.rows("SELECT c1, c2 FROM ts WHERE p = 1 AND c1 >= 1 AND c1 < 3 ORDER BY c1 ASC, c2 DESC"))
	s.fails("SELECT c1, c2 FROM ts WHERE p = 1 ORDER BY c1 ASC, c2 ASC", "Unsupported order by relation")
	require.Equal(t, []string{"3 b"}, s.rows("SELECT c1, c2 FROM ts WHERE p = 1 AND c1 = 3 AND c2 > 'a'"))
	require.Equal(t, []string{"4 b v4b 7"}, s.rows("SELECT c1, c2, v, s FROM ts WHERE p = 1 AND c1 = 4 AND c2 = 'b'"))
	require.Equal(t, []string{"0 b", "0 a", "2 b", "2 a"}, s.rows("SELECT c1, c2 FROM ts WHERE p = 1 AND c1 IN (0, 2) ORDER BY c1 ASC"))
	require.Equal(t, []string{"3 a", "2 b"}, s.rows("SELECT c1, c2 FROM ts WHERE p = 1 AND (c1, c2) < (3, 'b') AND (c1, c2) >= (2, 'b')"))
	// Range deletion, row deletion and partition deletion.
	s.ok("DELETE FROM ts WHERE p = 1 AND c1 > 2")
	require.Equal(t, []string{"2", "2", "1", "1", "0", "0"}, s.rows("SELECT c1 FROM ts WHERE p = 1"))
	s.ok("DELETE FROM ts WHERE p = 1 AND c1 = 1 AND c2 = 'a'")
	require.Equal(t, []string{"2 a", "2 b", "1 b", "0 a", "0 b"}, s.rows("SELECT c1, c2 FROM ts WHERE p = 1"))
	s.ok("INSERT INTO ts (p, c1, c2) VALUES (1, 4, 'z')") // newer than the range deletion
	require.Equal(t, []string{"4 z"}, s.rows("SELECT c1, c2 FROM ts WHERE p = 1 AND c1 = 4"))
	s.ok("DELETE FROM ts WHERE p = 1")
	require.Empty(t, s.rows("SELECT * FROM ts WHERE p = 1"))
	// Static-only partition.
	s.ok("UPDATE ts SET s = 9 WHERE p = 2")
	require.Equal(t, []string{"2 null null 9"}, s.rows("SELECT p, c1, c2, s FROM ts WHERE p = 2"))
	require.Equal(t, []string{"2 9"}, s.rows("SELECT DISTINCT p, s FROM ts"))
}

// TestStaticInsert: an INSERT of static columns needs no clustering columns,
// and then makes no row; its IF NOT EXISTS is about the static columns only
// (InsertUpdateIfConditionStaticsTest).
func TestStaticInsert(t *testing.T) {
	s := openTest(t, nil)
	s.ok("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}")
	s.ok("USE ks")
	s.ok("CREATE TABLE t (p int, a int, b int, v int, s int STATIC, PRIMARY KEY (p, a, b))")
	s.ok("INSERT INTO t (p, s) VALUES (1, 5)")
	require.Equal(t, []string{"1 null null 5 null"}, s.rows("SELECT * FROM t"))
	s.ok("INSERT INTO t (p, s) VALUES (?, ?)", 1, 6)
	s.ok("INSERT INTO t (p, a, b) VALUES (1, 1, 1)")
	require.Equal(t, []string{"1 1 1 6 null"}, s.rows("SELECT * FROM t"))
	s.fails("INSERT INTO t (p) VALUES (1)", "Some clustering keys are missing: a")
	s.fails("INSERT INTO t (p, s, v) VALUES (1, 1, 1)", "Some clustering keys are missing: a")
	s.fails("INSERT INTO t (p, a, s) VALUES (1, 1, 1)", "Some clustering keys are missing: b")
	s.fails("INSERT INTO t (p, b, s) VALUES (1, 1, 1)", "Some clustering keys are missing: a")
	s.fails("INSERT INTO t (s) VALUES (1)", "Some partition key parts are missing: p")

	s.ok("INSERT INTO t (p, a, b, v) VALUES (2, 1, 1, 1)")
	require.Equal(t, []string{"false"}, s.rows("UPDATE t SET s = 1 WHERE p = 2 IF EXISTS"))
	require.Equal(t, []string{"false 2 1 1 null 1"}, s.rows("INSERT INTO t (p, a, b, s) VALUES (2, 1, 1, 1) IF NOT EXISTS"))
	require.Equal(t, []string{"true"}, s.rows("INSERT INTO t (p, s) VALUES (2, 1) IF NOT EXISTS"))
	require.Equal(t, []string{"2 1 1 1 1"}, s.rows("SELECT * FROM t WHERE p = 2"))
	require.Equal(t, []string{"false 2 1 1 1 null"}, s.rows("INSERT INTO t (p, s) VALUES (2, 2) IF NOT EXISTS"))
	require.Equal(t, []string{"true"}, s.rows("UPDATE t SET s = 3 WHERE p = 2 IF EXISTS"))
	require.Equal(t, []string{"true"}, s.rows("INSERT INTO t (p, s) VALUES (3, 1) IF NOT EXISTS"))
	require.Equal(t, []string{"false 3 null null 1 null"}, s.rows("INSERT INTO t (p, s) VALUES (3, 1) IF NOT EXISTS"))
}

// TestStaticConditions: conditions on static columns hold whether the row
// written exists or not, and those on regular ones need a row
// (InsertUpdateIfConditionStaticsTest).
func TestStaticConditions(t *testing.T) {
	s := openTest(t, nil)
	s.ok("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}")
	s.ok("USE ks")
	staticConditions(t, s, "")

	// A condition on static columns reads the partition's first row, not all.
	s.ok("CREATE TABLE big (p int, c int, s int STATIC, PRIMARY KEY (p, c))")
	for c := range 5000 {
		s.ok("INSERT INTO big (p, c) VALUES (1, ?)", c)
	}
	s.ok("INSERT INTO big (p, s) VALUES (1, 1)")
	require.Less(t, testing.AllocsPerRun(5, func() {
		require.Equal(t, []string{"false 1"}, s.rows("UPDATE big SET s = 3 WHERE p = 1 IF s = 2"))
	}), 2000.0)
}

// TestStaticConditionsCluster is TestStaticConditions on three nodes, of
// tables of both modes.
func TestStaticConditionsCluster(t *testing.T) {
	for name, options := range map[string]string{"off": "", "full": " WITH transactional_mode = 'full'"} {
		t.Run(name, func(t *testing.T) {
			c := newTestCluster(t, 3)
			s := &session{t: t, d: c.nodes[1], cl: primitive.ConsistencyLevelQuorum}
			s.ok("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}")
			s.ok("USE ks")
			staticConditions(t, s, options)
		})
	}
}

// TestDistinctLongPartition: a partition's rows are read in chunks, and
// SELECT DISTINCT returns it whatever the last one holds.
func TestDistinctLongPartition(t *testing.T) {
	s := openTest(t, nil)
	s.ok("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}")
	s.ok("USE ks")
	s.ok("CREATE TABLE t (p int, c int, PRIMARY KEY (p, c))")
	for c := range 2048 {
		if c < 32 {
			s.ok("INSERT INTO t (p, c) VALUES (1, ?)", c)
		}
		s.ok("INSERT INTO t (p, c) VALUES (2, ?)", c)
	}
	for _, q := range []string{"SELECT DISTINCT p FROM t", "SELECT DISTINCT p FROM t LIMIT 5"} {
		require.Equal(t, []string{"1", "2"}, s.rows(q), q)
	}
	require.Equal(t, []string{"1"}, s.rows("SELECT DISTINCT p FROM t WHERE p = 1 LIMIT 1"))

	// It goes on with the next partition after the first live row, also on
	// the pages that come after it.
	s.ok("DELETE FROM t WHERE p = 2 AND c < 100")
	st, err := s.d.prepare("ks", "SELECT DISTINCT p FROM t")
	require.NoError(t, err)
	stmt := st.stmt.(*selectStmt)
	lt, err := s.d.engine.Table(stmt.t.Storage)
	require.NoError(t, err)
	var got []int32
	var paging []byte
	read := 0
	for page := range 3 {
		q := &query{s: stmt, e: &execCtx{d: s.d, nowSec: time.Now().Unix(), page: 1, paging: paging}, src: countedSource{engineSource{lt}, &read}}
		m, err := q.run()
		require.NoError(t, err)
		res := m.(*message.RowsResult)
		for _, r := range res.Data {
			got = append(got, int32(be32(r[0])))
		}
		if paging = res.Metadata.PagingState; paging == nil {
			break
		}
		require.Less(t, page, 2, "the last page")
	}
	require.Equal(t, []int32{1, 2}, got)
	require.Less(t, read, 300, "of 2080 rows")
}

// countedSource counts the entries read one after the other.
type countedSource struct {
	engineSource
	read *int
}

type countedIter struct {
	iterator
	read *int
}

func (s countedSource) iter(lo, hi []byte) (iterator, error) {
	it, err := s.engineSource.iter(lo, hi)
	return countedIter{it, s.read}, err
}

func (it countedIter) Next() bool {
	*it.read++
	return it.iterator.Next()
}

func staticConditions(t *testing.T, s *session, options string) {
	check := func(q string, want ...string) {
		t.Helper()
		require.Equal(t, want, s.rows(q), q)
	}
	// testStaticColumnsCas
	s.ok("CREATE TABLE c (id int, k text, version int STATIC, v text, PRIMARY KEY (id, k))" + options)
	s.ok("INSERT INTO c (id, k, v) VALUES (1, 'foo', 'foo')")
	check("INSERT INTO c (id, k, version) VALUES (1, 'foo', 1) IF NOT EXISTS", "false 1 foo foo null")
	check("INSERT INTO c (id, version) VALUES (1, 1) IF NOT EXISTS", "true")
	check("SELECT * FROM c", "1 foo foo 1")
	s.ok("DELETE FROM c WHERE id = 1")
	s.ok("INSERT INTO c (id, version) VALUES (0, 0)")
	check("UPDATE c SET v = 'foo', version = 1 WHERE id = 0 AND k = 'k1' IF version = NULL", "false 0")
	check("UPDATE c SET v = 'foo', version = 1 WHERE id = 0 AND k = 'k1' IF version = 0", "true")
	check("UPDATE c SET v = 'bar', version = 1 WHERE id = 0 AND k = 'k2' IF version = 0", "false 1")
	check("SELECT * FROM c", "0 k1 foo 1")
	check("UPDATE c SET v = 'bar', version = 2 WHERE id = 0 AND k = 'k2' IF version = 1", "true")
	check("SELECT * FROM c", "0 k1 foo 2", "0 k2 bar 2")
	check("UPDATE c SET version = 3 WHERE id = 0 IF version = 1", "false 2")
	check("BEGIN BATCH UPDATE c SET v = 'row3' WHERE id = 0 AND k = 'k3' IF version = 2; "+
		"UPDATE c SET version = 3 WHERE id = 0 IF version = 2; APPLY BATCH", "true")
	check("SELECT * FROM c", "0 k1 foo 3", "0 k2 bar 3", "0 k3 row3 3")
	// A row that does not exist, in a partition with static columns.
	check("UPDATE c SET v = 'x' WHERE id = 0 AND k = 'new' IF EXISTS", "false")
	check("DELETE FROM c WHERE id = 0 AND k = 'new' IF EXISTS", "false")
	check("UPDATE c SET v = 'x' WHERE id = 0 AND k = 'new' IF v = 'y'", "false")
	check("UPDATE c SET v = 'x' WHERE id = 0 AND k = 'new' IF v = 'y' AND version = 3", "false null 3")
	check("UPDATE c SET v = 'x' WHERE id = 0 AND k = 'new' IF v = NULL AND version = 3", "true")
	check("INSERT INTO c (id, k, v) VALUES (0, 'new2', 'x') IF NOT EXISTS", "true")
	check("DELETE FROM c WHERE id = 0 AND k = 'new2' IF version = 4", "false 3")
	check("DELETE FROM c WHERE id = 0 AND k = 'new2' IF version = 3", "true")
	check("UPDATE c SET v = 'x' WHERE id = 9 AND k = 'new' IF version = 1", "false")
	check("UPDATE c SET v = 'x' WHERE id = 9 AND k = 'new' IF version = NULL", "true")

	// InsertUpdateIfConditionTest.testConditionalDelete
	s.ok("CREATE TABLE d (k int, i int, s int STATIC, v1 int, v2 int, PRIMARY KEY (k, i))" + options)
	s.ok("INSERT INTO d (k, i, v1, v2, s) VALUES (1, 1, 1, 1, 1)")
	check("DELETE FROM d WHERE k = 1 AND i = 1 IF EXISTS", "true")
	check("DELETE v1 FROM d WHERE k = 1 AND i = 1 IF EXISTS", "false")
	check("DELETE v1 FROM d WHERE k = 1 AND i = 1 IF s = 5", "false 1")
	check("DELETE v1 FROM d WHERE k = 1 AND i = 1 IF v1 = 1 AND v2 = 1", "false")
	check("DELETE v1 FROM d WHERE k = 1 AND i = 1 IF v1 = 1 AND v2 = 1 AND s = 1", "false null null 1")
	check("DELETE v1 FROM d WHERE k = 1 AND i = 5 IF s = 1", "true")

	// testStaticColumnsCasDelete, testStaticColumnsCasUpdate
	s.ok("CREATE TABLE u (pk int, ck int, s int STATIC, v int, PRIMARY KEY (pk, ck))" + options)
	for ck := 1; ck <= 7; ck += 2 {
		s.ok("INSERT INTO u (pk, ck, v) VALUES (1, ?, ?)", ck, ck+1)
	}
	s.ok("INSERT INTO u (pk, s) VALUES (1, 1)")
	check("DELETE s FROM u WHERE pk = 1 IF s = 2", "false 1")
	check("DELETE s FROM u WHERE pk = 1 IF s = 1", "true")
	check("DELETE s FROM u WHERE pk = 1 IF s = 1", "false null")
	check("UPDATE u SET s = 1 WHERE pk = 1 IF s = NULL", "true")
	const all = "DELETE statements must restrict all PRIMARY KEY columns with equality relations in order to "
	s.fails("DELETE s FROM u WHERE pk = 1 AND ck = 1 IF s = 1", "Invalid restrictions on clustering columns since the DELETE statement modifies only static columns")
	s.fails("DELETE s, v FROM u WHERE pk = 1 IF s = 1", all+"delete non static columns")
	s.fails("DELETE FROM u WHERE pk = 1 IF s = 1", all+"delete non static columns")
	s.fails("DELETE FROM u WHERE pk = 1 IF EXISTS", all+"delete non static columns")
	s.fails("DELETE FROM u WHERE pk = 1 AND ck > 1 IF v = 1", all+"delete non static columns")
	s.fails("DELETE s FROM u WHERE pk = 1 IF v = 2 AND s = 1", all+"use IF condition on non static columns")
	check("DELETE v FROM u WHERE pk = 1 AND ck = 1 IF v = 2 AND s = 2", "false 2 1")
	check("DELETE v FROM u WHERE pk = 1 AND ck = 1 IF v = 2 AND s = 1", "true")
	check("DELETE s FROM u WHERE pk = 1 AND ck = 5 IF v = 10", "false 6")
	check("DELETE s FROM u WHERE pk = 1 AND ck = 5 IF v = 6", "true")
	check("SELECT * FROM u", "1 1 null null", "1 3 null 4", "1 5 null 6", "1 7 null 8")
	s.fails("UPDATE u SET s = 3 WHERE pk = 1 AND ck = 1 IF s = 1", "Invalid restrictions on clustering columns since the UPDATE statement modifies only static columns")
	s.fails("UPDATE u SET s = 3, v = 1 WHERE pk = 1 IF s = 1", "Some clustering keys are missing: ck")
	s.fails("UPDATE u SET s = 3 WHERE pk = 1 IF v = 4 AND s = 2", "Some clustering keys are missing: ck")
	check("UPDATE u SET s = 3 WHERE pk = 1 AND ck = 3 IF v = 5", "false 4")
	check("UPDATE u SET s = 3 WHERE pk = 1 AND ck = 3 IF v = 4", "true")
	check("UPDATE u SET s = 4 WHERE pk = 1 AND ck = 99 IF v = 4", "false null") // (it sets s, which exists)
	check("SELECT * FROM u", "1 1 3 null", "1 3 3 4", "1 5 3 6", "1 7 3 8")
	check("UPDATE u SET s = 1 WHERE pk = 8 IF s = NULL", "true")
	check("SELECT * FROM u WHERE pk = 8", "8 null 1 null")
}

// TestAggregateLimit: an aggregate is of all rows whatever its LIMIT, which is
// of the rows returned.
func TestAggregateLimit(t *testing.T) {
	c := newTestCluster(t, 3)
	s := &session{t: t, d: c.nodes[0], cl: primitive.ConsistencyLevelQuorum}
	s.ok("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}")
	s.ok("USE ks")
	for name, options := range map[string]string{"t_off": "", "t_full": " WITH transactional_mode = 'full'"} {
		s.ok("CREATE TABLE " + name + " (p int, c int, PRIMARY KEY (p, c))" + options)
		for i := range 60 {
			s.ok("INSERT INTO "+name+" (p, c) VALUES (?, ?)", i%3, i)
		}
		for q, want := range map[string]string{
			"SELECT count(*) FROM %s LIMIT 1":                           "60",
			"SELECT count(*), min(c), max(c) FROM %s LIMIT 2":           "60 0 59",
			"SELECT count(*) FROM %s WHERE p = 1 LIMIT 1":               "20",
			"SELECT max(c) FROM %s WHERE p IN (0, 1) LIMIT 1":           "58",
			"SELECT p, count(*) FROM %s WHERE p = 1 GROUP BY p LIMIT 1": "1 20",
		} {
			q = fmt.Sprintf(q, name)
			require.Equal(t, []string{want}, s.rows(q), q)
		}
		s.fails("SELECT count(*) FROM "+name+" LIMIT 0", "LIMIT must be strictly positive")
		for _, where := range []string{"", " WHERE p = 1", " WHERE p IN (0, 1)", " WHERE token(p) > 5 AND token(p) < 5"} {
			for _, limit := range []string{"LIMIT", "PER PARTITION LIMIT"} {
				s.fails("SELECT c FROM "+name+where+" "+limit+" 0", limit+" must be strictly positive")
			}
		}
	}
}

func TestPaging(t *testing.T) {
	s := openTest(t, nil)
	s.ok("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}")
	s.ok("USE ks")
	s.ok("CREATE TABLE t (p int, c int, v int, PRIMARY KEY (p, c))")
	want := map[string]bool{}
	for p := 0; p < 20; p++ {
		for c := 0; c < 7; c++ {
			s.ok("INSERT INTO t (p, c, v) VALUES (?, ?, ?)", p, c, p*100+c)
			want[fmt.Sprintf("%d %d", p, c)] = true
		}
	}
	for _, q := range []string{"SELECT p, c FROM t", "SELECT p, c FROM t PER PARTITION LIMIT 3", "SELECT p, c FROM t LIMIT 50"} {
		p, err := s.d.Prepare("ks", q)
		require.NoError(t, err)
		var got []string
		var state []byte
		for {
			res := s.d.Execute(p, &RequestOptions{PageSize: 6, PagingState: state}).(*message.RowsResult)
			require.LessOrEqual(t, len(res.Data), 6)
			for _, r := range res.Data {
				got = append(got, fmt.Sprintf("%d %d", int32(be32(r[0])), int32(be32(r[1]))))
			}
			if res.Metadata.PagingState == nil {
				break
			}
			state = res.Metadata.PagingState
		}
		all := s.rows(q)
		require.Equal(t, all, got, q)
	}
	require.Len(t, s.rows("SELECT * FROM t"), 140)
	require.Len(t, s.rows("SELECT * FROM t PER PARTITION LIMIT 3"), 60)
	require.Len(t, s.rows("SELECT * FROM t WHERE token(p) > 0"), len(s.rows("SELECT * FROM t WHERE token(p) > 0 ALLOW FILTERING")))
}

func be32(b []byte) uint32 {
	return uint32(b[0])<<24 | uint32(b[1])<<16 | uint32(b[2])<<8 | uint32(b[3])
}

func TestTTLAndTimestamps(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	fs := vfs.NewMem()
	d, err := Open("db", Options{FS: fs, Now: func() time.Time { return now }})
	require.NoError(t, err)
	defer d.Close()
	s := &session{t: t, d: d}
	s.ok("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}")
	s.ok("USE ks")
	s.ok("CREATE TABLE t (k int PRIMARY KEY, v text) WITH default_time_to_live = 100")
	s.ok("INSERT INTO t (k, v) VALUES (1, 'a') USING TTL 10")
	s.ok("INSERT INTO t (k, v) VALUES (2, 'b')")
	s.ok("INSERT INTO t (k, v) VALUES (3, 'c') USING TIMESTAMP 1000 AND TTL 0")
	s.ok("INSERT INTO t (k, v) VALUES (3, 'old') USING TIMESTAMP 999")
	require.Equal(t, []string{"10"}, s.rows("SELECT ttl(v) FROM t WHERE k = 1"))
	require.Equal(t, []string{"100"}, s.rows("SELECT ttl(v) FROM t WHERE k = 2"))
	require.Equal(t, []string{"c 1000 null"}, s.rows("SELECT v, writetime(v), ttl(v) FROM t WHERE k = 3"))
	now = now.Add(11 * time.Second)
	require.Empty(t, s.rows("SELECT * FROM t WHERE k = 1"))
	require.Len(t, s.rows("SELECT * FROM t"), 2)
}

func TestSchemaPersistsAndSystemTables(t *testing.T) {
	fs := vfs.NewMem()
	d, err := Open("db", Options{FS: fs})
	require.NoError(t, err)
	s := &session{t: t, d: d}
	s.ok("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}")
	s.ok("CREATE TABLE ks.t (a int, b text, c frozen<list<int>>, PRIMARY KEY (a, b)) WITH comment = 'hi'")
	s.ok("INSERT INTO ks.t (a, b, c) VALUES (1, 'x', [1, 2])")
	require.NoError(t, d.Close())

	d, err = Open("db", Options{FS: fs})
	require.NoError(t, err)
	defer d.Close()
	s = &session{t: t, d: d}
	require.Equal(t, []string{"1 x 0x00000002000000040000000100000004000000020"[:0] + "1 x 0x0000000200000004000000010000000400000002"}, s.rows("SELECT * FROM ks.t"))
	require.Equal(t, []string{"local COMPLETED 5.0.4 org.apache.cassandra.dht.Murmur3Partitioner"},
		s.rows("SELECT key, bootstrapped, release_version, partitioner FROM system.local WHERE key = 'local'"))
	require.Contains(t, s.rows("SELECT keyspace_name FROM system_schema.keyspaces"), "ks")
	require.Equal(t, []string{"t hi"}, s.rows("SELECT table_name, comment FROM system_schema.tables WHERE keyspace_name = 'ks'"))
	require.Equal(t, []string{"a partition_key 0 int", "b clustering 0 text", "c regular -1 frozen<list<int>>"},
		s.rows("SELECT column_name, kind, position, type FROM system_schema.columns WHERE keyspace_name = 'ks' AND table_name = 't'"))
	s.ok("ALTER TABLE ks.t ADD d int")
	s.ok("INSERT INTO ks.t (a, b, d) VALUES (1, 'y', 5)")
	require.Equal(t, []string{"y 5"}, s.rows("SELECT b, d FROM ks.t WHERE a = 1 AND b = 'y'"))
	s.ok("ALTER TABLE ks.t DROP d")
	s.ok("ALTER TABLE ks.t ADD d text")
	require.Equal(t, []string{"y null"}, s.rows("SELECT b, d FROM ks.t WHERE a = 1 AND b = 'y'"), "a re-added column does not see the old data")
	s.ok("TRUNCATE ks.t")
	require.Empty(t, s.rows("SELECT * FROM ks.t"))
	s.ok("DROP TABLE ks.t")
	s.fails("SELECT * FROM ks.t", "does not exist")
	s.ok("DROP KEYSPACE ks")
}

// IF [NOT] EXISTS on ALTER TABLE's columns skips them, as in Cassandra, so a
// migration that adds a column at every start runs again.
func TestAlterTableColumnIfExists(t *testing.T) {
	s := openTest(t, nil)
	s.ok("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}")
	s.ok("USE ks")
	s.ok("CREATE TABLE t (k int, c int, v text, PRIMARY KEY (k, c))")
	s.ok("INSERT INTO t (k, c, v) VALUES (1, 1, 'a')")
	columns := func() []string {
		return s.rows("SELECT column_name, type FROM system_schema.columns WHERE keyspace_name = 'ks' AND table_name = 't'")
	}

	s.fails("ALTER TABLE t ADD v text", "already exists")
	s.ok("ALTER TABLE t ADD IF NOT EXISTS v text")
	s.ok("ALTER TABLE t ADD IF NOT EXISTS v int") // a no-op: the column's type stays
	s.ok("ALTER TABLE t ADD IF NOT EXISTS (v text, w int)")
	require.Equal(t, []string{"c int", "k int", "v text", "w int"}, columns())
	require.Equal(t, []string{"a null"}, s.rows("SELECT v, w FROM t WHERE k = 1 AND c = 1"))

	s.fails("ALTER TABLE t DROP x", "was not found")
	s.ok("ALTER TABLE t DROP IF EXISTS x")
	s.ok("ALTER TABLE t DROP IF EXISTS (w, x)")
	require.Equal(t, []string{"c int", "k int", "v text"}, columns())

	s.fails("ALTER TABLE t RENAME x TO y", "was not found")
	s.ok("ALTER TABLE t RENAME IF EXISTS x TO y")
	s.ok("ALTER TABLE t RENAME IF EXISTS c TO d")
	require.Equal(t, []string{"d int", "k int", "v text"}, columns())
	require.Equal(t, []string{"1 1 a"}, s.rows("SELECT k, d, v FROM t"))
}

func TestLWT(t *testing.T) {
	s := openTest(t, nil)
	s.ok("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}")
	s.ok("USE ks")
	s.ok("CREATE TABLE t (k int PRIMARY KEY, v int)")
	require.Equal(t, []string{"true"}, s.rows("INSERT INTO t (k, v) VALUES (1, 1) IF NOT EXISTS"))
	require.Equal(t, []string{"false 1 1"}, s.rows("INSERT INTO t (k, v) VALUES (1, 2) IF NOT EXISTS"))
	require.Equal(t, []string{"false 1"}, s.rows("UPDATE t SET v = 3 WHERE k = 1 IF v = 2"))
	require.Equal(t, []string{"true"}, s.rows("UPDATE t SET v = 3 WHERE k = 1 IF v = 1"))
	require.Equal(t, []string{"3"}, s.rows("SELECT v FROM t WHERE k = 1"))
	require.Equal(t, []string{"false"}, s.rows("DELETE FROM t WHERE k = 2 IF EXISTS"))
	require.Equal(t, []string{"true"}, s.rows("DELETE FROM t WHERE k = 1 IF EXISTS"))
}

// IF col IN (...) lists the values (it once parsed as one tuple literal and
// failed), and as in Cassandra's Operator.IN, null in the list matches a
// missing value, unset values are left out, and a null list is refused.
func TestLWTInCondition(t *testing.T) {
	s := openTest(t, nil)
	s.ok("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}")
	s.ok("USE ks")
	s.ok("CREATE TABLE t (k int PRIMARY KEY, v int, w text)")
	s.ok("INSERT INTO t (k, v) VALUES (1, 1)")

	require.Equal(t, []string{"false 1"}, s.rows("UPDATE t SET v = 2 WHERE k = 1 IF v IN (3, 4)"))
	require.Equal(t, []string{"true"}, s.rows("UPDATE t SET v = 2 WHERE k = 1 IF v IN (1, 3)"))
	require.Equal(t, []string{"false 2"}, s.rows("UPDATE t SET v = 3 WHERE k = 1 IF v IN ()"))
	require.Equal(t, []string{"true"}, s.rows("UPDATE t SET v = 3 WHERE k = 1 IF v IN (2) AND w IN (null, 'a')"))
	require.Equal(t, []string{"false null"}, s.rows("UPDATE t SET v = 4 WHERE k = 1 IF w IN ('a', 'b')"))
	require.Equal(t, []string{"true"}, s.rows("DELETE FROM t WHERE k = 1 IF v IN (0, 3)"))

	// Bind markers: one per value, or one for the whole list.
	s.ok("INSERT INTO t (k, v) VALUES (2, 5)")
	require.Equal(t, []string{"false 5"}, s.rows("UPDATE t SET v = 6 WHERE k = 2 IF v IN (?, ?)", 1, 2))
	require.Equal(t, []string{"true"}, s.rows("UPDATE t SET v = 6 WHERE k = 2 IF v IN (?, ?)", nil, 5))
	require.Equal(t, []string{"true"}, s.rows("UPDATE t SET v = 7 WHERE k = 2 IF v IN ?", intList(9, 6)))
	require.Equal(t, []string{"true"}, s.rows("UPDATE t SET v = 8 WHERE k = 2 IF v IN ?", intList(7)))
	unset := []*primitive.Value{{Type: primitive.ValueTypeUnset}, primitive.NewValue([]byte{0, 0, 0, 8})}
	p, err := s.d.Prepare(s.ks, "UPDATE t SET v = 9 WHERE k = 2 IF v IN (?, ?)")
	require.NoError(t, err)
	res := s.d.Execute(p, &RequestOptions{Values: unset, Version: primitive.ProtocolVersion4})
	_, failed := res.(message.Error)
	require.False(t, failed, "%v", res)
	require.Equal(t, []string{"9"}, s.rows("SELECT v FROM t WHERE k = 2"))
	s.fails("UPDATE t SET v = 10 WHERE k = 2 IF v IN ?", "Invalid null list in IN condition", nil)

	// IN on the primary key stays refused in conditional statements.
	s.fails("UPDATE t SET v = 1 WHERE k IN (1, 2) IF v IN (1)", "IN on the partition key is not supported")
}

// intList serializes a list<int> value.
func intList(vs ...int32) []byte {
	b := binary.BigEndian.AppendUint32(nil, uint32(len(vs)))
	for _, v := range vs {
		b = binary.BigEndian.AppendUint32(b, 4)
		b = binary.BigEndian.AppendUint32(b, uint32(v))
	}
	return b
}

func TestMurmur3(t *testing.T) {
	// From Cassandra's MurmurHash.hash3_x64_128 (run in Java).
	for k, want := range map[string]int64{
		"":                      -1 << 63,
		"hello":                 -3758069500696749310,
		"a":                     -8839064797231613815,
		"abcdefghijklmnopqrstu": -3903098180127962820,
		"key1":                  1573573083296714675,
	} {
		require.Equal(t, want, Token([]byte(k)), k)
	}
	// Tails with high bytes, which Cassandra sign-extends.
	hi := []byte{0xff, 0x80, 1, 2, 3, 0x90, 7, 8, 9, 10, 11, 12, 13, 0xfe, 15, 16, 0xc0, 0x81, 3}
	want := []int64{-4442228696663692417, 8915363533249992128, -6979169580508520651, 3070089285984415867, -2207615382626362622, 4685134242467360119, 5781518398141443899, -9133192610196022745, -7291119913675794816, -2845254364353442723, 3044323868056032662, 5082219596318428943, -717098128381703507, -3414931521946909932, 6795884858055789221, -8872837510234358527, -2809116059857821520, -8576919035674581929, -3723512408977639682}
	for n := 1; n <= len(hi); n++ {
		require.Equal(t, want[n-1], murmur3(hi[:n]), n)
	}
}

// The Java driver 3.x (cassandra-stress) reads system_virtual_schema on
// connection, and gives up when it is missing.
func TestVirtualSchema(t *testing.T) {
	s := openTest(t, nil)
	s.ok("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}")
	require.ElementsMatch(t, []string{"system_views", "system_virtual_schema"}, s.rows("SELECT keyspace_name FROM system_virtual_schema.keyspaces"))
	require.Contains(t, s.rows("SELECT keyspace_name, table_name FROM system_virtual_schema.tables"), "system_views settings")
	require.Contains(t, s.rows("SELECT table_name, column_name, kind, type FROM system_virtual_schema.columns WHERE keyspace_name = 'system_views'"), "settings name partition_key text")
	require.Empty(t, s.rows("SELECT * FROM system_virtual_schema.tables WHERE keyspace_name = 'ks'"))
}

func TestDescribe(t *testing.T) {
	s := openTest(t, nil)
	s.ok("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}")
	s.ok("USE ks")
	s.ok(`CREATE TABLE "Mixed" (k int, "C" text, v int static, PRIMARY KEY ((k), "C")) WITH CLUSTERING ORDER BY ("C" DESC) AND comment = 'it''s'`)
	require.Equal(t, []string{"ks keyspace ks", "system keyspace system", "system_schema keyspace system_schema", "system_traces keyspace system_traces", "system_views keyspace system_views", "system_virtual_schema keyspace system_virtual_schema"}, s.rows("DESCRIBE KEYSPACES"))
	require.Equal(t, []string{`ks table "Mixed"`}, s.rows("DESCRIBE TABLES"))
	out := s.rows(`DESCRIBE TABLE "Mixed"`)
	require.Len(t, out, 1)
	require.Contains(t, out[0], `CREATE TABLE ks."Mixed" (`)
	require.Contains(t, out[0], `v int static,`)
	require.Contains(t, out[0], `PRIMARY KEY (k, "C")`)
	require.Contains(t, out[0], `CLUSTERING ORDER BY ("C" DESC)`)
	require.Contains(t, out[0], `comment = 'it''s'`)
	require.Len(t, s.rows("DESCRIBE KEYSPACE ks"), 2)
	require.Len(t, s.rows("DESCRIBE ONLY KEYSPACE ks"), 1)
	require.Len(t, s.rows("DESCRIBE SCHEMA"), 2)
	s.fails("DESCRIBE TABLE nope", "not found")
}

func BenchmarkExecute(b *testing.B) {
	d, err := Open("db", Options{FS: vfs.NewMem()})
	require.NoError(b, err)
	defer d.Close()
	run := func(q string) {
		p, err := d.Prepare("", q)
		require.NoError(b, err)
		if e, ok := d.Execute(p, &RequestOptions{}).(message.Error); ok {
			b.Fatal(e.GetErrorMessage())
		}
	}
	run("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}")
	run("CREATE TABLE ks.kv (k blob PRIMARY KEY, c0 blob, c1 blob, c2 blob, c3 blob, c4 blob)")
	ins, err := d.Prepare("ks", "INSERT INTO kv (k, c0, c1, c2, c3, c4) VALUES (?, ?, ?, ?, ?, ?)")
	require.NoError(b, err)
	sel, err := d.Prepare("ks", "SELECT * FROM kv WHERE k = ?")
	require.NoError(b, err)
	val := primitive.NewValue(make([]byte, 34))
	key := func(i int) *primitive.Value { return primitive.NewValue([]byte(fmt.Sprintf("%010d", i))) }
	const n = 100000
	b.Run("insert", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			res := d.Execute(ins, &RequestOptions{Values: []*primitive.Value{key(i % n), val, val, val, val, val}})
			if _, ok := res.(message.Error); ok {
				b.Fatal(res)
			}
		}
	})
	for i := 0; i < n; i++ {
		d.Execute(ins, &RequestOptions{Values: []*primitive.Value{key(i), val, val, val, val, val}})
	}
	b.Run("select", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			res := d.Execute(sel, &RequestOptions{Values: []*primitive.Value{key(i % n)}}).(*message.RowsResult)
			if len(res.Data) != 1 {
				b.Fatal("missing row")
			}
		}
	})
}
