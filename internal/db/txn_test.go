// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

package db

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/datastax/go-cassandra-native-protocol/message"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/horusdb/horus/internal/accord"
	"github.com/horusdb/horus/internal/storage/row"
)

func TestTransactions(t *testing.T) {
	s := openTest(t, nil)
	s.ok("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}")
	s.ok("CREATE TABLE ks.acct (id int PRIMARY KEY, balance int, owner text) WITH transactional_mode = 'full'")
	s.ok("CREATE TABLE ks.log (id int, seq int, note text, PRIMARY KEY (id, seq)) WITH transactional_mode = 'full'")
	s.ok("CREATE TABLE ks.counts (k int PRIMARY KEY, n counter)")
	s.ok("INSERT INTO ks.acct (id, balance, owner) VALUES (1, 100, 'a')")
	s.ok("INSERT INTO ks.acct (id, balance, owner) VALUES (2, 50, 'b')")

	transfer := `BEGIN TRANSACTION
		LET src = (SELECT balance FROM ks.acct WHERE id = ?);
		LET dst = (SELECT balance FROM ks.acct WHERE id = ?);
		SELECT src.balance, dst.balance;
		IF src.balance >= ? AND dst IS NOT NULL THEN
			UPDATE ks.acct SET balance -= ? WHERE id = ?;
			UPDATE ks.acct SET balance += ? WHERE id = ?;
			INSERT INTO ks.log (id, seq, note) VALUES (?, 1, 'moved');
		ELSE IF dst IS NULL THEN
			INSERT INTO ks.log (id, seq, note) VALUES (?, 2, 'no destination');
		ELSE
			INSERT INTO ks.log (id, seq, note) VALUES (?, 3, 'insufficient');
		END IF
	COMMIT TRANSACTION`
	// Applied: the SELECT shows the balances read (before the updates).
	require.Equal(t, []string{"100 50"}, s.rows(transfer, 1, 2, 30, 30, 1, 30, 2, 1, 1, 1))
	require.Equal(t, []string{"1 70", "2 80"}, s.rows("SELECT id, balance FROM ks.acct"))
	require.Equal(t, []string{"moved"}, s.rows("SELECT note FROM ks.log WHERE id = 1"))
	// ELSE IF: the destination does not exist.
	s.ok(transfer, 1, 9, 10, 10, 1, 10, 9, 2, 2, 2)
	require.Equal(t, []string{"no destination"}, s.rows("SELECT note FROM ks.log WHERE id = 2"))
	// ELSE: not enough money.
	s.ok(transfer, 2, 1, 500, 500, 2, 500, 1, 3, 3, 3)
	require.Equal(t, []string{"insufficient"}, s.rows("SELECT note FROM ks.log WHERE id = 3"))
	require.Equal(t, []string{"1 70", "2 80"}, s.rows("SELECT id, balance FROM ks.acct"))

	// References as values, a full SELECT, unconditional updates.
	s.ok(`BEGIN TRANSACTION
		LET a = (SELECT * FROM ks.acct WHERE id = 1);
		INSERT INTO ks.acct (id, balance, owner) VALUES (3, a.balance, a.owner);
		UPDATE ks.acct SET owner = 'c' WHERE id = 1;
	COMMIT TRANSACTION`)
	require.ElementsMatch(t, []string{"3 70 a", "1 70 c"}, s.rows("SELECT id, balance, owner FROM ks.acct WHERE id IN (3, 1)"))
	require.Equal(t, []string{"2 80 b"}, s.rows(`BEGIN TRANSACTION SELECT id, balance, owner FROM ks.acct WHERE id = 2; COMMIT TRANSACTION`))
	// LET with LIMIT 1 on a partition with clustering rows.
	require.Equal(t, []string{"moved"}, s.rows(`BEGIN TRANSACTION
		LET l = (SELECT note FROM ks.log WHERE id = 1 LIMIT 1);
		SELECT l.note;
	COMMIT TRANSACTION`))

	// Arithmetic in values and conditions, with precedence.
	s.ok("INSERT INTO ks.acct (id, balance, owner) VALUES (10, 7, 'x')")
	require.Equal(t, []string{"7"}, s.rows(`BEGIN TRANSACTION
		LET a = (SELECT balance FROM ks.acct WHERE id = 10);
		SELECT a.balance;
		IF a.balance * 2 + 1 = 15 AND a.balance - 1 > 5 AND 100 / a.balance = 14 THEN
			UPDATE ks.acct SET balance = a.balance * 3 - ? WHERE id = 10;
			INSERT INTO ks.acct (id, balance) VALUES (11, a.balance % 4 + 2 * 5);
		END IF
	COMMIT TRANSACTION`, 1))
	require.ElementsMatch(t, []string{"10 20", "11 13"}, s.rows("SELECT id, balance FROM ks.acct WHERE id IN (10, 11)"))
	// A null operand makes the result null; a missing row with += sets the
	// value.
	s.ok(`BEGIN TRANSACTION
		LET m = (SELECT balance FROM ks.acct WHERE id = 99);
		INSERT INTO ks.acct (id, balance) VALUES (12, m.balance + 1);
		UPDATE ks.acct SET balance += 5 WHERE id = 13;
	COMMIT TRANSACTION`)
	require.ElementsMatch(t, []string{"12 null", "13 5"}, s.rows("SELECT id, balance FROM ks.acct WHERE id IN (12, 13)"))
	s.fails(`BEGIN TRANSACTION LET a = (SELECT balance FROM ks.acct WHERE id = 10);
		UPDATE ks.acct SET balance = a.balance / 0 WHERE id = 10; COMMIT TRANSACTION`, "divide by zero")
	s.fails(`BEGIN TRANSACTION LET a = (SELECT owner FROM ks.acct WHERE id = 10);
		UPDATE ks.acct SET balance = a.owner + 1 WHERE id = 10; COMMIT TRANSACTION`, "numeric")
	// The prepend form is still a prepend.
	s.ok("CREATE TABLE ks.lists (k int PRIMARY KEY, l list<int>) WITH transactional_mode = 'full'")
	s.ok("INSERT INTO ks.lists (k, l) VALUES (1, [3])")
	s.ok("BEGIN TRANSACTION UPDATE ks.lists SET l = [1, 2] + l WHERE k = 1; COMMIT TRANSACTION")
	require.Equal(t, []string{"0x00000003000000040000000100000004000000020000000400000003"}, s.rows("SELECT l FROM ks.lists WHERE k = 1"), "[1, 2, 3]")

	// TransactionStatement's validation.
	s.fails("BEGIN TRANSACTION SELECT * FROM ks.counts WHERE k = 1; COMMIT TRANSACTION", "Counter columns cannot be accessed within a transaction")
	s.fails("BEGIN TRANSACTION LET l = (SELECT * FROM ks.log WHERE id = 1); SELECT l.note; COMMIT TRANSACTION", "SELECT must specify either all primary key elements")
	s.fails("BEGIN TRANSACTION SELECT * FROM ks.acct; COMMIT TRANSACTION", "Range queries are not allowed")
	s.fails("BEGIN TRANSACTION UPDATE ks.acct SET balance = 1 WHERE id = 1 IF balance = 2; COMMIT TRANSACTION", "may not specify their own conditions")
	s.fails("BEGIN TRANSACTION UPDATE ks.acct USING TIMESTAMP 5 SET balance = 1 WHERE id = 1; COMMIT TRANSACTION", "custom timestamps")
	s.fails("BEGIN TRANSACTION INSERT INTO ks.acct (id, balance) VALUES (1, 1) USING TTL 5 AND TIMESTAMP 5; COMMIT TRANSACTION", "custom timestamps")
	s.fails("BEGIN TRANSACTION LET a = (SELECT balance FROM ks.acct WHERE id = 1); UPDATE ks.acct SET owner = a.balance WHERE id = 1; COMMIT TRANSACTION", "Invalid reference")
	s.fails("BEGIN TRANSACTION LET a = (SELECT balance FROM ks.acct WHERE id = 1); SELECT a.owner; COMMIT TRANSACTION", "does not select a column owner")
	s.fails("BEGIN TRANSACTION COMMIT TRANSACTION", "Transaction contains no reads or writes")
	s.fails("BEGIN TRANSACTION SELECT * FROM ks.acct WHERE id = 1 ORDER BY id; COMMIT TRANSACTION", "")
}

// TestTransactionTTL: a transaction's statements may each have a TTL, unlike
// Cassandra's. Every replica has the same expiry.
func TestTransactionTTL(t *testing.T) {
	t.Parallel()
	c := newTestCluster(t, 3)
	c.ok(0, quorum, "CREATE KEYSPACE ks WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3}")
	c.ok(0, quorum, "CREATE TABLE ks.a (id int PRIMARY KEY, v int, w int) WITH transactional_mode = 'full'")
	c.ok(0, quorum, "CREATE TABLE ks.d (id int PRIMARY KEY, v int) WITH transactional_mode = 'full' AND default_time_to_live = 5000")
	c.ok(0, quorum, "INSERT INTO ks.a (id, v, w) VALUES (1, 1, 1)")
	c.ok(1, quorum, `BEGIN TRANSACTION
		LET a = (SELECT v FROM ks.a WHERE id = 1);
		IF a.v = 1 THEN
			INSERT INTO ks.a (id, v) VALUES (2, 2) USING TTL ?;
			INSERT INTO ks.a (id, v) VALUES (3, 3);
			UPDATE ks.a USING TTL 3000 SET w = 9 WHERE id = 1;
			INSERT INTO ks.d (id, v) VALUES (4, 4);
			INSERT INTO ks.d (id, v) VALUES (5, 5) USING TTL 0;
			INSERT INTO ks.d (id, v) VALUES (6, 6) USING TTL 2000;
		END IF
	COMMIT TRANSACTION`, 1000)
	for _, x := range []struct {
		q    string
		want int // about; 0: does not expire
	}{
		{"SELECT ttl(v) FROM ks.a WHERE id = 1", 0}, {"SELECT ttl(w) FROM ks.a WHERE id = 1", 3000},
		{"SELECT ttl(v) FROM ks.a WHERE id = 2", 1000}, {"SELECT ttl(v) FROM ks.a WHERE id = 3", 0},
		{"SELECT ttl(v) FROM ks.d WHERE id = 4", 5000}, {"SELECT ttl(v) FROM ks.d WHERE id = 5", 0},
		{"SELECT ttl(v) FROM ks.d WHERE id = 6", 2000},
	} {
		got := c.values(0, quorum, x.q)
		require.Len(t, got, 1, x.q)
		if x.want == 0 {
			require.Equal(t, "null", got[0], x.q)
			continue
		}
		n, err := strconv.Atoi(got[0])
		require.NoError(t, err, x.q)
		require.InDelta(t, x.want, n, 30, x.q)
	}
	// The same on every replica.
	stored := func(d *DB) (out []string) {
		for _, name := range []string{"a", "d"} {
			tbl, err := d.schema.Load().table("ks", name)
			require.NoError(t, err)
			lt, err := d.engine.Table(tbl.Storage)
			require.NoError(t, err)
			it, err := lt.NewIter(nil, nil)
			require.NoError(t, err)
			for ok := it.First(); ok; ok = it.Next() {
				r, err := row.Decode(it.Value())
				require.NoError(t, err)
				for _, cell := range r.Cells {
					out = append(out, fmt.Sprintf("%s %x %d: %d %d", name, it.Key(), cell.Column, cell.TTL, cell.LocalDeletionTime))
				}
			}
			it.Close()
		}
		return out
	}
	require.NotEmpty(t, stored(c.nodes[0]))
	require.EventuallyWithT(t, func(ct *assert.CollectT) {
		require.Equal(ct, stored(c.nodes[0]), stored(c.nodes[1]))
		require.Equal(ct, stored(c.nodes[0]), stored(c.nodes[2]))
	}, 10*time.Second, 20*time.Millisecond)

	// A TTL that is refused writes nothing of the transaction.
	for _, ttl := range []any{-1, maxTTL + 1} {
		refused, ok := c.exec(0, quorum, `BEGIN TRANSACTION
			INSERT INTO ks.a (id, v) VALUES (7, 7);
			INSERT INTO ks.a (id, v) VALUES (8, 8) USING TTL ?;
		COMMIT TRANSACTION`, ttl).(message.Error)
		require.True(t, ok)
		require.Contains(t, strings.ToLower(refused.GetErrorMessage()), "ttl")
	}
	require.Empty(t, c.values(0, quorum, "SELECT id FROM ks.a WHERE id IN (7, 8)"))
	// One that expires does.
	c.ok(0, quorum, "BEGIN TRANSACTION INSERT INTO ks.a (id, v) VALUES (9, 9) USING TTL 1; COMMIT TRANSACTION")
	require.Eventually(t, func() bool { return len(c.values(0, quorum, "SELECT id FROM ks.a WHERE id = 9")) == 0 }, 10*time.Second, 50*time.Millisecond)
}

// TestTransactionRefused: a statement that cannot be executed tells why, writes
// nothing, and does not hold up what comes after it.
func TestTransactionRefused(t *testing.T) {
	t.Parallel()
	c := newTestCluster(t, 3)
	c.ok(0, quorum, "CREATE KEYSPACE ks WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3}")
	const columns = "(id int, c int, v int, l list<int>, big varint, PRIMARY KEY (id, c)) WITH transactional_mode = 'full'"
	c.ok(0, quorum, "CREATE TABLE ks.plain "+columns)
	c.ok(0, quorum, "CREATE TABLE ks.cdc "+columns+" AND cdc = 'order'")
	for _, table := range []string{"plain", "cdc"} {
		for i, x := range []struct {
			q, want string
			args    []any
		}{
			{"BEGIN TRANSACTION LET a = (SELECT v FROM T WHERE id = ID AND c = 1); UPDATE T SET v = a.v / 0 WHERE id = ID AND c = 1; COMMIT TRANSACTION", "divide by zero", nil},
			{"BEGIN TRANSACTION LET a = (SELECT v FROM T WHERE id = ID AND c = 1); IF a.v / 0 = 1 THEN UPDATE T SET v = 3 WHERE id = ID AND c = 1; END IF COMMIT TRANSACTION", "divide by zero", nil},
			{"BEGIN TRANSACTION INSERT INTO T (id, c, v) VALUES (ID, 1, 7); INSERT INTO T (id, c, v) VALUES (0, 1, 7) USING TTL ?; COMMIT TRANSACTION", "TTL must be", []any{-1}},
			{"BEGIN TRANSACTION UPDATE T SET l[5] = 1 WHERE id = ID AND c = 1; COMMIT TRANSACTION", "out of bound", nil},
			{"BEGIN TRANSACTION LET a = (SELECT v FROM T WHERE id = ID LIMIT ?); SELECT a.v; COMMIT TRANSACTION", "strictly positive", []any{-1}},
			{"INSERT INTO T (id, c, v) VALUES (ID, 1, 7) USING TTL ?", "TTL must be", []any{-1}},
			{"INSERT INTO T (id, c, v, l, big) VALUES (ID, 1, 7, null, null) USING TTL ?", "TTL must be", []any{-1}},
			{"INSERT INTO T (id, c, v) VALUES (ID, 1, ?)", "expected 4 bytes", []any{"abc"}},
			{"INSERT INTO T JSON ?", "decoding JSON", []any{`{"id": ID, "c": 1, "v": "zz"}`}},
			{"UPDATE T SET l[5] = 1 WHERE id = ID AND c = 1", "out of bound", nil},
			{"DELETE l[5] FROM T WHERE id = ID AND c = 1", "out of bound", nil},
			{"UPDATE T SET l[5] = 1 WHERE id = ID AND c = 1 IF v = 1", "out of bound", nil},
			{"UPDATE T SET v = 2 WHERE id = ID AND c = 1 IF v IN ?", "invalid collection", []any{"abc"}},
			{"SELECT v / 0 FROM T WHERE id = ID", "divide by zero", nil},
			{"SELECT exp(big) FROM T WHERE id = ID", "Overflow", nil},
			{"SELECT v / 0 FROM T LIMIT 5", "divide by zero", nil},
		} {
			fill := strings.NewReplacer("ID", strconv.Itoa(i+1), " T ", " ks."+table+" ").Replace
			c.ok(0, quorum, fill("INSERT INTO T (id, c, v, l, big) VALUES (ID, 1, 1, [1], 200000000000)"))
			for j, a := range x.args {
				if s, ok := a.(string); ok {
					x.args[j] = fill(s)
				}
			}
			q := fill(x.q)
			refused, ok := c.exec(i%3, quorum, q, x.args...).(message.Error)
			require.True(t, ok, q)
			require.Contains(t, refused.GetErrorMessage(), x.want, q)
			require.Equal(t, []string{"1"}, c.values((i+1)%3, quorum, fill("SELECT v FROM T WHERE id = ID")), q)
			c.ok((i+2)%3, quorum, fill("UPDATE T SET v = 5 WHERE id = ID AND c = 1"))
		}
		require.Empty(t, c.values(0, quorum, "SELECT v FROM ks."+table+" WHERE id = 0"))
	}
}

// TestTransactionSchemaPinned: a transaction carries the schema it was
// made with; a replica whose table changed since reads nothing, and the
// transaction ends with a schema change, writing nothing.
func TestTransactionSchemaPinned(t *testing.T) {
	s := openTest(t, nil)
	s.ok("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}")
	s.ok("CREATE TABLE ks.acct (id int PRIMARY KEY, balance int) WITH transactional_mode = 'full'")
	tbl, err := s.d.schema.Load().table("ks", "acct")
	require.NoError(t, err)
	u := &accordUpdate{Mode: "write", Stmts: []accordStmt{{Query: "INSERT INTO ks.acct (id, balance) VALUES (1, 5)", Keyspace: "ks"}}}
	key := accordKey(tbl.Storage, []byte{0, 0, 0, 1})
	_, err = s.d.pinKeys(u, []accord.Key{key})
	require.NoError(t, err)
	require.NotZero(t, u.SchemaEpoch)
	require.Len(t, u.Tables, 1)
	b, err := json.Marshal(u)
	require.NoError(t, err)
	txn := &accord.Txn{Kind: accord.Write, Keys: []accord.Key{key}, Update: b}
	sc, changed, err := s.d.pinnedSchema(txn)
	require.NoError(t, err)
	require.False(t, changed)
	require.Same(t, s.d.schema.Load(), sc)

	// After a change, the transaction still runs against the snapshot it
	// was made with: every replica and coordinator computes the same
	// writes, whichever side of the ALTER it is on.
	s.ok("ALTER TABLE ks.acct ADD note text")
	sc, changed, err = s.d.pinnedSchema(txn)
	require.NoError(t, err)
	require.False(t, changed)
	require.NotSame(t, s.d.schema.Load(), sc)
	_, err = sc.table("ks", "acct")
	require.NoError(t, err)
	require.Nil(t, sc.byStorage[tbl.Storage].Column("note"))
	w, res, err := accordAgent{s.d}.Execute(txn, accord.Timestamp{Epoch: 1, HLC: 1}, map[string][]byte{})
	require.NoError(t, err)
	require.NotEmpty(t, w)
	require.NotEqual(t, accordSchemaChanged, res)

	// Once no snapshot with the table as it was is kept (here: dropped
	// from the history, as after a restart), the transaction reads nothing
	// and ends with the schema change, writing nothing.
	s.d.schemas.mu.Lock()
	s.d.schemas.list = nil
	s.d.schemas.mu.Unlock()
	_, changed, err = s.d.pinnedSchema(txn)
	require.NoError(t, err)
	require.True(t, changed)
	r, err := accordData{d: s.d}.Read(key, accord.Timestamp{}, txn)
	require.NoError(t, err)
	require.Equal(t, accordSchemaChanged, r)
	w, res, err = accordAgent{s.d}.Execute(txn, accord.Timestamp{Epoch: 1, HLC: 1}, map[string][]byte{"x": r})
	require.NoError(t, err)
	require.Empty(t, w)
	require.Equal(t, accordSchemaChanged, res)
	// Statements made after the change run.
	s.ok("INSERT INTO ks.acct (id, balance, note) VALUES (1, 5, 'n')")
	require.Equal(t, []string{"5 n"}, s.rows("SELECT balance, note FROM ks.acct WHERE id = 1"))
}

// TestTransactionLaterStatementWins: two statements of a transaction that
// write the same cell share its timestamp; the later one wins (not the
// larger value).
func TestTransactionLaterStatementWins(t *testing.T) {
	s := openTest(t, nil)
	s.ok("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}")
	s.ok("CREATE TABLE ks.t (k int PRIMARY KEY, v text, w text) WITH transactional_mode = 'full'")
	s.ok(`BEGIN TRANSACTION
		UPDATE ks.t SET v = 'zzz', w = 'kept' WHERE k = 1;
		UPDATE ks.t SET v = 'aaa' WHERE k = 1;
	COMMIT TRANSACTION`)
	require.Equal(t, []string{"aaa kept"}, s.rows("SELECT v, w FROM ks.t WHERE k = 1"))
	s.ok(`BEGIN TRANSACTION
		LET r = (SELECT v FROM ks.t WHERE k = 1);
		IF r.v = 'aaa' THEN
			UPDATE ks.t SET v = 'yyy' WHERE k = 1;
		END IF
		UPDATE ks.t SET v = 'bbb' WHERE k = 1;
	COMMIT TRANSACTION`)
	require.Equal(t, []string{"bbb"}, s.rows("SELECT v FROM ks.t WHERE k = 1"), "the unconditional update comes after the IF block")
}
