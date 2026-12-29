<!--
Copyright 2026 horusdb
SPDX-License-Identifier: Apache-2.0
-->

# Change data capture

A table with `cdc = true` or `cdc = 'order'` has its changes recorded in the commit log, and any
node streams them to clients as they happen: every row inserted, updated or deleted, as it
was before and as it is after. One stream can have many tables, and begin with
a copy of them.

- **Pushed.** The stream is a gRPC call that stays open. Changes are sent
  when they become safe to send; nothing polls for them.
- **At least once, and once per change.** A change is not repeated for each
  replica, as Cassandra's CDC does. After a failure, a client goes on from
  the last position it saved, and may receive again what followed it: the
  same changes, with the same timestamps.
- **In order for each row**, or, if asked for, whole transactions in the
  order they were made.
- **Nothing is skipped.** What was changed before a table was truncated or
  dropped is sent, then that it was, then what came after.

The last three are of `cdc = 'order'`.

| | `cdc = true` | `cdc = 'order'` |
| --- | --- | --- |
| `transactional_mode` | `mixed_reads` (the default) or `full` | `full` |
| A write costs | A transaction, and a read of the old row on each replica | A transaction, which reads the old row |
| Changes of a row | In the order one replica applied the writes | In the order they were made, the same everywhere |
| `before` | The row as that replica had it | The row before the change |
| `BEGIN TRANSACTION` | Yes: each row it changes is sent on its own | Yes |
| `transactions: true` (the changes of a transaction together) | No | Yes |
| Another replica takes over a stream | The changes since the last repair are sent again | Goes on where it was |

What follows is of `cdc = 'order'`, unless it says otherwise.
[`cdc = true`](#cdc--true) has a section of its own.

The model is Vitess's VStream, which reads MySQL's binlog. Cassandra's CDC
also keeps commit log segments (`cdc_raw`), but leaves reading them to the
consumer: it polls the files on every node, receives each write once per
replica, in each replica's order, and gets what was written, not the rows.
Here the nodes read their segments themselves.

## Use

Start the nodes of a cluster with a change stream address
(`-change-stream-addr :9142`), and turn capture on for a table:

```sql
CREATE TABLE shop.orders (id uuid PRIMARY KEY, state text)
  WITH transactional_mode = 'full' AND cdc = 'order';
```

`cmd/cdc-client` prints the changes of tables as JSON lines. It reconnects by
itself, and goes on where it was when started again:

```bash
go run ./cmd/cdc-client -addrs 10.0.0.1:9142,10.0.0.2:9142 -tables shop.orders,shop.items -position-file shop.pos
```

With `-select`, it prints some columns or rows only:

```bash
go run ./cmd/cdc-client -addrs 10.0.0.1:9142 -select "SELECT id, state FROM shop.orders WHERE state = 'paid'" -select "SELECT * FROM shop.items"
```

With `-match`, every table whose name a regular expression matches, and with
`-transactions`, whole transactions in order:

```bash
go run ./cmd/cdc-client -addrs 10.0.0.1:9142 -match 'shop\..*' -transactions
```

With `-from`, it begins with the changes made since a time, or that long ago:

```bash
go run ./cmd/cdc-client -addrs 10.0.0.1:9142 -tables shop.orders -from 1h30m
```

| Flag | |
| --- | --- |
| `-change-stream-addr` | Where a node serves streams. Empty (the default): it serves none. |
| `-cdc-retention` | How long the commit log keeps changes, 24 h by default: how late a client may resume. It is fixed in a table when its `cdc` is turned on through the node. |
| `-cdc-delay` | How far streams stay behind at least, 10 ms by default: about a message's time between the nodes. Raise it across data centers. |

`-client-cert`, `-client-key` and `-client-ca` apply to the streams as they
do to CQL. With `-client-ca`, a client presents a certificate: `cdc-client`
takes `-tls-ca`, `-tls-cert` and `-tls-key`. On a cluster with authentication, a client sends basic credentials
in the `authorization` metadata, and needs `SELECT` on each table (and
`UNMASK`, if it selects masked columns).

## The protocol

`changestream/changestream.proto` defines it, and `changestream` is the Go
client (`Consumer` reconnects). A request lists the tables, each as a CQL
`SELECT`, or a `match` that finds them, and one of:

- a **position** to go on from, one for all the tables;
- no position: **copy** the tables, then send what changed since
  (`START_COPY`), or only the changes **from now on** (`START_LATEST`).

```
tables:       [ { select: "SELECT id, state FROM shop.orders WHERE state = 'paid'" }, { match: "stock\\..*" } ]
position:     (of the last response handled)
start:        START_COPY
transactions: true
```

It may name token ranges, so that several clients share the tables. A position
of the whole tables can be split among them.

A response says, for each table that has something new, its changes and what
happened to it, and has the **position** after all of it. A client handles
the changes, then saves the position. Responses without tables (heartbeats)
move it on when nothing changes.

Save the first position of a `START_LATEST` stream before anything else: a
client that reconnects without one starts from now on again, and misses what
changed in between.

```
tables: [ {
  keyspace: "shop", table: "orders"
  transaction: "1798353496545378-10-n1"
  changes: [ {
    operation: UPDATE
    before: {"id": 1, "state": "new"}
    after:  {"id": 1, "state": "paid"}
    timestamp: 1798353496545378
  } ]
} ]
position: ...
current_time: 1798353496561020
```

A change has its operation, the row `before` and `after`, each with its
primary key, and a timestamp, which tells the changes of a row apart: one
received again has the same. `current_time` is the clock of the node, so that
how late a change is does not depend on the client's.

One kind of write does not read the row that it replaces, so what it was is not
told: a plain `INSERT` of all the columns that are not static, nulls included,
and of no static one. Its `operation` is `WRITE`, as the row may be new or not,
its `before` is empty, and its `after` is the row. A batch does so if all it does
to a partition is of these. All others read: an `UPDATE`, an `INSERT` that leaves
columns out, a `DELETE`, a condition (`IF`), and `BEGIN TRANSACTION`.

A `DELETE` has the whole row in its `before`, one for each row there was. Of a row
that was not there, nothing is sent.

Values that expire (`USING TTL`, `default_time_to_live`) are changes like any
other, sent some seconds after:

| What expires | `operation` | `before` | `after` |
| --- | --- | --- | --- |
| some of the row's columns | `UPDATE` | the row with them | the row without |
| the last of the row | `DELETE` | the row as it was | empty |

A value written again, or deleted, before it expires is not sent as expired. A
write to the row after a value expired, and before that is sent, tells both: the
value is in its `before`, not in its `after`. (So an `INSERT ... IF NOT EXISTS`
that found no row may be sent as an `UPDATE`.)

Rows are JSON, with the values as `SELECT JSON` writes them, but exact: `NaN`
and the infinities are strings. Columns that are null are left out. Read numbers with all
their digits: a `bigint` or `decimal` may not fit in a double. The definition
of a table (`schema`), with its columns' types, comes before the first change
it describes, and again when it is altered.

### The position

It says how far each token range of each table is read:

```
parts: [ {
  tables: [ { keyspace: "shop", table: "orders", log: 2 }, { keyspace: "shop", table: "items", log: 4 } ]
  ranges: [ { timestamp: 1798353496545378, epoch: 10 } ]
} ]
```

The changes made at `timestamp` (the `WRITETIME`, in microseconds) or later are
to come. So how far a client is behind is the time since the lowest one. Tables
read equally far share a part, and a range without `tokens` is all of them.
Ranges that had no change lately are given with the timestamp of the one
furthest behind, up to some seconds: nothing is sent again for it.

`cdc-client` keeps it as JSON in its `-position-file`.

While a table is copied, its ranges have `copying`, and the primary key of the
last row copied: `copied: {"id": 9000000}`. The copy is done when no range has
it (`Position.Copying` in Go).

To resume, send it back as it is: `log`, `epoch`, `copied` and the others say
exactly where the client was. To begin at a **time of its choice**, a client
writes a timestamp and nothing else, for tables it names, or, without `tables`,
all those requested:

```
parts: [ { ranges: [ { timestamp: 1798353496545378 } ] } ]
```

It gets the changes made at that time or later, and what happened to the tables since. If
some may be missing, as the time is before what is kept (`-cdc-retention`), or
before `cdc` was turned on, it gets `OUT_OF_RANGE`. The rows from before are not copied.

### Columns and rows

`SELECT *` sends every column, also those added later. With a list, only
those are sent, and always the primary key. An update of other columns only is
sent too: its `before` and `after` then look the same. A selected
column that is dropped is no longer sent. Functions, aliases and limits are
refused.

With `WHERE`, the stream has the rows it selects, as if the table had no
others:

| The row was selected | It is after the change | Sent |
| --- | --- | --- |
| no | yes | `INSERT` |
| yes | yes | `UPDATE` |
| yes | no | `DELETE` |
| no | no | nothing |

After a write that did not read the row, it is not known whether it was
selected: a row that is selected then is a `WRITE`, and one that is not is a
`DELETE`, with its primary key only, unless the conditions on its primary key
tell that it never was.

Conditions are `=`, `IN`, `<`, `<=`, `>`, `>=`, `!=`, `CONTAINS`,
`CONTAINS KEY` and `m[key] = value`, joined by `AND`, on any column but the
static ones, and need no `ALLOW FILTERING`. A null matches none. Changes of static columns are
sent if the partition key does. If a column of the `WHERE` is dropped, the
stream ends with `INVALID_ARGUMENT`.

The node that serves the stream leaves the rest out: it is not sent to the
client.

### Tables by their names

`match: "shop\\..*"` is every table with `cdc` whose whole name, `keyspace.table`,
the regular expression matches, with all its columns. Those the user may not
read are left out. A table created later, or given `cdc`, is found by itself, and sent from
its first change (with a copy first if it had rows and `start` is
`START_COPY`), also if the client was away then: the position has how far it was looked for
tables (`match_epoch`). A table with a `select` in the same request is left to
that.

### Whole transactions

A transaction can change several rows, partitions and tables. By default each
range of each table is sent as soon as it can be, so its changes come in
parts. With `transactions: true`:

- transactions come in the order they were made, across all the tables and
  ranges of the stream;
- `transaction` says which one the changes of an element of `tables` are of.
  Elements that follow each other with the same one are one transaction, and a
  response never has a part of one: where Vitess has `BEGIN` and `COMMIT`.

It has what the stream asked for: not the changes of other tables, ranges or
rows, nor, of a transaction made while the tables were being copied, what the copy already had.

The price is that all wait for the range that is furthest behind: a node that is slow, or
a range without a quorum, holds up the whole stream. No changes are sent
until every table has begun its copy, and a copy must take less time than changes are kept. The node
holds up to about 64 MiB of changes, and then reads on only the ranges that are
behind. (Vitess's `minimize_skew` does this last part.)

### Adding and removing tables

Reconnect with other tables and the same position. A table that is not in the
position begins as `start` says, a copy or the changes from now on, while the
others go on where they were. One that is not requested any more is forgotten:
if it comes back, it begins anew.

### Truncated and dropped tables

| Event | Then |
| --- | --- |
| `TRUNCATED` | The table has no rows any more. Its next changes follow. |
| `DROPPED` | Nothing, until a table of that name is created with `cdc`: its changes follow, from the first. |
| `CAPTURE_STOPPED` | `cdc` was turned off: changes are missed. If it is turned on again, the table goes on with a copy (`START_COPY`), or the first change since (`START_LATEST`). |

An event comes after every change made before it, and before every one made
after, also for a client that was away: as long as the changes are kept
(`-cdc-retention`), so is what happened. Delete the table's rows from a copy at
`TRUNCATED` and `DROPPED`, and the timestamps kept of them: a row written as the table is
truncated may have a lower one than it had before, or the same. Of different tables, one may be ahead of another,
unless the stream has whole `transactions`.

A table being copied when it is truncated stops being copied.

**Applying a stream to a copy of the table**, safely for repeats and for rows
that change while they are copied: for each primary key, keep the timestamp of the
last change applied, and ignore a change with a lower one, until the table is
`TRUNCATED` or `DROPPED`: then forget them all. Rows are whole, so
the last one is all there is to keep. Static columns are changes of their own,
whose rows have no clustering columns.

| Error | Meaning |
| --- | --- |
| `UNAVAILABLE` | The node stops, or no replica of a range answers: try again, on any node. |
| `OUT_OF_RANGE` | The position of a table, which the message names, is older than the changes kept. Changes may have been missed: have that table begin again, with a copy of it; the others go on. In Go, `Position.Forget` does it. Otherwise take the table out of the position and, if it has a `match_epoch` or a part without `tables`, add a part that names it without `ranges`: `{"tables": [{"keyspace": "shop", "table": "orders"}]}`. Never skipped silently. |
| `FAILED_PRECONDITION` | A table does not capture its changes. |
| `UNAUTHENTICATED`, `PERMISSION_DENIED`, `NOT_FOUND`, `INVALID_ARGUMENT` | As they say. |

A change can be larger than gRPC's default limit of 4 MiB for a message
received: raise it, as `Consumer` does.

## `cdc = true`

```sql
CREATE TABLE shop.clicks (id uuid PRIMARY KEY, page text) WITH cdc = true;
```

Its writes are transactions, like those of every table, and it takes `BEGIN TRANSACTION`.
But a replica can also get a write by a read repair, before it applies the
transaction, or by a repair, long after it. Each replica records, in the same commit log
entry as the write, what it changed in the rows it has: the row after it, and what
was different before. A stream reads each token range from one replica
(`internal/db/cdc_unordered.go`).

**To keep a copy of the table, apply the changes in the order they come**, whatever
their timestamps: the last one of a row is the row that the replica has. (The rule of
`cdc = 'order'` that a change with a lower timestamp is ignored is wrong here.)

- The rows that a transaction changes are sent each on its own, not together, and those of
  different partitions in any order.
- `timestamp` is when that replica got the write, by its clock, not the
  `WRITETIME`.
- A write that changes nothing on the replica is not sent: an update that comes after a
  newer one of the same columns (`USING TIMESTAMP`), or a write that comes again.
- A deletion of a row that the replica does not have is sent, with only the key in
  `before`: another replica may have had the row, and the client got it from there. So
  a client can get a `DELETE` of a row it never had. But a deletion of a whole partition,
  or of a range of its rows, is only sent for the rows that the replica has: those that it
  missed can stay in a copy, if the stream goes on with that replica. Use `cdc = 'order'` if
  that matters, or delete by the whole primary key.
- An `INSERT` of all the columns has `before` too, and is an `INSERT` or an `UPDATE`:
  each replica looks at the old row, as the write may be older than that. (`WRITE`
  is only sent for rows written while their range moved to the node.)
- Of two writes of a row at once, `before` and what is between them may not be what another
  replica had.
- A write that failed at its consistency level may still be sent, as it may still be read.
- What expires is recorded by each replica when it does there.

**When the replica is gone.** The position names the node it is of (`node`). If
that one does not answer for 30 seconds, the stream goes on with another replica, whose
records are its own: what the first one missed may be hours old there. So the stream
goes back to the start of the last repair, and sends the changes since then again:
a repair gave each replica what any of them had when it began, so the client already has
what is older (`internal/db/cdc_repaired.go`).

- The last repair is one that ended before the position the stream had, and that all
  replicas took part in: full, incremental, or of token ranges. It is known for each
  range. Clocks may differ by a minute.
- Without one, all changes that are kept are sent again (`-cdc-retention`, 24 hours by
  default). So repair these tables more often than that: it makes a switch cheaper, and
  what a replica missed before the oldest change that is kept can be missed by the
  stream.
- A replica that a range was moved from is replaced at once, in the same way.

**Repairs** record the changes of the rows that differ, which are written one by one, or by
an incremental repair added with those it repaired. That is slower than adding files.

A clock that is set back while a node restarts can hide its next changes from streams, until it is
past where it was.

## Design

### Why `cdc = 'order'` needs `transactional_mode = 'full'`

With `full`, every write is an Accord transaction: the replicas execute the
same ones in the same order for each key, and hold the same rows when they do.

With `mixed_reads`, writes are Accord transactions too, so their order is the
same everywhere. But plain reads repair replicas outside Accord, which can give
one a value before the transaction that wrote it executes there: "the row
before" could then be wrong. It could be supported, with care for that, but is
not. `cdc = true` is for these tables, without that order.

### Capture

The coordinator of a transaction reads the rows it may change along with what
the statement itself reads, computes the writes, and from both the changes
(`internal/db/cdc.go`). They are added to the partition's writes. So:

- every replica stores the same records at the same positions, in the same
  atomic batch as the rows, whichever node executed or recovered the
  transaction;
- a range or partition deletion becomes a deletion of each row there was;
- a write that leaves a row as it was is still an update; a deletion of a
  range with no rows is nothing.

A transaction that only inserts whole rows (`replacesRows`) reads nothing. If
it is of one partition, each replica computes the rows and the records by
itself, as it does for tables without `cdc`: that saves the rounds of
the read and of sending the writes.

Each table has a CDC log, an id that labels its changes. When `cdc` is turned
on or off, or the table truncated or dropped, transactions made just before
could execute just after. They write nothing then, and are made again with the
new definition (`cdcSuperseded`). So is a statement whose table was truncated
before its transaction was made (`pin`). So a log has every change from the epoch of
the metadata that started it to the one that ended it, and no other.

### Rows that expire

No statement deletes a value that expires, so the nodes record it
(`internal/db/cdc_expiry.go`):

- Each replica keeps notes: for each row with values that expire, when they do.
  A note is written with the row, in the same commit log entry. Rows that come
  as files, when a node joins or by a repair, and those from before `cdc` was
  turned on, are read once to note theirs.
- A note that is due is looked up in the replica's own data. If nothing there
  expired without a record (it was written again, deleted, or recorded), the
  note is deleted. Otherwise the first replica of the partition that is up runs
  a transaction; the next one does if that has not happened 5 minutes later.
- The transaction reads the rows, writes tombstones for the cells that expired
  (one for the row, if it has no other) and records the change, like any other. Rows of a partition that expire
  together share one. A second one finds the tombstones, and does nothing.

So a cell without a tombstone is one whose end was not recorded, and `before`
has it, whatever the clock says. For that, compactions keep the values that
expired until they are recorded, after `gc_grace_seconds` too. The metric
`horus_cdc_expiry_lag_seconds` tells how long ago the oldest of them expired: 1
or 2 seconds normally, and more while a range has no quorum.

### When a log ends

`TRUNCATE`, `DROP` and `cdc = false` end a table's log. Its rows are freed
soon after: on each replica, once every transaction made before has applied there
(`freeEnded`). If the coordinator of one failed, the others may have to read them
once more to finish it with the same outcome. The metadata keeps the ended log, with the table's last definition and
where its replicas are, until its changes expire
(`internal/db/cdc_ended.go`; at most 64 for a table). A stream reads it up to
a watermark of the epoch that ended it, which proves it complete, sends the
event, and goes on with the table's next log. Nodes that join or leave
meanwhile pass on the ended logs as they do the others.

### In the commit log

The changes are written nowhere else. A transaction's changes are records in
the same commit log entry as its rows (`lsm.Batch.Log`), so that a crash keeps
both or neither. The memtables and sstables never get them.

A commit log segment is normally deleted, or reused, once its rows are
flushed. One with changes is first hard-linked into `cdc_raw` in the data
directory, and stays there until all its changes are older than their tables
keep them (`-cdc-retention`, and an hour more), or until the disk needs the
room. In that case the node first writes down, in `cdc_raw/floors`, the last
change of each table that went (the log's floor): it answers a stream that is
not past it with an error, after a restart too. A node that takes a range over
takes the floor with the changes.

Replicas write the same changes in different orders, and some twice, after a
crash or when a range moves. A stream needs them in the order of their keys
(`internal/storage/lsm/logstore.go`):

- the changes of the segment being written are also in memory, sorted, where
  streams that keep up read them;
- each older segment has a small index beside it with the keys of its
  changes. A stream that resumes reads the segments that have some after its
  position, sorts each in memory, and merges them. The last ones read stay in
  memory (64 MiB). A lost index is made again.

A record's key is

```
epoch (8) | HLC (8) | node | 0 | token (8) | partition key | n
```

The first part is the transaction's write timestamp, which Accord makes
strictly increasing for each key: that is the order and the position. A
record holds the row after the change, what it changed of the row before, and the epoch of the definition they
were written with, which a server waits for before decoding them.

### What is safe to send

The hard part: a replica may receive a transaction late, with a timestamp
below one it already applied. Once a stream has passed a position, no change
may appear below it.

A replica finds out with a **watermark** (`internal/accord/watermark.go`), a
light form of Accord's sync point. For a timestamp S it asks a quorum of each
range to refuse any new transaction below S, and to name those they know. Once
these have applied here, everything below S has, or never will. The refusal is
journaled, and holds across restarts.

Watermarks run only for ranges someone streams, soon after a change applies
(at most every 20 ms), and every 5 seconds when nothing does. All the tables
read at a node share one, so that many cost about what one does. Each range of
each table moves on by itself: a slow one does not hold up the others.

For whole transactions, the node that serves the stream merges the ranges
(`internal/db/cdc_merge.go`): below the lowest of their watermarks it has every
change there is, and sends them in the order of their keys, which begin with
the transaction.

### Serving

The node a client connects to splits the tokens by the ring, and asks one
replica of each range (itself, or the nearest) for what follows the client's
position, up to the watermark, for all the tables with one request. The replica answers as soon as there is
something. If it fails, another goes on from the same position, which means
the same there. The position a client holds has how far each range
of each table is (`internal/db/cdc_position.go`), and is adapted when
the ring changes. A client that reads slowly
slows down its own stream only.

### The copy

For each range of each table, the server takes a watermark first, copies the
rows in token order, then sends the changes since that watermark. Changes of
ranges and tables already copied are sent meanwhile. A row changed during the copy may be sent as it is
after a change, and the change again later: the rule above handles both. A
copy interrupted goes on from the last row.

### Nodes joining, leaving, replaced

A node that receives a range is also sent its changes, after the rows and the
sync point that Accord takes before moving them, and writes them to its own
commit log: the changes from before it came can still be streamed from it. Replication settings cannot be altered
while a table of the keyspace has `cdc`.

### Crashes

The commit log is synced every 10 seconds by default. Accord's journal, synced before each answer, has the writes since,
and a node applies them again before it starts (docs/accord.md).

## What it costs

- A write needs a read of the rows it changes, at one replica, before it is
  computed: one more phase than a plain write to a `full` table. An `INSERT` of
  all the columns does not.
- Each changed row is in the commit log as it is after the change, with the
  values it had before of what changed, besides the write itself.
- A value with a TTL costs a note on each replica, about the size of the row's
  key, and a transaction when it expires (one for all the rows of a partition
  that expire in the same second). That one costs about as much as an `UPDATE`,
  and its tombstones stay for `gc_grace_seconds`. Without a TTL there is none of
  it. A node runs up to 32 of these at a time: if more expires than the cluster
  can write, it is sent later.
- Disk: segments are kept whole, with the writes of every other table in them.
  A node that writes 10 MB/s to its commit log, a little of it to a table with
  `cdc`, keeps up to about 900 GB for a retention of 24 hours. The metric
  `horus_cdc_commitlog_bytes` has what is kept now. Choose the retention to fit
  the disk: a node with little of it free (`-min-free-disk`, 10% by default)
  deletes the oldest segments before their time, but none younger than 5
  minutes (`horus_cdc_commitlog_dropped_bytes_total`). A stream that still
  needs them reads another replica. If none has them, it ends with
  `OUT_OF_RANGE`, as with a position older than the retention: it does not go
  on without them. (Cassandra refuses writes to tables with `cdc` past
  `cdc_total_space`.)
- Resuming from an old position reads those segments again. Beginning at a time
  reads all that is kept once: changes are ordered by the metadata's epoch
  first, and a time does not tell it.
- A position takes about 40 bytes for each range that changed lately: with 50
  tables, 0.7 KB when idle, and 18 KB when all of them are written to.
- One stream of 50 tables, on 3 nodes in one process, against 50 streams of
  one, as it had to be before:

  | | 50 streams | One stream |
  | --- | --- | --- |
  | Idle, 10 s: watermarks | 100 | 2 |
  | Idle, 10 s: CPU, all nodes | 1.7 s | 0.4 s |
  | Writing, 10 s: watermarks | 1286 for 1254 writes | 482 for 1541 |
  | Writing: CPU for each write | 15 ms | 9 ms |
  | Writing: from the write to the client | 18 ms | 28 ms |

  The last is higher because the tables share the 20 ms between watermarks.

## Limits

- Changes are ordered for each row only, and a transaction may come in parts,
  unless the stream asks for `transactions`.
- Not captured: the rows a `TRUNCATE` or `DROP` removes (there is one event for
  them all, also for values that had expired and were not sent yet), and rows
  imported or restored from snapshots (that they expire is).
- When the replication of a keyspace changes, the changes from before `cdc`
  was turned off in it are no longer read.
- A statement or transaction may touch 10,000 rows or 16 MiB of a partition (with
  `cdc = 'order'`; with `true` each replica holds what a deletion removes in memory).
- Repairs do not copy changes (with `cdc = true`, they make some). A node whose data was lost or restored from a
  snapshot must be replaced, not restarted.
- A range without a quorum stops, and goes on when it has one.
- Only on clusters, whose nodes all run the same version of it.
- A write that does not read the row does not see a value that was written with
  a later timestamp than now, before the table had `transactional_mode = 'full'`:
  the table keeps that value, and the stream has the new one.
- The connector for Debezium is `horusdb/debezium-connector-horus`. There is none for Flink.

## Tests

- `internal/accord/watermark_test.go`: no write below a watermark applies
  after it, with messages lost and nodes crashing.
- `internal/db/cdc_unordered_test.go`: `cdc = true`, with clients that keep a copy
  while nodes are killed, repaired and moving.
- `internal/db/cdc_tables_test.go`: several tables in a stream, their columns,
  tables truncated and dropped under writes with nodes killed and moving.
- `internal/db/cdc_select_test.go`: rows selected by `WHERE`, tables found by
  their names, and whole transactions with nodes killed and clients resumed.
- `internal/db/cdc_unread_test.go`: the writes that do not read the rows they
  replace, and what a record keeps of the row before.
- `internal/db/cdc_expiry_test.go`: values that expire, those written again
  before that is recorded, those from before `cdc`, kept through compactions and
  restarts, and recorded with nodes down and joining.
- `internal/db/cdc_test.go`: what each statement records, copies under
  writes, nodes killed, losing power, joining, leaving and replaced; streams
  resumed at the same positions, and replicas' changes compared.
- `internal/storage/lsm/logstore_test.go`: the records of the commit log are
  read in order and once, across segments, restarts, crashes and lost indexes.
- `cmd/cdc-kill-test` does it with real processes: it writes to several
  tables, some of it to expire, truncates and drops one, kills nodes
  with SIGKILL, crashes the consumers, and checks that every acknowledged
  write has its change, that repeats are the same, that the row before a change
  is what the last one left, and
  that every node sends the same changes again.

```bash
go build -o /tmp/horus ./cmd/horus
```

```bash
go run ./cmd/cdc-kill-test -server /tmp/horus -duration 1m
```
