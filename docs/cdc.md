# Change data capture

A table with `cdc = true` has its changes recorded in the commit log, and any
node streams them to clients as they happen: every row inserted, updated or deleted, as it
was before and as it is after. A stream can begin with a copy of the table.

- **Pushed.** The stream is a gRPC call that stays open. Changes are sent
  when they become safe to send; nothing polls for them.
- **At least once, and once per change.** A change is not repeated for each
  replica, as Cassandra's CDC does. After a failure, a client goes on from
  the last position it saved, and may receive again what followed it: the
  same changes, at the same positions.
- **In order for each row.**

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
  WITH transactional_mode = 'full' AND cdc = true;
```

`cmd/cdc-client` prints a table's changes as JSON lines. It reconnects by
itself, and goes on where it was when started again:

```bash
go run ./cmd/cdc-client -addrs 10.0.0.1:9142,10.0.0.2:9142 -table shop.orders -position-file orders.pos
```

| Flag | |
| --- | --- |
| `-change-stream-addr` | Where a node serves streams. Empty (the default): it serves none. |
| `-cdc-retention` | How long the commit log keeps changes, 24 h by default: how late a client may resume. It is fixed in a table when its `cdc` is turned on through the node. |
| `-cdc-delay` | How far streams stay behind at least, 10 ms by default: about a message's time between the nodes. Raise it across data centers. |

`-client-cert`, `-client-key` and `-client-ca` apply to the streams as they
do to CQL. With `-client-ca`, a client presents a certificate: `cdc-client`
takes `-tls-ca`, `-tls-cert` and `-tls-key`. On a cluster with authentication, a client sends basic credentials
in the `authorization` metadata, and needs `SELECT` on the table (and
`UNMASK`, if it has masked columns).

## The protocol

`changestream/changestream.proto` defines it, and `changestream` is the Go
client (`Consumer` reconnects). A request names a table and one of:

- a **position** to go on from;
- no position: **copy** the table, then send what changed since
  (`START_COPY`), or only the changes **from now on** (`START_LATEST`).

It may name token ranges, so that several clients share a table. A position
of the whole table can be split among them.

A response holds changes and the **position** after them. A client handles
the changes, then saves the position. Responses without changes (heartbeats)
move it on when nothing changes.

Save the first position of a `START_LATEST` stream before anything else: a
client that reconnects without one starts from now on again, and misses what
changed in between.

A change has its operation, key, the whole row `before` and `after`, a
timestamp and its own position. The definition of the table comes before the
first change it describes, and again when it is altered.

**Applying a stream to a copy of the table**, safely for repeats and for rows
that change while they are copied: for each key, keep the timestamp of the
last change applied, and ignore a change with a lower one. Rows are whole, so
the last one is all there is to keep. Static columns are changes of their own
(`static`), with the partition key as their key.

| Error | Meaning |
| --- | --- |
| `UNAVAILABLE` | The node stops, or no replica of a range answers: try again, on any node. |
| `OUT_OF_RANGE` | The position is older than the changes kept. Changes may have been missed: start again with a copy. Never skipped silently. |
| `FAILED_PRECONDITION` | The table does not capture changes, or the position is from before they started anew (the table was truncated, or `cdc` turned off and on). |
| `UNIMPLEMENTED` | The server does not speak this protocol version. |
| `UNAUTHENTICATED`, `PERMISSION_DENIED`, `NOT_FOUND`, `INVALID_ARGUMENT` | As they say. |

A change can be larger than gRPC's default limit of 4 MiB for a message
received: raise it, as `Consumer` does.

## Design

### Why only `transactional_mode = 'full'`

With `full`, every write is an Accord transaction: the replicas execute the
same ones in the same order for each key, and hold the same rows when they do.

- With `off`, replicas receive plain writes on their own, in different orders,
  and some never do until a repair. There is no order of changes that replicas
  agree on, and "the row before" depends on which one is asked.
- With `mixed_reads`, writes are Accord transactions too, so their order is
  the same everywhere. But plain reads repair replicas outside Accord, which
  can give one a value before the transaction that wrote it executes there:
  "the row before" could then be wrong. It could be supported, with care for
  that, but is not.

`cdc = true` is refused on both.

### Capture

The coordinator of a transaction reads the rows it may change along with what
the statement itself reads, computes the writes, and from both the changes
(`internal/db/cdc.go`). They are added to the partition's writes. So:

- every replica stores the same records at the same positions, in the same
  atomic batch as the rows, whichever node executed or recovered the
  transaction;
- a range or partition deletion becomes a deletion of each row there was;
- a write that leaves a row as it was is still an update; a deletion of a row
  that is not there is nothing.

When `cdc` is turned on, transactions made just before could execute just
after, without capturing. They write nothing then, and are made again with
the new definition (`cdcSuperseded`).

### In the commit log

The changes are written nowhere else. A transaction's changes are records in
the same commit log entry as its rows (`lsm.Batch.Log`), so that a crash keeps
both or neither. The memtables and sstables never get them.

A commit log segment is normally deleted, or reused, once its rows are
flushed. One with changes is first hard-linked into `cdc_raw` in the data
directory, and stays there until all its changes are older than their tables
keep them (`-cdc-retention`, and an hour more).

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
record holds the row before and after, and the epoch of the definition they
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
(at most every 20 ms), and every 5 seconds when nothing does. Each range of
the ring has its own: a slow one does not hold up the others.

### Serving

The node a client connects to splits the tokens by the ring, and asks one
replica of each range (itself, or the nearest) for what follows the client's
position, up to the watermark. The replica answers as soon as there is
something. If it fails, another goes on from the same position, which means
the same there. The position a client holds has one entry for each range
(`cdcToken`), and is adapted when the ring changes. A client that reads slowly
slows down its own stream only.

### The copy

For each range, the server takes a watermark first, copies the rows in token
order, then sends the changes since that watermark. Changes of ranges already
copied are sent meanwhile. A row changed during the copy may be sent as it is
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
  computed: one more phase than a plain write to a `full` table.
- Each changed row is in the commit log twice, as it was and as it is, besides
  the write itself.
- Disk: segments are kept whole, with the writes of every other table in them.
  A node that writes 10 MB/s to its commit log, a little of it to a table with
  `cdc`, keeps up to about 900 GB for a retention of 24 hours. The metric
  `cassandra_room_cdc_commitlog_bytes` has what is kept now. There is no limit
  by size (Cassandra has `cdc_total_space`): choose the retention to fit the
  disk.
- Resuming from an old position reads those segments again.

## Limits

- Changes are ordered for each row. Those of one transaction on several
  partitions have the same timestamp, but are not sent together.
- Not captured: rows that expire by their TTL, `TRUNCATE` (which ends the
  stream with an error), and rows imported or restored from snapshots.
- A statement or transaction may touch 10,000 rows or 16 MiB of a partition.
- Repairs do not copy changes. A node whose data was lost or restored from a
  snapshot must be replaced, not restarted.
- A range without a quorum stops, and goes on when it has one.
- Only on clusters, and once every node runs a version with it.
- A table that had `cdc = true` in an older version, which ignored it,
  captures changes once `cdc = true` is set again.
- Kafka, Debezium and Flink connectors do not exist yet. They would be clients
  of this protocol.

## Tests

- `internal/accord/watermark_test.go`: no write below a watermark applies
  after it, with messages lost and nodes crashing.
- `internal/db/cdc_test.go`: what each statement records, copies under
  writes, nodes killed, losing power, joining, leaving and replaced; streams
  resumed at the same positions, and replicas' changes compared.
- `internal/storage/lsm/logstore_test.go`: the records of the commit log are
  read in order and once, across segments, restarts, crashes and lost indexes.
- `cmd/cdc-kill-test` does it with real processes: it writes, kills nodes
  with SIGKILL, crashes the consumers, and checks that every acknowledged
  write has its change, that repeats are the same at the same positions, and
  that every node sends the same changes again.

```bash
go build -o /tmp/cassandra-room ./cmd/cassandra-room
```

```bash
go run ./cmd/cdc-kill-test -server /tmp/cassandra-room -duration 1m
```
