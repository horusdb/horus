<!--
Copyright 2026 horusdb
SPDX-License-Identifier: Apache-2.0
-->

# Benchmark

Measures Horus against Vitess (with MyRocks) and Cassandra 6, without and with
change data capture (CDC). It is a Go module of its own, so that the server does
not depend on their clients.

It needs Docker, for Vitess and Cassandra, and about 20 minutes:

```bash
go build -o /tmp/horus ./cmd/horus
cd bench && go run . -horus "Horus=/tmp/horus" -out /tmp/bench.md
```

Repeat `-horus name=path` to compare binaries. `-vitess ""` and `-cassandra ""`
leave the others out. `-replicas` sets how many replicas a row has.

CI runs it on every pull request (`.github/workflows/bench.yml`): Horus with the
pull request, Horus without it, Vitess and Cassandra. The result is a comment on
the pull request, replaced after every push. One from a fork gets none (GitHub does
not let its workflow write): it is in the run's summary. Slower results do not
fail CI, as its machines are shared; a system that does not work, or a change
that does not arrive, does.

## How it measures

One system runs at a time, started anew without data:

| | Nodes | Each row is on |
|---|---|---|
| Horus | 3 | 2 of them, which both have to acknowledge a write |
| Cassandra | 3 | 2 of them, likewise |
| Vitess | 3 shards, each with a MySQL (Percona Server with MyRocks) of its own | 1 of them, without replicas |

All write to disk before they acknowledge: Horus with batch commit log syncs,
Cassandra too, and with `accord.journal.flush_mode: BATCH`, and MySQL with
`sync_binlog = 1` and `rocksdb_flush_log_at_trx_commit = 1`.

All connections use TLS, with certificates made for the run: of clients, of the
consumer, and between nodes, which check each other's certificate. (Only Vitess's
connections to etcd do not, which no statement waits for. Its tablets reach their
MySQL through a Unix socket.)

A row is about 250 bytes. First 100,000 rows are inserted,
and 5,000 with CDC, to see what they take on the disk. Then each table has 10
seconds to warm up, with every kind of statement. Cassandra has 90, as Java
compiles what runs most only then: it was 3 times as fast after 90 seconds as
after 30, and then no faster. Horus and Vitess were at full speed within 4,
but Horus is slower for up to 8 seconds after many transactions, so the ordinary
table, which is measured first, is warmed up last. Then:

1. **Without CDC, full speed**: 32 clients insert rows, update one column, read
   rows by primary key, read and update in turn, and delete.
2. **Without CDC, steady rate**: 200 statements per second, reads and updates. How
   long each takes.
3. **With CDC, full speed**: 32 clients insert, update and delete while a consumer
   reads the changes. Every change has to arrive, once.
4. **With CDC, transactions** that update 4 rows, which are mostly on different
   nodes or shards: at full speed, with the change of every row arriving, and how
   long one takes at 50 per second. Then the same of transactions that read a row,
   update another, insert one, and insert one in a table whose rows expire (Cassandra
   has no `USING TTL` in transactions).
5. **With CDC, steady rate**: 200 writes per second, inserts and updates. How long
   a write takes, and how long after the client began it the consumer has its
   change.
6. **With CDC that has no order**, which only Horus has (`cdc = true`): full speed
   and steady rate again.
7. **With CDC, expiry**: 3,000 rows that expire in the same second. How late their changes
   are, and how long other writes take meanwhile.

**Memory** is what all processes of a system have allocated, when idle and at most,
without the files that the operating system keeps in memory. **Disk** is what they
write for each of the first inserts (logs, and data written again as files are
merged, on all replicas: what wears an SSD), and the space their files take
after these. Linux counts both (`/proc/<pid>`). Vitess's are without its etcd.

## What is not alike

- **Cassandra's memory** is mostly the heap it is given, 1.5 GB for each node. The
  disk space has logs that some make at their full size at the start.

- **One machine** has all nodes, the clients and the consumer. It shows what each
  write costs in all, not how fast three machines are.
- **Vitess** writes each row once, the others twice. MySQL has no rows that expire:
  a job in each shard deletes those whose time has come, 1,000 at a time, every
  second, by an index. How late these changes are depends on that interval. The
  binlog has every change, also without CDC.
- **Transactions of several rows** are all or nothing in Horus and Cassandra
  (`BEGIN TRANSACTION`), and nobody sees a part of one. Vitess commits in one
  shard after the other (`transaction_mode` `MULTI`, its default): others see
  parts, and a failure in between leaves a part. Its `TWOPC` needs replicas.
- **Cassandra 6** is a test release. Its tables with CDC have `transactional_mode =
  'full'`, like Horus's. But its CDC does not have what transactions write, as
  they are applied without the commit log. So only the writes compare.
- **Horus** sends the old row, which it reads before an update or a delete. Most of
  what CDC costs are the transactions it needs (`transactional_mode = 'full'`);
  without CDC the table is an ordinary one, like Cassandra's.
- The rows are few enough to be read from memory.
