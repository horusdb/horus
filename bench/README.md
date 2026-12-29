<!--
Copyright 2026 horusdb
SPDX-License-Identifier: Apache-2.0
-->

# Benchmark

Measures transactions of several rows in Horus, Vitess (with MyRocks) and
Cassandra 6, without and with change data capture (CDC). It is a Go module of its
own, so that the server does not depend on their clients.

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

Every transaction does the same four things, on rows that are mostly on different
nodes or shards:

1. reads a row,
2. updates one column of another,
3. inserts a row,
4. inserts a row in a second table, whose rows expire after an hour. (With the
   table's default, as Cassandra has no `USING TTL` in transactions.)

A row is about 250 bytes. There are 10,000 at first, which the transactions read
and update. 32 clients make them for 10 seconds to warm up. Cassandra has 90, as
Java compiles what runs most only then. Then they are measured:

- **at full speed**: 32 clients for 10 seconds: how many a second there are;
- **at a steady rate**: 50 a second for 20 seconds, how long one takes. This begins
  10 seconds later: what Horus still has to do after full speed made one in a
  hundred take 200 to 400 ms, by chance in one run and not in the next.

This is done on tables of each kind, new ones for each:

| | Horus | Cassandra | Vitess |
|---|---|---|---|
| Without CDC | `transactional_mode = 'mixed_reads'` (the default) | the same | nobody reads the binlog |
| With CDC | `'full'` and `cdc = 'order'` | `'full'` and `cdc = true` | a consumer reads it (VStream) |
| With CDC that has no order | `'mixed_reads'` and `cdc = true` | – | – |

With CDC, a consumer reads the changes of both tables meanwhile, and the change of
every row has to arrive, once.

## What is not alike

- **One machine** has all nodes, the clients and the consumer. It shows what each
  write costs in all, not how fast three machines are.
- **Vitess** writes each row once, the others twice. MySQL has no rows that
  expire: an application would delete them later, which is not measured.
- **Transactions of several rows** are all or nothing in Horus and Cassandra
  (`BEGIN TRANSACTION`), and nobody sees a part of one. Vitess commits in one
  shard after the other (`transaction_mode` `MULTI`, its default): others see
  parts, and a failure in between leaves a part. Its `TWOPC` needs replicas.
- **Cassandra 6** is a test release. Its CDC does not have what transactions write,
  as they are applied without the commit log. So only the transactions compare.
- **Horus** sends the old row too, which it reads before an update.
- The rows are few enough to be read from memory.
