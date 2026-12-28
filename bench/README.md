<!--
Copyright 2026 horusdb
SPDX-License-Identifier: Apache-2.0
-->

# Benchmark

Measures Horus against Vitess (with MyRocks) and Cassandra (5, and 6 with
transactions), without and with
change data capture (CDC). It is a Go module of its own, so that the server does
not depend on their clients.

It needs Docker, for Vitess and Cassandra, and about 20 minutes:

```bash
go build -o /tmp/horus ./cmd/horus
cd bench && go run . -horus "Horus=/tmp/horus" -out /tmp/bench.md
```

Repeat `-horus name=path` to compare binaries. `-vitess ""`, `-cassandra ""` and
`-cassandra-tx ""` leave the others out, and `-cluster=false` the runs with three nodes.

CI runs it on every pull request (`.github/workflows/bench.yml`): Horus with the
pull request, Horus without it, Vitess and Cassandra. The result is a comment on
the pull request, replaced after every push. One from a fork gets none (GitHub does
not let its workflow write): it is in the run's summary. Slower results do not
fail CI, as its machines are shared; a system that does not work, or a change
that does not arrive, does.

## How it measures

One system runs at a time, started anew without data, with one node and one copy
of the data. Horus also runs with three nodes and three copies. All write to disk
before they acknowledge: Horus and Cassandra with batch commit log syncs (and
Cassandra 6 with `accord.journal.flush_mode: BATCH`), and
MySQL with `sync_binlog = 1` and `rocksdb_flush_log_at_trx_commit = 1`.

A row is about 250 bytes. After writes to warm up:

1. **Without CDC, full speed**: 32 clients insert rows, update one column, read
   rows by primary key, read and update in turn, and delete.
2. **Without CDC, steady rate**: 500 statements per second, reads and updates. How
   long each takes.
3. **With CDC, full speed**: 32 clients insert, update and delete while a consumer
   reads the changes. Every change has to arrive, once.
4. **With CDC, steady rate**: 500 writes per second, inserts and updates. How long
   a write takes, and how long after the client began it the consumer has its
   change.
5. **With CDC, expiry**: 5,000 rows that expire in the same second. How late their changes
   are, and how long other writes take meanwhile.

## What is not alike

- **Vitess** is one MySQL, Percona Server with MyRocks, behind `vttestserver`, which
  has Vitess's servers in one process. The benchmark makes an image of two of
  Vitess's for it. The binlog has every change, also without CDC. MySQL has no rows that expire: a job deletes those whose time has come,
  1,000 at a time, every second, by an index. How late these changes are depends
  on that interval.
- **Cassandra** has no stream. It leaves commit log files, which the consumer reads
  as they grow. It looks for the values written, without decoding the files, and
  not for deletions. The files do not have the old row, and nothing tells
  that a row expired. With more replicas, each has its own copy of a change.
- **Cassandra 6 with transactions** is a test release. Its tables with CDC have
  `transactional_mode = 'full'`, like Horus's, so this compares the cost of
  transactions. But its CDC does not have what they write: they are applied without
  the commit log. The benchmark fails once changes arrive, to be corrected.
- **Horus** sends the old row, which it reads before an update or a delete. A
  table that captures changes also has transactions (`transactional_mode =
  'full'`), which costs most of the difference; without CDC it is an ordinary
  table, like Cassandra's.
- The rows are few enough to be read from memory.
- MyRocks's cache has 2 GiB and Cassandra's heap too; Horus sizes its own by the
  machine's memory.
