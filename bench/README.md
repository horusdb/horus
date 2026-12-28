<!--
Copyright 2026 horusdb
SPDX-License-Identifier: Apache-2.0
-->

# Change data capture benchmark

Measures Horus against Vitess and Cassandra, all with change data capture. It is
a Go module of its own, so that the server does not depend on their clients.

It needs Docker, for Vitess and Cassandra, and about 15 minutes:

```bash
go build -o /tmp/horus ./cmd/horus
cd bench && go run . -horus "Horus=/tmp/horus" -out /tmp/bench.md
```

Repeat `-horus name=path` to compare binaries. `-vitess ""` and `-cassandra ""`
leave the others out, and `-cluster=false` the runs with three nodes.

CI runs it on every pull request (`.github/workflows/bench.yml`): Horus with the
pull request, Horus without it, Vitess and Cassandra. The result is a comment on
the pull request, replaced after every push. One from a fork gets none (GitHub does
not let its workflow write): it is in the run's summary. Slower results do not
fail CI, as its machines are shared; a system that does not work, or a change
that does not arrive, does.

## How it measures

One system runs at a time, started anew without data, with one node and one copy
of the data. Horus also runs with three nodes and three copies. All write to disk
before they acknowledge: Horus and Cassandra with batch commit log syncs, and
MySQL with `sync_binlog = 1` and `innodb_flush_log_at_trx_commit = 1` (the Vitess
image, made for tests, has them off).

A row is about 250 bytes. After writes to warm up:

1. **Full speed**: 32 writers insert, then update one column, then delete, first
   in a table whose changes nobody reads, then in one whose changes a consumer
   does. Every change has to arrive, once.
2. **Steady rate**: 500 writes per second, inserts and updates. How long a write
   takes, and how long after the client began it the consumer has its change.
3. **Expiry**: 5,000 rows that expire in the same second. How late their changes
   are, and how long other writes take meanwhile.

## What is not alike

- **Vitess** is one MySQL behind `vttestserver`, which has Vitess's servers in one
  process. MySQL has no rows that expire: a job deletes those whose time has come,
  1,000 at a time, every second, by an index. How late these changes are depends
  on that interval.
- **Cassandra** has no stream. It leaves commit log files, which the consumer reads
  as they grow. It looks for the values written, without decoding the files, and
  not for deletions. The files do not have the old row, and nothing tells
  that a row expired. With more replicas, each has its own copy of a change.
- **Horus** sends the old row, which it reads before an update or a delete. A
  table that captures changes also has transactions (`transactional_mode =
  'full'`); the one whose changes nobody reads is an ordinary one.
- MySQL's cache has 2 GiB and Cassandra's heap too; Horus sizes its own by the
  machine's memory.
