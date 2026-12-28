// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// cassandraServer is a node of Cassandra. It has no stream: with cdc, it leaves
// its commit log's segments in a directory, which a consumer reads.
type cassandraServer struct {
	cql
	container
	image string
	// transactions: the tables whose changes are captured have
	// transactional_mode = 'full', as Horus's do (from Cassandra 6 on).
	transactions bool
	dir          string
}

func (c *cassandraServer) start(ctx context.Context) (err error) {
	if c.dir, err = os.MkdirTemp("", "bench-cassandra"); err != nil {
		return err
	}
	// Writes are on disk before they are acknowledged, as those of the others.
	setup := `sed -e 's/^cdc_enabled:.*/cdc_enabled: true/' -e 's/^commitlog_sync:.*/commitlog_sync: batch/' -e '/^commitlog_sync_period:/d' \
/etc/cassandra/cassandra.yaml > /tmp/yaml && cat /tmp/yaml > /etc/cassandra/cassandra.yaml && `
	if c.transactions {
		setup += `printf 'accord:\n  enabled: true\n  journal_directory: /var/lib/cassandra/accord_journal\n  journal:\n    flush_mode: BATCH\n' >> /etc/cassandra/cassandra.yaml && `
	}
	setup += `exec docker-entrypoint.sh cassandra -f`
	if err := c.run(ctx, "--user", fmt.Sprintf("%d:%d", os.Getuid(), os.Getgid()), "-v", c.dir+":/var/lib/cassandra",
		"-e", "CASSANDRA_LISTEN_ADDRESS=127.0.0.1", "-e", "MAX_HEAP_SIZE=2G", "-e", "HEAP_NEWSIZE=512M",
		"--entrypoint", "bash", c.image, "-c", setup); err != nil {
		return err
	}
	if err := c.connect(ctx, "127.0.0.1:9042", 2*time.Minute, c.exited); err != nil {
		return fmt.Errorf("%w\n%s", err, c.logs())
	}
	return c.exec(ctx, `CREATE KEYSPACE bench WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}`)
}

func (c *cassandraServer) stop() {
	c.close()
	c.container.stop()
	if c.dir != "" {
		os.RemoveAll(c.dir)
	}
}

func (c *cassandraServer) create(ctx context.Context, table string, cdc, _ bool) error {
	q := fmt.Sprintf(`CREATE TABLE bench.%s (%s) WITH cdc = %t`, table, columns, cdc)
	if c.transactions && cdc {
		q += ` AND transactional_mode = 'full'`
	}
	return c.exec(ctx, q)
}

// tells: a deletion only has the row's key, which is not looked for, and
// nothing says that a row expired. What transactions write is not in the commit
// log (TxnWrite applies it without), so there are no changes of it at all.
func (c *cassandraServer) tells(k kind) bool { return k <= updated && !c.transactions }

// stream finds the notes in the commit log's segments as they grow. It does
// not decode the mutations, as a real consumer would have to.
func (c *cassandraServer) stream(ctx context.Context, table string, started func(), pass func(change)) error {
	dir := filepath.Join(c.dir, "cdc_raw")
	read := map[string]int64{} // of each segment
	// synced returns how far a segment is on disk.
	synced := func(idx string) (int64, bool, error) {
		b, err := os.ReadFile(idx)
		if err != nil {
			return 0, false, err
		}
		text, completed := strings.CutSuffix(strings.TrimSpace(string(b)), "COMPLETED")
		if text = strings.TrimSpace(text); text == "" {
			return 0, false, nil // being written
		}
		n, err := strconv.ParseInt(text, 10, 64)
		return n, completed, err
	}
	for first := true; ; first = false {
		idxs, err := filepath.Glob(filepath.Join(dir, "*_cdc.idx"))
		if err != nil {
			return err
		}
		for _, idx := range idxs {
			end, completed, err := synced(idx)
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			if err != nil {
				return err
			}
			segment := strings.TrimSuffix(idx, "_cdc.idx") + ".log"
			if !first && end > read[idx] {
				if err := findNotes(segment, read[idx], end, table, pass); err != nil {
					return err
				}
			}
			read[idx] = max(end, read[idx])
			if completed && table == streamTable {
				// Read: delete it, as a consumer has to, or writes are
				// refused in the end.
				_ = os.Remove(segment)
				_ = os.Remove(idx)
			}
		}
		started()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(5 * time.Millisecond):
		}
	}
}

// findNotes passes on the notes of a table in a part of a segment. An insert
// is told from an update by the state that only it writes.
func findNotes(segment string, from, to int64, table string, pass func(change)) error {
	f, err := os.Open(segment)
	if err != nil {
		return err
	}
	defer f.Close()
	b := make([]byte, to-from)
	if _, err := f.ReadAt(b, from); err != nil && err != io.EOF {
		return err
	}
	mark := []byte{'@', table[0]}
	for i := 0; ; {
		j := bytes.Index(b[i:], mark)
		if j < 0 {
			return nil
		}
		i += j
		end := min(len(b), i+noteSize)
		n := string(b[i:end])
		i += len(mark)
		if _, ok := noteTime(n); !ok {
			continue
		}
		k := updated
		// (Columns are written in the order of their names: note, then state.)
		if len(n) == noteSize && bytes.Contains(b[end:min(len(b), end+16)], []byte("new")) {
			k = inserted
		}
		pass(change{kind: k, note: n})
	}
}
