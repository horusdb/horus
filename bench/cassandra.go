// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

// cassandraCluster is three nodes of Cassandra (6 or later). Its tables with cdc
// have transactional_mode = 'full', as Horus's do.
type cassandraCluster struct {
	cql
	image    string
	replicas int
	dir      string
	nodes    [clusterNodes]container
}

func (c *cassandraCluster) start(ctx context.Context) (err error) {
	if c.dir, err = os.MkdirTemp("", "bench-cassandra"); err != nil {
		return err
	}
	// Writes, and what transactions do, are on disk before they are
	// acknowledged, as those of the others. Each node has an address and a JMX
	// port of its own.
	const setup = `cd /etc/cassandra
sed -e 's/^cdc_enabled:.*/cdc_enabled: true/' -e 's/^commitlog_sync:.*/commitlog_sync: batch/' -e '/^commitlog_sync_period:/d' cassandra.yaml |
  awk '/^(server|client)_encryption_options:/ {skip = 1; next} /^[a-z]/ {skip = 0} !skip' > /tmp/yaml
cat >> /tmp/yaml <<END

accord:
  enabled: true
  journal_directory: /var/lib/cassandra/accord_journal
  journal:
    flush_mode: BATCH
server_encryption_options:
  internode_encryption: all
  require_client_auth: true
  require_endpoint_verification: true
  ssl_context_factory: &pem
    class_name: org.apache.cassandra.security.PEMBasedSslContextFactory
  keystore: /certs/node.pem
  truststore: /certs/ca.pem
client_encryption_options:
  enabled: true
  optional: false
  ssl_context_factory: *pem
  keystore: /certs/node.pem
END
cat /tmp/yaml > cassandra.yaml
sed "s/7199/$BENCH_JMX/" cassandra-env.sh > /tmp/env
cat /tmp/env > cassandra-env.sh
exec docker-entrypoint.sh cassandra -f`
	for i := range c.nodes {
		dir, addr := filepath.Join(c.dir, fmt.Sprint(i)), fmt.Sprintf("127.0.0.%d", i+1)
		if err := os.Mkdir(dir, 0o755); err != nil {
			return err
		}
		n := &c.nodes[i]
		if err := n.run(ctx, "--user", fmt.Sprintf("%d:%d", os.Getuid(), os.Getgid()), "-v", dir+":/var/lib/cassandra", "-v", c.certs.dir+":/certs:ro",
			"-e", "CASSANDRA_LISTEN_ADDRESS="+addr, "-e", "CASSANDRA_RPC_ADDRESS="+addr, "-e", "CASSANDRA_SEEDS=127.0.0.1",
			"-e", fmt.Sprintf("BENCH_JMX=%d", 7199+i), "-e", "MAX_HEAP_SIZE=1536M", "-e", "HEAP_NEWSIZE=384M",
			"--entrypoint", "bash", c.image, "-c", setup); err != nil {
			return err
		}
		// (It answers once it has joined, which one does at a time.)
		if err := c.connect(ctx, addr+":9042", 3*time.Minute, n.exited); err != nil {
			return fmt.Errorf("%w\n%s", err, n.logs())
		}
	}
	return c.exec(ctx, fmt.Sprintf(`CREATE KEYSPACE bench WITH replication = {'class': 'SimpleStrategy', 'replication_factor': %d}`, c.replicas))
}

func (c *cassandraCluster) stop() {
	c.close()
	for i := range c.nodes {
		c.nodes[i].stop()
	}
	if c.dir != "" {
		os.RemoveAll(c.dir)
	}
}

func (c *cassandraCluster) create(ctx context.Context, table string, cdc, _ bool) error {
	q := `CREATE TABLE bench.` + table + ` (` + columns + `)`
	if cdc {
		q += ` WITH transactional_mode = 'full' AND cdc = true`
	}
	return c.exec(ctx, q)
}

func (c *cassandraCluster) createExpiring(ctx context.Context, table string) error {
	if err := c.create(ctx, table, true, true); err != nil {
		return err
	}
	return c.defaultTTL(ctx, table)
}

func (c *cassandraCluster) memory() (sum int64, err error) {
	for i := range c.nodes {
		m, err := c.nodes[i].memory()
		if err != nil {
			return 0, err
		}
		sum += m
	}
	return sum, nil
}

func (c *cassandraCluster) disk() (sum disk, err error) {
	for i := range c.nodes {
		d, err := c.nodes[i].disk("/var/lib/cassandra")
		if err != nil {
			return sum, err
		}
		sum.written, sum.space = sum.written+d.written, sum.space+d.space
	}
	return sum, nil
}

// tells: nothing. Cassandra's CDC is its commit log's segments, and what
// transactions write is applied without the commit log (TxnWrite).
func (c *cassandraCluster) tells(kind) bool { return false }

func (c *cassandraCluster) stream(ctx context.Context, _ string, started func(), _ func(change)) error {
	started()
	<-ctx.Done()
	return ctx.Err()
}
