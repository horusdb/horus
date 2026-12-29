// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strconv"
	"sync/atomic"
	"time"

	gocql "github.com/apache/cassandra-gocql-driver/v2"
)

// cql writes to Horus and to Cassandra, with the same driver and statements.
type cql struct {
	certs    *certs
	sessions []*gocql.Session // one for each node
	next     atomic.Uint64
}

// connect adds a session with a node, once it answers. (One for each node: the
// nodes may share an address, which the driver tells hosts apart by.)
func (c *cql) connect(ctx context.Context, addr string, atMost time.Duration, exited <-chan struct{}) error {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return err
	}
	cc := gocql.NewCluster(host)
	if cc.Port, err = strconv.Atoi(port); err != nil {
		return err
	}
	cc.ProtoVersion = 5
	cc.DisableInitialHostLookup = true
	cc.Events.DisableTopologyEvents, cc.Events.DisableNodeStatusEvents = true, true
	cc.Consistency = gocql.Quorum
	cc.SslOpts = &gocql.SslOptions{Config: c.certs.client(), EnableHostVerification: true}
	cc.NumConns = 4
	cc.Timeout, cc.ConnectTimeout = 10*time.Second, 5*time.Second
	cc.Logger = gocql.NewLogger(gocql.LogLevelNone)
	for end := time.Now().Add(atMost); ; {
		s, err := cc.CreateSession()
		if err == nil {
			c.sessions = append(c.sessions, s)
			return nil
		}
		if time.Now().After(end) {
			return fmt.Errorf("%s: %w", addr, err)
		}
		select {
		case <-exited:
			return errors.New("the server stopped by itself")
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-time.After(300 * time.Millisecond):
		}
	}
}

func (c *cql) close() {
	for _, s := range c.sessions {
		s.Close()
	}
}

func (c *cql) exec(ctx context.Context, q string, args ...any) error {
	s := c.sessions[c.next.Add(1)%uint64(len(c.sessions))]
	return s.Query(q, args...).ExecContext(ctx)
}

const columns = `id bigint PRIMARY KEY, state text, amount int, note text, exp bigint`

// createWith makes both tables, with options.
func (c *cql) createWith(ctx context.Context, table, options string) error {
	if err := c.exec(ctx, `CREATE TABLE bench.`+table+` (`+columns+`) WITH `+options); err != nil {
		return err
	}
	return c.exec(ctx, `CREATE TABLE bench.`+expiring(table)+` (`+columns+`) WITH `+options+fmt.Sprintf(` AND default_time_to_live = %d`, rowTTL))
}

func (c *cql) insert(ctx context.Context, table string, id int64, note string) error {
	return c.exec(ctx, `INSERT INTO bench.`+table+` (id, state, amount, note, exp) VALUES (?, 'new', 1, ?, 0)`, id, note)
}

// transaction: the driver only prepares a statement that begins with BEGIN if its
// last word is "batch". Cassandra needs the end of the line.
func (c *cql) transaction(ctx context.Context, table string, m mix, note string) error {
	const insert = "INSERT INTO bench.%s (id, state, amount, note, exp) VALUES (?, 'new', 1, ?, 0);\n"
	q := "BEGIN TRANSACTION\nSELECT note FROM bench." + table + " WHERE id = ?;\nUPDATE bench." + table + " SET note = ? WHERE id = ?;\n" +
		fmt.Sprintf(insert, table) + fmt.Sprintf(insert, expiring(table)) + "COMMIT TRANSACTION -- batch\n"
	s := c.sessions[c.next.Add(1)%uint64(len(c.sessions))]
	var old string
	return s.Query(q, m.read, note, m.update, m.insert, note, m.expiring, note).ScanContext(ctx, &old)
}
