// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"database/sql"
	"database/sql/driver"
	_ "embed"
	"fmt"
	"slices"
	"time"

	"github.com/go-sql-driver/mysql"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"vitess.io/vitess/go/vt/proto/binlogdata"
	"vitess.io/vitess/go/vt/proto/topodata"
	"vitess.io/vitess/go/vt/proto/vtgate"
	"vitess.io/vitess/go/vt/proto/vtgateservice"
)

// vitessCluster is Vitess with three shards (vitess.sh), whose changes are read
// with VStream.
type vitessCluster struct {
	certs  *certs
	image  string
	etcd   container
	vitess container
	db     *sql.DB
}

const (
	etcdImage   = "quay.io/coreos/etcd:v3.5.21"
	etcdAddr    = "127.0.0.1:33590"
	etcdPeer    = "http://127.0.0.1:33591"
	vitessPort  = 33574
	vitessGRPC  = 33575
	vitessMySQL = 33577
)

var vitessShards = [clusterNodes]string{"-55", "55-aa", "aa-"}

//go:embed vitess.sh
var vitessScript string

func (v *vitessCluster) start(ctx context.Context) (err error) {
	if err := v.etcd.run(ctx, etcdImage, "etcd", "--data-dir", "/tmp/etcd", "--listen-client-urls", "http://"+etcdAddr, "--advertise-client-urls", "http://"+etcdAddr,
		"--listen-peer-urls", etcdPeer, "--initial-advertise-peer-urls", etcdPeer, "--initial-cluster", "default="+etcdPeer); err != nil {
		return err
	}
	if err := v.vitess.run(ctx, "-v", v.certs.dir+":/certs:ro", "-e", "ETCD="+etcdAddr, "-e", fmt.Sprintf("PORT=%d", vitessPort), "-e", fmt.Sprintf("GRPC_PORT=%d", vitessGRPC),
		"-e", fmt.Sprintf("MYSQL_PORT=%d", vitessMySQL), "--entrypoint", "bash", v.image, "-c", vitessScript); err != nil {
		return err
	}
	cfg := mysql.NewConfig()
	cfg.User, cfg.Net, cfg.Addr, cfg.DBName = "root", "tcp", fmt.Sprintf("127.0.0.1:%d", vitessMySQL), "bench"
	cfg.TLS = v.certs.client()
	cfg.InterpolateParams = true // one round trip
	cfg.Logger = &mysql.NopLogger{}
	c, err := mysql.NewConnector(cfg)
	if err != nil {
		return err
	}
	v.db = sql.OpenDB(c)
	v.db.SetMaxOpenConns(256)
	v.db.SetMaxIdleConns(256)
	for end := time.Now().Add(2 * time.Minute); ; {
		if err = v.db.PingContext(ctx); err == nil {
			break
		}
		if time.Now().After(end) {
			return fmt.Errorf("%w\n%s", err, v.vitess.logs())
		}
		select {
		case <-v.vitess.exited:
			return fmt.Errorf("the server stopped by itself\n%s", v.vitess.logs())
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-time.After(300 * time.Millisecond):
		}
	}
	// (Nobody would notice if the settings of MySQL stopped having an effect.)
	for _, shard := range vitessShards {
		if err := v.inShard(ctx, shard, func(c *sql.Conn) error {
			var flush, sync int
			if err := c.QueryRowContext(ctx, `SELECT @@global.rocksdb_flush_log_at_trx_commit, @@global.sync_binlog`).Scan(&flush, &sync); err != nil {
				return err
			}
			if flush != 1 || sync != 1 {
				return fmt.Errorf("MySQL does not sync its writes: %d, %d", flush, sync)
			}
			return nil
		}); err != nil {
			return err
		}
	}
	return nil
}

// inShard gives a connection whose statements go to one shard.
func (v *vitessCluster) inShard(ctx context.Context, shard string, do func(*sql.Conn) error) error {
	c, err := v.db.Conn(ctx)
	if err != nil {
		return err
	}
	// (Not to be used for all shards again.)
	defer c.Raw(func(any) error { return driver.ErrBadConn })
	if _, err := c.ExecContext(ctx, "USE `bench:"+shard+"`"); err != nil {
		return err
	}
	return do(c)
}

func (v *vitessCluster) stop() {
	if v.db != nil {
		v.db.Close()
	}
	v.vitess.stop()
	v.etcd.stop()
}

func (v *vitessCluster) exec(ctx context.Context, q string, args ...any) error {
	_, err := v.db.ExecContext(ctx, q, args...)
	return err
}

// create: the binlog has the changes of every table. No rows expire by
// themselves: an application would delete them later.
func (v *vitessCluster) create(ctx context.Context, table string, c capture) (bool, error) {
	if c == unordered {
		return false, nil
	}
	for _, t := range []string{table, expiring(table)} {
		if err := v.exec(ctx, `CREATE TABLE `+t+` (id BIGINT PRIMARY KEY, state TEXT, amount INT, note TEXT, exp BIGINT) ENGINE = ROCKSDB`); err != nil {
			return false, err
		}
	}
	return true, nil
}

const vitessInsert = `INSERT INTO %s (id, state, amount, note, exp) VALUES (?, 'new', 1, ?, ?)`

func (v *vitessCluster) insert(ctx context.Context, table string, id int64, note string) error {
	return v.exec(ctx, fmt.Sprintf(vitessInsert, table), id, note, 0)
}

// transaction commits on one shard after the other, as Vitess does by default
// (transaction_mode MULTI): a failure in between leaves a part of it. TWOPC
// does not, but is refused without replicas.
func (v *vitessCluster) transaction(ctx context.Context, table string, m mix, note string) error {
	tx, err := v.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	var old string
	if err := tx.QueryRowContext(ctx, `SELECT note FROM `+table+` WHERE id = ?`, m.read).Scan(&old); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE `+table+` SET note = ? WHERE id = ?`, note, m.update); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, fmt.Sprintf(vitessInsert, table), m.insert, note, 0); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, fmt.Sprintf(vitessInsert, expiring(table)), m.expiring, note, time.Now().Unix()+rowTTL); err != nil {
		return err
	}
	return tx.Commit()
}

func (v *vitessCluster) tells() bool { return true }

func (v *vitessCluster) stream(ctx context.Context, table string, started func(), pass func(kind)) error {
	conn, err := grpc.NewClient(fmt.Sprintf("127.0.0.1:%d", vitessGRPC), grpc.WithTransportCredentials(credentials.NewTLS(v.certs.client())),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(64<<20)))
	if err != nil {
		return err
	}
	defer conn.Close()
	st, err := vtgateservice.NewVitessClient(conn).VStream(ctx, &vtgate.VStreamRequest{
		TabletType: topodata.TabletType_PRIMARY,
		Vgtid:      &binlogdata.VGtid{ShardGtids: []*binlogdata.ShardGtid{{Keyspace: "bench", Gtid: "current"}}},
		Filter:     &binlogdata.Filter{Rules: []*binlogdata.Rule{{Match: table, Filter: "SELECT * FROM " + table}}},
		Flags:      &vtgate.VStreamFlags{},
	})
	if err != nil {
		return err
	}
	for {
		m, err := st.Recv()
		if err != nil {
			return err
		}
		for _, e := range m.Events {
			switch e.Type {
			case binlogdata.VEventType_VGTID:
				// (Of all shards, until each has begun it is where it was told to.)
				if g := e.Vgtid.ShardGtids; len(g) == len(vitessShards) && !slices.ContainsFunc(g, func(g *binlogdata.ShardGtid) bool { return g.Gtid == "current" }) {
					started()
				}
			case binlogdata.VEventType_ROW:
				for _, c := range e.RowEvent.RowChanges {
					switch {
					case c.Before == nil:
						pass(inserted)
					case c.After == nil:
						return fmt.Errorf("unexpected change: %v", c)
					default:
						pass(updated)
					}
				}
			}
		}
	}
}
