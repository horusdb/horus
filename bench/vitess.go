// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"database/sql"
	"database/sql/driver"
	_ "embed"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/go-sql-driver/mysql"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"vitess.io/vitess/go/vt/proto/binlogdata"
	"vitess.io/vitess/go/vt/proto/query"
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

// memory is without etcd's, which only has where the shards are.
func (v *vitessCluster) memory() (int64, error) { return v.vitess.memory() }

func (v *vitessCluster) disk() (disk, error) { return v.vitess.disk("/vt/vtdataroot") }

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

// create: the binlog has the changes of every table.
func (v *vitessCluster) create(ctx context.Context, table string, _, expires bool) error {
	q := `CREATE TABLE ` + table + ` (id BIGINT PRIMARY KEY, state TEXT, amount INT, note TEXT, exp BIGINT`
	if expires {
		q += `, KEY (exp)` // for purge
	}
	return v.exec(ctx, q+`) ENGINE = ROCKSDB`)
}

func (v *vitessCluster) insert(ctx context.Context, table string, id int64, note string, exp, _ int64) error {
	return v.exec(ctx, `INSERT INTO `+table+` (id, state, amount, note, exp) VALUES (?, ?, ?, ?, ?)`, id, "new", id%1000, note, exp)
}

func (v *vitessCluster) update(ctx context.Context, table string, id int64, note string) error {
	return v.exec(ctx, `UPDATE `+table+` SET note = ? WHERE id = ?`, note, id)
}

func (v *vitessCluster) remove(ctx context.Context, table string, id int64) error {
	return v.exec(ctx, `DELETE FROM `+table+` WHERE id = ?`, id)
}

// transaction commits on one shard after the other, as Vitess does by default
// (transaction_mode MULTI): a failure in between leaves a part of it. TWOPC
// does not, but is refused without replicas.
func (v *vitessCluster) transaction(ctx context.Context, table string, ids []int64, note string) error {
	tx, err := v.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, id := range ids {
		if _, err := tx.ExecContext(ctx, `UPDATE `+table+` SET note = ? WHERE id = ?`, note, id); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (v *vitessCluster) mixedTransaction(ctx context.Context, table string, m mix, note string) error {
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
	const insert = `INSERT INTO %s (id, state, amount, note, exp) VALUES (?, 'new', 1, ?, ?)`
	if _, err := tx.ExecContext(ctx, fmt.Sprintf(insert, table), m.insert, note, 0); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, fmt.Sprintf(insert, mixTable), m.expiring, note, time.Now().Unix()+mixTTL); err != nil {
		return err
	}
	return tx.Commit()
}

func (v *vitessCluster) createExpiring(ctx context.Context, table string) error {
	return v.create(ctx, table, true, true)
}

func (v *vitessCluster) createUnordered(context.Context, string) (bool, error) { return false, nil }

func (v *vitessCluster) read(ctx context.Context, table string, id int64) error {
	var state, note string
	var amount int
	var exp int64
	return v.db.QueryRowContext(ctx, `SELECT state, amount, note, exp FROM `+table+` WHERE id = ?`, id).Scan(&state, &amount, &note, &exp)
}

func (v *vitessCluster) tells(kind) bool { return true }

const (
	purgeInterval = time.Second
	purgeBatch    = 1000
)

// purge does what applications do for want of rows that expire, in each shard.
func (v *vitessCluster) purge(ctx context.Context, table string) error {
	var wg sync.WaitGroup
	errs := make([]error, len(vitessShards))
	for i, shard := range vitessShards {
		wg.Go(func() {
			errs[i] = v.inShard(ctx, shard, func(c *sql.Conn) error {
				for {
					r, err := c.ExecContext(ctx, `DELETE FROM `+table+` WHERE exp <= ? LIMIT `+strconv.Itoa(purgeBatch), time.Now().Unix())
					if err != nil {
						return err
					}
					n, err := r.RowsAffected()
					if err != nil {
						return err
					}
					if n == purgeBatch {
						continue
					}
					if err := sleepUntil(ctx, time.Now().Add(purgeInterval)); err != nil {
						return err
					}
				}
			})
		})
	}
	wg.Wait()
	return errors.Join(errs...)
}

func (v *vitessCluster) stream(ctx context.Context, table string, started func(), pass func(change)) error {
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
	var fields []*query.Field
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
			case binlogdata.VEventType_FIELD:
				fields = e.FieldEvent.Fields
			case binlogdata.VEventType_ROW:
				for _, c := range e.RowEvent.RowChanges {
					out, row := change{kind: updated}, c.After
					switch {
					case c.Before == nil:
						out.kind = inserted
					case c.After == nil:
						if out.kind, row = removed, c.Before; table == expiryTable {
							out.kind = expired
						}
					}
					values, err := decodeRow(fields, row)
					if err != nil {
						return err
					}
					if values["id"] == "" {
						return errors.New("a change without its key")
					}
					out.note = values["note"]
					if out.exp, err = strconv.ParseInt(values["exp"], 10, 64); err != nil {
						return err
					}
					pass(out)
				}
			}
		}
	}
}

func decodeRow(fields []*query.Field, r *query.Row) (map[string]string, error) {
	if len(r.Lengths) != len(fields) {
		return nil, fmt.Errorf("a row of %d values has %d columns", len(r.Lengths), len(fields))
	}
	out := make(map[string]string, len(fields))
	at := int64(0)
	for i, n := range r.Lengths {
		if n < 0 { // null
			continue
		}
		if at+n > int64(len(r.Values)) {
			return nil, errors.New("a row is cut off")
		}
		out[fields[i].Name] = string(r.Values[at : at+n])
		at += n
	}
	return out, nil
}
