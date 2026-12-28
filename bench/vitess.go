// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/go-sql-driver/mysql"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"vitess.io/vitess/go/vt/proto/binlogdata"
	"vitess.io/vitess/go/vt/proto/query"
	"vitess.io/vitess/go/vt/proto/topodata"
	"vitess.io/vitess/go/vt/proto/vtgate"
	"vitess.io/vitess/go/vt/proto/vtgateservice"
)

// vitessServer is Vitess with one shard, of one MySQL, whose changes are read
// with VStream.
type vitessServer struct {
	container
	image string
	db    *sql.DB
}

const vitessPort = 33574 // the next is gRPC's, and the one two after that MySQL's

func (v *vitessServer) start(ctx context.Context) (err error) {
	// The image is for tests: its MySQL does not sync what it writes, and has
	// next to no memory. These are settings for production.
	const setup = `cat >> /vt/config/mycnf/test-suite.cnf <<END
innodb_flush_log_at_trx_commit = 1
sync_binlog = 1
innodb_doublewrite = 1
innodb_buffer_pool_size = 2G
innodb_log_buffer_size = 16M
innodb_redo_log_capacity = 1G
END
exec /vt/run.sh 8.4.6-Vitess`
	if err := v.run(ctx, "-e", fmt.Sprintf("PORT=%d", vitessPort), "-e", "KEYSPACES=bench", "-e", "NUM_SHARDS=1",
		"--entrypoint", "bash", v.image, "-c", setup); err != nil {
		return err
	}
	cfg := mysql.NewConfig()
	cfg.User, cfg.Net, cfg.Addr, cfg.DBName = "root", "tcp", fmt.Sprintf("127.0.0.1:%d", vitessPort+3), "bench"
	cfg.InterpolateParams = true // one round trip
	cfg.Logger = &mysql.NopLogger{}
	c, err := mysql.NewConnector(cfg)
	if err != nil {
		return err
	}
	v.db = sql.OpenDB(c)
	v.db.SetMaxOpenConns(256)
	v.db.SetMaxIdleConns(256)
	// (Nobody would notice if the settings above stopped having an effect.)
	var flush, sync int
	for end := time.Now().Add(2 * time.Minute); ; {
		if err = v.db.QueryRowContext(ctx, `SELECT @@global.innodb_flush_log_at_trx_commit, @@global.sync_binlog`).Scan(&flush, &sync); err == nil {
			break
		}
		if time.Now().After(end) {
			return fmt.Errorf("%w\n%s", err, v.logs())
		}
		select {
		case <-v.exited:
			return fmt.Errorf("the server stopped by itself\n%s", v.logs())
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-time.After(300 * time.Millisecond):
		}
	}
	if flush != 1 || sync != 1 {
		return fmt.Errorf("MySQL does not sync its writes: %d, %d", flush, sync)
	}
	return nil
}

func (v *vitessServer) stop() {
	if v.db != nil {
		v.db.Close()
	}
	v.container.stop()
}

func (v *vitessServer) exec(ctx context.Context, q string, args ...any) error {
	_, err := v.db.ExecContext(ctx, q, args...)
	return err
}

// create: the binlog has the changes of every table.
func (v *vitessServer) create(ctx context.Context, table string, _, expires bool) error {
	q := `CREATE TABLE ` + table + ` (id BIGINT PRIMARY KEY, state TEXT, amount INT, note TEXT, exp BIGINT`
	if expires {
		q += `, KEY (exp)` // for purge
	}
	return v.exec(ctx, q+`)`)
}

func (v *vitessServer) insert(ctx context.Context, table string, id int64, note string, exp, _ int64) error {
	return v.exec(ctx, `INSERT INTO `+table+` (id, state, amount, note, exp) VALUES (?, ?, ?, ?, ?)`, id, "new", id%1000, note, exp)
}

func (v *vitessServer) update(ctx context.Context, table string, id int64, note string) error {
	return v.exec(ctx, `UPDATE `+table+` SET note = ? WHERE id = ?`, note, id)
}

func (v *vitessServer) remove(ctx context.Context, table string, id int64) error {
	return v.exec(ctx, `DELETE FROM `+table+` WHERE id = ?`, id)
}

func (v *vitessServer) tells(kind) bool { return true }

const (
	purgeInterval = time.Second
	purgeBatch    = 1000
)

// purge does what applications do for want of rows that expire.
func (v *vitessServer) purge(ctx context.Context, table string) error {
	for {
		r, err := v.db.ExecContext(ctx, `DELETE FROM `+table+` WHERE exp <= ? LIMIT `+strconv.Itoa(purgeBatch), time.Now().Unix())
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
}

func (v *vitessServer) stream(ctx context.Context, table string, started func(), pass func(change)) error {
	conn, err := grpc.NewClient(fmt.Sprintf("127.0.0.1:%d", vitessPort+1), grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(64<<20)))
	if err != nil {
		return err
	}
	defer conn.Close()
	st, err := vtgateservice.NewVitessClient(conn).VStream(ctx, &vtgate.VStreamRequest{
		TabletType: topodata.TabletType_PRIMARY,
		Vgtid:      &binlogdata.VGtid{ShardGtids: []*binlogdata.ShardGtid{{Keyspace: "bench", Shard: "0", Gtid: "current"}}},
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
		started()
		for _, e := range m.Events {
			switch e.Type {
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
