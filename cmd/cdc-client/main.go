// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

// Command cdc-client prints the changes of tables (docs/cdc.md) as JSON
// lines: a line per change, one per copied row before them, and one when a
// table is truncated or dropped.
//
//	cdc-client -addrs 10.0.0.1:9142,10.0.0.2:9142 -tables shop.orders,shop.items -position-file shop.pos
//	cdc-client -select "SELECT id, state FROM shop.orders WHERE state = 'paid'" -select "SELECT * FROM shop.items"
//	cdc-client -match "shop\..*" -transactions
//
// It goes on on another node when its own fails, and, with -position-file,
// after the last change it printed when it is started again.
package main

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/encoding/protojson"

	"github.com/horusdb/horus/changestream"
	"github.com/horusdb/horus/internal/cql"
	"github.com/horusdb/horus/internal/tlsfiles"
)

func main() {
	addrs := flag.String("addrs", "127.0.0.1:9142", "Comma-separated change stream addresses of nodes (their -change-stream-addr)")
	tables := flag.String("tables", "", "Comma-separated tables, keyspace.table, with all their columns")
	var selects []string
	flag.Func("select", "A table, its columns and rows, SELECT column, ... FROM keyspace.table WHERE ...; may be given several times", func(s string) error {
		selects = append(selects, s)
		return nil
	})
	var matches []string
	flag.Func("match", "Every table whose name, keyspace.table, this regular expression matches, also those created later; may be given several times", func(s string) error {
		matches = append(matches, s)
		return nil
	})
	transactions := flag.Bool("transactions", false, "Whole transactions, in the order they were made")
	restart := flag.String("restart", "", "Comma-separated tables, keyspace.table, to begin again whatever the saved position has of them")
	from := flag.String("from", "", "Begin with the changes made since a time, such as 2026-01-31T10:00:00Z, or that long ago, such as 1h30m; not used once the position file exists")
	latest := flag.Bool("latest", false, "Begin with the changes from now on, instead of a copy of the tables")
	ranges := flag.String("ranges", "", "Only these tokens: comma-separated first:last, both included (all if empty)")
	positionFile := flag.String("position-file", "", "Keep the position in this file, and go on from it if it exists")
	user := flag.String("user", "", "User name; the password is read from the CDC_PASSWORD environment variable")
	useTLS := flag.Bool("tls", false, "Connect with TLS (implied by the -tls- files)")
	var files tlsfiles.Files
	flag.StringVar(&files.CAFile, "tls-ca", "", "PEM CA the servers' certificates must chain to (the system's if empty)")
	flag.StringVar(&files.CertFile, "tls-cert", "", "PEM certificate to present, for nodes that ask for one (-client-ca)")
	flag.StringVar(&files.KeyFile, "tls-key", "", "Its PEM key")
	flag.Parse()
	req := &changestream.StreamRequest{Transactions: *transactions}
	for _, t := range splitList(*tables) {
		req.Tables = append(req.Tables, &changestream.TableRequest{Select: "SELECT * FROM " + t})
	}
	for _, s := range selects {
		req.Tables = append(req.Tables, &changestream.TableRequest{Select: s})
	}
	for _, m := range matches {
		req.Tables = append(req.Tables, &changestream.TableRequest{Match: m})
	}
	if len(req.Tables) == 0 || flag.NArg() > 0 {
		flag.Usage()
		os.Exit(2)
	}
	creds := insecure.NewCredentials()
	if *useTLS || files.CAFile != "" || files.CertFile != "" || files.KeyFile != "" {
		conf, err := tlsConfig(&files)
		if err != nil {
			log.Fatal(err)
		}
		creds = credentials.NewTLS(conf)
	}
	if *latest {
		req.Start = changestream.Start_START_LATEST
	}
	var err error
	if req.Ranges, err = parseRanges(*ranges); err != nil {
		log.Fatal(err)
	}
	if *positionFile != "" {
		if req.Position, err = readPosition(*positionFile); err != nil {
			log.Fatal(err)
		}
	}
	for _, t := range splitList(*restart) {
		ks, name, err := tableName(t)
		if err != nil {
			log.Fatalf("-restart %s: %v", t, err)
		}
		if req.Position != nil && !req.Position.Forget(ks, name) && req.Position.MatchEpoch == 0 {
			log.Fatalf("-restart %s: the saved position does not have it", t)
		}
	}
	if *from != "" && req.Position == nil {
		at, err := parseTime(*from, time.Now())
		if err != nil {
			log.Fatal(err)
		}
		req.Position = &changestream.Position{Parts: []*changestream.Position_Part{
			{Ranges: []*changestream.Position_Range{{Timestamp: at.UnixMicro()}}}}}
	}
	out := bufio.NewWriter(os.Stdout)
	c := &changestream.Consumer{
		Addrs: strings.Split(*addrs, ","), Dial: []grpc.DialOption{grpc.WithTransportCredentials(creds)},
		User: *user, Password: os.Getenv("CDC_PASSWORD"), Request: req,
		Broken: func(addr string, err error) { log.Printf("%s: %v; reconnecting", addr, err) },
		Handle: func(r *changestream.StreamResponse) error {
			for _, t := range r.Tables {
				lines, err := lines(t)
				if err != nil {
					return err
				}
				for _, line := range lines {
					out.Write(line)
				}
			}
			// Printed first, then the position: a crash between the two
			// prints changes again, and never skips one.
			if err := out.Flush(); err != nil {
				return err
			}
			if *positionFile != "" {
				return savePosition(*positionFile, r.Position)
			}
			return nil
		},
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := c.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
		log.Fatal(err)
	}
}

// tlsConfig verifies the servers' names and certificates, and presents the
// client's, if it has one, read again when its files change: a stream that
// reconnects after a renewal uses the new one.
func tlsConfig(files *tlsfiles.Files) (*tls.Config, error) {
	cert, pool, err := files.Load()
	if err != nil {
		return nil, err
	}
	conf := &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: pool}
	if cert != nil {
		conf.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			cert, _, err := files.Load()
			return cert, err
		}
	}
	return conf, nil
}

func splitList(s string) []string {
	return strings.FieldsFunc(s, func(r rune) bool { return r == ',' || r == ' ' })
}

// tableName reads keyspace.table as CQL does: in lower case unless quoted.
func tableName(s string) (keyspace, table string, err error) {
	q, err := cql.Parse("SELECT * FROM " + s)
	if err != nil {
		return "", "", err
	}
	sel, ok := q.Statement.(*cql.Select)
	if !ok || sel.Keyspace == "" {
		return "", "", errors.New("not keyspace.table")
	}
	return sel.Keyspace, sel.Table, nil
}

func parseRanges(s string) ([]*changestream.TokenRange, error) {
	var out []*changestream.TokenRange
	if s == "" {
		return nil, nil
	}
	for _, r := range strings.Split(s, ",") {
		a, b, _ := strings.Cut(r, ":")
		first, err1 := strconv.ParseInt(a, 10, 64)
		last, err2 := strconv.ParseInt(b, 10, 64)
		if err1 != nil || err2 != nil {
			return nil, fmt.Errorf("bad token range %q: want first:last", r)
		}
		out = append(out, &changestream.TokenRange{First: first, Last: last})
	}
	return out, nil
}

// parseTime reads a time, or how long before now it was.
func parseTime(s string, now time.Time) (time.Time, error) {
	if d, err := time.ParseDuration(s); err == nil && d >= 0 {
		return now.Add(-d), nil
	}
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		return t, fmt.Errorf("bad time %q: want one such as 2026-01-31T10:00:00Z, or 1h30m", s)
	}
	return t, nil
}

// readPosition returns the saved position, nil if there is none.
func readPosition(name string) (*changestream.Position, error) {
	b, err := os.ReadFile(name)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	pos := &changestream.Position{}
	if err := protojson.Unmarshal(b, pos); err != nil || len(pos.Parts) == 0 && pos.MatchEpoch == 0 {
		return nil, fmt.Errorf("%s does not hold a position", name)
	}
	return pos, nil
}

// savePosition replaces the position file, which has it as JSON, at once, so that a crash leaves
// the old position or the new one.
func savePosition(name string, pos *changestream.Position) error {
	b, err := protojson.Marshal(pos)
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(name), filepath.Base(name)+".tmp*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name()) // (once renamed: nothing)
	if _, err = f.Write(append(b, '\n')); err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	return os.Rename(f.Name(), name)
}

// lines formats what is new of a table.
func lines(t *changestream.TableChanges) (out [][]byte, err error) {
	line := func(v any) {
		var b bytes.Buffer
		e := json.NewEncoder(&b)
		e.SetEscapeHTML(false)
		if err = cmp.Or(err, e.Encode(v)); err == nil {
			out = append(out, b.Bytes())
		}
	}
	name := t.Keyspace + "." + t.Table
	row := func(s string) json.RawMessage { return json.RawMessage(cmp.Or(s, "null")) }
	for _, c := range t.Changes {
		line(struct {
			Table       string          `json:"table"`
			Op          string          `json:"op"`
			Before      json.RawMessage `json:"before"`
			After       json.RawMessage `json:"after"`
			Timestamp   int64           `json:"timestamp"`
			Transaction string          `json:"transaction,omitempty"`
		}{name, strings.ToLower(c.Operation.String()), row(c.Before), row(c.After), c.Timestamp, t.Transaction})
	}
	if t.Event != changestream.Event_NONE {
		line(struct {
			Table string `json:"table"`
			Op    string `json:"op"`
		}{name, strings.ToLower(t.Event.String())})
	}
	return out, err
}
