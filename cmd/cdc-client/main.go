// Command cdc-client prints the changes of tables (docs/cdc.md) as JSON
// lines: a line per change, one per copied row before them, and one when a
// table is truncated or dropped.
//
//	cdc-client -addrs 10.0.0.1:9142,10.0.0.2:9142 -tables shop.orders,shop.items -position-file shop.pos
//	cdc-client -select "SELECT id, state FROM shop.orders" -select "SELECT * FROM shop.items"
//
// It goes on on another node when its own fails, and, with -position-file,
// after the last change it printed when it is started again.
package main

import (
	"bufio"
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
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/encoding/protojson"

	"github.com/horusdb/horus/changestream"
	"github.com/horusdb/horus/internal/tlsfiles"
	"github.com/horusdb/horus/internal/types"
)

func main() {
	addrs := flag.String("addrs", "127.0.0.1:9142", "Comma-separated change stream addresses of nodes (their -change-stream-addr)")
	tables := flag.String("tables", "", "Comma-separated tables, keyspace.table, with all their columns")
	var selects []string
	flag.Func("select", "A table and its columns, SELECT column, ... FROM keyspace.table; may be given several times", func(s string) error {
		selects = append(selects, s)
		return nil
	})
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
	req := &changestream.StreamRequest{}
	for _, t := range splitList(*tables) {
		req.Tables = append(req.Tables, &changestream.TableRequest{Select: "SELECT * FROM " + t})
	}
	for _, s := range selects {
		req.Tables = append(req.Tables, &changestream.TableRequest{Select: s})
	}
	if len(req.Tables) == 0 || flag.NArg() > 0 {
		flag.Usage()
		os.Exit(2)
	}
	for _, t := range splitList(*restart) {
		i := slices.IndexFunc(req.Tables, func(r *changestream.TableRequest) bool {
			f := strings.Fields(strings.TrimRight(r.Select, "; "))
			return len(f) > 0 && f[len(f)-1] == t
		})
		if i < 0 {
			log.Fatalf("-restart %s: it is not one of the tables", t)
		}
		req.Tables[i].Restart = true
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
	if *from != "" && req.Position == nil {
		at, err := parseTime(*from, time.Now())
		if err != nil {
			log.Fatal(err)
		}
		req.Position = &changestream.Position{Parts: []*changestream.Position_Part{
			{Ranges: []*changestream.Position_Range{{Timestamp: at.UnixMicro()}}}}}
	}
	out := bufio.NewWriter(os.Stdout)
	p := printer{}
	c := &changestream.Consumer{
		Addrs: strings.Split(*addrs, ","), Dial: []grpc.DialOption{grpc.WithTransportCredentials(creds)},
		User: *user, Password: os.Getenv("CDC_PASSWORD"), Request: req,
		Broken: func(addr string, err error) { log.Printf("%s: %v; reconnecting", addr, err) },
		Handle: func(r *changestream.StreamResponse) error {
			for _, t := range r.Tables {
				lines, err := p.lines(t)
				if err != nil {
					return err
				}
				for _, line := range lines {
					out.Write(line)
					out.WriteByte('\n')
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
	if err := protojson.Unmarshal(b, pos); err != nil || len(pos.Parts) == 0 {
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

// printer formats changes, with the columns' types of the tables' last
// schemas.
type printer map[string]*tablePrinter

type tablePrinter struct {
	version uint64
	types   []*types.Type
}

// lines formats what is new of a table.
func (p printer) lines(t *changestream.TableChanges) (out [][]byte, err error) {
	name := t.Keyspace + "." + t.Table
	tp := p[name]
	if tp == nil || tp.version != t.Schema.Version {
		tp = &tablePrinter{}
		if err := tp.schema(t.Schema); err != nil {
			return nil, err
		}
		p[name] = tp
	}
	for _, c := range t.Changes {
		line, err := tp.line(name, t.Schema, c)
		if err != nil {
			return nil, err
		}
		out = append(out, line)
	}
	if t.Event != changestream.Event_NONE {
		line, err := json.Marshal(struct {
			Table string `json:"table"`
			Op    string `json:"op"`
		}{name, strings.ToLower(t.Event.String())})
		if err != nil {
			return nil, err
		}
		out = append(out, line)
	}
	return out, nil
}

func (p *tablePrinter) line(table string, sc *changestream.Schema, c *changestream.Change) ([]byte, error) {
	return json.Marshal(struct {
		Table     string          `json:"table"`
		Op        string          `json:"op"`
		Static    bool            `json:"static,omitempty"`
		Before    json.RawMessage `json:"before"`
		After     json.RawMessage `json:"after"`
		Timestamp int64           `json:"timestamp"`
	}{table, strings.ToLower(c.Operation.String()), c.Static, p.row(sc, c.Before), p.row(sc, c.After), c.Timestamp})
}

func (p *tablePrinter) schema(sc *changestream.Schema) error {
	udts := map[string]*types.Type{}
	resolve := func(name string) (*types.Type, error) {
		if t := udts[name]; t != nil {
			return t, nil
		}
		return nil, fmt.Errorf("unknown type %s", name)
	}
	for _, u := range sc.UserTypes {
		t := &types.Type{Kind: types.UDT, Keyspace: sc.Keyspace, Name: u.Name}
		for _, f := range u.Fields {
			ft, err := types.ParseWith(f.Type, resolve)
			if err != nil {
				return err
			}
			t.Fields, t.Elems = append(t.Fields, f.Name), append(t.Elems, ft)
		}
		udts[u.Name] = t
	}
	p.types, p.version = nil, sc.Version
	for _, c := range sc.Columns {
		t, err := types.ParseWith(c.Type, resolve)
		if err != nil {
			return fmt.Errorf("column %s: %w", c.Name, err)
		}
		p.types = append(p.types, t)
	}
	return nil
}

func (p *tablePrinter) row(sc *changestream.Schema, r *changestream.Row) json.RawMessage {
	if r == nil {
		return json.RawMessage("null")
	}
	var b strings.Builder
	b.WriteByte('{')
	for i, v := range r.Values {
		if i > 0 {
			b.WriteByte(',')
		}
		name, _ := json.Marshal(sc.Columns[v.Column].Name)
		b.Write(name)
		b.WriteByte(':')
		b.WriteString(types.ToJSON(p.types[v.Column], v.Value))
	}
	b.WriteByte('}')
	return json.RawMessage(b.String())
}
