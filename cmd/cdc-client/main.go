// Command cdc-client prints a table's change stream (docs/cdc.md) as JSON
// lines: a line per change, and one per copied row before them.
//
//	cdc-client -addrs 10.0.0.1:9142,10.0.0.2:9142 -table shop.orders -position-file orders.pos
//
// It goes on on another node when its own fails, and, with -position-file,
// after the last change it printed when it is started again.
package main

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/hex"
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

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/pbonard/cassandra-room/changestream"
	"github.com/pbonard/cassandra-room/internal/tlsfiles"
	"github.com/pbonard/cassandra-room/internal/types"
)

func main() {
	addrs := flag.String("addrs", "127.0.0.1:9142", "Comma-separated change stream addresses of nodes (their -change-stream-addr)")
	table := flag.String("table", "", "The table, keyspace.table")
	latest := flag.Bool("latest", false, "Begin with the changes from now on, instead of a copy of the table")
	ranges := flag.String("ranges", "", "Only these tokens: comma-separated first:last, both included (all if empty)")
	positionFile := flag.String("position-file", "", "Keep the position in this file, and go on from it if it exists")
	user := flag.String("user", "", "User name; the password is read from the CDC_PASSWORD environment variable")
	useTLS := flag.Bool("tls", false, "Connect with TLS (implied by the -tls- files)")
	var files tlsfiles.Files
	flag.StringVar(&files.CAFile, "tls-ca", "", "PEM CA the servers' certificates must chain to (the system's if empty)")
	flag.StringVar(&files.CertFile, "tls-cert", "", "PEM certificate to present, for nodes that ask for one (-client-ca)")
	flag.StringVar(&files.KeyFile, "tls-key", "", "Its PEM key")
	flag.Parse()
	ks, tb, ok := strings.Cut(*table, ".")
	if !ok || flag.NArg() > 0 {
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
	req := &changestream.StreamRequest{Keyspace: ks, Table: tb}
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
	out := bufio.NewWriter(os.Stdout)
	p := printer{}
	c := &changestream.Consumer{
		Addrs: strings.Split(*addrs, ","), Dial: []grpc.DialOption{grpc.WithTransportCredentials(creds)},
		User: *user, Password: os.Getenv("CDC_PASSWORD"), Request: req,
		Broken: func(addr string, err error) { log.Printf("%s: %v; reconnecting", addr, err) },
		Handle: func(sc *changestream.Schema, r *changestream.StreamResponse) error {
			for _, ch := range r.Changes {
				line, err := p.line(sc, ch)
				if err != nil {
					return err
				}
				out.Write(line)
				out.WriteByte('\n')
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

// readPosition returns the saved position, nil if there is none.
func readPosition(name string) ([]byte, error) {
	b, err := os.ReadFile(name)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	pos, err := hex.DecodeString(strings.TrimSpace(string(b)))
	if err != nil || len(pos) == 0 {
		return nil, fmt.Errorf("%s does not hold a position", name)
	}
	return pos, nil
}

// savePosition replaces the position file at once, so that a crash leaves
// the old position or the new one.
func savePosition(name string, pos []byte) error {
	f, err := os.CreateTemp(filepath.Dir(name), filepath.Base(name)+".tmp*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name()) // (once renamed: nothing)
	if _, err = f.WriteString(hex.EncodeToString(pos) + "\n"); err == nil {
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

// printer formats changes, with the columns' types of the last schema.
type printer struct {
	version uint64
	types   []*types.Type
}

func (p *printer) line(sc *changestream.Schema, c *changestream.Change) ([]byte, error) {
	if p.types == nil || p.version != sc.Version {
		if err := p.schema(sc); err != nil {
			return nil, err
		}
	}
	op := strings.ToLower(c.Operation.String())
	return json.Marshal(struct {
		Op        string          `json:"op"`
		Static    bool            `json:"static,omitempty"`
		Key       json.RawMessage `json:"key"`
		Before    json.RawMessage `json:"before"`
		After     json.RawMessage `json:"after"`
		Timestamp int64           `json:"timestamp"`
		Position  string          `json:"position"`
	}{op, c.Static, p.row(sc, c.Key), p.row(sc, c.Before), p.row(sc, c.After), c.Timestamp, hex.EncodeToString(c.Position)})
}

func (p *printer) schema(sc *changestream.Schema) error {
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

func (p *printer) row(sc *changestream.Schema, r *changestream.Row) json.RawMessage {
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
