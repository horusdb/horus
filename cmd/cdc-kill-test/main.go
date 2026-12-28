// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

// Command cdc-kill-test checks change streams (docs/cdc.md) against a real
// cluster that keeps failing: it starts nodes on this machine, writes to
// tables, kills nodes (SIGKILL) and starts them again, truncates a table or
// drops and creates it now and then, and consumes the tables' changes in one
// stream meanwhile, with consumers that crash too and go on from the position
// they saved last.
//
//	go build -o /tmp/horus ./cmd/horus
//	go run ./cmd/cdc-kill-test -server /tmp/horus -duration 1m
//
// It fails if
//   - a write that was acknowledged has no change in the stream,
//   - a change sent again differs from the first time, or has another
//     position,
//   - the changes of a row come out of order, or one says that the row was
//     something else than the last one left (some rows expire),
//   - the consumers' tables, made of the changes, or of a copy and the
//     changes, are not the table in the end,
//   - or some node, asked for all of it again, sends other changes.
package main

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"maps"
	"math/rand/v2"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	gocql "github.com/apache/cassandra-gocql-driver/v2"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/horusdb/horus/changestream"
)

type config struct {
	server   string
	dir      string
	nodes    int
	writers  int
	tables   int
	duration time.Duration
}

func main() {
	var cfg config
	flag.StringVar(&cfg.server, "server", "", "The horus binary")
	flag.StringVar(&cfg.dir, "dir", "", "Directory of the nodes' data and logs, kept afterwards (a temporary one, removed on success, if empty)")
	flag.IntVar(&cfg.nodes, "nodes", 3, "Nodes")
	flag.IntVar(&cfg.writers, "writers", 8, "Concurrent writers")
	flag.IntVar(&cfg.tables, "tables", 4, "Tables")
	flag.DurationVar(&cfg.duration, "duration", time.Minute, "How long to write and kill nodes")
	flag.Parse()
	if cfg.server == "" || cfg.nodes < 3 || cfg.tables < 2 || flag.NArg() > 0 {
		flag.Usage()
		os.Exit(2)
	}
	temp := cfg.dir == ""
	if temp {
		var err error
		if cfg.dir, err = os.MkdirTemp("", "cdc-kill-test"); err != nil {
			log.Fatal(err)
		}
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx, cfg, log.Printf)
	stop()
	if err != nil {
		log.Fatalf("FAILED: %v (the nodes' data and logs are in %s)", err, cfg.dir)
	}
	if temp {
		os.RemoveAll(cfg.dir)
	}
	log.Print("ok")
}

// node is a server process.
type node struct {
	n                 int
	dir               string
	cql, peer, stream string // addresses
	args              []string
	server            string
	cmd               *exec.Cmd
	exited            chan struct{}
	session           *gocql.Session
}

func (n *node) start() error {
	out, err := os.OpenFile(filepath.Join(n.dir, "log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	defer out.Close() // (the process has its own)
	n.cmd = exec.Command(n.server, n.args...)
	n.cmd.Stdout, n.cmd.Stderr = out, out
	if err := n.cmd.Start(); err != nil {
		return err
	}
	n.exited = make(chan struct{})
	go func(cmd *exec.Cmd, exited chan struct{}) {
		_ = cmd.Wait()
		close(exited)
	}(n.cmd, n.exited)
	return nil
}

func (n *node) kill() {
	if n.cmd != nil {
		_ = n.cmd.Process.Kill()
		<-n.exited
	}
}

// connect waits until the node answers, and returns a session with it only.
func (n *node) connect(ctx context.Context) error {
	host, port, _ := net.SplitHostPort(n.cql)
	c := gocql.NewCluster(host)
	fmt.Sscan(port, &c.Port)
	c.ProtoVersion = 5
	// The nodes share an address, which the driver tells hosts apart by: it
	// is told of none but this one.
	c.DisableInitialHostLookup = true
	c.Events.DisableTopologyEvents, c.Events.DisableNodeStatusEvents = true, true
	c.Consistency = gocql.Quorum
	c.Timeout, c.ConnectTimeout = 5*time.Second, 2*time.Second
	c.ReconnectInterval = 200 * time.Millisecond
	c.ReconnectionPolicy = &gocql.ConstantReconnectionPolicy{MaxRetries: 1 << 20, Interval: 200 * time.Millisecond}
	c.Logger = gocql.NewLogger(gocql.LogLevelNone)
	deadline := time.Now().Add(60 * time.Second)
	for {
		s, err := c.CreateSession()
		if err == nil {
			n.session = s
			return nil
		}
		select {
		case <-n.exited:
			return fmt.Errorf("node %d stopped by itself: see its log", n.n)
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("node %d: %w", n.n, err)
		}
	}
}

// freePorts returns n ports nothing listens at.
func freePorts(n int) ([]string, error) {
	var out []string
	for range n {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			return nil, err
		}
		defer l.Close() // once all are chosen
		out = append(out, l.Addr().String())
	}
	return out, nil
}

func run(ctx context.Context, cfg config, logf func(string, ...any)) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	ports, err := freePorts(3 * cfg.nodes)
	if err != nil {
		return err
	}
	var nodes []*node
	var streams []string
	defer func() {
		for _, n := range nodes {
			n.kill()
		}
	}()
	for i := range cfg.nodes {
		n := &node{n: i, server: cfg.server, dir: filepath.Join(cfg.dir, fmt.Sprintf("node%d", i)),
			cql: ports[3*i], peer: ports[3*i+1], stream: ports[3*i+2]}
		n.args = []string{"-addr", n.cql, "-listen-address", n.peer, "-seeds", ports[1], "-change-stream-addr", n.stream,
			"-data-dir", filepath.Join(n.dir, "data")}
		if err := os.MkdirAll(n.dir, 0o755); err != nil {
			return err
		}
		if err := n.start(); err != nil {
			return err
		}
		nodes, streams = append(nodes, n), append(streams, n.stream)
		if err := n.connect(ctx); err != nil {
			return err
		}
	}
	defer func() {
		for _, n := range nodes { // (made again as they are killed)
			n.session.Close()
		}
	}()
	first := nodes[0].session
	schema := []string{`CREATE KEYSPACE cdc WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}`}
	for i := range cfg.tables {
		schema = append(schema, createTable(i))
	}
	for _, q := range schema {
		if err := first.Query(q).Exec(); err != nil {
			return fmt.Errorf("%s: %w", q, err)
		}
	}
	w := &writers{nodes: nodes, tables: cfg.tables, stop: make(chan struct{})}
	// Rows from before the streams, for the copy.
	for i := range 2000 {
		if err := first.Query(fmt.Sprintf(`INSERT INTO cdc.t%d (p, c, v) VALUES (?, ?, ?)`, i%cfg.tables), 1000+i%100, i, w.value()).Exec(); err != nil {
			return fmt.Errorf("the first rows: %w", err)
		}
	}
	logf("%d nodes started", cfg.nodes)

	// Two consumers: one of the changes from now on, which must get each of
	// them, and one that copies the tables while they change, found by their
	// names, and gets whole transactions.
	changes := newFollower("changes", cfg.tables, streams, changestream.Start_START_LATEST)
	copies := newFollower("copy", cfg.tables, streams, changestream.Start_START_COPY)
	copies.tables, copies.transactions = []*changestream.TableRequest{{Match: `cdc\.t\d+`}}, true
	var wg sync.WaitGroup
	defer wg.Wait()
	defer cancel()
	for _, f := range []*follower{changes, copies} {
		wg.Go(func() { f.run(ctx) })
	}
	select {
	case <-changes.started:
	case <-time.After(30 * time.Second):
		return errors.New("the stream did not start")
	case <-ctx.Done():
		return ctx.Err()
	}
	w.start(cfg.writers)
	halted := false
	defer func() {
		if !halted {
			w.halt()
		}
	}()

	kills := 0
	for end := time.Now().Add(cfg.duration); time.Now().Before(end); kills++ {
		if err := sleep(ctx, time.Second); err != nil {
			return err
		}
		n := nodes[rand.IntN(len(nodes))]
		n.kill()
		logf("killed node %d; %s; %s", n.n, changes, copies)
		if err := sleep(ctx, time.Duration(500+rand.IntN(2500))*time.Millisecond); err != nil {
			return err
		}
		if err := n.start(); err != nil {
			return err
		}
		n.session.Close()
		if err := n.connect(ctx); err != nil {
			return err
		}
		// The last table starts over, in turn by TRUNCATE and by DROP.
		if kills%3 == 1 {
			again := []string{fmt.Sprintf(`TRUNCATE cdc.t%d`, cfg.tables-1)}
			if kills%2 == 0 {
				again = []string{fmt.Sprintf(`DROP TABLE IF EXISTS cdc.t%d`, cfg.tables-1), createTable(cfg.tables - 1)}
			}
			for _, q := range again {
				if err := retry(ctx, n.session, q); err != nil {
					return err
				}
			}
			logf("%s", again[0])
		}
		for _, f := range []*follower{changes, copies} {
			if err := f.problem(); err != nil {
				return err
			}
		}
	}
	halted = true
	acked := w.halt()
	logf("%d kills, %d writes acknowledged, %d failed", kills, len(acked), w.failed)

	// What is still to expire does first.
	if err := sleep(ctx, (maxTTL+1)*time.Second); err != nil {
		return err
	}
	want := map[row]int64{}
	for i := range cfg.tables {
		// (The nodes may not be back in full yet.)
		for deadline := time.Now().Add(30 * time.Second); ; sleep(ctx, 200*time.Millisecond) {
			rows := map[row]int64{} // of this try: a row may be deleted before the next
			iter := nodes[0].session.Query(fmt.Sprintf(`SELECT p, c, v FROM cdc.t%d`, i)).Iter()
			r := row{table: i}
			var v int64
			for iter.Scan(&r.p, &r.c, &v) {
				rows[r] = v
			}
			err := iter.Close()
			if err == nil {
				maps.Copy(want, rows)
				break
			}
			if ctx.Err() != nil || time.Now().After(deadline) {
				return err
			}
		}
	}
	// The consumer of the changes does not know the rows from before.
	wantChanges := maps.Clone(want)
	maps.DeleteFunc(wantChanges, func(r row, _ int64) bool { return r.p >= 1000 })
	if err := changes.wait(ctx, wantChanges); err != nil {
		return err
	}
	if err := copies.wait(ctx, want); err != nil {
		return err
	}
	if missing := changes.missing(acked); len(missing) > 0 {
		return fmt.Errorf("%d of %d acknowledged writes have no change, such as %v", len(missing), len(acked), missing[:min(len(missing), 5)])
	}
	if changes.events == 0 && kills > 1 {
		return errors.New("the stream had no TRUNCATED or DROPPED")
	}
	if changes.repeats == 0 || changes.restarts == 0 {
		return errors.New("nothing was sent again: run it for longer")
	}
	// Every node has every change at its position: all of it again, from
	// each of them.
	for _, n := range nodes {
		again := newFollower("again", cfg.tables, []string{n.stream}, changestream.Start_START_LATEST)
		again.position, again.steady = changes.begin, true
		actx, stop := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() { defer close(done); again.run(actx) }()
		err := again.waitFor(ctx, func() bool { return len(again.seen) >= len(changes.seen) })
		stop()
		<-done
		if err != nil {
			var lacks []string
			for pos, text := range changes.seen {
				if _, ok := again.seen[pos]; !ok {
					lacks = append(lacks, text)
				}
			}
			slices.Sort(lacks)
			return fmt.Errorf("node %d, all changes again: %w: %d missing of %d, such as %s", n.n, err, len(lacks), len(changes.seen), strings.Join(lacks[:min(len(lacks), 20)], "; "))
		}
		if !maps.Equal(again.seen, changes.seen) {
			return fmt.Errorf("node %d sent other changes than those received first", n.n)
		}
	}
	logf("every change received, the same from every node; %s; %s", changes, copies)
	return nil
}

func sleep(ctx context.Context, d time.Duration) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(d):
		return nil
	}
}

// maxTTL is how long the rows written to expire live, at most.
const maxTTL = 5 // seconds

func createTable(i int) string {
	return fmt.Sprintf(`CREATE TABLE IF NOT EXISTS cdc.t%d (p int, c int, v bigint, PRIMARY KEY (p, c)) WITH transactional_mode = 'full' AND cdc = 'order'`, i)
}

// retry runs a definition statement until it is done: a node may be too new
// among the others for the first try.
func retry(ctx context.Context, s *gocql.Session, q string) error {
	for deadline := time.Now().Add(30 * time.Second); ; {
		err := s.Query(q).Exec()
		if err == nil {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("%s: %w", q, err)
		}
		if err := sleep(ctx, 200*time.Millisecond); err != nil {
			return err
		}
	}
}

type row struct {
	table int
	p, c  int32
}

// write is an acknowledged write.
type write struct {
	row
	v int64
}

// writers write rows of random keys, each value once.
type writers struct {
	nodes  []*node
	tables int
	stop   chan struct{}
	wg     sync.WaitGroup

	mu     sync.Mutex
	last   int64
	acked  []write
	failed int
}

func (w *writers) value() int64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.last++
	return w.last
}

func (w *writers) start(n int) {
	// (The nodes' sessions change as they are killed: the writers have
	// their own, which reconnect.)
	for i := range n {
		w.wg.Go(func() {
			nd := &node{n: i, cql: w.nodes[i%len(w.nodes)].cql, exited: make(chan struct{})}
			if err := nd.connect(context.Background()); err != nil {
				return
			}
			defer nd.session.Close()
			for {
				select {
				case <-w.stop:
					return
				default:
				}
				wr := write{row{rand.IntN(w.tables), rand.Int32N(100), rand.Int32N(5)}, w.value()}
				var err error
				insert := false
				switch rand.IntN(14) {
				case 10, 11:
					insert = true
					err = nd.session.Query(fmt.Sprintf(`INSERT INTO cdc.t%d (p, c, v) VALUES (?, ?, ?) USING TTL ?`, wr.table), wr.p, wr.c, wr.v, 1+rand.IntN(maxTTL)).Exec()
				case 12:
					insert = true
					err = nd.session.Query(fmt.Sprintf(`UPDATE cdc.t%d USING TTL ? SET v = ? WHERE p = ? AND c = ?`, wr.table), 1+rand.IntN(maxTTL), wr.v, wr.p, wr.c).Exec()
				case 13:
					insert = true
					err = nd.session.Query(fmt.Sprintf(`UPDATE cdc.t%d SET v = ? WHERE p = ? AND c = ?`, wr.table), wr.v, wr.p, wr.c).Exec()
				case 0:
					err = nd.session.Query(fmt.Sprintf(`DELETE FROM cdc.t%d WHERE p = ? AND c = ?`, wr.table), wr.p, wr.c).Exec()
				case 1:
					err = nd.session.Query(fmt.Sprintf(`DELETE FROM cdc.t%d WHERE p = ?`, wr.table), wr.p).Exec()
				default:
					insert = true
					err = nd.session.Query(fmt.Sprintf(`INSERT INTO cdc.t%d (p, c, v) VALUES (?, ?, ?)`, wr.table), wr.p, wr.c, wr.v).Exec()
				}
				w.mu.Lock()
				switch {
				case err != nil:
					w.failed++
				case insert:
					w.acked = append(w.acked, wr)
				}
				w.mu.Unlock()
				if err != nil {
					time.Sleep(20 * time.Millisecond)
				}
			}
		})
	}
}

// halt stops the writers and returns the inserts that were acknowledged.
func (w *writers) halt() []write {
	close(w.stop)
	w.wg.Wait()
	return w.acked
}

// follower keeps a table made of a stream, as an application would, and
// checks the stream as it goes. It crashes every so often: it goes on from
// a position it saved a while before.
type follower struct {
	name   string
	tables []*changestream.TableRequest
	addrs  []string
	start  changestream.Start
	steady bool // never crashes
	// transactions: whole ones, in order; order is the last one's epoch
	// and time.
	transactions bool
	order        [2]int64
	started      chan struct{}
	once         sync.Once

	mu       sync.Mutex
	position *changestream.Position // saved
	begin    *changestream.Position // the first one
	rows     map[row]int64
	at       map[row]int64     // the timestamp of the rows' last change or copy
	last     map[row]int64     // the timestamp of the rows' last change
	seen     map[string]string // the changes, by row and timestamp
	before   map[string]string // what seen had when their table was first truncated or dropped
	values   map[write]bool    // every state of a row received
	copied   bool
	repeats  int
	restarts int
	breaks   int
	copies   int
	events   int // tables truncated or dropped
	err      error
}

func newFollower(name string, tables int, addrs []string, start changestream.Start) *follower {
	var selects []*changestream.TableRequest
	for i := range tables {
		selects = append(selects, &changestream.TableRequest{Select: fmt.Sprintf("SELECT * FROM cdc.t%d", i)})
	}
	return &follower{name: name, tables: selects, addrs: addrs, start: start, started: make(chan struct{}), rows: map[row]int64{}, at: map[row]int64{},
		last: map[row]int64{}, seen: map[string]string{}, before: map[string]string{}, values: map[write]bool{}}
}

func (f *follower) String() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return fmt.Sprintf("%s: %d changes, %d copied, %d again, %d tables truncated or dropped (%d consumer crashes, %d broken streams)", f.name, len(f.seen), f.copies, f.repeats, f.events, f.restarts, f.breaks)
}

func (f *follower) problem() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return fmt.Errorf("%s: %w", f.name, f.err)
	}
	return nil
}

var errCrash = errors.New("consumer crashed")

func (f *follower) run(ctx context.Context) {
	for ctx.Err() == nil {
		crash := time.Now().Add(time.Duration(500+rand.IntN(3000)) * time.Millisecond)
		save := time.Now()
		f.order = [2]int64{}
		c := &changestream.Consumer{
			Addrs: f.addrs, Dial: []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())},
			Request: &changestream.StreamRequest{Tables: f.tables, Start: f.start, Position: f.position, Transactions: f.transactions},
			Broken: func(string, error) {
				f.mu.Lock()
				f.breaks++
				f.order = [2]int64{}
				f.mu.Unlock()
			},
			Handle: func(r *changestream.StreamResponse) error {
				f.mu.Lock()
				defer f.mu.Unlock()
				if err := f.handle(r); err != nil {
					return err
				}
				if f.begin == nil {
					f.begin = r.Position
				}
				f.once.Do(func() { close(f.started) })
				// Saved now and then: what came since comes again after a
				// crash.
				if now := time.Now(); f.position == nil || now.After(save) {
					f.position, save = r.Position, now.Add(300*time.Millisecond)
				}
				if !f.steady && time.Now().After(crash) {
					f.restarts++
					return errCrash
				}
				return nil
			},
		}
		if err := c.Run(ctx); err != nil && !errors.Is(err, errCrash) && ctx.Err() == nil {
			f.mu.Lock()
			f.err = err
			f.mu.Unlock()
			return
		}
	}
}

// decode returns a row's key and value (columns p, c, v).
func decode(r string) (k row, v int64, err error) {
	if r == "" {
		return k, 0, nil
	}
	var x struct {
		P, C int32
		V    int64
	}
	err = json.Unmarshal([]byte(r), &x)
	return row{p: x.P, c: x.C}, x.V, err
}

func (f *follower) handle(r *changestream.StreamResponse) error {
	for _, t := range r.Tables {
		var table int
		if _, err := fmt.Sscanf(t.Table, "t%d", &table); err != nil {
			return err
		}
		if (t.Transaction != "") != (f.transactions && len(t.Changes) > 0 && t.Changes[0].Operation != changestream.Operation_COPY) {
			return fmt.Errorf("changes of %s are of transaction %q", t.Table, t.Transaction)
		}
		if t.Transaction != "" {
			var at [2]int64
			if _, err := fmt.Sscanf(t.Transaction, "%d-%d-", &at[1], &at[0]); err != nil {
				return err
			}
			if slices.Compare(at[:], f.order[:]) < 0 {
				return fmt.Errorf("transaction %s came after that of %v", t.Transaction, f.order)
			}
			f.order = at
		}
		if err := f.changes(table, t.Changes); err != nil {
			return err
		}
		switch t.Event {
		case changestream.Event_TRUNCATED, changestream.Event_DROPPED:
			f.events++
			// (The timestamps begin anew too: docs/cdc.md.)
			for _, m := range []map[row]int64{f.rows, f.at, f.last} {
				maps.DeleteFunc(m, func(k row, _ int64) bool { return k.table == table })
			}
			for id, text := range f.seen {
				if _, ok := f.before[id]; !ok && strings.HasPrefix(id, fmt.Sprintf("{%d ", table)) {
					f.before[id] = text
				}
			}
		}
	}
	f.copied = !r.Position.Copying()
	return nil
}

func (f *follower) changes(table int, changes []*changestream.Change) error {
	for _, c := range changes {
		k, prior, err := decode(c.Before)
		of, after, err2 := decode(c.After)
		if err := cmp.Or(err, err2); err != nil {
			return err
		}
		if c.After != "" {
			k = of
		}
		k.table = table
		if c.After != "" {
			f.values[write{k, after}] = true
		}
		if c.Operation == changestream.Operation_COPY {
			f.copies++
		} else {
			id, text := fmt.Sprintf("%v at %d", k, c.Timestamp), fmt.Sprintf("%s of %v: %d -> %d at %d", c.Operation, k, prior, after, c.Timestamp)
			old, ok := f.seen[id]
			before, truncated := f.before[id]
			if ok && (old == text || !truncated || old != before) {
				f.repeats++
				if old != text && !(truncated && text == before) {
					return fmt.Errorf("the change of %s was %q and is now %q", id, old, text)
				}
			} else {
				// (New, or the first at a timestamp that the row had before
				// its table was truncated.)
				f.seen[id] = text
				if last, ok := f.last[k]; ok && c.Timestamp <= last {
					return fmt.Errorf("%s: timestamp %d came after %d", text, c.Timestamp, last)
				}
				f.last[k] = c.Timestamp
				// What a change says the row was is what the last one left, also
				// of one that expired. (A copy may be ahead of the changes.)
				if f.start == changestream.Start_START_LATEST && k.p < 1000 && prior != 0 && prior != f.rows[k] {
					return fmt.Errorf("%s: the row was %d", text, f.rows[k])
				}
			}
		}
		// A change received before, or in the row as copied.
		if c.Timestamp < f.at[k] {
			continue
		}
		f.at[k] = c.Timestamp
		if c.After == "" {
			delete(f.rows, k)
		} else {
			f.rows[k] = after
		}
	}
	return nil
}

// waitFor waits until done, called with the follower locked.
func (f *follower) waitFor(ctx context.Context, done func() bool) error {
	deadline := time.Now().Add(60 * time.Second)
	for {
		if err := f.problem(); err != nil {
			return err
		}
		f.mu.Lock()
		ok := done()
		f.mu.Unlock()
		if ok {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("the stream did not catch up (%s)", f)
		}
		if err := sleep(ctx, 50*time.Millisecond); err != nil {
			return err
		}
	}
}

// wait waits until the follower's table is want.
func (f *follower) wait(ctx context.Context, want map[row]int64) error {
	err := f.waitFor(ctx, func() bool { return f.copied && maps.Equal(f.rows, want) })
	if err == nil || ctx.Err() != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	var diff []string
	for k, v := range want {
		if got, ok := f.rows[k]; got != v || !ok {
			diff = append(diff, fmt.Sprintf("%v is %d, the stream has %d", k, v, got))
		}
	}
	for k, v := range f.rows {
		if _, ok := want[k]; !ok {
			diff = append(diff, fmt.Sprintf("%v is not there, the stream has %d", k, v))
		}
	}
	return fmt.Errorf("%w: %d rows differ: %s", err, len(diff), strings.Join(diff[:min(len(diff), 5)], "; "))
}

func (f *follower) missing(acked []write) (out []write) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, w := range acked {
		if !f.values[w] {
			out = append(out, w)
		}
	}
	return out
}
