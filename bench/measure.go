// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type config struct {
	writers     int
	warm, phase time.Duration
	rate        int
	steady      time.Duration
	expire      int
	load        int
}

// system is a database being measured. Its tables have a bigint primary key
// id, the columns state and note (text), amount (int) and exp (bigint: when
// the row expires, in seconds).
type system interface {
	start(ctx context.Context) error
	stop()
	// create makes a table, whose changes are captured if cdc. Rows of one
	// that expires are inserted with a time to live.
	create(ctx context.Context, table string, cdc, expires bool) error
	// createUnordered makes a table whose changes are captured without an order
	// that replicas agree on, or returns false if the system has none.
	createUnordered(ctx context.Context, table string) (bool, error)
	// insert writes a row, which expires after ttl seconds unless 0.
	insert(ctx context.Context, table string, id int64, note string, exp, ttl int64) error
	update(ctx context.Context, table string, id int64, note string) error
	remove(ctx context.Context, table string, id int64) error
	// transaction updates rows, whose ids ascend, in one transaction.
	transaction(ctx context.Context, table string, ids []int64, note string) error
	// createExpiring makes a table with changes captured, whose rows all expire
	// mixTTL seconds after they are written.
	createExpiring(ctx context.Context, table string) error
	// mixedTransaction does what m says in one transaction.
	mixedTransaction(ctx context.Context, table string, m mix, note string) error
	// read selects a row by its key, and fails if there is none.
	read(ctx context.Context, table string, id int64) error
	// stream passes on a table's changes from now on, until the context ends.
	// It calls started once it gets them.
	stream(ctx context.Context, table string, started func(), change func(change)) error
	// tells reports which changes the stream has.
	tells(k kind) bool
	// purge deletes a table's expired rows until the context ends, if the
	// system does not by itself.
	purge(ctx context.Context, table string) error
	// memory is what all its processes have allocated now.
	memory() (int64, error)
	disk() (disk, error)
}

// mix is a transaction of different statements, by the ids of their rows: it
// reads one, and fails if there is none, updates one, inserts one, and inserts
// one in mixTable, where it expires, long after the benchmark. (Cassandra allows
// no USING TTL in a transaction, only a table's default.)
type mix struct{ read, update, insert, expiring int64 }

const (
	// mixTTL is after how many seconds a mix's row expires.
	mixTTL = 3600
	// mixIDs is above all other ids.
	mixIDs = 1 << 40
)

// someMix is the i-th mix on a table with rows.
func someMix(rows, i int64) mix {
	m := mix{read: rand.Int64N(rows), update: rand.Int64N(rows - 1), insert: mixIDs + 2*i, expiring: mixIDs + 2*i + 1}
	if m.update >= m.read {
		m.update++ // another row
	}
	return m
}

type kind int

const (
	inserted kind = iota
	updated
	removed
	expired // (a deletion that nobody asked for)
	kinds
)

func (k kind) String() string { return [...]string{"INSERT", "UPDATE", "DELETE", "expiry"}[k] }

// change is one that a consumer got.
type change struct {
	kind kind
	note string // of the row after it; before it, if it was deleted
	exp  int64  // of a deleted row
}

// A note has when it was written, so that who gets it knows how late it is: "@",
// the time in hexadecimal digits, ".", and padding.
const noteSize = 200

var padding = strings.Repeat("The quick brown fox jumps over the lazy dog. ", 8)

func note(at time.Time) string {
	s := fmt.Sprintf("@%016x.", at.UnixMicro())
	return s + padding[:noteSize-len(s)]
}

const markSize = 18 // up to the "."

func noteTime(s string) (time.Time, bool) {
	if len(s) < markSize || s[0] != '@' || s[markSize-1] != '.' {
		return time.Time{}, false
	}
	at, err := strconv.ParseInt(s[1:markSize-1], 16, 64)
	return time.UnixMicro(at), err == nil
}

// result is what was measured. (NaN is not used: a missing key is "not
// measured".)
type result map[string]float64

// follower counts the changes that a stream sends, and how late they are.
type follower struct {
	got    [kinds]atomic.Int64
	mu     sync.Mutex
	timing bool // keep lateness
	late   []time.Duration
	last   time.Time
}

func (f *follower) change(c change) {
	now := time.Now()
	f.mu.Lock()
	defer f.mu.Unlock()
	f.last = now
	if f.timing {
		if c.kind == expired {
			f.late = append(f.late, now.Sub(time.Unix(c.exp, 0)))
		} else if at, ok := noteTime(c.note); ok && c.kind != removed {
			f.late = append(f.late, now.Sub(at))
		}
	}
	f.got[c.kind].Add(1)
}

func (f *follower) time(on bool) []time.Duration {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.timing = on
	out := f.late
	f.late = nil
	return out
}

func (f *follower) lastAt() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.last
}

// follow starts a follower of a table. Its stream's failure cancels the
// measurement.
func follow(ctx context.Context, fail context.CancelCauseFunc, wg *sync.WaitGroup, s system, table string) (*follower, error) {
	f := &follower{}
	started := make(chan struct{})
	wg.Go(func() {
		err := s.stream(ctx, table, sync.OnceFunc(func() { close(started) }), f.change)
		if ctx.Err() == nil {
			fail(fmt.Errorf("the stream of %s ended: %w", table, err))
		}
	})
	select {
	case <-started:
		return f, nil
	case <-ctx.Done():
		return nil, context.Cause(ctx)
	case <-time.After(30 * time.Second):
		return nil, fmt.Errorf("the stream of %s did not start", table)
	}
}

// waitFor waits until done, at most a while.
func waitFor(ctx context.Context, atMost time.Duration, done func() bool) (bool, error) {
	for end := time.Now().Add(atMost); !done(); {
		if time.Now().After(end) {
			return false, nil
		}
		select {
		case <-ctx.Done():
			return false, context.Cause(ctx)
		case <-time.After(5 * time.Millisecond):
		}
	}
	return true, nil
}

// flood makes writes with all writers for a while, or until there are none
// left (write returns false), and returns how many a second there were.
func flood(ctx context.Context, cfg config, d time.Duration, write func(i int64) (bool, error)) (n int64, rate float64, err error) {
	var next, made atomic.Int64
	var wg sync.WaitGroup
	errs := make(chan error, cfg.writers)
	start := time.Now()
	for range cfg.writers {
		wg.Go(func() {
			for time.Since(start) < d && ctx.Err() == nil && len(errs) == 0 {
				more, err := write(next.Add(1) - 1)
				if err != nil {
					errs <- err
					return
				}
				if !more {
					return
				}
				made.Add(1)
			}
		})
	}
	wg.Wait()
	took := time.Since(start)
	select {
	case err := <-errs:
		return 0, 0, err
	default:
	}
	if ctx.Err() != nil {
		return 0, 0, context.Cause(ctx)
	}
	return made.Load(), float64(made.Load()) / took.Seconds(), nil
}

// timed is the i-th statement made at a steady rate.
type timed struct {
	i    int64
	at   time.Time // when it was due
	took time.Duration
}

// steadily runs statements at a rate until running ends, and waits for those
// under way, unless ctx ends. One that is slow does not delay the next ones, and
// its time counts from when it was due.
func steadily(ctx, running context.Context, rate int, write func(ctx context.Context, i int64) error) ([]timed, error) {
	var (
		mu   sync.Mutex
		out  []timed
		errs []error
		wg   sync.WaitGroup
	)
	start := time.Now()
	for i := int64(0); ; i++ {
		due := start.Add(time.Duration(i) * time.Second / time.Duration(rate))
		select {
		case <-running.Done():
			wg.Wait()
			return out, errors.Join(errs...)
		case <-time.After(time.Until(due)):
		}
		wg.Go(func() {
			err := write(ctx, i)
			took := time.Since(due)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				if len(errs) < 3 {
					errs = append(errs, err)
				}
				return
			}
			out = append(out, timed{i, due, took})
		})
	}
}

// percentile of durations, in milliseconds.
func percentile(d []time.Duration, p float64) float64 {
	if len(d) == 0 {
		return 0
	}
	d = slices.Sorted(slices.Values(d))
	return float64(d[min(len(d)-1, int(float64(len(d))*p))]) / float64(time.Millisecond)
}

const (
	warmTable      = "warm"
	warmPlainTable = "warm_plain"
	plainTable     = "plain" // its changes are not captured
	streamTable    = "cdc"
	unorderedTable = "cdc_unordered"
	mixTable       = "cdc_expiring" // of mixed transactions
	expiryTable    = "ttl"
)

// changeWait is how long to wait for changes that do not come.
var changeWait = time.Minute

// measure starts a system and measures it. What was measured before an error is
// returned with it.
func measure(ctx context.Context, s system, cfg config) (r result, err error) {
	r = result{}
	ctx, fail := context.WithCancelCause(ctx)
	defer func() {
		// What failed first, rather than what that interrupted.
		if cause := context.Cause(ctx); err != nil && cause != nil && !errors.Is(cause, context.Canceled) {
			err = cause
		}
	}()
	defer s.stop()
	var wg sync.WaitGroup
	defer wg.Wait()
	defer fail(nil)
	if err := s.start(ctx); err != nil {
		return r, fmt.Errorf("start: %w", err)
	}
	for _, t := range []struct {
		name         string
		cdc, expires bool
	}{{warmPlainTable, false, false}, {warmTable, true, false}, {plainTable, false, false}, {streamTable, true, false}, {expiryTable, true, true}} {
		if err := s.create(ctx, t.name, t.cdc, t.expires); err != nil {
			return r, fmt.Errorf("create %s: %w", t.name, err)
		}
	}
	if err := s.createExpiring(ctx, mixTable); err != nil {
		return r, fmt.Errorf("create %s: %w", mixTable, err)
	}
	m, err := s.memory()
	if err != nil {
		return r, err
	}
	r["memory idle"] = float64(m) / megabyte
	most := watchMemory(ctx, &wg, s)
	if cfg.load > 0 {
		if err := load(ctx, s, r, cfg); err != nil {
			return r, err
		}
	}
	// Each kind of statement, on both kinds of tables, so that what compiles as
	// it runs has. The ordinary one is last, as it is measured first: Horus is
	// slower for some seconds after many transactions.
	var lastWarm atomic.Int64
	for _, table := range []string{warmTable, warmPlainTable} {
		if _, _, err := flood(ctx, cfg, cfg.warm/2, func(i int64) (bool, error) {
			id := i / 4
			if table == warmTable {
				lastWarm.Store(max(lastWarm.Load(), id-100)) // (inserted by now)
			}
			switch i % 4 {
			case 0:
				return true, s.insert(ctx, table, id, note(time.Now()), 0, 0)
			case 1:
				return true, s.update(ctx, table, id, note(time.Now()))
			case 2:
				if id >= 2000 {
					return true, s.remove(ctx, table, id-2000)
				}
			case 3:
				if id >= 1000 {
					return true, s.read(ctx, table, id-1000)
				}
			}
			return true, nil
		}); err != nil {
			return r, fmt.Errorf("warming up: %w", err)
		}
		if table != warmTable {
			continue
		}
		// (Rows that nothing removes: what is there does not matter.)
		if _, _, err := flood(ctx, cfg, cfg.warm/4, func(int64) (bool, error) {
			return true, s.transaction(ctx, warmTable, someRows(10000), note(time.Now()))
		}); err != nil {
			return r, fmt.Errorf("warming up: transactions: %w", err)
		}
		if _, _, err := flood(ctx, cfg, cfg.warm/4, func(i int64) (bool, error) {
			// (Of the rows inserted, the last 2000 at least were not removed;
			// what those before are does not matter to an update.)
			m := someMix(2, mixIDs/2+i)
			m.read, m.update = max(0, lastWarm.Load()-1-rand.Int64N(500)), mixIDs-1-rand.Int64N(10000)
			return true, s.mixedTransaction(ctx, warmTable, m, note(time.Now()))
		}); err != nil {
			return r, fmt.Errorf("warming up: mixed transactions: %w", err)
		}
	}
	if err := plain(ctx, s, r, cfg); err != nil {
		return r, err
	}
	f, err := follow(ctx, fail, &wg, s, streamTable)
	if err != nil {
		return r, err
	}
	fm, err := follow(ctx, fail, &wg, s, mixTable)
	if err != nil {
		return r, err
	}
	rows, err := floods(ctx, s, r, cfg, streamTable, f, fm)
	if err != nil {
		return r, err
	}
	if err := steady(ctx, s, r, cfg, streamTable, "", f, rows); err != nil {
		return r, err
	}
	if err := unordered(ctx, fail, &wg, s, r, cfg); err != nil {
		return r, err
	}
	if cfg.expire > 0 {
		if err := expiry(ctx, fail, &wg, s, r, cfg, rows+int64(cfg.rate)*int64(cfg.steady/time.Second+1)); err != nil {
			return r, err
		}
	}
	r["memory peak"] = float64(most()) / megabyte
	log.Printf("  memory: %.0f MB when idle, at most %.0f MB", r["memory idle"], r["memory peak"])
	return r, nil
}

// plain measures a table whose changes are not captured: each kind of
// statement at full speed, half reads and half updates, and how long both take
// at a steady rate.
func plain(ctx context.Context, s system, r result, cfg config) error {
	var rows int64
	update := func(ctx context.Context) error {
		return s.update(ctx, plainTable, rand.Int64N(rows), note(time.Now()))
	}
	read := func(ctx context.Context) error { return s.read(ctx, plainTable, rand.Int64N(rows)) }
	mix := func(ctx context.Context, i int64) error {
		if i%2 == 0 {
			return read(ctx)
		}
		return update(ctx)
	}
	for _, x := range []struct {
		name string
		do   func(i int64) (bool, error)
	}{
		{"INSERT", func(i int64) (bool, error) {
			return true, s.insert(ctx, plainTable, i, note(time.Now()), 0, 0)
		}},
		{"UPDATE", func(int64) (bool, error) { return true, update(ctx) }},
		{"SELECT", func(int64) (bool, error) { return true, read(ctx) }},
		{"mixed", func(i int64) (bool, error) { return true, mix(ctx, i) }},
		{"steady", nil},
		{"DELETE", func(i int64) (bool, error) {
			if i >= rows {
				return false, nil
			}
			return true, s.remove(ctx, plainTable, i)
		}},
	} {
		if x.do == nil {
			running, stop := context.WithTimeout(ctx, cfg.steady)
			all, err := steadily(ctx, running, cfg.rate, mix)
			stop()
			if err != nil {
				return fmt.Errorf("%s: at a steady rate: %w", plainTable, err)
			}
			var took [2][]time.Duration
			for _, t := range all {
				took[t.i%2] = append(took[t.i%2], t.took)
			}
			r["plain read p50"], r["plain read p99"] = percentile(took[0], .5), percentile(took[0], .99)
			r["plain write p50"], r["plain write p99"] = percentile(took[1], .5), percentile(took[1], .99)
			continue
		}
		n, rate, err := flood(ctx, cfg, cfg.phase, x.do)
		if err != nil {
			return fmt.Errorf("%s: %s: %w", plainTable, x.name, err)
		}
		if x.name == "INSERT" {
			rows = n
		}
		r["plain "+x.name] = rate
	}
	log.Printf("  without CDC: %.0f inserts, %.0f updates, %.0f deletes, %.0f reads, %.0f mixed a second; a read takes %.1f ms (p99 %.1f), a write %.1f (p99 %.1f)",
		r["plain INSERT"], r["plain UPDATE"], r["plain DELETE"], r["plain SELECT"], r["plain mixed"],
		r["plain read p50"], r["plain read p99"], r["plain write p50"], r["plain write p99"])
	return nil
}

// floods measures inserts, updates and deletes at full speed, and how long the
// follower needs for the rest of them afterwards. fm follows mixTable. It returns
// the next id to insert.
func floods(ctx context.Context, s system, r result, cfg config, table string, f, fm *follower) (int64, error) {
	var rows int64
	for k := inserted; k <= removed; k++ {
		if k == removed {
			if err := transactions(ctx, s, r, cfg, f, rows); err != nil {
				return 0, err
			}
			if err := mixedTransactions(ctx, s, r, cfg, f, fm, rows); err != nil {
				return 0, err
			}
		}
		n, rate, err := flood(ctx, cfg, cfg.phase, func(i int64) (bool, error) {
			switch k {
			case inserted:
				return true, s.insert(ctx, table, i, note(time.Now()), 0, 0)
			case updated:
				return true, s.update(ctx, table, rand.Int64N(rows), note(time.Now()))
			}
			if i >= rows {
				return false, nil
			}
			return true, s.remove(ctx, table, i)
		})
		if err != nil {
			return 0, fmt.Errorf("%s: %s: %w", table, k, err)
		}
		if k == inserted {
			rows = n
		}
		r["cdc "+k.String()] = rate
		if !s.tells(k) {
			continue
		}
		done := time.Now()
		all, err := waitFor(ctx, changeWait, func() bool { return f.got[k].Load() >= n })
		if err != nil {
			return 0, err
		}
		if !all {
			return 0, fmt.Errorf("%s: only %d changes of %d arrived", k, f.got[k].Load(), n)
		}
		if got := f.got[k].Load(); got != n {
			return 0, fmt.Errorf("%s: %d changes for %d writes", k, got, n)
		}
		r["catch up"] = max(r["catch up"], max(0, f.lastAt().Sub(done).Seconds()))
	}
	log.Printf("  full speed (%s): %.0f inserts, %.0f updates, %.0f deletes a second", table, r["cdc INSERT"], r["cdc UPDATE"], r["cdc DELETE"])
	return rows, nil
}

// transactionRows is how many rows a transaction updates.
const transactionRows = 4

// someRows are different rows, in the order of their ids: so transactions of
// systems that lock rows wait for each other, but not in a circle.
func someRows(rows int64) []int64 {
	ids := make([]int64, 0, transactionRows)
	for len(ids) < transactionRows {
		if id := rand.Int64N(rows); !slices.Contains(ids, id) {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	return ids
}

// transactions measures transactions of several rows: how many a second at full
// speed, with the change of each row arriving, and how long one takes at a
// steady rate that updates as many rows as steady does.
func transactions(ctx context.Context, s system, r result, cfg config, f *follower, rows int64) error {
	if rows < transactionRows {
		return fmt.Errorf("only %d rows for transactions", rows)
	}
	before := f.got[updated].Load()
	run := func(ctx context.Context) error {
		return s.transaction(ctx, streamTable, someRows(rows), note(time.Now()))
	}
	n, rate, err := flood(ctx, cfg, cfg.phase, func(int64) (bool, error) { return true, run(ctx) })
	if err != nil {
		return fmt.Errorf("transactions: %w", err)
	}
	running, stop := context.WithTimeout(ctx, cfg.steady)
	defer stop()
	timed, err := steadily(ctx, running, max(1, cfg.rate/transactionRows), func(ctx context.Context, _ int64) error { return run(ctx) })
	if err != nil {
		return fmt.Errorf("transactions at a steady rate: %w", err)
	}
	r["transactions"] = rate
	r["transaction p50"], r["transaction p99"] = percentile(took(timed), .5), percentile(took(timed), .99)
	log.Printf("  transactions of %d rows: %.0f a second; one takes %.1f ms (p99 %.1f)", transactionRows, rate, r["transaction p50"], r["transaction p99"])
	if !s.tells(updated) {
		return nil
	}
	want := (n + int64(len(timed))) * transactionRows
	if _, err := waitFor(ctx, changeWait, func() bool { return f.got[updated].Load()-before >= want }); err != nil {
		return err
	}
	if got := f.got[updated].Load() - before; got != want {
		return fmt.Errorf("transactions: %d changes for %d rows updated", got, want)
	}
	return nil
}

// mixedTransactions is transactions, with a read, an update, an insert and an
// insert of a row that expires in each, that one in the table fm follows.
func mixedTransactions(ctx context.Context, s system, r result, cfg config, f, fm *follower, rows int64) error {
	beforeU, beforeI, beforeE := f.got[updated].Load(), f.got[inserted].Load(), fm.got[inserted].Load()
	run := func(ctx context.Context, i int64) error {
		return s.mixedTransaction(ctx, streamTable, someMix(rows, i), note(time.Now()))
	}
	var next atomic.Int64
	n, rate, err := flood(ctx, cfg, cfg.phase, func(int64) (bool, error) { return true, run(ctx, next.Add(1)) })
	if err != nil {
		return fmt.Errorf("mixed transactions: %w", err)
	}
	running, stop := context.WithTimeout(ctx, cfg.steady)
	defer stop()
	timed, err := steadily(ctx, running, max(1, cfg.rate/transactionRows), func(ctx context.Context, _ int64) error { return run(ctx, next.Add(1)) })
	if err != nil {
		return fmt.Errorf("mixed transactions at a steady rate: %w", err)
	}
	r["mixed transactions"] = rate
	r["mixed transaction p50"], r["mixed transaction p99"] = percentile(took(timed), .5), percentile(took(timed), .99)
	log.Printf("  mixed transactions: %.0f a second; one takes %.1f ms (p99 %.1f)", rate, r["mixed transaction p50"], r["mixed transaction p99"])
	if !s.tells(updated) {
		return nil
	}
	want := n + int64(len(timed))
	got := func() [3]int64 {
		return [3]int64{f.got[updated].Load() - beforeU, f.got[inserted].Load() - beforeI, fm.got[inserted].Load() - beforeE}
	}
	if _, err := waitFor(ctx, changeWait, func() bool { n := got(); return min(n[0], n[1], n[2]) >= want }); err != nil {
		return err
	}
	if n := got(); n != [3]int64{want, want, want} {
		return fmt.Errorf("mixed transactions: the changes of %d updates, %d inserts and %d inserts of rows that expire, for %d transactions", n[0], n[1], n[2], want)
	}
	return nil
}

// unordered measures a table with the changes that each replica captures on its
// own, if the system has such: writes at full speed, and at a steady rate.
func unordered(ctx context.Context, fail context.CancelCauseFunc, wg *sync.WaitGroup, s system, r result, cfg config) error {
	if ok, err := s.createUnordered(ctx, unorderedTable); err != nil || !ok {
		return err
	}
	f, err := follow(ctx, fail, wg, s, unorderedTable)
	if err != nil {
		return err
	}
	var rows int64
	for k := inserted; k <= removed; k++ {
		n, rate, err := flood(ctx, cfg, cfg.phase, func(i int64) (bool, error) {
			switch k {
			case inserted:
				return true, s.insert(ctx, unorderedTable, i, note(time.Now()), 0, 0)
			case updated:
				// (Not at random: of two updates of a row at once, a replica
				// that gets the later one first has no change to tell of.)
				return true, s.update(ctx, unorderedTable, i%rows, note(time.Now()))
			}
			if i >= rows {
				return false, nil
			}
			return true, s.remove(ctx, unorderedTable, i)
		})
		if err != nil {
			return fmt.Errorf("%s: %s: %w", unorderedTable, k, err)
		}
		if k == inserted {
			rows = n
		}
		r["unordered "+k.String()] = rate
		if _, err := waitFor(ctx, changeWait, func() bool { return f.got[k].Load() >= n }); err != nil {
			return err
		}
		if got := f.got[k].Load(); got != n {
			return fmt.Errorf("%s: %s: %d changes for %d writes", unorderedTable, k, got, n)
		}
	}
	log.Printf("  full speed (%s): %.0f inserts, %.0f updates, %.0f deletes a second", unorderedTable, r["unordered INSERT"], r["unordered UPDATE"], r["unordered DELETE"])
	return steady(ctx, s, r, cfg, unorderedTable, "unordered ", f, rows)
}

// steady measures how long writes take, and how late their changes are, at a
// rate that every system can keep up with. Its results are named with a prefix.
func steady(ctx context.Context, s system, r result, cfg config, table, prefix string, f *follower, rows int64) error {
	before := f.got[inserted].Load() + f.got[updated].Load()
	f.time(true)
	writing, stop := context.WithTimeout(ctx, cfg.steady)
	defer stop()
	writes, err := steadily(ctx, writing, cfg.rate, func(ctx context.Context, i int64) error { return mixed(ctx, s, table, rows, i) })
	if err != nil {
		return fmt.Errorf("at a steady rate: %w", err)
	}
	r[prefix+"write p50"], r[prefix+"write p99"] = percentile(took(writes), .5), percentile(took(writes), .99)
	log.Printf("  steady: a write takes %.1f ms (p99 %.1f)", r[prefix+"write p50"], r[prefix+"write p99"])
	if !s.tells(inserted) {
		return nil
	}
	all, err := waitFor(ctx, changeWait, func() bool {
		return f.got[inserted].Load()+f.got[updated].Load()-before >= int64(len(writes))
	})
	if err != nil {
		return err
	}
	if !all {
		return errors.New("at a steady rate: changes are missing")
	}
	late := f.time(false)
	r[prefix+"late p50"], r[prefix+"late p99"] = percentile(late, .5), percentile(late, .99)
	log.Printf("  its change comes after %.1f ms (p99 %.1f)", r[prefix+"late p50"], r[prefix+"late p99"])
	return nil
}

// mixed is the i-th of writes that insert a row and update it in turn.
func mixed(ctx context.Context, s system, table string, rows, i int64) error {
	if i%2 == 0 {
		return s.insert(ctx, table, rows+i, note(time.Now()), 0, 0)
	}
	return s.update(ctx, table, rows+max(0, i-101), note(time.Now()))
}

func took(writes []timed) (out []time.Duration) {
	for _, w := range writes {
		out = append(out, w.took)
	}
	return out
}

// expiry measures rows that all expire at the same second: when their changes
// come, and what that does to the writes made meanwhile to another table.
func expiry(ctx context.Context, fail context.CancelCauseFunc, wg *sync.WaitGroup, s system, r result, cfg config, rows int64) error {
	purging, stop := context.WithCancel(ctx)
	defer stop()
	wg.Go(func() {
		if err := s.purge(purging, expiryTable); err != nil && purging.Err() == nil {
			fail(fmt.Errorf("purge: %w", err))
		}
	})
	f, err := follow(ctx, fail, wg, s, expiryTable)
	if err != nil {
		return err
	}
	f.time(true)
	at := time.Now().Truncate(time.Second).Add(24 * time.Second)
	n, _, err := flood(ctx, cfg, time.Until(at)-8*time.Second, func(i int64) (bool, error) {
		if i >= int64(cfg.expire) {
			return false, nil
		}
		return true, s.insert(ctx, expiryTable, i, note(time.Now()), at.Unix(), at.Unix()-time.Now().Unix())
	})
	if err != nil {
		return fmt.Errorf("rows that expire: %w", err)
	}
	if n < int64(cfg.expire) {
		return fmt.Errorf("only %d of %d rows that expire were written in time", n, cfg.expire)
	}
	// (Half the rate, and from a while before, to compare.)
	if err := sleepUntil(ctx, at.Add(-6*time.Second)); err != nil {
		return err
	}
	writing, end := context.WithCancel(ctx)
	defer end()
	var writes []timed
	var werr error
	var writer sync.WaitGroup
	writer.Go(func() {
		writes, werr = steadily(ctx, writing, cfg.rate/2, func(ctx context.Context, i int64) error { return mixed(ctx, s, streamTable, rows, i) })
	})
	defer writer.Wait()
	defer end()
	if err := sleepUntil(ctx, at); err != nil {
		return err
	}
	f.time(true) // (forgets the inserts)
	if s.tells(expired) {
		// None at all for some seconds: from before Horus had them.
		some, err := waitFor(ctx, 10*time.Second, func() bool { return f.got[expired].Load() > 0 })
		if err != nil {
			return err
		}
		if some {
			all, err := waitFor(ctx, changeWait, func() bool { return f.got[expired].Load() >= n })
			if err != nil {
				return err
			}
			if !all {
				return fmt.Errorf("only %d changes of %d expired rows arrived", f.got[expired].Load(), n)
			}
		}
	}
	last := time.Now()
	if last.Before(at.Add(5 * time.Second)) {
		if err := sleepUntil(ctx, at.Add(5*time.Second)); err != nil {
			return err
		}
	}
	end()
	writer.Wait()
	if werr != nil {
		return fmt.Errorf("while rows expire: %w", werr)
	}
	if late := f.time(false); f.got[expired].Load() > 0 {
		r["expiry p50"], r["expiry last"] = percentile(late, .5)/1000, percentile(late, 1)/1000
	}
	var before, during []time.Duration
	for _, w := range writes {
		switch {
		case w.at.Before(at.Add(-time.Second)):
			if w.at.After(at.Add(-5 * time.Second)) {
				before = append(before, w.took)
			}
		case w.at.After(at) && w.at.Before(maxTime(last, at.Add(5*time.Second))):
			during = append(during, w.took)
		}
	}
	r["quiet p99"], r["expiring p99"] = percentile(before, .99), percentile(during, .99)
	log.Printf("  expiry: %d changes, after %.1f s, the last after %.1f s; other writes' p99 %.1f ms, before %.1f ms", f.got[expired].Load(), r["expiry p50"], r["expiry last"], r["expiring p99"], r["quiet p99"])
	return nil
}

func maxTime(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

func sleepUntil(ctx context.Context, t time.Time) error {
	select {
	case <-ctx.Done():
		return context.Cause(ctx)
	case <-time.After(time.Until(t)):
		return nil
	}
}
