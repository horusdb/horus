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
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type config struct {
	writers     int
	rows        int
	warm, phase time.Duration
	rate        int
	steady      time.Duration
	settle      time.Duration
}

// capture is how a table's changes are captured.
type capture int

const (
	none      capture = iota
	ordered           // in an order that replicas agree on
	unordered         // by each replica on its own
	captures
)

// table of each capture. Its transactions also insert into expiring(table).
func (c capture) table() string { return [...]string{"plain", "cdc", "cdc_unordered"}[c] }

func (c capture) String() string {
	return [...]string{"without CDC", "with CDC", "with CDC without order"}[c]
}

func expiring(table string) string { return table + "_expiring" }

// system is a database being measured. Its tables have a bigint primary key
// id, the columns state and note (text), amount (int) and exp (bigint).
type system interface {
	start(ctx context.Context) error
	stop()
	// create makes a table and expiring(table), whose rows all expire rowTTL
	// seconds after they are written, or returns false if the system does not
	// have transactions on tables with such capture.
	create(ctx context.Context, table string, c capture) (bool, error)
	insert(ctx context.Context, table string, id int64, note string) error
	// transaction does what m says, on a table and expiring(table).
	transaction(ctx context.Context, table string, m mix, note string) error
	// stream passes on a table's changes from now on, until the context ends.
	// It calls started once it gets them.
	stream(ctx context.Context, table string, started func(), change func(kind)) error
	// tells reports whether the stream has what transactions change.
	tells() bool
}

// mix is a transaction of different statements, by the ids of their rows: it
// reads one, and fails if there is none, updates one, inserts one, and inserts
// one in expiring(table), where it expires, long after the benchmark. (Cassandra
// allows no USING TTL in a transaction, only a table's default.)
type mix struct{ read, update, insert, expiring int64 }

// rowTTL is after how many seconds a mix's row expires.
const rowTTL = 3600

// someMix is the i-th mix on a table that began with rows.
func someMix(rows, i int64) mix {
	m := mix{read: rand.Int64N(rows), update: rand.Int64N(rows - 1), insert: rows + 2*i, expiring: rows + 2*i + 1}
	if m.update >= m.read {
		m.update++ // another row
	}
	return m
}

// kind of a change.
type kind int

const (
	inserted kind = iota
	updated
	kinds
)

const noteSize = 200

var padding = strings.Repeat("The quick brown fox jumps over the lazy dog. ", 8)

// note is the i-th text for a row: every one is different, so that every update
// changes something.
func note(i int64) string {
	s := fmt.Sprintf("%d. ", i)
	return s + padding[:noteSize-len(s)]
}

// result is what was measured. A missing key is "not measured".
type result map[string]float64

// follower counts the changes that a stream sends.
type follower [kinds]atomic.Int64

// follow starts a follower of a table. Its stream's failure cancels the
// measurement.
func follow(ctx context.Context, fail context.CancelCauseFunc, wg *sync.WaitGroup, s system, table string) (*follower, error) {
	f := &follower{}
	started := make(chan struct{})
	wg.Go(func() {
		err := s.stream(ctx, table, sync.OnceFunc(func() { close(started) }), func(k kind) { f[k].Add(1) })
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

// steadily runs statements at a rate until running ends, and waits for those
// under way, unless ctx ends. One that is slow does not delay the next ones, and
// its time counts from when it was due.
func steadily(ctx, running context.Context, rate int, write func(ctx context.Context) error) ([]time.Duration, error) {
	var (
		mu   sync.Mutex
		out  []time.Duration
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
			err := write(ctx)
			took := time.Since(due)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				if len(errs) < 3 {
					errs = append(errs, err)
				}
				return
			}
			out = append(out, took)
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
	for c := range captures {
		if err := transactions(ctx, fail, &wg, s, r, cfg, c); err != nil {
			return r, fmt.Errorf("%s: %w", c, err)
		}
	}
	return r, nil
}

// transactions measures them on tables with one kind of capture: how many a
// second at full speed, while a consumer reads the changes, and how long one takes
// at a steady rate. All of their changes have to arrive, once.
func transactions(ctx context.Context, fail context.CancelCauseFunc, wg *sync.WaitGroup, s system, r result, cfg config, c capture) error {
	ctx, done := context.WithCancel(ctx)
	defer done()
	table := c.table()
	if ok, err := s.create(ctx, table, c); err != nil || !ok {
		return err
	}
	if _, _, err := flood(ctx, cfg, time.Hour, func(i int64) (bool, error) {
		if i >= int64(cfg.rows) {
			return false, nil
		}
		return true, s.insert(ctx, table, i, note(i))
	}); err != nil {
		return fmt.Errorf("inserting the rows: %w", err)
	}
	var next atomic.Int64
	run := func(ctx context.Context) error {
		i := next.Add(1)
		return s.transaction(ctx, table, someMix(int64(cfg.rows), i), note(-i))
	}
	if _, _, err := flood(ctx, cfg, cfg.warm, func(int64) (bool, error) { return true, run(ctx) }); err != nil {
		return fmt.Errorf("warming up: %w", err)
	}
	var fs []*follower
	if c != none && s.tells() {
		for _, t := range []string{table, expiring(table)} {
			f, err := follow(ctx, fail, wg, s, t)
			if err != nil {
				return err
			}
			fs = append(fs, f)
		}
	}
	n, rate, err := flood(ctx, cfg, cfg.phase, func(int64) (bool, error) { return true, run(ctx) })
	if err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		return context.Cause(ctx)
	case <-time.After(cfg.settle):
	}
	running, stop := context.WithTimeout(ctx, cfg.steady)
	defer stop()
	took, err := steadily(ctx, running, cfg.rate, run)
	if err != nil {
		return fmt.Errorf("at a steady rate: %w", err)
	}
	r[table+" rate"], r[table+" p50"], r[table+" p99"] = rate, percentile(took, .5), percentile(took, .99)
	log.Printf("  %s: %.0f transactions a second; one takes %.1f ms (p99 %.1f)", c, rate, r[table+" p50"], r[table+" p99"])
	if fs == nil {
		return nil
	}
	want := n + int64(len(took))
	got := func() [3]int64 {
		return [3]int64{fs[0][updated].Load(), fs[0][inserted].Load(), fs[1][inserted].Load()}
	}
	if _, err := waitFor(ctx, changeWait, func() bool { n := got(); return min(n[0], n[1], n[2]) >= want }); err != nil {
		return err
	}
	if n := got(); n != [3]int64{want, want, want} {
		return fmt.Errorf("the changes of %d updates, %d inserts and %d inserts of rows that expire, for %d transactions", n[0], n[1], n[2], want)
	}
	return nil
}
