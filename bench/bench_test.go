// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"crypto/tls"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestPercentile(t *testing.T) {
	require.Zero(t, percentile(nil, .5))
	var d []time.Duration
	for i := 100; i > 0; i-- {
		d = append(d, time.Duration(i)*time.Millisecond)
	}
	require.Equal(t, 51., percentile(d, .5))
	require.Equal(t, 100., percentile(d, .99))
	require.Equal(t, 100., percentile(d, 1))
}

func TestSomeMix(t *testing.T) {
	seen := map[int64]bool{}
	for i := range int64(100) {
		m := someMix(3, i)
		require.NotEqual(t, m.read, m.update)
		require.Less(t, max(m.read, m.update), int64(3))
		for _, id := range []int64{m.insert, m.expiring} {
			require.GreaterOrEqual(t, id, int64(3))
			require.False(t, seen[id], id)
			seen[id] = true
		}
	}
	require.Len(t, note(-1234567), noteSize)
	require.NotEqual(t, note(1), note(-1))
}

func TestCerts(t *testing.T) {
	c, err := makeCerts()
	require.NoError(t, err)
	defer c.remove()
	pair, err := tls.LoadX509KeyPair(c.file("cert.pem"), c.file("key.pem"))
	require.NoError(t, err)
	l, err := tls.Listen("tcp", "127.0.0.3:0", &tls.Config{Certificates: []tls.Certificate{pair}})
	require.NoError(t, err)
	defer l.Close()
	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			_ = conn.(*tls.Conn).Handshake()
			conn.Close()
		}
	}()
	conn, err := tls.Dial("tcp", l.Addr().String(), c.client())
	require.NoError(t, err)
	conn.Close()
	_, err = tls.Dial("tcp", l.Addr().String(), nil)
	require.ErrorContains(t, err, "unknown authority")
}

func TestReport(t *testing.T) {
	r := &report{cfg: config{rate: 50}, rounds: 2, replicas: 2}
	pr, main := target{name: "This PR", horus: true}, target{name: "main", horus: true}
	r.add(pr, result{"plain rate": 1300, "cdc rate": 900, "cdc p50": 1}, nil)
	r.add(main, result{"plain rate": 1000, "cdc rate": 1000, "cdc p50": 2}, nil)
	r.add(pr, result{"plain rate": 1300, "cdc rate": 1300, "cdc p50": 1}, nil)
	r.add(main, result{"plain rate": 1000, "cdc rate": 1000, "cdc p50": 2}, nil)
	r.add(target{name: "Cassandra"}, result{"plain rate": 2000}, errors.New("it `broke`\nand more"))
	text := r.markdown()
	for _, l := range []string{
		"| Without CDC | This PR | main | Difference | Cassandra |\n|---|--:|--:|--:|--:|\n",
		"| Transactions a second, at full speed | 1300 | 1000 | **+30%** better | 2000 |\n",
		"| Transactions a second, at full speed | 1100 | 1000 | +10% | – |\n", // within what the rounds differ by
		"| One takes, median, at 50 a second | 1.0 ms | 2.0 ms | **-50%** better | – |\n",
		"| One takes, 99%, at 50 a second | – | – | – | – |\n",
		"**Cassandra failed:** `it 'broke'`\n",
	} {
		require.Contains(t, text, l)
	}
	require.True(t, strings.HasPrefix(text, marker))
	require.NotContains(t, text, "%!")
}

// fake is a system whose stream can fail, or miss changes.
type fake struct {
	mu        sync.Mutex
	pass      map[string]func(kind) // by table
	streams   error
	skip      int64
	made      atomic.Int64
	unordered bool // it has such capture
}

func (f *fake) start(context.Context) error { return nil }
func (f *fake) stop()                       {}
func (f *fake) create(_ context.Context, _ string, c capture) (bool, error) {
	return c != unordered || f.unordered, nil
}
func (f *fake) tells() bool { return true }
func (f *fake) send(table string, k kind) {
	f.mu.Lock()
	pass := f.pass[table]
	f.mu.Unlock()
	if pass != nil && f.made.Add(1) != f.skip {
		pass(k)
	}
}
func (f *fake) insert(_ context.Context, table string, _ int64, _ string) error {
	f.send(table, inserted)
	return nil
}
func (f *fake) transaction(_ context.Context, table string, _ mix, _ string) error {
	time.Sleep(time.Millisecond)
	f.send(table, updated)
	f.send(table, inserted)
	f.send(expiring(table), inserted)
	return nil
}
func (f *fake) stream(ctx context.Context, table string, started func(), pass func(kind)) error {
	f.mu.Lock()
	if f.pass == nil {
		f.pass = map[string]func(kind){}
	}
	f.pass[table] = pass
	f.mu.Unlock()
	started()
	if f.streams != nil {
		return f.streams
	}
	<-ctx.Done()
	return ctx.Err()
}

func TestMeasure(t *testing.T) {
	cfg := config{writers: 2, rows: 10, warm: 20 * time.Millisecond, phase: 50 * time.Millisecond, rate: 100, steady: 100 * time.Millisecond}
	for _, all := range []bool{true, false} {
		r, err := measure(t.Context(), &fake{unordered: all}, cfg)
		require.NoError(t, err)
		for c := range captures {
			for _, k := range []string{" rate", " p50", " p99"} {
				v, ok := r[c.table()+k]
				require.Equal(t, all || c != unordered, ok, c.table()+k)
				require.True(t, !ok || v > 0, c.table()+k)
			}
		}
	}
	// A stream that breaks is what is reported, not what that interrupted.
	_, err := measure(t.Context(), &fake{streams: errors.New("broken")}, cfg)
	require.ErrorContains(t, err, "ended: broken")
}

func TestMissingChange(t *testing.T) {
	old := changeWait
	changeWait = 200 * time.Millisecond
	defer func() { changeWait = old }()
	cfg := config{writers: 1, rows: 10, phase: 50 * time.Millisecond, rate: 100, steady: 100 * time.Millisecond}
	_, err := measure(t.Context(), &fake{skip: 5}, cfg)
	require.ErrorContains(t, err, "with CDC: the changes of")
}

// TestSteadily: the statements under way when the time is over are waited for,
// but not when all is over.
func TestSteadily(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	running, stop := context.WithTimeout(ctx, 50*time.Millisecond)
	defer stop()
	all, err := steadily(ctx, running, 100, func(ctx context.Context) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
			return nil
		}
	})
	require.NoError(t, err)
	require.NotEmpty(t, all)
	time.AfterFunc(50*time.Millisecond, cancel)
	_, err = steadily(ctx, ctx, 100, func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() })
	require.ErrorIs(t, err, context.Canceled)
}
