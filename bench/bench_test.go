// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"crypto/tls"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"vitess.io/vitess/go/vt/proto/query"
)

func TestNote(t *testing.T) {
	at := time.UnixMicro(1798353496545378)
	n := note(at)
	require.Len(t, n, noteSize)
	got, ok := noteTime(n)
	require.True(t, ok)
	require.True(t, at.Equal(got))
	for _, s := range []string{"", "@", n[:markSize-1], "x" + n[1:], "@" + strings.Repeat("z", 16) + "."} {
		_, ok := noteTime(s)
		require.False(t, ok, s)
	}
}

func TestDecodeRow(t *testing.T) {
	fields := []*query.Field{{Name: "id"}, {Name: "state"}, {Name: "note"}}
	got, err := decodeRow(fields, &query.Row{Lengths: []int64{2, -1, 3}, Values: []byte("17abc")})
	require.NoError(t, err)
	require.Equal(t, map[string]string{"id": "17", "note": "abc"}, got)
	_, err = decodeRow(fields, &query.Row{Lengths: []int64{2}, Values: []byte("17")})
	require.Error(t, err)
	_, err = decodeRow(fields, &query.Row{Lengths: []int64{2, 1, 3}, Values: []byte("17")})
	require.Error(t, err)
}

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

func TestSomeRows(t *testing.T) {
	for range 100 {
		ids := someRows(5)
		require.Len(t, ids, transactionRows)
		for i, id := range ids {
			require.Less(t, id, int64(5))
			require.True(t, i == 0 || ids[i-1] < id, ids)
		}
	}
}

func TestUsage(t *testing.T) {
	require.EqualValues(t, 12, sumOf("a: 5 kB\nb: 1\naa: 9\na: 7\na:\n", "a:"))
	require.Greater(t, memoryOf([]int{os.Getpid(), 1 << 30}), int64(megabyte))
	dir := t.TempDir()
	before, err := spaceOf(dir)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "x"), make([]byte, megabyte), 0o600))
	after, err := spaceOf(dir)
	require.NoError(t, err)
	require.GreaterOrEqual(t, after-before, int64(megabyte))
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
	r := &report{cfg: config{rate: 500, expire: 5000}, rounds: 2, replicas: 2}
	pr, main := target{name: "This PR", horus: true}, target{name: "main", horus: true}
	r.add(pr, result{"cdc INSERT": 1300, "cdc UPDATE": 900, "late p50": 40, "write p50": 1}, nil)
	r.add(main, result{"cdc INSERT": 1000, "cdc UPDATE": 1000, "late p50": 20, "write p50": 2}, nil)
	r.add(pr, result{"cdc INSERT": 1300, "cdc UPDATE": 1300, "late p50": 40, "write p50": 1}, nil)
	r.add(main, result{"cdc INSERT": 1000, "cdc UPDATE": 1000, "late p50": 20, "write p50": 2}, nil)
	r.add(target{name: "Cassandra"}, result{"cdc INSERT": 2000}, errors.New("it `broke`\nand more"))
	text := r.markdown()
	for _, l := range []string{
		"| With CDC: writes per second at full speed, while a consumer reads the changes | This PR | main | Difference | Cassandra |\n|---|--:|--:|--:|--:|\n",
		"| `INSERT` | 1300 | 1000 | **+30%** better | 2000 |\n",
		"| `UPDATE` | 1100 | 1000 | +10% | – |\n", // within what the rounds differ by
		"| From the write to its change, median | 40 ms | 20 ms | **+100%** worse | – |\n",
		"| Write, median | 1.0 ms | 2.0 ms | **-50%** better | – |\n",
		"| From the expiry to the last change | – | – | – | – |\n",
		"**Cassandra failed:** `it 'broke'`\n",
	} {
		require.Contains(t, text, l)
	}
	require.True(t, strings.HasPrefix(text, marker))
	require.NotContains(t, text, "%!")
}

// fake is a system whose stream can fail, or miss changes.
type fake struct {
	mu      sync.Mutex
	pass    map[string]func(change) // by table
	streams error
	skip    int64
	made    atomic.Int64
	disks   int64
	// unordered: it has such a table.
	unordered bool
}

func (f *fake) start(context.Context) error                      { return nil }
func (f *fake) stop()                                            {}
func (f *fake) create(context.Context, string, bool, bool) error { return nil }
func (f *fake) purge(context.Context, string) error              { return nil }
func (f *fake) memory() (int64, error)                           { return 3 * megabyte, nil }
func (f *fake) disk() (disk, error) {
	f.disks++
	return disk{f.disks * 100 * 1024, 7 * megabyte}, nil
}
func (f *fake) tells(kind) bool { return true }
func (f *fake) send(table string, c change) error {
	time.Sleep(time.Millisecond)
	f.mu.Lock()
	pass := f.pass[table]
	f.mu.Unlock()
	if pass == nil {
		return nil
	}
	if f.made.Add(1) != f.skip {
		pass(c)
	}
	return nil
}
func (f *fake) insert(_ context.Context, table string, _ int64, note string, _, _ int64) error {
	return f.send(table, change{kind: inserted, note: note})
}
func (f *fake) update(_ context.Context, table string, _ int64, note string) error {
	return f.send(table, change{kind: updated, note: note})
}
func (f *fake) remove(_ context.Context, table string, _ int64) error {
	return f.send(table, change{kind: removed})
}
func (f *fake) transaction(_ context.Context, table string, ids []int64, note string) error {
	for range ids {
		if err := f.send(table, change{kind: updated, note: note}); err != nil {
			return err
		}
	}
	return nil
}
func (f *fake) mixedTransaction(_ context.Context, table string, m mix, note string) error {
	if m.read == m.update {
		return errors.New("the row read is the one updated")
	}
	for _, k := range []kind{updated, inserted} {
		if err := f.send(table, change{kind: k, note: note}); err != nil {
			return err
		}
	}
	return f.send(mixTable, change{kind: inserted, note: note})
}
func (f *fake) createExpiring(context.Context, string) error          { return nil }
func (f *fake) createUnordered(context.Context, string) (bool, error) { return f.unordered, nil }
func (f *fake) read(context.Context, string, int64) error {
	time.Sleep(time.Millisecond)
	return nil
}
func (f *fake) stream(ctx context.Context, table string, started func(), pass func(change)) error {
	f.mu.Lock()
	if f.pass == nil {
		f.pass = map[string]func(change){}
	}
	f.pass[table] = pass
	f.mu.Unlock()
	started()
	if f.streams != nil && table == streamTable {
		return f.streams
	}
	<-ctx.Done()
	return ctx.Err()
}

func TestMeasure(t *testing.T) {
	cfg := config{writers: 1, warm: 20 * time.Millisecond, load: 100, phase: 50 * time.Millisecond, rate: 100, steady: 100 * time.Millisecond}
	r, err := measure(t.Context(), &fake{unordered: true}, cfg)
	require.NoError(t, err)
	for _, k := range []string{"plain SELECT", "plain INSERT", "plain UPDATE", "plain DELETE", "plain mixed", "plain read p99", "plain write p99", "cdc INSERT", "cdc UPDATE", "cdc DELETE", "transactions", "transaction p99", "mixed transactions", "mixed transaction p99", "unordered INSERT", "unordered UPDATE", "unordered DELETE", "unordered write p99", "unordered late p99", "write p99", "late p99"} {
		require.Positive(t, r[k], k)
	}
	// A stream that breaks is what is reported, not what that interrupted.
	_, err = measure(t.Context(), &fake{streams: errors.New("broken")}, cfg)
	require.ErrorContains(t, err, "the stream of cdc ended: broken")
}

func TestMissingChange(t *testing.T) {
	old := changeWait
	changeWait = 200 * time.Millisecond
	defer func() { changeWait = old }()
	cfg := config{writers: 1, phase: 50 * time.Millisecond, rate: 100, steady: 100 * time.Millisecond}
	_, err := measure(t.Context(), &fake{skip: 5}, cfg)
	require.ErrorContains(t, err, "INSERT: only")
}

// TestSteadily: the statements under way when the time is over are waited for,
// but not when all is over.
func TestSteadily(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	running, stop := context.WithTimeout(ctx, 50*time.Millisecond)
	defer stop()
	all, err := steadily(ctx, running, 100, func(ctx context.Context, _ int64) error {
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
	_, err = steadily(ctx, ctx, 100, func(ctx context.Context, _ int64) error { <-ctx.Done(); return ctx.Err() })
	require.ErrorIs(t, err, context.Canceled)
}
