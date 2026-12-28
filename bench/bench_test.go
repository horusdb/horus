// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"vitess.io/vitess/go/vt/proto/query"
)

func TestNote(t *testing.T) {
	at := time.UnixMicro(1798353496545378)
	n := note("cdc", at)
	require.Len(t, n, noteSize)
	got, ok := noteTime(n)
	require.True(t, ok)
	require.True(t, at.Equal(got))
	for _, s := range []string{"", "@c", n[:markSize-1], "x" + n[1:], "@c" + strings.Repeat("z", 16) + "."} {
		_, ok := noteTime(s)
		require.False(t, ok, s)
	}
}

// TestFindNotes: only those of the table, within the part that is asked for.
func TestFindNotes(t *testing.T) {
	at := time.UnixMicro(1798353496545378)
	mine, other := note("cdc", at), note("warm", at)
	log := "@c" + mine + "\x00\x03new..." + other + "\x00\x03new" + mine + "@@c" + mine
	f := filepath.Join(t.TempDir(), "segment")
	require.NoError(t, os.WriteFile(f, []byte(log), 0o644))
	find := func(from, to int) (out []kind) {
		require.NoError(t, findNotes(f, int64(from), int64(to), "cdc", func(c change) {
			require.Equal(t, mine, c.note)
			out = append(out, c.kind)
		}))
		return out
	}
	require.Equal(t, []kind{inserted, updated, updated}, find(0, len(log)))
	require.Equal(t, []kind{updated, updated}, find(10, len(log)))
	require.Equal(t, []kind{inserted}, find(0, 300))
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

func TestReport(t *testing.T) {
	r := &report{cfg: config{rate: 500, expire: 5000}, rounds: 2}
	pr, main := target{name: "This PR", nodes: 1, horus: true}, target{name: "main", nodes: 1, horus: true}
	r.add(pr, result{"cdc INSERT": 1300, "cdc UPDATE": 900, "late p50": 40, "write p50": 1}, nil)
	r.add(main, result{"cdc INSERT": 1000, "cdc UPDATE": 1000, "late p50": 20, "write p50": 2}, nil)
	r.add(pr, result{"cdc INSERT": 1300, "cdc UPDATE": 1300, "late p50": 40, "write p50": 1}, nil)
	r.add(main, result{"cdc INSERT": 1000, "cdc UPDATE": 1000, "late p50": 20, "write p50": 2}, nil)
	r.add(target{name: "Cassandra", nodes: 1}, result{"cdc INSERT": 2000}, errors.New("it `broke`\nand more"))
	text := r.markdown()
	for _, l := range []string{
		"| With CDC: writes per second at full speed, while a consumer reads the changes | This PR | main | Difference | Cassandra |\n|---|--:|--:|--:|--:|\n",
		"| `INSERT` | 1300 | 1000 | **+30%** better | 2000 |\n",
		"| `UPDATE` | 1100 | 1000 | +10% | – |\n", // within what the rounds differ by
		"| From the write to its change, median | 40 ms | 20 ms | **+100%** worse | – |\n",
		"| Write, median | 1.0 ms | 2.0 ms | **-50%** better | – |\n",
		"| From the expiry to the last change | – | – | – | – |\n",
		"**Cassandra (1 node(s)) failed:** `it 'broke'`\n",
	} {
		require.Contains(t, text, l)
	}
	require.True(t, strings.HasPrefix(text, marker))
	require.NotContains(t, text, "three nodes")
	require.NotContains(t, text, "%!")
}

// fake is a system whose stream can fail, or miss changes.
type fake struct {
	pass    func(change)
	streams error
	skip    int64
	made    atomic.Int64
}

func (f *fake) start(context.Context) error                      { return nil }
func (f *fake) stop()                                            {}
func (f *fake) create(context.Context, string, bool, bool) error { return nil }
func (f *fake) purge(context.Context, string) error              { return nil }
func (f *fake) tells(kind) bool                                  { return true }
func (f *fake) send(table string, c change) error {
	time.Sleep(time.Millisecond)
	if table != streamTable || f.pass == nil {
		return nil
	}
	if f.made.Add(1) != f.skip {
		f.pass(c)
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
func (f *fake) read(context.Context, string, int64) error {
	time.Sleep(time.Millisecond)
	return nil
}
func (f *fake) stream(ctx context.Context, _ string, started func(), pass func(change)) error {
	f.pass = pass
	started()
	if f.streams != nil {
		return f.streams
	}
	<-ctx.Done()
	return ctx.Err()
}

func TestMeasure(t *testing.T) {
	cfg := config{writers: 1, warm: 20 * time.Millisecond, phase: 50 * time.Millisecond, rate: 100, steady: 100 * time.Millisecond}
	r, err := measure(t.Context(), &fake{}, cfg)
	require.NoError(t, err)
	for _, k := range []string{"plain SELECT", "plain INSERT", "plain UPDATE", "plain DELETE", "plain mixed", "plain read p99", "plain write p99", "cdc INSERT", "cdc UPDATE", "cdc DELETE", "write p99", "late p99"} {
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
