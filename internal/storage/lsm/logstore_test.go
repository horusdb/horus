// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

package lsm

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/cockroachdb/pebble/vfs"
	"github.com/stretchr/testify/require"
)

const testLog, otherLog = TableID(900), TableID(901)

func logKey(n int) []byte { return binary.BigEndian.AppendUint64(nil, uint64(n)) }

func logValue(n int) []byte {
	return append(fmt.Appendf(nil, "value %d ", n), bytes.Repeat([]byte{byte(n)}, n%200)...)
}

// readLog returns the numbers of a log's records above after and below
// before, checking their values.
func readLog(t *testing.T, e *Engine, log TableID, after, before []byte) []int {
	t.Helper()
	var out []int
	require.NoError(t, e.ReadLog(log, after, before, func(k, v []byte) bool {
		n := int(binary.BigEndian.Uint64(k))
		require.Equal(t, logValue(n), v)
		out = append(out, n)
		return true
	}))
	return out
}

func openLogEngine(t *testing.T, fs vfs.FS) *Engine {
	t.Helper()
	e, err := Open("db", &Options{FS: fs, WALSegmentSize: 32 << 10, WALSyncPeriod: -1})
	require.NoError(t, err)
	return e
}

func keptSegments(t *testing.T, fs vfs.FS) (wals, indexes int) {
	names, _ := fs.List("db/" + logDirName)
	for _, n := range names {
		switch {
		case strings.HasSuffix(n, ".wal"):
			wals++
		case strings.HasSuffix(n, ".idx"):
			indexes++
		}
	}
	return wals, indexes
}

// TestLog checks that log records written out of order, and some twice, are
// read in order and once, from any place, while segments come and go, after
// restarts, and with indexes and memory lost.
func TestLog(t *testing.T) {
	fs := vfs.NewMem()
	e := openLogEngine(t, fs)
	mustTable(t, e)
	rng := rand.New(rand.NewPCG(1, 0))
	const n = 4000
	order := make([]int, 0, n+n/10)
	for i := range n {
		order = append(order, i)
		if i%10 == 0 {
			order = append(order, rng.IntN(i+1)) // again
		}
	}
	// Nearly in order, but for a part that comes last (a moved log).
	for i := range order {
		j := min(len(order)-1, i+rng.IntN(20))
		order[i], order[j] = order[j], order[i]
	}
	order = append(slices.Clone(order[len(order)/3:]), order[:len(order)/3]...)
	written := map[int]bool{}
	check := func() {
		t.Helper()
		var want []int
		for i := range n {
			if written[i] {
				want = append(want, i)
			}
		}
		require.Equal(t, want, readLog(t, e, testLog, nil, nil))
		for range 5 {
			a, b := rng.IntN(n), rng.IntN(n)
			var some []int
			for _, i := range want {
				if a < i && i < b {
					some = append(some, i)
				}
			}
			require.Equal(t, some, readLog(t, e, testLog, logKey(a), logKey(b)))
		}
	}
	for i, k := range order {
		b := NewBatch()
		b.Put(1, []byte(fmt.Sprint("k", k)), cellRow(1, "v", false))
		b.Log(testLog, logKey(k), logValue(k))
		if k%3 == 0 {
			b.Log(otherLog, logKey(k), logValue(k))
		}
		require.NoError(t, e.Apply(b, nil))
		written[k] = true
		switch i % 1000 {
		case 300:
			check()
		case 500:
			require.NoError(t, e.Flush()) // the segments become obsolete
			check()
		case 800:
			require.NoError(t, e.Close())
			if i > 2000 { // indexes lost, or torn
				names, _ := fs.List("db/" + logDirName)
				for j, name := range names {
					if strings.HasSuffix(name, ".idx") {
						f, err := fs.Create("db/"+logDirName+"/"+name, vfs.WriteCategoryUnspecified)
						require.NoError(t, err)
						if j%2 == 0 {
							_, _ = f.Write([]byte("torn index"))
						}
						require.NoError(t, f.Close())
					}
				}
			}
			e = openLogEngine(t, fs)
			check()
		}
	}
	check()
	require.Len(t, readLog(t, e, otherLog, nil, nil), (n+2)/3)
	require.Empty(t, readLog(t, e, 77, nil, nil))
	require.NoError(t, e.Close())
	wals, indexes := keptSegments(t, fs)
	require.Greater(t, wals, 10)
	require.Equal(t, wals, indexes)
	e = openLogEngine(t, fs)
	defer e.Close()
	v, err := e.Table(1)
	require.NoError(t, err)
	require.NotNil(t, v)
	check()
}

// TestLogMemory reads segments from their files, not from memory.
func TestLogMemory(t *testing.T) {
	fs := vfs.NewMem()
	e := openLogEngine(t, fs)
	defer e.Close()
	var want []int
	for i := range 3000 {
		// Six writers, each in order: every segment overlaps five others.
		k := (i%6)*500 + i/6
		b := NewBatch()
		b.Log(testLog, logKey(k), logValue(k))
		require.NoError(t, e.Apply(b, nil))
		want = append(want, i)
	}
	e.logs.wg.Wait()
	forget := func() {
		e.logs.mu.Lock()
		for _, g := range e.logs.segs {
			g.records = nil
		}
		e.logs.mu.Unlock()
	}
	forget()
	require.Equal(t, want, readLog(t, e, testLog, nil, nil))
	// A read near the end needs few segments.
	forget()
	require.Equal(t, []int{2999}, readLog(t, e, testLog, logKey(2998), nil))
	loaded := 0
	for _, g := range e.logs.segs {
		if g.records != nil {
			loaded++
		}
	}
	require.LessOrEqual(t, loaded, len(e.logs.segs)/2+1)
	// Stopping early.
	calls := 0
	require.NoError(t, e.ReadLog(testLog, nil, nil, func(_, _ []byte) bool { calls++; return calls < 3 }))
	require.Equal(t, 3, calls)
}

// TestLogDrop checks what is kept, and that only segments whose records are
// all expired go.
func TestLogDrop(t *testing.T) {
	fs := vfs.NewMem()
	e := openLogEngine(t, fs)
	mustTable(t, e)
	pad := cellRow(1, strings.Repeat("x", 1000), false)
	put := func(log bool, i int) {
		b := NewBatch()
		b.Put(1, logKey(i), pad)
		if log {
			b.Log(testLog, logKey(i), logValue(i))
		}
		require.NoError(t, e.Apply(b, nil))
	}
	for i := range 500 {
		put(false, i)
	}
	require.NoError(t, e.Flush())
	wals, _ := keptSegments(t, fs)
	require.Zero(t, wals, "segments without log records are not kept")
	require.Zero(t, e.LogBytes())
	for i := range 500 {
		put(true, i)
	}
	require.NoError(t, e.Flush())
	e.logs.wg.Wait()
	before, _ := keptSegments(t, fs)
	require.Greater(t, before, 5)
	require.Positive(t, e.LogBytes())
	drop := func(e *Engine, below int) {
		require.NoError(t, e.DropLogs(func(log TableID, last []byte) bool {
			require.Equal(t, testLog, log)
			return bytes.Compare(last, logKey(below)) < 0
		}))
	}
	drop(e, 0)
	require.Len(t, readLog(t, e, testLog, nil, nil), 500)
	drop(e, 250)
	after, indexes := keptSegments(t, fs)
	require.Less(t, after, before)
	require.Equal(t, after, indexes)
	left := readLog(t, e, testLog, nil, nil)
	require.LessOrEqual(t, left[0], 250)
	require.Greater(t, left[0], 200)
	require.Equal(t, 499, left[len(left)-1])
	require.NoError(t, e.Close())

	// Dropped ones stay so, and a dropped log does not hinder replay.
	e = openLogEngine(t, fs)
	defer e.Close()
	require.Equal(t, left, readLog(t, e, testLog, nil, nil))
	e.logs.wg.Wait()
	drop(e, 1000)
	require.Empty(t, readLog(t, e, testLog, nil, nil))
	wals, indexes = keptSegments(t, fs)
	require.Zero(t, wals+indexes)
	tb, err := e.Table(1)
	require.NoError(t, err)
	it, err := tb.NewIter(nil, nil)
	require.NoError(t, err)
	rows := 0
	for ok := it.First(); ok; ok = it.Next() {
		rows++
	}
	require.NoError(t, it.Close())
	require.Equal(t, 500, rows)
}

// TestLogCrash checks that a crash loses no synced record, and keeps a
// record exactly if its batch's row.
func TestLogCrash(t *testing.T) {
	for seed := range uint64(20) {
		fs := vfs.NewCrashableMem()
		e := openLogEngine(t, fs)
		mustTable(t, e)
		rng := rand.New(rand.NewPCG(seed, 0))
		n, synced := 100+rng.IntN(1500), 0
		for i := range n {
			b := NewBatch()
			b.Put(1, logKey(i), cellRow(1, string(logValue(i)), false))
			b.Log(testLog, logKey(i), logValue(i))
			require.NoError(t, e.Apply(b, nil))
			if rng.IntN(100) == 0 {
				require.NoError(t, e.SyncWAL())
				synced = i + 1
			}
			if rng.IntN(400) == 0 {
				require.NoError(t, e.Flush())
			}
		}
		crashed := fs.CrashClone(vfs.CrashCloneCfg{UnsyncedDataPercent: 50, RNG: rng})
		require.NoError(t, e.Close())
		e = openLogEngine(t, crashed)
		got := readLog(t, e, testLog, nil, nil)
		require.GreaterOrEqual(t, len(got), synced, "seed %d", seed)
		tb, err := e.Table(1)
		require.NoError(t, err)
		it, err := tb.NewIter(nil, nil)
		require.NoError(t, err)
		var rows []int
		for ok := it.First(); ok; ok = it.Next() {
			rows = append(rows, int(binary.BigEndian.Uint64(it.Key())))
		}
		require.NoError(t, it.Close())
		require.Equal(t, rows, got, "seed %d", seed)
		require.NoError(t, e.Close())
	}
}

// TestLogConcurrent reads the end of a log while it grows: a record is seen
// once Apply has returned.
func TestLogConcurrent(t *testing.T) {
	e := openLogEngine(t, vfs.NewMem())
	defer e.Close()
	const n = 5000
	var wg sync.WaitGroup
	applied := make(chan int, n)
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer close(applied)
		for i := range n {
			b := NewBatch()
			b.Log(testLog, logKey(i), logValue(i))
			if err := e.Apply(b, nil); err != nil {
				t.Error(err)
				return
			}
			applied <- i
		}
	}()
	next := 0
	for i := range applied {
		if i < next {
			continue
		}
		var after []byte
		if next > 0 {
			after = logKey(next - 1)
		}
		for _, got := range readLog(t, e, testLog, after, nil) {
			require.Equal(t, next, got)
			next++
		}
		require.Greater(t, next, i)
	}
	wg.Wait()
	require.Equal(t, n, next)
}

func mustTable(t *testing.T, e *Engine) {
	t.Helper()
	_, err := e.CreateTable(1)
	require.NoError(t, err)
}

// TestLogRepeated reads records that are in more segments than a reader
// keeps open, as a node that crashes again and again leaves.
func TestLogRepeated(t *testing.T) {
	fs := vfs.NewMem()
	var want []int
	for i := range 3 * logMaxOpen {
		e := openLogEngine(t, fs)
		b := NewBatch()
		for k := range 20 {
			b.Log(testLog, logKey(k), logValue(k))
		}
		b.Log(testLog, logKey(100+i), logValue(100+i))
		require.NoError(t, e.Apply(b, nil))
		require.NoError(t, e.Close())
		if i == 0 {
			for k := range 20 {
				want = append(want, k)
			}
		}
		want = append(want, 100+i)
	}
	e := openLogEngine(t, fs)
	defer e.Close()
	require.Equal(t, want, readLog(t, e, testLog, nil, nil))
}

// TestLogDropOldest checks that segments deleted to make room are the oldest
// that may be, that rows not flushed are not lost with them, and that what
// is missing is known, also after a restart.
func TestLogDropOldest(t *testing.T) {
	fs := vfs.NewMem()
	e := openLogEngine(t, fs)
	mustTable(t, e)
	write := func(from, to int) {
		for k := from; k < to; k++ {
			b := NewBatch()
			b.Put(1, []byte(fmt.Sprint("k", k)), cellRow(1, "v", false))
			b.Log(testLog, logKey(k), logValue(k))
			if k < 100 {
				b.Log(otherLog, logKey(k), logValue(k))
			}
			require.NoError(t, e.Apply(b, nil))
		}
	}
	any := func(TableID, []byte) bool { return true }
	always := func() bool { return true }
	write(0, 2000)
	freed, err := e.DropOldestLogs(always, func(TableID, []byte) bool { return false })
	require.NoError(t, err)
	require.Zero(t, freed)
	require.Nil(t, e.LogFloor(testLog))

	require.NoError(t, e.Flush())
	write(2000, 2010) // to a segment of its own
	e.logs.wg.Wait()
	before, _ := keptSegments(t, fs)
	require.Greater(t, before, 4)
	left := 3
	_, err = e.DropOldestLogs(func() bool { left--; return left >= 0 }, any)
	require.NoError(t, err)
	wals, indexes := keptSegments(t, fs)
	require.Equal(t, before-3, wals)
	require.Equal(t, wals, indexes)
	check := func() {
		t.Helper()
		floor := int(binary.BigEndian.Uint64(e.LogFloor(testLog)))
		require.Greater(t, floor, 99)
		require.Equal(t, logKey(99), e.LogFloor(otherLog))
		kept := readLog(t, e, testLog, nil, nil)
		require.Equal(t, floor+1, kept[0])
		require.Len(t, kept, 2010-floor-1)
	}
	check()
	// Only those that may be.
	limit := binary.BigEndian.Uint64(e.LogFloor(testLog)) + 1
	freed, err = e.DropOldestLogs(always, func(_ TableID, last []byte) bool { return binary.BigEndian.Uint64(last) < limit })
	require.NoError(t, err)
	require.Zero(t, freed)
	require.NoError(t, e.Close())
	e = openLogEngine(t, fs)
	check()
	require.NoError(t, e.RaiseLogFloor(testLog, logKey(1)))
	check()
	require.NoError(t, e.RaiseLogFloor(testLog, logKey(5000)))
	require.NoError(t, e.Close())
	e = openLogEngine(t, fs)
	require.Equal(t, logKey(5000), e.LogFloor(testLog))
	require.NoError(t, e.Close())
}

// TestLogDropOldestUnflushed: segments that the commit log keeps for a few
// rows not flushed yet are deleted too, and no row is lost.
func TestLogDropOldestUnflushed(t *testing.T) {
	fs := vfs.NewMem()
	e := openLogEngine(t, fs)
	mustTable(t, e)
	tbl, err := e.Table(1)
	require.NoError(t, err)
	for k := range 2000 {
		b := NewBatch()
		b.Put(1, []byte(fmt.Sprintf("k%04d", k)), cellRow(1, "v", false))
		b.Log(testLog, logKey(k), logValue(k))
		require.NoError(t, e.Apply(b, nil))
	}
	e.logs.wg.Wait()
	before := e.LogBytes()
	freed, err := e.DropOldestLogs(func() bool { return true }, func(TableID, []byte) bool { return true })
	require.NoError(t, err)
	require.Greater(t, freed, before/2)
	require.NotNil(t, e.LogFloor(testLog))
	require.Len(t, rawRows(t, tbl), 2000)
	require.NoError(t, e.Close())
	e = openLogEngine(t, fs)
	tbl, err = e.Table(1)
	require.NoError(t, err)
	require.Len(t, rawRows(t, tbl), 2000)
	require.NoError(t, e.Close())
}
