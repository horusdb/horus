// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

package lsm

import (
	"bytes"
	"container/heap"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"maps"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/vfs"
)

// Log records: entries of a batch that are written to the commit log and
// nowhere else (Batch.Log), atomically with the batch's rows. Change data
// capture reads its changes from them.
//
// A commit log segment is normally gone once every table has flushed what it
// holds. One with log records is also hard-linked into the cdc_raw directory
// when the engine moves on from it, as Cassandra does with cdc = true, and
// stays there, with everything else written meanwhile, until DropLogs finds
// all its records expired, or DropOldestLogs deletes it to make room. The
// latter leaves, for each log, the last key it deleted (LogFloor): what is
// below it may be missing.
//
// A log's records are read in the order of their keys, which is not the
// order they were written in: ReadLog merges the segments, each sorted in
// memory. Those of the segment being written are always in memory (its file
// may lack the last ones). An older segment is read from its file when
// needed, and an index beside it (NNNNNN.idx) tells which keys it holds, so
// that only the segments a reader needs are read.

const (
	logDirName = "cdc_raw"
	// logFloorsName is the file in it that holds the logs' floors.
	logFloorsName = "floors"
	// logBlockSize is how many bytes of sorted records an index entry
	// covers.
	logBlockSize = 64 << 10
	// logCacheSize is how many bytes of older segments' records stay in
	// memory after they were read.
	logCacheSize = 64 << 20
	// logMaxOpen is how many segments one reader keeps in memory at once,
	// whatever the cache does.
	logMaxOpen = 4
)

// ErrLogDropped is what ReadLog fails with when a segment it needs was
// dropped meanwhile.
var ErrLogDropped = errors.New("lsm: a commit log segment was dropped while it was read")

var errBadLogIndex = errors.New("lsm: bad log index")

// logBlock is the first and last key of a run of a segment's records.
type logBlock struct{ first, last []byte }

type (
	logRecords map[TableID]*memTable
	logIndex   map[TableID][]logBlock
)

// logSegment is a closed segment that holds log records.
type logSegment struct {
	num uint64
	// index is nil until it is known: such a segment may hold any key.
	index atomic.Pointer[logIndex]
	// size is the segment's size on disk.
	size int64

	// loadMu is held while the file is read, so that it is read once.
	loadMu sync.Mutex

	// Guarded by logStore.mu: the records, if in memory, their size, when
	// they were last used, and whether the segment was dropped.
	records logRecords
	mem     int64
	used    uint64
	dropped bool
}

type logStore struct {
	fs  vfs.FS
	dir string

	mu sync.Mutex
	// current holds the records of the segment being written. The engine
	// adds to its memtables under commitMu; readers need no lock.
	current    logRecords
	currentMem *atomic.Int64
	segs       []*logSegment // by number
	clock      uint64
	// floors are, by log, the last keys DropOldestLogs deleted.
	floors map[TableID][]byte

	closed atomic.Bool
	wg     sync.WaitGroup // indexing
}

func logIndexName(num uint64) string { return fmt.Sprintf("%06d.idx", num) }

func (s *logStore) path(name string) string { return s.fs.PathJoin(s.dir, name) }

// openLogStore finds the segments kept in dir.
func openLogStore(fs vfs.FS, dir string) (*logStore, error) {
	s := &logStore{fs: fs, dir: dir, current: logRecords{}, currentMem: new(atomic.Int64)}
	if _, err := fs.Stat(dir); err != nil {
		return s, nil // none yet
	}
	names, err := fs.List(dir)
	if err != nil {
		return nil, err
	}
	if slices.Contains(names, logFloorsName) {
		if s.floors, err = s.readFloors(); err != nil {
			return nil, err
		}
	}
	for _, name := range names {
		if kind, num, ok := parseFileName(name); ok && kind == "wal" {
			if err := s.open(num); err != nil {
				return nil, err
			}
		}
	}
	// (A crash while a segment was dropped leaves its index.)
	for _, name := range names {
		if num, ok := strings.CutSuffix(name, ".idx"); ok && !slices.Contains(names, num+".wal") {
			_ = fs.Remove(s.path(name))
		}
	}
	return s, nil
}

// open adds a segment that is in the directory.
func (s *logStore) open(num uint64) error {
	st, err := s.fs.Stat(s.path(walFileName(num)))
	if err != nil {
		return err
	}
	g := &logSegment{num: num, size: st.Size()}
	if x, err := s.readIndex(num); err == nil {
		g.index.Store(&x)
	}
	s.insert(g)
	return nil
}

func (s *logStore) insert(g *logSegment) {
	i, _ := slices.BinarySearchFunc(s.segs, g.num, func(a *logSegment, num uint64) int {
		switch {
		case a.num < num:
			return -1
		case a.num > num:
			return 1
		}
		return 0
	})
	s.segs = slices.Insert(s.segs, i, g)
}

func (s *logStore) has(num uint64) bool {
	return slices.ContainsFunc(s.segs, func(g *logSegment) bool { return g.num == num })
}

// link keeps segment num of the engine's directory, durably.
func (s *logStore) link(engineDir string, num uint64) error {
	if _, err := s.fs.Stat(s.dir); err != nil {
		if err := s.fs.MkdirAll(s.dir, 0o755); err != nil {
			return err
		}
		if err := syncDir(s.fs, engineDir); err != nil {
			return err
		}
	}
	to := s.path(walFileName(num))
	if _, err := s.fs.Stat(to); err == nil {
		return nil // before a restart
	}
	if err := s.fs.Link(s.fs.PathJoin(engineDir, walFileName(num)), to); err != nil {
		return err
	}
	return syncDir(s.fs, s.dir)
}

// add adds a record to those of the current segment. commitMu is held.
func (s *logStore) add(ent batchEntry, seq uint64) {
	s.mu.Lock()
	m := s.current[ent.table]
	if m == nil {
		m = newMemTable(s.currentMem)
		s.current[ent.table] = m
	}
	s.mu.Unlock()
	m.add(ent.key, makeTrailer(seq, ent.kind), ent.value)
}

// holds reports whether the current segment has log records.
func (s *logStore) holds() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.current) > 0
}

// rotate makes the current segment, num, an older one, which link kept.
// commitMu is held, so nothing is being added.
func (s *logStore) rotate(num uint64, size int64) {
	s.mu.Lock()
	s.clock++
	g := &logSegment{num: num, size: size, records: s.current, mem: s.currentMem.Load(), used: s.clock}
	s.current, s.currentMem = logRecords{}, new(atomic.Int64)
	s.insert(g)
	s.wg.Add(1)
	s.mu.Unlock()
	go func() {
		defer s.wg.Done()
		_ = s.ensureIndex(g)
		s.mu.Lock()
		s.evict(g)
		s.mu.Unlock()
	}()
}

// indexAll indexes the segments that a crash left without.
func (s *logStore) indexAll() {
	s.mu.Lock()
	segs := slices.DeleteFunc(slices.Clone(s.segs), func(g *logSegment) bool { return g.index.Load() != nil })
	s.mu.Unlock()
	if len(segs) == 0 {
		return
	}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		for _, g := range segs {
			if s.closed.Load() {
				return
			}
			_ = s.ensureIndex(g) // or else by the reader that needs it
		}
	}()
}

func (s *logStore) close() {
	s.closed.Store(true)
	s.wg.Wait()
}

// load returns a segment's records, from memory or its file.
func (s *logStore) load(g *logSegment) (logRecords, error) {
	get := func() (logRecords, error) {
		s.mu.Lock()
		defer s.mu.Unlock()
		if g.dropped {
			return nil, ErrLogDropped
		}
		if g.records != nil {
			s.clock++
			g.used = s.clock
		}
		return g.records, nil
	}
	if r, err := get(); r != nil || err != nil {
		return r, err
	}
	g.loadMu.Lock()
	defer g.loadMu.Unlock()
	if r, err := get(); r != nil || err != nil {
		return r, err
	}
	var mem atomic.Int64
	r := logRecords{}
	err := replayWAL(s.fs, s.path(walFileName(g.num)), g.num, func(data []byte) error {
		return eachEntry(data, func(seq uint64, ent batchEntry) error {
			if ent.kind != pebble.InternalKeyKindLogData {
				return nil
			}
			m := r[ent.table]
			if m == nil {
				m = newMemTable(&mem)
				r[ent.table] = m
			}
			m.add(ent.key, makeTrailer(seq, ent.kind), ent.value)
			return nil
		})
	})
	s.mu.Lock()
	defer s.mu.Unlock()
	if g.dropped {
		return nil, ErrLogDropped
	}
	if err != nil {
		return nil, err
	}
	s.clock++
	g.records, g.mem, g.used = r, mem.Load(), s.clock
	s.evict(g)
	return r, nil
}

// evict forgets the records of the segments used longest ago, but not of
// keep, while there are more than logCacheSize. mu is held.
func (s *logStore) evict(keep *logSegment) {
	for {
		var total int64
		var oldest *logSegment
		for _, g := range s.segs {
			if g.records == nil {
				continue
			}
			total += g.mem
			if g != keep && (oldest == nil || g.used < oldest.used) {
				oldest = g
			}
		}
		if total <= logCacheSize || oldest == nil {
			return
		}
		oldest.records, oldest.mem = nil, 0
	}
}

// ensureIndex makes the index of a segment that has none.
func (s *logStore) ensureIndex(g *logSegment) error {
	if g.index.Load() != nil {
		return nil
	}
	r, err := s.load(g)
	if err != nil {
		return err
	}
	x := logIndex{}
	for id, m := range r {
		var blocks []logBlock
		size := logBlockSize
		for n := m.first(); n != nil; n = n.next() {
			if size >= logBlockSize {
				blocks = append(blocks, logBlock{first: slices.Clone(n.key)})
				size = 0
			}
			size += len(n.key) + len(n.value)
			if nx := n.next(); size >= logBlockSize || nx == nil {
				blocks[len(blocks)-1].last = slices.Clone(n.key)
			}
		}
		x[id] = blocks
	}
	if !g.index.CompareAndSwap(nil, &x) {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !g.dropped {
		// Only saves reading the segment after a restart, so a failure is
		// not one: a missing or torn index is made again.
		_ = s.writeIndex(g.num, x)
	}
	return nil
}

// An index file is, for each log, its id, its number of blocks and their
// first and last keys, then a CRC-32C of all that.
func (s *logStore) writeIndex(num uint64, x logIndex) error {
	b := binary.AppendUvarint(nil, uint64(len(x)))
	put := func(k []byte) { b = append(binary.AppendUvarint(b, uint64(len(k))), k...) }
	for id, blocks := range x {
		b = binary.AppendUvarint(b, uint64(id))
		b = binary.AppendUvarint(b, uint64(len(blocks)))
		for _, bl := range blocks {
			put(bl.first)
			put(bl.last)
		}
	}
	b = binary.LittleEndian.AppendUint32(b, crc32.Checksum(b, crc32.MakeTable(crc32.Castagnoli)))
	f, err := s.fs.Create(s.path(logIndexName(num)), vfs.WriteCategoryUnspecified)
	if err != nil {
		return err
	}
	_, err = f.Write(b)
	return errors.Join(err, f.Close())
}

func (s *logStore) readIndex(num uint64) (logIndex, error) {
	f, err := s.fs.Open(s.path(logIndexName(num)))
	if err != nil {
		return nil, err
	}
	defer f.Close()
	b, err := io.ReadAll(f)
	if err != nil {
		return nil, err
	}
	if len(b) < 4 {
		return nil, errBadLogIndex
	}
	sum := binary.LittleEndian.Uint32(b[len(b)-4:])
	b = b[:len(b)-4]
	if crc32.Checksum(b, crc32.MakeTable(crc32.Castagnoli)) != sum {
		return nil, errBadLogIndex
	}
	bad := false
	num64 := func() uint64 {
		v, n := binary.Uvarint(b)
		if n <= 0 {
			bad, b = true, nil
			return 0
		}
		b = b[n:]
		return v
	}
	key := func() []byte {
		n := num64()
		if uint64(len(b)) < n {
			bad, b = true, nil
			return nil
		}
		k := b[:n:n]
		b = b[n:]
		return k
	}
	x := logIndex{}
	for logs := num64(); logs > 0 && !bad; logs-- {
		id := TableID(num64())
		for n := num64(); n > 0 && !bad; n-- {
			x[id] = append(x[id], logBlock{first: key(), last: key()})
		}
	}
	if bad {
		return nil, errBadLogIndex
	}
	return x, nil
}

// logSource is where ReadLog is in one segment: at node, or, if that is nil,
// at or before the record key, for which the segment must be read (again).
type logSource struct {
	seg  *logSegment // nil: the current one
	node *memNode
	key  []byte
}

type logSources []*logSource

func (h logSources) Len() int           { return len(h) }
func (h logSources) Less(i, j int) bool { return bytes.Compare(h[i].key, h[j].key) < 0 }
func (h logSources) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *logSources) Push(x any)        { *h = append(*h, x.(*logSource)) }
func (h *logSources) Pop() any {
	x := (*h)[len(*h)-1]
	*h = (*h)[:len(*h)-1]
	return x
}

// Log adds a record to a log: it is written to the commit log only, with the
// batch, and read back with Engine.ReadLog. A log needs no creation; its id
// must not be a table's. A record written again, with the same key, must be
// the same.
func (b *Batch) Log(log TableID, key, value []byte) {
	b.appendEntry(pebble.InternalKeyKindLogData, log, key, value)
}

// ReadLog calls fn with the records of a log whose keys are above after and
// below before (nil: no bound), in the order of the keys, each once, until
// fn returns false. Every batch applied before the call is seen. The slices
// fn gets stay valid, and must not be changed.
func (e *Engine) ReadLog(log TableID, after, before []byte, fn func(key, value []byte) bool) error {
	return e.logs.read(log, after, before, fn)
}

func (s *logStore) read(log TableID, after, before []byte, fn func(key, value []byte) bool) error {
	below := func(k []byte) bool { return before == nil || bytes.Compare(k, before) < 0 }
	// seek is the first record of m above after and at or after key.
	seek := func(m *memTable, key []byte) *memNode {
		if m == nil {
			return nil
		}
		if bytes.Compare(key, after) < 0 {
			key = after
		}
		n := m.seekGE(key, ^uint64(0))
		for n != nil && after != nil && bytes.Equal(n.key, after) {
			n = n.next()
		}
		return n
	}

	var h logSources
	s.mu.Lock()
	segs := slices.Clone(s.segs)
	current := s.current[log]
	s.mu.Unlock()
	if n := seek(current, nil); n != nil && below(n.key) {
		h = append(h, &logSource{node: n, key: n.key})
	}
	for _, g := range segs {
		x := g.index.Load()
		if x == nil {
			h = append(h, &logSource{seg: g})
			continue
		}
		blocks := (*x)[log]
		i := sort.Search(len(blocks), func(i int) bool { return after == nil || bytes.Compare(blocks[i].last, after) > 0 })
		if i < len(blocks) && below(blocks[i].first) {
			h = append(h, &logSource{seg: g, key: blocks[i].first})
		}
	}
	heap.Init(&h)
	var last []byte
	for len(h) > 0 {
		src := h[0]
		if src.node == nil {
			r, err := s.load(src.seg)
			if err != nil {
				return err
			}
			src.node = seek(r[log], src.key)
		} else {
			if last == nil || !bytes.Equal(src.key, last) {
				last = src.key
				if !fn(src.node.key, src.node.value) {
					return nil
				}
			}
			src.node = src.node.next()
		}
		if src.node == nil || !below(src.node.key) {
			heap.Pop(&h)
			continue
		}
		src.key = src.node.key
		heap.Fix(&h, 0)
		// Let go of the segment needed last, past logMaxOpen; never of the
		// next, or segments with the same record would take turns forever.
		var open int
		var far *logSource
		for _, o := range h {
			if o.seg != nil && o.node != nil {
				if open++; o != h[0] && (far == nil || bytes.Compare(o.key, far.key) > 0) {
					far = o
				}
			}
		}
		if open > logMaxOpen {
			far.key, far.node = slices.Clone(far.key), nil
		}
	}
	return nil
}

// DropLogs deletes the kept segments of which expired returns true for every
// log they hold records of, given the last key of each.
func (e *Engine) DropLogs(expired func(log TableID, last []byte) bool) error {
	s := e.logs
	s.mu.Lock()
	defer s.mu.Unlock()
	var errs []error
	s.segs = slices.DeleteFunc(s.segs, func(g *logSegment) bool {
		x := g.index.Load()
		if x == nil {
			return false // not indexed yet
		}
		for id, blocks := range *x {
			if !expired(id, blocks[len(blocks)-1].last) {
				return false
			}
		}
		if err := s.remove(g); err != nil {
			errs = append(errs, err)
			return false
		}
		return true
	})
	return errors.Join(errs...)
}

// remove deletes a segment's files. mu is held.
func (s *logStore) remove(g *logSegment) error {
	// The segment first: without it the index is garbage, which the next
	// start removes.
	if err := s.fs.Remove(s.path(walFileName(g.num))); err != nil {
		return err
	}
	_ = s.fs.Remove(s.path(logIndexName(g.num)))
	g.dropped, g.records = true, nil
	return nil
}

// DropOldestLogs deletes kept segments, the oldest first, for as long as more
// returns true, but only those of which may returns true for every log they
// hold records of, given the last key of each. It returns their size. The
// logs' floors rise first, durably.
//
// Deleting a segment whose rows are not all flushed frees nothing: the commit
// log has it too. One table that is seldom written to can hold up all the
// segments since, so the tables are flushed then.
func (e *Engine) DropOldestLogs(more func() bool, may func(log TableID, last []byte) bool) (freed int64, err error) {
	live := func(num uint64) bool {
		e.mu.Lock()
		defer e.mu.Unlock()
		return slices.ContainsFunc(e.mu.walSegs, func(w walSegment) bool { return w.num == num })
	}
	flushed := false
	s := e.logs
	s.mu.Lock()
	segs := slices.Clone(s.segs)
	s.mu.Unlock()
	for _, g := range segs {
		x := g.index.Load()
		if x == nil {
			continue
		}
		last := map[TableID][]byte{}
		for id, blocks := range *x {
			if k := blocks[len(blocks)-1].last; may(id, k) {
				last[id] = k
			}
		}
		if len(last) < len(*x) {
			continue
		}
		if !more() {
			break
		}
		if live(g.num) {
			if flushed {
				continue // the one written to
			}
			if err := e.Flush(); err != nil {
				return freed, err
			}
			if flushed = true; live(g.num) {
				continue
			}
		}
		if err := s.dropAt(g, last); err != nil {
			return freed, err
		}
		freed += g.size
	}
	return freed, nil
}

// dropAt deletes a segment, given the last keys of its logs.
func (s *logStore) dropAt(g *logSegment, last map[TableID][]byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if g.dropped {
		return nil
	}
	if err := s.raise(last); err != nil {
		return err
	}
	if err := s.remove(g); err != nil {
		return err
	}
	s.segs = slices.DeleteFunc(s.segs, func(o *logSegment) bool { return o == g })
	return nil
}

// LogFloor returns the key up to which records of a log may be missing,
// deleted to make room; nil if none are. To know that a read missed none,
// look after it.
func (e *Engine) LogFloor(log TableID) []byte {
	e.logs.mu.Lock()
	defer e.logs.mu.Unlock()
	return e.logs.floors[log]
}

// RaiseLogFloor records, durably, that records of a log up to key may be
// missing.
func (e *Engine) RaiseLogFloor(log TableID, key []byte) error {
	e.logs.mu.Lock()
	defer e.logs.mu.Unlock()
	return e.logs.raise(map[TableID][]byte{log: key})
}

// raise raises floors to keys, if they are lower. mu is held.
func (s *logStore) raise(keys map[TableID][]byte) error {
	floors := map[TableID][]byte{}
	maps.Copy(floors, s.floors)
	changed := false
	for id, k := range keys {
		if bytes.Compare(k, floors[id]) > 0 {
			floors[id], changed = slices.Clone(k), true
		}
	}
	if !changed {
		return nil
	}
	if err := s.writeFloors(floors); err != nil {
		return err
	}
	s.floors = floors
	return nil
}

// The floors' file is, for each log, its id and its floor, then a CRC-32C of
// all that. It is replaced whole.
func (s *logStore) writeFloors(floors map[TableID][]byte) error {
	var b []byte
	for id, k := range floors {
		b = binary.AppendUvarint(b, uint64(id))
		b = append(binary.AppendUvarint(b, uint64(len(k))), k...)
	}
	b = binary.LittleEndian.AppendUint32(b, crc32.Checksum(b, crc32.MakeTable(crc32.Castagnoli)))
	if err := s.fs.MkdirAll(s.dir, 0o755); err != nil {
		return err
	}
	tmp := s.path(logFloorsName + ".tmp")
	f, err := s.fs.Create(tmp, vfs.WriteCategoryUnspecified)
	if err != nil {
		return err
	}
	_, err = f.Write(b)
	if err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	if err := s.fs.Rename(tmp, s.path(logFloorsName)); err != nil {
		return err
	}
	return syncDir(s.fs, s.dir)
}

func (s *logStore) readFloors() (map[TableID][]byte, error) {
	f, err := s.fs.Open(s.path(logFloorsName))
	if err != nil {
		return nil, err
	}
	defer f.Close()
	b, err := io.ReadAll(f)
	if err != nil {
		return nil, err
	}
	bad := fmt.Errorf("lsm: bad file %s", s.path(logFloorsName))
	if len(b) < 4 {
		return nil, bad
	}
	sum := binary.LittleEndian.Uint32(b[len(b)-4:])
	b = b[:len(b)-4]
	if crc32.Checksum(b, crc32.MakeTable(crc32.Castagnoli)) != sum {
		return nil, bad
	}
	floors := map[TableID][]byte{}
	for len(b) > 0 {
		id, n := binary.Uvarint(b)
		if n <= 0 {
			return nil, bad
		}
		size, m := binary.Uvarint(b[n:])
		if m <= 0 || uint64(len(b)-n-m) < size {
			return nil, bad
		}
		b = b[n+m:]
		floors[TableID(id)] = slices.Clone(b[:size])
		b = b[size:]
	}
	return floors, nil
}

// LogBytes is the size of the commit log segments kept for their log
// records, with all else they hold.
func (e *Engine) LogBytes() int64 {
	s := e.logs
	s.mu.Lock()
	defer s.mu.Unlock()
	var n int64
	for _, g := range s.segs {
		n += g.size
	}
	return n
}
