// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

package db

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/datastax/go-cassandra-native-protocol/primitive"

	"github.com/horusdb/horus/internal/accord"
	"github.com/horusdb/horus/internal/cluster"
	"github.com/horusdb/horus/internal/storage/lsm"
	"github.com/horusdb/horus/internal/storage/row"
)

// Values that expire (USING TTL) are changes too: nobody makes them, so the
// nodes do, soon after (docs/cdc.md, "Rows that expire").
//
// The transaction that records it (expireMode) reads the rows, like any that
// changes them, writes tombstones for the cells that expired, with these cells'
// own timestamps (or one for the row, if it has no other), and records the
// change. So a cell without a tombstone is one
// whose end no change has recorded, whatever the clock says: that is what
// "before" is made of (recordedCell). A write that comes to the row between the
// two records both at once.
//
// To know what is due, each replica keeps notes: for each row it stores, the
// times its cells expire. They are written with the row (applyLogged), or found
// by reading what came as files (scan), and are nobody else's: each replica
// deletes its own once it sees that the row has nothing left to record. The
// first replica of a range that is up makes the transactions, and the others
// only if it does not.
//
// The table keeps expired values until then (keptFrom): a compaction would
// drop them otherwise, and with them what "before" is.

const (
	expireMode = "expire"
	// expiryTables + a table's CDC log is the engine table with its notes:
	//
	//	key   := time (8 bytes, seconds) | key of the row
	//	value := a cell with a timestamp
	//
	// and under expiryScanned a mark that they are complete.
	expiryTables lsm.TableID = 1 << 41

	expiryInterval = time.Second
	// expiryTurn is how long after a replica that is up the next one makes the
	// transaction, if it is not recorded. Long: the first one may have many to
	// make, and all would make the same ones.
	expiryTurn = 300 // seconds
	// expiryChunk is how many notes, or rows, are read at once.
	expiryChunk = 1000
	// expiryWorkers is how many transactions a node makes at a time.
	expiryWorkers = 32
)

var expiryScanned = append(expiryKey(math.MaxInt64, nil), "scanned"...)

func expiryKey(at int64, key []byte) []byte {
	return append(binary.BigEndian.AppendUint64(nil, uint64(at)), key...)
}

// recordedCell reports whether a cell of t is there as far as the changes
// recorded tell: neither deleted nor recorded as expired. (Those that expired
// before the table captured its changes never are.)
func recordedCell(t *Table, c *row.Cell) bool {
	return !c.IsTombstone() && (!c.IsExpiring() || c.LocalDeletionTime > t.CDCStart.At/1e6)
}

type expiredRow struct {
	suffix []byte
	row    *row.Row
}

// lostColumn reports whether one of the cells is of a column, not the row's
// marker nor of a column dropped since.
func lostColumn(t *Table, cells []row.Cell) bool {
	return slices.ContainsFunc(cells, func(c row.Cell) bool { return c.Column != 0 && t.byID[c.Column] != nil })
}

func rowRanges(suffixes [][]byte) []keyRange {
	var out []keyRange
	for _, s := range suffixes {
		out = append(out, keyRange{start: s, point: true})
	}
	return out
}

// cdcExpiry is what a node knows of its notes.
type cdcExpiry struct {
	d *DB
	// clock gives notes their timestamps: a deleted one that is written again
	// is newer.
	clock atomic.Int64
	work  chan struct{} // expiryWorkers
	// paused records nothing (for tests).
	paused atomic.Bool

	mu   sync.Mutex // (taken with the engine's locks held: see keptFrom)
	logs map[lsm.TableID]*logExpiry
	seq  uint64
}

// logExpiry is that of a table's CDC log.
type logExpiry struct {
	// low: every cell that expired before it is recorded.
	low int64
	// applying are the times noted by writes not applied yet, and applied the
	// lowest of those applied since the last pass began: low is not raised
	// above them.
	applying map[uint64]int64
	applied  int64

	// complete: there is a note for every cell that expires. If not, unread
	// are the key ranges where some may miss.
	complete bool
	unread   []lsmRange
	// importing counts the imports going on.
	importing int

	loaded bool
	// scanMu orders what changes complete, and its mark.
	scanMu            sync.Mutex
	passing, scanning atomic.Bool
}

// lsmRange is a range of keys, [lo, hi).
type lsmRange struct{ lo, hi []byte }

func newCDCExpiry(d *DB) *cdcExpiry {
	x := &cdcExpiry{d: d, work: make(chan struct{}, expiryWorkers), logs: map[lsm.TableID]*logExpiry{}}
	x.clock.Store(time.Now().UnixMicro())
	return x
}

// logLocked returns what is known of a log's notes.
func (x *cdcExpiry) logLocked(log lsm.TableID) *logExpiry {
	l := x.logs[log]
	if l == nil {
		l = &logExpiry{applying: map[uint64]int64{}, applied: math.MaxInt64}
		x.logs[log] = l
	}
	return l
}

// keptFrom returns the time from which the cells that expire in a table's
// storage are kept, though they have expired (lsm.TableOptions.KeepExpired).
func (x *cdcExpiry) keptFrom(storage lsm.TableID) int64 {
	s := x.d.schema.Load()
	t := s.byStorage[storage]
	switch {
	case t == nil && s.endedBy[storage] != nil:
		return 0 // the last transactions may read it, soon freed
	case t == nil || t.CDCLog == 0:
		return math.MaxInt64
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	if l := x.logs[t.CDCLog]; l != nil && l.complete {
		return l.low
	}
	return 0
}

// table returns the engine table of a log's notes, made if there is none
// (holding tableMu).
func (x *cdcExpiry) table(log lsm.TableID) (*lsm.Table, error) {
	for {
		lt, err := x.d.engine.Table(expiryTables + log)
		if !errors.Is(err, lsm.ErrUnknownTable) {
			return lt, err
		}
		if lt, err = x.d.engine.CreateTable(expiryTables + log); !errors.Is(err, lsm.ErrTableExists) {
			return lt, err
		}
	}
}

func (x *cdcExpiry) put(b *lsm.Batch, log lsm.TableID, key []byte) {
	b.Put(expiryTables+log, key, row.Append(nil, &row.Row{Deletion: row.Deletion{MarkedForDeleteAt: row.NoTimestamp},
		Cells: []row.Cell{{Column: 1, Timestamp: x.clock.Add(1), LocalDeletionTime: row.NoDeletionTime}}}))
}

// remove deletes the note, or mark, of a value read.
func (x *cdcExpiry) remove(b *lsm.Batch, log lsm.TableID, key, value []byte) error {
	r, err := row.Decode(value)
	if err != nil || len(r.Cells) == 0 {
		return err
	}
	// (Not one written since: that is newer.)
	b.Put(expiryTables+log, key, row.Append(nil, &row.Row{Deletion: row.Deletion{MarkedForDeleteAt: row.NoTimestamp},
		Cells: []row.Cell{{Column: 1, Timestamp: r.Cells[0].Timestamp, LocalDeletionTime: x.d.opts.Now().Unix()}}}))
	return nil
}

func isNote(value []byte) bool {
	r, err := row.Decode(value)
	return err == nil && len(r.Cells) > 0 && !r.Cells[0].IsTombstone()
}

// note adds to a batch of writes the notes of when they expire. done is to be
// called once they are applied, or failed to be. (Holding tableMu.)
func (x *cdcExpiry) note(b *lsm.Batch, writes []write) (done func(), err error) {
	type noted struct {
		log lsm.TableID
		seq uint64
		at  int64
	}
	var all []noted
	done = func() {
		if len(all) == 0 {
			return
		}
		x.mu.Lock()
		defer x.mu.Unlock()
		for _, n := range all {
			l := x.logLocked(n.log)
			delete(l.applying, n.seq)
			l.applied = min(l.applied, n.at)
		}
	}
	s := x.d.schema.Load()
	if len(s.byCDC) == 0 {
		return done, nil
	}
	for _, w := range writes {
		t := s.byStorage[w.table]
		if t == nil || t.CDCLog == 0 {
			continue
		}
		var at []int64
		if err := row.Expiries(w.value, func(expiry int64) {
			if !slices.Contains(at, expiry) {
				at = append(at, expiry)
			}
		}); err != nil {
			return done, err
		}
		if len(at) == 0 {
			continue
		}
		if _, err := x.table(t.CDCLog); err != nil {
			return done, err
		}
		x.mu.Lock()
		x.seq++
		n := noted{t.CDCLog, x.seq, slices.Min(at)}
		l := x.logLocked(n.log)
		l.applying[n.seq] = n.at
		l.low = min(l.low, n.at)
		x.mu.Unlock()
		all = append(all, n)
		for _, e := range at {
			x.put(b, t.CDCLog, expiryKey(e, w.key))
		}
	}
	return done, nil
}

// load reads whether a log's notes are complete, when the node starts.
func (x *cdcExpiry) load(log lsm.TableID) (*logExpiry, error) {
	x.mu.Lock()
	l := x.logLocked(log)
	x.mu.Unlock()
	l.scanMu.Lock()
	defer l.scanMu.Unlock()
	if l.loaded {
		return l, nil
	}
	x.d.tableMu.RLock()
	defer x.d.tableMu.RUnlock()
	complete := false
	switch lt, err := x.d.engine.Table(expiryTables + log); {
	case err == nil:
		v, err := lt.Get(expiryScanned)
		if err != nil && !errors.Is(err, lsm.ErrNotFound) {
			return nil, err
		}
		complete = err == nil && isNote(v)
	case !errors.Is(err, lsm.ErrUnknownTable):
		return nil, err
	}
	x.mu.Lock()
	if l.complete = complete && len(l.unread) == 0; !complete {
		l.unread = []lsmRange{{}} // all of them
	}
	x.mu.Unlock()
	l.loaded = true
	return l, nil
}

// importing prepares for files with rows of a key range that are about to be
// added to t. imported is to be called once they are, or not.
func (x *cdcExpiry) importing(t *Table, lo, hi []byte) (imported func(), err error) {
	if t.CDCLog == 0 {
		return func() {
			// Capturing since, perhaps, and read before the files came.
			now := x.d.schema.Load().byStorage[t.Storage]
			if now == nil || now.CDCLog == 0 {
				return
			}
			x.mu.Lock()
			defer x.mu.Unlock()
			l := x.logLocked(now.CDCLog)
			l.complete, l.unread = false, append(l.unread, lsmRange{lo, hi})
		}, nil
	}
	l, err := x.load(t.CDCLog)
	if err != nil {
		return nil, err
	}
	l.scanMu.Lock()
	defer l.scanMu.Unlock()
	x.mu.Lock()
	l.importing++
	complete := l.complete
	l.complete = false
	x.mu.Unlock()
	imported = func() {
		x.mu.Lock()
		defer x.mu.Unlock()
		l.importing--
		l.unread = append(l.unread, lsmRange{lo, hi})
	}
	if complete {
		// Durably: the files are at once.
		if err := x.unmark(t.CDCLog); err != nil {
			imported()
			return nil, err
		}
	}
	return imported, nil
}

func (x *cdcExpiry) unmark(log lsm.TableID) error {
	x.d.tableMu.RLock()
	defer x.d.tableMu.RUnlock()
	lt, err := x.d.engine.Table(expiryTables + log)
	if errors.Is(err, lsm.ErrUnknownTable) {
		return nil // no more
	} else if err != nil {
		return err
	}
	v, err := lt.Get(expiryScanned)
	if errors.Is(err, lsm.ErrNotFound) {
		return nil
	} else if err != nil {
		return err
	}
	b := lsm.NewBatch()
	if err := x.remove(b, log, expiryScanned, v); err != nil {
		return err
	}
	return x.d.engine.Apply(b, lsm.Sync)
}

// current reports whether t is a table there is, with the log it has.
func (x *cdcExpiry) current(t *Table) bool {
	now := x.d.schema.Load().byStorage[t.Storage]
	return now != nil && now.CDCLog == t.CDCLog
}

// scan notes when the rows expire that did not come by applyLogged.
func (x *cdcExpiry) scan(t *Table, l *logExpiry, stop <-chan struct{}) error {
	for {
		x.mu.Lock()
		ranges := l.unread
		x.mu.Unlock()
		if len(ranges) == 0 {
			break
		}
		for after := []byte(nil); ; {
			select {
			case <-stop:
				return nil
			default:
			}
			next, err := x.scanChunk(t, ranges[0], after)
			if err != nil {
				return err
			}
			if after = next; next == nil {
				break
			}
		}
		x.mu.Lock()
		l.unread = l.unread[1:]
		x.mu.Unlock()
	}
	l.scanMu.Lock()
	defer l.scanMu.Unlock()
	x.mu.Lock()
	ready := !l.complete && l.importing == 0 && len(l.unread) == 0
	x.mu.Unlock()
	if !ready {
		return nil
	}
	x.d.tableMu.RLock()
	defer x.d.tableMu.RUnlock()
	if !x.current(t) {
		return nil
	}
	if _, err := x.table(t.CDCLog); err != nil {
		return err
	}
	b := lsm.NewBatch()
	x.put(b, t.CDCLog, expiryScanned)
	if err := x.d.engine.Apply(b, x.d.wo); err != nil {
		return err
	}
	x.mu.Lock()
	l.low, l.applied, l.complete = 0, 0, true // (until a pass has begun with these notes)
	x.mu.Unlock()
	return nil
}

// scanChunk reads some rows of a range, those after a key, and returns the key
// to go on from, nil if it read the last.
func (x *cdcExpiry) scanChunk(t *Table, r lsmRange, after []byte) (next []byte, err error) {
	x.d.tableMu.RLock()
	defer x.d.tableMu.RUnlock()
	if !x.current(t) {
		return nil, nil
	}
	lt, err := x.d.engine.Table(t.Storage)
	if err != nil {
		return nil, err
	}
	if _, err := x.table(t.CDCLog); err != nil {
		return nil, err
	}
	lo := r.lo
	if after != nil {
		lo = append(slices.Clone(after), 0)
	}
	it, err := lt.NewIter(lo, r.hi)
	if err != nil {
		return nil, err
	}
	defer it.Close()
	b, n := lsm.NewBatch(), 0
	for ok := it.First(); ok; ok = it.Next() {
		var at []int64
		if err := row.Expiries(it.Value(), func(expiry int64) {
			if expiry > t.CDCStart.At/1e6 && !slices.Contains(at, expiry) {
				at = append(at, expiry)
			}
		}); err != nil {
			return nil, err
		}
		for _, e := range at {
			x.put(b, t.CDCLog, expiryKey(e, it.Key()))
		}
		if n++; n == expiryChunk {
			next = slices.Clone(it.Key())
			break
		}
	}
	if err := it.Error(); err != nil {
		return nil, err
	}
	if b.Count() > 0 {
		err = x.d.engine.Apply(b, x.d.wo)
	}
	return next, err
}

// expireLoop records what expires.
func (p *proxy) expireLoop() {
	defer p.wg.Done()
	x := p.d.expiry
	tick := time.NewTicker(expiryInterval)
	defer tick.Stop()
	var swept *Schema
	for {
		select {
		case <-tick.C:
		case <-p.stopCh:
			return
		}
		if x.paused.Load() {
			continue
		}
		s := p.d.schema.Load()
		if s != swept && x.sweep() == nil {
			swept = s
		}
		for _, t := range s.byStorage {
			if t.CDCLog == 0 {
				continue
			}
			l, err := x.load(t.CDCLog)
			if err != nil {
				continue // (what fails is tried again)
			}
			x.mu.Lock()
			unread := !l.complete && l.importing == 0
			x.mu.Unlock()
			if unread && l.scanning.CompareAndSwap(false, true) {
				p.wg.Add(1)
				go func() {
					defer p.wg.Done()
					defer l.scanning.Store(false)
					_ = x.scan(t, l, p.stopCh)
				}()
			}
			if l.passing.CompareAndSwap(false, true) {
				p.wg.Add(1)
				go func() {
					defer p.wg.Done()
					defer l.passing.Store(false)
					_ = p.expirePass(t, l)
				}()
			}
		}
	}
}

// sweep drops the notes of logs that ended.
func (x *cdcExpiry) sweep() error {
	x.d.tableMu.Lock()
	defer x.d.tableMu.Unlock()
	logs := map[lsm.TableID]bool{}
	for _, t := range x.d.schema.Load().byStorage {
		if t.CDCLog != 0 {
			logs[t.CDCLog] = true
		}
	}
	for _, id := range x.d.engine.Tables() {
		if id < expiryTables || logs[id-expiryTables] {
			continue
		}
		if err := x.d.engine.DropTable(id); err != nil && !errors.Is(err, lsm.ErrUnknownTable) {
			return err
		}
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	for log := range x.logs {
		if !logs[log] {
			delete(x.logs, log)
		}
	}
	return nil
}

// expiryNote is a note that is due.
type expiryNote struct {
	key, value []byte
	at         int64
	suffix     []byte
}

// expirePass goes through the notes that are due.
func (p *proxy) expirePass(t *Table, l *logExpiry) error {
	x := p.d.expiry
	due := p.d.opts.Now().Unix() - 1 // (the nodes' clocks differ a little)
	x.mu.Lock()
	from := expiryKey(max(l.low, 0), nil)
	l.applied = math.MaxInt64
	x.mu.Unlock()
	left := int64(math.MaxInt64) // the time of the first note that stays
	for from != nil {
		select {
		case <-p.stopCh:
			return nil
		default:
		}
		notes, next, err := x.due(t, from, due)
		if err != nil {
			return err
		}
		first, err := p.expireNotes(t, notes, due)
		if err != nil {
			return err
		}
		left, from = min(left, first), next
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	low := min(left, due+1, l.applied)
	for _, at := range l.applying {
		low = min(low, at)
	}
	l.low = low
	return nil
}

// due reads some of the notes from a key on up to a time, and returns the key
// to go on from, nil if there are no more.
func (x *cdcExpiry) due(t *Table, from []byte, until int64) (notes []expiryNote, next []byte, err error) {
	x.d.tableMu.RLock()
	defer x.d.tableMu.RUnlock()
	lt, err := x.d.engine.Table(expiryTables + t.CDCLog)
	if errors.Is(err, lsm.ErrUnknownTable) {
		return nil, nil, nil
	} else if err != nil {
		return nil, nil, err
	}
	hi := expiryKey(until+1, nil)
	if bytes.Compare(from, hi) >= 0 {
		return nil, nil, nil
	}
	it, err := lt.NewIter(from, hi)
	if err != nil {
		return nil, nil, err
	}
	defer it.Close()
	for ok := it.First(); ok; ok = it.Next() {
		if !isNote(it.Value()) {
			continue
		}
		if len(notes) == expiryChunk {
			return notes, slices.Clone(it.Key()), nil
		}
		k := slices.Clone(it.Key())
		notes = append(notes, expiryNote{key: k, value: slices.Clone(it.Value()), at: int64(binary.BigEndian.Uint64(k))})
	}
	return notes, nil, it.Error()
}

// expireNotes deletes the notes of rows with nothing to record, and has the
// others recorded if it is this node's turn. It returns the time of the first
// of these.
func (p *proxy) expireNotes(t *Table, notes []expiryNote, now int64) (first int64, err error) {
	parts := map[string][]expiryNote{}
	for _, n := range notes {
		_, _, rest, err := parsePartition(n.key[8:])
		if err != nil {
			return 0, err
		}
		prefix := n.key[8 : len(n.key)-len(rest)]
		n.suffix = rest
		parts[string(prefix)] = append(parts[string(prefix)], n)
	}
	first = math.MaxInt64
	var mu sync.Mutex
	var wg sync.WaitGroup
	var done []expiryNote
	for prefix, notes := range parts {
		p.d.expiry.work <- struct{}{}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-p.d.expiry.work }()
			over, perr := p.expirePartition(t, []byte(prefix), notes, now)
			mu.Lock()
			defer mu.Unlock()
			err = errors.Join(err, perr)
			for _, n := range notes {
				if over[string(n.suffix)] {
					done = append(done, n)
				} else {
					first = min(first, n.at)
				}
			}
		}()
	}
	wg.Wait()
	if len(done) > 0 {
		b := lsm.NewBatch()
		for _, n := range done {
			if err := p.d.expiry.remove(b, t.CDCLog, n.key, n.value); err != nil {
				return first, err
			}
		}
		p.d.tableMu.RLock()
		defer p.d.tableMu.RUnlock()
		if aerr := p.d.engine.Apply(b, lsm.NoSync); aerr != nil && p.d.expiry.current(t) {
			return first, aerr
		}
	}
	return first, err
}

// expirePartition records what expired of rows of a partition, if it is this
// node's turn, and returns those (by their suffixes) with nothing to record.
func (p *proxy) expirePartition(t *Table, prefix []byte, notes []expiryNote, now int64) (over map[string]bool, err error) {
	over = map[string]bool{}
	_, pk, _, err := parsePartition(prefix)
	if err != nil {
		return nil, err
	}
	var rows [][]byte
	oldest := now
	for _, n := range notes {
		oldest = min(oldest, n.at)
		if !over[string(n.suffix)] {
			over[string(n.suffix)] = true
			rows = append(rows, n.suffix)
		}
	}
	turn, ours := p.expiryTurn(t, tokenOf(prefix))
	if !ours {
		return over, nil // others have it
	}
	im, err := p.d.partitionImages(t, prefix, &footprint{ranges: rowRanges(rows), limit: limitNone}, math.MaxInt64, now)
	if err != nil {
		if !p.d.expiry.current(t) {
			return nil, nil
		}
		return nil, err
	}
	rows = slices.DeleteFunc(rows, func(suffix []byte) bool {
		r, derr := row.Decode(im.rows[string(suffix)])
		if im.rows[string(suffix)] == nil {
			return true
		} else if derr != nil {
			err = derr
			return true
		}
		if slices.ContainsFunc(r.Cells, func(c row.Cell) bool { return recordedCell(t, &c) && !c.IsLive(now) }) {
			delete(over, string(suffix))
			return false
		}
		return true
	})
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 || !t.unordered() && (turn < 0 || now-oldest < int64(turn)*expiryTurn) {
		return over, nil
	}
	select {
	case <-p.stopCh:
		return over, nil
	default:
	}
	// (The next pass finds the rows as it leaves them, or tries again.)
	if t.unordered() {
		return over, p.expireLocal(t, prefix, rows) // each replica has its own changes
	}
	u := &accordUpdate{Mode: expireMode, Rows: rows, NowSec: now}
	_, _ = p.accordCoordinate(u, []accord.Key{accordKey(t.Storage, pk)}, accord.Write, primitive.ConsistencyLevelQuorum)
	return over, nil
}

// expiryTurn says whether this node is a replica of a token of t, or is to be
// one, and how many that are up come before it in making the transactions: -1
// if it is not to make them.
func (p *proxy) expiryTurn(t *Table, token int64) (turn int, ours bool) {
	s := p.d.schema.Load()
	k := s.Keyspaces[t.Keyspace]
	if k == nil {
		return -1, true // dropped: so are the notes, soon
	}
	reps := p.ring.Load().Replicas(k.Replication, token)
	for _, n := range reps {
		if n.Addr == p.self {
			return turn, true
		}
		if p.up(n) {
			turn++
		}
	}
	return -1, slices.ContainsFunc(p.pendingReplicas(k, token, reps), func(n *cluster.Node) bool { return n.Addr == p.self })
}

// lag is how many seconds ago the oldest value expired that is not recorded.
func (x *cdcExpiry) lag() int64 {
	now := x.d.opts.Now().Unix()
	x.mu.Lock()
	defer x.mu.Unlock()
	lag := int64(0)
	for _, l := range x.logs {
		if l.low > 0 {
			lag = max(lag, now-l.low)
		}
	}
	return lag
}
