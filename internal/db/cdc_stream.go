package db

import (
	"bytes"
	"context"
	"encoding/gob"
	"errors"
	"fmt"
	"math"
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/pbonard/cassandra-room/internal/accord"
	"github.com/pbonard/cassandra-room/internal/cluster"
	"github.com/pbonard/cassandra-room/internal/storage/lsm"
	"github.com/pbonard/cassandra-room/internal/storage/row"
)

// What a node serves of the change logs it holds (docs/cdc.md): to the nodes
// clients stream from (cdc_server.go), the changes of the token ranges it
// replicates, and to the nodes that take over ranges, their logs.
//
// The changes up to a position may be sent once no change can come below it
// any more. A node finds that out for itself with watermarks
// (accord.Node.Watermark), per range of the ring: while someone reads a
// table's changes, it takes one soon after a change applies here, and one
// every so often when none does, which moves idle ranges' positions on. The
// node's waiters are woken by them, so that a change goes out as it becomes
// safe to: nothing scans the log for changes on a timer.

const (
	// cdcMinInterval is the least time between a table's watermarks: the
	// changes applied meanwhile share the next.
	cdcMinInterval = 20 * time.Millisecond
	// cdcIdle is how long after its last reader a range has watermarks.
	cdcIdle = 30 * time.Second
	// cdcWatermarkTimeout bounds how long a watermark waits for the
	// transactions below it.
	cdcWatermarkTimeout = 10 * time.Second
)

// tokens are the tokens lo to hi, both included.
type tokens struct{ Lo, Hi int64 }

func (r tokens) contains(t int64) bool { return r.Lo <= t && t <= r.Hi }

// cdcHub holds the watermarks of the tables whose changes are read here.
type cdcHub struct {
	p *proxy

	mu      sync.Mutex
	stopped bool
	tables  map[lsm.TableID]*cdcTable
}

// cdcTable is a table's watermarks, by range of the ring, and what wakes
// those who wait for them. Its loop runs while they are used.
type cdcTable struct {
	hub     *cdcHub
	storage lsm.TableID
	ranges  map[tokens]*cdcRange
	// wake tells the loop there is something to do; changed is closed, and
	// replaced, whenever a watermark moves.
	wake    chan struct{}
	changed chan struct{}
}

type cdcRange struct {
	// at is the last watermark: every change below it is in the log here.
	at accord.Timestamp
	// taken is when it was, used when a reader last asked for it, tried
	// when the last one was started, failed whether that got nowhere.
	taken, used, tried time.Time
	failed             bool
	// dirty: a change applied since the last watermark began; busy: one is
	// being taken.
	dirty, busy bool
}

func newCDCHub(p *proxy) *cdcHub {
	return &cdcHub{p: p, tables: map[lsm.TableID]*cdcTable{}}
}

// stop has no more loops start.
func (h *cdcHub) stop() {
	h.mu.Lock()
	h.stopped = true
	h.mu.Unlock()
}

// applied notes that a transaction's changes to a partition are in the log.
func (h *cdcHub) applied(k accord.Key) {
	id, _, err := splitAccordKey(k)
	if err != nil {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	t := h.tables[id]
	if t == nil {
		return
	}
	for r, st := range t.ranges {
		if r.contains(k.Token) {
			st.dirty = true
			t.kick()
		}
	}
}

func (t *cdcTable) kick() {
	select {
	case t.wake <- struct{}{}:
	default:
	}
}

// watermarks returns the watermark of each range (zero: none yet), keeping
// them moving, and a channel closed when one of the table's moves.
func (h *cdcHub) watermarks(storage lsm.TableID, ranges []tokens) ([]accord.Timestamp, <-chan struct{}) {
	h.mu.Lock()
	defer h.mu.Unlock()
	t := h.tables[storage]
	if t == nil && h.stopped {
		return make([]accord.Timestamp, len(ranges)), nil
	}
	if t == nil {
		t = &cdcTable{hub: h, storage: storage, ranges: map[tokens]*cdcRange{}, wake: make(chan struct{}, 1), changed: make(chan struct{})}
		h.tables[storage] = t
		h.p.wg.Add(1)
		go t.run()
	}
	out := make([]accord.Timestamp, len(ranges))
	now := time.Now()
	for i, r := range ranges {
		st := t.ranges[r]
		if st == nil {
			st = &cdcRange{dirty: true}
			t.ranges[r] = st
			t.kick()
		}
		st.used = now
		out[i] = st.at
	}
	return out, t.changed
}

// run takes the table's watermarks until nobody reads its changes any more.
func (t *cdcTable) run() {
	h := t.hub
	defer h.p.wg.Done()
	heartbeat := h.p.opts.CDCHeartbeat
	tick := time.NewTicker(max(heartbeat/4, time.Millisecond))
	defer tick.Stop()
	for {
		select {
		case <-h.p.stopCh:
			return
		case <-t.wake:
		case <-tick.C:
		}
		now := time.Now()
		var due []tokens
		var since []accord.Timestamp
		h.mu.Lock()
		for r, st := range t.ranges {
			switch {
			case st.busy:
			case now.Sub(st.used) > cdcIdle:
				delete(t.ranges, r)
			case st.failed && now.Sub(st.tried) < heartbeat/2:
			case st.dirty || now.Sub(st.taken) >= heartbeat:
				st.dirty, st.busy, st.tried = false, true, now
				due, since = append(due, r), append(since, st.at)
			}
		}
		if len(t.ranges) == 0 {
			delete(h.tables, t.storage)
			h.mu.Unlock()
			return
		}
		h.mu.Unlock()
		if len(due) == 0 {
			continue
		}
		h.p.wg.Add(1)
		go func() {
			defer h.p.wg.Done()
			t.take(due, since)
		}()
		select {
		case <-h.p.stopCh:
			return
		case <-time.After(cdcMinInterval):
		}
	}
}

// take takes a watermark over ranges. Each range's moves once the
// transactions below it on that range have applied here, whatever holds up
// the others'.
func (t *cdcTable) take(ranges []tokens, since []accord.Timestamp) {
	p := t.hub.p
	ctx, cancel := context.WithTimeout(context.Background(), cdcWatermarkTimeout)
	defer cancel()
	go func() {
		select {
		case <-p.stopCh:
			cancel()
		case <-ctx.Done():
		}
	}()
	at := p.accord.Timestamp()
	// Transactions under way with a lower id have this long to reach the
	// replicas before they refuse them.
	select {
	case <-time.After(p.opts.CDCDelay):
	case <-ctx.Done():
	}
	prefix := accordPrefix(t.storage)
	rs := make([]accord.Range, len(ranges))
	for i, r := range ranges {
		rs[i] = accord.Range{Prefix: prefix, Lo: r.Lo, Hi: r.Hi}
	}
	wait, err := p.accord.Watermark(ctx, at, rs, since)
	var wg sync.WaitGroup
	for i, r := range ranges {
		wg.Add(1)
		go func() {
			defer wg.Done()
			err := err
			if err == nil {
				err = wait(ctx, i)
			}
			t.done(r, at, err)
		}()
	}
	wg.Wait()
}

func (t *cdcTable) done(r tokens, at accord.Timestamp, err error) {
	h := t.hub
	// (Read outside the lock: a node that lost the range meanwhile may not
	// have been sent all its transactions.)
	owner := h.p.replicates(t.storage, r)
	h.mu.Lock()
	defer h.mu.Unlock()
	st := t.ranges[r]
	if st == nil {
		return
	}
	if !owner {
		delete(t.ranges, r)
		return
	}
	st.busy, st.failed = false, err != nil
	if err != nil {
		st.dirty = true
		return
	}
	if st.at.Less(at) {
		st.at, st.taken = at, time.Now()
	}
	close(t.changed)
	t.changed = make(chan struct{})
	if st.dirty {
		t.kick()
	}
}

// replicates reports whether this node is a read replica of all of a range
// of a table.
func (p *proxy) replicates(storage lsm.TableID, r tokens) bool {
	s := p.d.schema.Load()
	t := s.byStorage[storage]
	if t == nil || s.Keyspaces[t.Keyspace] == nil {
		return false
	}
	ring := p.ring.Load()
	for _, seg := range segmentsOf(ring, r) {
		if !slices.ContainsFunc(ring.Replicas(s.Keyspaces[t.Keyspace].Replication, seg.Hi), func(n *cluster.Node) bool { return n.HostID == p.d.local.HostID }) {
			return false
		}
	}
	return true
}

// segmentsOf cuts r where the owners change in the ring.
func segmentsOf(ring *cluster.Ring, r tokens) []tokens {
	var out []tokens
	for tok := r.Lo; ; {
		end := r.Hi
		if !ring.Empty() {
			if e, wraps := ring.RangeEnd(tok); !wraps {
				end = min(end, e)
			}
		}
		out = append(out, tokens{tok, end})
		if end >= r.Hi {
			return out
		}
		tok = end + 1
	}
}

// ringRanges returns the ranges of the ring that r lies in. (Watermarks are
// taken on these whatever parts of them readers ask for: replicas keep a
// barrier for each range they saw.)
func ringRanges(ring *cluster.Ring, r tokens) []tokens {
	all := segmentsOf(ring, tokens{math.MinInt64, math.MaxInt64})
	i := sort.Search(len(all), func(i int) bool { return all[i].Hi >= r.Lo })
	j := i
	for j < len(all) && all[j].Lo <= r.Hi {
		j++
	}
	return all[i:j]
}

// ---- requests between nodes ----

// cdcRequest is a VerbCDC request.
type cdcRequest struct {
	// Op: "poll" waits for changes, "copy" reads a page of rows (both of a
	// read replica); "page" reads a page of the log itself, and "fetch" has
	// the receiver copy the log of ranges it takes over from node From.
	Op string
	// Storage and Log are the table's rows and its change log; Epoch is the
	// metadata's at the requester.
	Storage, Log lsm.TableID
	Epoch        int64
	Segments     []cdcSegment
	MaxBytes     int
	// Wait is how long a poll may wait for changes.
	Wait time.Duration
	// After is where a page starts.
	After []byte
	From  string
}

// cdcSegment is a token range and how far it was read.
type cdcSegment struct {
	Range tokens // (a named field: gob skips embedded unexported types)
	// Cursor: the changes above it are to come (empty: from now on).
	Cursor []byte
}

type cdcRecord struct{ Key, Value []byte }

type cdcReply struct {
	// Failure, if set, is why the request cannot be served.
	Failure string
	// Epoch is the metadata's at the node.
	Epoch   int64
	Records []cdcRecord
	// Cursors are the segments' after these records.
	Cursors [][]byte
	// Next is where the next page starts, empty after the last.
	Next []byte
}

// cdcFailure values.
const (
	// cdcNotReplica: ask another node.
	cdcNotReplica = "not a replica"
	// cdcGone: the log was dropped (cdc turned off, table truncated or
	// dropped).
	cdcGone = "gone"
	// cdcTooOld: changes after a cursor may have expired.
	cdcTooOld = "too old"
)

func encodeGob(v any) ([]byte, error) {
	var b bytes.Buffer
	err := gob.NewEncoder(&b).Encode(v)
	return b.Bytes(), err
}

func decodeGob(b []byte, v any) error { return gob.NewDecoder(bytes.NewReader(b)).Decode(v) }

// cdcAsk sends a request to a node.
func (p *proxy) cdcAsk(ctx context.Context, to string, r *cdcRequest) (*cdcReply, error) {
	r.Epoch = p.d.schema.Load().Epoch
	b, err := encodeGob(r)
	if err != nil {
		return nil, err
	}
	out, err := p.m.Request(ctx, to, cluster.VerbCDC, b)
	if err != nil {
		return nil, err
	}
	rep := &cdcReply{}
	return rep, decodeGob(out, rep)
}

func (p *proxy) handleCDC(ctx context.Context, from string, payload []byte) ([]byte, error) {
	r := &cdcRequest{}
	if err := decodeGob(payload, r); err != nil {
		return nil, err
	}
	// The requester's metadata may be newer.
	p.fetchEpoch(from, r.Epoch)
	for p.d.schema.Load().Epoch < r.Epoch {
		if !p.pause(ctx, 10*time.Millisecond) {
			return nil, errors.New("db: the metadata is behind the requester's")
		}
	}
	var rep *cdcReply
	var err error
	if p.d.schema.Load().byCDC[r.Log] == nil {
		rep = &cdcReply{Failure: cdcGone}
	} else {
		switch r.Op {
		case "poll":
			rep, err = p.cdcPoll(ctx, r)
		case "copy":
			rep, err = p.cdcCopy(ctx, r)
		case "page":
			rep, err = p.cdcPage(r)
		case "fetch":
			rep, err = &cdcReply{}, p.fetchCDCLog(ctx, r.From, r.Log, r.ranges())
		default:
			err = fmt.Errorf("db: unknown change stream request %q", r.Op)
		}
	}
	if err != nil {
		if p.d.schema.Load().byCDC[r.Log] != nil {
			return nil, err
		}
		rep = &cdcReply{Failure: cdcGone} // dropped meanwhile
	}
	rep.Epoch = p.d.schema.Load().Epoch
	return encodeGob(rep)
}

// pause waits d, unless ctx ends or the node stops.
func (p *proxy) pause(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
	case <-p.stopCh:
	}
	return false
}

func (r *cdcRequest) ranges() []tokens {
	out := make([]tokens, len(r.Segments))
	for i, s := range r.Segments {
		out[i] = s.Range
	}
	return out
}

// safeTo returns the position up to which each segment's changes may be
// sent (nil: not known yet), or false if this node is not a read replica of
// them all, and a channel closed when that changes.
func (p *proxy) safeTo(r *cdcRequest) ([][]byte, <-chan struct{}, bool) {
	ring := p.ring.Load()
	var all []tokens
	parts := make([]int, len(r.Segments))
	for i, s := range r.Segments {
		rs := ringRanges(ring, s.Range)
		parts[i] = len(rs)
		all = append(all, rs...)
	}
	for _, rg := range all {
		if !p.replicates(r.Storage, rg) {
			return nil, nil, false
		}
	}
	at, changed := p.cdc.watermarks(r.Storage, all)
	out := make([][]byte, len(r.Segments))
	for i, n := range parts {
		low := at[0]
		for _, a := range at[:n] {
			if a.Less(low) {
				low = a
			}
		}
		at = at[n:]
		if !low.IsZero() {
			out[i] = cdcPosition(low)
		}
	}
	return out, changed, true
}

// cdcPoll answers with the changes of the segments above their cursors, as
// soon as there are some it may send, or their new cursors after r.Wait.
func (p *proxy) cdcPoll(ctx context.Context, r *cdcRequest) (*cdcReply, error) {
	rep := &cdcReply{Cursors: make([][]byte, len(r.Segments))}
	for i, s := range r.Segments {
		rep.Cursors[i] = s.Cursor
	}
	deadline := time.NewTimer(r.Wait)
	defer deadline.Stop()
	for {
		safe, changed, ok := p.safeTo(r)
		if !ok {
			return &cdcReply{Failure: cdcNotReplica}, nil
		}
		if old, err := p.cdcExpired(r.Log, rep.Cursors); err != nil {
			return nil, err
		} else if old {
			return &cdcReply{Failure: cdcTooOld}, nil
		}
		started := false
		for i := range rep.Cursors {
			if len(rep.Cursors[i]) == 0 && safe[i] != nil {
				// From now on: everything that comes is above it.
				rep.Cursors[i], started = safe[i], true
			}
		}
		if err := p.readLog(r, safe, rep); err != nil {
			return nil, err
		}
		if len(rep.Records) > 0 || started || r.Wait <= 0 {
			return rep, nil
		}
		select {
		case <-changed:
		case <-deadline.C:
			return rep, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-p.stopCh:
			return nil, errors.New("db: the node is stopping")
		}
	}
}

// cdcExpired reports whether the log may have dropped changes above one of
// the cursors.
func (p *proxy) cdcExpired(log lsm.TableID, cursors [][]byte) (bool, error) {
	t := p.d.schema.Load().byCDC[log]
	if t == nil {
		return false, errBadKey
	}
	oldest := p.d.opts.Now().Add(-time.Duration(t.CDCRetention) * time.Second).UnixMicro()
	for _, c := range cursors {
		if len(c) == 0 {
			continue
		}
		hlc, err := cdcPositionHLC(c)
		if err != nil {
			return false, err
		}
		if hlc < oldest {
			return true, nil
		}
	}
	return false, nil
}

// readLog adds to rep the changes of each segment above its cursor and
// below its safe position, up to r.MaxBytes in all, and moves the cursors.
func (p *proxy) readLog(r *cdcRequest, safe [][]byte, rep *cdcReply) error {
	order := make([]int, len(r.Segments))
	for i := range order {
		order[i] = i
	}
	sort.Slice(order, func(a, b int) bool { return r.Segments[order[a]].Range.Lo < r.Segments[order[b]].Range.Lo })
	var from, to []byte
	for i, c := range rep.Cursors {
		if len(c) == 0 || bytes.Compare(c, safe[i]) >= 0 {
			continue // nothing to read (safe is nil when not known)
		}
		if from == nil || bytes.Compare(c, from) < 0 {
			from = c
		}
		if bytes.Compare(safe[i], to) > 0 {
			to = safe[i]
		}
	}
	if from == nil {
		return nil
	}
	d := p.d
	d.tableMu.RLock()
	defer d.tableMu.RUnlock()
	lt, err := d.engine.Table(r.Log)
	if err != nil {
		return err
	}
	it, err := lt.NewIter(from, to)
	if err != nil {
		return err
	}
	defer it.Close()
	size := 0
	var last []byte
	for ok := it.First(); ok; ok = it.Next() {
		key := it.Key()
		tok, err := cdcKeyToken(key)
		if err != nil {
			return err
		}
		n := sort.Search(len(order), func(n int) bool { return r.Segments[order[n]].Range.Hi >= tok })
		if n == len(order) || !r.Segments[order[n]].Range.contains(tok) {
			continue
		}
		i := order[n]
		if len(rep.Cursors[i]) == 0 || bytes.Compare(key, rep.Cursors[i]) <= 0 || bytes.Compare(key, safe[i]) >= 0 {
			continue
		}
		rec := cdcRecord{slices.Clone(key), slices.Clone(it.Value())}
		rep.Records = append(rep.Records, rec)
		if size += len(rec.Key) + len(rec.Value); size >= r.MaxBytes {
			last = rec.Key
			break
		}
	}
	if err := it.Error(); err != nil {
		return err
	}
	for i, c := range rep.Cursors {
		if len(c) == 0 {
			continue
		}
		end := safe[i]
		if last != nil && bytes.Compare(last, end) < 0 {
			end = last
		}
		if bytes.Compare(end, c) > 0 {
			rep.Cursors[i] = end
		}
	}
	return nil
}

// cdcCopy reads a page of the table's rows in a segment, after r.After, with
// every change below its cursor in them (which it sets if it has none yet).
// Each record is a row's key and its live cells.
func (p *proxy) cdcCopy(ctx context.Context, r *cdcRequest) (*cdcReply, error) {
	if len(r.Segments) != 1 {
		return nil, errors.New("db: a copy reads one segment")
	}
	seg := r.Segments[0]
	rep := &cdcReply{}
	for {
		safe, changed, ok := p.safeTo(r)
		if !ok {
			return &cdcReply{Failure: cdcNotReplica}, nil
		}
		if len(seg.Cursor) == 0 {
			seg.Cursor = safe[0]
		}
		if safe[0] != nil && bytes.Compare(safe[0], seg.Cursor) >= 0 {
			break
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-p.stopCh:
			return nil, errors.New("db: the node is stopping")
		}
	}
	rep.Cursors = [][]byte{seg.Cursor}
	if old, err := p.cdcExpired(r.Log, rep.Cursors); err != nil {
		return nil, err
	} else if old {
		return &cdcReply{Failure: cdcTooOld}, nil
	}
	d := p.d
	lo, hi := appendToken(nil, seg.Range.Lo), []byte(nil)
	if seg.Range.Hi != math.MaxInt64 {
		hi = appendToken(nil, seg.Range.Hi+1)
	}
	if len(r.After) > 0 {
		lo = append(slices.Clone(r.After), 0)
	}
	d.tableMu.RLock()
	defer d.tableMu.RUnlock()
	lt, err := d.engine.Table(r.Storage)
	if err != nil {
		return nil, err
	}
	it, err := lt.NewIter(lo, hi)
	if err != nil {
		return nil, err
	}
	defer it.Close()
	shadow := p.newShadower(r.Storage, lt, true, lo)
	now := d.opts.Now().Unix()
	size, seen := 0, 0
	for ok := it.First(); ok; ok = it.Next() {
		key := it.Key()
		v, err := shadow.filter(key, it.Value())
		if err != nil {
			return nil, err
		}
		if v != nil {
			live, err := copiedRow(key, v, now)
			if err != nil {
				return nil, err
			}
			if live != nil {
				rep.Records = append(rep.Records, cdcRecord{slices.Clone(key), live})
				size += len(live)
			}
		}
		// (Deleted rows count too: a page takes a bounded time.)
		if size += len(key); size >= r.MaxBytes {
			rep.Next = slices.Clone(key)
			break
		}
		if seen++; seen%1024 == 0 && ctx.Err() != nil {
			return nil, ctx.Err()
		}
	}
	return rep, it.Error()
}

// copiedRow returns the live cells of a stored row, or static row, encoded,
// or nil if it has none (or the entry is not a row).
func copiedRow(key, value []byte, now int64) ([]byte, error) {
	r, err := row.Decode(value)
	if err != nil {
		return nil, err
	}
	del := r.Deletion.MarkedForDeleteAt
	if rest := key[partitionPrefixLen(key):]; len(rest) > 0 {
		switch rest[0] {
		case tombstoneSuffix:
			return nil, nil
		case headerSuffix:
			for _, c := range r.Cells {
				if c.Column == deletionColumn {
					del = max(del, c.Timestamp)
				}
			}
			r.Cells = slices.DeleteFunc(r.Cells, func(c row.Cell) bool { return c.Column == 0 || c.Column >= rtEndColumn })
		}
	}
	cells := liveCells(r.Cells, del, now)
	if len(cells) == 0 {
		return nil, nil
	}
	return row.Append(nil, &row.Row{Deletion: row.Deletion{MarkedForDeleteAt: row.NoTimestamp}, Cells: cells}), nil
}

// ---- moving logs with their ranges ----

// cdcPageBytes is the size of the pages logs are moved in.
const cdcPageBytes = 4 << 20

// cdcPage reads a page of the log's records of some ranges, after r.After.
func (p *proxy) cdcPage(r *cdcRequest) (*cdcReply, error) {
	segs := r.ranges()
	slices.SortFunc(segs, func(a, b tokens) int { return cmpInt(a.Lo, b.Lo) })
	d := p.d
	d.tableMu.RLock()
	defer d.tableMu.RUnlock()
	lt, err := d.engine.Table(r.Log)
	if err != nil {
		return nil, err
	}
	var lo []byte
	if len(r.After) > 0 {
		lo = append(slices.Clone(r.After), 0)
	}
	it, err := lt.NewIter(lo, nil)
	if err != nil {
		return nil, err
	}
	defer it.Close()
	rep := &cdcReply{}
	read, size := 0, 0
	for ok := it.First(); ok; ok = it.Next() {
		key := it.Key()
		tok, err := cdcKeyToken(key)
		if err != nil {
			return nil, err
		}
		n := sort.Search(len(segs), func(n int) bool { return segs[n].Hi >= tok })
		if n < len(segs) && segs[n].contains(tok) {
			rep.Records = append(rep.Records, cdcRecord{slices.Clone(key), slices.Clone(it.Value())})
			size += len(key) + len(it.Value())
		}
		// (Records of other ranges count for less: a page takes a bounded
		// time.)
		if read += len(key) + len(it.Value()); size >= cdcPageBytes || read >= 32*cdcPageBytes {
			rep.Next = slices.Clone(key)
			break
		}
	}
	return rep, it.Error()
}

func cmpInt(a, b int64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

// fetchCDCLog copies to this node the records of a change log in ranges it
// takes over, from a replica of them that has every transaction this node is
// not sent. Applying one again changes nothing.
func (p *proxy) fetchCDCLog(ctx context.Context, from string, log lsm.TableID, ranges []tokens) error {
	var after []byte
	for {
		t := p.d.schema.Load().byCDC[log]
		if t == nil {
			return nil // dropped
		}
		r := &cdcRequest{Op: "page", Storage: t.Storage, Log: log, After: after}
		for _, rg := range ranges {
			r.Segments = append(r.Segments, cdcSegment{Range: rg})
		}
		rctx, cancel := context.WithTimeout(ctx, time.Minute)
		rep, err := p.cdcAsk(rctx, from, r)
		cancel()
		if err != nil {
			return err
		}
		if rep.Failure == cdcGone {
			return nil
		} else if rep.Failure != "" {
			return errors.New("db: change log: " + rep.Failure)
		}
		var ws []write
		for _, rec := range rep.Records {
			ws = append(ws, write{table: log, key: rec.Key, value: rec.Value})
		}
		if err := p.d.applyLocal(ws); err != nil && p.d.schema.Load().byCDC[log] != nil {
			return err
		}
		if len(rep.Next) == 0 {
			return nil
		}
		after = rep.Next
	}
}

// cdcMoves gathers the change logs to copy with ranges that move, by table
// and by source and destination, so that each log is read once per pair.
type cdcMoves map[cdcMove][]tokens

type cdcMove struct {
	log      lsm.TableID
	from, to string
}

// add notes that the range (start, end] of a table moves.
func (m cdcMoves) add(t *Table, from, to string, start, end int64) {
	if t.CDCStorage == 0 {
		return
	}
	k := cdcMove{t.CDCStorage, from, to}
	if start < end {
		m[k] = append(m[k], tokens{start + 1, end})
		return
	}
	m[k] = append(m[k], tokens{math.MinInt64, end})
	if start != math.MaxInt64 {
		m[k] = append(m[k], tokens{start + 1, math.MaxInt64})
	}
}

// run copies the logs. It comes after the point (an Accord sync point) that
// the sources applied and from which on the destinations are sent every
// transaction.
func (m cdcMoves) run(p *proxy) error {
	for k, ranges := range m {
		if err := p.moveCDCLog(k, ranges); err != nil {
			return fmt.Errorf("db: copying a change log from %s to %s: %w", k.from, k.to, err)
		}
	}
	return nil
}

func (p *proxy) moveCDCLog(k cdcMove, ranges []tokens) error {
	ctx, cancel := context.WithTimeout(context.Background(), time.Hour)
	defer cancel()
	if k.to == p.self {
		return p.fetchCDCLog(ctx, k.from, k.log, ranges)
	}
	t := p.d.schema.Load().byCDC[k.log]
	if t == nil {
		return nil
	}
	r := &cdcRequest{Op: "fetch", Storage: t.Storage, Log: k.log, From: k.from}
	for _, rg := range ranges {
		r.Segments = append(r.Segments, cdcSegment{Range: rg})
	}
	_, err := p.cdcAsk(ctx, k.to, r)
	return err
}
