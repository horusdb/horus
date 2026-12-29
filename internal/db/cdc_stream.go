// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

package db

import (
	"bytes"
	"cmp"
	"context"
	"encoding/gob"
	"errors"
	"fmt"
	"math"
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/horusdb/horus/internal/accord"
	"github.com/horusdb/horus/internal/cluster"
	"github.com/horusdb/horus/internal/storage/lsm"
	"github.com/horusdb/horus/internal/storage/row"
)

// What a node serves of the CDC logs it holds (docs/cdc.md): to the nodes
// clients stream from (cdc_server.go), the changes of the token ranges it
// replicates, and to the nodes that take over ranges, their logs.
//
// The changes up to a position may be sent once no change can come below it
// any more. A node finds that out for itself with watermarks
// (accord.Node.Watermark), per range of the ring: while someone reads a
// table's changes, it takes one soon after a change applies here, and one
// every so often when none does, which moves idle ranges' positions on. The
// tables read share them (cdcHub). The
// node's waiters are woken by them, so that a change goes out as it becomes
// safe to: nothing scans the log for changes on a timer.

const (
	// cdcMinInterval is the least time between a node's watermarks: the
	// changes applied meanwhile share the next.
	cdcMinInterval = 20 * time.Millisecond
	// cdcIdle is how long after its last reader a range has watermarks.
	cdcIdle = 30 * time.Second
	// cdcWatermarkTimeout bounds how long a watermark waits for the
	// transactions below it.
	cdcWatermarkTimeout = 10 * time.Second
	// cdcSkipBytes is how much a request reads of changes made before the
	// time a stream begins at.
	cdcSkipBytes = 64 << 20
)

// tokens are the tokens lo to hi, both included.
type tokens struct{ Lo, Hi int64 }

func (r tokens) contains(t int64) bool { return r.Lo <= t && t <= r.Hi }

// cdcHub takes the watermarks of the ranges whose changes are read here, of
// all tables together: those that are due share one (accord.Node.Watermark),
// so that many tables cost about what one does. Its loop runs while there are
// some.
type cdcHub struct {
	p *proxy

	mu               sync.Mutex
	stopped, running bool
	// tables are the ranges of the ring, by the tables' storage.
	tables map[hubTable]map[tokens]*cdcRange
	// wake tells the loop there is something to do; changed is closed, and
	// replaced, whenever watermarks move.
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

// hubTable is a table's storage. local: its records are this node's own
// (Table.unordered), and so are their positions.
type hubTable struct {
	storage lsm.TableID
	local   bool
}

// hubRange is a range of a table.
type hubRange struct {
	hubTable
	tokens tokens
}

func newCDCHub(p *proxy) *cdcHub {
	return &cdcHub{p: p, tables: map[hubTable]map[tokens]*cdcRange{}, wake: make(chan struct{}, 1), changed: make(chan struct{})}
}

// stop has the loop not start any more.
func (h *cdcHub) stop() {
	h.mu.Lock()
	h.stopped = true
	h.mu.Unlock()
}

func (h *cdcHub) kick() {
	select {
	case h.wake <- struct{}{}:
	default:
	}
}

// applied notes that a transaction's changes to a partition are in the log.
func (h *cdcHub) applied(k accord.Key) {
	h.note(k, false)
}

// appliedAll notes that records this node made on its own are in the log.
func (h *cdcHub) appliedAll(keys []accord.Key) {
	for _, k := range keys {
		h.note(k, true)
	}
}

func (h *cdcHub) note(k accord.Key, local bool) {
	id, _, err := splitAccordKey(k)
	if err != nil {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	for r, st := range h.tables[hubTable{id, local}] {
		if r.contains(k.Token) {
			st.dirty = true
			h.kick()
		}
	}
}

// ended has the ended logs that are read find out soon that they are at
// their end, which takes a watermark of the epoch that ended them.
func (h *cdcHub) ended(s *Schema) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for id, ranges := range h.tables {
		l := s.endedBy[id.storage]
		if l == nil {
			continue
		}
		for _, st := range ranges {
			if st.at.Epoch < l.end {
				st.dirty = true
				h.kick()
			}
		}
	}
}

// watermarks returns the watermark of each range (zero: none yet), keeping
// them moving, and a channel closed when some move.
func (h *cdcHub) watermarks(ranges []hubRange) ([]accord.Timestamp, <-chan struct{}) {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]accord.Timestamp, len(ranges))
	if h.stopped {
		return out, nil
	}
	if !h.running && len(ranges) > 0 {
		h.running = true
		h.p.wg.Add(1)
		go h.run()
	}
	now := time.Now()
	for i, r := range ranges {
		t := h.tables[r.hubTable]
		if t == nil {
			t = map[tokens]*cdcRange{}
			h.tables[r.hubTable] = t
		}
		st := t[r.tokens]
		if st == nil {
			st = &cdcRange{dirty: true}
			t[r.tokens] = st
			h.kick()
		}
		st.used = now
		out[i] = st.at
	}
	return out, h.changed
}

// run takes the watermarks until nobody reads changes any more.
func (h *cdcHub) run() {
	defer h.p.wg.Done()
	heartbeat := h.p.opts.CDCHeartbeat
	tick := time.NewTicker(max(heartbeat/4, time.Millisecond))
	defer tick.Stop()
	for {
		select {
		case <-h.p.stopCh:
			return
		case <-h.wake:
		case <-tick.C:
		}
		now := time.Now()
		var due []hubRange
		var since []accord.Timestamp
		h.mu.Lock()
		for id, t := range h.tables {
			for r, st := range t {
				switch {
				case st.busy:
				case now.Sub(st.used) > cdcIdle:
					delete(t, r)
				case st.failed && now.Sub(st.tried) < heartbeat/2:
				case st.dirty || now.Sub(st.taken) >= heartbeat:
					st.dirty, st.busy, st.tried = false, true, now
					due, since = append(due, hubRange{id, r}), append(since, st.at)
				}
			}
			if len(t) == 0 {
				delete(h.tables, id)
			}
		}
		if len(h.tables) == 0 {
			h.running = false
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
			h.take(due, since)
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
func (h *cdcHub) take(ranges []hubRange, since []accord.Timestamp) {
	p := h.p
	var local, others []hubRange
	var sinceOthers []accord.Timestamp
	for i, r := range ranges {
		if r.local {
			local = append(local, r)
		} else {
			others, sinceOthers = append(others, r), append(sinceOthers, since[i])
		}
	}
	if len(local) > 0 {
		h.done(local, p.d.cdcLocal.watermark(p), nil)
	}
	if ranges, since = others, sinceOthers; len(ranges) == 0 {
		return
	}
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
	rs := make([]accord.Range, len(ranges))
	for i, r := range ranges {
		rs[i] = accord.Range{Prefix: accordPrefix(r.storage), Lo: r.tokens.Lo, Hi: r.tokens.Hi}
	}
	ready, wait, err := p.accord.Watermark(ctx, at, rs, since)
	if err != nil {
		h.done(ranges, at, err)
		return
	}
	// Most have nothing to wait for: they move together, which wakes the
	// readers once.
	now := make([]hubRange, len(ready))
	for n, i := range ready {
		now[n] = ranges[i]
	}
	if len(now) > 0 {
		h.done(now, at, nil)
	}
	var wg sync.WaitGroup
	for i, r := range ranges {
		if _, ok := slices.BinarySearch(ready, i); ok {
			continue
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			h.done([]hubRange{r}, at, wait(ctx, i))
		}()
	}
	wg.Wait()
}

func (h *cdcHub) done(ranges []hubRange, at accord.Timestamp, err error) {
	// (Read outside the lock: a node that lost a range meanwhile may not
	// have been sent all its transactions.)
	owner := make([]bool, len(ranges))
	for i, r := range ranges {
		owner[i] = h.p.replicates(r.storage, r.tokens)
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	moved := false
	for i, r := range ranges {
		st := h.tables[r.hubTable][r.tokens]
		if st == nil {
			continue
		}
		if !owner[i] {
			delete(h.tables[r.hubTable], r.tokens)
			moved = true // its readers find out
			continue
		}
		st.busy, st.failed = false, err != nil
		if err != nil {
			st.dirty = true
			continue
		}
		if st.at.Less(at) {
			st.at, st.taken = at, time.Now()
		}
		moved = true
		if st.dirty {
			h.kick()
		}
	}
	if moved {
		close(h.changed)
		h.changed = make(chan struct{})
	}
}

// replicates reports whether this node is a read replica of all of a range
// of a table.
func (p *proxy) replicates(storage lsm.TableID, r tokens) bool {
	repl := p.d.schema.Load().replicationOf(storage)
	if repl == nil {
		return false
	}
	ring := p.ring.Load()
	for _, seg := range segmentsOf(ring, r) {
		if !slices.ContainsFunc(ring.Replicas(repl, seg.Hi), func(n *cluster.Node) bool { return n.HostID == p.d.local.HostID }) {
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
	// Op: "poll" waits for changes of tables, "copy" reads a page of a
	// table's rows (both of a read replica); "page" reads a page of a log
	// itself, and "fetch" has the receiver copy the log of ranges it takes
	// over from node From.
	Op string
	// Tables are one, but for a poll. Epoch is the metadata's at the
	// requester.
	Tables   []cdcTableRequest
	Epoch    int64
	MaxBytes int
	// Wait is how long a poll may wait for changes, and First the table it
	// reads first: when the others have more than MaxBytes, it is another
	// one's turn.
	Wait  time.Duration
	First int
	// After is where a page starts.
	After []byte
	From  string
}

// cdcTableRequest is what is asked of a table.
type cdcTableRequest struct {
	// Storage and Log are the table's rows and its CDC log.
	Storage, Log lsm.TableID
	Segments     []cdcSegment
}

// cdcSegment is a token range and how far it was read.
type cdcSegment struct {
	Range tokens // (a named field: gob skips embedded unexported types)
	// Cursor: the changes above it are to come (empty: from now on).
	Cursor []byte
	// Since: changes made before it are left out (0: none).
	Since int64
}

type cdcRecord struct{ Key, Value []byte }

type cdcReply struct {
	// Failure, if set, is why the request cannot be served, and Log the
	// table's it is about, if of one.
	Failure string
	Log     lsm.TableID
	// Epoch is the metadata's at the node.
	Epoch  int64
	Tables []cdcTableReply // as requested
	// First is the table the next poll should begin with.
	First int
	// Next is where the next page starts, empty after the last.
	Next []byte
	// Floor is the node's of the table's log, if a page is asked for, or
	// the request failed with cdcDropped.
	Floor []byte
}

type cdcTableReply struct {
	Records []cdcRecord
	// Cursors are the segments' after these records.
	Cursors [][]byte
}

// cdcFailure values.
const (
	// cdcNotReplica: ask another node.
	cdcNotReplica = "not a replica"
	// cdcGone: the log ended so long ago that it was forgotten.
	cdcGone = "gone"
	// cdcEnded: the log ended, and the rows to copy went with it.
	cdcEnded = "ended"
	// cdcTooOld: changes after a cursor may have expired.
	cdcTooOld = "too old"
	// cdcDropped: this node deleted changes after a cursor to make room on
	// its disk; another may have them.
	cdcDropped = "dropped"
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
	if len(r.Tables) == 0 || r.Op != "poll" && len(r.Tables) != 1 {
		return nil, fmt.Errorf("db: change stream request %q of %d tables", r.Op, len(r.Tables))
	}
	if rep = p.cdcMissing(r); rep == nil {
		switch r.Op {
		case "poll":
			rep, err = p.cdcPoll(ctx, r)
		case "copy":
			rep, err = p.cdcCopy(ctx, r)
		case "page":
			rep, err = p.cdcPage(r)
		case "fetch":
			rep, err = &cdcReply{}, p.fetchCDCLog(ctx, r.From, r.Tables[0].Log, r.Tables[0].ranges())
		default:
			err = fmt.Errorf("db: unknown change stream request %q", r.Op)
		}
	}
	if err != nil {
		if rep = p.cdcMissing(r); rep == nil { // forgotten meanwhile?
			return nil, err
		}
	}
	rep.Epoch = p.d.schema.Load().Epoch
	return encodeGob(rep)
}

// cdcMissing is the answer to a request of a log there is not (any more);
// nil if all are there.
func (p *proxy) cdcMissing(r *cdcRequest) *cdcReply {
	s := p.d.schema.Load()
	for _, t := range r.Tables {
		if s.byCDC[t.Log] == nil {
			return &cdcReply{Failure: cdcGone, Log: t.Log}
		}
	}
	return nil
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

func (r *cdcTableRequest) ranges() []tokens {
	out := make([]tokens, len(r.Segments))
	for i, s := range r.Segments {
		out[i] = s.Range
	}
	return out
}

// cdcSafety finds how far the changes of a request's segments may be sent.
type cdcSafety struct {
	p *proxy
	r *cdcRequest
	// ranges are the ranges of the ring the segments lie in, parts how many
	// each has, and replica whether this node is a read replica of them all,
	// with the ring and metadata these are of.
	ring    *cluster.Ring
	schema  *Schema
	ranges  []hubRange
	parts   []int
	replica bool
}

// to returns the position up to which the changes of each table's segments
// may be sent (nil: not known yet; without the watermark's node, which is
// just below it), or false if this node is not a read
// replica of them all, and a channel closed when that changes.
func (c *cdcSafety) to() ([][][]byte, <-chan struct{}, bool) {
	p := c.p
	if ring, schema := p.ring.Load(), p.d.schema.Load(); ring != c.ring || schema != c.schema {
		c.ring, c.schema, c.ranges, c.parts, c.replica = ring, schema, nil, nil, true
		for _, t := range c.r.Tables {
			table := hubTable{storage: t.Storage}
			if def := schema.byCDC[t.Log]; def != nil {
				table.local = def.unordered()
			}
			for _, s := range t.Segments {
				rs := ringRanges(ring, s.Range)
				c.parts = append(c.parts, len(rs))
				for _, r := range rs {
					c.ranges = append(c.ranges, hubRange{table, r})
					c.replica = c.replica && p.replicates(t.Storage, r)
				}
			}
		}
	}
	if !c.replica {
		return nil, nil, false
	}
	at, changed := p.cdc.watermarks(c.ranges)
	out := make([][][]byte, len(c.r.Tables))
	n := 0
	var last accord.Timestamp
	var position []byte // of last: the segments mostly have the same
	for i, t := range c.r.Tables {
		out[i] = make([][]byte, len(t.Segments))
		for j := range t.Segments {
			low := at[0]
			for _, a := range at[:c.parts[n]] {
				if a.Less(low) {
					low = a
				}
			}
			at = at[c.parts[n]:]
			n++
			if low.IsZero() {
				continue
			}
			if position == nil || low != last {
				last, position = low, cdcPosition(accord.Timestamp{Epoch: low.Epoch, HLC: low.HLC})
			}
			out[i][j] = position
		}
	}
	return out, changed, true
}

// cdcPoll answers with the changes of the segments above their cursors, as
// soon as there are some it may send, or a segment is at the end of its log,
// or their new cursors after r.Wait.
func (p *proxy) cdcPoll(ctx context.Context, r *cdcRequest) (*cdcReply, error) {
	rep := &cdcReply{Tables: make([]cdcTableReply, len(r.Tables))}
	for i, t := range r.Tables {
		rep.Tables[i].Cursors = make([][]byte, len(t.Segments))
		for j, s := range t.Segments {
			rep.Tables[i].Cursors[j] = s.Cursor
		}
	}
	deadline := time.NewTimer(r.Wait)
	defer deadline.Stop()
	safety := &cdcSafety{p: p, r: r}
	for {
		safe, changed, ok := safety.to()
		if !ok {
			return &cdcReply{Failure: cdcNotReplica}, nil
		}
		news, left := false, r.MaxBytes
		for n := range r.Tables {
			i := (r.First + n) % len(r.Tables)
			t, out := &r.Tables[i], &rep.Tables[i]
			if old, err := p.cdcExpired(t, out.Cursors); err != nil {
				return nil, err
			} else if old {
				return &cdcReply{Failure: cdcTooOld, Log: t.Log}, nil
			}
			before := slices.Clone(out.Cursors)
			if left <= 0 {
				continue
			}
			var end []byte
			if l := safety.schema.EndedLogs[t.Log]; l != nil {
				end = l.endPosition()
			}
			for j, c := range out.Cursors {
				if len(c) == 0 && safe[i][j] != nil {
					// From now on: everything that comes is above it.
					out.Cursors[j], news = safe[i][j], true
				}
			}
			size, err := p.readLog(t, safe[i], out, left)
			// (After it was read: segments may be deleted meanwhile.)
			if rep := p.cdcDropped(t, before); rep != nil {
				return rep, nil
			}
			if err != nil {
				return nil, err
			}
			if left -= size; left <= 0 {
				rep.First = (i + 1) % len(r.Tables)
			}
			news = news || size > 0
			for j, c := range out.Cursors {
				if end != nil && bytes.Compare(t.Segments[j].Cursor, end) < 0 && bytes.Compare(c, end) >= 0 {
					news = true
				}
			}
		}
		if news || r.Wait <= 0 {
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
// the cursors of the request's segments.
func (p *proxy) cdcExpired(r *cdcTableRequest, cursors [][]byte) (bool, error) {
	t := p.d.schema.Load().byCDC[r.Log]
	if t == nil {
		return false, errBadKey
	}
	keep := t.CDCRetention
	if t.unordered() {
		// A stream may have gone back to the oldest (cdcStream.rewind), and
		// needs some time to get on.
		keep += cdcSlack - 60
	}
	oldest := p.d.opts.Now().Add(-time.Duration(keep) * time.Second).UnixMicro()
	for i, c := range cursors {
		if len(c) == 0 {
			continue
		}
		hlc, err := cdcPositionHLC(c)
		if err != nil {
			return false, err
		}
		if max(hlc, r.Segments[i].Since) < oldest {
			return true, nil
		}
	}
	return false, nil
}

// cdcDropped is the answer if changes above one of the cursors of the
// request's segments may have been deleted here to make room; nil if not.
func (p *proxy) cdcDropped(r *cdcTableRequest, cursors [][]byte) *cdcReply {
	floor := p.d.engine.LogFloor(r.Log)
	for i, c := range cursors {
		if cdcLost(c, r.Segments[i].Since, floor) {
			return &cdcReply{Failure: cdcDropped, Log: r.Log, Floor: floor}
		}
	}
	return nil
}

// cdcLost reports whether changes above a cursor, and since a time, may be
// among those up to floor.
func cdcLost(cursor []byte, since int64, floor []byte) bool {
	if len(cursor) == 0 || bytes.Compare(cursor, floor) >= 0 {
		return false
	}
	if since == 0 {
		return true
	}
	// (Some below the floor may be later than it, of an earlier epoch: by
	// as much as the nodes' clocks differ.)
	hlc, err := cdcPositionHLC(floor)
	return err != nil || hlc+time.Minute.Microseconds() >= since
}

// readLog adds to rep the changes of each segment above its cursor and
// below its safe position, up to maxBytes in all, and moves the cursors. It
// returns their size, or maxBytes if it stopped short of the safe positions.
func (p *proxy) readLog(r *cdcTableRequest, safe [][]byte, rep *cdcTableReply, maxBytes int) (int, error) {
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
		return 0, nil
	}
	size, skipped := 0, 0
	var last []byte
	var bad error
	var reread []int // records to look at
	err := p.d.engine.ReadLog(r.Log, from, to, func(key, value []byte) bool {
		tok, err := cdcKeyToken(key)
		if err != nil {
			bad = err
			return false
		}
		n := sort.Search(len(order), func(n int) bool { return r.Segments[order[n]].Range.Hi >= tok })
		if n == len(order) || !r.Segments[order[n]].Range.contains(tok) {
			return true
		}
		i := order[n]
		if len(rep.Cursors[i]) == 0 || bytes.Compare(key, rep.Cursors[i]) <= 0 || bytes.Compare(key, safe[i]) >= 0 {
			return true
		}
		if since := r.Segments[i].Since; since > 0 {
			hlc, err := cdcPositionHLC(key)
			if err != nil {
				bad = err
				return false
			}
			if hlc < since {
				// (Of an epoch before, or after with a clock behind. What
				// is read in one request is bounded all the same.)
				if skipped += len(key) + len(value); skipped >= cdcSkipBytes {
					last, size = key, max(size, maxBytes)
					return false
				}
				return true
			}
		}
		if t := p.d.schema.Load().byCDC[r.Log]; t != nil && t.unordered() && cdcRereads(value) {
			reread = append(reread, len(rep.Records))
		}
		rep.Records = append(rep.Records, cdcRecord{key, value})
		if size += len(key) + len(value); size >= maxBytes {
			last = key
			return false
		}
		return true
	})
	if err := cmp.Or(err, bad); err != nil {
		return 0, err
	}
	for _, i := range reread {
		rec := &rep.Records[i]
		if rec.Value, err = p.d.rereadRecord(r.Log, rec.Key, rec.Value); err != nil {
			return 0, err
		}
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
	return size, nil
}

// cdcCopy reads a page of the table's rows in a segment, after r.After, with
// every change below its cursor in them (which it sets if it has none yet).
// Each record is a row's key and its live cells.
func (p *proxy) cdcCopy(ctx context.Context, r *cdcRequest) (*cdcReply, error) {
	t := r.Tables[0]
	if len(t.Segments) != 1 {
		return nil, errors.New("db: a copy reads one segment")
	}
	seg := t.Segments[0]
	var records []cdcRecord
	rep := &cdcReply{}
	safety := &cdcSafety{p: p, r: r}
	for {
		tables, changed, ok := safety.to()
		if !ok {
			return &cdcReply{Failure: cdcNotReplica}, nil
		}
		if safety.schema.EndedLogs[t.Log] != nil {
			return &cdcReply{Failure: cdcEnded, Log: t.Log}, nil
		}
		safe := tables[0][0]
		if len(seg.Cursor) == 0 {
			seg.Cursor = safe
		}
		if safe != nil && bytes.Compare(safe, seg.Cursor) >= 0 {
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
	cursors := [][]byte{seg.Cursor}
	if old, err := p.cdcExpired(&t, cursors); err != nil {
		return nil, err
	} else if old {
		return &cdcReply{Failure: cdcTooOld, Log: t.Log}, nil
	}
	if rep := p.cdcDropped(&t, cursors); rep != nil {
		return rep, nil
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
	lt, err := d.engine.Table(t.Storage)
	if errors.Is(err, lsm.ErrUnknownTable) && d.schema.Load().EndedLogs[t.Log] != nil {
		return &cdcReply{Failure: cdcEnded, Log: t.Log}, nil
	}
	if err != nil {
		return nil, err
	}
	it, err := lt.NewIter(lo, hi)
	if err != nil {
		return nil, err
	}
	defer it.Close()
	shadow := p.newShadower(t.Storage, lt, true, lo)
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
				records = append(records, cdcRecord{slices.Clone(key), live})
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
	rep.Tables = []cdcTableReply{{Records: records, Cursors: cursors}}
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
	segs := r.Tables[0].ranges()
	slices.SortFunc(segs, func(a, b tokens) int { return cmpInt(a.Lo, b.Lo) })
	rep := &cdcReply{}
	var records []cdcRecord
	read, size := 0, 0
	var bad error
	err := p.d.engine.ReadLog(r.Tables[0].Log, r.After, nil, func(key, value []byte) bool {
		tok, err := cdcKeyToken(key)
		if err != nil {
			bad = err
			return false
		}
		n := sort.Search(len(segs), func(n int) bool { return segs[n].Hi >= tok })
		if n < len(segs) && segs[n].contains(tok) {
			records = append(records, cdcRecord{key, value})
			size += len(key) + len(value)
		}
		// (Records of other ranges count for less: a page takes a bounded
		// time.)
		if read += len(key) + len(value); size >= cdcPageBytes || read >= 32*cdcPageBytes {
			rep.Next = key
			return false
		}
		return true
	})
	rep.Tables = []cdcTableReply{{Records: records}}
	rep.Floor = p.d.engine.LogFloor(r.Tables[0].Log) // (once read)
	return rep, cmp.Or(err, bad)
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

// fetchCDCLog copies to this node the records of a CDC log in ranges it
// takes over, from a replica of them that has every transaction this node is
// not sent. Applying one again changes nothing. They are durable when it
// returns: unlike those of the transactions this node applies, they are not
// in Accord's journal, and could not be applied again after a crash.
func (p *proxy) fetchCDCLog(ctx context.Context, from string, log lsm.TableID, ranges []tokens) error {
	if err := p.copyCDCLog(ctx, from, log, ranges); err != nil {
		return err
	}
	if p.d.wo.Sync {
		return nil // each write is
	}
	return p.d.engine.SyncWAL()
}

func (p *proxy) copyCDCLog(ctx context.Context, from string, log lsm.TableID, ranges []tokens) error {
	var after []byte
	for {
		t := p.d.schema.Load().byCDC[log]
		if t == nil {
			return nil // forgotten
		}
		r := &cdcRequest{Op: "page", Tables: tableRanges(t, ranges), After: after}
		rctx, cancel := context.WithTimeout(ctx, time.Minute)
		rep, err := p.cdcAsk(rctx, from, r)
		cancel()
		if err != nil {
			return err
		}
		if rep.Failure == cdcGone {
			return nil
		} else if rep.Failure != "" {
			return errors.New("db: copying changes: " + rep.Failure)
		}
		if rep.Floor != nil {
			// What it lacks this node lacks too.
			if err := p.d.engine.RaiseLogFloor(log, rep.Floor); err != nil {
				return err
			}
		}
		var ws []write
		for _, rec := range rep.Tables[0].Records {
			ws = append(ws, write{table: log, key: rec.Key, value: rec.Value})
		}
		if err := p.d.applyLogged(nil, ws); err != nil && p.d.schema.Load().byCDC[log] != nil {
			return err
		}
		if len(rep.Next) == 0 {
			return nil
		}
		after = rep.Next
	}
}

// cdcMoves gathers the CDC logs to copy with ranges that move, by table
// and by source and destination, so that each log is read once per pair.
type cdcMoves map[cdcMove][]tokens

type cdcMove struct {
	log      lsm.TableID
	from, to string
}

// add notes that the range (start, end] of a table moves.
func (m cdcMoves) add(t *Table, from, to string, start, end int64) {
	if t.CDCLog == 0 {
		return
	}
	k := cdcMove{t.CDCLog, from, to}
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
			return fmt.Errorf("db: copying changes from %s to %s: %w", k.from, k.to, err)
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
	_, err := p.cdcAsk(ctx, k.to, &cdcRequest{Op: "fetch", Tables: tableRanges(t, ranges), From: k.from})
	return err
}

// tableRanges asks for ranges of a table's log.
func tableRanges(t *Table, ranges []tokens) []cdcTableRequest {
	r := cdcTableRequest{Storage: t.Storage, Log: t.CDCLog}
	for _, rg := range ranges {
		r.Segments = append(r.Segments, cdcSegment{Range: rg})
	}
	return []cdcTableRequest{r}
}
