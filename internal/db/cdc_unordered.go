// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

package db

import (
	"bytes"
	"errors"
	"hash/crc32"
	"math"
	"slices"
	"sync"
	"time"

	"github.com/horusdb/horus/internal/accord"
	"github.com/horusdb/horus/internal/cluster"
	"github.com/horusdb/horus/internal/storage/lsm"
	"github.com/horusdb/horus/internal/storage/row"
)

// Tables with cdc = true (docs/cdc.md, "cdc = true"): their writes are plain
// ones, which the replicas are not agreed on the order of. Each replica records
// the change a write makes to the rows as it has them, when it gets it: from a
// client, late as a hint, or from a repair. A write that changes nothing here is
// not recorded.
//
// The records are like those of cdc = 'order' (cdc_log.go), but for their
// position, which is of this replica's clock: a stream reads a range from one
// replica (cdcStream.pickLocal), in the order of that one's records. As the
// rows of the last one are those the replica has, what a client has of a row
// after it is what the replica has.

// unordered reports whether the table's changes are recorded by each replica on
// its own.
func (t *Table) unordered() bool { return t.CDCLog != 0 && t.Params.CDC == cdcOn }

// cdcLocal gives the records this node makes on its own their positions.
type cdcLocal struct {
	mu sync.Mutex
	// writing are the positions of records that are not in the log yet.
	writing map[accord.Timestamp]bool
	// partitions are locked from reading rows until they are written.
	partitions [1024]sync.Mutex
}

// localPosition returns a position above all this node gave, of the metadata
// there is.
func (p *proxy) localPosition() (*Schema, accord.Timestamp) {
	sc := p.d.schema.Load()
	at := p.accord.Timestamp()
	at.Epoch = sc.Epoch
	return sc, at
}

// begin returns a position for new records, with the metadata it is of. end is
// to be called once they are in the log, or never will be.
func (l *cdcLocal) begin(p *proxy) (sc *Schema, at accord.Timestamp, end func()) {
	l.mu.Lock()
	defer l.mu.Unlock()
	sc, at = p.localPosition()
	l.writing[at] = true
	return sc, at, func() {
		l.mu.Lock()
		defer l.mu.Unlock()
		delete(l.writing, at)
	}
}

// watermark returns a position below which every record is in the log.
func (l *cdcLocal) watermark(p *proxy) accord.Timestamp {
	l.mu.Lock()
	defer l.mu.Unlock()
	_, low := p.localPosition()
	for at := range l.writing {
		if at.Less(low) {
			low = at
		}
	}
	return low
}

// partitionWrites are the writes of a batch to a partition of a table.
type partitionWrites struct {
	t      *Table
	prefix []byte
	writes []write
}

// captured is what is written along with writes to unordered tables.
type captured struct {
	rows, records []write
	keys          []accord.Key
}

// captureLocal reads the rows that writes change here, and returns the records
// of it. done is to be called once all is written, or failed to be: until then
// other writes to the partitions wait. With expire, writes are the rows of
// which cells expired.
func (d *DB) captureLocal(writes []write, expire bool) (c captured, done func(), err error) {
	done = func() {}
	sc := d.schema.Load()
	if d.proxy == nil || !slices.ContainsFunc(writes, func(w write) bool { t := sc.byStorage[w.table]; return t != nil && t.unordered() }) {
		return c, done, nil
	}
	var parts []*partitionWrites
	byKey := map[accord.Key]*partitionWrites{}
	var locks []int
	for _, w := range writes {
		t := sc.byStorage[w.table]
		if t == nil || !t.unordered() {
			continue
		}
		_, pk, rest, err := parsePartition(w.key)
		if err != nil {
			return c, done, err
		}
		k := accordKey(w.table, pk)
		part := byKey[k]
		if part == nil {
			part = &partitionWrites{t: t, prefix: w.key[:len(w.key)-len(rest)]}
			byKey[k], parts = part, append(parts, part)
			c.keys = append(c.keys, k)
			locks = append(locks, int(crc32.ChecksumIEEE([]byte(k.ID))%uint32(len(d.cdcLocal.partitions))))
		}
		part.writes = append(part.writes, w)
	}
	slices.Sort(locks) // (all in one order: no deadlock)
	locks = slices.Compact(locks)
	for _, i := range locks {
		d.cdcLocal.partitions[i].Lock()
	}
	sc, at, end := d.cdcLocal.begin(d.proxy)
	done = func() {
		end()
		for _, i := range locks {
			d.cdcLocal.partitions[i].Unlock()
		}
	}
	nowSec := d.opts.Now().Unix()
	for _, part := range parts {
		// (Its log may have ended meanwhile, which only now is known for sure.)
		t := sc.byStorage[part.t.Storage]
		if t == nil || !t.unordered() {
			continue
		}
		changes, expired, err := d.localChanges(t, part, nowSec, expire)
		if err != nil {
			return c, done, err
		}
		_, pk, _, err := parsePartition(part.prefix)
		if err != nil {
			return c, done, err
		}
		tok := tokenOf(part.prefix)
		for _, x := range expired {
			c.rows = append(c.rows, write{table: t.Storage, key: append(slices.Clip(part.prefix), x.suffix...), value: row.Append(nil, x.row), token: tok})
		}
		// A node that a range is moving to may not have its rows yet: the
		// record is only that there was a change.
		partial := !d.proxy.replicates(t.Storage, tokens{tok, tok})
		for i, ch := range changes {
			ch.epoch = sc.Epoch
			value := ch.encode()
			if partial {
				value = (&cdcChange{epoch: ch.epoch, suffix: ch.suffix, reread: true}).encode()
			}
			c.records = append(c.records, write{table: t.CDCLog, key: cdcKey(at, pk, i), value: value, token: tok})
		}
	}
	return c, done, nil
}

// everyCell has partitionImages return all that is stored: a write may be older
// than what it finds.
const everyCell = math.MinInt64 + 2

// localChanges returns the changes writes make to the rows of a partition as
// this node has them.
func (d *DB) localChanges(t *Table, part *partitionWrites, nowSec int64, expire bool) ([]*cdcChange, []expiredRow, error) {
	f := &footprint{limit: limitNone}
	for _, w := range part.writes {
		suffix := w.key[len(part.prefix):]
		if len(suffix) == 0 {
			continue // (the partition is the row)
		}
		if suffix[0] != headerSuffix && suffix[0] != tombstoneSuffix {
			f.ranges = append(f.ranges, keyRange{start: suffix, point: true})
			continue
		}
		var static []row.Cell
		dels := deletions{partition: row.NoTimestamp}
		if err := addPartitionEntry(suffix, w.value, &static, &dels); err != nil {
			return nil, nil, err
		}
		f.whole = f.whole || dels.partition != row.NoTimestamp
		for _, r := range dels.ranges {
			f.ranges = append(f.ranges, keyRange{start: r.start, end: r.end})
		}
	}
	im, err := d.partitionImages(t, part.prefix, f, everyCell, nowSec)
	if err != nil {
		return nil, nil, err
	}
	// (Cells expire one by one: a tombstone of the whole row would hide older
	// writes that are still to come.)
	changes, expired, err := im.changes(t, part.prefix, part.writes, everyCell, nowSec, expire)
	if err != nil {
		return nil, nil, err
	}
	changes = slices.DeleteFunc(changes, func(c *cdcChange) bool {
		return c.before != nil && c.after != nil && slices.EqualFunc(c.before.Cells, c.after.Cells, func(a, b row.Cell) bool {
			return row.Compare(&a, &b) == 0 && a.Timestamp == b.Timestamp && a.LocalDeletionTime == b.LocalDeletionTime && bytes.Equal(a.Value, b.Value)
		})
	})
	return changes, expired, nil
}

// expireLocal records what expired of rows of a partition here.
func (p *proxy) expireLocal(t *Table, prefix []byte, rows [][]byte) error {
	var ws []write
	for _, suffix := range rows {
		ws = append(ws, write{table: t.Storage, key: append(slices.Clip(prefix), suffix...),
			value: row.Append(nil, &row.Row{Deletion: row.Deletion{MarkedForDeleteAt: row.NoTimestamp}}), token: tokenOf(prefix)})
	}
	c, done, err := p.d.captureLocal(ws, true)
	if err == nil {
		err = p.d.applyBatch(c.rows, c.records)
	}
	done()
	if err == nil && len(c.records) > 0 {
		p.cdc.appliedAll(c.keys)
	}
	return err
}

// repairRows writes the rows of files another replica sent in a repair that are
// not here as they are there, to have the changes they make recorded. (Files are
// added to the table whole otherwise: its commit log does not get them.) In an
// incremental repair they are added to the session's pending set: like any other
// write, they would be new to the next repair.
func (p *proxy) repairRows(t *Table, lt *lsm.Table, paths []string, repair string) error {
	var ws []write
	size := 0
	flush := func() error {
		if len(ws) == 0 {
			return nil
		}
		var err error
		if repair == "" {
			err = p.d.applyLogged(ws, nil)
		} else if err = p.touchRepair(repair); err == nil {
			err = p.d.addPending(lt, repair, ws)
		}
		if err == nil && repair != "" && p.touchRepair(repair) != nil {
			// (See fetchFiles.)
			_, _ = lt.FinishRepair(repair, 0)
			err = errUnknownRepairSession
		}
		ws, size = nil, 0
		return err
	}
	for _, path := range paths {
		if err := lsm.ReadFile(p.d.fs, path, func(key, value []byte) error {
			if has, err := hasRow(lt, key, value); err != nil || has {
				return err
			}
			ws = append(ws, write{table: t.Storage, key: slices.Clone(key), value: slices.Clone(value), token: tokenOf(key)})
			if size += len(key) + len(value); size < 1<<20 {
				return nil
			}
			return flush()
		}); err != nil {
			return err
		}
		if err := flush(); err != nil { // (addPending needs them in order)
			return err
		}
	}
	return nil
}

// hasRow reports whether writing value to a key would leave it as it is.
func hasRow(lt *lsm.Table, key, value []byte) (bool, error) {
	old, err := lt.Get(key)
	if errors.Is(err, lsm.ErrNotFound) {
		return false, nil
	} else if err != nil {
		return false, err
	}
	if bytes.Equal(old, value) {
		return true, nil
	}
	merged, err := row.Merge(nil, old, value)
	return bytes.Equal(old, merged), err
}

// addPending adds rows of an unordered table, in key order, to the pending set
// of an incremental repair, and the records of the changes they make to the
// commit log. The records are durable first: after a crash there may be some of
// rows that did not get here, which the next repair brings again.
func (d *DB) addPending(lt *lsm.Table, repair string, rows []write) error {
	c, done, err := d.captureLocal(rows, false)
	defer func() { done() }()
	if err != nil {
		return err
	}
	b := lsm.NewBatch()
	for _, w := range c.rows {
		b.Put(w.table, w.key, w.value)
	}
	for _, r := range c.records {
		b.Log(r.table, r.key, r.value)
	}
	entries := make([]lsm.Entry, len(rows))
	for i, w := range rows {
		entries[i] = lsm.Entry{Key: w.key, Value: w.value}
	}
	d.tableMu.RLock()
	noted, err := d.expiry.note(b, append(slices.Clip(rows), c.rows...))
	if err == nil {
		err = d.engine.Apply(b, lsm.Sync)
	}
	if err == nil {
		err = lt.AddPending(repair, entries)
	}
	noted()
	d.tableMu.RUnlock()
	if err == nil && len(c.records) > 0 {
		d.proxy.cdc.appliedAll(c.keys)
	}
	return err
}

// rereadRecord returns, for a record of a change to a row that was not all here
// (cdcChange.reread), one with the row as it is now.
func (d *DB) rereadRecord(log lsm.TableID, key, value []byte) ([]byte, error) {
	c, err := decodeCDCChange(value)
	if err != nil || !c.reread {
		return value, err
	}
	c.reread, c.unread = false, true
	t := d.schema.Load().byCDC[log]
	_, _, pk, err := parseCDCKey(key)
	if err != nil {
		return nil, err
	}
	if t == nil {
		return c.encode(), nil // (so is its log, at any moment)
	}
	prefix := partitionPrefix(pk)
	f := &footprint{limit: limitNone}
	if len(c.suffix) > 0 && c.suffix[0] != headerSuffix {
		f.ranges = []keyRange{{start: c.suffix, point: true}}
	}
	nowSec := d.opts.Now().Unix()
	im, err := d.partitionImages(t, prefix, f, everyCell, nowSec)
	if err != nil {
		if d.schema.Load().EndedLogs[log] != nil {
			return c.encode(), nil // its rows are no more
		}
		return nil, err
	}
	if v := im.rows[string(c.suffix)]; v != nil {
		// (What the row is after it is written again.)
		changes, _, err := im.changes(t, prefix, []write{{table: t.Storage, key: append(slices.Clip(prefix), c.suffix...), value: v}}, everyCell, nowSec, false)
		if err != nil {
			return nil, err
		}
		for _, ch := range changes {
			if bytes.Equal(ch.suffix, c.suffix) {
				c.after = ch.after
			}
		}
	}
	return c.encode(), nil
}

// ---- streams of them ----

// cdcSwitchAfter is how long the replica that a range is read from may not
// answer until another one is: going on with that one repeats many changes.
const cdcSwitchAfter = 30 * time.Second

// pickLocal chooses the replica to read a range of an unordered table from: the
// one it was read from, whose positions are its own, unless that is gone; "" to
// wait. Another one may have got writes long before, which the first one never
// did: its changes are sent from the start of the last repair (cdc_repaired.go).
func (s *cdcStream) pickLocal(pc *cdcPiece, t *Table, reps []*cluster.Node) string {
	now := time.Now()
	i := slices.IndexFunc(reps, func(n *cluster.Node) bool { return n.HostID == pc.node })
	if i >= 0 && len(pc.cursor) > 0 {
		n := reps[i]
		lost, ok := s.lost[n.HostID]
		if !ok && (!s.p.up(n) || now.Before(s.avoid[n.Addr])) {
			lost, ok = now, true
			s.lost[n.HostID] = lost
		}
		switch {
		case ok && now.Sub(lost) >= s.p.opts.CDCSwitchAfter:
			reps = slices.Delete(slices.Clone(reps), i, i+1)
		case s.p.up(n) && !now.Before(s.avoid[n.Addr]):
			return n.Addr
		default:
			return ""
		}
	}
	addr := s.pick(reps)
	if addr == "" {
		return ""
	}
	to := reps[slices.IndexFunc(reps, func(n *cluster.Node) bool { return n.Addr == addr })].HostID
	if pc.node != "" && pc.node != to && len(pc.cursor) > 0 {
		if err := s.rewind(pc, t, addr); err != nil {
			s.avoid[addr] = now.Add(cdcAvoid)
			return ""
		}
	}
	pc.node = to
	delete(s.lost, to)
	return addr
}

// rewind has a piece begin again at the start of the last repair that the
// replica it was read from had when it was, of which the next one, addr, knows.
// Without one, all the changes that are kept are sent.
func (s *cdcStream) rewind(pc *cdcPiece, t *Table, addr string) error {
	since := pc.since
	if since == 0 {
		at, err := cdcPositionHLC(pc.cursor)
		if err != nil {
			return err
		}
		u := func(tok int64) uint64 { return uint64(tok) ^ (1 << 63) }
		res, err := s.p.repairStep(addr, treeRequest{Op: "since", Table: uint64(t.Storage), First: u(pc.Lo), Last: u(pc.Hi), At: at})
		if err != nil {
			return err
		}
		oldest := s.p.d.opts.Now().Add(-time.Duration(t.CDCRetention)*time.Second + time.Minute).UnixMicro()
		since = min(at, max(res.Since, oldest))
	}
	pc.since = max(since, 1)
	pc.cursor = cdcPosition(accord.Timestamp{HLC: pc.since})
	pc.floor = pc.cursor
	return nil
}

// replicatesKeys reports whether this node is a read replica of the keys from lo
// to hi (nil: the last) of a table.
func (p *proxy) replicatesKeys(storage lsm.TableID, lo, hi []byte) bool {
	r := tokens{math.MinInt64, math.MaxInt64}
	if len(lo) >= 8 {
		r.Lo = tokenOf(lo)
	}
	if len(hi) >= 8 {
		if r.Hi = tokenOf(hi); len(hi) == 8 && r.Hi > r.Lo {
			r.Hi-- // (hi itself is not among them)
		}
	}
	return p.replicates(storage, r)
}
