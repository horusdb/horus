// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

package db

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"time"

	"github.com/horusdb/horus/internal/accord"
	"github.com/horusdb/horus/internal/cql"
	"github.com/horusdb/horus/internal/storage/lsm"
	"github.com/horusdb/horus/internal/storage/row"
	"github.com/horusdb/horus/internal/types"
)

// Change data capture (docs/cdc.md). A table with cdc = 'order' (and
// transactional_mode = 'full') keeps a log of its changes: each row a
// transaction inserts, updates or deletes, as it was before and as it is
// after.
//
// The coordinator of a transaction computes its changes where it computes
// its writes (accordAgent.Execute), from the rows as they were, which the
// transaction's reads bring along (readImages), and adds them to the writes
// of their partition. Every replica therefore applies the same change
// records, at the same positions, atomically with the rows, whichever node
// executed the transaction, or recovered it.
//
// Cassandra's CDC instead hard-links each replica's commit log segments,
// which hold what was written, not the rows, once per replica and in the
// order each received it.
//
// This file captures; cdc_log.go is the log, cdc_stream.go what a replica
// serves of it, and cdc_server.go the stream clients see.

const (
	// maxCDCRows and maxCDCBytes bound the rows of a partition that a
	// transaction may change in a table that captures its changes: a
	// partition or range deletion reads them all, and logs one deletion for
	// each.
	maxCDCRows  = 10000
	maxCDCBytes = 16 << 20
	// cdcTries is how many times a transaction is made again because the
	// table started capturing changes meanwhile.
	cdcTries = 3
	// cdcRetryDelay is how long it waits before the second time (twice as
	// long before the third): for the nodes to have the new definition.
	cdcRetryDelay = 10 * time.Millisecond
)

// The values of cdc.
const (
	cdcOff = ""
	// cdcOn: each replica records the changes writes make to its own rows, as
	// they come (cdc_unordered.go).
	cdcOn = "true"
	// cdcOrder: the rows before and after each change, in one order.
	cdcOrder = "order"
)

// cdcOption is the table's cdc, as CQL.
func (t *Table) cdcOption() string {
	if t.CDCLog == 0 {
		return "false"
	}
	if t.Params.CDC == cdcOn {
		return cdcOn
	}
	return cqlString(t.Params.CDC)
}

var (
	// accordCDCChanged is the result of a transaction that wrote nothing
	// because the table started another CDC log after it was made.
	accordCDCChanged = []byte(`{"CDCChanged":true}`)
)

var errTooManyChanges = invalidf("A statement or transaction may touch at most %d rows (or %d MiB) of a partition of a table with cdc enabled, as each change is recorded: delete a part of the rows at a time", maxCDCRows, maxCDCBytes>>20)

// accordOutcome turns the results of transactions that wrote nothing into
// errors.
func accordOutcome(out []byte, err error) ([]byte, error) {
	switch {
	case err != nil:
		return nil, err
	case bytes.HasPrefix(out, accordRefusedPrefix):
		var r accordRefusal
		if err := json.Unmarshal(out, &r); err != nil {
			return nil, err
		}
		return nil, &requestError{kind: r.Kind, msg: r.Refused}
	case bytes.Equal(out, accordCDCChanged):
		return nil, errAccordSchemaChanged
	}
	return out, nil
}

// planCDC starts or stops a table's CDC log as its definition changes
// from old (nil if created) to nt.
func (d *DB) planCDC(next *Schema, old, nt *Table, props []cql.Property) error {
	if nt.Params.CDC == cdcOff {
		if old != nil {
			next.endLog(old, logStopped, d.opts.Now())
		}
		nt.CDCLog, nt.CDCRetention, nt.CDCStart = 0, 0, cdcStart{}
		return nil
	}
	full := nt.Params.TransactionalMode == txnModeFull
	off := nt.Params.TransactionalMode == txnModeOff || nt.Params.TransactionalMode == ""
	if nt.CDCLog != 0 {
		switch {
		case old != nil && old.CDCLog != 0 && old.Params.CDC != nt.Params.CDC:
			return invalidf("cdc is %s: set cdc = false first", old.cdcOption())
		case nt.Params.CDC == cdcOn && !off:
			return invalidf("cdc = true needs transactional_mode 'off': set cdc = false first")
		case nt.Params.CDC == cdcOrder && !full:
			return invalidf("cdc needs transactional_mode 'full': set cdc = false first")
		}
		return nil
	}
	// (Older versions accepted the option on any table and captured
	// nothing: such a table captures once cdc is set again.)
	if !slices.ContainsFunc(props, func(p cql.Property) bool { return p.Name == "cdc" }) {
		return nil
	}
	switch {
	case d.proxy == nil:
		return invalidf("cdc needs a node of a cluster (-listen-address)")
	case nt.Params.CDC == cdcOn && !off:
		return invalidf("cdc = true needs transactional_mode 'off': with 'full', use cdc = 'order'")
	case nt.Params.CDC == cdcOrder && !full:
		return invalidf("cdc = 'order' needs transactional_mode 'full': only Accord gives the changes one order on every replica (cdc = true does without)")
	case nt.IsCounter():
		return invalidf("cdc is not supported on counter tables")
	}
	nt.CDCLog = next.newStorageID()
	nt.CDCRetention = max(1, int64(d.proxy.opts.CDCRetention/time.Second))
	nt.CDCStart = next.cdcStart(d.opts.Now(), old == nil)
	return nil
}

// cdcReplicationConflict refuses to change the replication of a keyspace
// with tables that capture changes: their new replicas get the rows by
// repair, which does not carry the logs, and would serve streams with
// changes missing.
func cdcReplicationConflict(k *Keyspace) error {
	for _, t := range k.Tables {
		if t.CDCLog != 0 {
			return invalidf("Table %s.%s has cdc enabled: set cdc = false, change the replication, repair the keyspace, turn cdc on again and restart its change streams from a new copy", k.Name, t.Name)
		}
	}
	return nil
}

// cdcTableOf is the table of a key, if it captures its changes in sc with
// transactions (cdc = 'order').
func cdcTableOf(sc *Schema, k accord.Key) *Table {
	id, _, err := splitAccordKey(k)
	if err != nil || sc == nil {
		return nil
	}
	if t := sc.byStorage[id]; t != nil && t.CDCLog != 0 && !t.unordered() {
		return t
	}
	return nil
}

// capturing returns the table of a transaction's key if the transaction,
// executed with sc, records its changes there.
func capturing(sc *Schema, txn *accord.Txn, k accord.Key) *Table {
	if txn.Kind != accord.Write {
		return nil
	}
	return cdcTableOf(sc, k)
}

// cdcSuperseded reports whether a table a transaction writes, made with the
// schema sc, has another CDC log at the epoch it executes in, or none, or one
// where it had none: the transaction then writes nothing, and is made again.
// So a log has every change of the epochs from the one that started it to the
// one that ended it, and of no other:
//
//   - a stream that starts in one of them misses nothing: a transaction
//     either is of an earlier epoch, and any copy includes it, or records its
//     changes;
//   - once every transaction below the epoch that ended a log has applied,
//     the log is complete.
func (d *DB) cdcSuperseded(sc *Schema, txn *accord.Txn, epoch int64) bool {
	if txn.Kind != accord.Write {
		return false
	}
	at := d.schema.Load()
	logIn := func(k accord.Key) lsm.TableID { return cdcLogOf(at, k) }
	if now := at; now.Epoch > epoch {
		d.schemas.mu.Lock()
		i := slices.IndexFunc(d.schemas.list, func(s *Schema) bool { return s.Epoch == epoch })
		if i >= 0 {
			at = d.schemas.list[i]
		}
		d.schemas.mu.Unlock()
		if i < 0 {
			// From before this node started, or one it skipped.
			logIn = func(k accord.Key) lsm.TableID {
				id, _, err := splitAccordKey(k)
				if err != nil {
					return 0
				}
				return now.logIn(id, epoch)
			}
		}
	}
	return slices.ContainsFunc(txn.Keys, func(k accord.Key) bool { return cdcLogOf(sc, k) != logIn(k) })
}

// cdcLogOf is the CDC log of a key's table in sc, 0 if it has none.
func cdcLogOf(sc *Schema, k accord.Key) lsm.TableID {
	if t := cdcTableOf(sc, k); t != nil {
		return t.CDCLog
	}
	return 0
}

// errTableReplaced: a transaction wrote nothing, or a read found nothing to
// read, because the table was truncated or dropped meanwhile. The statement runs again (DB.Execute), on
// the table there is now.
var errTableReplaced = invalidf("A table was truncated or dropped during the statement; retry it")

// replaced reports whether the storage of one of the keys is no more.
func (d *DB) replaced(keys []accord.Key) bool {
	s := d.schema.Load()
	return slices.ContainsFunc(keys, func(k accord.Key) bool {
		id, _, err := splitAccordKey(k)
		return err == nil && s.byStorage[id] == nil
	})
}

// ---- the rows before a transaction ----

// images are the rows of a partition a transaction may change, as they are
// before it: the cells the last change recorded left (recordedCell: some may
// have expired since), with what could shadow the transaction's own
// writes (data a client dated in the future, before the table's writes
// went through Accord).
type images struct {
	dels deletions
	// unread: they were not read, as the transaction only replaces whole rows
	// (replacesRows).
	unread bool
	// rows are the encoded rows, by key suffix (what follows the partition
	// prefix); the static row is under headerSuffix.
	rows map[string][]byte
}

const (
	imagesOK      = 0
	imagesTooMany = 1
	imagesUnread  = 2
)

// footprint is the part of a partition a transaction may change.
type footprint struct {
	whole  bool
	ranges []keyRange
	limit  int
}

// What happens at maxCDCRows and maxCDCBytes.
const (
	limitFails = 0
	limitStops = 1 // the first rows do
	limitNone  = 2
)

// footprintOf returns what a transaction may change of a partition of t.
func (d *DB) footprintOf(sc *Schema, t *Table, txn *accord.Txn, k accord.Key) (*footprint, error) {
	st, e, u, err := d.accordStatement(sc, txn)
	if err != nil {
		return nil, err
	}
	if u.Mode == expireMode {
		return &footprint{ranges: rowRanges(u.Rows), limit: limitStops}, nil
	}
	var mods []boundModification
	if tx, ok := st.(*txnStmt); ok {
		for _, ms := range tx.allMods() {
			for _, m := range ms {
				mods = append(mods, boundModification{m: m, e: e})
			}
		}
	} else if u.Mode != "read" {
		if mods, _, err = d.accordMods(sc, txn); err != nil {
			return nil, err
		}
	}
	f := &footprint{}
	for _, bm := range mods {
		if bm.m.t.Storage != t.Storage {
			continue
		}
		keys, err := stmtPartitions(bm.e, t, bm.m.where)
		if err != nil {
			return nil, err
		}
		if !slices.Contains(keys, k) || len(t.Clustering) == 0 || bm.m.ofStaticRow() {
			continue
		}
		if len(bm.m.where.ck) == 0 && bm.m.where.slice == nil {
			f.whole = true
			continue
		}
		bm.e.usedRef = false
		ranges, err := bm.m.where.clusteringRanges(bm.e, t)
		switch {
		case bm.e.usedRef:
			// The rows depend on what the transaction reads.
			f.whole = true
		case err != nil:
			return nil, err
		}
		f.ranges = append(f.ranges, ranges...)
	}
	return f, nil
}

// replacesRows reports whether all that a transaction does to a partition of
// t is to insert rows with all their columns. What the rows are after it does
// not depend on what they were, which is then not read.
func (d *DB) replacesRows(sc *Schema, t *Table, txn *accord.Txn, k accord.Key) (bool, error) {
	var mode struct{ Mode string }
	if err := unmarshalUpdate(txn, &mode); err != nil || mode.Mode != "write" {
		return false, err
	}
	mods, _, err := d.accordMods(sc, txn)
	if err != nil {
		return false, err
	}
	for _, bm := range mods {
		if bm.m.t.Storage != t.Storage {
			continue
		}
		keys, err := stmtPartitions(bm.e, t, bm.m.where)
		if err != nil {
			return false, err
		}
		if !slices.Contains(keys, k) {
			continue
		}
		if ok, err := bm.m.replacesRows(bm.e); err != nil || !ok {
			return false, err
		}
	}
	return true, nil
}

// replacesRows reports whether the statement leaves nothing of what its rows
// were, and records a row in their place: an INSERT of every column. (Not an
// UPDATE of every column: without a row marker, whether the row is there if all
// are null depends on what it was. Nor a DELETE: the row it deletes is all
// there is to tell.)
func (m *modification) replacesRows(e *execCtx) (bool, error) {
	if m.kind != insertKind {
		return false, nil
	}
	set := map[*Column]bool{}
	for i := range m.ops {
		op := &m.ops[i]
		// (The static columns are a row of their own, seldom all set.)
		if op.kind != opSet || op.col.Kind == Static {
			return false, nil
		}
		if _, st, err := op.t.bind(e); err != nil || st == vUnset {
			return false, err
		}
		set[op.col] = true
	}
	for _, c := range m.t.Columns {
		if c.Kind == Regular && !set[c] {
			return false, nil
		}
	}
	return true, nil
}

// readImages adds to what a transaction read of a partition (out) the rows
// it may change there.
func (d *DB) readImages(sc *Schema, t *Table, txn *accord.Txn, k accord.Key, at accord.Timestamp, out []byte) ([]byte, error) {
	var u struct{ NowSec int64 }
	if err := unmarshalUpdate(txn, &u); err != nil {
		return nil, err
	}
	b := binary.AppendUvarint(nil, uint64(len(out)))
	b = append(b, out...)
	switch whole, err := d.replacesRows(sc, t, txn, k); {
	case err != nil:
		return nil, err
	case whole:
		return append(b, imagesUnread), nil
	}
	f, err := d.footprintOf(sc, t, txn, k)
	if err != nil {
		return nil, err
	}
	_, pk, err := splitAccordKey(k)
	if err != nil {
		return nil, err
	}
	im, err := d.partitionImages(t, partitionPrefix(pk), f, at.HLC, u.NowSec)
	if errors.Is(err, errTooManyChanges) {
		return append(b, imagesTooMany), nil
	}
	if err != nil {
		return nil, err
	}
	b = append(b, imagesOK)
	b = binary.AppendVarint(b, im.dels.partition)
	b = binary.AppendUvarint(b, uint64(len(im.dels.ranges)))
	for _, r := range im.dels.ranges {
		b = appendBytes(b, r.start)
		b = appendBytes(b, r.end)
		b = binary.AppendVarint(b, r.ts)
	}
	b = binary.AppendUvarint(b, uint64(len(im.rows)))
	for suffix, v := range im.rows {
		b = appendBytes(b, []byte(suffix))
		b = appendBytes(b, v)
	}
	return b, nil
}

// partitionImages reads the rows of f in the partition of prefix p.
func (d *DB) partitionImages(t *Table, p []byte, f *footprint, at, nowSec int64) (*images, error) {
	d.tableMu.RLock()
	defer d.tableMu.RUnlock()
	lt, err := d.engine.Table(t.Storage)
	if err != nil {
		return nil, err
	}
	im := &images{dels: deletions{partition: row.NoTimestamp}, rows: map[string][]byte{}}
	dels := deletions{partition: row.NoTimestamp}
	size := 0
	add := func(suffix, value []byte) error {
		if _, ok := im.rows[string(suffix)]; ok {
			return nil
		}
		r, err := row.Decode(value)
		if err != nil {
			return err
		}
		del := r.Deletion.MarkedForDeleteAt
		switch {
		case len(suffix) == 0:
		case suffix[0] == headerSuffix:
			del = dels.partition
		default:
			del = max(del, dels.deletedAt(suffix))
		}
		keep := &row.Row{Deletion: row.Deletion{MarkedForDeleteAt: row.NoTimestamp}}
		if r.Deletion.MarkedForDeleteAt >= at {
			keep.Deletion = r.Deletion
		}
		for _, c := range r.Cells {
			// (deletionColumn: the partition deletion, in the header.)
			if c.Column == deletionColumn && len(suffix) > 0 && suffix[0] == headerSuffix {
				continue
			}
			if c.Timestamp > del && (recordedCell(t, &c) || c.IsLive(nowSec) || c.Timestamp >= at-1) {
				keep.Cells = append(keep.Cells, c)
			}
		}
		if len(keep.Cells) == 0 && keep.Deletion.IsLive() {
			return nil
		}
		if f.limit == limitStops && size > maxCDCBytes {
			return nil
		}
		enc := row.Append(nil, keep)
		im.rows[string(suffix)] = enc
		if size += len(enc) + len(suffix); f.limit == limitFails && (len(im.rows) > maxCDCRows || size > maxCDCBytes) {
			return errTooManyChanges
		}
		return nil
	}
	scan := func(lo, hi []byte, f func(suffix, value []byte) error) error {
		it, err := lt.NewIter(append(slices.Clip(p), lo...), append(slices.Clip(p), hi...))
		if err != nil {
			return err
		}
		defer it.Close()
		for ok := it.First(); ok; ok = it.Next() {
			if err := f(it.Key()[len(p):], it.Value()); err != nil {
				return err
			}
		}
		return it.Error()
	}
	if len(t.Clustering) == 0 {
		return im, scan(nil, []byte{0}, add)
	}
	var header []byte
	if err := scan([]byte{headerSuffix}, []byte{tombstoneSuffix + 1}, func(suffix, value []byte) error {
		var static []row.Cell
		if suffix[0] == headerSuffix {
			if len(suffix) > 1 {
				return nil
			}
			header = slices.Clone(value)
		}
		return addPartitionEntry(suffix, value, &static, &dels)
	}); err != nil {
		return nil, err
	}
	if header != nil {
		if err := add([]byte{headerSuffix}, header); err != nil {
			return nil, err
		}
	}
	if dels.partition >= at {
		im.dels.partition = dels.partition
	}
	for _, r := range dels.ranges {
		if r.ts >= at {
			im.dels.ranges = append(im.dels.ranges, r)
		}
	}
	if f.whole {
		return im, scan([]byte{types.LTNext}, []byte{types.GTNext + 1}, add)
	}
	for _, r := range f.ranges {
		hi := r.end
		if r.point {
			hi = append(slices.Clone(r.start), 0)
		}
		if err := scan(r.start, hi, add); err != nil {
			return nil, err
		}
	}
	return im, nil
}

// splitImages separates the reads of a transaction's statements from the
// images read with them, by key.
func splitImages(sc *Schema, txn *accord.Txn, reads map[string][]byte) (map[string][]byte, map[string]*images, error) {
	var out map[string][]byte
	var all map[string]*images
	for _, k := range txn.Keys {
		if capturing(sc, txn, k) == nil {
			continue
		}
		if out == nil {
			out, all = map[string][]byte{}, map[string]*images{}
			for ks, b := range reads {
				out[ks] = b
			}
		}
		ks := accordKeyString(k)
		b, ok := reads[ks]
		if !ok && txn.Blind {
			// (Executed by each replica, which it is only if replacesRows.)
			all[ks] = &images{dels: deletions{partition: row.NoTimestamp}, unread: true}
			continue
		}
		if !ok {
			return nil, nil, fmt.Errorf("db: change capture: partition %s was not read", ks)
		}
		r := &recordReader{b: b}
		out[ks] = r.bytes()
		if len(out[ks]) == 0 {
			out[ks] = nil
		}
		state := r.byte()
		switch {
		case r.err != nil:
			return nil, nil, r.err
		case state == imagesTooMany:
			return nil, nil, errTooManyChanges
		case state == imagesUnread:
			all[ks] = &images{dels: deletions{partition: row.NoTimestamp}, unread: true}
			continue
		}
		im := &images{rows: map[string][]byte{}}
		im.dels.partition = r.varint()
		for n := r.uvarint(); n > 0 && r.err == nil; n-- {
			im.dels.ranges = append(im.dels.ranges, rangeTombstone{start: r.bytes(), end: r.bytes(), ts: r.varint()})
		}
		for n := r.uvarint(); n > 0 && r.err == nil; n-- {
			suffix := string(r.bytes())
			im.rows[suffix] = r.bytes()
		}
		if r.err != nil {
			return nil, nil, r.err
		}
		all[ks] = im
	}
	if out == nil {
		return reads, nil, nil
	}
	return out, all, nil
}

// ---- the changes ----

// captureChanges adds to a transaction's writes, for each partition of a
// table that captures its changes, the records of those they make.
func captureChanges(sc *Schema, txn *accord.Txn, at accord.Timestamp, all map[string]*images, writes accord.Writes) error {
	var u struct {
		Mode                string
		NowSec, SchemaEpoch int64
	}
	if err := unmarshalUpdate(txn, &u); err != nil {
		return err
	}
	for _, k := range txn.Keys {
		ks := accordKeyString(k)
		im, t := all[ks], capturing(sc, txn, k)
		if im == nil || t == nil || writes[ks] == nil {
			continue
		}
		ws, err := decodeWrites(writes[ks])
		if err != nil {
			return err
		}
		_, pk, err := splitAccordKey(k)
		if err != nil {
			return err
		}
		p := partitionPrefix(pk)
		changes, expired, err := im.changes(t, p, ws, at.HLC, u.NowSec, u.Mode == expireMode)
		if err != nil {
			return err
		}
		for _, x := range expired {
			ws = append(ws, write{table: t.Storage, key: append(slices.Clip(p), x.suffix...), value: row.Append(nil, x.row), token: k.Token})
		}
		for i, c := range changes {
			c.epoch = u.SchemaEpoch
			ws = append(ws, write{table: t.CDCLog, key: cdcKey(at, pk, i), value: c.encode(), token: k.Token})
		}
		writes[ks] = encodeWrites(ws)
	}
	return nil
}

// changes returns the changes writes, made at a time, make to a partition's rows: the static
// row's first, then the rows', in clustering order. They include that cells of
// these rows expired, unless an earlier one did: expired has the tombstones to
// write for them, so that no later one does. With expire, the changes are that
// cells of the rows read expired.
func (im *images) changes(t *Table, p []byte, writes []write, at, nowSec int64, expire bool) (changes []*cdcChange, expired []expiredRow, err error) {
	dels := deletions{partition: im.dels.partition, ranges: slices.Clone(im.dels.ranges)}
	newDels := deletions{partition: row.NoTimestamp}
	written := map[string][]byte{}
	for _, w := range writes {
		if w.table != t.Storage || !bytes.HasPrefix(w.key, p) {
			continue
		}
		suffix := w.key[len(p):]
		if len(suffix) > 0 && (suffix[0] == headerSuffix || suffix[0] == tombstoneSuffix) {
			var static []row.Cell
			if err := addPartitionEntry(suffix, w.value, &static, &newDels); err != nil {
				return nil, nil, err
			}
			if len(static) == 0 {
				continue
			}
		}
		v := w.value
		if prev, ok := written[string(suffix)]; ok {
			var err error
			if v, err = row.Merge(nil, prev, v); err != nil {
				return nil, nil, err
			}
		}
		written[string(suffix)] = v
	}
	dels.partition = max(dels.partition, newDels.partition)
	dels.ranges = append(dels.ranges, newDels.ranges...)
	// The rows written, and those that were there and the deletions cover.
	var touched []string
	for suffix := range written {
		touched = append(touched, suffix)
	}
	for suffix := range im.rows {
		if expire {
			touched = append(touched, suffix)
			continue
		}
		if _, ok := written[suffix]; ok || suffix == "" {
			continue
		}
		deleted := newDels.partition != row.NoTimestamp
		if suffix[0] != headerSuffix {
			deleted = newDels.deletedAt([]byte(suffix)) != row.NoTimestamp
		}
		if deleted {
			touched = append(touched, suffix)
		}
	}
	sort.Strings(touched) // (headerSuffix is below every row's)
	touched = slices.Compact(touched)
	// state is the row after the change, or the row before it, and what
	// expired of the first, as tombstones.
	state := func(suffix string, value []byte, dels *deletions, before bool) (*row.Row, *row.Row, error) {
		if value == nil {
			return nil, nil, nil
		}
		r, err := row.Decode(value)
		if err != nil {
			return nil, nil, err
		}
		del := r.Deletion.MarkedForDeleteAt
		switch {
		case suffix == "":
		case suffix[0] == headerSuffix:
			del = max(del, dels.partition)
		default:
			del = max(del, dels.deletedAt([]byte(suffix)))
		}
		var cells []row.Cell
		var gone *row.Row
		for _, c := range r.Cells {
			switch {
			case c.Timestamp <= del:
			case c.IsLive(nowSec) || before && recordedCell(t, &c):
				cells = append(cells, c)
			case recordedCell(t, &c):
				if gone == nil {
					gone = &row.Row{Deletion: row.Deletion{MarkedForDeleteAt: row.NoTimestamp}}
				}
				gone.Cells = append(gone.Cells, row.Cell{Column: c.Column, Path: c.Path, Timestamp: c.Timestamp, LocalDeletionTime: nowSec})
			}
		}
		if gone != nil && len(cells) == 0 && (suffix == "" || suffix[0] != headerSuffix) {
			// Nothing of the row is left: one tombstone for it all. (Unless a
			// cell is dated later than now, from before the table's writes went
			// through Accord: it would hide writes to come.)
			newest := slices.MaxFunc(gone.Cells, func(a, b row.Cell) int { return cmp.Compare(a.Timestamp, b.Timestamp) }).Timestamp
			if newest < at {
				gone = &row.Row{Deletion: row.Deletion{MarkedForDeleteAt: newest, LocalDeletionTime: nowSec}}
			}
		}
		cells = knownCells(t, cells)
		if suffix != "" && suffix[0] == headerSuffix {
			cells = slices.DeleteFunc(cells, func(c row.Cell) bool { return c.Column == 0 })
		}
		if len(cells) == 0 {
			return nil, gone, nil
		}
		// (Of a value dropped before the table captured its changes, only that
		// there was one is known.)
		cells = slices.DeleteFunc(cells, func(c row.Cell) bool { return c.ValueDropped })
		return &row.Row{Deletion: row.Deletion{MarkedForDeleteAt: row.NoTimestamp}, Cells: cells}, gone, nil
	}
	for _, suffix := range touched {
		old := im.rows[suffix]
		before, _, err := state(suffix, old, &im.dels, true)
		if err != nil {
			return nil, nil, err
		}
		merged := old
		if w, ok := written[suffix]; ok {
			if merged = w; old != nil {
				if merged, err = row.Merge(nil, old, w); err != nil {
					return nil, nil, err
				}
			}
		}
		after, gone, err := state(suffix, merged, &dels, false)
		if err != nil {
			return nil, nil, err
		}
		if gone != nil {
			expired = append(expired, expiredRow{[]byte(suffix), gone})
		}
		if expire && (gone == nil || after != nil && !lostColumn(t, gone.Cells)) {
			continue // as it was, to those who read it
		}
		if im.unread || before != nil || after != nil {
			changes = append(changes, &cdcChange{suffix: []byte(suffix), unread: im.unread, before: before, after: after})
		} else if t.unordered() && !bytes.Equal(old, merged) {
			// There is no row, and there was none here. But another replica
			// may have had it and told of it, which this one never got.
			changes = append(changes, &cdcChange{suffix: []byte(suffix), unread: true})
		}
	}
	return changes, expired, nil
}

// splitRecords separates the change records among the writes of a key's
// transaction from those to its table.
func splitRecords(k accord.Key, writes []write) (rows, records []write) {
	base, _, err := splitAccordKey(k)
	if err != nil {
		return writes, nil
	}
	i := slices.IndexFunc(writes, func(w write) bool { return w.table != base })
	if i < 0 {
		return writes, nil
	}
	return writes[:i], writes[i:] // (captureChanges adds them last)
}
