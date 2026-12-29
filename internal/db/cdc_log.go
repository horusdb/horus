// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

package db

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"slices"
	"time"

	"github.com/horusdb/horus/internal/accord"
	"github.com/horusdb/horus/internal/storage/lsm"
	"github.com/horusdb/horus/internal/storage/row"
)

// The changes of the tables that capture them are records in the commit log
// (lsm.Batch.Log): each is written with the rows of its transaction, in the
// same entry, and nowhere else. Nodes read them from the segments, which the
// engine keeps in the data directory's cdc_raw for that, as Cassandra does,
// until dropCDCSegments finds their changes too old. Those of one table,
// between two points at which it starts again (truncated, or cdc set), are
// its CDC log, and have an id of their own (Table.CDCLog):
//
//	key   := position of its transaction | token (8 bytes, sign bit flipped) | escaped partition key | number (4 bytes)
//	value := the change (cdcChange.encode)
//
// where a transaction's position is the timestamp of its writes:
//
//	position := epoch (8 bytes) | HLC (8 bytes) | node | 0x00
//
// The key is the change's position in the stream: compared as bytes, the
// positions of a row's changes are in the order they were made, and every
// replica has the same. It is not the order of the commit log, in which each
// replica writes them as they come, some twice (after a crash, or when a
// range moves): Engine.ReadLog reads them in order, once.

const (
	// cdcSlack is how many seconds longer than its retention the log keeps
	// a change: a reader is refused before what it has yet to read may be
	// gone.
	cdcSlack = 3600
	// cdcDropInterval is how often segments are dropped.
	cdcDropInterval = time.Minute
)

// cdcPosition is the position of a timestamp: every change of a transaction
// writing at a lower one is below it, and the others above.
func cdcPosition(at accord.Timestamp) []byte {
	b := binary.BigEndian.AppendUint64(nil, uint64(at.Epoch))
	b = binary.BigEndian.AppendUint64(b, uint64(at.HLC))
	return append(append(b, at.Node...), 0)
}

// cdcKey is the key of the nth change a transaction makes to a partition.
func cdcKey(at accord.Timestamp, pk []byte, n int) []byte {
	return binary.BigEndian.AppendUint32(append(cdcPosition(at), partitionPrefix(pk)...), uint32(n))
}

// cdcPositionHLC is the HLC of a position.
func cdcPositionHLC(pos []byte) (int64, error) {
	if len(pos) < 17 {
		return 0, errBadKey
	}
	return int64(binary.BigEndian.Uint64(pos[8:])), nil
}

// parseCDCKey returns the HLC, token and partition key of a change.
func parseCDCKey(key []byte) (hlc, token int64, pk []byte, err error) {
	if hlc, err = cdcPositionHLC(key); err != nil {
		return 0, 0, nil, err
	}
	i := bytes.IndexByte(key[16:], 0)
	if i < 0 || len(key) < 16+i+1+4 {
		return 0, 0, nil, errBadKey
	}
	token, pk, _, err = parsePartition(key[16+i+1 : len(key)-4])
	return hlc, token, pk, err
}

// cdcKeyToken is the token of a change, without decoding its key further.
func cdcKeyToken(key []byte) (int64, error) {
	if len(key) < 17 {
		return 0, errBadKey
	}
	i := bytes.IndexByte(key[16:], 0)
	if i < 0 || len(key) < 16+i+1+8 {
		return 0, errBadKey
	}
	return tokenOf(key[16+i+1:]), nil
}

// cdcChange is a change of a row (or of a partition's static row, whose
// suffix is headerSuffix): its live cells before and after it, nil if it
// did not exist. If unread, what was before is not known (images.unread).
type cdcChange struct {
	// epoch is the metadata's the change was made with (its columns').
	epoch  int64
	suffix []byte
	unread bool
	// reread: the row is to be read when the change is sent (rereadRecord).
	reread        bool
	before, after *row.Row
}

func (c *cdcChange) static() bool { return len(c.suffix) == 1 && c.suffix[0] == headerSuffix }

// How the row before a change is recorded.
const (
	cdcNoRow  = 0 // there was none
	cdcUnread = 1 // not known
	cdcKept   = 2 // the cells the change removed, and those after it that it kept
	cdcReread = 3 // nor is the row after it
)

// encode records the row after the change whole, and of the row before it only
// what differs. The time of a cell that was written again with its value is not
// kept: clients are sent values only.
func (c *cdcChange) encode() []byte {
	b := appendBytes(binary.AppendVarint(nil, c.epoch), c.suffix)
	var after []row.Cell
	if c.after == nil {
		b = appendBytes(b, nil)
	} else {
		after = c.after.Cells
		b = appendBytes(b, row.Append(nil, c.after))
	}
	switch {
	case c.reread:
		return append(b, cdcReread)
	case c.unread:
		return append(b, cdcUnread)
	case c.before == nil:
		return append(b, cdcNoRow)
	}
	b = append(b, cdcKept)
	kept := make([]byte, (len(after)+7)/8) // a bit for each cell after
	removed := &row.Row{Deletion: c.before.Deletion}
	i := 0
	for _, old := range c.before.Cells {
		for i < len(after) && row.Compare(&after[i], &old) < 0 {
			i++
		}
		if i < len(after) && row.Compare(&after[i], &old) == 0 && bytes.Equal(after[i].Value, old.Value) {
			kept[i/8] |= 1 << (i % 8)
		} else {
			removed.Cells = append(removed.Cells, old)
		}
	}
	return appendBytes(append(b, kept...), row.Append(nil, removed))
}

// cdcRereads reports whether an encoded change is to be read again
// (cdcChange.reread), without decoding its rows.
func cdcRereads(b []byte) bool {
	r := &recordReader{b: b}
	r.varint() // epoch
	r.bytes()  // suffix
	r.bytes()  // after
	return r.byte() == cdcReread && r.err == nil
}

func decodeCDCChange(b []byte) (*cdcChange, error) {
	r := &recordReader{b: b}
	c := &cdcChange{epoch: r.varint(), suffix: r.bytes()}
	var err error
	var after []row.Cell
	if v := r.bytes(); len(v) > 0 {
		if c.after, err = row.Decode(v); err != nil {
			return nil, err
		}
		after = c.after.Cells
	}
	switch r.byte() {
	case cdcNoRow:
	case cdcUnread:
		c.unread = true
	case cdcReread:
		c.reread = true
	case cdcKept:
		kept := make([]byte, (len(after)+7)/8)
		for i := range kept {
			kept[i] = r.byte()
		}
		v := r.bytes()
		if r.err != nil {
			break
		}
		if c.before, err = row.Decode(v); err != nil {
			return nil, err
		}
		for i, cell := range after {
			if kept[i/8]&(1<<(i%8)) != 0 {
				c.before.Cells = append(c.before.Cells, cell)
			}
		}
		slices.SortFunc(c.before.Cells, func(a, b row.Cell) int { return row.Compare(&a, &b) })
	default:
		r.fail()
	}
	return c, r.err
}

// dropCDCSegments deletes the commit log segments whose changes are all
// older than their tables keep them, or of logs that are no more.
func (d *DB) dropCDCSegments(now time.Time) error {
	sc := d.schema.Load()
	return d.engine.DropLogs(func(log lsm.TableID, last []byte) bool {
		keep := int64(cdcSlack) // (a log of a definition still to come here)
		if t := sc.byCDC[log]; t != nil {
			keep += t.CDCRetention
		}
		hlc, err := cdcPositionHLC(last)
		return err != nil || hlc < now.Add(-time.Duration(keep)*time.Second).UnixMicro()
	})
}

func (p *proxy) dropCDCSegmentsLoop() {
	defer p.wg.Done()
	t := time.NewTicker(cdcDropInterval)
	defer t.Stop()
	for {
		select {
		case <-t.C:
			_ = p.d.dropCDCSegments(p.d.opts.Now()) // what fails is tried again
		case <-p.stopCh:
			return
		}
	}
}

// unmarshalUpdate decodes a part of a transaction's update.
func unmarshalUpdate(txn *accord.Txn, v any) error { return json.Unmarshal(txn.Update, v) }

// ---- binary encoding ----

func appendBytes(dst, b []byte) []byte {
	return append(binary.AppendUvarint(dst, uint64(len(b))), b...)
}

// recordReader reads what appendBytes and the varint functions wrote; the
// first error stays.
type recordReader struct {
	b   []byte
	err error
}

func (r *recordReader) fail() { r.b, r.err = nil, errBadKey }

func (r *recordReader) byte() byte {
	if len(r.b) == 0 {
		r.fail()
		return 0
	}
	c := r.b[0]
	r.b = r.b[1:]
	return c
}

func (r *recordReader) uvarint() uint64 {
	v, n := binary.Uvarint(r.b)
	if n <= 0 {
		r.fail()
		return 0
	}
	r.b = r.b[n:]
	return v
}

func (r *recordReader) varint() int64 {
	v, n := binary.Varint(r.b)
	if n <= 0 {
		r.fail()
		return 0
	}
	r.b = r.b[n:]
	return v
}

func (r *recordReader) bytes() []byte {
	n := r.uvarint()
	if uint64(len(r.b)) < n {
		r.fail()
		return nil
	}
	out := r.b[:n:n]
	r.b = r.b[n:]
	return out
}
