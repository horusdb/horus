// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

package db

import (
	"bytes"
	"container/heap"
	"encoding/binary"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/horusdb/horus/changestream"
	"github.com/horusdb/horus/internal/accord"
)

// Whole transactions (StreamRequest.transactions). The ranges of a stream
// are read from several nodes, each up to its own watermark. The changes of
// all of them below the lowest are all there is below it: they are sent in
// the order of their keys, which begin with the transaction, and those above
// are held until the lowest moves. Once too many are, only the ranges that
// are furthest behind are read on.

// cdcHoldBytes is the size of the held changes past which ranges that are
// ahead wait. (A larger transaction is held whole all the same.)
var cdcHoldBytes = 64 << 20

type cdcHeld struct {
	key    []byte
	table  *streamTable
	change *cdcChange
	size   int
}

type cdcHeap []cdcHeld

func (h cdcHeap) Len() int           { return len(h) }
func (h cdcHeap) Less(i, j int) bool { return bytes.Compare(h[i].key, h[j].key) < 0 }
func (h cdcHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *cdcHeap) Push(x any)        { *h = append(*h, x.(cdcHeld)) }
func (h *cdcHeap) Pop() any {
	n := len(*h) - 1
	x := (*h)[n]
	(*h)[n] = cdcHeld{}
	*h = (*h)[:n]
	return x
}

// cdcMerge holds changes while the ring stays as it is. The pieces of the
// stream's tables say what was sent; read says what was received.
type cdcMerge struct {
	held  cdcHeap
	bytes int
	read  map[*streamTable][]cdcPiece
	last  []byte // the key of the last change sent

	// What readers look at: whether those of ranges above bound are to
	// wait, until changed is closed.
	mu      sync.Mutex
	full    bool
	bound   []byte
	changed chan struct{}
}

func newCDCMerge(tables []*streamTable) *cdcMerge {
	m := &cdcMerge{read: map[*streamTable][]cdcPiece{}, changed: make(chan struct{})}
	for _, t := range tables {
		if t.done {
			continue // (if it is there again, the stream is planned again)
		}
		for _, pc := range t.pieces {
			m.read[t] = append(m.read[t], *pc)
		}
	}
	return m
}

func (m *cdcMerge) add(t *streamTable, key []byte, c *cdcChange, size int) {
	heap.Push(&m.held, cdcHeld{key, t, c, size})
	m.bytes += size
}

// gate returns which ranges are to wait, by the cursor they are read up to,
// and a channel closed when that may have changed. A reader asks once for all
// its ranges: were it told of some before a change and of others after, it
// would wait for the next change with the first ones, which may be the only
// ones that can bring it about.
func (m *cdcMerge) gate() (waits func(cursor []byte) bool, changed <-chan struct{}) {
	if m == nil {
		return func([]byte) bool { return false }, nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	full, bound := m.full, m.bound
	return func(cursor []byte) bool {
		return full && len(cursor) > 0 && (bound == nil || bytes.Compare(cursor[:16], bound) > 0)
	}, m.changed
}

func (m *cdcMerge) set(bound []byte) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.full, m.bound = m.bytes >= cdcHoldBytes, bound
	close(m.changed)
	m.changed = make(chan struct{})
}

// txnOf is the epoch and HLC of a cursor or a change's key.
func txnOf(key []byte) []byte { return key[:16] }

// lowest is the epoch and HLC below which every change was received; nil if
// a range has not begun.
func (s *cdcStream) lowest(m *cdcMerge) (low []byte) {
	down := func(b []byte) {
		if low == nil || bytes.Compare(b, low) < 0 {
			low = b
		}
	}
	for _, t := range s.tables {
		if t.done {
			continue
		}
		read := m.read[t]
		if len(read) == 0 {
			return nil // (found just now)
		}
		for _, pc := range read {
			if len(pc.cursor) == 0 {
				return nil
			}
			down(txnOf(pc.cursor))
		}
		if l := s.checked.EndedLogs[t.log]; l != nil {
			down(txnOf(l.endPosition())) // what happened to it comes first
		}
	}
	return low
}

// advance moves the tables' positions on to where every change below an
// epoch and HLC was sent. It reports whether some moved. If that is where a
// log ended, the start of an epoch, which has no time, they are after the
// last change before it, at the time the log ended or later.
func (s *cdcStream) advance(m *cdcMerge, to []byte, settled bool) (moved bool) {
	at := accord.Timestamp{Epoch: int64(binary.BigEndian.Uint64(to)), HLC: int64(binary.BigEndian.Uint64(to[8:]))}
	ended := map[*streamTable][]byte{}
	epoch := at.Epoch
	for _, t := range s.tables {
		if l := s.checked.EndedLogs[t.log]; l != nil && !t.done && l.end <= epoch {
			ended[t] = cdcPosition(accord.Timestamp{Epoch: l.end, HLC: l.at}) // it has no more
			if at.HLC == 0 {
				at = accord.Timestamp{Epoch: l.end - 1, HLC: l.at}
				if m.last != nil && int64(binary.BigEndian.Uint64(m.last)) == at.Epoch {
					at.HLC = max(at.HLC, int64(binary.BigEndian.Uint64(m.last[8:]))+1)
				}
			}
		}
	}
	for _, t := range s.tables {
		if t.done {
			continue
		}
		cursor := ended[t]
		if cursor == nil {
			cursor = cdcPosition(at)
		}
		for i, pc := range t.pieces {
			if pc.copying || bytes.Compare(pc.cursor, cursor) >= 0 {
				continue
			}
			c := *pc
			c.cursor, c.floor = cursor, cursor
			if settled {
				c.since = 0
			}
			t.pieces[i], moved = &c, true
		}
	}
	return moved
}

// flush sends the transactions that are whole.
func (s *cdcStream) flush(m *cdcMerge) error {
	low := s.lowest(m)
	if low == nil {
		m.set(nil)
		return s.beat()
	}
	resp := &changestream.StreamResponse{}
	size, first := 0, 0 // first is the transaction's first table in resp
	var txn []byte
	for len(m.held) > 0 && bytes.Compare(txnOf(m.held[0].key), low) < 0 {
		h := heap.Pop(&m.held).(cdcHeld)
		m.bytes -= h.size
		if size >= cdcBatchBytes && !bytes.Equal(txnOf(h.key), txnOf(m.last)) {
			s.advance(m, txnOf(h.key), false)
			if err := s.respond(resp); err != nil {
				return err
			}
			resp, size, first, txn = &changestream.StreamResponse{}, 0, 0, nil
		}
		m.last = h.key
		size += h.size
		ch, err := s.changeOf(h.table, h.key, h.change)
		if err != nil {
			return err
		}
		if ch == nil {
			continue
		}
		id := h.key[:16+bytes.IndexByte(h.key[16:], 0)] // with its node
		if !bytes.Equal(id, txn) {
			txn, first = id, len(resp.Tables)
		}
		i := slices.IndexFunc(resp.Tables[first:], func(c *changestream.TableChanges) bool {
			return c.Keyspace == h.table.keyspace && c.Table == h.table.name
		})
		if i < 0 {
			i = len(resp.Tables) - first
			resp.Tables = append(resp.Tables, &changestream.TableChanges{Keyspace: h.table.keyspace, Table: h.table.name,
				Transaction: fmt.Sprintf("%d-%d-%s", ch.Timestamp, binary.BigEndian.Uint64(id), id[16:])})
		}
		out := resp.Tables[first+i]
		out.Changes = append(out.Changes, ch)
	}
	settled := true
	for _, read := range m.read {
		settled = settled && !slices.ContainsFunc(read, func(pc cdcPiece) bool { return pc.since != 0 })
	}
	moved := s.advance(m, low, settled)
	m.set(low)
	if len(resp.Tables) > 0 || moved {
		return s.respond(resp)
	}
	return s.beat()
}

// beat sends a response when none was for a while.
func (s *cdcStream) beat() error {
	if time.Since(s.last) < s.p.opts.CDCHeartbeat {
		return nil
	}
	return s.respond(&changestream.StreamResponse{})
}
