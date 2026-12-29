// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

package accord

import (
	"context"
	"errors"
	"slices"
	"sort"
	"strings"
)

// Watermarks: how a replica learns that it has applied every transaction up
// to some timestamp, for the change stream (docs/cdc.md), which must send
// changes in order without ever finding out later about one it passed over.
//
// A watermark is an exclusive sync point (syncpoint.go) that only the node
// asking for it waits on. At a timestamp S it has a quorum of every shard of
// its ranges refuse any new transaction with a lower id, and return the ones
// they know of; once those have all applied here, every transaction with an
// id below S on the ranges has applied here or never commits, and since a
// transaction's writes are never below its id, no write below S is still to
// come.
//
// It differs from a sync point in what it costs, being taken several times a
// second:
//
//   - it leaves no command behind, only its barrier: nobody else applies it,
//     and there is nothing to recover;
//   - it does not report the transactions this node is already known to have
//     applied: those below the range's previous watermark here (Since), and
//     those applied at every replica.

type watermarkReq struct {
	At     Timestamp
	Ranges []Range
	// Since is, per range, a timestamp below which every transaction on it
	// applied at the node asking.
	Since []Timestamp
}

type watermarkReply struct {
	Deps Deps
}

// watermarkRecordID is the journal record of a store's watermark barriers.
var watermarkRecordID = TxnID{Timestamp: Timestamp{Node: "~watermark"}, Kind: SyncPoint}

// Timestamp returns a timestamp above every one this node has seen, unique
// to this node.
func (n *Node) Timestamp() Timestamp {
	return Timestamp{Epoch: n.epoch(), HLC: n.clock.Next(0), Node: n.cfg.ID}
}

// Watermark takes a watermark at a timestamp (from Timestamp) over ranges
// this node replicates. since is, per range, its previous watermark here
// (zero if none). It returns once a quorum recorded the barrier of every
// range that has one. ready are the ranges on which every transaction below
// the watermark has applied here already; wait(ctx, i) waits until that is so
// of range i, and fails if the range had no quorum.
//
// The ranges may be of many tables: they share the messages, and the record
// of the barriers.
//
// A transaction in flight with a lower id is refused and coordinated again
// with a new one, so at should be a little in the past: as old as the time
// messages take between the nodes.
func (n *Node) Watermark(ctx context.Context, at Timestamp, ranges []Range, since []Timestamp) (ready []int, wait func(ctx context.Context, i int) error, err error) {
	trackers := make([]*tracker, len(ranges))
	var nodes []NodeID
	for i, r := range ranges {
		ts := n.rangeTopologies(r)
		if len(ts.Shards) == 0 {
			return nil, nil, errors.New("accord: no topology for the range")
		}
		trackers[i] = newTracker(ts, (*Shard).slowQuorum)
		for _, x := range ts.nodes() {
			if !slices.Contains(nodes, x) {
				nodes = append(nodes, x)
			}
		}
	}
	// (Copies: a slow replica may be sent it after this returns.)
	req := &watermarkReq{At: at, Ranges: slices.Clone(ranges), Since: slices.Clone(since)}
	ch := broadcast[watermarkReply](ctx, n, nodes, mWatermark, func(NodeID) any { return req })
	deps := Deps{}
	settled := func() bool {
		return !slices.ContainsFunc(trackers, func(t *tracker) bool { return !t.done() && !t.impossible() })
	}
	for i := 0; i < len(nodes) && !settled(); i++ {
		select {
		case rep := <-ch:
			for _, t := range trackers {
				if rep.err != nil {
					t.failure(rep.from)
				} else {
					t.success(rep.from)
				}
			}
			if rep.err == nil {
				deps = deps.with(rep.reply.Deps)
			}
		case <-ctx.Done():
			return nil, nil, ErrTimeout
		}
	}
	n.metrics.watermarks.Add(1)
	// The transactions reported, by range.
	pending := make([]Deps, len(ranges))
	byPrefix := map[string][]int{}
	for i, r := range ranges {
		byPrefix[r.Prefix] = append(byPrefix[r.Prefix], i)
	}
	for ks, ids := range deps {
		k, ok := parseKeyString(ks)
		if !ok {
			continue
		}
		for prefix, of := range byPrefix {
			if !strings.HasPrefix(k.ID, prefix) {
				continue
			}
			for _, i := range of {
				if ranges[i].contains(k) {
					if pending[i] == nil {
						pending[i] = Deps{}
					}
					pending[i][ks] = ids
				}
			}
		}
	}
	for i := range ranges {
		if trackers[i].done() && pending[i] == nil {
			ready = append(ready, i)
		}
	}
	return ready, func(ctx context.Context, i int) error {
		if !trackers[i].done() {
			return ErrUnavailable
		}
		if pending[i] == nil {
			return nil
		}
		r := &ephemeralReq{Ranges: ranges[i : i+1], Deps: pending[i], bootstrapped: true}
		reps, err := each(n.s.all, func(s *store) (*ephemeralReply, error) { return s.ephemeralWait(ctx, r), nil })
		if err != nil {
			return err
		}
		for _, rep := range reps {
			if rep != nil {
				return ErrTimeout
			}
		}
		return nil
	}, nil
}

func (cs *commandStores) watermark(r *watermarkReq) (*watermarkReply, error) {
	if len(r.Since) != len(r.Ranges) {
		return nil, errors.New("accord: a watermark needs a bound per range")
	}
	out := &watermarkReply{Deps: Deps{}}
	// (All at once: their records are written to the journal together.)
	reps, err := each(cs.all, func(s *store) (Deps, error) { return s.watermark(r) })
	if err != nil {
		return nil, err
	}
	for _, deps := range reps {
		out.Deps = out.Deps.with(deps)
	}
	return out, nil
}

// watermark records a watermark's barrier, durably, and returns the
// transactions below it on its ranges that the node asking may lack.
func (s *store) watermark(r *watermarkReq) (Deps, error) {
	s.mu.Lock()
	deps := Deps{}
	for ri, rg := range r.Ranges {
		s.barriers.add(rg, r.At)
		s.watermarks.add(rg, r.At)
		i := sort.Search(len(s.sorted), func(i int) bool { return s.sorted[i].key.Token >= rg.Lo })
		for ; i < len(s.sorted) && s.sorted[i].key.Token <= rg.Hi; i++ {
			f := s.sorted[i]
			if !rg.contains(f.key) {
				continue
			}
			first := sort.Search(len(f.ids), func(i int) bool { return !f.ids[i].Timestamp.Less(r.Since[ri]) })
			for _, id := range f.ids[first:] {
				if !id.Timestamp.Less(r.At) {
					break
				}
				o := s.cmds[id]
				if o == nil || o.Status == NotDefined || o.Status == Invalidated || o.Status == Truncated || o.Status == Applied && o.Durable {
					continue
				}
				deps.add(f.key, id)
			}
		}
	}
	s.n.clock.Observe(r.At.HLC)
	// One record, replaced each time: were the barriers lost in a restart,
	// a transaction below the watermark could still commit.
	rec := &Command{ID: watermarkRecordID, Store: s.idx, Bounds: slices.Clone(s.watermarks.bounds)}
	s.watermarkRec = rec
	if s.gc != nil {
		s.lastSeq = s.gc.enqueue(Record{ID: rec.ID, Store: s.idx, Data: encodeCommand(rec)})
		return deps, s.unlock()
	}
	err := s.n.cfg.Journal.Append(rec)
	s.mu.Unlock()
	return deps, err
}
