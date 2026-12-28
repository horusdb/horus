// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

package accord

import (
	"math"
	"slices"
	"sort"
)

const (
	// minBarriersCompact is how many barriers a store collects before it
	// looks for ones to drop.
	minBarriersCompact = 256
	// maxBarriers bounds a store's barriers, and those of watermarks, which
	// are written to its journal together.
	maxBarriers = 8192
)

// barrierSet is the barriers of a store: new transactions with a lower id
// than the barrier of a range are refused there. Ranges come and go with the
// ring and the tables, so barriers that no longer say anything are dropped
// as it grows (compactBarriers).
type barrierSet struct {
	bounds []bound
	// next is the size at which it is compacted next.
	next int
}

func (b *barrierSet) add(r Range, ts Timestamp) {
	b.bounds = addBound(b.bounds, r, ts)
	if len(b.bounds) > max(b.next, minBarriersCompact) {
		b.bounds = compactBarriers(b.bounds, maxBarriers)
		b.next = min(2*len(b.bounds), maxBarriers)
	}
}

// compactBarriers drops the bounds that others at or above them cover, as
// those of ranges since split or merged are once every new range has its
// own: every key keeps its barrier (boundFor).
//
// If more than limit remain, the older half become one, over every key, at
// the newest of their timestamps. No barrier is ever lowered: a transaction
// below one a watermark or a sync point passed over could commit. Raising
// one is safe at any time, as it is what a sync point that its coordinator
// abandons leaves; a transaction it refuses is made again with a new id.
func compactBarriers(bs []bound, limit int) []bound {
	bs = slices.Clone(bs)
	slices.SortStableFunc(bs, func(a, b bound) int { return b.TS.Compare(a.TS) })
	all := map[string]*coverage{}
	out := bs[:0]
	for _, b := range bs {
		if all[""].covers(b.R) || all[b.R.Prefix].covers(b.R) {
			continue
		}
		c := all[b.R.Prefix]
		if c == nil {
			c = &coverage{}
			all[b.R.Prefix] = c
		}
		c.add(b.R)
		out = append(out, b)
	}
	if len(out) > limit {
		out = out[:limit/2+1]
		out[limit/2] = bound{R: Range{Lo: math.MinInt64, Hi: math.MaxInt64}, TS: out[limit/2].TS}
	}
	return slices.Clone(out)
}

// coverage is a set of tokens: disjoint ranges in order, none adjacent to
// the next.
type coverage struct{ rs []Range }

func (c *coverage) covers(r Range) bool {
	if c == nil {
		return false
	}
	i := sort.Search(len(c.rs), func(i int) bool { return c.rs[i].Hi >= r.Hi })
	return i < len(c.rs) && c.rs[i].Lo <= r.Lo
}

func (c *coverage) add(r Range) {
	// The ranges that r overlaps or touches become one with it.
	i := sort.Search(len(c.rs), func(i int) bool { return c.rs[i].Hi >= r.Lo || c.rs[i].Hi+1 == r.Lo })
	j := i
	for ; j < len(c.rs) && (c.rs[j].Lo <= r.Hi || c.rs[j].Lo-1 == r.Hi); j++ {
		r.Lo, r.Hi = min(r.Lo, c.rs[j].Lo), max(r.Hi, c.rs[j].Hi)
	}
	c.rs = slices.Replace(c.rs, i, j, r)
}
