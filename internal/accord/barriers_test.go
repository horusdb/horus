// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

package accord

import (
	"fmt"
	"math"
	"math/rand/v2"
	"testing"

	"github.com/stretchr/testify/require"
)

func barrierAt(hlc int64) Timestamp { return Timestamp{Epoch: 1, HLC: hlc, Node: "n0"} }

// TestCompactBarriers: compaction changes no key's barrier within the limit,
// and lowers none beyond it.
func TestCompactBarriers(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	edges := []int64{math.MinInt64, math.MinInt64 + 1, math.MaxInt64 - 1, math.MaxInt64}
	token := func() int64 {
		if rng.IntN(8) == 0 {
			return edges[rng.IntN(len(edges))]
		}
		return int64(rng.IntN(40))
	}
	prefixes := []string{"", "a", "ab", "b"}
	dropped := 0
	for round := range 2000 {
		var bs []bound
		for range 1 + rng.IntN(40) {
			lo, hi := token(), token()
			bs = addBound(bs, Range{Prefix: prefixes[rng.IntN(len(prefixes))], Lo: min(lo, hi), Hi: max(lo, hi)}, barrierAt(int64(1+rng.IntN(20))))
		}
		before := fmt.Sprint(bs)
		same, capped := compactBarriers(bs, len(bs)), compactBarriers(bs, 6)
		require.Equal(t, before, fmt.Sprint(bs), "the argument changed")
		require.LessOrEqual(t, len(capped), 6)
		dropped += len(bs) - len(same)
		for _, id := range []string{"a1", "ab1", "b1", "c1"} {
			for tok := int64(-1); tok <= 41; tok++ {
				k := Key{Token: tok, ID: id}
				if tok == -1 {
					k.Token = edges[rng.IntN(len(edges))]
				}
				want := boundFor(bs, k)
				require.Equal(t, want, boundFor(same, k), "round %d, %v: %v", round, k, bs)
				require.False(t, boundFor(capped, k).Less(want), "round %d, %v: %v", round, k, bs)
			}
		}
	}
	require.Positive(t, dropped)
}

// TestBarriersOfOldRanges: the barriers of ranges the ring no longer has go
// once those that replaced them have newer ones; without that, there is a
// bound to them, and none is forgotten.
func TestBarriersOfOldRanges(t *testing.T) {
	var b barrierSet
	hlc := int64(0)
	rng := rand.New(rand.NewPCG(3, 4))
	for range 500 { // rings
		cut := rng.Int64N(1 << 40)
		for i := range int64(20) {
			lo, hi := cut+i<<40, cut+(i+1)<<40-1
			if i == 0 {
				lo = math.MinInt64
			}
			if i == 19 {
				hi = math.MaxInt64
			}
			hlc++
			b.add(Range{Prefix: "t", Lo: lo, Hi: hi}, barrierAt(hlc))
		}
	}
	require.LessOrEqual(t, len(b.bounds), minBarriersCompact)

	// Tables dropped: nothing replaces their barriers.
	b = barrierSet{}
	const tables = 3 * maxBarriers
	for i := range int64(tables) {
		b.add(Range{Prefix: fmt.Sprintf("t%06d", i), Lo: 0, Hi: 100}, barrierAt(i+1))
	}
	require.LessOrEqual(t, len(b.bounds), maxBarriers)
	for i := int64(0); i < tables; i += 997 {
		k := Key{Token: 50, ID: fmt.Sprintf("t%06d/k", i)}
		require.False(t, boundFor(b.bounds, k).Less(barrierAt(i+1)), "table %d lost its barrier", i)
	}
	require.Equal(t, barrierAt(tables), boundFor(b.bounds, Key{Token: 50, ID: fmt.Sprintf("t%06d/k", tables-1)}))
}
