// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

package accord

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func (c *simCluster) setRanges(durable bool, interval time.Duration) {
	split := func(r Range) []RangeShard {
		var out []RangeShard
		for tok := max(r.Lo, 0); tok <= min(r.Hi, int64(len(c.keys)-1)); tok++ {
			out = append(out, RangeShard{Range: Range{Prefix: r.Prefix, Lo: tok, Hi: tok}, Nodes: c.replicas(Key{Token: tok})})
		}
		return out
	}
	for _, id := range c.ids {
		n := c.net.nodes[id]
		n.SetTopology(&Topology{Epoch: 1, Replicas: c.replicas, Nodes: c.ids, RangeReplicas: split})
		if durable {
			n.cfg.DurabilityRanges = func() []Range { return []Range{{Lo: math.MinInt64, Hi: math.MaxInt64}} }
			n.cfg.DurabilityInterval = interval
		}
	}
}

// TestSyncPoint: a sync point follows every transaction with a lower id;
// once applied everywhere, those are all applied or invalidated, and a
// new transaction with a lower id is refused.
func TestSyncPoint(t *testing.T) {
	c := newSimCluster(t, 5, 3, 6)
	c.setRanges(false, 0)
	c.net.drop = 0.02
	done := make(chan []*opRecord)
	go func() { done <- c.run(6, 150, nil) }()
	time.Sleep(150 * time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	// With messages lost, a proposal may miss a quorum of a shard (two of
	// its replicas' requests or replies lost): tried again, as durability
	// rounds and epoch synchronisation do.
	var id TxnID
	var err error
	for {
		id, err = c.node(1).SyncPoint(ctx, Range{Lo: math.MinInt64, Hi: math.MaxInt64}, true)
		if !errors.Is(err, ErrUnavailable) && !errors.Is(err, ErrTimeout) || ctx.Err() != nil {
			break
		}
	}
	require.NoError(t, err)
	for _, nid := range c.ids {
		n := c.net.nodes[nid]
		for _, s := range n.s.all {
			s.mu.Lock()
			sp := s.cmds[id]
			require.NotNil(t, sp, nid)
			require.Equal(t, Applied, sp.Status, nid)
			for _, ids := range sp.Deps {
				for _, d := range ids {
					if dc := s.cmds[d]; dc != nil && containsAny(n, dc.Keys) {
						require.Contains(t, []Status{Applied, Invalidated, Truncated}, dc.Status, "%s: dependency %v of the sync point", nid, d)
					}
				}
			}
			s.mu.Unlock()
		}
	}
	records := <-done
	// A transaction with an id below the sync point is refused. Without
	// message loss: with it, a quorum of its shard may not answer, and its
	// outcome is then unknown (ErrTimeout), as it should be.
	c.net.mu.Lock()
	c.net.drop = 0
	c.net.mu.Unlock()
	old := TxnID{Timestamp: Timestamp{Epoch: 1, HLC: id.HLC - 1, Node: "n0"}, Kind: Write}
	_, err = c.node(0).coordinate(context.Background(), old, appendTxn(t, c.keys[0], 9999))
	require.True(t, errors.Is(err, errStale) || errors.Is(err, errRefused), "%v", err)
	c.settle()
	c.check(records)
}

func containsAny(n *Node, keys []Key) bool { return len(n.owned(keys, 0)) > 0 }

// TestDurability runs durability rounds during a workload with message
// loss: the checks still hold, records below the redundancy bound are
// forgotten, and a late message about one of them is refused.
func TestDurability(t *testing.T) {
	c := newSimCluster(t, 5, 3, 6)
	c.setRanges(true, 300*time.Millisecond)
	c.net.drop = 0.02
	records := c.run(6, 200, nil)
	c.settle()
	c.check(records)
	var last string
	ok := assert.Eventually(t, func() bool {
		for _, id := range c.ids {
			n := c.net.nodes[id]
			st := n.Stats()
			if st.Redundant == 0 || st.Commands > 20 || st.Keys > 0 {
				last = fmt.Sprintf("%s: %d bounds, %d commands, %d keys; %d rounds, %d majority", id, st.Redundant, st.Commands, st.Keys, st.DurabilityRounds, st.MajorityRounds)
				return false
			}
		}
		return true
	}, 30*time.Second, 50*time.Millisecond, "records and keys below the redundancy bound forgotten")
	if !ok {
		t.Fatal(last)
	}
	var first *opRecord
	for _, r := range records {
		if r.err == nil && len(r.appends) > 0 {
			first = r
			break
		}
	}
	require.NotNil(t, first)
	// A late PreAccept of an old transaction is refused, and its recovery
	// finds it durable.
	n0 := c.node(0)
	old := TxnID{Timestamp: Timestamp{Epoch: 1, HLC: first.res.ExecuteAt.HLC, Node: first.res.ExecuteAt.Node}, Kind: Write}
	var k Key
	for ks := range first.appends {
		k, _ = parseKeyString(ks)
	}
	r, err := n0.s.preAccept(&preAcceptReq{ID: old, Txn: appendTxn(t, k, 1)})
	require.NoError(t, err)
	if containsAny(n0, []Key{k}) {
		require.Equal(t, stale, r.Outcome)
	}
	before := len(c.stores[c.replicas(k)[0]].data[keyString(k)])
	require.NoError(t, n0.recover(context.Background(), old, appendTxn(t, k, 1), []Key{k}))
	c.settle()
	require.Len(t, c.stores[c.replicas(k)[0]].data[keyString(k)], before)
}

// TestBootstrapSyncPoint: a node bootstrapped at a sync point does not wait
// for unknown transactions before it.
func TestBootstrapSyncPoint(t *testing.T) {
	c := newSimCluster(t, 3, 3, 1)
	c.setRanges(false, 0)
	_, err := c.node(0).Coordinate(context.Background(), appendTxn(t, c.keys[0], 1))
	require.NoError(t, err)
	_, err = c.node(2).Bootstrap(context.Background(), []Range{{Lo: math.MinInt64, Hi: math.MaxInt64}})
	require.NoError(t, err)
	at := bootstrappedAt(c.node(2), c.keys[0])
	require.False(t, at.IsZero())
	// Every replica applied the transaction before the sync point.
	for _, id := range c.ids {
		require.Len(t, c.stores[id].data[keyString(c.keys[0])], 1)
	}
	// The bootstrap point survives a restart.
	c.crash(2)
	c.start(2)
	require.Equal(t, at, bootstrappedAt(c.node(2), c.keys[0]))
}

// bootstrappedAt is a node's bootstrap point over a key (zero if none).
func bootstrappedAt(n *Node, k Key) Timestamp {
	s := n.st(k)
	s.mu.Lock()
	defer s.mu.Unlock()
	return boundFor(s.bootstrapped, k)
}

// TestBootstrapPerRange: bootstrap points are per range. A node
// bootstrapping a range it receives later keeps waiting for unknown
// transactions on the ranges it already replicated (a single node-wide
// point let it skip them there); a node taking over ranges from a leaving
// one learns their points from the node that took them and streamed the
// data (SendBootstrapped); the points survive a restart.
func TestBootstrapPerRange(t *testing.T) {
	c := newSimCluster(t, 3, 3, 2)
	c.setRanges(false, 0)
	ka, kb := c.keys[0], c.keys[1]
	ra, rb := Range{Lo: ka.Token, Hi: ka.Token}, Range{Lo: kb.Token, Hi: kb.Token}
	ctx := context.Background()
	_, err := c.node(0).Coordinate(ctx, appendTxn(t, ka, 1))
	require.NoError(t, err)
	_, err = c.node(2).Bootstrap(ctx, []Range{ra})
	require.NoError(t, err)
	atA := bootstrappedAt(c.node(2), ka)
	require.False(t, atA.IsZero())
	require.True(t, bootstrappedAt(c.node(2), kb).IsZero(), "the other range is not bootstrapped")

	// Later, n1 takes range b's point and streams it to n2.
	_, err = c.node(0).Coordinate(ctx, appendTxn(t, kb, 2))
	require.NoError(t, err)
	pts, applied, err := c.node(1).BootstrapPoints(ctx, []Range{ra, rb})
	require.NoError(t, err)
	require.Len(t, pts.For([]Range{rb}), 1)
	require.Equal(t, c.ids, applied, "every replica answered")
	require.NoError(t, c.node(1).SendBootstrapped(ctx, "n2", pts.For([]Range{rb})))
	atB := bootstrappedAt(c.node(2), kb)
	require.False(t, atB.IsZero())
	require.True(t, atA.Less(atB))
	require.Equal(t, atA, bootstrappedAt(c.node(2), ka), "range a keeps its own point")

	c.crash(2)
	c.start(2)
	require.Equal(t, atA, bootstrappedAt(c.node(2), ka))
	require.Equal(t, atB, bootstrappedAt(c.node(2), kb))
}

// TestMajorityDurability: with a replica down, durability rounds fall back
// to sync points applied at a majority, which shrink applied records.
func TestMajorityDurability(t *testing.T) {
	c := newSimCluster(t, 3, 3, 3)
	c.setRanges(true, 200*time.Millisecond)
	c.crash(2)
	records := c.run(2, 30, nil)
	for _, r := range records {
		require.NoError(t, r.err)
	}
	require.Eventually(t, func() bool {
		n := c.node(0)
		if n.Stats().MajorityRounds == 0 {
			return false
		}
		n.s.lockAll()
		defer n.s.unlockAll()
		compacted := true
		n.s.each(func(_ *store, cmd *command) {
			if cmd.Status == Applied && cmd.ID.Kind != SyncPoint && (cmd.LocalDeps != nil || cmd.shrunk && cmd.shrunkLocalDeps) {
				compacted = false
			}
		})
		return compacted
	}, 60*time.Second, 100*time.Millisecond, "applied records below the majority bound compacted")
	// Back up, the node catches up through the next universal round,
	// whose sync point waits for (and fetches) what it missed. Any replica
	// may run it (rounds start no universal sync point while one is down,
	// so none is pending at node 0 then): its bound covers node 0's ranges.
	rounds := func() int64 {
		var sum int64
		for i := range c.ids {
			if n := c.node(i); n != nil {
				sum += n.Stats().DurabilityRounds
			}
		}
		return sum
	}
	before := rounds()
	c.start(2)
	require.Eventually(t, func() bool {
		if rounds() <= before {
			return false
		}
		for _, r := range c.node(0).cfg.DurabilityRanges() {
			if c.node(0).s.dirty(r) {
				return false
			}
		}
		return true
	}, 60*time.Second, 100*time.Millisecond, "a universal round after the replica is back, covering node 0's ranges")
	c.settle()
	c.check(records)
}

// TestBootstrapSkipsOnlyItsRanges: an unknown dependency older than a
// bootstrap point is skipped on the bootstrapped range (its effects are in
// the streamed data), and waited for on another range (this node knew that
// range's transactions all along: a single node-wide point skipped it, and
// the command could execute before a transaction it depends on).
func TestBootstrapSkipsOnlyItsRanges(t *testing.T) {
	c := newSimCluster(t, 3, 3, 2)
	c.setRanges(false, 0)
	ka, kb := c.keys[0], c.keys[1]
	n := c.node(2)
	ctx := context.Background()
	unknown := TxnID{Timestamp: Timestamp{Epoch: 1, HLC: n.clock.Next(0), Node: "n0"}, Kind: Write}
	_, err := n.Bootstrap(ctx, []Range{{Lo: ka.Token, Hi: ka.Token}})
	require.NoError(t, err)
	require.True(t, unknown.Timestamp.Less(bootstrappedAt(n, ka)))

	for _, tc := range []struct {
		k    Key
		wait bool
	}{{ka, false}, {kb, true}} {
		s := n.st(tc.k)
		s.mu.Lock()
		id := TxnID{Timestamp: Timestamp{Epoch: 1, HLC: n.clock.Next(0), Node: "n1"}, Kind: Write}
		cmd := s.get(id)
		cmd.Txn = appendTxn(t, tc.k, 9)
		s.registerLocked(cmd, cmd.Txn.Keys)
		cmd.Status, cmd.ExecuteAt = Stable, id.Timestamp
		cmd.Deps = Deps{keyString(tc.k): {unknown}}
		s.maybeExecuteLocked(cmd)
		ready, blocked := cmd.ready, cmd.blockedOn
		s.mu.Unlock()
		if tc.wait {
			require.False(t, ready, "key %s: not bootstrapped, waits", tc.k.ID)
			require.NotNil(t, blocked)
			require.Equal(t, unknown, *blocked)
		} else {
			require.True(t, ready, "key %s: bootstrapped, the dependency is in the data", tc.k.ID)
		}
	}
}

// TestForgottenSyncPointStatus: a sync point forgotten below the redundancy
// bounds is reported as any forgotten transaction is, Truncated with the
// bounds, to a replica asking about it on keys it waits for it on: one that
// missed the bounds (its SetShardDurable lost) adopts them, and stops
// waiting for a sync point nobody remembers.
func TestForgottenSyncPointStatus(t *testing.T) {
	c := newSimCluster(t, 3, 3, 4)
	c.setRanges(true, 100*time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for i := 0; i < 8; i++ {
		_, err := c.node(i%3).Coordinate(ctx, appendTxn(t, c.keys[i%len(c.keys)], i))
		require.NoError(t, err)
	}
	id, err := c.node(1).SyncPoint(ctx, Range{Lo: math.MinInt64, Hi: math.MaxInt64}, false)
	require.NoError(t, err)
	n := c.node(0)
	var rep *checkStatusReply
	require.Eventually(t, func() bool {
		n.s.lockAll()
		known := slices.ContainsFunc(n.s.all, func(s *store) bool { return s.cmds[id] != nil })
		n.s.unlockAll()
		// (Not known may also be: not here yet.)
		rep = n.s.checkStatus(id, c.keys)
		return !known && rep.Status != NotDefined
	}, 20*time.Second, 20*time.Millisecond, "the sync point forgotten")
	require.Equal(t, Truncated, rep.Status)
	require.NotEmpty(t, rep.Redundant)
	for _, b := range rep.Redundant {
		require.True(t, id.Timestamp.Less(b.TS))
	}
	// Asked without keys (as a sync point's own coordinator asks): unknown.
	require.Equal(t, NotDefined, n.s.checkStatus(id, nil).Status)
}

// TestSyncPointRestart: a sync point waiting for a transaction still does
// after its replica restarts. Applied at once, it would tell the others
// that everything below it applied here, and they would forget it.
func TestSyncPointRestart(t *testing.T) {
	for _, older := range []bool{false, true} {
		c := newSimCluster(t, 3, 3, 1)
		c.setRanges(false, 0)
		c.crash(0)
		c.crash(2)
		hlc := time.Now().UnixMicro()
		dep := TxnID{Timestamp: Timestamp{Epoch: 1, HLC: hlc, Node: "n0"}, Kind: Write}
		_, err := c.node(1).s.preAccept(&preAcceptReq{ID: dep, Txn: appendTxn(t, c.keys[0], 1)})
		require.NoError(t, err)
		sp := TxnID{Timestamp: Timestamp{Epoch: 1, HLC: hlc + 1000, Node: "n0"}, Kind: SyncPoint}
		req := &applyReq{ID: sp, ExecuteAt: sp.Timestamp, Deps: Deps{keyString(c.keys[0]): {dep}}, Writes: Writes{}, Replicas: true, From: 1,
			Txn: &Txn{Kind: SyncPoint, Ranges: []Range{{Lo: math.MinInt64, Hi: math.MaxInt64}}}}
		waits := func() {
			t.Helper()
			ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			defer cancel()
			rep, err := c.node(1).s.apply(ctx, req)
			require.NoError(t, err)
			require.Equal(t, notReady, rep.Outcome)
		}
		waits()
		c.crash(1)
		if older {
			cs, err := c.jours["n1"].Load()
			require.NoError(t, err)
			for _, r := range cs {
				if r.ID == sp {
					r.Waits = nil
					require.NoError(t, c.jours["n1"].Append(r))
				}
			}
		}
		c.start(1)
		waits()
	}
}

// TestRecoverRefused: a replica that refuses a transaction, for a sync
// point's or a watermark's barrier, is one vote against its fast path and
// not the proof that it was not taken: the others may be a fast quorum.
// Recovered without its coordinator, it must not be invalidated then.
func TestRecoverRefused(t *testing.T) {
	recovering := func(c *simCluster, node int, id TxnID, txn *Txn) error {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		return c.node(node).recover(ctx, id, txn, txn.Keys)
	}
	t.Run("privileged", func(t *testing.T) {
		c := newSimCluster(t, 3, 3, 1)
		c.setRanges(false, 0)
		txn := appendTxn(t, c.keys[0], 1)
		id := c.node(0).newTxnID(Write, txn.Keys...)
		require.True(t, id.Privileged)
		// Its coordinator decided on the votes of nodes 0 and 1.
		deps := Deps{}
		for i := range 2 {
			rep, err := c.node(i).s.preAccept(&preAcceptReq{ID: id, Txn: txn})
			require.NoError(t, err)
			require.True(t, rep.FastVote)
			deps = deps.with(rep.Deps)
		}
		require.True(t, c.node(0).s.fastCommit(id, txn, deps))
		// Node 2 had a barrier by then, and the coordinator dies.
		at := id.Timestamp
		at.HLC++
		_, err := c.node(2).s.watermark(&watermarkReq{At: at, Ranges: []Range{{Lo: math.MinInt64, Hi: math.MaxInt64}}, Since: []Timestamp{{}}})
		require.NoError(t, err)
		rep, err := c.node(2).s.preAccept(&preAcceptReq{ID: id, Txn: txn})
		require.NoError(t, err)
		require.Equal(t, stale, rep.Outcome)
		c.crash(0)
		require.NoError(t, recovering(c, 2, id, txn))
		c.start(0)
		c.settle()
		for _, nid := range c.ids {
			require.Len(t, c.stores[nid].data[keyString(c.keys[0])], 1, nid)
		}
	})
	t.Run("unknown votes", func(t *testing.T) {
		// Without a privileged coordinator, 4 votes of 5 are a fast quorum:
		// one refusal and two votes leave open whether the two replicas
		// that do not answer voted, or refused it for a sync point which
		// then does not know of it. Neither outcome is safe until one does.
		c := newSimCluster(t, 6, 5, 1)
		c.setRanges(false, 0)
		txn := appendTxn(t, c.keys[0], 1)
		id := c.node(5).newTxnID(Write, txn.Keys...)
		require.False(t, id.Privileged)
		for i := 1; i < 5; i++ {
			rep, err := c.node(i).s.preAccept(&preAcceptReq{ID: id, Txn: txn})
			require.NoError(t, err)
			require.True(t, rep.FastVote)
		}
		at := id.Timestamp
		at.HLC++
		_, err := c.node(0).s.watermark(&watermarkReq{At: at, Ranges: []Range{{Lo: math.MinInt64, Hi: math.MaxInt64}}, Since: []Timestamp{{}}})
		require.NoError(t, err)
		c.crash(5)
		c.crash(3)
		c.crash(4)
		require.ErrorIs(t, recovering(c, 0, id, txn), ErrTimeout)
		c.start(3)
		c.start(4)
		require.Eventually(t, func() bool {
			_ = recovering(c, 0, id, txn)
			c.stores["n0"].mu.Lock()
			defer c.stores["n0"].mu.Unlock()
			return len(c.stores["n0"].data[keyString(c.keys[0])]) == 1
		}, 10*time.Second, 50*time.Millisecond)
	})
}

// TestForgottenAccept: a replica that forgot a transaction, below the
// redundancy bound, does not take it up again when the proposal of an outdated
// recovery arrives: it would apply again, after later ones.
func TestForgottenAccept(t *testing.T) {
	c := newSimCluster(t, 3, 3, 1)
	c.setRanges(true, 50*time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	n, txn := c.node(0), appendTxn(t, c.keys[0], 1)
	_, err := n.Coordinate(ctx, txn)
	require.NoError(t, err)
	var id TxnID
	require.Eventually(t, func() bool { // (it may have applied at the others first)
		st := c.stores["n0"]
		st.mu.Lock()
		defer st.mu.Unlock()
		applied := st.data[keyString(c.keys[0])]
		if len(applied) == 0 {
			return false
		}
		id = TxnID{Timestamp: applied[0].At, Kind: Write}
		return true
	}, 10*time.Second, time.Millisecond)
	key := c.keys[:1]
	require.Eventually(t, func() bool {
		for i := range c.ids {
			for _, s := range c.node(i).s.forKeys(id, key, 1) {
				s.mu.Lock()
				forgotten := s.forgottenLocked(id, key)
				s.mu.Unlock()
				if !forgotten {
					return false
				}
			}
		}
		return true
	}, 20*time.Second, 10*time.Millisecond)
	unknown := func() {
		t.Helper()
		for _, s := range n.s.all {
			s.mu.Lock()
			require.Nil(t, s.cmds[id])
			s.mu.Unlock()
		}
	}
	ballot := Ballot{Epoch: 1, HLC: id.HLC + 1, Node: "n1"}
	for _, r := range []*acceptReq{
		{ID: id, Ballot: ballot, ExecuteAt: id.Timestamp, Txn: txn, Keys: key},
		{ID: id, Ballot: ballot, Keys: key, Invalidate: true},
	} {
		rep, err := n.s.accept(r)
		require.NoError(t, err)
		require.Equal(t, redundant, rep.Outcome)
		unknown()
	}
	// The dependencies of a decided transaction can still be asked for.
	rep, err := n.s.accept(&acceptReq{ID: id, Ballot: ballot, ExecuteAt: id.Timestamp, Txn: txn, Keys: key, Recompute: true})
	require.NoError(t, err)
	require.Equal(t, ok, rep.Outcome)
	unknown()
	// The outdated recovery as a whole: nothing is applied again.
	_, err = c.node(1).propose(ctx, ballot, id, txn, id.Timestamp, Deps{}, false)
	require.ErrorIs(t, err, errPreempted)
	for _, nid := range c.ids {
		require.Len(t, c.stores[nid].data[keyString(c.keys[0])], 1, nid)
	}
}

// TestInvalidateForgotten: a transaction pre-accepted at one replica, and
// forgotten by the others, is still invalidated there.
func TestInvalidateForgotten(t *testing.T) {
	c := newSimCluster(t, 3, 3, 1)
	c.setRanges(false, 0)
	txn, key := appendTxn(t, c.keys[0], 1), c.keys[:1]
	id := TxnID{Timestamp: Timestamp{Epoch: 1, HLC: time.Now().UnixMicro(), Node: "n0"}, Kind: Write}
	_, err := c.node(0).s.preAccept(&preAcceptReq{ID: id, Txn: txn})
	require.NoError(t, err)
	sp := TxnID{Timestamp: Timestamp{Epoch: 1, HLC: id.HLC + 1, Node: "n1"}, Kind: SyncPoint}
	for i := 1; i < 3; i++ {
		for _, s := range c.node(i).s.all {
			require.NoError(t, s.markRedundant(sp, []Range{{Lo: math.MinInt64, Hi: math.MaxInt64}}))
		}
	}
	require.Eventually(t, func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = c.node(0).recover(ctx, id, txn, key)
		return c.node(0).s.checkStatus(id, nil).Status == Invalidated
	}, 10*time.Second, 20*time.Millisecond)
}

// TestRecoverSlowVote: a replica that witnessed a transaction before a barrier
// did not refuse it, whether it voted for the fast path or not: with 3 of 5
// replicas, all of them witnesses, a recovery completes.
func TestRecoverSlowVote(t *testing.T) {
	c := newSimCluster(t, 6, 5, 1)
	c.setRanges(false, 0)
	txn := appendTxn(t, c.keys[0], 1)
	id := c.node(5).newTxnID(Write, txn.Keys...)
	require.False(t, id.Privileged)
	// Node 0 knows of a later conflict: no fast vote.
	later := id
	later.HLC++
	_, err := c.node(0).s.preAccept(&preAcceptReq{ID: later, Txn: appendTxn(t, c.keys[0], 2)})
	require.NoError(t, err)
	for i := range 3 {
		rep, err := c.node(i).s.preAccept(&preAcceptReq{ID: id, Txn: txn})
		require.NoError(t, err)
		require.Equal(t, i != 0, rep.FastVote)
	}
	at := id.Timestamp
	at.HLC += 2
	_, err = c.node(0).s.watermark(&watermarkReq{At: at, Ranges: []Range{{Lo: math.MinInt64, Hi: math.MaxInt64}}, Since: []Timestamp{{}}})
	require.NoError(t, err)
	for i := 3; i < 6; i++ {
		c.crash(i)
	}
	// It is remembered through a restart.
	c.crash(0)
	c.start(0)
	require.Eventually(t, func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = c.node(1).recover(ctx, id, txn, txn.Keys)
		st := c.node(1).s.checkStatus(id, nil).Status
		require.NotEqual(t, Invalidated, st)
		return st == Applied
	}, 20*time.Second, 20*time.Millisecond)
}

// TestRestartPartStores: after a restart, a store that holds nothing of a
// transaction which another store of the node holds is not given the other's
// vote (it had refused it), nor its state (it had not applied its writes).
func TestRestartPartStores(t *testing.T) {
	setup := func(t *testing.T) (*simCluster, *Txn, TxnID, []*store) {
		c := newSimClusterWith(t, 3, 3, 4, nil, 4)
		c.setRanges(false, 0)
		a, b := appendTxn(t, c.keys[2], 1), appendTxn(t, c.keys[3], 2)
		require.NotEqual(t, storeIndex(a.Keys[0], 4), storeIndex(b.Keys[0], 4))
		txn := *a
		txn.Keys = []Key{a.Keys[0], b.Keys[0]}
		id := c.node(1).newTxnID(Write, txn.Keys...)
		return c, &txn, id, []*store{c.node(0).s.all[storeIndex(a.Keys[0], 4)], c.node(0).s.all[storeIndex(b.Keys[0], 4)]}
	}
	t.Run("refused", func(t *testing.T) {
		c, txn, id, stores := setup(t)
		at := id.Timestamp
		at.HLC++
		k := txn.Keys[0].Token
		_, err := stores[0].watermark(&watermarkReq{At: at, Ranges: []Range{{Lo: k, Hi: k}}, Since: []Timestamp{{}}})
		require.NoError(t, err)
		rep, err := c.node(0).s.preAccept(&preAcceptReq{ID: id, Txn: txn})
		require.NoError(t, err)
		require.Equal(t, stale, rep.Outcome)
		require.True(t, stores[1].has(id))
		c.crash(0)
		c.start(0)
		rec, err := c.node(0).s.beginRecovery(&recoverReq{ID: id, Ballot: Ballot{Epoch: 1, HLC: id.HLC + 1, Node: "n1"}, Txn: txn, Keys: txn.Keys})
		require.NoError(t, err)
		require.Equal(t, ok, rec.Outcome)
		require.False(t, rec.FastVote)
		require.True(t, rec.Refused)
	})
	t.Run("applied", func(t *testing.T) {
		c, txn, id, stores := setup(t)
		w := Writes{keyString(txn.Keys[0]): []byte("1"), keyString(txn.Keys[1]): []byte("2")}
		req := &applyReq{ID: id, ExecuteAt: id.Timestamp, Txn: txn, Writes: w}
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		rep, err := stores[1].apply(ctx, req)
		require.NoError(t, err)
		require.Equal(t, ok, rep.Outcome)
		c.crash(0)
		c.start(0)
		require.False(t, c.node(0).s.all[stores[0].idx].has(id))
		// What the others send reaches the store.
		rep, err = c.node(0).s.apply(ctx, req)
		require.NoError(t, err)
		require.Equal(t, ok, rep.Outcome)
		for _, k := range txn.Keys {
			require.Len(t, c.stores["n0"].data[keyString(k)], 1)
		}
	})
}

// barrier has a node refuse new transactions on a key with ids up to one.
func (c *simCluster) barrier(node int, k Key, id TxnID) {
	at := id.Timestamp
	at.HLC++
	_, err := c.node(node).s.watermark(&watermarkReq{At: at, Ranges: []Range{{Lo: k.Token, Hi: k.Token}}, Since: []Timestamp{{}}})
	require.NoError(c.t, err)
}

// TestRefusedNeverCommits: a transaction on two keys that a quorum refused,
// some nodes for one key and others for the other, never commits, whichever
// replicas a recovery hears from: its coordinator makes it again without
// waiting.
func TestRefusedNeverCommits(t *testing.T) {
	for _, rf := range []int{3, 5} {
		t.Run(fmt.Sprint(rf), func(t *testing.T) {
			c := newSimCluster(t, rf, rf, 8)
			c.setRanges(false, 0)
			a, b := keysInStores(t, c.keys, simCommandStores)
			txn := transferTxn(t, a, b)
			id := c.node(0).newTxnID(Write, txn.Keys...)
			for i := 1; i <= rf/2+1; i++ {
				c.barrier(i, []Key{a, b}[i%2], id)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			_, err := c.node(0).coordinate(ctx, id, txn)
			require.ErrorIs(t, err, errRefused)
			require.NoError(t, c.node(0).recover(ctx, id, txn, txn.Keys))
			require.Eventually(t, func() bool { // (they are told in the background)
				for i := range rf {
					if c.node(i).s.checkStatus(id, nil).Status != Invalidated {
						return false
					}
				}
				return true
			}, 10*time.Second, time.Millisecond)
		})
	}
	// Whatever the size of the shard, and which of the replicas answer.
	for n := 1; n <= 15; n++ {
		s := &Shard{Nodes: make([]NodeID, n)}
		slow := s.slowQuorum()
		for _, fast := range []int{s.fastQuorum(), s.privilegedFastQuorum()} {
			for refused := slow; refused <= n; refused++ {
				for answers := slow; answers <= n; answers++ {
					for against := refused + answers - n; against <= min(refused, answers); against++ {
						invalidated := against > n-fast
						asksMore := against > 0 && answers-against <= n-slow
						require.True(t, invalidated || asksMore, "%d of %d refused it, %d of %d answers", refused, n, against, answers)
					}
				}
			}
		}
	}
}

// TestRefusedByOneStore: a node's reply says that a barrier refused a
// transaction, whichever of its stores it was, and whatever the others say.
func TestRefusedByOneStore(t *testing.T) {
	c := newSimCluster(t, 3, 3, 8)
	c.setRanges(false, 0)
	a, b := keysInStores(t, c.keys, simCommandStores)
	for i, k := range []Key{a, b} {
		n := c.node(i)
		id := n.newTxnID(Write, a, b)
		c.barrier(i, k, id)
		n.synced.Store(id.Epoch + 1) // the other store refuses its epoch
		rep, err := n.s.preAccept(&preAcceptReq{ID: id, Txn: transferTxn(t, a, b)})
		require.NoError(t, err)
		require.Equal(t, stale, rep.Outcome)
		require.True(t, rep.Refused)
	}
}

// TestReplicaGone: a key moves off a node, which leaves the cluster. A
// transaction of the epoch before, that the node refused for the sync point of
// the move, has no quorum left to recover it, but it can never commit, and what
// follows does not wait for it. One that the node may have committed is not
// invalidated.
func TestReplicaGone(t *testing.T) {
	for rf := 1; rf <= 2; rf++ {
		for _, restart := range []bool{false, true} {
			t.Run(fmt.Sprintf("rf %d restart %v", rf, restart), func(t *testing.T) { testReplicaGone(t, rf, restart) })
		}
	}
}

func testReplicaGone(t *testing.T, rf int, restart bool) {
	c := newSimCluster(t, 4, rf, 2)
	k := c.keys[0]
	all := []Range{{Lo: math.MinInt64, Hi: math.MaxInt64}}
	const gone, joins, coord = 0, 2, 3
	owners := func(e int64, of []NodeID) *Topology {
		return &Topology{Epoch: e, Nodes: c.ids, Replicas: func(Key) []NodeID { return of },
			RangeReplicas: func(r Range) []RangeShard { return []RangeShard{{Range: r, Nodes: of}} }}
	}
	// (n1 stays, the other replica if there are two.)
	before, after := []NodeID{c.ids[gone], c.ids[1]}[:rf], []NodeID{c.ids[joins], c.ids[1]}[:rf]
	c.reconfigure(func(cfg *Config) {
		cfg.DurabilityRanges = func() []Range { return nil } // no round settles it first
	})
	configure := func(i int) {
		n := c.node(i)
		n.SetTopology(owners(2, before))
		n.synced.Store(2)
	}
	for i := range c.ids {
		configure(i)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	txn := appendTxn(t, k, 1)
	known := c.node(coord).newTxnID(Write, k)
	_, err := c.node(coord).coordinate(ctx, known, txn)
	require.NoError(t, err)
	refused := c.node(coord).newTxnID(Write, k)
	for i := range c.ids {
		c.node(i).SetTopology(owners(3, after))
	}
	_, _, _, err = c.node(coord).syncPoint(ctx, all, syncOpts{})
	require.NoError(t, err)
	for i := range c.ids {
		c.node(i).advanceSynced(3)
	}
	c.crash(gone)
	if restart {
		c.crash(joins)
		c.start(joins)
		configure(joins)
		c.node(joins).SetTopology(owners(3, after))
		c.node(joins).advanceSynced(3)
	}
	// (Also when only its id is known.)
	def := txn
	if restart {
		def = nil
	}
	require.NoError(t, c.node(coord).recover(ctx, refused, def, txn.Keys))
	require.Eventually(t, func() bool {
		return c.node(joins).s.checkStatus(refused, nil).Status == Invalidated
	}, 10*time.Second, time.Millisecond)
	_ = c.node(coord).recover(ctx, known, txn, txn.Keys)
	_, err = c.node(coord).Coordinate(ctx, appendTxn(t, k, 2))
	require.NoError(t, err)
	require.Equal(t, Applied, c.node(joins).s.checkStatus(known, nil).Status)
}

// TestSettles: what a sync point proves of an undecided transaction, and what
// it does not.
func TestSettles(t *testing.T) {
	c := newSimCluster(t, 3, 3, 1)
	k := c.keys[0]
	n := c.node(1)
	for _, i := range []int{0, 1, 2} {
		for e := int64(2); e <= 4; e++ {
			c.node(i).SetTopology(&Topology{Epoch: e, Replicas: c.replicas, Nodes: c.ids})
		}
	}
	at := func(epoch, hlc int64) TxnID {
		return TxnID{Timestamp: Timestamp{Epoch: epoch, HLC: hlc, Node: "n0"}, Kind: Write}
	}
	dep, sync := at(3, 50), at(4, 100)
	sync.Kind = SyncPoint
	deps := Deps{}
	deps.add(k, dep)
	all := &Txn{Kind: SyncPoint, Ranges: []Range{{Lo: k.Token, Hi: k.Token}}}
	go func() {
		_, _ = n.s.apply(n.ctx, &applyReq{ID: sync, ExecuteAt: sync.Timestamp, Deps: deps, Txn: all, Settles: 3, Floor: at(3, 20).Timestamp})
	}()
	require.Eventually(t, func() bool { return n.s.checkStatus(sync, nil).Status >= PreApplied }, 5*time.Second, time.Millisecond)
	for _, x := range []struct {
		id   TxnID
		want bool
		why  string
	}{
		{at(3, 60), true, "refused"},
		{dep, false, "one of its dependencies"},
		{at(3, 10), false, "below the floor: maybe forgotten"},
		{at(2, 60), false, "of an epoch it had no quorum of"},
		{at(4, 60), false, "of the epoch now: its replicas are there"},
		{at(4, 200), false, "after it"},
	} {
		rep, err := n.s.beginRecovery(&recoverReq{ID: x.id, Ballot: Ballot{Epoch: 4, HLC: 1000, Node: "n0"}, Txn: appendTxn(t, k, 1), Keys: []Key{k}})
		require.NoError(t, err)
		require.Equal(t, x.want, rep.NeverCommits, x.why)
	}
	shard := func(e int64, nodes ...NodeID) *Shard { return &Shard{Epoch: e, Nodes: nodes} }
	of := func(s ...*Shard) *Topologies { return &Topologies{Shards: s} }
	require.EqualValues(t, 2, settles(sync, []*Topologies{of(shard(2, "a"), shard(3, "a"), shard(4, "b"))}))
	require.EqualValues(t, 3, settles(sync, []*Topologies{of(shard(2, "a"), shard(3, "a"), shard(4, "b")), of(shard(3, "a"), shard(4, "b"))}), "the epochs of every range")
	require.EqualValues(t, 0, settles(sync, []*Topologies{of(shard(2, "a"), shard(4, "b"))}), "one is missing")
	require.EqualValues(t, 0, settles(sync, []*Topologies{of(shard(3), shard(4, "b"))}), "nobody to refuse")
	require.EqualValues(t, 0, settles(sync, []*Topologies{of(shard(2, "a"), shard(3, "a"))}), "made in a newer epoch than its replicas'")
}

// TestCameWithData: a key's only replica applied a transaction, handed the data
// over to another node and left. That node hears of the transaction by its id,
// and nobody can tell it more: reads there do not wait for it, once the one
// that could has left, and if it is from before the data came.
func TestCameWithData(t *testing.T) {
	c := newSimCluster(t, 3, 1, 1)
	k := c.keys[0]
	id := c.node(2).newTxnID(Write, k)
	after := c.node(2).newTxnID(Write, k)
	n := c.node(1)
	require.NoError(t, n.s.setBootstrapped(BootstrapPoints{{R: Range{Lo: k.Token, Hi: k.Token}, TS: after.Timestamp}}))
	move := func(epoch int64, nodes ...NodeID) {
		for _, i := range []int{1, 2} {
			c.node(i).SetTopology(&Topology{Epoch: epoch, Nodes: nodes, Replicas: func(Key) []NodeID { return []NodeID{"n1"} }})
		}
	}
	require.Equal(t, []NodeID{"n0"}, c.replicas(k))
	move(2, c.ids...)
	c.crash(0)
	read := func(x TxnID, limit time.Duration) error {
		ctx, cancel := context.WithTimeout(context.Background(), limit)
		defer cancel()
		deps := Deps{}
		deps.add(k, x)
		for {
			rep, err := n.s.ephemeralRead(ctx, &ephemeralReq{Keys: []Key{k}, Deps: deps, Txn: &Txn{Kind: Read, Keys: []Key{k}}})
			if err != nil {
				return err
			}
			if rep.Outcome == ok {
				return nil
			}
			if ctx.Err() != nil {
				return ErrTimeout
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	require.Error(t, read(id, time.Second), "it is only down: it may come back and tell")
	move(3, "n1", "n2")
	require.NoError(t, read(id, 20*time.Second))
	require.Error(t, read(after, time.Second), "not in the data")
}

// placed is a topology of the cluster's keys at the nodes of gives.
func (c *simCluster) placed(epoch int64, nodes []NodeID, of func(Key) []NodeID) *Topology {
	return &Topology{Epoch: epoch, Nodes: nodes, Replicas: of, RangeReplicas: func(r Range) []RangeShard {
		var out []RangeShard
		for _, k := range c.keys {
			if r.contains(k) {
				out = append(out, RangeShard{Range: Range{Prefix: r.Prefix, Lo: k.Token, Hi: k.Token}, Nodes: of(k)})
			}
		}
		return out
	}}
}

// TestWaitOnItsKeys: the recovery of a transaction on two keys waits for an
// earlier one, on the first key only, whose replicas stop answering. A sync
// point on the second key does not have that one, which proves nothing: it may
// have committed, and is not invalidated.
func TestWaitOnItsKeys(t *testing.T) {
	c := newSimCluster(t, 6, 3, 2)
	c.reconfigure(func(cfg *Config) { cfg.DurabilityRanges = func() []Range { return nil } })
	k1, k2 := c.keys[0], c.keys[1]
	of := func(k Key) []NodeID {
		if k == k1 {
			return c.ids[:3]
		}
		return c.ids[3:]
	}
	for i := range c.ids {
		c.node(i).SetTopology(c.placed(2, c.ids, of))
		c.node(i).synced.Store(2)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	earlier := c.node(5).newTxnID(Write, k1)
	for i := range c.ids {
		c.node(i).SetTopology(c.placed(3, c.ids, of))
	}
	_, _, _, err := c.node(5).syncPoint(ctx, []Range{{Lo: k2.Token, Hi: k2.Token}}, syncOpts{universal: true})
	require.NoError(t, err)
	both := transferTxn(t, k1, k2)
	id := c.node(5).newTxnID(Write, k1, k2)
	for i := range c.ids {
		rep, err := c.node(i).s.preAccept(&preAcceptReq{ID: id, Txn: both})
		require.NoError(t, err)
		require.True(t, rep.FastVote)
	}
	// A quorum accepted the earlier one, to execute later.
	at := c.node(0).newTxnID(Write, k1).Timestamp
	require.True(t, id.Timestamp.Less(at))
	for i := range 2 {
		rep, err := c.node(i).s.accept(&acceptReq{ID: earlier, Txn: appendTxn(t, k1, 1), Keys: []Key{k1}, ExecuteAt: at, Deps: Deps{}})
		require.NoError(t, err)
		require.Equal(t, ok, rep.Outcome)
	}
	c.crash(5) // their coordinator
	c.net.mu.Lock()
	c.net.observe = func(_, _ NodeID, payload []byte) {
		if MessageKind(payload) == string(mCheckStatus) {
			c.net.down["n0"], c.net.down["n1"] = true, true
		}
	}
	c.net.mu.Unlock()
	rctx, rcancel := context.WithTimeout(ctx, 3*time.Second)
	defer rcancel()
	require.Error(t, c.node(4).recover(rctx, id, both, both.Keys))
	time.Sleep(100 * time.Millisecond) // (invalidations are sent in the background)
	require.NotEqual(t, Invalidated, c.node(2).s.checkStatus(earlier, nil).Status)
	c.net.mu.Lock()
	c.net.observe = nil
	delete(c.net.down, "n0")
	delete(c.net.down, "n1")
	c.net.mu.Unlock()
	require.Eventually(t, func() bool { return c.node(2).s.checkStatus(earlier, nil).Status == Applied }, 20*time.Second, 10*time.Millisecond)
}

// TestRefusedBeforeData: a transaction from before the bootstrap point of a
// node taking a key over, refused by the one that left. The sync point of the
// move proves that it never commits, whatever the bootstrap point: the replicas
// of the epoch before have all there was before it among its dependencies.
// (Were the point part of syncReply.Floor, what follows on the key would wait
// for good.) The node that left does not answer at all, and is not waited for.
func TestRefusedBeforeData(t *testing.T) {
	for _, known := range []bool{true, false} {
		t.Run(fmt.Sprintf("definition known %v", known), func(t *testing.T) {
			var gone atomic.Bool
			c := newSimCluster(t, 3, 1, 1)
			c.reconfigure(func(cfg *Config) {
				cfg.DurabilityRanges = func() []Range { return nil }
				cfg.RequestTimeout = 20 * time.Second
				cfg.Alive = func(id NodeID) bool { return id != "n0" || !gone.Load() }
			})
			k := c.keys[0]
			all := []Range{{Lo: math.MinInt64, Hi: math.MaxInt64}}
			move := func(epoch int64, to NodeID, nodes ...NodeID) {
				for i := range c.ids {
					c.node(i).SetTopology(c.placed(epoch, nodes, func(Key) []NodeID { return []NodeID{to} }))
				}
			}
			move(2, "n0", c.ids...)
			for i := range c.ids {
				c.node(i).synced.Store(2)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			refused := c.node(2).newTxnID(Write, k)
			points, _, err := c.node(2).BootstrapPoints(ctx, all)
			require.NoError(t, err)
			require.NoError(t, c.node(1).s.setBootstrapped(points))
			move(3, "n1", c.ids...)
			_, _, _, err = c.node(2).syncPoint(ctx, all, syncOpts{})
			require.NoError(t, err)
			for i := range c.ids {
				c.node(i).advanceSynced(3)
			}
			move(4, "n1", "n1", "n2")
			c.net.mu.Lock()
			c.net.silent = map[NodeID]bool{"n0": true}
			c.net.mu.Unlock()
			txn := appendTxn(t, k, 1)
			// Out of the cluster, but up still: it is asked, after the others.
			asked := func() []NodeID {
				return c.node(2).askable(c.node(2).topologies(txn.Keys, refused.Epoch, 4))
			}
			require.Equal(t, []NodeID{"n1", "n0"}, asked())
			gone.Store(true)
			require.Equal(t, []NodeID{"n1"}, asked())
			def := txn
			if !known {
				def = nil
			}
			require.NoError(t, c.node(2).recover(ctx, refused, def, txn.Keys))
			// Nor do those that ask one replica after the other wait for it.
			c.node(2).fetchOnce(ctx, refused, txn.Keys)
			require.NoError(t, c.node(2).awaitDecided(ctx, refused, txn.Keys))
			_, err = c.node(2).awaitOutcome(ctx, refused, txn.Keys)
			require.ErrorIs(t, err, ErrInvalidated)
			// Again, now that n1 has it invalidated.
			require.NoError(t, c.node(2).recover(ctx, refused, def, txn.Keys))
			require.NoError(t, ctx.Err())
			_, err = c.node(2).Coordinate(ctx, appendTxn(t, k, 2))
			require.NoError(t, err)
		})
	}
}

// TestDrain: a node that stops first applies the transactions it answered, but
// waits only so long, and answers none early any more.
func TestDrain(t *testing.T) {
	c := newSimCluster(t, 3, 3, 1)
	n := c.node(0)
	ctx := context.Background()
	apply, applied := make(chan struct{}), make(chan struct{})
	defer close(apply)
	require.NoError(t, n.finish(ctx, &Txn{Early: true}, func(context.Context) error { <-apply; close(applied); return nil }))
	start := time.Now()
	n.Drain(50 * time.Millisecond)
	require.GreaterOrEqual(t, time.Since(start), 50*time.Millisecond)
	select {
	case <-applied:
		t.Fatal("applied")
	default:
	}
	n = c.node(1)
	apply2, done := make(chan struct{}), false
	require.NoError(t, n.finish(ctx, &Txn{Early: true}, func(context.Context) error { <-apply2; done = true; return nil }))
	time.AfterFunc(20*time.Millisecond, func() { close(apply2) })
	n.Drain(20 * time.Second)
	require.True(t, done)
	now := false
	require.NoError(t, n.finish(ctx, &Txn{Early: true}, func(context.Context) error { now = true; return nil }))
	require.True(t, now, "answered before it was applied")
}
