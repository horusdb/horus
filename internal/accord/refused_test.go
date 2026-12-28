// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

package accord

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestStaleEpochOnce: most replicas refuse a transaction of an epoch every
// node has moved past, but some had accepted it, and a recovery that hears of
// them commits it: its coordinator must not take it for one that never
// commits, or it would be made again and apply twice.
func TestStaleEpochOnce(t *testing.T) {
	c := newSimCluster(t, 6, 5, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var replicas []*Node
	var coord *Node // none of them
	of := c.replicas(c.keys[0])
	for i, id := range c.ids {
		if n := c.node(i); contains(of, id) {
			replicas = append(replicas, n)
		} else {
			coord = n
		}
	}
	txn := &Txn{Kind: Write, Keys: c.keys[:1], Update: []byte(`{}`)}
	id := coord.newTxnID(txn.Kind, txn.Keys...)
	// Two get it at once, the others once the next epoch is everywhere.
	for _, n := range replicas[:2] {
		_, err := n.s.preAccept(&preAcceptReq{ID: id, Txn: txn})
		require.NoError(t, err)
	}
	for i := range c.ids {
		c.node(i).SetTopology(&Topology{Epoch: id.Epoch + 1, Replicas: c.replicas, Nodes: c.ids})
	}
	for _, n := range replicas[2:] {
		n.synced.Store(id.Epoch + 1)
	}
	_, err := coord.coordinate(ctx, id, txn)
	require.ErrorIs(t, err, errStale)
	// Recovered by the two that accepted it and one that did not.
	c.net.mu.Lock()
	for _, n := range replicas[3:] {
		c.net.down[n.cfg.ID] = true
	}
	c.net.mu.Unlock()
	require.NoError(t, replicas[0].recover(ctx, id, txn, txn.Keys))
	_, err = replicas[0].awaitOutcome(ctx, id, txn.Keys)
	require.NoError(t, err, "it commits")
}

func contains(ids []NodeID, id NodeID) bool {
	for _, x := range ids {
		if x == id {
			return true
		}
	}
	return false
}

// TestAnyDoneWithoutReplicas: a refusal by one replica is not a quorum's
// because the key has no replicas in an epoch.
func TestAnyDoneWithoutReplicas(t *testing.T) {
	before, now := &Shard{Epoch: 1}, &Shard{Epoch: 2, Nodes: []NodeID{"a", "b", "c"}}
	tr := newTracker(&Topologies{Shards: []*Shard{before, now}}, (*Shard).slowQuorum)
	require.False(t, tr.anyDone())
	tr.success("a")
	require.False(t, tr.anyDone())
	tr.success("b")
	require.True(t, tr.anyDone())
}

// TestRefusedByItself: a sync point passes a transaction's id before the
// transaction reaches even its own node, a replica (the process was held up):
// it is made again with a new id. No outcome is waited for, as there is none:
// once the sync point has applied everywhere, that ended in a timeout.
func TestRefusedByItself(t *testing.T) {
	for _, nodes := range []int{1, 3} {
		for _, applied := range []bool{false, true} {
			t.Run(fmt.Sprintf("nodes=%d applied=%t", nodes, applied), func(t *testing.T) {
				c := newSimCluster(t, nodes, nodes, 1)
				key, passed := c.keys[0], 0
				c.crash(0)
				c.configure = func(cfg *Config) {
					// Asked after a transaction got its timestamp.
					cfg.Privileged = func() bool {
						if passed++; passed > 1 {
							return true
						}
						at := Timestamp{Epoch: 1, HLC: c.node(0).clock.Next(0), Node: "n0"}
						all := Range{Lo: math.MinInt64, Hi: math.MaxInt64}
						for i := range c.ids {
							for _, s := range c.node(i).s.all {
								s.mu.Lock()
								s.barriers.add(all, at)
								if applied {
									s.redundant = addBound(s.redundant, all, at)
								}
								s.mu.Unlock()
							}
						}
						return true
					}
				}
				c.start(0)
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				start := time.Now()
				_, err := c.node(0).Coordinate(ctx, &Txn{Kind: Write, Keys: []Key{key}, Update: []byte(`{}`)})
				require.NoError(t, err)
				require.Equal(t, 2, passed)
				require.Less(t, time.Since(start), settleAfter)
			})
		}
	}
}

// TestRefusedClockBehind: the clock of a coordinator is behind a sync point that
// the replicas have, itself one of them or not: the refusal tells it, rather
// than each attempt being refused until time has caught up.
func TestRefusedClockBehind(t *testing.T) {
	for _, replica := range []bool{false, true} {
		t.Run(fmt.Sprintf("replica=%t", replica), func(t *testing.T) {
			c := newSimCluster(t, 4, 3, 1)
			var coord *Node
			for i, id := range c.ids {
				n := c.node(i)
				of := contains(c.replicas(c.keys[0]), id)
				if of == replica {
					coord = n
				}
				if !of {
					continue
				}
				for _, s := range n.s.all {
					s.mu.Lock()
					s.barriers.add(Range{Lo: math.MinInt64, Hi: math.MaxInt64}, Timestamp{Epoch: 1, HLC: time.Now().Add(time.Minute).UnixMicro(), Node: id})
					s.mu.Unlock()
				}
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_, err := coord.Coordinate(ctx, &Txn{Kind: Write, Keys: c.keys, Update: []byte(`{}`)})
			require.NoError(t, err)
		})
	}
}

// TestRefusedByStores: several stores of a node refuse a transaction, each by a
// sync point of its own: the node's refusal has the last of these.
func TestRefusedByStores(t *testing.T) {
	c := newSimCluster(t, 1, 1, 1)
	n := c.node(0)
	require.Greater(t, len(n.s.all), 1)
	id := n.newTxnID(Write)
	var last int64
	for i, s := range n.s.all {
		// (The first and the last store's are not the highest.)
		at := id.HLC + 60e6*int64(1+min(i, len(n.s.all)-1-i))
		last = max(last, at)
		s.mu.Lock()
		s.barriers.add(Range{Lo: math.MinInt64, Hi: math.MaxInt64}, Timestamp{Epoch: 1, HLC: at, Node: "n0"})
		s.mu.Unlock()
	}
	var keys []Key
	for i := range int64(64) {
		keys = append(keys, Key{Token: math.MinInt64 + i<<58, ID: fmt.Sprint(i)})
	}
	require.Len(t, n.s.forKeys(id, keys, id.Epoch), len(n.s.all))
	r, err := n.s.preAccept(&preAcceptReq{ID: id, Txn: &Txn{Kind: Write, Keys: keys, Update: []byte(`{}`)}})
	require.NoError(t, err)
	require.Equal(t, stale, r.Outcome)
	require.True(t, r.Refused)
	require.Equal(t, last, r.ExecuteAt.HLC)
}

// TestRefusedThenForgotten: one replica refuses a transaction, so its
// coordinator recovers it, which invalidates it. The sync point that it was
// refused for has then applied everywhere, and the replicas have forgotten the
// transaction before the coordinator could ask them what became of it: it is
// made again, as the recovery knew. (That ended in a timeout, at once.)
func TestRefusedThenForgotten(t *testing.T) {
	c := newSimCluster(t, 3, 3, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	all, key := Range{Lo: math.MinInt64, Hi: math.MaxInt64}, c.keys[:1]
	for range 20 {
		at := Timestamp{Epoch: 1, HLC: time.Now().Add(20 * time.Millisecond).UnixMicro(), Node: "n2"}
		for _, s := range c.node(2).s.all {
			s.mu.Lock()
			s.barriers.add(all, at)
			s.mu.Unlock()
		}
		forget := sync.OnceFunc(func() {
			for i := range c.ids {
				for _, s := range c.node(i).s.all {
					s.mu.Lock()
					s.barriers.add(all, at)
					s.redundant = addBound(s.redundant, all, at)
					s.forgetLocked() // invalidates it, if that is not known here yet
					s.forgetLocked()
					s.mu.Unlock()
				}
			}
		})
		c.net.mu.Lock()
		c.net.observe = func(_, _ NodeID, payload []byte) {
			var env envelope
			var r commitReq
			if json.Unmarshal(payload, &env) == nil && env.T == mCommit && json.Unmarshal(env.B, &r) == nil && r.Invalidate {
				go forget()
			}
		}
		c.net.mu.Unlock()
		_, err := c.node(0).Coordinate(ctx, &Txn{Kind: Write, Keys: key, Update: []byte(`{}`)})
		require.NoError(t, err)
	}
	require.Positive(t, c.node(0).metrics.stale.Load())
}
