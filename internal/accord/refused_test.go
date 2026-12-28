package accord

import (
	"context"
	"fmt"
	"math"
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
// the replicas have: the refusal tells it, rather than each attempt being
// refused until time has caught up.
func TestRefusedClockBehind(t *testing.T) {
	c := newSimCluster(t, 4, 3, 1)
	var coord *Node // no replica
	for i, id := range c.ids {
		n := c.node(i)
		if !contains(c.replicas(c.keys[0]), id) {
			coord = n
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
}
