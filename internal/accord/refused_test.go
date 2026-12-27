package accord

import (
	"context"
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
