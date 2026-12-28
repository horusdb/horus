// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

package accord

import (
	"context"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// lateStore checks, at each write, that it is not below a watermark reached
// on its key's range before.
type lateStore struct {
	*listStore
	mu   sync.Mutex
	low  map[Range]Timestamp
	late []string
}

func (s *lateStore) Apply(k Key, at Timestamp, txn *Txn, w []byte) error {
	if err := s.listStore.Apply(k, at, txn, w); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for r, low := range s.low {
		if r.contains(k) && at.Less(low) {
			s.late = append(s.late, keyString(k)+" "+at.String()+" below "+low.String())
		}
	}
	return nil
}

// TestWatermark: once a node has reached a watermark, no write below it
// applies there any more, with messages lost and nodes crashing, and
// restarting from their journals.
func TestWatermark(t *testing.T) {
	c := newSimCluster(t, 3, 3, 6)
	stores := map[NodeID]*lateStore{}
	c.data = map[NodeID]DataStore{}
	for i, id := range c.ids {
		stores[id] = &lateStore{listStore: c.stores[id], low: map[Range]Timestamp{}}
		c.data[id] = stores[id]
		c.crash(i)
		c.start(i)
	}
	c.setRanges(true, 50*time.Millisecond)
	c.net.drop = 0.01
	ranges := []Range{{Lo: 0, Hi: 2}, {Lo: 3, Hi: 5}}
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	reached := map[NodeID]int{}
	var mu sync.Mutex
	for i, id := range c.ids {
		if i == 2 {
			continue // crashes
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			n, st := c.node(i), stores[id]
			since := make([]Timestamp, len(ranges))
			for ctx.Err() == nil {
				at := n.Timestamp()
				time.Sleep(2 * time.Millisecond)
				wctx, done := context.WithTimeout(ctx, 2*time.Second)
				_, wait, err := n.Watermark(wctx, at, ranges, since)
				for r := range ranges {
					if err == nil && wait(wctx, r) == nil {
						st.mu.Lock()
						st.low[ranges[r]] = at
						st.mu.Unlock()
						since[r] = at
						mu.Lock()
						reached[id]++
						mu.Unlock()
					}
				}
				done()
			}
		}()
	}
	c.run(6, 300, func(step int) {
		// Two short restarts, then up for longer than RecoverAfter: a replica
		// asks for what it missed after that long, and would otherwise only
		// fall behind.
		switch step % 40 {
		case 3, 11:
			c.crash(2)
		case 6, 14:
			c.start(2)
			c.net.mu.Lock()
			n := c.net.nodes[c.ids[2]]
			c.net.mu.Unlock()
			n.SetTopology(&Topology{Epoch: 1, Replicas: c.replicas, Nodes: c.ids, RangeReplicas: c.node(0).topos[1].RangeReplicas})
		}
	})
	time.Sleep(300 * time.Millisecond)
	cancel()
	wg.Wait()
	for id, st := range stores {
		st.mu.Lock()
		require.Empty(t, st.late, id)
		st.mu.Unlock()
	}
	for i := range 2 {
		require.Greater(t, reached[c.ids[i]], 4, "watermarks reached at %s", c.ids[i])
	}
}

// TestWatermarkBarrierSurvives: a replica that restarts still refuses the
// transactions a watermark it answered passed over.
func TestWatermarkBarrierSurvives(t *testing.T) {
	c := newSimCluster(t, 3, 3, 1)
	c.setRanges(false, 0)
	n := c.node(0)
	old := n.newTxnID(Write)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	all := Range{Lo: math.MinInt64, Hi: math.MaxInt64}
	_, wait, err := n.Watermark(ctx, n.Timestamp(), []Range{all}, make([]Timestamp, 1))
	require.NoError(t, err)
	require.NoError(t, wait(ctx, 0))
	// (A quorum answered: the third may not have it yet.)
	require.Eventually(t, func() bool {
		for _, s := range c.node(1).s.all {
			s.mu.Lock()
			rec := s.watermarkRec
			s.mu.Unlock()
			if rec == nil {
				return false
			}
		}
		return true
	}, 5*time.Second, time.Millisecond)
	c.crash(1)
	c.start(1)
	var rep preAcceptReply
	require.NoError(t, n.send(ctx, c.ids[1], mPreAccept, &preAcceptReq{ID: old, Txn: appendTxn(t, c.keys[0], 1)}, &rep))
	require.False(t, rep.Outcome == ok && rep.FastVote && !old.Timestamp.Less(rep.ExecuteAt), "%+v", rep)
}
