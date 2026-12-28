// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

package db

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/horusdb/horus/internal/cluster"
)

// TestAddressOfOtherCluster checks that two clusters stay apart when a node of
// one gets the address of a dead node of the other (as pods' IPs do), and that
// the dead node can be replaced.
func TestAddressOfOtherCluster(t *testing.T) {
	a := newTestCluster(t, 3)
	a.ok(0, one, "CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}")
	a.ok(0, one, "CREATE TABLE ks.t (p int PRIMARY KEY, v int)")
	id := a.nodes[0].identity.ID()
	require.NotEmpty(t, id)
	for _, d := range a.nodes {
		require.Equal(t, id, d.identity.ID())
	}
	b := newTestCluster(t, 1)
	require.NotEqual(t, id, b.nodes[0].identity.ID())

	// A new node of b starts at the address of a's dead node, which the
	// others of a keep trying.
	a.stop(2)
	i := b.add()
	b.addrs[i] = a.addrs[2]
	b.start(i)
	b.waitConverged()
	require.Equal(t, b.nodes[0].identity.ID(), b.nodes[i].identity.ID())
	require.Eventually(t, func() bool {
		return !a.nodes[0].proxy.g.IsAlive(a.addrs[2]) && !a.nodes[1].proxy.g.IsAlive(a.addrs[2])
	}, 20*time.Second, 20*time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := a.nodes[0].proxy.m.Request(ctx, a.addrs[2], cluster.VerbMetadataFetch, nil)
	require.ErrorIs(t, err, cluster.ErrOtherCluster)
	_, err = b.nodes[i].proxy.m.Request(ctx, a.addrs[0], cluster.VerbMetadataFetch, nil)
	require.ErrorIs(t, err, cluster.ErrOtherCluster)
	require.Len(t, a.nodes[0].schema.Load().Nodes, 3)
	require.Len(t, b.nodes[0].schema.Load().Nodes, 2)
	require.Nil(t, b.nodes[i].schema.Load().Keyspaces["ks"])
	for k := range 20 {
		a.ok(k%2, quorum, "INSERT INTO ks.t (p, v) VALUES (?, ?)", k, k)
		a.ok(k%2, quorum, "SELECT v FROM ks.t WHERE p = ?", k)
	}

	// The node at its address is not the dead one, alive.
	a.startReplacing(a.add(), a.addrs[2])
	require.Equal(t, id, a.nodes[3].identity.ID())

	// The id is kept through a restart.
	a.stop(1)
	a.start(1)
	require.Equal(t, id, a.nodes[1].local.ClusterID)
}

// TestClusterIDOlderNode checks that a node which joined before clusters had
// ids finds its cluster's when it starts.
func TestClusterIDOlderNode(t *testing.T) {
	c := newTestCluster(t, 3)
	id := c.nodes[0].identity.ID()
	d := c.nodes[1]
	d.ddlMu.Lock()
	d.local.ClusterID = ""
	err := d.saveSchema(d.schema.Load())
	d.ddlMu.Unlock()
	require.NoError(t, err)
	c.stop(1)
	c.start(1)
	c.waitConverged()
	require.Equal(t, id, c.nodes[1].identity.ID())
	require.Equal(t, id, c.nodes[1].local.ClusterID)
}
