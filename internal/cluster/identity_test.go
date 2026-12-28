// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

package cluster

import (
	"context"
	"encoding/binary"
	"io"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestIdentityCheck checks which peers a node talks to.
func TestIdentityCheck(t *testing.T) {
	for _, c := range []struct {
		what               string
		own, peerName, his string
		seed               bool
		ok                 bool
		after              string
	}{
		{what: "same cluster", own: "x", peerName: "c", his: "x", ok: true, after: "x"},
		{what: "another id", own: "x", peerName: "c", his: "y", after: "x"},
		{what: "another id, a seed", own: "x", peerName: "c", his: "y", seed: true, after: "x"},
		{what: "another name", own: "x", peerName: "d", his: "x", after: "x"},
		{what: "a new peer", own: "x", peerName: "c", ok: true, after: "x"},
		{what: "a new peer of another name", own: "x", peerName: "d", after: "x"},
		{what: "both new", peerName: "c", ok: true},
		{what: "new, a seed in a cluster", peerName: "c", his: "x", seed: true, ok: true, after: "x"},
		{what: "new, another node in a cluster", peerName: "c", his: "x"},
	} {
		var seeds []string
		if c.seed {
			seeds = []string{"peer"}
		}
		i := NewIdentity("c", c.own, seeds)
		err := i.check("peer", c.peerName, c.his)
		if c.ok {
			require.NoError(t, err, c.what)
		} else {
			require.ErrorIs(t, err, ErrOtherCluster, c.what)
		}
		require.Equal(t, c.after, i.ID(), c.what)
	}
}

// TestIdentitySeedNames checks that a new node knows its seeds, given by name,
// by the IP they connect from.
func TestIdentitySeedNames(t *testing.T) {
	for _, c := range []struct {
		seed, peer string
		ok         bool
	}{
		{"localhost:7000", "127.0.0.1:7000", true},
		{"127.0.0.1:7000", "localhost:7000", true},
		{"localhost:7000", "localhost:7000", true},
		{"localhost:7000", "127.0.0.1:7001", false},
		{"localhost:7000", "10.1.2.3:7000", false},
		{"nowhere.invalid:7000", "127.0.0.1:7000", false},
	} {
		i := NewIdentity("c", "", []string{c.seed})
		err := i.check(c.peer, "c", "x")
		if c.ok {
			require.NoError(t, err, c)
			require.Equal(t, "x", i.ID())
		} else {
			require.ErrorIs(t, err, ErrOtherCluster, c)
			require.Empty(t, i.ID())
		}
	}
}

// TestOtherClusterRefused checks that no request passes between nodes of two
// clusters, whichever side refuses, nor a stream.
func TestOtherClusterRefused(t *testing.T) {
	node := func(name, id string, seeds ...string) *Messaging {
		m, err := NewMessaging("127.0.0.1:0")
		require.NoError(t, err)
		m.SetIdentity(NewIdentity(name, id, seeds))
		m.Handle(VerbPing, func(context.Context, string, []byte) ([]byte, error) { return []byte("pong"), nil })
		m.HandleStream(func(_ string, c net.Conn, _ io.Reader) { _, _ = c.Write([]byte("s")) })
		m.Start()
		t.Cleanup(func() { m.Close() })
		return m
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	a, a2, b, named := node("c", "A"), node("c", "A"), node("c", "B"), node("d", "A")
	out, err := a.Request(ctx, a2.Addr(), VerbPing, nil)
	require.NoError(t, err)
	require.Equal(t, "pong", string(out))
	sc, err := a.OpenStream(ctx, a2.Addr())
	require.NoError(t, err)
	got, err := io.ReadAll(sc)
	require.NoError(t, err)
	require.Equal(t, "s", string(got))
	sc.Close()
	for _, other := range []*Messaging{b, named} {
		_, err = a.Request(ctx, other.Addr(), VerbPing, nil)
		require.ErrorIs(t, err, ErrOtherCluster)
		_, err = other.Request(ctx, a.Addr(), VerbPing, nil)
		require.ErrorIs(t, err, ErrOtherCluster)
		_, err = a.OpenStream(ctx, other.Addr())
		require.ErrorIs(t, err, ErrOtherCluster)
	}
	// A new node takes its seed's cluster; before that, a node of a cluster
	// which finds it at an address it knows is refused by it.
	fresh := node("c", "", a.Addr())
	_, err = b.Request(ctx, fresh.Addr(), VerbPing, nil)
	require.ErrorIs(t, err, ErrOtherCluster)
	require.Empty(t, fresh.identity.ID())
	_, err = fresh.Request(ctx, a.Addr(), VerbPing, nil)
	require.NoError(t, err)
	require.Equal(t, "A", fresh.identity.ID())
	_, err = a2.Request(ctx, fresh.Addr(), VerbPing, nil)
	require.NoError(t, err)
	_, err = b.Request(ctx, fresh.Addr(), VerbPing, nil)
	require.ErrorIs(t, err, ErrOtherCluster)
}

// TestHandshakePreviousVersion checks that nodes of the version before the
// identities are still talked to, both ways: a rolling upgrade.
func TestHandshakePreviousVersion(t *testing.T) {
	m, err := NewMessaging("127.0.0.1:0")
	require.NoError(t, err)
	m.SetIdentity(NewIdentity("c", "A", nil))
	m.Handle(VerbPing, func(context.Context, string, []byte) ([]byte, error) { return []byte("pong"), nil })
	m.Start()
	defer m.Close()

	// It connects to us.
	c, err := net.Dial("tcp", m.Addr())
	require.NoError(t, err)
	defer c.Close()
	require.NoError(t, c.SetDeadline(time.Now().Add(10*time.Second)))
	hello := append(handshakeMagic[:], 0, 5, 0, 5, classUrgent)
	hello = binary.BigEndian.AppendUint16(hello, 3)
	_, err = c.Write(append(hello, "old"...))
	require.NoError(t, err)
	var reply [7]byte
	_, err = io.ReadFull(c, reply[:])
	require.NoError(t, err)
	require.EqualValues(t, 1, reply[6], "accepted")
	require.NoError(t, writeFrame(c, kindRequest, VerbPing, 1, 0, nil))
	f, err := readFrame(c)
	require.NoError(t, err)
	require.Equal(t, "pong", string(f.payload))

	// We connect to it.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer ln.Close()
	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		if _, _, _, _, err := readHello(c); err != nil {
			return
		}
		_, _ = c.Write(append(handshakeMagic[:], 0, 5, 1))
		if f, err := readFrame(c); err == nil {
			_ = writeFrame(c, kindResponse, f.verb, f.id, 0, []byte("old pong"))
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	out, err := m.Request(ctx, ln.Addr().String(), VerbPing, nil)
	require.NoError(t, err)
	require.Equal(t, "old pong", string(out))
}
