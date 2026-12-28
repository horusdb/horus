// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

package cluster

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"net"
	"slices"
	"sync"
	"time"
)

// ErrOtherCluster is returned for a peer that belongs to another cluster.
var ErrOtherCluster = errors.New("cluster: the peer belongs to another cluster")

// Identity tells the clusters apart: nodes tell each other theirs when they
// connect, and refuse a node of another cluster. An address can change hands
// (a pod's IP is given to a pod of another cluster): without the check, the
// two clusters would mix.
//
// Cassandra's nodes compare cluster_name, and with TCM the metadata's
// identifier, in gossip messages; here it is part of the handshake, so that
// it covers every message. Both the name and the id must agree: names are
// often left at the default, and a copy of a cluster (of its disks) under
// another name has the same id.
type Identity struct {
	name string
	// seeds are the addresses this node was told to join.
	seeds []string

	mu sync.Mutex
	id string // empty until the node is in a cluster, or knows which it joins
}

// NewIdentity returns the identity of a node: its cluster's name and id
// (empty for a new node), and the seeds it was given.
func NewIdentity(name, id string, seeds []string) *Identity {
	return &Identity{name: name, id: id, seeds: slices.Clone(seeds)}
}

// ID returns the cluster's id, empty if not known yet.
func (i *Identity) ID() string {
	i.mu.Lock()
	defer i.mu.Unlock()
	return i.id
}

// SetID sets the cluster's id, once the metadata tells it.
func (i *Identity) SetID(id string) {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.id = id
}

// check reports whether a peer may be talked to, by what it says of its
// cluster.
//
// A new node has no id. The cluster it joins is its seeds': it takes the id
// of the first one it talks to, and until then refuses other nodes that have
// one. They may be a cluster's whose dead node had this node's address, and
// it would join that one instead.
func (i *Identity) check(peer, name, id string) error {
	if name != i.name {
		return fmt.Errorf("%w: %s is in cluster %q, this node in %q", ErrOtherCluster, peer, name, i.name)
	}
	// (Without the lock: it may ask the DNS.)
	seed := i.ID() == "" && id != "" && slices.ContainsFunc(i.seeds, func(s string) bool { return sameAddress(s, peer) })
	i.mu.Lock()
	defer i.mu.Unlock()
	switch {
	case id == i.id || id == "":
		return nil
	case i.id != "":
		return fmt.Errorf("%w: %s is in the cluster %q with id %s, this node in the one with id %s", ErrOtherCluster, peer, name, id, i.id)
	case !seed:
		return fmt.Errorf("%w: %s is in the cluster %q with id %s; this node has not joined one yet, and %s is not among its seeds", ErrOtherCluster, peer, name, id, peer)
	}
	i.id = id
	return nil
}

// sameAddress reports whether two host:port are the same node: seeds are
// often given by name, and a peer that connects says its address, an IP.
func sameAddress(a, b string) bool {
	if a == b {
		return true
	}
	aHost, aPort, err1 := net.SplitHostPort(a)
	bHost, bPort, err2 := net.SplitHostPort(b)
	if err1 != nil || err2 != nil || aPort != bPort {
		return false
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	ips := func(host string) []net.IP {
		if ip := net.ParseIP(host); ip != nil {
			return []net.IP{ip}
		}
		addrs, _ := net.DefaultResolver.LookupIPAddr(ctx, host)
		var out []net.IP
		for _, x := range addrs {
			out = append(out, x.IP)
		}
		return out
	}
	of := ips(bHost)
	return slices.ContainsFunc(ips(aHost), func(x net.IP) bool { return slices.ContainsFunc(of, x.Equal) })
}

// SetIdentity makes the messaging check that its peers are in this node's
// cluster. Call before Start.
func (m *Messaging) SetIdentity(i *Identity) { m.identity = i }

// writeIdentity writes the cluster's name and id, after prefix.
func (m *Messaging) writeIdentity(w io.Writer, prefix ...byte) error {
	var name, id string
	if m.identity != nil {
		name, id = m.identity.name, m.identity.ID()
	}
	b := prefix
	for _, s := range []string{name, id} {
		s = s[:min(len(s), math.MaxUint16)]
		b = binary.BigEndian.AppendUint16(b, uint16(len(s)))
		b = append(b, s...)
	}
	_, err := w.Write(b)
	return err
}

func readIdentity(r io.Reader) (name, id string, err error) {
	var out [2]string
	for i := range out {
		var n [2]byte
		if _, err := io.ReadFull(r, n[:]); err != nil {
			return "", "", err
		}
		b := make([]byte, binary.BigEndian.Uint16(n[:]))
		if _, err := io.ReadFull(r, b); err != nil {
			return "", "", err
		}
		out[i] = string(b)
	}
	return out[0], out[1], nil
}

// checkPeer checks a peer's cluster (see Identity.check).
func (m *Messaging) checkPeer(peer, name, id string) error {
	if m.identity == nil {
		return nil
	}
	return m.identity.check(peer, name, id)
}

// acceptIdentity is the listening side of the identities' exchange: the
// dialer sends its own, and gets whether it is accepted, and this node's.
func (m *Messaging) acceptIdentity(rw io.Writer, r io.Reader, from string) error {
	name, id, err := readIdentity(r)
	if err != nil {
		return err
	}
	refused := m.checkPeer(from, name, id)
	ok := byte(1)
	if refused != nil {
		ok = 0
	}
	if err := m.writeIdentity(rw, ok); err != nil {
		return err
	}
	return refused
}

// offerIdentity is the dialing side.
func (m *Messaging) offerIdentity(rw io.ReadWriter, to string) error {
	if err := m.writeIdentity(rw); err != nil {
		return err
	}
	var ok [1]byte
	if _, err := io.ReadFull(rw, ok[:]); err != nil {
		return err
	}
	name, id, err := readIdentity(rw)
	if err != nil {
		return err
	}
	if err := m.checkPeer(to, name, id); err != nil {
		return err
	}
	if ok[0] != 1 {
		return fmt.Errorf("%w: %s, in cluster %q (id %q), refused this node", ErrOtherCluster, to, name, id)
	}
	return nil
}

// refusalLog logs that a peer is of another cluster, at most once a minute
// for each: it is tried again and again while the metadata names it.
type refusalLog struct {
	mu   sync.Mutex
	last map[string]time.Time
}

func (l *refusalLog) log(peer string, err error) {
	if !errors.Is(err, ErrOtherCluster) {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	now := time.Now()
	if now.Sub(l.last[peer]) < time.Minute {
		return
	}
	if l.last == nil || len(l.last) >= 1024 {
		l.last = map[string]time.Time{}
	}
	l.last[peer] = now
	log.Printf("cluster: no connection with %s: %v", peer, err)
}
