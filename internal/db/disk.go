// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

package db

import (
	"log"
	"slices"
	"sync/atomic"
	"time"

	"github.com/cockroachdb/pebble/vfs"

	"github.com/horusdb/horus/internal/cluster"
	"github.com/horusdb/horus/internal/storage/lsm"
)

// Protection against a full disk, on which a node could not even compact or
// delete (Options.MinFreeDisk):
//
//   - with less free than that, the node deletes the oldest commit log
//     segments kept for change data capture, before their retention is over.
//     Streams that need them read another replica, or end if none has them
//     (cdcDropped);
//   - with less than half of it, new writes are refused, by every
//     coordinator, to the partitions the node has a replica of (as with
//     Cassandra's data_disk_usage guardrail): the node gossips that its disk
//     is full. A replica cannot refuse them itself: one that lacks a
//     transaction which others committed is wrong. Reads go on, and so do
//     DELETE, TRUNCATE and DROP, which make room.
const (
	diskInterval = 2 * time.Second
	// maxMinFreeDisk bounds the space kept free: a share of a large disk is
	// more than is ever needed.
	maxMinFreeDisk = 100 << 30
	// cdcMinKept is how long changes are kept even on a full disk: streams
	// that follow lag less.
	cdcMinKept = 5 * time.Minute
)

// disk is what a node knows of its disk, and of the others'.
type disk struct {
	// usage is nil if not known.
	usage atomic.Pointer[vfs.DiskUsage]
	full  atomic.Bool
	// fullNodes are the nodes that are up and have a full disk, by address;
	// nil if there are none.
	fullNodes atomic.Pointer[map[string]bool]
	// cdcDropped counts the bytes of CDC segments deleted to make room.
	cdcDropped atomic.Int64
}

// minFree is how many bytes of the disk are to be free.
func (d *DB) minFree(u *vfs.DiskUsage) uint64 {
	return min(uint64(float64(u.TotalBytes)*d.opts.MinFreeDisk/100), maxMinFreeDisk)
}

// lookAtDisk reads how much of the disk is free, and reports whether that is
// too little.
func (d *DB) lookAtDisk() bool {
	if d.opts.MinFreeDisk <= 0 {
		return false
	}
	u, err := d.fs.GetDiskUsage(d.dir)
	if err != nil || u.TotalBytes == 0 {
		return false // not known: as without protection
	}
	d.disk.usage.Store(&u)
	return u.AvailBytes < d.minFree(&u)
}

// isDiskFull reports whether new writes are to be refused, as of the last
// look. It takes a little more room to accept them again.
func (d *DB) isDiskFull() bool {
	u := d.disk.usage.Load()
	if u == nil {
		return false
	}
	limit := d.minFree(u) / 2
	if d.disk.full.Load() {
		limit += limit / 5
	}
	return u.AvailBytes < limit
}

// checkDisk looks at the disk, makes room on it if there is too little, and
// tells the others if it is full, or is not any more.
func (d *DB) checkDisk() {
	if d.lookAtDisk() && d.proxy != nil {
		before := d.opts.Now().Add(-cdcMinKept).UnixMicro()
		freed, err := d.engine.DropOldestLogs(d.lookAtDisk, func(_ lsm.TableID, last []byte) bool {
			hlc, err := cdcPositionHLC(last)
			return err != nil || hlc < before
		})
		if freed > 0 {
			d.disk.cdcDropped.Add(freed)
			log.Printf("little room on the disk: deleted %d MiB of changes kept for change streams before their time (cdc_raw)", freed>>20)
		}
		if err != nil {
			log.Printf("little room on the disk, and deleting changes kept for change streams failed: %v", err)
		}
	}
	full := d.isDiskFull()
	if full == d.disk.full.Load() {
		return
	}
	u := d.disk.usage.Load()
	if full {
		log.Printf("the disk is nearly full (%d of %d MiB free): refusing new writes (-min-free-disk)", u.AvailBytes>>20, u.TotalBytes>>20)
	} else {
		log.Printf("the disk has room again (%d of %d MiB free): accepting writes", u.AvailBytes>>20, u.TotalBytes>>20)
	}
	d.disk.full.Store(full)
	if p := d.proxy; p != nil {
		p.g.Update(func(s *cluster.EndpointState) { s.DiskFull = full })
		p.findFullNodes()
	}
}

// watchDisk checks the disk until stop is closed.
func (d *DB) watchDisk(stop <-chan struct{}) {
	t := time.NewTicker(diskInterval)
	defer t.Stop()
	for {
		d.checkDisk()
		select {
		case <-t.C:
		case <-stop:
			return
		}
	}
}

// findFullNodes takes from gossip which nodes have a full disk.
func (p *proxy) findFullNodes() {
	p.fullMu.Lock()
	defer p.fullMu.Unlock()
	var full map[string]bool
	for _, s := range p.g.States() {
		if s.DiskFull && (s.Addr == p.self || p.g.IsAlive(s.Addr)) {
			if full == nil {
				full = map[string]bool{}
			}
			full[s.Addr] = true
		}
	}
	if full == nil {
		p.d.disk.fullNodes.Store(nil)
		return
	}
	p.d.disk.fullNodes.Store(&full)
}

func errDiskFull(where string) error {
	return invalidf("The disk of %s is nearly full: only DELETE, TRUNCATE and DROP are accepted until it has more room (-min-free-disk)", where)
}

// checkRoom refuses a write to a partition of which a replica's disk is
// full.
func (d *DB) checkRoom(storage lsm.TableID, token int64) error {
	p := d.proxy
	if p == nil {
		if d.disk.full.Load() {
			return errDiskFull("this node")
		}
		return nil
	}
	full := d.disk.fullNodes.Load()
	if full == nil {
		return nil
	}
	// (Also those the range is moving to or from, which get its writes.)
	k := &Keyspace{Replication: d.schema.Load().replicationOf(storage)}
	reps := p.ring.Load().Replicas(k.Replication, token)
	for _, n := range append(slices.Clip(reps), p.pendingReplicas(k, token, reps)...) {
		if (*full)[n.Addr] {
			return errDiskFull("node " + n.Addr)
		}
	}
	return nil
}

// checkRoomFor refuses a statement that writes (deletes do not count) to a
// partition of which a replica's disk is full.
func (m *modification) checkRoomFor(e *execCtx) error {
	if m.kind == deleteKind || !e.d.disk.full.Load() && e.d.disk.fullNodes.Load() == nil {
		return nil
	}
	keys, err := stmtPartitions(e, m.t, m.where)
	if err != nil {
		return err
	}
	for _, k := range keys {
		if err := e.d.checkRoom(m.t.Storage, k.Token); err != nil {
			return err
		}
	}
	return nil
}
