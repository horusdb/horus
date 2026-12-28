// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

package db

import (
	"context"
	"errors"
	"fmt"
	"github.com/horusdb/horus/internal/cluster"
	"reflect"
	"slices"
	"time"

	"github.com/datastax/go-cassandra-native-protocol/message"
	"github.com/horusdb/horus/internal/storage/lsm"
)

// Cluster metadata changes (Transactional Cluster Metadata, CEP-21): every
// change to the schema, the roles or the node directory is a
// transformation planned on a copy of the current metadata. On a single
// node the result is installed directly; in a cluster it is committed as
// the next epoch through the Cluster Metadata Service, which installs it
// on every node in epoch order, as an entry holding only the change (see
// metalog.go). Installing metadata is the only place with side effects: storage is created for new tables and indexes,
// storage of dropped ones is removed, new indexes are built.

// maxLog is how many changes the metadata log keeps.
const maxLog = 256

// errNoChange stops a commit whose plan changed nothing.
var errNoChange = errors.New("db: no change")

// change plans and applies a metadata change of a kind (a TCM
// transformation's name). plan modifies next and returns the statement's
// result; changed false makes it a no-op.
func (d *DB) change(kind string, plan func(next *Schema) (message.Message, bool, error)) (message.Message, error) {
	log := func(next *Schema, id string, res message.Message) {
		detail := ""
		if sc, ok := res.(*message.SchemaChangeResult); ok {
			detail = fmt.Sprintf("%s %s %s", sc.ChangeType, sc.Target, sc.Keyspace)
			if sc.Object != "" {
				detail += "." + sc.Object
			}
		}
		if next.logDetail != "" {
			detail, next.logDetail = next.logDetail, ""
		}
		next.Log = append(next.Log, LogEntry{Epoch: next.Epoch, ID: id, Kind: kind, Detail: detail, Time: time.Now().UnixMilli()})
		if len(next.Log) > maxLog {
			next.Log = slices.Clone(next.Log[len(next.Log)-maxLog:])
		}
	}
	if d.proxy == nil {
		d.ddlMu.Lock()
		defer d.ddlMu.Unlock()
		next := d.schema.Load().clone()
		res, changed, err := plan(next)
		if err != nil || !changed {
			return res, err
		}
		next.dropEndedLogs(d.opts.Now())
		next.Epoch++
		log(next, "", res)
		next.finish()
		return res, d.installLocked(next)
	}
	var res message.Message
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	epoch, err := d.proxy.cms.Commit(ctx, func(epoch int64, id string) ([]byte, error) {
		// The change is planned on this node's metadata of the epoch,
		// shared with it but for what the plan changes (see diffSchemas).
		cur := d.schema.Load()
		if cur.Epoch != epoch {
			return nil, cluster.ErrStalePlan
		}
		next := cur.clone()
		r, changed, err := plan(next)
		if err != nil {
			return nil, err
		}
		res = r
		if !changed {
			return nil, errNoChange
		}
		next.dropEndedLogs(d.opts.Now())
		next.Epoch++
		log(next, id, r)
		return diffSchemas(cur, next)
	})
	if errors.Is(err, errNoChange) {
		return res, nil
	}
	if err != nil {
		return nil, err
	}
	d.proxy.disseminate(epoch)
	return res, nil
}

// clusterID returns the id of the cluster with this metadata: the host id of
// the first node registered in it, or "" before there is one. Nodes that left
// stay in the metadata, so that every node finds the same one, also those of
// clusters older than the id.
func clusterID(s *Schema) string {
	var first *cluster.Node
	for _, n := range s.Nodes {
		if n.Ordinal != 0 && (first == nil || n.Ordinal < first.Ordinal || n.Ordinal == first.Ordinal && n.HostID < first.HostID) {
			first = n
		}
	}
	if first == nil {
		return ""
	}
	return first.HostID
}

// joinedCluster sets the id of the cluster this node is in from the metadata
// about to be saved, if it has none yet (holding ddlMu), and reports whether
// it did. The id its seeds gave it goes first: ordinals are used again after
// a thousand nodes, and the metadata may then name another first node.
func (d *DB) joinedCluster(s *Schema) bool {
	if d.identity == nil || d.local.ClusterID != "" {
		return false
	}
	id := clusterID(s)
	if id == "" {
		return false
	}
	if known := d.identity.ID(); known != "" {
		id = known
	}
	d.local.ClusterID = id
	return true
}

// saveClusterID, at startup, gives a node its cluster's id if it joined
// before there were any.
func (d *DB) saveClusterID() error {
	d.ddlMu.Lock()
	defer d.ddlMu.Unlock()
	s := d.schema.Load()
	if !d.joinedCluster(s) {
		return nil
	}
	d.identity.SetID(d.local.ClusterID)
	return d.saveSchema(s)
}

// installLocked makes next the current metadata (holding ddlMu).
func (d *DB) installLocked(next *Schema) error {
	old := d.schema.Load()
	d.installing.Store(next)
	for id := range next.storage {
		if _, err := d.engine.Table(id); errors.Is(err, lsm.ErrUnknownTable) {
			if _, err := d.engine.CreateTable(id); err != nil {
				d.installing.Store(nil)
				return err
			}
		}
	}
	d.installing.Store(nil)
	joined := d.joinedCluster(next)
	if err := d.saveSchema(next); err != nil {
		if joined {
			d.local.ClusterID = "" // with the next change
		}
		return err
	}
	if joined {
		d.identity.SetID(d.local.ClusterID)
	}
	d.setSchema(next)
	d.notifySchemaChanges(old, next)
	d.notifyTopologyChanges(old, next)
	// Options changed by ALTER TABLE take effect now.
	for id, t := range next.byStorage {
		if ot := old.byStorage[id]; ot != nil && !reflect.DeepEqual(ot.Params, t.Params) {
			if lt, err := d.engine.Table(id); err == nil {
				lt.SetOptions(d.engineTableOptions(id))
			}
		}
	}
	var gone []lsm.TableID
	for id := range old.storage {
		if !next.storage[id] && (d.opts.Cluster == nil || next.endedBy[id] == nil) {
			gone = append(gone, id)
		}
	}
	for id := range old.endedBy { // (those freeEnded has not freed)
		if !next.storage[id] && next.endedBy[id] == nil {
			gone = append(gone, id)
		}
	}
	if err := d.dropStorage(gone...); err != nil {
		return err
	}
	if d.proxy != nil {
		d.proxy.metadataChanged(next)
	}
	return nil
}
