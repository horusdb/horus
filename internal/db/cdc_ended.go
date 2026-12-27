package db

import (
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/horusdb/horus/internal/accord"
	"github.com/horusdb/horus/internal/cluster"
	"github.com/horusdb/horus/internal/storage/lsm"
)

// Ended CDC logs. When a table is truncated or dropped, or captures its
// changes no more, its rows may go at once, but the changes made before are
// still to be read, as those before a TRUNCATE are in a binlog. Its CDC log
// ends: the metadata keeps the log's id with what reading it takes (the
// table's last definition, and where its replicas are), and streams read it
// to its end, then say what happened, and go on with the table's next log.
//
// The end is an epoch, that of the change. No transaction that executes in
// it or later records changes in the log (cdcSuperseded), so that a
// watermark of that epoch, like any, tells that all of the log is there. Accord
// still knows the table's ranges until the log is forgotten, for these
// watermarks, and to finish the last transactions.

// cdcStart is where a CDC log starts.
type cdcStart struct {
	// Epoch is that of the change that started it, and At when it was made
	// (microseconds since 1970).
	Epoch, At int64
	// Whole: the table had no rows then, so that the log's changes are all
	// there is of it.
	Whole bool `json:",omitempty"`
}

// position is below every change of the log.
func (c cdcStart) position() []byte {
	return cdcPosition(accord.Timestamp{Epoch: c.Epoch - 1, HLC: c.At})
}

// cdcStart is the start of a log that the change being planned starts.
func (s *Schema) cdcStart(now time.Time, whole bool) cdcStart {
	return cdcStart{Epoch: s.Epoch + 1, At: now.UnixMicro(), Whole: whole}
}

// Why a log ended.
const (
	logTruncated = "truncated"
	logDropped   = "dropped"
	logStopped   = "stopped" // cdc = false
)

// endedLog is a CDC log that ended.
type endedLog struct {
	// t is the table as it was last, and repl its keyspace's replication.
	t    *Table
	repl map[string]string
	why  string
	// end is the epoch of the change that ended it, and at when that was
	// (microseconds since 1970).
	end, at int64
	types   []UserType
}

// endedLogJSON is the persisted form of an ended log.
type endedLogJSON struct {
	Name        string // the log's id
	Table       json.RawMessage
	Replication map[string]string
	UserTypes   []UserType `json:",omitempty"`
	Why         string
	End, At     int64
}

func (l *endedLog) name() string { return strconv.FormatUint(uint64(l.t.CDCLog), 10) }

func (l *endedLog) encode() *endedLogJSON {
	b, _ := marshalTable(l.t)
	return &endedLogJSON{Name: l.name(), Table: b, Replication: l.repl, UserTypes: l.types, Why: l.why, End: l.end, At: l.at}
}

func (j *endedLogJSON) decode() (*endedLog, error) {
	var head struct{ Keyspace string }
	if err := json.Unmarshal(j.Table, &head); err != nil {
		return nil, err
	}
	k := &Keyspace{Name: head.Keyspace, UserTypes: j.UserTypes}
	if err := k.buildTypes(); err != nil {
		return nil, err
	}
	t, err := unmarshalTable(j.Table, k.resolve)
	if err != nil {
		return nil, err
	}
	return &endedLog{t: t, repl: j.Replication, types: j.UserTypes, why: j.Why, end: j.End, at: j.At}, nil
}

// endPosition is above every change of the log.
func (l *endedLog) endPosition() []byte { return cdcPosition(accord.Timestamp{Epoch: l.end}) }

// maxEndedLogs is how many ended logs of a table are kept: a table truncated
// over and over would fill the metadata with them. The oldest are forgotten,
// which ends the streams that are still in them with an error.
const maxEndedLogs = 64

// endLog ends a table's CDC log, if it has one, with the change being
// planned.
func (s *Schema) endLog(t *Table, why string, now time.Time) {
	if t.CDCLog == 0 {
		return
	}
	k := s.Keyspaces[t.Keyspace]
	s.EndedLogs[t.CDCLog] = &endedLog{t: t, repl: k.Replication, types: k.UserTypes, why: why, end: s.Epoch + 1, at: now.UnixMicro()}
	var same []*endedLog
	for _, l := range s.EndedLogs {
		if l.t.Keyspace == t.Keyspace && l.t.Name == t.Name {
			same = append(same, l)
		}
	}
	slices.SortFunc(same, func(a, b *endedLog) int { return cmpInt(a.end, b.end) })
	for _, l := range same[:max(0, len(same)-maxEndedLogs)] {
		delete(s.EndedLogs, l.t.CDCLog)
	}
}

// dropEndedLogs forgets, along with the change being planned, the logs whose
// changes are all too old to be read.
func (s *Schema) dropEndedLogs(now time.Time) {
	for id, l := range s.EndedLogs {
		if l.at < now.Add(-time.Duration(l.t.CDCRetention+cdcSlack)*time.Second).UnixMicro() {
			delete(s.EndedLogs, id)
		}
	}
}

// forgetStoppedLogs forgets the ended logs of the tables a keyspace still
// has: its replication changes, and their new replicas would not have them.
func (s *Schema) forgetStoppedLogs(ks string) {
	for id, l := range s.EndedLogs {
		if l.t.Keyspace == ks && l.why == logStopped {
			delete(s.EndedLogs, id)
		}
	}
}

// logAfter returns the table that was the first of that name to start a CDC
// log in the epoch or later, as it is or was last; nil if there is none.
func (s *Schema) logAfter(ks, name string, epoch int64) *Table {
	var first *Table
	for _, t := range s.byCDC {
		if t.Keyspace == ks && t.Name == name && t.CDCStart.Epoch >= epoch && (first == nil || t.CDCStart.Epoch < first.CDCStart.Epoch) {
			first = t
		}
	}
	return first
}

// replicationOf is the replication of a table by its storage, also if the
// table is no more but its ended CDC log is; nil if neither is there.
func (s *Schema) replicationOf(id lsm.TableID) map[string]string {
	if t := s.byStorage[id]; t != nil {
		if k := s.Keyspaces[t.Keyspace]; k != nil {
			return k.Replication
		}
		return nil
	}
	if l := s.endedBy[id]; l != nil {
		return l.repl
	}
	return nil
}

// placed is the replication of the user tables by storage, with those that
// are no more but whose ended CDC logs are.
func (s *Schema) placed() map[lsm.TableID]map[string]string {
	out := map[lsm.TableID]map[string]string{}
	for _, l := range s.EndedLogs {
		out[l.t.Storage] = l.repl
	}
	for _, k := range s.Keyspaces {
		if k.virtual {
			continue
		}
		for _, t := range k.Tables {
			out[t.Storage] = k.Replication
		}
	}
	return out
}

// addEnded notes the ended logs' ranges that a node leaving gives to others,
// each from the replica source chooses ("": none can).
func (m cdcMoves) addEnded(s *Schema, cur, future *cluster.Ring, leaving string, source func(reps []*cluster.Node) string) error {
	has := func(reps []*cluster.Node, host string) bool {
		return slices.ContainsFunc(reps, func(n *cluster.Node) bool { return n.HostID == host })
	}
	for _, l := range s.EndedLogs {
		for _, r := range cur.Ranges() {
			reps := cur.Replicas(l.repl, r[1])
			if !has(reps, leaving) {
				continue
			}
			for _, n := range future.Replicas(l.repl, r[1]) {
				if has(reps, n.HostID) {
					continue
				}
				src := source(reps)
				if src == "" {
					return fmt.Errorf("db: no live replica left for the changes of %s.%s in range (%d, %d]", l.t.Keyspace, l.t.Name, r[0], r[1])
				}
				m.add(l.t, src, n.Addr, r[0], r[1])
			}
		}
	}
	return nil
}

// tableName is a table's name in messages.
func tableName(ks, name string) string { return strings.Join([]string{ks, name}, ".") }
