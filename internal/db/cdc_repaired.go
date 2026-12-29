// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

package db

import (
	"cmp"
	"encoding/json"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/horusdb/horus/internal/storage/lsm"
)

// The repairs of tables with cdc = true tell from where a stream goes on when it
// leaves a replica for another (cdcStream.pickLocal). A repair gives every
// replica what any of them had when it began, and that is recorded there. So a
// stream that has read a replica past the end of a repair has all that the
// others had got before its start, and needs only what they got since.

// repairedFileName holds the repairs this node took part in.
const repairedFileName = "cdc-repairs.json"

// cdcClockSkew is by how much the clocks of nodes may differ.
const cdcClockSkew = time.Minute

// repairedRange is a repair of a part of a table, with all its replicas. Start
// and End are microseconds since 1970.
type repairedRange struct {
	Table      uint64
	Range      lsm.TokenRange
	Start, End int64
}

type cdcRepairs struct {
	mu   sync.Mutex
	list []repairedRange
}

// loadCDCRepairs reads the repairs at startup.
func (p *proxy) loadCDCRepairs() error {
	b, err := p.d.readFile(repairedFileName)
	if err != nil || b == nil {
		return err
	}
	p.repairs.mu.Lock()
	defer p.repairs.mu.Unlock()
	if err := json.Unmarshal(b, &p.repairs.list); err != nil {
		return fmt.Errorf("db: reading %s: %w", repairedFileName, err)
	}
	return nil
}

// addCDCRepairs records repairs, and forgets those that began before the changes
// there are.
func (p *proxy) addCDCRepairs(add []repairedRange) error {
	p.repairs.mu.Lock()
	defer p.repairs.mu.Unlock()
	sc, now := p.d.schema.Load(), p.d.opts.Now()
	list := slices.DeleteFunc(append(slices.Clone(p.repairs.list), add...), func(r repairedRange) bool {
		t := sc.byStorage[lsm.TableID(r.Table)]
		return t == nil || !t.unordered() || r.Start < now.Add(-time.Duration(t.CDCRetention)*time.Second).UnixMicro()
	})
	b, err := json.Marshal(list)
	if err != nil {
		return err
	}
	if err := p.d.writeFileAtomic(repairedFileName, b); err != nil {
		return err
	}
	p.repairs.list = list
	return nil
}

// cdcRepairedSince returns since when the changes this node has of a range are
// needed by a stream that has read another replica up to a time: the start of
// the last repair that ended before it, 0 if a part of the range had none.
func (p *proxy) cdcRepairedSince(table uint64, r lsm.TokenRange, at int64) int64 {
	skew := p.opts.CDCClockSkew.Microseconds()
	p.repairs.mu.Lock()
	list := slices.DeleteFunc(slices.Clone(p.repairs.list), func(x repairedRange) bool { return x.Table != table || x.End+skew > at })
	p.repairs.mu.Unlock()
	slices.SortFunc(list, func(a, b repairedRange) int { return cmp.Compare(b.Start, a.Start) })
	left := []lsm.TokenRange{r}
	for _, x := range list {
		var rest []lsm.TokenRange
		for _, l := range left {
			if x.Range.Last < l.First || x.Range.First > l.Last {
				rest = append(rest, l)
				continue
			}
			if l.First < x.Range.First {
				rest = append(rest, lsm.TokenRange{First: l.First, Last: x.Range.First - 1})
			}
			if l.Last > x.Range.Last {
				rest = append(rest, lsm.TokenRange{First: x.Range.Last + 1, Last: l.Last})
			}
		}
		if left = rest; len(left) == 0 {
			return x.Start - skew
		}
	}
	return 0
}

// tellRepaired tells the replicas of ranges that these were repaired. One that
// does not hear of it has streams go back further than they need to.
func (p *proxy) tellRepaired(by map[string][]repairedRange, start time.Time) {
	end := p.d.opts.Now().UnixMicro()
	for addr, ranges := range by {
		for i := range ranges {
			ranges[i].Start, ranges[i].End = start.UnixMicro(), end
		}
		_, _ = p.repairStep(addr, treeRequest{Op: "repaired", Repaired: ranges})
	}
}
