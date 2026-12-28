// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

package accord

// Reapply applies again the writes of the transactions this node has
// applied and still keeps, before it takes part in the cluster again
// (Cassandra replays its Accord journal). The data store may have lost the
// last of them in a crash: it does not sync each write, while the journal,
// which says they applied, does. Without them, this replica alone would
// lack them, for good: the others count it among those that applied them,
// and transactions read from any one replica. Those not known durable here
// are kept (Syncer), so what is lost is among them. Applying a write twice
// is harmless.
func (n *Node) Reapply() {
	for _, s := range n.s.all {
		s.mu.Lock()
		var ids []TxnID
		for id, c := range s.cmds {
			if c.Status == Applied && id.Kind == Write {
				ids = append(ids, id)
			}
		}
		s.mu.Unlock()
		for _, id := range ids {
			s.mu.Lock()
			c := s.cmds[id]
			if c == nil || c.Status != Applied {
				s.mu.Unlock()
				continue
			}
			s.reloadLocked(c)
			txn, at, keys, writes := c.Txn, c.writeAt(), s.mine(n.owned(c.Keys, 0)), c.Writes
			s.shrinkLocked()
			s.mu.Unlock()
			for _, k := range keys {
				if w, ok := writes[keyString(k)]; ok {
					// (Fails for a table dropped since.)
					_ = n.cfg.Data.Apply(k, at, txn, w)
				}
			}
		}
	}
}
