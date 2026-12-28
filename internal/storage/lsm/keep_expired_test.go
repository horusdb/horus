// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

package lsm

import (
	"sync/atomic"
	"testing"

	"github.com/cockroachdb/pebble/vfs"
	"github.com/horusdb/horus/internal/storage/row"
	"github.com/stretchr/testify/require"
)

// TestKeepExpired: compactions leave the cells that expire from a time on as
// they are, and drop the others.
func TestKeepExpired(t *testing.T) {
	var clock, keep atomic.Int64
	clock.Store(1000)
	keep.Store(200)
	e, tbl := purgeEngine(t, vfs.NewMem(), &clock, TableOptions{GCGraceSeconds: -1, ExpiredCheckInterval: -1, KeepExpired: keep.Load})
	defer e.Close()
	expiring := func(at int64) row.Cell {
		return row.Cell{Column: 1, Timestamp: 1, TTL: 10, LocalDeletionTime: at, Value: []byte("v")}
	}
	putCell(t, e, "a", expiring(199))
	putCell(t, e, "b", expiring(200))
	putCell(t, e, "c", expiring(900))
	require.NoError(t, e.Flush())
	require.NoError(t, tbl.Compact())
	require.Equal(t, []string{"b", "c"}, rawRows(t, tbl))
	v, err := tbl.Get([]byte("b"))
	require.NoError(t, err)
	r, err := row.Decode(v)
	require.NoError(t, err)
	require.Equal(t, "v", string(r.Cells[0].Value))
	// Neither are whole sstables dropped.
	e.mu.Lock()
	require.Empty(t, tbl.fullyExpiredLocked(1000))
	keep.Store(901)
	require.Len(t, tbl.fullyExpiredLocked(1000), 1)
	e.mu.Unlock()
	require.NoError(t, tbl.Compact())
	require.Empty(t, rawRows(t, tbl))
}
