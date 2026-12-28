// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

package changestream

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestBackoff: the wait doubles once every node was tried, wherever the
// attempts began, and starts over when something came.
func TestBackoff(t *testing.T) {
	const ms = time.Millisecond
	b := backoff{nodes: 3}
	waits := func(n int) (out []time.Duration) {
		for range n {
			out = append(out, b.next(false))
		}
		return out
	}
	require.Equal(t, []time.Duration{50 * ms, 50 * ms, 50 * ms, 100 * ms, 100 * ms, 100 * ms, 200 * ms}, waits(7))
	require.Equal(t, 50*ms, b.next(true))
	require.Equal(t, []time.Duration{50 * ms, 50 * ms, 50 * ms, 100 * ms}, waits(4))
	require.Equal(t, maxWait, waits(100)[99])
}
