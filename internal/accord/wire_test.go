// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

package accord

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestWireKeys: keys that are not text (a UUID, most integers from 128 on)
// survive the messages, and those that are are sent as they were before.
func TestWireKeys(t *testing.T) {
	id := TxnID{Timestamp: Timestamp{Epoch: 1, HLC: 2, Node: "n0"}, Kind: Write}
	for _, s := range []string{"", "plain", "\x00\x00\x00\x00\x00\x00\x00\x01\x00\x00\x03\xe8", "\xff\xfe", "\x80", wireBinary, wireBinary + "x", "caf\u00e9\u2028<&>"} {
		k := Key{Token: -5, ID: s}
		// (Two keys that lossy encoding would make one.)
		other := Key{Token: -5, ID: s + "\x81"}
		in := applyReq{ID: id, Txn: &Txn{Keys: []Key{k, other}, Ranges: []Range{{Prefix: s, Lo: 1, Hi: 2}}},
			Deps: Deps{keyString(k): {id}, keyString(other): {id}}, Writes: Writes{keyString(k): []byte("a"), keyString(other): nil}}
		b, err := json.Marshal(in)
		require.NoError(t, err)
		var out applyReq
		require.NoError(t, json.Unmarshal(b, &out))
		require.Equal(t, in, out, "%q", s)

		b, err = json.Marshal(commitReply{Reads: map[string][]byte{keyString(k): {1}}})
		require.NoError(t, err)
		var rep commitReply
		require.NoError(t, json.Unmarshal(b, &rep))
		require.Equal(t, []byte{1}, rep.Reads[keyString(k)])
	}
	b, err := json.Marshal(Key{Token: 1, ID: "k"})
	require.NoError(t, err)
	require.JSONEq(t, `{"t":1,"i":"k"}`, string(b))
}
