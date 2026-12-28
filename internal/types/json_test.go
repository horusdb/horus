// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

package types

import (
	"encoding/binary"
	"encoding/json"
	"math"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestExactJSON: every value is read back as it was.
func TestExactJSON(t *testing.T) {
	double := func(f float64) []byte { return binary.BigEndian.AppendUint64(nil, math.Float64bits(f)) }
	milli := func(ms int64) []byte { return binary.BigEndian.AppendUint64(nil, uint64(ms)) }
	list := ListOf(DoubleType, true)
	for _, c := range []struct {
		t    *Type
		v    []byte
		want string
	}{
		{BigintType, milli(math.MaxInt64), "9223372036854775807"},
		{IntType, []byte{}, `""`},
		{TextType, []byte{}, `""`},
		{TextType, []byte("a <b> & \"é\"\n"), `"a <b> & \"é\"\n"`},
		{BlobType, []byte{0, 255}, `"0x00ff"`},
		{BlobType, []byte{}, `"0x"`},
		{DoubleType, double(math.Inf(1)), `"Infinity"`},
		{DoubleType, double(math.Inf(-1)), `"-Infinity"`},
		{DoubleType, double(math.Copysign(0, -1)), "-0.0"},
		{DoubleType, double(1e300), "1.0E300"},
		{TimestampType, milli(1769853600123), `"2026-01-31 10:00:00.123Z"`},
		{TimestampType, milli(1 << 55), "36028797018963968"},
		{TimestampType, milli(-1 << 55), "-36028797018963968"},
		{InetType, []byte{1, 2, 3, 4}, `"1.2.3.4"`},
		{InetType, []byte{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 255, 255, 1, 2, 3, 4}, `"::ffff:1.2.3.4"`},
		{InetType, []byte{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1}, `"::1"`},
		{list, BuildCollection(2, [][]byte{double(1.5), double(math.Inf(1))}), `[1.5, "Infinity"]`},
	} {
		s := ExactJSON(c.t, c.v)
		require.Equal(t, c.want, s)
		require.True(t, json.Valid([]byte(s)), s)
		v, err := ParseJSON(s)
		require.NoError(t, err)
		back, err := FromJSON(c.t, v)
		require.NoError(t, err, s)
		require.Equal(t, c.v, back, s)
	}
	nan, err := FromJSON(DoubleType, "NaN")
	require.NoError(t, err)
	require.Equal(t, `"NaN"`, ExactJSON(DoubleType, nan))
	require.Equal(t, "null", ToJSON(DoubleType, nan))
	require.Equal(t, "null", ExactJSON(IntType, nil))
}
