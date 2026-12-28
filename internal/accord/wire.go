// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

package accord

import (
	"encoding/base64"
	"encoding/json"
	"strings"
	"unicode/utf8"
)

// Messages are JSON, whose strings are text: encoding a string that is not
// valid UTF-8 replaces its bad bytes. Keys are binary (a table's id and a
// partition key, such as a UUID), so Key, Range and the maps by key encode
// those that are not text as wireBinary and the base64 of their bytes. The
// others are sent as they are, as older versions do.

// wireBinary marks a string sent as base64: a noncharacter, which text does
// not begin with (a string that does is sent as base64 too).
const wireBinary = "\uFFFE"

func plainOnWire(s string) bool {
	return utf8.ValidString(s) && !strings.HasPrefix(s, wireBinary)
}

func toWire(s string) string {
	if plainOnWire(s) {
		return s
	}
	return wireBinary + base64.StdEncoding.EncodeToString([]byte(s))
}

func fromWire(s string) (string, error) {
	enc, ok := strings.CutPrefix(s, wireBinary)
	if !ok {
		return s, nil
	}
	b, err := base64.StdEncoding.DecodeString(enc)
	return string(b), err
}

func (k Key) MarshalJSON() ([]byte, error) {
	type plain Key
	k.ID = toWire(k.ID)
	return json.Marshal(plain(k))
}

func (k *Key) UnmarshalJSON(b []byte) (err error) {
	type plain Key
	if err := json.Unmarshal(b, (*plain)(k)); err != nil {
		return err
	}
	k.ID, err = fromWire(k.ID)
	return err
}

func (r Range) MarshalJSON() ([]byte, error) {
	type plain Range
	r.Prefix = toWire(r.Prefix)
	return json.Marshal(plain(r))
}

func (r *Range) UnmarshalJSON(b []byte) (err error) {
	type plain Range
	if err := json.Unmarshal(b, (*plain)(r)); err != nil {
		return err
	}
	r.Prefix, err = fromWire(r.Prefix)
	return err
}

func (d Deps) MarshalJSON() ([]byte, error) { return marshalByKey(d) }

func (d *Deps) UnmarshalJSON(b []byte) error { return unmarshalByKey(b, (*map[string][]TxnID)(d)) }

func (w Writes) MarshalJSON() ([]byte, error) { return marshalByKey(w) }

func (w *Writes) UnmarshalJSON(b []byte) error { return unmarshalByKey(b, (*map[string][]byte)(w)) }

func marshalByKey[V any](m map[string]V) ([]byte, error) {
	for k := range m {
		if !plainOnWire(k) {
			enc := make(map[string]V, len(m))
			for k, v := range m {
				enc[toWire(k)] = v
			}
			return json.Marshal(enc)
		}
	}
	return json.Marshal(m)
}

func unmarshalByKey[V any](b []byte, to *map[string]V) error {
	var m map[string]V
	if err := json.Unmarshal(b, &m); err != nil {
		return err
	}
	for k := range m {
		if strings.HasPrefix(k, wireBinary) {
			raw := make(map[string]V, len(m))
			for k, v := range m {
				k, err := fromWire(k)
				if err != nil {
					return err
				}
				raw[k] = v
			}
			m = raw
			break
		}
	}
	*to = m
	return nil
}
