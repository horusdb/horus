// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/horusdb/horus/changestream"
	"github.com/horusdb/horus/internal/tlsfiles"
)

// TestTLSConfig connects to a server set up as a node is with -client-cert,
// -client-key and -client-ca: it asks for a certificate its CA signed.
func TestTLSConfig(t *testing.T) {
	dir := t.TempDir()
	write := func(name, kind string, der []byte) string {
		p := filepath.Join(dir, name)
		require.NoError(t, os.WriteFile(p, pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: der}), 0o600))
		return p
	}
	var ca *x509.Certificate
	var caKey *ecdsa.PrivateKey
	cert := func(name string, ips ...net.IP) (string, string) {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		require.NoError(t, err)
		tmpl := &x509.Certificate{SerialNumber: big.NewInt(time.Now().UnixNano()), Subject: pkix.Name{CommonName: name},
			NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), IPAddresses: ips}
		if ca == nil {
			tmpl.IsCA, tmpl.BasicConstraintsValid, tmpl.KeyUsage = true, true, x509.KeyUsageCertSign
			ca, caKey = tmpl, key
		}
		der, err := x509.CreateCertificate(rand.Reader, tmpl, ca, &key.PublicKey, caKey)
		require.NoError(t, err)
		if tmpl == ca {
			ca, err = x509.ParseCertificate(der)
			require.NoError(t, err)
		}
		k, err := x509.MarshalPKCS8PrivateKey(key)
		require.NoError(t, err)
		return write(name+".crt", "CERTIFICATE", der), write(name+".key", "PRIVATE KEY", k)
	}
	caFile, _ := cert("ca")
	serverCert, serverKey := cert("server", net.IPv4(127, 0, 0, 1))
	otherCert, otherKey := cert("other", net.IPv4(10, 0, 0, 1))
	clientCert, clientKey := cert("client")

	connect := func(srvCert, srvKey string, files *tlsfiles.Files) error {
		srv, err := (&tlsfiles.Files{CertFile: srvCert, KeyFile: srvKey, CAFile: caFile}).ServerConfig(tls.RequireAndVerifyClientCert)
		require.NoError(t, err)
		l, err := tls.Listen("tcp", "127.0.0.1:0", srv)
		require.NoError(t, err)
		defer l.Close()
		go func() {
			if c, err := l.Accept(); err == nil {
				if c.(*tls.Conn).Handshake() == nil {
					_, _ = c.Write([]byte("x"))
				}
				c.Close()
			}
		}()
		conf, err := tlsConfig(files)
		require.NoError(t, err)
		c, err := tls.Dial("tcp", l.Addr().String(), conf)
		if err != nil {
			return err
		}
		defer c.Close()
		_, err = c.Read(make([]byte, 1)) // (with TLS 1.3 a refusal comes now)
		return err
	}
	require.NoError(t, connect(serverCert, serverKey, &tlsfiles.Files{CAFile: caFile, CertFile: clientCert, KeyFile: clientKey}))
	require.Error(t, connect(serverCert, serverKey, &tlsfiles.Files{CAFile: caFile}), "no certificate")
	require.Error(t, connect(otherCert, otherKey, &tlsfiles.Files{CAFile: caFile, CertFile: clientCert, KeyFile: clientKey}), "another host's")
	require.Error(t, connect(serverCert, serverKey, &tlsfiles.Files{CertFile: clientCert, KeyFile: clientKey}), "an unknown CA")
	_, err := tlsConfig(&tlsfiles.Files{CertFile: clientCert})
	require.Error(t, err, "no key")
}

func TestPositionFile(t *testing.T) {
	name := filepath.Join(t.TempDir(), "pos")
	pos, err := readPosition(name)
	require.NoError(t, err)
	require.Nil(t, pos)
	want := &changestream.Position{Parts: []*changestream.Position_Part{{
		Tables: []*changestream.Position_Table{{Keyspace: "ks", Table: "t", Log: 3}},
		Ranges: []*changestream.Position_Range{{Timestamp: 1798353496545378, Epoch: 10, Copying: true, Copied: `{"id": 7}`}}}}}
	require.NoError(t, savePosition(name, want))
	pos, err = readPosition(name)
	require.NoError(t, err)
	require.True(t, proto.Equal(want, pos))
	require.NoError(t, os.WriteFile(name, []byte("{}"), 0o600))
	_, err = readPosition(name)
	require.Error(t, err)
}

func TestLines(t *testing.T) {
	out, err := lines(&changestream.TableChanges{Keyspace: "ks", Table: "t", Transaction: "9-1-n1", Event: changestream.Event_TRUNCATED, Changes: []*changestream.Change{
		{Operation: changestream.Operation_INSERT, After: `{"id": 9007199254740993, "s": "<é>"}`, Timestamp: 9}}})
	require.NoError(t, err)
	require.Equal(t, `{"table":"ks.t","op":"insert","before":null,"after":{"id":9007199254740993,"s":"<é>"},"timestamp":9,"transaction":"9-1-n1"}`+"\n"+
		`{"table":"ks.t","op":"truncated"}`+"\n", string(bytes.Join(out, nil)))
}

func TestParseTime(t *testing.T) {
	now := time.Unix(10_000, 0)
	at, err := parseTime("1h30m", now)
	require.NoError(t, err)
	require.Equal(t, now.Add(-90*time.Minute), at)
	at, err = parseTime("2026-01-31T10:00:00Z", now)
	require.NoError(t, err)
	require.Equal(t, int64(1769853600), at.Unix())
	for _, s := range []string{"", "yesterday", "-1h"} {
		_, err = parseTime(s, now)
		require.Error(t, err, s)
	}
}

func TestTableName(t *testing.T) {
	for s, want := range map[string][2]string{
		`ks.t`: {"ks", "t"}, `ks."MyTable"`: {"ks", "MyTable"}, `"Ks"."T"`: {"Ks", "T"}, `ks.MyTable`: {"ks", "mytable"},
		`ks."a""b.c"`: {"ks", `a"b.c`}, `t`: {}, `ks.t WHERE`: {},
	} {
		if ks, name, err := tableName(s); ks != want[0] || name != want[1] || (err == nil) != (ks != "") {
			t.Errorf("%s: %q, %q, %v", s, ks, name, err)
		}
	}
}
