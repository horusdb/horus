package main

import (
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

	"github.com/pbonard/cassandra-room/internal/tlsfiles"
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
