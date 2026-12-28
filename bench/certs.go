// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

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
	"time"
)

// certs are for TLS everywhere: between clients and nodes, which show their
// certificate, and between nodes, which both do.
type certs struct {
	dir string // with ca.pem, cert.pem, key.pem, and node.pem, which is both of them
	ca  *x509.CertPool
}

// makeCerts makes an authority and a certificate for all nodes, valid for a day.
func makeCerts() (c *certs, err error) {
	c = &certs{ca: x509.NewCertPool()}
	if c.dir, err = os.MkdirTemp("", "bench-certs"); err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			c.remove()
		}
	}()
	// (The servers in containers are other users. The key is worth nothing.)
	if err := os.Chmod(c.dir, 0o755); err != nil {
		return nil, err
	}
	now := time.Now()
	ca := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "bench CA"}, NotBefore: now.Add(-time.Hour), NotAfter: now.Add(24 * time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	node := &x509.Certificate{SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "bench node"}, NotBefore: ca.NotBefore, NotAfter: ca.NotAfter,
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth}, DNSNames: []string{"localhost"}}
	for i := range clusterNodes {
		node.IPAddresses = append(node.IPAddresses, net.IPv4(127, 0, 0, byte(i+1)))
	}
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	caDER, err := x509.CreateCertificate(rand.Reader, ca, ca, &caKey.PublicKey, caKey)
	if err != nil {
		return nil, err
	}
	nodeDER, err := x509.CreateCertificate(rand.Reader, node, ca, &key.PublicKey, caKey)
	if err != nil {
		return nil, err
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return nil, err
	}
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: nodeDER})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
	c.ca.AppendCertsFromPEM(caPEM)
	for name, b := range map[string][]byte{"ca.pem": caPEM, "cert.pem": certPEM, "key.pem": keyPEM, "node.pem": append(keyPEM, certPEM...)} {
		if err := os.WriteFile(filepath.Join(c.dir, name), b, 0o644); err != nil {
			return nil, err
		}
	}
	return c, nil
}

func (c *certs) file(name string) string { return filepath.Join(c.dir, name) }

// client is how clients connect: they check the node's certificate and name.
func (c *certs) client() *tls.Config { return &tls.Config{RootCAs: c.ca} }

func (c *certs) remove() { os.RemoveAll(c.dir) }
