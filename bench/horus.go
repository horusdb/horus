// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"

	"github.com/horusdb/horus/changestream"
)

// horus is a cluster of three processes.
type horus struct {
	cql
	server   string
	replicas int
	dir      string
	cmds     []*exec.Cmd
	exited   []chan struct{}
	streams  []string
}

func (h *horus) start(ctx context.Context) (err error) {
	if h.dir, err = os.MkdirTemp("", "bench-horus"); err != nil {
		return err
	}
	ports, err := freePorts(3 * clusterNodes)
	if err != nil {
		return err
	}
	for i := range clusterNodes {
		out, err := os.Create(filepath.Join(h.dir, fmt.Sprintf("log%d", i)))
		if err != nil {
			return err
		}
		cmd := exec.Command(h.server, "-addr", ports[3*i], "-listen-address", ports[3*i+1], "-seeds", ports[1],
			"-change-stream-addr", ports[3*i+2],
			"-client-cert", h.certs.file("cert.pem"), "-client-key", h.certs.file("key.pem"),
			"-internode-cert", h.certs.file("cert.pem"), "-internode-key", h.certs.file("key.pem"), "-internode-ca", h.certs.file("ca.pem"), "-internode-verify-hostname",
			"-commitlog-sync", "batch", "-data-dir", filepath.Join(h.dir, fmt.Sprintf("data%d", i)))
		cmd.Stdout, cmd.Stderr = out, out
		err = cmd.Start()
		out.Close() // (the process has its own)
		if err != nil {
			return err
		}
		exited := make(chan struct{})
		go func() { _ = cmd.Wait(); close(exited) }()
		h.cmds, h.exited, h.streams = append(h.cmds, cmd), append(h.exited, exited), append(h.streams, ports[3*i+2])
		if err := h.connect(ctx, ports[3*i], time.Minute, exited); err != nil {
			log, _ := os.ReadFile(out.Name())
			return fmt.Errorf("%w\n%s", err, log[max(0, len(log)-2000):])
		}
	}
	return h.exec(ctx, fmt.Sprintf(`CREATE KEYSPACE bench WITH replication = {'class': 'SimpleStrategy', 'replication_factor': %d}`, h.replicas))
}

func (h *horus) stop() {
	h.close()
	for i, cmd := range h.cmds {
		_ = cmd.Process.Kill()
		<-h.exited[i]
	}
	if h.dir != "" {
		os.RemoveAll(h.dir)
	}
}

// create: 'mixed_reads' is the default.
func (h *horus) create(ctx context.Context, table string, c capture) (bool, error) {
	options := [...]string{`transactional_mode = 'mixed_reads'`, `transactional_mode = 'full' AND cdc = 'order'`, `transactional_mode = 'mixed_reads' AND cdc = true`}[c]
	err := h.createWith(ctx, table, options)
	if c == unordered && err != nil && strings.Contains(err.Error(), "needs transactional_mode 'off'") {
		return false, nil // a horus from before cdc = true had transactions
	}
	return err == nil, err
}

func (h *horus) tells() bool { return true }

func (h *horus) stream(ctx context.Context, table string, started func(), pass func(kind)) error {
	conn, err := grpc.NewClient(h.streams[0], grpc.WithTransportCredentials(credentials.NewTLS(h.certs.client())),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(64<<20)))
	if err != nil {
		return err
	}
	defer conn.Close()
	st, err := changestream.NewChangeStreamClient(conn).Stream(ctx, &changestream.StreamRequest{
		Start: changestream.Start_START_LATEST, Tables: []*changestream.TableRequest{{Select: `SELECT * FROM bench.` + table}}})
	if err != nil {
		return err
	}
	for {
		m, err := st.Recv()
		if err != nil {
			return err
		}
		started()
		for _, t := range m.Tables {
			for _, c := range t.Changes {
				switch c.Operation {
				case changestream.Operation_INSERT, changestream.Operation_WRITE:
					pass(inserted)
				case changestream.Operation_UPDATE:
					pass(updated)
				default:
					return fmt.Errorf("unexpected change: %v", c)
				}
			}
		}
	}
}

// freePorts returns n addresses nothing listens at.
func freePorts(n int) ([]string, error) {
	var out []string
	for range n {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			return nil, err
		}
		defer l.Close()
		out = append(out, l.Addr().String())
	}
	return out, nil
}
