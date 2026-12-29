// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

// Command bench measures Horus, before and after a change of its code, against
// Vitess and Cassandra, without and with change data capture (README.md). It
// starts each of them on this machine in turn, and writes the results as
// Markdown.
//
//	go build -o /tmp/horus ./cmd/horus
//	cd bench && go run . -horus "Horus=/tmp/horus" -out /tmp/bench.md
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
)

// clusterNodes is how many nodes Horus and Cassandra have, and Vitess shards.
const clusterNodes = 3

// target is a system to measure.
type target struct {
	name  string
	horus bool
	java  bool
	make  func() system
}

// tag of an image: its version.
func tag(image string) string { return image[strings.LastIndexByte(image, ':')+1:] }

func main() {
	var cfg config
	var servers []string
	flag.Func("horus", "A horus binary, `name=path`; repeat it to compare several. The first is the one others are compared with", func(s string) error {
		if name, path, ok := strings.Cut(s, "="); !ok || name == "" || path == "" {
			return fmt.Errorf("not name=path")
		}
		servers = append(servers, s)
		return nil
	})
	vitess := flag.String("vitess", "vitess/lite:v24.0.6-percona84", "Vitess's image with Percona Server (empty: not measured)")
	cassandra := flag.String("cassandra", "cassandra:6.0-alpha2", "Cassandra's image, 6 or later (empty: not measured)")
	replicas := flag.Int("replicas", 2, "Replicas of each row, in Horus and Cassandra")
	rounds := flag.Int("rounds", 2, "How many times each horus binary is measured")
	out := flag.String("out", "", "Where to write the results (Markdown); empty: to standard output")
	flag.IntVar(&cfg.writers, "writers", 32, "Concurrent writers at full speed")
	flag.IntVar(&cfg.rows, "rows", 10000, "Rows that there are before the transactions, which read and update them")
	flag.DurationVar(&cfg.phase, "phase", 10*time.Second, "How long to run transactions at full speed")
	flag.DurationVar(&cfg.warm, "warm", 10*time.Second, "How long to warm up before that; Cassandra has 9 times as long, as Java compiles it meanwhile")
	flag.IntVar(&cfg.rate, "rate", 50, "Transactions per second at a steady rate")
	flag.DurationVar(&cfg.steady, "steady", 20*time.Second, "How long to run them at a steady rate")
	flag.DurationVar(&cfg.settle, "settle", 10*time.Second, "How long to wait before that, for what is left to do after full speed")
	flag.Parse()
	if flag.NArg() > 0 || *rounds < 1 || cfg.rows < 2 || cfg.rate < 1 || *replicas < 1 || *replicas > clusterNodes || len(servers) == 0 && *vitess == "" && *cassandra == "" {
		flag.Usage()
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	certs, err := makeCerts()
	if err != nil {
		log.Fatal(err)
	}
	var targets []target
	for range *rounds {
		for _, s := range servers {
			name, path, _ := strings.Cut(s, "=")
			targets = append(targets, target{name: name, horus: true, make: func() system { return &horus{cql: cql{certs: certs}, server: path, replicas: *replicas} }})
		}
	}
	if *vitess != "" {
		targets = append(targets, target{name: "Vitess", make: func() system { return &vitessCluster{certs: certs, image: *vitess} }})
	}
	if *cassandra != "" {
		targets = append(targets, target{name: "Cassandra " + tag(*cassandra), java: true, make: func() system {
			return &cassandraCluster{cql: cql{certs: certs}, image: *cassandra, replicas: *replicas}
		}})
	}
	rep := &report{cfg: cfg, rounds: *rounds, replicas: *replicas}
	failed := false
	for _, t := range targets {
		// What the one before left to be written is not this one's to wait for.
		syscall.Sync()
		log.Print(t.name)
		cfg := cfg
		if t.java {
			cfg.warm *= 9
		}
		r, err := measure(ctx, t.make(), cfg)
		if ctx.Err() != nil {
			certs.remove()
			log.Fatal("interrupted")
		}
		if err != nil {
			// The others' results are still worth having.
			log.Printf("%s FAILED: %v", t.name, err)
			failed = true
		}
		rep.add(t, r, err)
	}
	certs.remove()
	text := rep.markdown()
	if *out == "" {
		fmt.Print(text)
	} else if err := os.WriteFile(*out, []byte(text), 0o644); err != nil {
		log.Fatal(err)
	}
	if failed {
		os.Exit(1)
	}
}
