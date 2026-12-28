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

// target is a system to measure.
type target struct {
	name  string
	nodes int
	horus bool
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
	vitess := flag.String("vitess", "v24.0.6", "Vitess's version (empty: not measured)")
	cassandra := flag.String("cassandra", "cassandra:5.0.9", "Cassandra's image (empty: not measured)")
	cassandraTx := flag.String("cassandra-tx", "cassandra:6.0-alpha2", "The image of a Cassandra to measure with transactions (empty: not measured)")
	cluster := flag.Bool("cluster", true, "Also measure Horus with three nodes")
	rounds := flag.Int("rounds", 2, "How many times each horus binary is measured")
	out := flag.String("out", "", "Where to write the results (Markdown); empty: to standard output")
	flag.IntVar(&cfg.writers, "writers", 32, "Concurrent writers at full speed")
	flag.DurationVar(&cfg.phase, "phase", 6*time.Second, "How long each kind of write is measured at full speed")
	flag.DurationVar(&cfg.warm, "warm", 10*time.Second, "How long to write before measuring")
	flag.IntVar(&cfg.rate, "rate", 500, "Writes per second at a steady rate")
	flag.DurationVar(&cfg.steady, "steady", 10*time.Second, "How long to write at a steady rate")
	flag.IntVar(&cfg.expire, "expire", 5000, "Rows that expire at the same second (0: do not measure it)")
	flag.Parse()
	if flag.NArg() > 0 || *rounds < 1 || len(servers) == 0 && *vitess == "" && *cassandra == "" && *cassandraTx == "" {
		flag.Usage()
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var targets []target
	for _, nodes := range []int{1, 3} {
		if nodes == 3 && !*cluster {
			break
		}
		for range *rounds {
			for _, s := range servers {
				name, path, _ := strings.Cut(s, "=")
				targets = append(targets, target{name, nodes, true, func() system { return &horus{server: path, n: nodes} }})
			}
		}
		if nodes == 1 && *vitess != "" {
			targets = append(targets, target{"Vitess", 1, false, func() system { return &vitessServer{version: *vitess} }})
		}
		if nodes == 1 && *cassandra != "" {
			targets = append(targets, target{"Cassandra " + tag(*cassandra), 1, false, func() system { return &cassandraServer{image: *cassandra} }})
		}
		if nodes == 1 && *cassandraTx != "" {
			targets = append(targets, target{"Cassandra " + tag(*cassandraTx) + ", transactions", 1, false,
				func() system { return &cassandraServer{image: *cassandraTx, transactions: true} }})
		}
	}
	rep := &report{cfg: cfg, rounds: *rounds}
	failed := false
	for _, t := range targets {
		// What the one before left to be written is not this one's to wait for.
		syscall.Sync()
		log.Printf("%s, %d node(s)", t.name, t.nodes)
		r, err := measure(ctx, t.make(), cfg)
		if ctx.Err() != nil {
			log.Fatal("interrupted")
		}
		if err != nil {
			// The others' results are still worth having.
			log.Printf("%s FAILED: %v", t.name, err)
			failed = true
		}
		rep.add(t, r, err)
	}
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
