// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"fmt"
	"math"
	"slices"
	"strings"
)

// report has the results of every target.
type report struct {
	cfg      config
	rounds   int
	replicas int
	rows     []*measured
}

type measured struct {
	name  string
	horus bool
	runs  []result
	errs  []string
}

func (r *report) add(t target, res result, err error) {
	i := slices.IndexFunc(r.rows, func(m *measured) bool { return m.name == t.name })
	if i < 0 {
		i, r.rows = len(r.rows), append(r.rows, &measured{name: t.name, horus: t.horus})
	}
	m := r.rows[i]
	m.runs = append(m.runs, res)
	if err != nil {
		m.errs = append(m.errs, strings.SplitN(err.Error(), "\n", 2)[0])
	}
}

// mean of a value over the rounds that have it, and its lowest and highest.
func (m *measured) mean(key string) (mean, low, high float64, ok bool) {
	n := 0.
	low = math.Inf(1)
	for _, r := range m.runs {
		if v, ok := r[key]; ok {
			mean, low, high, n = mean+v, min(low, v), max(high, v), n+1
		}
	}
	return mean / n, low, high, n > 0
}

type line struct {
	title, key, format string
	higher             bool // is better
}

// tables returns what is reported, a title and its lines each.
func (r *report) tables() (out []struct {
	title string
	lines []line
}) {
	add := func(title string, lines ...line) {
		out = append(out, struct {
			title string
			lines []line
		}{title, lines})
	}
	add("Without CDC: statements per second at full speed",
		line{"`SELECT` by primary key", "plain SELECT", "%.0f", true},
		line{"`INSERT`", "plain INSERT", "%.0f", true},
		line{"`UPDATE`", "plain UPDATE", "%.0f", true},
		line{"`DELETE`", "plain DELETE", "%.0f", true},
		line{"Half `SELECT`, half `UPDATE`", "plain mixed", "%.0f", true})
	add(fmt.Sprintf("Without CDC: at %d statements per second", r.cfg.rate),
		line{"`SELECT`, median", "plain read p50", "%.1f ms", false},
		line{"`SELECT`, 99%", "plain read p99", "%.1f ms", false},
		line{"`UPDATE`, median", "plain write p50", "%.1f ms", false},
		line{"`UPDATE`, 99%", "plain write p99", "%.1f ms", false})
	add("With CDC: writes per second at full speed, while a consumer reads the changes",
		line{"`INSERT`", "cdc INSERT", "%.0f", true},
		line{"`UPDATE`", "cdc UPDATE", "%.0f", true},
		line{"`DELETE`", "cdc DELETE", "%.0f", true},
		line{"Last change after the last write", "catch up", "%.2f s", false})
	add(fmt.Sprintf("With CDC: transactions that update %d rows", transactionRows),
		line{"A second, at full speed", "transactions", "%.0f", true},
		line{fmt.Sprintf("Median, at %d a second", max(1, r.cfg.rate/transactionRows)), "transaction p50", "%.1f ms", false},
		line{fmt.Sprintf("99%%, at %d a second", max(1, r.cfg.rate/transactionRows)), "transaction p99", "%.1f ms", false})
	add("With CDC: transactions with a `SELECT`, an `UPDATE`, an `INSERT`, and an `INSERT` of a row that expires",
		line{"A second, at full speed", "mixed transactions", "%.0f", true},
		line{fmt.Sprintf("Median, at %d a second", max(1, r.cfg.rate/transactionRows)), "mixed transaction p50", "%.1f ms", false},
		line{fmt.Sprintf("99%%, at %d a second", max(1, r.cfg.rate/transactionRows)), "mixed transaction p99", "%.1f ms", false})
	add(fmt.Sprintf("With CDC: at %d writes per second", r.cfg.rate),
		line{"Write, median", "write p50", "%.1f ms", false},
		line{"Write, 99%", "write p99", "%.1f ms", false},
		line{"From the write to its change, median", "late p50", "%.0f ms", false},
		line{"From the write to its change, 99%", "late p99", "%.0f ms", false})
	add("With CDC that has no order (Horus's `cdc = true`): writes per second at full speed",
		line{"`INSERT`", "unordered INSERT", "%.0f", true},
		line{"`UPDATE`", "unordered UPDATE", "%.0f", true},
		line{"`DELETE`", "unordered DELETE", "%.0f", true},
		line{fmt.Sprintf("Write, median, at %d a second", r.cfg.rate), "unordered write p50", "%.1f ms", false},
		line{fmt.Sprintf("Write, 99%%, at %d a second", r.cfg.rate), "unordered write p99", "%.1f ms", false},
		line{"From the write to its change, median", "unordered late p50", "%.0f ms", false},
		line{"From the write to its change, 99%", "unordered late p99", "%.0f ms", false})
	if r.cfg.expire > 0 {
		add(fmt.Sprintf("With CDC: %d rows expire in the same second", r.cfg.expire),
			line{"From the expiry to its change, median", "expiry p50", "%.1f s", false},
			line{"From the expiry to the last change", "expiry last", "%.1f s", false},
			line{"Other writes before, 99%", "quiet p99", "%.1f ms", false},
			line{"Other writes meanwhile, 99%", "expiring p99", "%.1f ms", false})
	}
	add("Memory and disk of all nodes together",
		line{"Memory, idle", "memory idle", "%.0f MB", false},
		line{"Memory, at most", "memory peak", "%.0f MB", false})
	if r.cfg.load > 0 {
		out[len(out)-1].lines = append(out[len(out)-1].lines,
			line{"Written to the disk for each `INSERT`, without CDC", "plain written", "%.1f KB", false},
			line{"Written to the disk for each `INSERT`, with CDC", "cdc written", "%.1f KB", false},
			line{fmt.Sprintf("Disk space with %d rows", r.cfg.load+r.cfg.load/20), "space", "%.0f MB", false})
	}
	return out
}

// marker is how CI finds its comment on a pull request again.
const marker = "<!-- cdc-bench -->"

func (r *report) markdown() string {
	var b strings.Builder
	fmt.Fprintf(&b, "%s\n## Benchmark, without and with change data capture (CDC)\n", marker)
	fmt.Fprintf(&b, "\nHorus and Cassandra have %d nodes and %d replicas of each row, Vitess has %d shards without replicas.\n", clusterNodes, r.replicas, clusterNodes)
	for _, t := range r.tables() {
		table(&b, t.title, t.lines, r.rows)
	}
	for _, m := range r.rows {
		for _, e := range m.errs {
			fmt.Fprintf(&b, "\n**%s failed:** `%s`\n", m.name, strings.ReplaceAll(e, "`", "'"))
		}
	}
	fmt.Fprintf(&b, `
<details><summary>How to read this</summary>

- They run one at a time on the same machine, each started anew without data. All nodes, the writers and the consumer share its cores, so this does not show how fast they are on machines of their own. Each Horus is measured %d time(s) and has the mean, the others once. A difference in **bold** is over 10%% and more than the rounds differ by; take the others for noise.
- All write to disk before they acknowledge. With 2 replicas, both have to; Vitess writes each row once. The rows read are few enough to be in memory.
- Clients, nodes and the consumer talk over TLS, and nodes check each other's certificates.
- Memory is what the processes have allocated, without files the operating system keeps in memory. Cassandra takes the 1.5 GB of heap each node is given, whether it needs them or not. What is written to the disk wears an SSD: logs, and data that is written again as files are merged. A row has about 250 bytes, and both replicas count. The disk space has the logs, some of which are made at their full size at the start.
- **Horus**: without CDC it is an ordinary table. One with CDC (cdc = 'order') also has transactions (transactional_mode = 'full'), which is most of what CDC costs. An update and a delete read the old row, and send it. With cdc = true there are no transactions, and each replica records the changes on its own: they have no order that all agree on.
- **Cassandra**: the same modes. Its CDC does not have what transactions write, so there are no changes to receive (–): only the writes compare.
- **Vitess**: each shard has a MySQL of its own (Percona Server with MyRocks). The binlog always has the changes, so "without CDC" only means without a consumer. A transaction commits in one shard after the other (transaction_mode MULTI): others see parts of it, and a failure leaves a part. In Horus and Cassandra it is all or nothing. MySQL has no rows that expire: a job deletes them every second, %d at a time in each shard.
</details>
`, r.rounds, purgeBatch)
	return b.String()
}

func table(b *strings.Builder, title string, lines []line, ms []*measured) {
	fmt.Fprintf(b, "\n| %s |", title)
	compare := len(ms) > 1 && ms[0].horus && ms[1].horus
	for i, m := range ms {
		fmt.Fprintf(b, " %s |", m.name)
		if i == 1 && compare {
			b.WriteString(" Difference |")
		}
	}
	fmt.Fprintf(b, "\n|---|%s", strings.Repeat("--:|", len(ms)))
	if compare {
		b.WriteString("--:|")
	}
	b.WriteString("\n")
	for _, l := range lines {
		fmt.Fprintf(b, "| %s |", l.title)
		for i, m := range ms {
			if v, _, _, ok := m.mean(l.key); ok {
				fmt.Fprintf(b, " "+l.format+" |", v)
			} else {
				b.WriteString(" – |")
			}
			if i == 1 && compare {
				fmt.Fprintf(b, " %s |", difference(ms[0], ms[1], l))
			}
		}
		b.WriteString("\n")
	}
}

// difference of a to b, in bold if it is more than noise.
func difference(a, b *measured, l line) string {
	x, xlow, xhigh, ok1 := a.mean(l.key)
	y, ylow, yhigh, ok2 := b.mean(l.key)
	if !ok1 || !ok2 || y == 0 {
		return "–"
	}
	d := math.Round((x - y) / y * 100)
	if d == 0 {
		return "0%"
	}
	text := fmt.Sprintf("%+.0f%%", d)
	switch {
	case math.Abs(d) <= 10 || xlow <= yhigh && ylow <= xhigh || len(a.runs) < 2 || len(b.runs) < 2:
		return text
	case d > 0 == l.higher:
		return "**" + text + "** better"
	}
	return "**" + text + "** worse"
}
