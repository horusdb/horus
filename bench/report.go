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
	for _, x := range []struct {
		title string
		c     capture
	}{{"Without CDC", none}, {"With CDC, while a consumer reads the changes", ordered}, {"With CDC that has no order (Horus's `cdc = true`), while a consumer reads the changes", unordered}} {
		add(x.title,
			line{"Transactions a second, at full speed", x.c.table() + " rate", "%.0f", true},
			line{fmt.Sprintf("One takes, median, at %d a second", r.cfg.rate), x.c.table() + " p50", "%.1f ms", false},
			line{fmt.Sprintf("One takes, 99%%, at %d a second", r.cfg.rate), x.c.table() + " p99", "%.1f ms", false})
	}
	return out
}

// marker is how CI finds its comment on a pull request again.
const marker = "<!-- cdc-bench -->"

func (r *report) markdown() string {
	var b strings.Builder
	fmt.Fprintf(&b, "%s\n## Benchmark: transactions of several rows, without and with change data capture (CDC)\n", marker)
	fmt.Fprintf(&b, "\nEach transaction reads a row, updates another, inserts one, and inserts one in a second table, whose rows expire. The rows are mostly on different nodes or shards.\n")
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

- They run one at a time on the same machine, each started anew without data. All nodes, the clients and the consumer share its cores, so this does not show how fast they are on machines of their own. Each Horus is measured %d time(s) and has the mean, the others once. A difference in **bold** is over 10%% and more than the rounds differ by; take the others for noise.
- All write to disk before they acknowledge. With 2 replicas, both have to; Vitess writes each row once. The rows read are few enough to be in memory.
- Clients, nodes and the consumer talk over TLS, and nodes check each other's certificates.
- **Horus**: without CDC, the tables have transactional_mode = 'mixed_reads', the default. With cdc = 'order' they have 'full', and an update reads the old row, and sends it. With cdc = true each replica records the changes on its own, so they have no order that all agree on.
- **Cassandra**: the same modes. Its CDC does not have what transactions write, so there are no changes to receive: only the transactions compare.
- **Vitess**: each shard has a MySQL of its own (Percona Server with MyRocks). The binlog always has the changes, so "without CDC" only means without a consumer. A transaction commits in one shard after the other (transaction_mode MULTI): others see parts of it, and a failure leaves a part. In Horus and Cassandra it is all or nothing.
</details>
`, r.rounds)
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
