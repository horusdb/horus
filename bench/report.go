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
	cfg    config
	rounds int
	rows   []*measured
}

type measured struct {
	name  string
	nodes int
	horus bool
	runs  []result
	errs  []string
}

func (r *report) add(t target, res result, err error) {
	i := slices.IndexFunc(r.rows, func(m *measured) bool { return m.name == t.name && m.nodes == t.nodes })
	if i < 0 {
		i, r.rows = len(r.rows), append(r.rows, &measured{name: t.name, nodes: t.nodes, horus: t.horus})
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
	add(fmt.Sprintf("With CDC: at %d writes per second", r.cfg.rate),
		line{"Write, median", "write p50", "%.1f ms", false},
		line{"Write, 99%", "write p99", "%.1f ms", false},
		line{"From the write to its change, median", "late p50", "%.0f ms", false},
		line{"From the write to its change, 99%", "late p99", "%.0f ms", false})
	if r.cfg.expire > 0 {
		add(fmt.Sprintf("With CDC: %d rows expire in the same second", r.cfg.expire),
			line{"From the expiry to its change, median", "expiry p50", "%.1f s", false},
			line{"From the expiry to the last change", "expiry last", "%.1f s", false},
			line{"Other writes before, 99%", "quiet p99", "%.1f ms", false},
			line{"Other writes meanwhile, 99%", "expiring p99", "%.1f ms", false})
	}
	return out
}

// marker is how CI finds its comment on a pull request again.
const marker = "<!-- cdc-bench -->"

func (r *report) markdown() string {
	var b strings.Builder
	fmt.Fprintf(&b, "%s\n## Benchmark, without and with change data capture (CDC)\n", marker)
	for _, nodes := range []int{1, 3} {
		var ms []*measured
		for _, m := range r.rows {
			if m.nodes == nodes {
				ms = append(ms, m)
			}
		}
		if len(ms) == 0 {
			continue
		}
		if nodes == 1 {
			b.WriteString("\n### One node, one copy of the data\n")
		} else {
			b.WriteString("\n### Horus with three nodes, three copies\n")
		}
		for _, t := range r.tables() {
			table(&b, t.title, t.lines, ms)
		}
	}
	for _, m := range r.rows {
		for _, e := range m.errs {
			fmt.Fprintf(&b, "\n**%s (%d node(s)) failed:** `%s`\n", m.name, m.nodes, strings.ReplaceAll(e, "`", "'"))
		}
	}
	fmt.Fprintf(&b, `
<details><summary>How to read this</summary>

- They run one at a time on the same machine, each started anew without data. The writers and the consumer share its cores. Each Horus is measured %d time(s) and has the mean, the others once. A difference in **bold** is over 10%% and more than the rounds differ by; take the others for noise.
- All write to disk before they acknowledge. The rows read are few enough to be in memory.
- **Vitess**: one MySQL (Percona Server with MyRocks), without replicas. Its binlog always has the changes, so "without CDC" only means without a consumer. MySQL has no rows that expire: a job deletes them every second, %d at a time.
- **Cassandra** has no stream: the consumer reads its commit log files. It does not decode them, but only looks for the inserts and updates. They do not have the old row, and nothing tells that a row expired. With more replicas, each has its own copy.
- **Cassandra with transactions**: a test release. Its tables with CDC have transactional_mode = 'full', like Horus's, but its CDC does not have what transactions write, so there are no changes to receive (–). Without CDC its tables are ordinary ones.
- **Horus**: without CDC it is an ordinary table. One with CDC also has transactions (transactional_mode = 'full'), which is most of what CDC costs. An update and a delete read the old row, and send it.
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
