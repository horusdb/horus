// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

// disk is what a system, with all its nodes, did to the disk, in bytes.
type disk struct {
	written int64 // since it started, also what is overwritten or deleted since
	space   int64 // that its files take now
}

// memoryOf is what processes have allocated, in bytes: not the files that the
// operating system keeps in memory for them, which it can drop.
func memoryOf(pids []int) (sum int64) {
	for _, pid := range pids {
		b, _ := os.ReadFile(fmt.Sprintf("/proc/%d/status", pid)) // (it may have ended)
		sum += 1024 * (sumOf(string(b), "RssAnon:") + sumOf(string(b), "RssShmem:"))
	}
	return sum
}

// sumOf adds the numbers after a name at the beginning of lines.
func sumOf(text, name string) (sum int64) {
	for l := range strings.Lines(text) {
		if f := strings.Fields(l); len(f) > 1 && f[0] == name {
			n, _ := strconv.ParseInt(f[1], 10, 64)
			sum += n
		}
	}
	return sum
}

// written is a line of /proc/<pid>/io.
const written = "write_bytes:"

// spaceOf is what a directory's files take on the disk.
func spaceOf(dir string) (sum int64, err error) {
	err = filepath.WalkDir(dir, func(_ string, d fs.DirEntry, err error) error {
		var i fs.FileInfo
		if err == nil {
			i, err = d.Info()
		}
		if errors.Is(err, fs.ErrNotExist) {
			return nil // (deleted meanwhile)
		}
		if err != nil {
			return err
		}
		sum += i.Sys().(*syscall.Stat_t).Blocks * 512
		return nil
	})
	return sum, err
}

// first is the container's first process.
func (c *container) first() (int, error) {
	out, err := exec.Command("docker", "inspect", "-f", "{{.State.Pid}}", c.id).Output()
	if err != nil {
		return 0, fmt.Errorf("docker inspect: %w", err)
	}
	return strconv.Atoi(strings.TrimSpace(string(out)))
}

// processes are those in the container.
func (c *container) processes() ([]int, error) {
	first, err := c.first()
	if err != nil {
		return nil, err
	}
	all, err := filepath.Glob("/proc/[0-9]*/status")
	if err != nil {
		return nil, err
	}
	children := map[int][]int{}
	for _, name := range all {
		if b, err := os.ReadFile(name); err == nil {
			pid, parent := int(sumOf(string(b), "Pid:")), int(sumOf(string(b), "PPid:"))
			children[parent] = append(children[parent], pid)
		}
	}
	pids := []int{first}
	for i := 0; i < len(pids); i++ {
		pids = append(pids, children[pids[i]]...)
	}
	return pids, nil
}

func (c *container) memory() (int64, error) {
	pids, err := c.processes()
	return memoryOf(pids), err
}

// disk asks inside, as the user that the processes have: others may not read what
// they wrote.
func (c *container) disk(dir string) (disk, error) {
	first, err := c.first()
	if err != nil {
		return disk{}, err
	}
	status, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", first))
	if err != nil {
		return disk{}, err
	}
	// (With its group, which one that the container does not know does not have.)
	user := fmt.Sprintf("%d:%d", sumOf(string(status), "Uid:"), sumOf(string(status), "Gid:"))
	out, err := exec.Command("docker", "exec", "-u", user, c.id, "sh", "-c", `cat /proc/[0-9]*/io 2>/dev/null; echo space: $(du -sk "$0" 2>/dev/null)`, dir).Output()
	if err != nil {
		return disk{}, fmt.Errorf("docker exec: %w", err)
	}
	d := disk{sumOf(string(out), written), 1024 * sumOf(string(out), "space:")}
	if d.written == 0 || d.space == 0 {
		return d, fmt.Errorf("cannot tell what the container wrote: %v", d)
	}
	return d, nil
}

// watchMemory keeps the most memory a system has had, until stopped.
func watchMemory(ctx context.Context, wg *sync.WaitGroup, s system) (most func() int64) {
	var mu sync.Mutex
	var peak int64
	look := func() {
		if m, err := s.memory(); err == nil {
			mu.Lock()
			defer mu.Unlock()
			peak = max(peak, m)
		}
	}
	wg.Go(func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Second):
				look()
			}
		}
	})
	return func() int64 {
		look()
		mu.Lock()
		defer mu.Unlock()
		return peak
	}
}

const megabyte = 1 << 20

// load inserts as many rows into every system, and measures what they cost: how
// much is written to the disk for one, and how much space all take.
func load(ctx context.Context, s system, r result, cfg config) error {
	for _, x := range []struct {
		name, table string
		rows        int64
	}{{"plain", warmPlainTable, int64(cfg.load)}, {"cdc", warmTable, int64(cfg.load) / 20}} {
		before, err := s.disk()
		if err != nil {
			return err
		}
		// (What the warm-up inserts has other ids.)
		if _, _, err := flood(ctx, cfg, time.Hour, func(i int64) (bool, error) {
			if i >= x.rows {
				return false, nil
			}
			return true, s.insert(ctx, x.table, -1-i, note(time.Now()), 0, 0)
		}); err != nil {
			return fmt.Errorf("loading %s: %w", x.table, err)
		}
		after, err := s.disk()
		if err != nil {
			return err
		}
		r[x.name+" written"] = float64(after.written-before.written) / float64(x.rows) / 1024
		r["space"] = float64(after.space) / megabyte
	}
	log.Printf("  disk: %.1f KB written for each insert, %.1f with CDC; %.0f MB used", r["plain written"], r["cdc written"], r["space"])
	return nil
}
