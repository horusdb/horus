// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

package db

import (
	"errors"
	"sync"
	"testing"

	"github.com/cockroachdb/pebble/vfs"
	"github.com/stretchr/testify/require"
)

// powerFS is a file system whose power can be cut: what was synced until
// then is left, and no sync succeeds after. So a node that still runs for a
// moment, until the test closes it, cannot tell anyone that it made something
// durable that is not there when it starts again.
type powerFS struct {
	vfs.FS
	mem *vfs.MemFS
	mu  sync.RWMutex // held to read while syncing
	off bool
}

var errNoPower = errors.New("the power is off")

// newPowerFS has the data directory, as a volume does.
func newPowerFS(t testing.TB) *powerFS {
	fs := vfs.NewCrashableMem()
	require.NoError(t, fs.MkdirAll("db", 0o755))
	root, err := fs.OpenDir("/")
	require.NoError(t, err)
	require.NoError(t, root.Sync())
	return &powerFS{FS: fs, mem: fs}
}

// cut turns the power off, and returns what is left on the disk.
func (p *powerFS) cut() *powerFS {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.off = true
	left := p.mem.CrashClone(vfs.CrashCloneCfg{})
	return &powerFS{FS: left, mem: left}
}

func (p *powerFS) sync(f func() error) error {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.off {
		return errNoPower
	}
	return f()
}

func (p *powerFS) file(f vfs.File, err error) (vfs.File, error) {
	if err != nil {
		return nil, err
	}
	return &powerFile{f, p}, nil
}

func (p *powerFS) Create(name string, c vfs.DiskWriteCategory) (vfs.File, error) {
	return p.file(p.FS.Create(name, c))
}

func (p *powerFS) Open(name string, opts ...vfs.OpenOption) (vfs.File, error) {
	return p.file(p.FS.Open(name, opts...))
}

func (p *powerFS) OpenReadWrite(name string, c vfs.DiskWriteCategory, opts ...vfs.OpenOption) (vfs.File, error) {
	return p.file(p.FS.OpenReadWrite(name, c, opts...))
}

func (p *powerFS) OpenDir(name string) (vfs.File, error) { return p.file(p.FS.OpenDir(name)) }

func (p *powerFS) ReuseForWrite(from, to string, c vfs.DiskWriteCategory) (vfs.File, error) {
	return p.file(p.FS.ReuseForWrite(from, to, c))
}

type powerFile struct {
	vfs.File
	p *powerFS
}

func (f *powerFile) Sync() error     { return f.p.sync(f.File.Sync) }
func (f *powerFile) SyncData() error { return f.p.sync(f.File.SyncData) }

func (f *powerFile) SyncTo(n int64) (full bool, err error) {
	err = f.p.sync(func() error {
		full, err = f.File.SyncTo(n)
		return err
	})
	return full, err
}

// cutPower stops a node by a power cut; it can be started again with what is
// left on its disk.
func (c *cdcCluster) cutPower(i int) {
	c.mu.Lock()
	fs := c.fs[i].(*powerFS)
	c.mu.Unlock()
	left := fs.cut()
	c.shut(i) // (it fails to write its last)
	c.fs[i] = left
}
