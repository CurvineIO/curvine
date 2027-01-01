// Copyright 2026 Curvine Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package csi

import (
	"context"
	"errors"
	"os"
	"sync"
	"testing"

	"golang.org/x/sys/unix"
)

// testPublishOps drives the same pinned-handle publish flow against a real
// directory tree, without requiring the temp path to be a kernel mount point.
type testPublishOps struct {
	root string

	mu       sync.Mutex
	verifyFn func(rootFd int, expectedID, mntPath string) error
}

func newTestPublishOps(t *testing.T) *testPublishOps {
	t.Helper()
	return &testPublishOps{root: t.TempDir()}
}

func (p *testPublishOps) setVerify(fn func(rootFd int, expectedID, mntPath string) error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.verifyFn = fn
}

func (p *testPublishOps) rootPath(mntPath string) string {
	if info, err := os.Stat(mntPath); err == nil && info.IsDir() {
		return mntPath
	}
	return p.root
}

func (p *testPublishOps) pinMountRoot(mntPath string) (int, string, error) {
	fd, err := openMountRootHandle(p.rootPath(mntPath))
	if err != nil {
		return -1, "", err
	}
	return fd, "test-mount-root", nil
}

func (p *testPublishOps) verifyPinnedMountRoot(rootFd int, expectedID, mntPath string) error {
	p.mu.Lock()
	fn := p.verifyFn
	p.mu.Unlock()
	if fn != nil {
		return fn(rootFd, expectedID, mntPath)
	}
	return nil
}

func (p *testPublishOps) ensureSubPath(mntPath, hostSubPath string, rootFd int, perm os.FileMode) error {
	rel, err := relativeMountSubPath(mntPath, hostSubPath)
	if err != nil {
		return err
	}
	return mkdirAllBeneathRoot(rootFd, rel, perm)
}

func (p *testPublishOps) openSource(mntPath, hostSubPath string, rootFd int) (*publishSource, error) {
	rel, err := relativeMountSubPath(mntPath, hostSubPath)
	if err != nil {
		return nil, err
	}
	fd, root, err := openPublishSourceBeneath(rootFd, rel)
	if err != nil && (errors.Is(err, unix.ENOENT) || errors.Is(err, unix.ENOTDIR)) {
		if mkErr := mkdirAllBeneathRoot(rootFd, rel, 0750); mkErr == nil {
			fd, root, err = openPublishSourceBeneath(rootFd, rel)
		}
	}
	if err != nil {
		return nil, err
	}
	return newPinnedPublishSource(fd, root), nil
}

var _ publishOps = (*testPublishOps)(nil)

func TestBindMountPinnedContextUsesDirectMountSyscall(t *testing.T) {
	type call struct {
		source string
		target string
		fstype string
		flags  uintptr
		data   string
	}
	var calls []call
	prev := bindMountSyscall
	bindMountSyscall = func(source, target, fstype string, flags uintptr, data string) error {
		calls = append(calls, call{source, target, fstype, flags, data})
		return nil
	}
	defer func() { bindMountSyscall = prev }()

	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	if err := BindMountPinnedContext(cancelled, "/proc/self/fd/9", "/target", false); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled bind error = %v, want context.Canceled", err)
	}
	if len(calls) != 0 {
		t.Fatalf("cancelled bind issued %d syscall(s), want 0", len(calls))
	}

	if err := BindMountPinnedContext(context.Background(), "/proc/self/fd/9", "/target", false); err != nil {
		t.Fatalf("read-write bind: %v", err)
	}
	if len(calls) != 1 || calls[0].source != "/proc/self/fd/9" || calls[0].target != "/target" ||
		calls[0].flags != uintptr(unix.MS_BIND) || calls[0].fstype != "" || calls[0].data != "" {
		t.Fatalf("read-write bind calls = %+v", calls)
	}

	calls = nil
	if err := BindMountPinnedContext(context.Background(), "/proc/self/fd/9", "/target", true); err != nil {
		t.Fatalf("read-only bind: %v", err)
	}
	if len(calls) != 2 {
		t.Fatalf("read-only bind calls = %+v, want bind plus remount", calls)
	}
	if calls[0].source != "/proc/self/fd/9" || calls[0].target != "/target" || calls[0].flags != uintptr(unix.MS_BIND) {
		t.Fatalf("read-only bind call = %+v", calls[0])
	}
	if calls[1].source != "" || calls[1].target != "/target" ||
		calls[1].flags != uintptr(unix.MS_REMOUNT|unix.MS_BIND|unix.MS_RDONLY) {
		t.Fatalf("read-only remount call = %+v", calls[1])
	}

	calls = nil
	bindMountSyscall = func(source, target, fstype string, flags uintptr, data string) error {
		calls = append(calls, call{source, target, fstype, flags, data})
		if flags&unix.MS_REMOUNT != 0 {
			return unix.EPERM
		}
		return nil
	}
	target := t.TempDir()
	if err := BindMountPinnedContext(context.Background(), "/proc/self/fd/9", target, true); err == nil || !errors.Is(err, unix.EPERM) {
		t.Fatalf("remount failure = %v, want EPERM", err)
	}
	if len(calls) != 2 {
		t.Fatalf("failed read-only bind calls = %+v", calls)
	}
}
