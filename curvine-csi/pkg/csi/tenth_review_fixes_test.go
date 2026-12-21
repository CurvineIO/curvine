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
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestNodePublishRechecksEpochAfterTargetLock(t *testing.T) {
	const (
		volume = "vol-pre-lock-restage"
		master = "m1:8995"
		fsPath = "/data"
	)
	env := newPublishTestEnv(t, volume, fsPath, master)
	target := filepath.Join(t.TempDir(), "target")

	var (
		mu           sync.Mutex
		mounted      bool
		unmountCalls atomic.Int32
		bindCalls    atomic.Int32
		seamCalls    atomic.Int32
	)
	reached := make(chan struct{})
	release := make(chan struct{})
	env.n.beforeTargetLockFn = func(string) {
		if seamCalls.Add(1) == 1 {
			close(reached)
			<-release
		}
	}
	env.n.targetBindMatchesFn = func(string, string, string, bool) (bool, error) {
		return false, nil
	}
	env.n.mountedInTable = func(string) (bool, error) {
		mu.Lock()
		defer mu.Unlock()
		return mounted, nil
	}
	env.n.lazyUnmount = func(string) error {
		unmountCalls.Add(1)
		mu.Lock()
		mounted = false
		mu.Unlock()
		return nil
	}
	env.n.mkdirAllFn = func(path string, perm os.FileMode) error { return os.MkdirAll(path, perm) }
	env.n.bindMountFn = func(context.Context, string, string, bool) error {
		bindCalls.Add(1)
		mu.Lock()
		mounted = true
		mu.Unlock()
		return nil
	}

	oldDone := make(chan error, 1)
	go func() {
		_, err := env.n.NodePublishVolume(context.Background(), publishRequest(
			volume, target,
			map[string]string{"master-addrs": master, "fs-path": fsPath, "curvine-path": "/data/vol"},
		))
		oldDone <- err
	}()
	select {
	case <-reached:
	case <-time.After(2 * time.Second):
		t.Fatal("older publish never reached pre-target-lock seam")
	}

	// Simulate a restage advancing the generation and a newer Publish
	// completing the bind while the older request is still queued.
	env.n.bumpMountEpoch(env.mnt, env.clusterID)
	if _, err := env.n.NodePublishVolume(context.Background(), publishRequest(
		volume, target,
		map[string]string{"master-addrs": master, "fs-path": fsPath, "curvine-path": "/data/vol"},
	)); err != nil {
		t.Fatalf("newer NodePublishVolume: %v", err)
	}
	close(release)

	select {
	case err := <-oldDone:
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("older publish error code = %v, want Unavailable (err=%v)", status.Code(err), err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("older publish did not return")
	}
	if got := unmountCalls.Load(); got != 0 {
		t.Fatalf("lazyUnmount calls = %d, want 0; superseded publish must not touch newer target", got)
	}
	if got := bindCalls.Load(); got != 1 {
		t.Fatalf("bind calls = %d, want 1 (newer publish only)", got)
	}
	mu.Lock()
	stillMounted := mounted
	mu.Unlock()
	if !stillMounted {
		t.Fatal("newer publish target was unmounted by superseded older publish")
	}
}

func TestNodePublishChecksContextAfterTargetLock(t *testing.T) {
	const (
		volume = "vol-canceled-before-target-lock"
		master = "m1:8995"
		fsPath = "/data"
	)
	env := newPublishTestEnv(t, volume, fsPath, master)
	target := filepath.Join(t.TempDir(), "target")

	var unmountCalls atomic.Int32
	reached := make(chan struct{})
	release := make(chan struct{})
	var seamCalls atomic.Int32
	env.n.beforeTargetLockFn = func(string) {
		if seamCalls.Add(1) == 1 {
			close(reached)
			<-release
		}
	}
	env.n.targetBindMatchesFn = func(string, string, string, bool) (bool, error) {
		t.Error("targetBindMatches called after request cancellation")
		return false, nil
	}
	env.n.lazyUnmount = func(string) error {
		unmountCalls.Add(1)
		return nil
	}
	env.n.bindMountFn = func(context.Context, string, string, bool) error {
		t.Error("bind called after request cancellation")
		return nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := env.n.NodePublishVolume(ctx, publishRequest(
			volume, target,
			map[string]string{"master-addrs": master, "fs-path": fsPath, "curvine-path": "/data/vol"},
		))
		done <- err
	}()
	select {
	case <-reached:
	case <-time.After(2 * time.Second):
		t.Fatal("publish never reached pre-target-lock seam")
	}
	cancel()
	close(release)

	select {
	case err := <-done:
		if status.Code(err) != codes.Canceled {
			t.Fatalf("NodePublishVolume error code = %v, want Canceled (err=%v)", status.Code(err), err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("publish did not return after cancellation")
	}
	if got := unmountCalls.Load(); got != 0 {
		t.Fatalf("lazyUnmount calls = %d, want 0 after cancellation", got)
	}
}
