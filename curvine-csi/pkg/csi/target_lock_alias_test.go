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
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
)

func TestTargetLockCanonicalizesAliasPaths(t *testing.T) {
	base, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	real := filepath.Join(base, "real")
	child := filepath.Join(real, "child")
	target := filepath.Join(real, "target")
	if err := os.MkdirAll(child, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(target, 0755); err != nil {
		t.Fatal(err)
	}
	alias := filepath.Join(base, "alias")
	if err := os.Symlink(child, alias); err != nil {
		t.Fatal(err)
	}
	aliasedTarget := alias + "/../target"

	keyA, err := resolveTargetLockKey(context.Background(), target)
	if err != nil {
		t.Fatalf("resolveTargetLockKey(target): %v", err)
	}
	keyB, err := resolveTargetLockKey(context.Background(), aliasedTarget)
	if err != nil {
		t.Fatalf("resolveTargetLockKey(alias): %v", err)
	}
	if keyA != keyB {
		t.Fatalf("lock keys differ for aliases of %s: %q != %q", target, keyA, keyB)
	}

	var n nodeService
	unlockA, err := n.lockTarget(context.Background(), target)
	if err != nil {
		t.Fatalf("lockTarget(target): %v", err)
	}
	acquired := make(chan error, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		unlockB, err := n.lockTarget(context.Background(), aliasedTarget)
		acquired <- err
		if err == nil {
			unlockB()
		}
	}()
	select {
	case err := <-acquired:
		t.Fatalf("aliased target lock acquired concurrently (err=%v)", err)
	case <-time.After(50 * time.Millisecond):
	}
	unlockA()
	select {
	case err := <-acquired:
		if err != nil {
			t.Fatalf("lockTarget(alias): %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("aliased target lock was not released")
	}
	<-done
}

func TestNodeUnpublishWaitsForAliasedTargetPublish(t *testing.T) {
	const (
		volume = "vol-alias-target-lock"
		master = "m1:8995"
		fsPath = "/data"
	)
	env := newPublishTestEnv(t, volume, fsPath, master)
	base, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	real := filepath.Join(base, "real")
	if err := os.MkdirAll(filepath.Join(real, "child"), 0755); err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(real, "target")

	var aliasTarget string
	for i := 0; i < 1000; i++ {
		alias := filepath.Join(base, fmt.Sprintf("alias-%d", i))
		if err := os.Symlink(filepath.Join(real, "child"), alias); err != nil {
			t.Fatal(err)
		}
		candidate := alias + "/../target"
		if targetLockStripe(candidate) != targetLockStripe(target) {
			aliasTarget = candidate
			break
		}
		if err := os.Remove(alias); err != nil {
			t.Fatal(err)
		}
	}
	if aliasTarget == "" {
		t.Fatal("failed to construct alias with a distinct raw lock stripe")
	}

	var inBind atomic.Bool
	bindStarted := make(chan struct{})
	releaseBind := make(chan struct{})
	inspectedAfterBind := make(chan struct{})
	var inspectOnce sync.Once
	env.n.targetBindMatchesFn = func(string, string, string, bool) (bool, error) {
		return false, nil
	}
	env.n.mountedInTable = func(string) (bool, error) {
		if inBind.Load() {
			inspectOnce.Do(func() { close(inspectedAfterBind) })
		}
		return false, nil
	}
	env.n.mkdirAllFn = func(path string, perm os.FileMode) error {
		return os.MkdirAll(path, perm)
	}
	env.n.bindMountFn = func(context.Context, string, string, bool) error {
		inBind.Store(true)
		close(bindStarted)
		<-releaseBind
		inBind.Store(false)
		return nil
	}

	publishDone := make(chan error, 1)
	go func() {
		_, err := env.n.NodePublishVolume(context.Background(), publishRequest(
			volume, target,
			map[string]string{"master-addrs": master, "fs-path": fsPath, "curvine-path": "/data/vol"},
		))
		publishDone <- err
	}()
	select {
	case <-bindStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("NodePublishVolume never reached its bind mount")
	}

	unpublishDone := make(chan error, 1)
	go func() {
		_, err := env.n.NodeUnpublishVolume(context.Background(), &csipb.NodeUnpublishVolumeRequest{
			VolumeId:   volume,
			TargetPath: aliasTarget,
		})
		unpublishDone <- err
	}()
	select {
	case <-inspectedAfterBind:
		close(releaseBind)
		<-publishDone
		<-unpublishDone
		t.Fatal("NodeUnpublishVolume inspected the target while an aliased publish held the target lock")
	case <-time.After(150 * time.Millisecond):
	}
	close(releaseBind)

	select {
	case err := <-publishDone:
		if err != nil {
			t.Fatalf("NodePublishVolume: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("NodePublishVolume did not finish after bind release")
	}
	select {
	case err := <-unpublishDone:
		if err != nil {
			t.Fatalf("NodeUnpublishVolume: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("NodeUnpublishVolume did not finish after target lock release")
	}
}
