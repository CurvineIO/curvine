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
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestLockTargetUsesFixedStripes(t *testing.T) {
	base, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	stripes := make(map[int]string)
	var pathA, pathB string
	for i := 0; i < 10000; i++ {
		path := filepath.Join(base, fmt.Sprintf("pod-%d", i), "volumes", "vol")
		stripe := targetLockStripe(path)
		if stripe < 0 || stripe >= targetLockStripeCount {
			t.Fatalf("targetLockStripe(%q) = %d, out of range", path, stripe)
		}
		if stripe != targetLockStripe(path) {
			t.Fatalf("targetLockStripe(%q) is not deterministic", path)
		}
		if prev, ok := stripes[stripe]; ok {
			pathA, pathB = prev, path
			break
		}
		stripes[stripe] = path
	}
	if pathA == "" || pathB == "" {
		t.Fatal("failed to find two paths sharing a target lock stripe")
	}

	var n nodeService
	unlockA, err := n.lockTarget(context.Background(), pathA)
	if err != nil {
		t.Fatalf("lockTarget(%q): %v", pathA, err)
	}
	waitCtx, cancelWait := context.WithTimeout(context.Background(), 80*time.Millisecond)
	defer cancelWait()
	unlockB, err := n.lockTarget(waitCtx, pathB)
	if err == nil {
		unlockB()
		t.Fatal("targets sharing a stripe acquired their lock concurrently")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("lockTarget(%q) while stripe held error = %v, want deadline exceeded", pathB, err)
	}
	unlockA()
	unlockB, err = n.lockTarget(context.Background(), pathB)
	if err != nil {
		t.Fatalf("lockTarget(%q) after release: %v", pathB, err)
	}
	unlockB()
}

func TestNodeUnstageWaitsForMountLifecycleLock(t *testing.T) {
	ms := newTestMountState(t)
	const (
		mnt     = "/mnt/shared"
		cluster = "cluster-lock"
		volume  = "opaque-lock-vol"
	)
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FSPath: "/data", FusePID: 11}); err != nil {
		t.Fatal(err)
	}
	if err := ms.AddStageVolume(mnt, cluster, volume); err != nil {
		t.Fatal(err)
	}
	fm := newSeamFuseManager(ms)
	fm.processes[getProcessKey(mnt, cluster)] = &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 11}
	var unmounts int32
	fm.lazyUnmount = func(string) error {
		atomic.AddInt32(&unmounts, 1)
		return nil
	}
	n := &nodeService{mountState: ms, fuseManager: fm}

	unlockLifecycle, err := acquireCrossProcessLock(context.Background(), "lifecycle", mountLifecycleKey(mnt, cluster))
	if err != nil {
		t.Fatalf("acquire lifecycle lock: %v", err)
	}
	waitCtx, cancelWait := context.WithTimeout(context.Background(), 80*time.Millisecond)
	defer cancelWait()
	_, err = n.NodeUnstageVolume(waitCtx, &csipb.NodeUnstageVolumeRequest{VolumeId: volume})
	if status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("NodeUnstageVolume while lifecycle lock held code = %v, want DeadlineExceeded (err=%v)", status.Code(err), err)
	}
	if got := atomic.LoadInt32(&unmounts); got != 0 {
		t.Fatalf("unstage bypassed lifecycle lock: unmounts=%d", got)
	}
	if mount, ok := ms.GetMount(mnt, cluster); !ok || len(mount.StageVolumes) != 1 {
		t.Fatalf("unstage mutated state while lock held: %+v ok=%v", mount, ok)
	}

	unlockLifecycle()
	done := make(chan error, 1)
	go func() {
		_, err := n.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: volume})
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("NodeUnstageVolume: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("NodeUnstageVolume did not proceed after lock release")
	}
	if got := atomic.LoadInt32(&unmounts); got != 1 {
		t.Fatalf("unmounts = %d, want 1", got)
	}
	if _, ok := ms.GetMount(mnt, cluster); ok {
		t.Fatal("mount state remained after last unstage")
	}
}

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

	bindStarted := make(chan struct{})
	releaseBind := make(chan struct{})
	var unmountCalls atomic.Int32
	env.n.targetBindMatchesFn = func(string, string, string, bool) (bool, error) {
		return false, nil
	}
	env.n.mountedInTable = func(string) (bool, error) {
		return false, nil
	}
	env.n.lazyUnmount = func(string) error {
		unmountCalls.Add(1)
		return nil
	}
	env.n.mkdirAllFn = func(path string, perm os.FileMode) error {
		return os.MkdirAll(path, perm)
	}
	env.n.bindMountFn = func(context.Context, string, string, bool) error {
		close(bindStarted)
		<-releaseBind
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

	waitCtx, cancelWait := context.WithTimeout(context.Background(), 80*time.Millisecond)
	defer cancelWait()
	_, err = env.n.NodeUnpublishVolume(waitCtx, &csipb.NodeUnpublishVolumeRequest{
		VolumeId:   volume,
		TargetPath: aliasTarget,
	})
	if status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("NodeUnpublishVolume while aliased target lock held code = %v, want DeadlineExceeded (err=%v)", status.Code(err), err)
	}
	if got := unmountCalls.Load(); got != 0 {
		t.Fatalf("unmount calls = %d, want 0 while aliased target lock held", got)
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
	if _, err := env.n.NodeUnpublishVolume(context.Background(), &csipb.NodeUnpublishVolumeRequest{
		VolumeId:   volume,
		TargetPath: aliasTarget,
	}); err != nil {
		t.Fatalf("NodeUnpublishVolume after target lock release: %v", err)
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

func TestCrossInstanceTargetLockSerializesPublishAndUnpublish(t *testing.T) {
	root := t.TempDir()
	t.Setenv(EnvCSILockDir, root)
	t.Setenv(EnvFuseStagingBaseDir, root)
	target := filepath.Join(root, "target")
	nA := &nodeService{}
	nB := &nodeService{}

	unlockA, err := nA.lockTarget(context.Background(), target)
	if err != nil {
		t.Fatalf("lockTarget A: %v", err)
	}

	waitCtx, cancelWait := context.WithTimeout(context.Background(), 80*time.Millisecond)
	defer cancelWait()
	if _, err := nB.lockTarget(waitCtx, target); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("second instance lockTarget error = %v, want deadline exceeded", err)
	}

	unpublishCtx, cancelUnpublish := context.WithTimeout(context.Background(), 80*time.Millisecond)
	defer cancelUnpublish()
	if _, err := nB.NodeUnpublishVolume(unpublishCtx, &csipb.NodeUnpublishVolumeRequest{
		VolumeId: "vol-cross-instance-target", TargetPath: target,
	}); status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("NodeUnpublish while peer holds target lock code = %v, want DeadlineExceeded (err=%v)",
			status.Code(err), err)
	}

	unlockA()

	lockCtx, cancelLock := context.WithTimeout(context.Background(), time.Second)
	defer cancelLock()
	unlockB, err := nB.lockTarget(lockCtx, target)
	if err != nil {
		t.Fatalf("lockTarget B after release: %v", err)
	}
	unlockB()
}
