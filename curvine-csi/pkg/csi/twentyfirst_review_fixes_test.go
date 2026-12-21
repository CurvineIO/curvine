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
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestSyncMountRuntimeDelayedAcrossInstancesPreservesNewerPID(t *testing.T) {
	client := newTestK8sClient()
	msA, err := NewMountState(client)
	if err != nil {
		t.Fatalf("NewMountState A: %v", err)
	}
	msB, err := NewMountState(client)
	if err != nil {
		t.Fatalf("NewMountState B: %v", err)
	}
	const (
		mnt     = "/mnt/runtime-generation-fence"
		cluster = "cluster-runtime-generation-fence"
		volume  = "vol-runtime-generation-fence"
	)
	info := &MountInfo{
		MntPath: mnt, ClusterID: cluster, FSPath: "/data", MasterAddrs: "m1:8995",
	}
	if err := msA.AddMount(info); err != nil {
		t.Fatalf("AddMount: %v", err)
	}
	added, token, err := msA.ensureStageVolume(info, volume, false)
	if err != nil || !added || token == 0 {
		t.Fatalf("ensureStageVolume A = (added=%v token=%d err=%v)", added, token, err)
	}
	if err := msB.RefreshMountsFromSecret(); err != nil {
		t.Fatalf("RefreshMountsFromSecret B: %v", err)
	}
	_, tokenB, err := msB.ensureStageVolume(info, volume, false)
	if err != nil || tokenB != token {
		t.Fatalf("ensureStageVolume B token = %d err=%v, want %d", tokenB, err, token)
	}

	staleGeneration := nextRuntimeGeneration()
	freshGeneration := nextRuntimeGeneration()
	if freshGeneration <= staleGeneration {
		t.Fatalf("runtime generations not ordered: fresh=%d stale=%d", freshGeneration, staleGeneration)
	}
	updated, err := msB.SyncMountRuntimeOwned(&MountInfo{
		MntPath: mnt, ClusterID: cluster, FSPath: "/data", MasterAddrs: "m1:8995", FusePID: 222,
	}, freshGeneration, volume, token)
	if err != nil || !updated {
		t.Fatalf("fresh SyncMountRuntimeOwned = (updated=%v err=%v)", updated, err)
	}
	updated, err = msA.SyncMountRuntimeOwned(&MountInfo{
		MntPath: mnt, ClusterID: cluster, FSPath: "/data", MasterAddrs: "m1:8995", FusePID: 111,
	}, staleGeneration, volume, token)
	if err != nil {
		t.Fatalf("delayed SyncMountRuntimeOwned: %v", err)
	}
	if updated {
		t.Fatal("delayed older runtime sync overwrote newer persisted generation")
	}

	reloaded := newTestMountStateFrom(t, client)
	mount, ok := reloaded.GetMount(mnt, cluster)
	if !ok {
		t.Fatal("mount state missing after delayed sync")
	}
	if mount.FusePID != 222 {
		t.Fatalf("persisted FusePID = %d, want 222", mount.FusePID)
	}
	if mount.runtimeGeneration != freshGeneration {
		t.Fatalf("persisted runtimeGeneration = %d, want %d", mount.runtimeGeneration, freshGeneration)
	}
	raw, err := encodeMounts(map[string]*MountInfo{getMountKey(mnt, cluster): mount})
	if err != nil {
		t.Fatalf("encodeMounts: %v", err)
	}
	decoded, err := decodeMounts(raw)
	if err != nil {
		t.Fatalf("decodeMounts: %v", err)
	}
	roundTrip, ok := decoded[getMountKey(mnt, cluster)]
	if !ok || roundTrip.runtimeGeneration != freshGeneration || roundTrip.FusePID != 222 {
		t.Fatalf("runtimeGeneration round-trip = %+v ok=%v", roundTrip, ok)
	}
}

func TestNodePublishImplicitStageCarriesTokenAcrossRestage(t *testing.T) {
	const (
		master = "m1:8995"
		fsPath = "/data"
		volume = "opaque-implicit-stage-restage"
	)
	ownerVolume := GenerateVolumeHandle(master, fsPath, "pvc-owner-implicit-stage")
	ms := newTestMountState(t)
	t.Setenv(EnvFuseStagingBaseDir, t.TempDir())
	useFakeFuseBinary(t)
	clusterID := GenerateClusterID(master)
	mnt := ComputeFuseMntPath(GenerateMountKeyWithFuseParams(master, fsPath, nil))
	if err := ms.AddMount(&MountInfo{
		MntPath:     mnt,
		ClusterID:   clusterID,
		FSPath:      fsPath,
		MasterAddrs: master,
		RefCount:    1,
		Volumes:     []string{ownerVolume},
	}); err != nil {
		t.Fatalf("AddMount: %v", err)
	}

	fm := newSeamFuseManager(ms)
	var spawned atomic.Bool
	fm.mountedInTable = func(string) (bool, error) { return spawned.Load(), nil }
	fm.processAliveFn = func(pid int) bool { return spawned.Load() && pid == 222 }
	fm.spawnFuseFn = func(_ context.Context, req fuseSpawnRequest) (*FuseProcess, error) {
		spawned.Store(true)
		return &FuseProcess{
			MntPath:     req.MntPath,
			ClusterID:   req.ClusterID,
			MasterAddrs: req.MasterAddrs,
			FSPath:      req.FSPath,
			PID:         222,
			StartTime:   "222",
		}, nil
	}

	statEntered := make(chan struct{})
	releaseStat := make(chan struct{})
	var statOnce, releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseStat) }) }
	defer release()
	var mkdirCalls, bindCalls atomic.Int32
	n := &nodeService{
		mountState:  ms,
		fuseManager: fm,
		publishOps:  newTestPublishOps(t),
		statPathFn: func(path string) (os.FileInfo, error) {
			statOnce.Do(func() { close(statEntered) })
			<-releaseStat
			return nil, &os.PathError{Op: "stat", Path: path, Err: syscall.ENOENT}
		},
		targetBindMatchesFn: func(string, string, string, bool) (bool, error) { return false, nil },
		mountedInTable:      func(string) (bool, error) { return false, nil },
		lazyUnmount:         func(string) error { return nil },
		mkdirAllFn: func(string, os.FileMode) error {
			mkdirCalls.Add(1)
			return nil
		},
		bindMountFn: func(context.Context, string, string, bool) error {
			bindCalls.Add(1)
			return nil
		},
	}
	target := filepath.Join(t.TempDir(), "target")
	publishDone := make(chan error, 1)
	go func() {
		_, err := n.NodePublishVolume(context.Background(), publishRequest(
			volume, target,
			map[string]string{"master-addrs": master, "fs-path": fsPath, "curvine-path": "/data/pending"},
		))
		publishDone <- err
	}()
	select {
	case <-statEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("NodePublishVolume did not reach sub-path stat")
	}
	before, ok := ms.GetMount(mnt, clusterID)
	if !ok {
		t.Fatal("implicit stage did not persist mount state")
	}
	tokenBefore := before.stageOwnershipToken(volume)
	if tokenBefore == 0 || !containsVolume(before.StageVolumes, volume) {
		t.Fatalf("implicit stage ownership missing: %+v", before)
	}

	msB, err := NewMountState(ms.client)
	if err != nil {
		t.Fatalf("NewMountState B: %v", err)
	}
	if err := msB.RefreshMountsFromSecret(); err != nil {
		t.Fatalf("RefreshMountsFromSecret B: %v", err)
	}
	cleanup, claim, err := msB.ReleaseVolumeForTeardown(mnt, clusterID, volume)
	if err != nil || cleanup || claim != "" {
		release()
		t.Fatalf("other-instance unstage = (cleanup=%v claim=%q err=%v), want shared mount kept", cleanup, claim, err)
	}
	if err := msB.EnsureStageVolume(&MountInfo{
		MntPath: mnt, ClusterID: clusterID, FSPath: fsPath, MasterAddrs: master, FusePID: 222,
	}, volume); err != nil {
		release()
		t.Fatalf("EnsureStageVolume B: %v", err)
	}
	restaged, ok := msB.GetMount(mnt, clusterID)
	if !ok {
		release()
		t.Fatal("restaged mount state missing")
	}
	tokenAfter := restaged.stageOwnershipToken(volume)
	if tokenAfter == 0 || tokenAfter == tokenBefore || !containsVolume(restaged.StageVolumes, volume) {
		release()
		t.Fatalf("restaged token = %d, want new token (previous=%d) with staged volume", tokenAfter, tokenBefore)
	}
	release()

	select {
	case err := <-publishDone:
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("NodePublishVolume error code = %v, want Unavailable (err=%v)", status.Code(err), err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("NodePublishVolume did not finish")
	}
	if mkdirCalls.Load() != 0 {
		t.Fatalf("superseded publish called mkdir %d time(s), want 0", mkdirCalls.Load())
	}
	if bindCalls.Load() != 0 {
		t.Fatalf("superseded publish called bind %d time(s), want 0", bindCalls.Load())
	}
	reloaded := newTestMountStateFrom(t, ms.client)
	mount, ok := reloaded.GetMount(mnt, clusterID)
	if !ok {
		t.Fatal("shared mount state disappeared after superseded publish")
	}
	if !containsVolume(mount.Volumes, ownerVolume) || len(mount.Volumes) != 1 {
		t.Fatalf("published volumes = %v, want [%s]", mount.Volumes, ownerVolume)
	}
	if !containsVolume(mount.StageVolumes, volume) || mount.stageOwnershipToken(volume) != tokenAfter {
		t.Fatalf("restaged reference changed: %+v, want token %d", mount, tokenAfter)
	}
}

func TestSharedSubPathWorkerKeepsDuplicatedRootAfterCallerReturns(t *testing.T) {
	if _, err := os.Stat("/proc/self/fd"); err != nil {
		t.Skip("/proc/self/fd unavailable")
	}
	root := filepath.Join(t.TempDir(), "mount")
	other := filepath.Join(t.TempDir(), "other")
	if err := os.MkdirAll(root, 0750); err != nil {
		t.Fatalf("MkdirAll root: %v", err)
	}
	if err := os.MkdirAll(other, 0750); err != nil {
		t.Fatalf("MkdirAll other: %v", err)
	}
	rootFd, err := openMountRootHandle(root)
	if err != nil {
		t.Fatalf("openMountRootHandle: %v", err)
	}
	var closedRoot, closedRecycled bool
	recycled := -1
	defer func() {
		if !closedRoot {
			_ = unix.Close(rootFd)
		}
		if recycled >= 0 && !closedRecycled {
			_ = unix.Close(recycled)
		}
	}()

	n := &nodeService{subPathTimeout: 30 * time.Millisecond}
	entered := make(chan int, 1)
	releaseWorker := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseWorker) }) }
	defer release()
	workerResult := make(chan error, 1)
	done := make(chan error, 1)
	go func() {
		done <- n.runSubPathOpWithRoot(context.Background(), "mount-key", 1, "mkdir-all", "/mount/vol", rootFd, func(workerFd int) error {
			entered <- workerFd
			<-releaseWorker
			info, err := os.Stat(procFDPath(workerFd))
			if err != nil {
				workerResult <- err
				return err
			}
			rootInfo, err := os.Stat(root)
			if err != nil {
				workerResult <- err
				return err
			}
			if !os.SameFile(rootInfo, info) {
				err := fmt.Errorf("worker fd %d no longer refers to mount root", workerFd)
				workerResult <- err
				return err
			}
			err = unix.Mkdirat(workerFd, "vol", 0750)
			workerResult <- err
			return err
		})
	}()

	var workerFd int
	select {
	case workerFd = <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("shared sub-path worker did not start")
	}
	select {
	case err := <-done:
		if !errors.Is(err, errSubPathOperationTimeout) {
			t.Fatalf("runSubPathOpWithRoot error = %v, want timeout", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("runSubPathOpWithRoot did not time out")
	}
	if workerFd == rootFd {
		t.Fatalf("worker reused caller root fd %d", rootFd)
	}
	if err := unix.Close(rootFd); err != nil {
		t.Fatalf("close caller root fd: %v", err)
	}
	closedRoot = true
	for i := 0; i < 64; i++ {
		fd, openErr := openMountRootHandle(other)
		if openErr != nil {
			t.Fatalf("recycle caller fd: %v", openErr)
		}
		if fd == rootFd {
			recycled = fd
			break
		}
		_ = unix.Close(fd)
	}
	if recycled < 0 {
		t.Fatal("could not recycle caller root fd number")
	}
	release()
	if err := <-workerResult; err != nil {
		t.Fatalf("shared sub-path worker: %v", err)
	}
	waitSubPathOpsEmpty(t, n)
	if info, err := os.Stat(filepath.Join(root, "vol")); err != nil || !info.IsDir() {
		t.Fatalf("worker did not create directory under pinned root: info=%v err=%v", info, err)
	}
	if _, err := os.Stat(filepath.Join(other, "vol")); !os.IsNotExist(err) {
		t.Fatalf("worker created directory under recycled path: %v", err)
	}
	if err := unix.Fstat(workerFd, &unix.Stat_t{}); !errors.Is(err, unix.EBADF) {
		t.Fatalf("worker root fd after completion = %v, want EBADF", err)
	}
	if err := unix.Close(recycled); err != nil {
		t.Fatalf("close recycled fd: %v", err)
	}
	closedRecycled = true
}

func TestSharedPublishSourceWorkerKeepsDuplicatedRootAfterCallerReturns(t *testing.T) {
	if _, err := os.Stat("/proc/self/fd"); err != nil {
		t.Skip("/proc/self/fd unavailable")
	}
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "vol"), 0750); err != nil {
		t.Fatalf("MkdirAll source: %v", err)
	}
	other := filepath.Join(t.TempDir(), "other")
	if err := os.MkdirAll(other, 0750); err != nil {
		t.Fatalf("MkdirAll other: %v", err)
	}
	rootFd, err := openMountRootHandle(root)
	if err != nil {
		t.Fatalf("openMountRootHandle: %v", err)
	}
	var closedRoot, closedRecycled bool
	recycled := -1
	defer func() {
		if !closedRoot {
			_ = unix.Close(rootFd)
		}
		if recycled >= 0 && !closedRecycled {
			_ = unix.Close(recycled)
		}
	}()

	n := &nodeService{subPathTimeout: 30 * time.Millisecond}
	entered := make(chan int, 1)
	releaseWorker := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseWorker) }) }
	defer release()
	workerResult := make(chan error, 1)
	observedSource := make(chan *publishSource, 1)
	done := make(chan error, 1)
	go func() {
		_, err := n.runPublishSourceOpWithRoot(context.Background(), "mount-key", 1, "resolve", "/vol", rootFd, func(workerFd int) (*publishSource, error) {
			entered <- workerFd
			<-releaseWorker
			info, err := os.Stat(procFDPath(workerFd))
			if err != nil {
				workerResult <- err
				return nil, err
			}
			rootInfo, err := os.Stat(root)
			if err != nil {
				workerResult <- err
				return nil, err
			}
			if !os.SameFile(rootInfo, info) {
				err := fmt.Errorf("worker fd %d no longer refers to mount root", workerFd)
				workerResult <- err
				return nil, err
			}
			srcFd, resolvedRoot, err := openPublishSourceBeneath(workerFd, "vol")
			if err != nil {
				workerResult <- err
				return nil, err
			}
			if resolvedRoot != "/vol" {
				_ = unix.Close(srcFd)
				err := fmt.Errorf("resolved root = %q, want /vol", resolvedRoot)
				workerResult <- err
				return nil, err
			}
			source := newPinnedPublishSource(srcFd, resolvedRoot)
			observedSource <- source
			workerResult <- nil
			return source, nil
		})
		done <- err
	}()

	var workerFd int
	select {
	case workerFd = <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("shared publish source worker did not start")
	}
	select {
	case err := <-done:
		if !errors.Is(err, errSubPathOperationTimeout) {
			t.Fatalf("runPublishSourceOpWithRoot error = %v, want timeout", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("runPublishSourceOpWithRoot did not time out")
	}
	if workerFd == rootFd {
		t.Fatalf("worker reused caller root fd %d", rootFd)
	}
	if err := unix.Close(rootFd); err != nil {
		t.Fatalf("close caller root fd: %v", err)
	}
	closedRoot = true
	for i := 0; i < 64; i++ {
		fd, openErr := openMountRootHandle(other)
		if openErr != nil {
			t.Fatalf("recycle caller fd: %v", openErr)
		}
		if fd == rootFd {
			recycled = fd
			break
		}
		_ = unix.Close(fd)
	}
	if recycled < 0 {
		t.Fatal("could not recycle caller root fd number")
	}
	release()
	if err := <-workerResult; err != nil {
		t.Fatalf("shared publish source worker: %v", err)
	}
	waitSubPathOpsEmpty(t, n)
	source := <-observedSource
	if source.pinned() {
		t.Fatal("abandoned source handle stayed pinned after worker completion")
	}
	if source.bindPath() != "" {
		t.Fatalf("abandoned source bindPath = %q, want empty", source.bindPath())
	}
	if err := unix.Fstat(workerFd, &unix.Stat_t{}); !errors.Is(err, unix.EBADF) {
		t.Fatalf("worker root fd after completion = %v, want EBADF", err)
	}
	if err := unix.Close(recycled); err != nil {
		t.Fatalf("close recycled fd: %v", err)
	}
	closedRecycled = true
}

func TestPinMountRootRejectsMissingMountIDInProduction(t *testing.T) {
	dir := t.TempDir()
	n := &nodeService{}
	fd, mountID, err := n.pinMountRoot(dir)
	if fd >= 0 {
		_ = unix.Close(fd)
	}
	if err == nil {
		t.Fatalf("pinMountRoot(%s) = (fd=%d id=%q), want error for non-mount path", dir, fd, mountID)
	}
	if fd != -1 || mountID != "" {
		t.Fatalf("rejected pinMountRoot result = (fd=%d id=%q), want (-1, \"\")", fd, mountID)
	}

	rootFd, err := openMountRootHandle(dir)
	if err != nil {
		t.Fatalf("openMountRootHandle: %v", err)
	}
	defer unix.Close(rootFd)
	if err := verifyPinnedMountRoot(rootFd, "", dir); !errors.Is(err, errStageOwnershipLost) {
		t.Fatalf("verifyPinnedMountRoot with empty mount ID = %v, want errStageOwnershipLost", err)
	}
}

func waitSubPathOpsEmpty(t *testing.T, n *nodeService) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		n.subPathOpsMu.Lock()
		active := len(n.subPathOps)
		n.subPathOpsMu.Unlock()
		if active == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d shared sub-path operation(s) stayed registered", active)
		}
		time.Sleep(time.Millisecond)
	}
}
