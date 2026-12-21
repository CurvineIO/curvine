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
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

func TestStageOwnershipTransferRejectsStalePendingRollback(t *testing.T) {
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
		mnt     = "/mnt/stage-ownership-transfer"
		cluster = "cluster-stage-transfer"
		volume  = "vol-shared-stage"
	)
	info := &MountInfo{MntPath: mnt, ClusterID: cluster, FSPath: "/data", MasterAddrs: "m1:8995"}

	_, tokenA, err := msA.ensureStageVolume(info, volume, false)
	if err != nil || tokenA == 0 {
		t.Fatalf("pending ensure on A = (token=%d, err=%v)", tokenA, err)
	}
	if err := msB.EnsureStageVolume(info, volume); err != nil {
		t.Fatalf("EnsureStageVolume on B: %v", err)
	}
	mountB, ok := msB.GetMount(mnt, cluster)
	if !ok {
		t.Fatal("mount missing after stage claim on B")
	}
	tokenB := mountB.StageOwnership[volume]
	if tokenB == 0 || tokenB == tokenA {
		t.Fatalf("stage ownership token = %d, want fresh token distinct from %d", tokenB, tokenA)
	}

	// A still has the old token in memory. Its delayed rollback must not
	// resurrect that token over B's persisted confirmation.
	matched, cleanup, claim, err := msA.ReleaseStageVolumeForTeardown(mnt, cluster, volume, tokenA)
	if err != nil {
		t.Fatalf("stale ReleaseStageVolumeForTeardown: %v", err)
	}
	if matched || cleanup || claim != "" {
		t.Fatalf("stale rollback = (matched=%v cleanup=%v claim=%q), want no-op", matched, cleanup, claim)
	}
	mountB, ok = msB.GetMount(mnt, cluster)
	if !ok || !containsVolume(mountB.StageVolumes, volume) || mountB.StageOwnership[volume] != tokenB {
		t.Fatalf("stale rollback changed confirmed stage ownership: %+v ok=%v", mountB, ok)
	}

	reloaded := newTestMountStateFrom(t, client)
	persisted, ok := reloaded.GetMount(mnt, cluster)
	if !ok || persisted.StageOwnership[volume] != tokenB {
		t.Fatalf("persisted stage ownership = %+v ok=%v, want token %d", persisted, ok, tokenB)
	}

	matched, cleanup, claim, err = msB.ReleaseStageVolumeForTeardown(mnt, cluster, volume, tokenB)
	if err != nil {
		t.Fatalf("current ReleaseStageVolumeForTeardown: %v", err)
	}
	if !matched || !cleanup || claim == "" {
		t.Fatalf("current rollback = (matched=%v cleanup=%v claim=%q), want claimed teardown", matched, cleanup, claim)
	}
}

func TestTeardownClaimExcludesOtherInstanceAndRecoversAbandonedOwner(t *testing.T) {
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
		mnt     = "/mnt/claim-owner"
		cluster = "cluster-claim-owner"
	)
	base := time.Unix(1700000000, 0)
	msA.nowFn = func() time.Time { return base }
	msB.nowFn = func() time.Time { return base.Add(teardownClaimLease + time.Second) }

	if err := msA.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster}); err != nil {
		t.Fatalf("AddMount: %v", err)
	}
	if err := msA.AddVolume(mnt, cluster, "vol-a"); err != nil {
		t.Fatalf("AddVolume: %v", err)
	}
	cleanup, claimA, err := msA.ReleaseVolumeForTeardown(mnt, cluster, "vol-a")
	if err != nil || !cleanup || claimA == "" {
		t.Fatalf("release on A = (cleanup=%v claim=%q err=%v)", cleanup, claimA, err)
	}

	// A live owner's fence cannot be reused by another instance.
	msB.nowFn = func() time.Time { return base.Add(time.Second) }
	if _, _, err := msB.ReleaseVolumeForTeardown(mnt, cluster, "vol-a"); !errors.Is(err, errMountTeardownActive) {
		t.Fatalf("overlapping release error = %v, want errMountTeardownActive", err)
	}
	if err := msB.CheckTeardownClaim(mnt, cluster, claimA); !errors.Is(err, errMountTeardownFenced) {
		t.Fatalf("other instance CheckTeardownClaim = %v, want errMountTeardownFenced", err)
	}

	// A retry by the same owner gets a fresh fencing token.
	cleanup, claimA2, err := msA.ReleaseVolumeForTeardown(mnt, cluster, "vol-a")
	if err != nil || !cleanup || claimA2 == "" || claimA2 == claimA {
		t.Fatalf("owner retry = (cleanup=%v claim=%q prev=%q err=%v)", cleanup, claimA2, claimA, err)
	}
	if err := msA.CheckTeardownClaim(mnt, cluster, claimA); !errors.Is(err, errMountTeardownFenced) {
		t.Fatalf("superseded owner token error = %v, want errMountTeardownFenced", err)
	}
	if err := msA.CheckTeardownClaim(mnt, cluster, claimA2); err != nil {
		t.Fatalf("current owner token check: %v", err)
	}

	// An expired lease can be taken over by another instance.
	msB.nowFn = func() time.Time { return base.Add(teardownClaimLease + time.Second) }
	cleanup, claimB, err := msB.ReleaseVolumeForTeardown(mnt, cluster, "vol-a")
	if err != nil || !cleanup || claimB == "" || claimB == claimA2 {
		t.Fatalf("abandoned-owner takeover = (cleanup=%v claim=%q err=%v)", cleanup, claimB, err)
	}
	if err := msA.CheckTeardownClaim(mnt, cluster, claimA2); !errors.Is(err, errMountTeardownFenced) {
		t.Fatalf("fenced owner check after takeover = %v, want errMountTeardownFenced", err)
	}
	if err := msB.RemoveMountIfClaimed(mnt, cluster, claimB); err != nil {
		t.Fatalf("RemoveMountIfClaimed(B): %v", err)
	}
	if _, ok := msB.GetMount(mnt, cluster); ok {
		t.Fatal("mount survived takeover teardown")
	}
}

func TestStopFuseProcessFencedSkipsCompletedAndReplacementMounts(t *testing.T) {
	ms := newTestMountState(t)
	const (
		mnt     = "/mnt/stop-fence"
		cluster = "cluster-stop-fence"
	)
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FusePID: 11}); err != nil {
		t.Fatalf("AddMount: %v", err)
	}
	if err := ms.AddVolume(mnt, cluster, "vol-a"); err != nil {
		t.Fatalf("AddVolume: %v", err)
	}
	cleanup, claim, err := ms.ReleaseVolumeForTeardown(mnt, cluster, "vol-a")
	if err != nil || !cleanup || claim == "" {
		t.Fatalf("ReleaseVolumeForTeardown = (cleanup=%v claim=%q err=%v)", cleanup, claim, err)
	}
	fm := newSeamFuseManager(ms)
	key := getProcessKey(mnt, cluster)
	fm.processes[key] = &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 11, StartTime: "11"}
	var unmountCalls atomic.Int32
	fm.lazyUnmount = func(string) error {
		unmountCalls.Add(1)
		return nil
	}

	// Completed teardown (missing record) is a no-op before destructive work.
	if err := ms.RemoveMountIfClaimed(mnt, cluster, claim); err != nil {
		t.Fatalf("RemoveMountIfClaimed: %v", err)
	}
	if err := fm.StopFuseProcessFenced(mnt, cluster, claim); err != nil {
		t.Fatalf("StopFuseProcessFenced completed: %v", err)
	}
	if unmountCalls.Load() != 0 {
		t.Fatalf("completed teardown called lazyUnmount %d time(s)", unmountCalls.Load())
	}
	if _, ok := fm.GetFuseProcess(mnt, cluster); !ok {
		t.Fatal("completed teardown no-op removed local process entry")
	}

	// A replacement mount created after completion must not be touched by a
	// delayed Stop carrying the old claim.
	msB, err := NewMountState(ms.client)
	if err != nil {
		t.Fatalf("NewMountState B: %v", err)
	}
	if err := msB.EnsureStageVolume(&MountInfo{
		MntPath: mnt, ClusterID: cluster, FSPath: "/data", MasterAddrs: "m1:8995",
	}, "vol-new"); err != nil {
		t.Fatalf("EnsureStageVolume replacement: %v", err)
	}
	if err := fm.StopFuseProcessFenced(mnt, cluster, claim); !errors.Is(err, errMountTeardownFenced) {
		t.Fatalf("delayed Stop error = %v, want errMountTeardownFenced", err)
	}
	if unmountCalls.Load() != 0 {
		t.Fatalf("delayed Stop called lazyUnmount %d time(s)", unmountCalls.Load())
	}
	if mount, ok := msB.GetMount(mnt, cluster); !ok || !containsVolume(mount.StageVolumes, "vol-new") {
		t.Fatalf("replacement mount changed by delayed Stop: %+v ok=%v", mount, ok)
	}
}

func TestNodeUnstageReadsLatestSecretForOtherInstanceStage(t *testing.T) {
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
		mnt      = "/mnt/latest-unstage"
		cluster  = "cluster-latest-unstage"
		volumeID = "opaque-staged-by-b"
	)
	if _, ok := msA.FindMountForVolume(volumeID); ok {
		t.Fatal("test precondition: instance A cache already has volume")
	}
	if err := msB.EnsureStageVolume(&MountInfo{
		MntPath: mnt, ClusterID: cluster, FSPath: "/data", MasterAddrs: "m1:8995",
	}, volumeID); err != nil {
		t.Fatalf("EnsureStageVolume on B: %v", err)
	}

	fm := newSeamFuseManager(msA)
	var unmountCalls atomic.Int32
	fm.lazyUnmount = func(string) error {
		unmountCalls.Add(1)
		return nil
	}
	nodeA := &nodeService{mountState: msA, fuseManager: fm}
	if _, err := nodeA.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: volumeID}); err != nil {
		t.Fatalf("NodeUnstageVolume with stale cache: %v", err)
	}
	if unmountCalls.Load() != 1 {
		t.Fatalf("lazyUnmount calls = %d, want 1", unmountCalls.Load())
	}
	reloaded := newTestMountStateFrom(t, client)
	if _, ok := reloaded.GetMount(mnt, cluster); ok {
		t.Fatal("Unstage on stale-cache instance left other instance's mount behind")
	}
}

func TestNodeUnstageReturnsUnavailableWhenLatestSecretReadFails(t *testing.T) {
	client := newTestK8sClient()
	ms, err := NewMountState(client)
	if err != nil {
		t.Fatalf("NewMountState: %v", err)
	}
	const (
		mnt     = "/mnt/secret-read-failure"
		cluster = "cluster-secret-read-failure"
	)
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster}); err != nil {
		t.Fatalf("AddMount: %v", err)
	}
	if err := ms.AddVolume(mnt, cluster, "opaque-read-failure"); err != nil {
		t.Fatalf("AddVolume: %v", err)
	}
	fakeClient, ok := client.clientset.(*fake.Clientset)
	if !ok {
		t.Fatal("test client is not a fake clientset")
	}
	fakeClient.PrependReactor("get", "secrets", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("injected secret read failure")
	})
	fm := newSeamFuseManager(ms)
	fm.lazyUnmount = func(string) error {
		t.Fatal("lazyUnmount called although latest Secret read failed")
		return nil
	}
	node := &nodeService{mountState: ms, fuseManager: fm}
	_, err = node.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: "opaque-read-failure"})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("NodeUnstageVolume error = %v (code %v), want Unavailable", err, status.Code(err))
	}
	if mount, ok := ms.GetMount(mnt, cluster); !ok || !containsVolume(mount.Volumes, "opaque-read-failure") {
		t.Fatalf("failed refresh changed mount ownership: %+v ok=%v", mount, ok)
	}
}

func TestNodePublishRetryResumesFailedRollbackTeardown(t *testing.T) {
	const (
		master = "m1:8995"
		fsPath = "/data"
	)
	t.Setenv(EnvFuseStagingBaseDir, t.TempDir())
	useFakeFuseBinary(t)
	ownerVolume := GenerateVolumeHandle(master, fsPath, "pvc-owner-resume-teardown")
	const pendingVolume = "opaque-pending-resume-teardown"
	statEntered := make(chan struct{})
	releaseStat := make(chan struct{})
	var (
		statOnce    sync.Once
		releaseOnce sync.Once
	)
	release := func() { releaseOnce.Do(func() { close(releaseStat) }) }
	defer release()
	var bindCalls atomic.Int32
	ms, fm, n, mnt := newHealthySharedPublishNode(t, ownerVolume, master, fsPath, func(string) (os.FileInfo, error) {
		statOnce.Do(func() { close(statEntered) })
		<-releaseStat
		return nil, errors.New("forced stat failure")
	}, &bindCalls)
	clusterID := GenerateClusterID(master)
	target := filepath.Join(t.TempDir(), "target")

	publishDone := make(chan error, 1)
	go func() {
		_, err := n.NodePublishVolume(context.Background(), publishRequest(
			pendingVolume, target,
			map[string]string{"master-addrs": master, "fs-path": fsPath, "curvine-path": "/data/pending"},
		))
		publishDone <- err
	}()
	select {
	case <-statEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("NodePublishVolume did not reach sub-path I/O")
	}

	if _, err := n.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: ownerVolume}); err != nil {
		release()
		t.Fatalf("NodeUnstageVolume(owner): %v", err)
	}
	fm.killPIDFn = func(int) error { return errors.New("forced kill failure") }

	release()
	select {
	case err := <-publishDone:
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("first NodePublishVolume error code = %v, want Unavailable (err=%v)", status.Code(err), err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("first NodePublishVolume did not finish")
	}
	mount, ok := ms.GetMount(mnt, clusterID)
	if !ok || mount.TeardownClaim == "" {
		t.Fatalf("failed rollback did not leave teardown claim: %+v ok=%v", mount, ok)
	}

	// Repair the stop path and retry Publish. It must resume the claimed
	// teardown, restage, and complete instead of failing with teardown-active.
	fm.killPIDFn = func(int) error { return nil }
	fm.processAliveFn = func(pid int) bool { return pid == 11 || pid == 123 }
	var mounted atomic.Bool
	mounted.Store(true)
	fm.mountedInTable = func(string) (bool, error) { return mounted.Load(), nil }
	fm.lazyUnmount = func(string) error {
		mounted.Store(false)
		return nil
	}
	var spawned atomic.Int32
	fm.spawnFuseFn = func(_ context.Context, req fuseSpawnRequest) (*FuseProcess, error) {
		spawned.Add(1)
		mounted.Store(true)
		return &FuseProcess{
			MntPath:     req.MntPath,
			ClusterID:   req.ClusterID,
			MasterAddrs: req.MasterAddrs,
			FSPath:      req.FSPath,
			PID:         123,
			StartTime:   "123",
		}, nil
	}
	n.statPathFn = func(path string) (os.FileInfo, error) {
		if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
			return nil, err
		}
		if err := os.MkdirAll(path, 0755); err != nil {
			return nil, err
		}
		return os.Stat(path)
	}
	if _, err := n.NodePublishVolume(context.Background(), publishRequest(
		pendingVolume, target,
		map[string]string{"master-addrs": master, "fs-path": fsPath, "curvine-path": "/data/pending"},
	)); err != nil {
		t.Fatalf("retried NodePublishVolume: %v", err)
	}
	if spawned.Load() != 1 {
		t.Fatalf("FUSE spawn calls = %d, want 1", spawned.Load())
	}
	mount, ok = ms.GetMount(mnt, clusterID)
	if !ok || mount.TeardownClaim != "" {
		t.Fatalf("retry left teardown claim or missing mount: %+v ok=%v", mount, ok)
	}
	if !containsVolume(mount.Volumes, pendingVolume) {
		t.Fatalf("retried publish did not promote volume: %+v", mount)
	}
	if proc, ok := fm.GetFuseProcess(mnt, clusterID); !ok || proc.PID != 123 {
		t.Fatalf("retry FUSE process = %+v ok=%v, want PID 123", proc, ok)
	}
}
