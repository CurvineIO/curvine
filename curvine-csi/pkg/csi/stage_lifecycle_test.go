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
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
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
	fakeClient.PrependReactor("get", "secrets", func(ktesting.Action) (bool, runtime.Object, error) {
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

func TestNodeUnstageWaitsForStageFirstOwnershipPersistence(t *testing.T) {
	ms := newTestMountState(t)
	t.Setenv(EnvFuseStagingBaseDir, t.TempDir())
	useFakeFuseBinary(t)
	fm := newSeamFuseManager(ms)
	var spawnCalls atomic.Int32
	fm.spawnFuseFn = func(_ context.Context, req fuseSpawnRequest) (*FuseProcess, error) {
		spawnCalls.Add(1)
		return &FuseProcess{
			MntPath:     req.MntPath,
			ClusterID:   req.ClusterID,
			MasterAddrs: req.MasterAddrs,
			FSPath:      req.FSPath,
			PID:         222,
			StartTime:   "222",
		}, nil
	}
	n := &nodeService{mountState: ms, fuseManager: fm}

	const (
		volumeID = "opaque-stage-unstage-persistence-race"
		master   = "m1:8995"
		fsPath   = "/data"
	)
	clientset, ok := ms.client.clientset.(*fake.Clientset)
	if !ok {
		t.Fatal("expected fake clientset")
	}
	entered := make(chan struct{})
	releaseWrite := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseWrite) }) }
	defer release()
	var blockOnce atomic.Bool
	clientset.PrependReactor("create", "secrets", func(ktesting.Action) (bool, runtime.Object, error) {
		if blockOnce.CompareAndSwap(false, true) {
			close(entered)
			<-releaseWrite
		}
		return false, nil, nil
	})

	stageReq := &csipb.NodeStageVolumeRequest{
		VolumeId:          volumeID,
		StagingTargetPath: t.TempDir(),
		VolumeContext: map[string]string{
			"master-addrs": master,
			"fs-path":      fsPath,
			"curvine-path": "/data/pvc-a",
		},
	}
	stageDone := make(chan error, 1)
	go func() {
		_, err := n.NodeStageVolume(context.Background(), stageReq)
		stageDone <- err
	}()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("NodeStageVolume did not reach its first ownership persistence write")
	}

	unstageDone := make(chan error, 1)
	go func() {
		_, err := n.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: volumeID})
		unstageDone <- err
	}()
	select {
	case err := <-unstageDone:
		t.Fatalf("NodeUnstageVolume returned %v while the first Stage ownership write was still blocked", err)
	case <-time.After(150 * time.Millisecond):
	}

	release()
	select {
	case err := <-stageDone:
		if err != nil {
			t.Fatalf("NodeStageVolume: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("NodeStageVolume did not finish after ownership write release")
	}
	select {
	case err := <-unstageDone:
		if err != nil {
			t.Fatalf("NodeUnstageVolume: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("NodeUnstageVolume did not run after Stage completed")
	}
	if got := spawnCalls.Load(); got != 1 {
		t.Fatalf("spawn calls = %d, want 1", got)
	}
	if _, ok := ms.FindMountForVolume(volumeID); ok {
		t.Fatal("mount ownership survived unstage after stage persistence")
	}
	mnt := ComputeFuseMntPath(GenerateMountKeyWithFuseParams(master, fsPath, nil))
	clusterID := GenerateClusterID(master)
	if _, ok := fm.GetFuseProcess(mnt, clusterID); ok {
		t.Fatal("FUSE process survived unstage after stage persistence")
	}
}

func TestStageVolumeLockedSkipsFuseRootMkdir(t *testing.T) {
	ms := newTestMountState(t)
	mnt := t.TempDir()
	const master = "m1:8995"
	cluster := GenerateClusterID(master)
	if err := ms.AddMount(&MountInfo{
		MntPath: mnt, ClusterID: cluster, FSPath: "/data", MasterAddrs: master, FusePID: 11,
	}); err != nil {
		t.Fatal(err)
	}
	fm := newSeamFuseManager(ms)
	key := getProcessKey(mnt, cluster)
	fm.processes[key] = &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 11, StartTime: "11"}
	fm.processAliveFn = func(pid int) bool { return pid == 11 }
	fm.mountedInTable = func(string) (bool, error) { return true, nil }
	fm.probeMountRootFn = func(string) error { return nil }

	var mkdirCalls atomic.Int32
	n := &nodeService{
		mountState:  ms,
		fuseManager: fm,
		mkdirAllFn: func(path string, perm os.FileMode) error {
			mkdirCalls.Add(1)
			return fmt.Errorf("unexpected mkdir for FUSE root %s", path)
		},
	}
	if _, _, err := n.stageVolumeLocked(context.Background(), "req-root", "72b342c5@/data@vol-root", master, "/data", nil, mnt, cluster, mnt, true); err != nil {
		t.Fatalf("stageVolumeLocked(FUSE root): %v", err)
	}
	if got := mkdirCalls.Load(); got != 0 {
		t.Fatalf("FUSE root mkdir called %d time(s), want 0", got)
	}

	stagePath := filepath.Join(t.TempDir(), "stage")
	n.mkdirAllFn = func(path string, perm os.FileMode) error {
		mkdirCalls.Add(1)
		return os.MkdirAll(path, perm)
	}
	if _, _, err := n.stageVolumeLocked(context.Background(), "req-stage", "72b342c5@/data@vol-stage", master, "/data", nil, mnt, cluster, stagePath, true); err != nil {
		t.Fatalf("stageVolumeLocked(explicit staging path): %v", err)
	}
	if got := mkdirCalls.Load(); got != 1 {
		t.Fatalf("explicit staging mkdir called %d time(s), want 1", got)
	}
	if _, err := os.Stat(stagePath); err != nil {
		t.Fatalf("explicit staging directory was not created: %v", err)
	}
}

func TestStageRuntimeSyncFailsClosedAfterOtherInstanceUnstage(t *testing.T) {
	client := newTestK8sClient()
	t.Setenv(EnvFuseStagingBaseDir, t.TempDir())
	useFakeFuseBinary(t)
	msA, err := NewMountState(client)
	if err != nil {
		t.Fatalf("NewMountState A: %v", err)
	}
	msB, err := NewMountState(client)
	if err != nil {
		t.Fatalf("NewMountState B: %v", err)
	}
	fmA := newSeamFuseManager(msA)
	fmA.spawnFuseFn = func(_ context.Context, req fuseSpawnRequest) (*FuseProcess, error) {
		return &FuseProcess{
			MntPath:     req.MntPath,
			ClusterID:   req.ClusterID,
			MasterAddrs: req.MasterAddrs,
			FSPath:      req.FSPath,
			PID:         4242,
			StartTime:   "4242",
		}, nil
	}
	var killedPID atomic.Int32
	fmA.killPIDFn = func(pid int) error {
		killedPID.Store(int32(pid))
		return nil
	}
	entered := make(chan struct{})
	release := make(chan struct{})
	var enteredOnce, releaseOnce sync.Once
	fmA.beforeSyncMountStateFn = func(*FuseProcess) {
		enteredOnce.Do(func() { close(entered) })
		<-release
	}
	nA := &nodeService{mountState: msA, fuseManager: fmA}
	const volumeID = "opaque-stage-unstaged"
	req := &csipb.NodeStageVolumeRequest{
		VolumeId:          volumeID,
		StagingTargetPath: t.TempDir(),
		VolumeContext: map[string]string{
			"master-addrs": "m1:8995",
			"fs-path":      "/data",
			"curvine-path": "/data/pvc-a",
		},
	}
	done := make(chan error, 1)
	go func() {
		_, err := nA.NodeStageVolume(context.Background(), req)
		done <- err
	}()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("NodeStageVolume did not reach runtime state sync")
	}
	mounts := msA.GetAllMounts()
	if len(mounts) != 1 {
		t.Fatalf("mounts before unstage = %d, want 1", len(mounts))
	}
	mnt := mounts[0]

	if err := msB.RefreshMountsFromSecret(); err != nil {
		t.Fatalf("RefreshMountsFromSecret B: %v", err)
	}
	cleanup, claimB, err := msB.ReleaseVolumeForTeardown(mnt.MntPath, mnt.ClusterID, volumeID)
	if err != nil || !cleanup || claimB == "" {
		t.Fatalf("takeover release on B = (cleanup=%v claim=%q err=%v)", cleanup, claimB, err)
	}
	if err := msB.RemoveMountIfClaimed(mnt.MntPath, mnt.ClusterID, claimB); err != nil {
		t.Fatalf("RemoveMountIfClaimed B: %v", err)
	}
	releaseOnce.Do(func() { close(release) })

	select {
	case err := <-done:
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("NodeStageVolume error code = %v, want Unavailable (err=%v)", status.Code(err), err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("NodeStageVolume did not finish")
	}
	if killedPID.Load() != 4242 {
		t.Fatalf("failed stage cleanup signalled PID %d, want 4242", killedPID.Load())
	}
	if proc, ok := fmA.GetFuseProcess(mnt.MntPath, mnt.ClusterID); ok {
		t.Fatalf("failed stage left local process behind: %+v", proc)
	}
	reloaded := newTestMountStateFrom(t, client)
	if mount, ok := reloaded.GetMount(mnt.MntPath, mnt.ClusterID); ok {
		t.Fatalf("paused stage recreated removed mount: %+v", mount)
	}
}

func TestNodeStagePersistsOwnershipBeforeSpawnFailure(t *testing.T) {
	ms := newTestMountState(t)
	t.Setenv(EnvFuseStagingBaseDir, t.TempDir())
	useFakeFuseBinary(t)
	fm := newSeamFuseManager(ms)
	fm.spawnFuseFn = func(context.Context, fuseSpawnRequest) (*FuseProcess, error) {
		return nil, errors.New("injected spawn failure")
	}
	n := &nodeService{mountState: ms, fuseManager: fm}
	const volumeID = "opaque-stage-spawn-failure"
	req := &csipb.NodeStageVolumeRequest{
		VolumeId:          volumeID,
		StagingTargetPath: t.TempDir(),
		VolumeContext: map[string]string{
			"master-addrs": "m1:8995",
			"fs-path":      "/data",
			"curvine-path": "/data/pvc-a",
		},
	}

	if _, err := n.NodeStageVolume(context.Background(), req); err == nil {
		t.Fatal("NodeStageVolume succeeded although the daemon did not start")
	}
	mount, ok := ms.FindMountForVolume(volumeID)
	if !ok {
		t.Fatal("failed stage lost its ownership record before spawning")
	}
	if mount.FusePID != 0 || mount.RefCount != 0 || len(mount.Volumes) != 0 ||
		!reflect.DeepEqual(mount.StageVolumes, []string{volumeID}) {
		t.Fatalf("failed stage ownership = %+v", mount)
	}

	if _, err := n.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: volumeID}); err != nil {
		t.Fatalf("NodeUnstageVolume after failed stage: %v", err)
	}
	if _, ok := ms.FindMountForVolume(volumeID); ok {
		t.Fatal("failed stage ownership survived unstage")
	}
}

func TestNodeStageDoesNotSpawnWhenOwnershipCannotBePersisted(t *testing.T) {
	ms := newTestMountState(t)
	t.Setenv(EnvFuseStagingBaseDir, t.TempDir())
	useFakeFuseBinary(t)
	fm := newSeamFuseManager(ms)
	spawned := false
	fm.spawnFuseFn = func(context.Context, fuseSpawnRequest) (*FuseProcess, error) {
		spawned = true
		return &FuseProcess{PID: 123, StartTime: "123"}, nil
	}
	n := &nodeService{mountState: ms, fuseManager: fm}
	const volumeID = "opaque-stage-persist-failure"
	req := &csipb.NodeStageVolumeRequest{
		VolumeId:          volumeID,
		StagingTargetPath: t.TempDir(),
		VolumeContext: map[string]string{
			"master-addrs": "m1:8995",
			"fs-path":      "/data",
			"curvine-path": "/data/pvc-a",
		},
	}
	createRejected := injectSecretCreateFailure(t, ms)

	if _, err := n.NodeStageVolume(context.Background(), req); err == nil {
		t.Fatal("NodeStageVolume succeeded although its ownership record was not persisted")
	}
	if !createRejected.Load() {
		t.Fatal("NodeStageVolume never attempted to persist ownership")
	}
	if spawned {
		t.Fatal("NodeStageVolume spawned a daemon before persisting its ownership")
	}
	if _, ok := ms.FindMountForVolume(volumeID); ok {
		t.Fatal("failed stage persisted an ownership record")
	}
}

func TestNodeStageRecordsOwnershipWhenRuntimePIDPersistenceFails(t *testing.T) {
	ms := newTestMountState(t)
	t.Setenv(EnvFuseStagingBaseDir, t.TempDir())
	useFakeFuseBinary(t)
	fm := newSeamFuseManager(ms)
	failNext := injectSecretUpdateFailure(t, ms)
	fm.spawnFuseFn = func(_ context.Context, req fuseSpawnRequest) (*FuseProcess, error) {
		failNext.Store(true)
		return &FuseProcess{
			MntPath:     req.MntPath,
			ClusterID:   req.ClusterID,
			MasterAddrs: req.MasterAddrs,
			FSPath:      req.FSPath,
			PID:         222,
			StartTime:   "222",
		}, nil
	}
	n := &nodeService{mountState: ms, fuseManager: fm}
	const volumeID = "opaque-stage-sync-failure"
	req := &csipb.NodeStageVolumeRequest{
		VolumeId:          volumeID,
		StagingTargetPath: t.TempDir(),
		VolumeContext: map[string]string{
			"master-addrs": "m1:8995",
			"fs-path":      "/data",
			"curvine-path": "/data/pvc-a",
		},
	}

	if _, err := n.NodeStageVolume(context.Background(), req); err == nil {
		t.Fatal("NodeStageVolume succeeded although the runtime PID was not persisted")
	}
	mount, ok := ms.FindMountForVolume(volumeID)
	if !ok {
		t.Fatal("stage ownership was lost when runtime PID persistence failed")
	}
	if !reflect.DeepEqual(mount.StageVolumes, []string{volumeID}) {
		t.Fatalf("StageVolumes = %v, want [%s]", mount.StageVolumes, volumeID)
	}
	if _, ok := fm.GetFuseProcess(mount.MntPath, mount.ClusterID); !ok {
		t.Fatal("started daemon was not tracked after sync failure")
	}

	if _, err := n.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: volumeID}); err != nil {
		t.Fatalf("NodeUnstageVolume: %v", err)
	}
	if _, ok := ms.FindMountForVolume(volumeID); ok {
		t.Fatal("unstage left the failed-stage mount behind")
	}
	if _, ok := fm.GetFuseProcess(mount.MntPath, mount.ClusterID); ok {
		t.Fatal("unstage left the failed-stage daemon behind")
	}
}

func TestNodeUnstagePropagatesReferencePersistenceFailure(t *testing.T) {
	ms := newTestMountState(t)
	const (
		mnt     = "/mnt/unstage-persist"
		cluster = "cluster-unstage-persist"
	)
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FSPath: "/data", FusePID: 11}); err != nil {
		t.Fatal(err)
	}
	for _, volume := range []string{"vol-a", "vol-b"} {
		if err := ms.AddVolume(mnt, cluster, volume); err != nil {
			t.Fatal(err)
		}
	}
	fm := newSeamFuseManager(ms)
	fm.processes[getProcessKey(mnt, cluster)] = &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 11}
	unmounted := 0
	fm.lazyUnmount = func(string) error {
		unmounted++
		return nil
	}
	n := &nodeService{mountState: ms, fuseManager: fm}
	failNext := injectSecretUpdateFailure(t, ms)
	failNext.Store(true)

	_, err := n.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: "vol-a"})
	if err == nil {
		t.Fatal("NodeUnstageVolume succeeded although reference removal was not persisted")
	}
	if code := status.Code(err); code != codes.Unavailable {
		t.Fatalf("NodeUnstageVolume code = %v, want Unavailable", code)
	}
	mount, ok := ms.GetMount(mnt, cluster)
	if !ok || mount.RefCount != 2 || !reflect.DeepEqual(mount.Volumes, []string{"vol-a", "vol-b"}) {
		t.Fatalf("failed unstage changed memory: %+v ok=%v", mount, ok)
	}
	if unmounted != 0 {
		t.Fatalf("failed unstage tore down the mount: unmounts=%d", unmounted)
	}

	if _, err := n.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: "vol-a"}); err != nil {
		t.Fatalf("NodeUnstageVolume retry: %v", err)
	}
	mount, ok = ms.GetMount(mnt, cluster)
	if !ok || mount.RefCount != 1 || !reflect.DeepEqual(mount.Volumes, []string{"vol-b"}) {
		t.Fatalf("retried unstage state = %+v ok=%v", mount, ok)
	}
	if unmounted != 0 {
		t.Fatalf("retried unstage tore down a shared mount: unmounts=%d", unmounted)
	}
}

func TestNodeUnstageKeepsLastReferenceUntilMountStateRemovalSucceeds(t *testing.T) {
	ms := newTestMountState(t)
	const (
		mnt     = "/mnt/unstage-last"
		cluster = "cluster-unstage-last"
	)
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FSPath: "/data", FusePID: 11}); err != nil {
		t.Fatal(err)
	}
	if err := ms.AddVolume(mnt, cluster, "vol-a"); err != nil {
		t.Fatal(err)
	}
	fm := newSeamFuseManager(ms)
	fm.processes[getProcessKey(mnt, cluster)] = &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 11}
	unmounted := 0
	fm.lazyUnmount = func(string) error {
		unmounted++
		return nil
	}
	n := &nodeService{mountState: ms, fuseManager: fm}
	failNext := injectSecretUpdateFailureAfter(t, ms, 1)

	if _, err := n.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: "vol-a"}); err == nil {
		t.Fatal("NodeUnstageVolume succeeded although mount-state removal failed")
	}
	mount, ok := ms.GetMount(mnt, cluster)
	if !ok || mount.RefCount != 1 || !reflect.DeepEqual(mount.Volumes, []string{"vol-a"}) {
		t.Fatalf("failed unstage dropped its last ownership record: %+v ok=%v", mount, ok)
	}
	if !failNext.Load() {
		t.Fatal("injected mount-state removal failure was not reached")
	}
	reloaded := newTestMountStateFrom(t, ms.client)
	if mount, ok := reloaded.GetMount(mnt, cluster); !ok || mount.RefCount != 1 {
		t.Fatalf("failed unstage changed persisted ownership: %+v ok=%v", mount, ok)
	}
	if unmounted != 1 {
		t.Fatalf("unmounts = %d, want 1", unmounted)
	}

	if _, err := n.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: "vol-a"}); err != nil {
		t.Fatalf("NodeUnstageVolume retry: %v", err)
	}
	if _, ok := ms.GetMount(mnt, cluster); ok {
		t.Fatal("retried unstage left mount state behind")
	}
	if unmounted != 2 {
		t.Fatalf("unmounts after retry = %d, want 2", unmounted)
	}
}

func TestNodeStageRejectsMissingStagingTargetPath(t *testing.T) {
	ms := newTestMountState(t)
	fm := newSeamFuseManager(ms)
	var spawned atomic.Bool
	fm.spawnFuseFn = func(context.Context, fuseSpawnRequest) (*FuseProcess, error) {
		spawned.Store(true)
		return &FuseProcess{PID: 123, StartTime: "123"}, nil
	}
	n := &nodeService{mountState: ms, fuseManager: fm}

	_, err := n.NodeStageVolume(context.Background(), &csipb.NodeStageVolumeRequest{
		VolumeId: "abcdef12@/data@pv",
		VolumeContext: map[string]string{
			"master-addrs": "m1:8995",
			"fs-path":      "/data",
			"curvine-path": "/data/pvc-a",
		},
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("NodeStageVolume error code = %v, want InvalidArgument (err=%v)", status.Code(err), err)
	}
	if spawned.Load() {
		t.Fatal("NodeStageVolume spawned a daemon without a staging target path")
	}
	if mounts := ms.GetAllMounts(); len(mounts) != 0 {
		t.Fatalf("NodeStageVolume persisted ownership without a staging target path: %+v", mounts)
	}
}

func TestNodeUnstageFencesOverlappingInstanceStage(t *testing.T) {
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
		mnt     = "/mnt/fenced-unstage"
		cluster = "cluster-fenced"
	)
	info := &MountInfo{MntPath: mnt, ClusterID: cluster, FSPath: "/data", MasterAddrs: "m1:8995", FusePID: 11}
	if err := msA.AddMount(info); err != nil {
		t.Fatalf("AddMount: %v", err)
	}
	if err := msA.AddVolume(mnt, cluster, "vol-a"); err != nil {
		t.Fatalf("AddVolume: %v", err)
	}

	fmA := newSeamFuseManager(msA)
	fmA.processes[getProcessKey(mnt, cluster)] = &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 11, StartTime: "11"}
	var stageDuringStopErr error
	fmA.lazyUnmount = func(string) error {
		stageDuringStopErr = msB.EnsureStageVolume(info, "vol-c")
		return nil
	}
	nodeA := &nodeService{mountState: msA, fuseManager: fmA}

	if _, err := nodeA.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{
		VolumeId: "vol-a",
	}); err != nil {
		t.Fatalf("NodeUnstageVolume: %v", err)
	}
	if !errors.Is(stageDuringStopErr, errMountTeardownActive) {
		t.Fatalf("overlapping stage during teardown error = %v, want errMountTeardownActive", stageDuringStopErr)
	}
	reloaded := newTestMountStateFrom(t, client)
	if _, ok := reloaded.GetMount(mnt, cluster); ok {
		t.Fatal("teardown left mount state behind")
	}
	if err := msB.EnsureStageVolume(info, "vol-c"); err != nil {
		t.Fatalf("stage after teardown completed: %v", err)
	}
}

func TestNodeUnstageSelectsExactMountAndReleasesSharedReference(t *testing.T) {
	ms := newTestMountState(t)
	const cluster = "abcdef12"
	handleA := cluster + "@/data@vol-a"
	handleB := cluster + "@/data@vol-b"
	handleC := cluster + "@/data@vol-c"
	mnt1 := "/mnt/one"
	mnt2 := "/mnt/two"
	for _, m := range []*MountInfo{
		{MntPath: mnt1, ClusterID: cluster, FSPath: "/data", FusePID: 11},
		{MntPath: mnt2, ClusterID: cluster, FSPath: "/data", FusePID: 22},
	} {
		if err := ms.AddMount(m); err != nil {
			t.Fatal(err)
		}
	}
	if err := ms.AddVolume(mnt1, cluster, handleA); err != nil {
		t.Fatal(err)
	}
	if err := ms.AddVolume(mnt1, cluster, handleC); err != nil {
		t.Fatal(err)
	}
	if err := ms.AddVolume(mnt2, cluster, handleB); err != nil {
		t.Fatal(err)
	}

	fm := newSeamFuseManager(ms)
	fm.processes[getProcessKey(mnt1, cluster)] = &FuseProcess{MntPath: mnt1, ClusterID: cluster, PID: 11}
	fm.processes[getProcessKey(mnt2, cluster)] = &FuseProcess{MntPath: mnt2, ClusterID: cluster, PID: 22}
	var unmounted []string
	fm.lazyUnmount = func(path string) error {
		unmounted = append(unmounted, path)
		return nil
	}
	var killed []int
	fm.killPIDFn = func(pid int) error {
		killed = append(killed, pid)
		return nil
	}
	n := &nodeService{mountState: ms, fuseManager: fm}

	// Unstaging one volume of a shared mount keeps the FUSE daemon and the
	// other volume's reference intact.
	if _, err := n.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: handleA}); err != nil {
		t.Fatal(err)
	}
	if m, ok := ms.GetMount(mnt1, cluster); !ok || m.RefCount != 1 || len(m.Volumes) != 1 || m.Volumes[0] != handleC {
		t.Fatalf("shared mount after first unstage = %+v ok=%v", m, ok)
	}
	if len(unmounted) != 0 || len(killed) != 0 {
		t.Fatalf("shared mount was torn down too early: unmounted=%v killed=%v", unmounted, killed)
	}

	// The second mount shares cluster-id and fs-path; unstage must tear down
	// only the mount that owns handleB.
	if _, err := n.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: handleB}); err != nil {
		t.Fatal(err)
	}
	if _, ok := ms.GetMount(mnt2, cluster); ok {
		t.Fatal("unstage left the owning mount in state")
	}
	if _, ok := ms.GetMount(mnt1, cluster); !ok {
		t.Fatal("unstage removed the unrelated mount with the same cluster-id and fs-path")
	}
	if !reflect.DeepEqual(unmounted, []string{mnt2}) {
		t.Fatalf("unmounted=%v, want only %s", unmounted, mnt2)
	}
	if !reflect.DeepEqual(killed, []int{22}) {
		t.Fatalf("killed=%v, want only PID 22", killed)
	}

	if _, err := n.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: handleC}); err != nil {
		t.Fatal(err)
	}
	if _, ok := ms.GetMount(mnt1, cluster); ok {
		t.Fatal("last reference unstage left its mount in state")
	}
	if !reflect.DeepEqual(unmounted, []string{mnt2, mnt1}) {
		t.Fatalf("unmounted=%v, want [%s %s]", unmounted, mnt2, mnt1)
	}
}

func TestNodeStageRejectsCurvinePathOutsideFSPathBeforeStartingFuse(t *testing.T) {
	ms := newTestMountState(t)
	fm := newSeamFuseManager(ms)
	fm.spawnFuseFn = func(context.Context, fuseSpawnRequest) (*FuseProcess, error) {
		t.Fatal("invalid curvine-path must be rejected before spawning FUSE")
		return nil, errors.New("unreachable")
	}
	n := &nodeService{mountState: ms, fuseManager: fm}

	_, err := n.NodeStageVolume(context.Background(), &csipb.NodeStageVolumeRequest{
		VolumeId:          "abcdef12@/data@pv",
		StagingTargetPath: "/stage",
		VolumeContext: map[string]string{
			"master-addrs": "m1:8995",
			"fs-path":      "/data",
			"curvine-path": "/other/vol",
		},
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("error code = %v, want InvalidArgument (err=%v)", status.Code(err), err)
	}
}

func TestStageOnlyStaticPVUnstageCleansAfterRestart(t *testing.T) {
	const (
		volumeID    = "opaque-static-stage-only"
		masterAddrs = "m1:8995"
		fsPath      = "/data"
		curvinePath = "/data/pvc-a"
	)
	_, ms, _, mnt, clusterID := staticStageTestNode(t, volumeID, masterAddrs, fsPath, curvinePath)

	mount, ok := ms.GetMount(mnt, clusterID)
	if !ok {
		t.Fatal("NodeStageVolume did not persist the mount")
	}
	if mount.RefCount != 0 || len(mount.Volumes) != 0 {
		t.Fatalf("stage changed published projection: RefCount=%d Volumes=%v", mount.RefCount, mount.Volumes)
	}
	if !reflect.DeepEqual(mount.StageVolumes, []string{volumeID}) {
		t.Fatalf("StageVolumes = %v, want [%s]", mount.StageVolumes, volumeID)
	}
	if found, ok := ms.FindMountForVolume(volumeID); !ok || found.MntPath != mnt {
		t.Fatalf("FindMountForVolume = %+v ok=%v, want %s", found, ok, mnt)
	}

	// Simulate a csi-plugin restart: reload Secret state with an empty process table.
	reloaded := newTestMountStateFrom(t, ms.client)
	rm := newSeamFuseManager(reloaded)
	var unmounted []string
	rm.lazyUnmount = func(path string) error {
		unmounted = append(unmounted, path)
		return nil
	}
	n := &nodeService{mountState: reloaded, fuseManager: rm}

	if _, err := n.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: volumeID}); err != nil {
		t.Fatalf("NodeUnstageVolume: %v", err)
	}
	if got, ok := reloaded.GetMount(mnt, clusterID); ok {
		t.Fatalf("stage-only mount survived unstage: %+v", got)
	}
	if !reflect.DeepEqual(unmounted, []string{mnt}) {
		t.Fatalf("unmounted = %v, want [%s]", unmounted, mnt)
	}
	persisted := newTestMountStateFrom(t, reloaded.client)
	if got := persisted.GetAllMounts(); len(got) != 0 {
		t.Fatalf("persisted state after unstage = %+v, want empty", got)
	}

	// Retrying the same unstage is an idempotent success without another teardown.
	if _, err := n.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: volumeID}); err != nil {
		t.Fatalf("retry NodeUnstageVolume: %v", err)
	}
	if len(unmounted) != 1 {
		t.Fatalf("retry unmounted again: %v", unmounted)
	}
}

func TestUnstageUnregisteredStaticPVLeavesOtherMountsUntouched(t *testing.T) {
	ms := newTestMountState(t)
	const (
		mnt     = "/mnt/shared"
		cluster = "cluster-static"
	)
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FusePID: 11}); err != nil {
		t.Fatalf("AddMount: %v", err)
	}
	if err := ms.AddVolume(mnt, cluster, "existing-static"); err != nil {
		t.Fatalf("AddVolume: %v", err)
	}
	before := newTestMountStateFrom(t, ms.client).GetAllMounts()

	fm := newSeamFuseManager(ms)
	fm.processes[getProcessKey(mnt, cluster)] = &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 11}
	var unmounted []string
	var killed []int
	fm.lazyUnmount = func(path string) error { unmounted = append(unmounted, path); return nil }
	fm.killPIDFn = func(pid int) error { killed = append(killed, pid); return nil }
	n := &nodeService{mountState: ms, fuseManager: fm}

	if _, err := n.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: "never-registered-static"}); err != nil {
		t.Fatalf("NodeUnstageVolume: %v", err)
	}
	if len(unmounted) != 0 || len(killed) != 0 {
		t.Fatalf("unregistered handle touched mount: unmounted=%v killed=%v", unmounted, killed)
	}
	mount, ok := ms.GetMount(mnt, cluster)
	if !ok || !reflect.DeepEqual(mount.Volumes, []string{"existing-static"}) || mount.RefCount != 1 {
		t.Fatalf("other mount changed: %+v ok=%v", mount, ok)
	}
	after := newTestMountStateFrom(t, ms.client).GetAllMounts()
	if !reflect.DeepEqual(before, after) {
		t.Fatalf("persisted state changed: before=%+v after=%+v", before, after)
	}
}

func TestUnstageSharedMountPreservesStageAndPublishedReferences(t *testing.T) {
	ms := newTestMountState(t)
	const (
		mnt     = "/mnt/shared"
		cluster = "cluster-shared"
	)
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FusePID: 11}); err != nil {
		t.Fatalf("AddMount: %v", err)
	}
	if err := ms.AddStageVolume(mnt, cluster, "staged-a"); err != nil {
		t.Fatalf("AddStageVolume(staged-a): %v", err)
	}
	if err := ms.AddStageVolume(mnt, cluster, "staged-b"); err != nil {
		t.Fatalf("AddStageVolume(staged-b): %v", err)
	}
	if err := ms.AddVolume(mnt, cluster, "published-c"); err != nil {
		t.Fatalf("AddVolume(published-c): %v", err)
	}

	fm := newSeamFuseManager(ms)
	fm.processes[getProcessKey(mnt, cluster)] = &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 11}
	var unmounted []string
	fm.lazyUnmount = func(path string) error { unmounted = append(unmounted, path); return nil }
	n := &nodeService{mountState: ms, fuseManager: fm}
	unstage := func(volumeID string) {
		t.Helper()
		if _, err := n.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: volumeID}); err != nil {
			t.Fatalf("NodeUnstageVolume(%s): %v", volumeID, err)
		}
	}

	unstage("staged-a")
	mount, ok := ms.GetMount(mnt, cluster)
	if !ok || mount.RefCount != 1 || !reflect.DeepEqual(mount.Volumes, []string{"published-c"}) ||
		!reflect.DeepEqual(mount.StageVolumes, []string{"staged-b"}) {
		t.Fatalf("after unstaging staged-a = %+v ok=%v", mount, ok)
	}
	if len(unmounted) != 0 {
		t.Fatalf("shared mount torn down early: %v", unmounted)
	}

	unstage("staged-b")
	mount, ok = ms.GetMount(mnt, cluster)
	if !ok || mount.RefCount != 1 || len(mount.StageVolumes) != 0 {
		t.Fatalf("after unstaging staged-b = %+v ok=%v", mount, ok)
	}
	if len(unmounted) != 0 {
		t.Fatalf("published reference not preserved: %v", unmounted)
	}

	unstage("published-c")
	if _, ok := ms.GetMount(mnt, cluster); ok {
		t.Fatal("last reference left mount state behind")
	}
	if !reflect.DeepEqual(unmounted, []string{mnt}) {
		t.Fatalf("unmounted = %v, want [%s]", unmounted, mnt)
	}
}

func TestPublishPromotesStagedReferenceWithoutRefCountDrift(t *testing.T) {
	ms := newTestMountState(t)
	if err := ms.AddMount(&MountInfo{MntPath: "/mnt/curvine", ClusterID: "cluster-1"}); err != nil {
		t.Fatalf("AddMount: %v", err)
	}
	if err := ms.AddStageVolume("/mnt/curvine", "cluster-1", "vol-a"); err != nil {
		t.Fatalf("AddStageVolume: %v", err)
	}
	if err := ms.AddStageVolume("/mnt/curvine", "cluster-1", "vol-a"); err != nil {
		t.Fatalf("repeated AddStageVolume: %v", err)
	}
	mount, _ := ms.GetMount("/mnt/curvine", "cluster-1")
	if mount.RefCount != 0 || !reflect.DeepEqual(mount.StageVolumes, []string{"vol-a"}) {
		t.Fatalf("after stage = %+v", mount)
	}

	if err := ms.AddVolume("/mnt/curvine", "cluster-1", "vol-a"); err != nil {
		t.Fatalf("AddVolume: %v", err)
	}
	mount, _ = ms.GetMount("/mnt/curvine", "cluster-1")
	if mount.RefCount != 1 || !reflect.DeepEqual(mount.Volumes, []string{"vol-a"}) || len(mount.StageVolumes) != 0 {
		t.Fatalf("after publish = %+v", mount)
	}
	raw, err := ms.client.GetSecretData(context.Background(), SecretDataKeyMounts)
	if err != nil {
		t.Fatalf("GetSecretData: %v", err)
	}
	var encoded map[string][]map[string]any
	if err := json.Unmarshal([]byte(raw), &encoded); err != nil {
		t.Fatalf("unmarshal mounts.json: %v", err)
	}
	if _, exists := encoded["mounts"][0]["staged-volumes"]; exists {
		t.Fatalf("published mount leaked staged-volumes: %s", raw)
	}
}

func TestUnstageStructuredLegacyFallbackStillCleansZeroRefMount(t *testing.T) {
	ms := newTestMountState(t)
	const (
		mnt     = "/mnt/legacy"
		cluster = "72b342c5"
	)
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FSPath: "/data", FusePID: 11}); err != nil {
		t.Fatalf("AddMount: %v", err)
	}
	fm := newSeamFuseManager(ms)
	fm.processes[getProcessKey(mnt, cluster)] = &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 11}
	var unmounted []string
	fm.lazyUnmount = func(path string) error { unmounted = append(unmounted, path); return nil }
	n := &nodeService{mountState: ms, fuseManager: fm}

	if _, err := n.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: cluster + "@/data@legacy-pv"}); err != nil {
		t.Fatalf("NodeUnstageVolume: %v", err)
	}
	if _, ok := ms.GetMount(mnt, cluster); ok {
		t.Fatal("legacy fallback left zero-ref mount state")
	}
	if !reflect.DeepEqual(unmounted, []string{mnt}) {
		t.Fatalf("unmounted = %v, want [%s]", unmounted, mnt)
	}
}

func TestUnstageAmbiguousStructuredFallbackLeavesMountsUntouched(t *testing.T) {
	ms := newTestMountState(t)
	const cluster = "72b342c5"
	for _, mnt := range []string{"/mnt/one", "/mnt/two"} {
		if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FSPath: "/data"}); err != nil {
			t.Fatalf("AddMount(%s): %v", mnt, err)
		}
	}
	fm := newSeamFuseManager(ms)
	n := &nodeService{mountState: ms, fuseManager: fm}
	if _, err := n.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: cluster + "@/data@unregistered"}); err != nil {
		t.Fatalf("NodeUnstageVolume: %v", err)
	}
	if got := ms.FindMountsByClusterIDAndFSPath(cluster, "/data"); len(got) != 2 {
		t.Fatalf("ambiguous fallback touched mounts: %+v", got)
	}
}
