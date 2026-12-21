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
	"syscall"
	"testing"
	"time"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

func TestStopFuseProcessFencedRejectsReplacementAfterPausedClaimCheck(t *testing.T) {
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
		mnt     = "/mnt/stop-replacement"
		cluster = "cluster-stop-replacement"
		volume  = "vol-stop-replacement"
	)
	base := time.Unix(1700000000, 0)
	msA.nowFn = func() time.Time { return base }
	msB.nowFn = func() time.Time { return base.Add(teardownClaimLease + time.Second) }
	if err := msA.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster}); err != nil {
		t.Fatalf("AddMount: %v", err)
	}
	if err := msA.AddVolume(mnt, cluster, volume); err != nil {
		t.Fatalf("AddVolume: %v", err)
	}
	cleanup, claimA, err := msA.ReleaseVolumeForTeardown(mnt, cluster, volume)
	if err != nil || !cleanup || claimA == "" {
		t.Fatalf("ReleaseVolumeForTeardown A = (cleanup=%v claim=%q err=%v)", cleanup, claimA, err)
	}

	fmA := newSeamFuseManager(msA)
	fmB := newSeamFuseManager(msB)
	var currentID atomic.Value
	currentID.Store("mount-old")
	entered := make(chan struct{})
	release := make(chan struct{})
	var enteredOnce, releaseOnce sync.Once
	var callsA atomic.Int32
	fmA.mountIdentityFn = func(string) (string, error) {
		if callsA.Add(1) == 2 {
			enteredOnce.Do(func() { close(entered) })
			<-release
		}
		return currentID.Load().(string), nil
	}
	var unmountA, unmountB atomic.Int32
	fmA.lazyUnmount = func(string) error {
		unmountA.Add(1)
		return nil
	}
	fmB.mountIdentityFn = func(string) (string, error) {
		return currentID.Load().(string), nil
	}
	fmB.lazyUnmount = func(string) error {
		unmountB.Add(1)
		currentID.Store("")
		return nil
	}

	done := make(chan error, 1)
	go func() {
		done <- fmA.StopFuseProcessFenced(mnt, cluster, claimA)
	}()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("StopFuseProcessFenced did not pause at mount identity validation")
	}

	if err := msB.RefreshMountsFromSecret(); err != nil {
		t.Fatalf("RefreshMountsFromSecret B: %v", err)
	}
	cleanupB, claimB, err := msB.ReleaseVolumeForTeardown(mnt, cluster, volume)
	if err != nil || !cleanupB || claimB == "" || claimB == claimA {
		t.Fatalf("takeover release on B = (cleanup=%v claim=%q prev=%q err=%v)", cleanupB, claimB, claimA, err)
	}
	if err := fmB.StopFuseProcessFenced(mnt, cluster, claimB); err != nil {
		t.Fatalf("takeover StopFuseProcessFenced B: %v", err)
	}
	if err := msB.EnsureStageVolume(&MountInfo{
		MntPath: mnt, ClusterID: cluster, FSPath: "/data", MasterAddrs: "m1:8995",
	}, "vol-new"); err != nil {
		t.Fatalf("stage replacement on B: %v", err)
	}
	currentID.Store("mount-new")
	releaseOnce.Do(func() { close(release) })

	select {
	case err := <-done:
		if !errors.Is(err, errMountTeardownFenced) {
			t.Fatalf("paused Stop error = %v, want errMountTeardownFenced", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("paused StopFuseProcessFenced did not finish")
	}
	if unmountA.Load() != 0 {
		t.Fatalf("stale instance called lazyUnmount %d time(s)", unmountA.Load())
	}
	if unmountB.Load() != 1 {
		t.Fatalf("takeover instance lazyUnmount calls = %d, want 1", unmountB.Load())
	}
	reloaded := newTestMountStateFrom(t, client)
	mount, ok := reloaded.GetMount(mnt, cluster)
	if !ok || !containsVolume(mount.StageVolumes, "vol-new") {
		t.Fatalf("replacement mount state = %+v ok=%v", mount, ok)
	}
}

func TestStopFuseProcessFencedSecretValidationDoesNotHoldGlobalMutex(t *testing.T) {
	client := newTestK8sClient()
	ms, err := NewMountState(client)
	if err != nil {
		t.Fatalf("NewMountState: %v", err)
	}
	const (
		mnt     = "/mnt/stop-secret-lock"
		cluster = "cluster-stop-secret-lock"
	)
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster}); err != nil {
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
	fakeClient, ok := client.clientset.(*fake.Clientset)
	if !ok {
		t.Fatal("test client is not a fake clientset")
	}
	blocked := make(chan struct{})
	release := make(chan struct{})
	var blockedOnce, releaseOnce sync.Once
	var getCalls atomic.Int32
	fakeClient.PrependReactor("get", "secrets", func(k8stesting.Action) (bool, runtime.Object, error) {
		if getCalls.Add(1) == 2 {
			blockedOnce.Do(func() { close(blocked) })
			<-release
		}
		return false, nil, nil
	})

	done := make(chan error, 1)
	go func() {
		done <- fm.StopFuseProcessFenced(mnt, cluster, claim)
	}()
	select {
	case <-blocked:
	case <-time.After(2 * time.Second):
		t.Fatal("StopFuseProcessFenced did not reach blocked Secret validation")
	}
	unlocked := make(chan struct{})
	go func() {
		fm.GetFuseProcess("/mnt/unrelated", "cluster-unrelated")
		close(unlocked)
	}()
	select {
	case <-unlocked:
	case <-time.After(2 * time.Second):
		t.Fatal("global FuseManager mutex stayed held during blocked Secret validation")
	}
	releaseOnce.Do(func() { close(release) })
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("StopFuseProcessFenced: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("StopFuseProcessFenced did not finish after Secret validation resumed")
	}
}

func TestStopFuseProcessFencedRevalidatesProcessEntryAfterPause(t *testing.T) {
	client := newTestK8sClient()
	ms, err := NewMountState(client)
	if err != nil {
		t.Fatalf("NewMountState: %v", err)
	}
	const (
		mnt     = "/mnt/stop-process-entry"
		cluster = "cluster-stop-process-entry"
	)
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster}); err != nil {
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
	oldProc := &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 11, StartTime: "11"}
	fm.processes[key] = oldProc
	var killed atomic.Int32
	fm.killPIDFn = func(int) error {
		killed.Add(1)
		return nil
	}
	entered := make(chan struct{})
	release := make(chan struct{})
	var enteredOnce, releaseOnce sync.Once
	var calls atomic.Int32
	fm.mountIdentityFn = func(string) (string, error) {
		if calls.Add(1) == 2 {
			enteredOnce.Do(func() { close(entered) })
			<-release
		}
		return "mount-old", nil
	}

	done := make(chan error, 1)
	go func() {
		done <- fm.StopFuseProcessFenced(mnt, cluster, claim)
	}()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("StopFuseProcessFenced did not pause before retirement")
	}
	replacement := &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 99, StartTime: "99"}
	fm.processes[key] = replacement
	releaseOnce.Do(func() { close(release) })
	select {
	case err := <-done:
		if !errors.Is(err, errMountTeardownFenced) {
			t.Fatalf("Stop error = %v, want errMountTeardownFenced", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("StopFuseProcessFenced did not finish")
	}
	if killed.Load() != 0 {
		t.Fatalf("replacement process was signalled %d time(s)", killed.Load())
	}
	if proc, ok := fm.GetFuseProcess(mnt, cluster); !ok || proc.PID != 99 {
		t.Fatalf("process entry = %+v ok=%v, want replacement PID 99", proc, ok)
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

func TestNodePublishPromotionRejectsSupersededStageOwnership(t *testing.T) {
	const (
		master = "m1:8995"
		fsPath = "/data"
	)
	ownerVolume := GenerateVolumeHandle(master, fsPath, "pvc-owner-staged-release")
	const pendingVolume = "opaque-pending-staged-release"
	statEntered := make(chan struct{})
	releaseStat := make(chan struct{})
	var statOnce, releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseStat) }) }
	defer release()
	existing := t.TempDir()
	var bindCalls atomic.Int32
	ms, _, n, mnt := newHealthySharedPublishNode(t, ownerVolume, master, fsPath, func(string) (os.FileInfo, error) {
		statOnce.Do(func() { close(statEntered) })
		<-releaseStat
		return os.Stat(existing)
	}, &bindCalls)
	clusterID := GenerateClusterID(master)
	target := filepath.Join(t.TempDir(), "target")
	msB, err := NewMountState(ms.client)
	if err != nil {
		t.Fatalf("NewMountState B: %v", err)
	}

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
		t.Fatal("NodePublishVolume did not reach sub-path stat")
	}
	if err := msB.RefreshMountsFromSecret(); err != nil {
		release()
		t.Fatalf("RefreshMountsFromSecret B: %v", err)
	}
	cleanup, claim, err := msB.ReleaseVolumeForTeardown(mnt, clusterID, pendingVolume)
	if err != nil || cleanup || claim != "" {
		release()
		t.Fatalf("other-instance unstage = (cleanup=%v claim=%q err=%v), want shared mount kept", cleanup, claim, err)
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
	reloaded := newTestMountStateFrom(t, ms.client)
	mount, ok := reloaded.GetMount(mnt, clusterID)
	if !ok {
		t.Fatal("shared mount state was removed")
	}
	if !containsVolume(mount.Volumes, ownerVolume) || len(mount.Volumes) != 1 {
		t.Fatalf("published volumes after superseded promotion = %v, want [%s]", mount.Volumes, ownerVolume)
	}
	if containsVolume(mount.StageVolumes, pendingVolume) {
		t.Fatalf("stale publish restored released stage reference: %+v", mount)
	}
}

func TestPromoteStageVolumeRejectsSupersededTokenAndKeepsIdempotence(t *testing.T) {
	client := newTestK8sClient()
	ms, err := NewMountState(client)
	if err != nil {
		t.Fatalf("NewMountState: %v", err)
	}
	const (
		mnt     = "/mnt/promote-token"
		cluster = "cluster-promote-token"
	)
	if err := ms.AddMount(&MountInfo{
		MntPath: mnt, ClusterID: cluster, FSPath: "/data", MasterAddrs: "m1:8995",
		RefCount: 1, Volumes: []string{"vol-owner"},
	}); err != nil {
		t.Fatalf("AddMount: %v", err)
	}
	added, token, err := ms.ensureStageVolume(&MountInfo{
		MntPath: mnt, ClusterID: cluster, FSPath: "/data", MasterAddrs: "m1:8995",
	}, "vol-new", false)
	if err != nil || !added || token == 0 {
		t.Fatalf("ensureStageVolume = (added=%v token=%d err=%v)", added, token, err)
	}
	if err := ms.PromoteStageVolume(mnt, cluster, "vol-new", token+1); !errors.Is(err, errStageOwnershipLost) {
		t.Fatalf("stale promotion error = %v, want errStageOwnershipLost", err)
	}
	mount, ok := ms.GetMount(mnt, cluster)
	if !ok || containsVolume(mount.Volumes, "vol-new") || !containsVolume(mount.StageVolumes, "vol-new") {
		t.Fatalf("stale promotion changed state: %+v ok=%v", mount, ok)
	}
	if err := ms.PromoteStageVolume(mnt, cluster, "vol-new", token); err != nil {
		t.Fatalf("valid promotion: %v", err)
	}
	mount, ok = ms.GetMount(mnt, cluster)
	if !ok || !containsVolume(mount.Volumes, "vol-new") || containsVolume(mount.StageVolumes, "vol-new") || mount.RefCount != 2 {
		t.Fatalf("promoted state = %+v ok=%v", mount, ok)
	}
	if err := ms.PromoteStageVolume(mnt, cluster, "vol-new", token); err != nil {
		t.Fatalf("idempotent promotion: %v", err)
	}
	mount, ok = ms.GetMount(mnt, cluster)
	if !ok || mount.RefCount != 2 || len(mount.Volumes) != 2 {
		t.Fatalf("idempotent promotion duplicated reference: %+v ok=%v", mount, ok)
	}
}

func TestNodePublishDelayedENOENTAfterUnstageRejectsBeforeMkdir(t *testing.T) {
	const (
		master = "m1:8995"
		fsPath = "/data"
	)
	ownerVolume := GenerateVolumeHandle(master, fsPath, "pvc-owner-delayed-enoent")
	const pendingVolume = "opaque-pending-delayed-enoent"
	statEntered := make(chan struct{})
	releaseStat := make(chan struct{})
	var statOnce, releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseStat) }) }
	defer release()
	var bindCalls atomic.Int32
	_, _, n, _ := newHealthySharedPublishNode(t, ownerVolume, master, fsPath, func(path string) (os.FileInfo, error) {
		statOnce.Do(func() { close(statEntered) })
		<-releaseStat
		return nil, &os.PathError{Op: "stat", Path: path, Err: syscall.ENOENT}
	}, &bindCalls)
	var mkdirCalls atomic.Int32
	n.mkdirAllFn = func(string, os.FileMode) error {
		mkdirCalls.Add(1)
		return nil
	}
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
		t.Fatal("NodePublishVolume did not reach sub-path stat")
	}
	if _, err := n.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: ownerVolume}); err != nil {
		release()
		t.Fatalf("NodeUnstageVolume(owner): %v", err)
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
}

func TestEnsurePublishSubPathUsesPinnedRootAfterPathReuse(t *testing.T) {
	oldRoot := filepath.Join(t.TempDir(), "mount")
	if err := os.MkdirAll(oldRoot, 0750); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	fd, err := openMountRootHandle(oldRoot)
	if err != nil {
		t.Fatalf("openMountRootHandle = (fd=%d err=%v)", fd, err)
	}
	state := publishMountState{rootFd: fd}
	defer state.closePinnedRoot()

	movedRoot := filepath.Join(t.TempDir(), "detached-mount")
	if err := os.Rename(oldRoot, movedRoot); err != nil {
		t.Fatalf("Rename detached root: %v", err)
	}
	if err := os.MkdirAll(oldRoot, 0750); err != nil {
		t.Fatalf("MkdirAll reused path: %v", err)
	}
	hostSubPath := filepath.Join(oldRoot, "vol")
	n := &nodeService{}
	if err := n.ensurePublishSubPath(oldRoot, hostSubPath, state.rootFd, 0750); err != nil {
		t.Fatalf("ensurePublishSubPath: %v", err)
	}
	if info, err := os.Stat(filepath.Join(movedRoot, "vol")); err != nil || !info.IsDir() {
		t.Fatalf("pinned root did not receive sub-path: info=%v err=%v", info, err)
	}
	if _, err := os.Stat(filepath.Join(oldRoot, "vol")); !os.IsNotExist(err) {
		t.Fatalf("reused pathname received sub-path creation: %v", err)
	}
}
