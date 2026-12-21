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
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestStartFuseProcessDelayedSyncDoesNotOverwriteAdoptedSuccessor(t *testing.T) {
	ms := newTestMountState(t)
	mnt := t.TempDir()
	const cluster = "cluster-delayed-sync"
	if err := ms.AddMount(&MountInfo{
		MntPath: mnt, ClusterID: cluster, FSPath: "/data", MasterAddrs: "m1:8995", FusePID: 0,
	}); err != nil {
		t.Fatal(err)
	}
	fm := newSeamFuseManager(ms)
	key := getProcessKey(mnt, cluster)
	oldProc := &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 111, StartTime: "111"}
	fm.processes[key] = oldProc
	var live atomic.Int32
	live.Store(111)
	fm.processAliveFn = func(pid int) bool { return pid == int(live.Load()) }
	fm.listFuseProcsFn = func(string) []fuseProcInfo {
		return []fuseProcInfo{{PID: 222, StartTime: "222"}}
	}
	fm.mountedInTable = func(string) (bool, error) { return true, nil }
	fm.probeMountRootFn = func(string) error { return nil }

	syncStarted := make(chan struct{})
	releaseSync := make(chan struct{})
	var syncOnce sync.Once
	fm.beforeSyncMountStateFn = func(*FuseProcess) {
		syncOnce.Do(func() { close(syncStarted) })
		<-releaseSync
	}

	startDone := make(chan error, 1)
	go func() {
		startDone <- fm.StartFuseProcess(context.Background(), mnt, cluster, "m1:8995", "/data", nil)
	}()
	select {
	case <-syncStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("StartFuseProcess did not reach the delayed foreground sync")
	}

	// The daemon hot-restarts and its successor is adopted while the foreground
	// sync is still delayed.
	live.Store(222)
	exitDone := make(chan struct{})
	go func() {
		fm.handleProcessExit(key, oldProc)
		close(exitDone)
	}()
	select {
	case <-exitDone:
	case <-time.After(2 * time.Second):
		t.Fatal("handleProcessExit did not adopt the hot-restart successor")
	}
	if mount, ok := ms.GetMount(mnt, cluster); !ok || mount.FusePID != 222 {
		close(releaseSync)
		t.Fatalf("persisted mount after adoption = %+v ok=%v, want FusePID 222", mount, ok)
	}

	close(releaseSync)
	select {
	case err := <-startDone:
		if err != nil {
			t.Fatalf("StartFuseProcess: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("StartFuseProcess did not finish after delayed sync was released")
	}

	mount, ok := ms.GetMount(mnt, cluster)
	if !ok || mount.FusePID != 222 {
		t.Fatalf("delayed foreground sync overwrote successor PID: %+v ok=%v", mount, ok)
	}
	if mount.FSPath != "/data" || mount.MasterAddrs != "m1:8995" {
		t.Fatalf("delayed foreground sync changed mount metadata: %+v", mount)
	}
	fm.mutex.Lock()
	delete(fm.processes, key)
	fm.mutex.Unlock()
}

func TestMountReadyRejectsStatePIDChangedAfterProcessCheck(t *testing.T) {
	ms := newTestMountState(t)
	mnt := t.TempDir()
	const cluster = "cluster-mount-ready-race"
	if err := ms.AddMount(&MountInfo{
		MntPath: mnt, ClusterID: cluster, FSPath: "/data", MasterAddrs: "m1:8995", FusePID: 111,
	}); err != nil {
		t.Fatal(err)
	}
	fm := newSeamFuseManager(ms)
	key := getProcessKey(mnt, cluster)
	fm.processes[key] = &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 333, StartTime: "333"}
	fm.processAliveFn = func(pid int) bool { return pid == 333 }
	fm.mountedInTable = func(string) (bool, error) { return true, nil }
	fm.probeMountRootFn = func(string) error { return nil }

	hookStarted := make(chan struct{})
	releaseHook := make(chan struct{})
	var hookOnce sync.Once
	fm.beforeMountReadyStateSync = func() {
		hookOnce.Do(func() { close(hookStarted) })
		<-releaseHook
	}

	type readyResult struct {
		ready bool
		err   error
	}
	readyDone := make(chan readyResult, 1)
	go func() {
		ready, err := fm.MountReady(mnt, cluster)
		readyDone <- readyResult{ready: ready, err: err}
	}()
	select {
	case <-hookStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("MountReady did not reach the state PID update")
	}

	// Teardown/restaging persists a replacement PID after MountReady checked
	// the old process but before its conditional state write runs.
	if err := ms.UpdateFusePID(mnt, cluster, 222); err != nil {
		close(releaseHook)
		t.Fatalf("UpdateFusePID(replacement): %v", err)
	}
	close(releaseHook)

	select {
	case res := <-readyDone:
		if res.err != nil {
			t.Fatalf("MountReady: %v", res.err)
		}
		if res.ready {
			t.Fatal("MountReady succeeded although the persisted PID changed after the process check")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("MountReady did not finish")
	}
	mount, ok := ms.GetMount(mnt, cluster)
	if !ok || mount.FusePID != 222 {
		t.Fatalf("stale MountReady overwrote replacement PID: %+v ok=%v", mount, ok)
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
	if _, err := n.stageVolumeLocked(context.Background(), "req-root", "72b342c5@/data@vol-root", master, "/data", nil, mnt, cluster, mnt); err != nil {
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
	if _, err := n.stageVolumeLocked(context.Background(), "req-stage", "72b342c5@/data@vol-stage", master, "/data", nil, mnt, cluster, stagePath); err != nil {
		t.Fatalf("stageVolumeLocked(explicit staging path): %v", err)
	}
	if got := mkdirCalls.Load(); got != 1 {
		t.Fatalf("explicit staging mkdir called %d time(s), want 1", got)
	}
	if _, err := os.Stat(stagePath); err != nil {
		t.Fatalf("explicit staging directory was not created: %v", err)
	}
}

func TestNodeUnstageSharedMountAdvancesEpoch(t *testing.T) {
	ms := newTestMountState(t)
	const (
		master  = "m1:8995"
		fsPath  = "/data"
		volumeA = "vol-shared-a"
		volumeB = "vol-shared-b"
	)
	clusterID := GenerateClusterID(master)
	mnt := ComputeFuseMntPath(GenerateMountKeyWithFuseParams(master, fsPath, nil))
	if err := ms.AddMount(&MountInfo{
		MntPath: mnt, ClusterID: clusterID, FSPath: fsPath, MasterAddrs: master, FusePID: 11,
		StageVolumes: []string{volumeA, volumeB},
	}); err != nil {
		t.Fatal(err)
	}
	fm := newSeamFuseManager(ms)
	key := getProcessKey(mnt, clusterID)
	fm.processes[key] = &FuseProcess{MntPath: mnt, ClusterID: clusterID, PID: 11, StartTime: "11"}
	fm.processAliveFn = func(pid int) bool { return pid == 11 }
	fm.mountedInTable = func(string) (bool, error) { return true, nil }
	fm.probeMountRootFn = func(string) error { return nil }
	fm.killPIDFn = func(int) error { return nil }

	existingDir := t.TempDir()
	statStarted := make(chan struct{})
	releaseStat := make(chan struct{})
	var statOnce sync.Once
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseStat) }) }
	defer release()
	var bindCalls atomic.Int32
	n := &nodeService{
		mountState:  ms,
		fuseManager: fm,
		publishOps:  newTestPublishOps(t),
		statPathFn: func(string) (os.FileInfo, error) {
			statOnce.Do(func() { close(statStarted) })
			<-releaseStat
			return os.Stat(existingDir)
		},
		mkdirAllFn: func(path string, perm os.FileMode) error {
			return os.MkdirAll(path, perm)
		},
		bindMountFn: func(context.Context, string, string, bool) error {
			bindCalls.Add(1)
			return nil
		},
		lazyUnmount: func(string) error { return nil },
	}
	targetA := filepath.Join(t.TempDir(), "target-a")
	publishDone := make(chan error, 1)
	go func() {
		_, err := n.NodePublishVolume(context.Background(), publishRequest(
			volumeA, targetA,
			map[string]string{"master-addrs": master, "fs-path": fsPath, "curvine-path": "/data/vol-a"},
		))
		publishDone <- err
	}()
	select {
	case <-statStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("NodePublishVolume did not reach the blocked sub-path lookup")
	}

	if _, err := n.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: volumeA}); err != nil {
		release()
		t.Fatalf("NodeUnstageVolume(A): %v", err)
	}
	mount, ok := ms.GetMount(mnt, clusterID)
	if !ok {
		release()
		t.Fatal("shared mount disappeared after unstaging volume A")
	}
	if containsVolume(mount.StageVolumes, volumeA) || containsVolume(mount.Volumes, volumeA) {
		release()
		t.Fatalf("volume A still referenced after unstage: %+v", mount)
	}
	if !containsVolume(mount.StageVolumes, volumeB) {
		release()
		t.Fatalf("volume B reference missing after unstaging volume A: %+v", mount)
	}

	release()
	select {
	case err := <-publishDone:
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("stale NodePublishVolume error code = %v, want Unavailable (err=%v)", status.Code(err), err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("stale NodePublishVolume did not finish")
	}
	if got := bindCalls.Load(); got != 0 {
		t.Fatalf("bind mount called %d time(s) after shared-mount release, want 0", got)
	}
	mount, ok = ms.GetMount(mnt, clusterID)
	if !ok {
		t.Fatal("shared mount disappeared after stale publish aborted")
	}
	if mount.RefCount != 0 || len(mount.Volumes) != 0 || containsVolume(mount.StageVolumes, volumeA) {
		t.Fatalf("stale publish restored released volume A reference: %+v", mount)
	}
	if !containsVolume(mount.StageVolumes, volumeB) {
		t.Fatalf("volume B reference lost: %+v", mount)
	}

	if _, err := n.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: volumeB}); err != nil {
		t.Fatalf("NodeUnstageVolume(B): %v", err)
	}
	if _, ok := ms.GetMount(mnt, clusterID); ok {
		t.Fatal("mount remained after unstaging the last shared volume")
	}
}
