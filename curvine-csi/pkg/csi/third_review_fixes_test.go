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

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestHandleProcessExitDoesNotOverwriteNewerPID(t *testing.T) {
	ms := newTestMountState(t)
	const (
		mnt     = "/mnt/adopt-delayed-write"
		cluster = "cluster-adopt-delayed-write"
	)
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FusePID: 111}); err != nil {
		t.Fatal(err)
	}
	fm := newSeamFuseManager(ms)
	key := getProcessKey(mnt, cluster)
	oldProc := &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 111, StartTime: "111"}
	fm.processes[key] = oldProc
	fm.processAliveFn = func(pid int) bool { return pid == 222 }
	fm.listFuseProcsFn = func(string) []fuseProcInfo {
		return []fuseProcInfo{{PID: 222, StartTime: "222"}}
	}

	adoptionReached := make(chan struct{})
	releaseAdoption := make(chan struct{})
	adoptionDone := make(chan struct{})
	fm.updateAdoptedPIDFn = func(mntPath, clusterID string, oldPID, newPID int, generation uint64) error {
		close(adoptionReached)
		<-releaseAdoption
		fm.updateAdoptedPIDFn = nil
		err := fm.updateAdoptedStatePID(mntPath, clusterID, oldPID, newPID, generation)
		close(adoptionDone)
		return err
	}

	go fm.handleProcessExit(key, oldProc)
	select {
	case <-adoptionReached:
	case <-time.After(2 * time.Second):
		t.Fatal("handleProcessExit did not reach the adopted PID update")
	}

	// A concurrent restage persists its replacement daemon before the delayed
	// adoption write runs.
	if err := ms.UpdateFusePID(mnt, cluster, 333); err != nil {
		t.Fatalf("UpdateFusePID(replacement): %v", err)
	}
	close(releaseAdoption)
	select {
	case <-adoptionDone:
	case <-time.After(2 * time.Second):
		t.Fatal("adopted PID update did not finish")
	}

	mount, ok := ms.GetMount(mnt, cluster)
	if !ok {
		t.Fatal("mount state missing after delayed adoption write")
	}
	if mount.FusePID != 333 {
		t.Fatalf("FusePID = %d, want 333 (stale adoption overwrote the replacement daemon)", mount.FusePID)
	}
	fm.mutex.Lock()
	delete(fm.processes, key)
	fm.mutex.Unlock()
}

func TestHandleProcessExitPersistsAdoptedPID(t *testing.T) {
	ms := newTestMountState(t)
	const (
		mnt     = "/mnt/adopt-normal"
		cluster = "cluster-adopt-normal"
	)
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FusePID: 111}); err != nil {
		t.Fatal(err)
	}
	fm := newSeamFuseManager(ms)
	key := getProcessKey(mnt, cluster)
	oldProc := &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 111, StartTime: "111"}
	fm.processes[key] = oldProc
	fm.processAliveFn = func(pid int) bool { return pid == 222 }
	fm.listFuseProcsFn = func(string) []fuseProcInfo {
		return []fuseProcInfo{{PID: 222, StartTime: "222"}}
	}

	fm.handleProcessExit(key, oldProc)

	mount, ok := ms.GetMount(mnt, cluster)
	if !ok {
		t.Fatal("mount state missing after adoption")
	}
	if mount.FusePID != 222 {
		t.Fatalf("FusePID = %d, want 222", mount.FusePID)
	}
	fm.mutex.Lock()
	delete(fm.processes, key)
	fm.mutex.Unlock()
}

func TestCmdlineServesMountMatchesConfiguredRenamedAndSymlinkedBinary(t *testing.T) {
	dir := t.TempDir()
	realTarget := filepath.Join(dir, "curvine-fuse-real")
	if err := os.WriteFile(realTarget, []byte("#!/bin/sh\nexit 0\n"), 0755); err != nil {
		t.Fatal(err)
	}
	configuredLink := filepath.Join(dir, "hot-fuse-launcher")
	if err := os.Symlink(realTarget, configuredLink); err != nil {
		t.Fatal(err)
	}
	aliasLink := filepath.Join(dir, "hot-restart-alias")
	if err := os.Symlink(realTarget, aliasLink); err != nil {
		t.Fatal(err)
	}
	t.Setenv("FUSE_BINARY_PATH", configuredLink)

	cases := []struct {
		name string
		args []string
		want bool
	}{
		{"configured symlink path", []string{configuredLink, "--mnt-path", "/mnt/x"}, true},
		{"resolved target path", []string{realTarget, "--mnt-path", "/mnt/x"}, true},
		{"renamed symlink alias", []string{aliasLink, "--mnt-path=/mnt/x"}, true},
		{"configured basename only", []string{"hot-fuse-launcher", "--mnt-path", "/mnt/x"}, true},
		{"unconfigured fuse name", []string{"/usr/local/bin/curvine-fuse", "--mnt-path", "/mnt/x"}, false},
		{"unconfigured binary", []string{"/bin/sleep", "--mnt-path", "/mnt/x"}, false},
		{"different mount", []string{configuredLink, "--mnt-path", "/mnt/y"}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := cmdlineServesMount(tc.args, "/mnt/x"); got != tc.want {
				t.Fatalf("cmdlineServesMount(%v) = %v, want %v", tc.args, got, tc.want)
			}
		})
	}
}

func TestNodeUnstageNotBlockedByStalledPublishAndRestagedPublishAborts(t *testing.T) {
	ms := newTestMountState(t)
	const (
		master   = "m1:8995"
		fsPath   = "/data"
		volumeID = "vol-blocked-publish"
	)
	clusterID := GenerateClusterID(master)
	mnt := ComputeFuseMntPath(GenerateMountKeyWithFuseParams(master, fsPath, nil))
	if err := ms.AddMount(&MountInfo{
		MntPath: mnt, ClusterID: clusterID, FSPath: fsPath, MasterAddrs: master, FusePID: 11,
	}); err != nil {
		t.Fatal(err)
	}
	if err := ms.AddStageVolume(mnt, clusterID, volumeID); err != nil {
		t.Fatal(err)
	}
	fm := newSeamFuseManager(ms)
	key := getProcessKey(mnt, clusterID)
	fm.processes[key] = &FuseProcess{MntPath: mnt, ClusterID: clusterID, PID: 11, StartTime: "11"}
	var livePID atomic.Int32
	livePID.Store(11)
	fm.processAliveFn = func(pid int) bool { return pid == int(livePID.Load()) }
	fm.mountedInTable = func(string) (bool, error) { return true, nil }
	fm.probeMountRootFn = func(string) error { return nil }
	fm.killPIDFn = func(int) error { return nil }

	existingDir := t.TempDir()
	statStarted := make(chan struct{})
	releaseStat := make(chan struct{})
	var statOnce sync.Once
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
	target := filepath.Join(t.TempDir(), "target")
	publishDone := make(chan error, 1)
	go func() {
		_, err := n.NodePublishVolume(context.Background(), publishRequest(
			volumeID, target,
			map[string]string{"master-addrs": master, "fs-path": fsPath, "curvine-path": "/data/vol"},
		))
		publishDone <- err
	}()
	select {
	case <-statStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("NodePublishVolume did not reach the blocked sub-path lookup")
	}

	unstageDone := make(chan error, 1)
	go func() {
		_, err := n.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: volumeID})
		unstageDone <- err
	}()
	select {
	case err := <-unstageDone:
		if err != nil {
			close(releaseStat)
			t.Fatalf("NodeUnstageVolume while publish blocked: %v", err)
		}
	case <-time.After(2 * time.Second):
		close(releaseStat)
		t.Fatal("NodeUnstageVolume blocked behind the stalled NodePublishVolume")
	}
	if _, ok := ms.GetMount(mnt, clusterID); ok {
		t.Fatal("unstage left mount state behind")
	}

	// Simulate a fresh stage replacing the mount while the old publish is still
	// blocked. The old publish must not publish into this new generation.
	if err := ms.AddMount(&MountInfo{
		MntPath: mnt, ClusterID: clusterID, FSPath: fsPath, MasterAddrs: master, FusePID: 22,
		StageVolumes: []string{"vol-restaged"},
	}); err != nil {
		t.Fatal(err)
	}
	fm.mutex.Lock()
	fm.processes[key] = &FuseProcess{MntPath: mnt, ClusterID: clusterID, PID: 22, StartTime: "22"}
	fm.mutex.Unlock()
	livePID.Store(22)

	close(releaseStat)
	select {
	case err := <-publishDone:
		if err == nil {
			t.Fatal("stale NodePublishVolume succeeded after the mount was torn down and restaged")
		}
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("stale NodePublishVolume error code = %v, want Unavailable (err=%v)", status.Code(err), err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("stale NodePublishVolume did not finish")
	}
	if got := bindCalls.Load(); got != 0 {
		t.Fatalf("bind mount called %d time(s) after the mount generation changed, want 0", got)
	}
	if _, ok := ms.FindMountForVolume(volumeID); ok {
		t.Fatal("stale publish attached its volume reference to the restaged mount")
	}
	if mount, ok := ms.GetMount(mnt, clusterID); !ok || mount.RefCount != 0 || len(mount.Volumes) != 0 {
		t.Fatalf("restaged mount was modified by stale publish: %+v ok=%v", mount, ok)
	}
}

func TestNodePublishBlockedSubPathTimesOutAndReleasesLock(t *testing.T) {
	ms := newTestMountState(t)
	const (
		master   = "m1:8995"
		fsPath   = "/data"
		volumeID = "vol-timeout-publish"
	)
	clusterID := GenerateClusterID(master)
	mnt := ComputeFuseMntPath(GenerateMountKeyWithFuseParams(master, fsPath, nil))
	if err := ms.AddMount(&MountInfo{
		MntPath: mnt, ClusterID: clusterID, FSPath: fsPath, MasterAddrs: master, FusePID: 11,
	}); err != nil {
		t.Fatal(err)
	}
	if err := ms.AddStageVolume(mnt, clusterID, volumeID); err != nil {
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
		mountState:     ms,
		fuseManager:    fm,
		publishOps:     newTestPublishOps(t),
		subPathTimeout: 50 * time.Millisecond,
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
	target := filepath.Join(t.TempDir(), "target")
	publishDone := make(chan error, 1)
	go func() {
		_, err := n.NodePublishVolume(context.Background(), publishRequest(
			volumeID, target,
			map[string]string{"master-addrs": master, "fs-path": fsPath, "curvine-path": "/data/vol"},
		))
		publishDone <- err
	}()
	select {
	case <-statStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("NodePublishVolume did not reach the blocked sub-path lookup")
	}
	select {
	case err := <-publishDone:
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("timed-out NodePublishVolume error code = %v, want Unavailable (err=%v)", status.Code(err), err)
		}
	case <-time.After(2 * time.Second):
		release()
		t.Fatal("blocked sub-path lookup did not time out")
	}

	unstageDone := make(chan error, 1)
	go func() {
		_, err := n.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: volumeID})
		unstageDone <- err
	}()
	select {
	case err := <-unstageDone:
		if err != nil {
			release()
			t.Fatalf("NodeUnstageVolume after timed-out publish: %v", err)
		}
	case <-time.After(2 * time.Second):
		release()
		t.Fatal("NodeUnstageVolume did not acquire the lock after the publish timed out")
	}
	release()

	if got := bindCalls.Load(); got != 0 {
		t.Fatalf("bind mount called %d time(s) after a timed-out lookup, want 0", got)
	}
	if _, ok := ms.GetMount(mnt, clusterID); ok {
		t.Fatal("unstage left mount state behind after timed-out publish")
	}
}

func TestCanceledNodePublishDoesNotBindOrRecordVolume(t *testing.T) {
	ms := newTestMountState(t)
	const (
		master   = "m1:8995"
		fsPath   = "/data"
		volumeID = "vol-canceled-publish"
	)
	clusterID := GenerateClusterID(master)
	mnt := ComputeFuseMntPath(GenerateMountKeyWithFuseParams(master, fsPath, nil))
	if err := ms.AddMount(&MountInfo{
		MntPath: mnt, ClusterID: clusterID, FSPath: fsPath, MasterAddrs: master, FusePID: 11,
	}); err != nil {
		t.Fatal(err)
	}
	fm := newSeamFuseManager(ms)
	key := getProcessKey(mnt, clusterID)
	fm.processes[key] = &FuseProcess{MntPath: mnt, ClusterID: clusterID, PID: 11, StartTime: "11"}
	fm.processAliveFn = func(pid int) bool { return pid == 11 }
	fm.mountedInTable = func(string) (bool, error) { return true, nil }
	fm.probeMountRootFn = func(string) error { return nil }

	existingDir := t.TempDir()
	statStarted := make(chan struct{})
	releaseStat := make(chan struct{})
	var statOnce sync.Once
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
	target := filepath.Join(t.TempDir(), "target")
	ctx, cancel := context.WithCancel(context.Background())
	publishDone := make(chan error, 1)
	go func() {
		_, err := n.NodePublishVolume(ctx, publishRequest(
			volumeID, target,
			map[string]string{"master-addrs": master, "fs-path": fsPath, "curvine-path": "/data/vol"},
		))
		publishDone <- err
	}()
	select {
	case <-statStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("NodePublishVolume did not reach the blocked sub-path lookup")
	}

	cancel()
	close(releaseStat)
	select {
	case err := <-publishDone:
		if status.Code(err) != codes.Canceled {
			t.Fatalf("canceled NodePublishVolume error code = %v, want Canceled (err=%v)", status.Code(err), err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("canceled NodePublishVolume did not finish")
	}
	if got := bindCalls.Load(); got != 0 {
		t.Fatalf("bind mount called %d time(s) after cancellation, want 0", got)
	}
	if _, ok := ms.FindMountForVolume(volumeID); ok {
		t.Fatal("canceled publish recorded a volume reference")
	}
	if mount, ok := ms.GetMount(mnt, clusterID); ok {
		t.Fatalf("canceled publish leaked mount state after last-reference rollback: %+v", mount)
	}
	if process, ok := fm.GetFuseProcess(mnt, clusterID); ok {
		t.Fatalf("canceled publish leaked FUSE process after last-reference rollback: %+v", process)
	}
}

func TestNodePublishRollsBackBindWhenMountGenerationChanges(t *testing.T) {
	ms := newTestMountState(t)
	const (
		master   = "m1:8995"
		fsPath   = "/data"
		volumeID = "vol-bind-race"
	)
	clusterID := GenerateClusterID(master)
	mnt := ComputeFuseMntPath(GenerateMountKeyWithFuseParams(master, fsPath, nil))
	if err := ms.AddMount(&MountInfo{
		MntPath: mnt, ClusterID: clusterID, FSPath: fsPath, MasterAddrs: master, FusePID: 11,
	}); err != nil {
		t.Fatal(err)
	}
	if err := ms.AddStageVolume(mnt, clusterID, volumeID); err != nil {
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
	bindStarted := make(chan struct{})
	releaseBind := make(chan struct{})
	var bindOnce sync.Once
	var rolledBack atomic.Int32
	n := &nodeService{
		mountState:  ms,
		fuseManager: fm,
		publishOps:  newTestPublishOps(t),
		statPathFn: func(string) (os.FileInfo, error) {
			return os.Stat(existingDir)
		},
		mkdirAllFn: func(path string, perm os.FileMode) error {
			return os.MkdirAll(path, perm)
		},
		bindMountFn: func(context.Context, string, string, bool) error {
			bindOnce.Do(func() { close(bindStarted) })
			<-releaseBind
			return nil
		},
		lazyUnmount: func(string) error {
			rolledBack.Add(1)
			return nil
		},
	}
	target := filepath.Join(t.TempDir(), "target")
	publishDone := make(chan error, 1)
	go func() {
		_, err := n.NodePublishVolume(context.Background(), publishRequest(
			volumeID, target,
			map[string]string{"master-addrs": master, "fs-path": fsPath, "curvine-path": "/data/vol"},
		))
		publishDone <- err
	}()
	select {
	case <-bindStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("NodePublishVolume did not reach the blocked bind mount")
	}

	unstageDone := make(chan error, 1)
	go func() {
		_, err := n.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: volumeID})
		unstageDone <- err
	}()
	select {
	case err := <-unstageDone:
		if err != nil {
			close(releaseBind)
			t.Fatalf("NodeUnstageVolume while bind blocked: %v", err)
		}
	case <-time.After(2 * time.Second):
		close(releaseBind)
		t.Fatal("NodeUnstageVolume blocked behind the stalled bind mount")
	}

	// The generation check, not a missing mount entry, must stop AddVolume.
	if err := ms.AddMount(&MountInfo{
		MntPath: mnt, ClusterID: clusterID, FSPath: fsPath, MasterAddrs: master, FusePID: 22,
	}); err != nil {
		t.Fatal(err)
	}

	close(releaseBind)
	select {
	case err := <-publishDone:
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("superseded NodePublishVolume error code = %v, want Unavailable (err=%v)", status.Code(err), err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("superseded NodePublishVolume did not finish")
	}
	if got := rolledBack.Load(); got != 1 {
		t.Fatalf("rollback count = %d, want 1", got)
	}
	if _, ok := ms.FindMountForVolume(volumeID); ok {
		t.Fatal("superseded publish recorded a volume reference")
	}
	if mount, ok := ms.GetMount(mnt, clusterID); !ok || mount.RefCount != 0 || len(mount.Volumes) != 0 {
		t.Fatalf("superseded publish modified the restaged mount: %+v ok=%v", mount, ok)
	}
}
