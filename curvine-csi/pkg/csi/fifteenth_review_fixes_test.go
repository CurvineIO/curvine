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
)

func newHealthySharedPublishNode(t *testing.T, ownerVolume, master, fsPath string, statFn func(string) (os.FileInfo, error), bindCalls *atomic.Int32) (*MountState, *FuseManager, *nodeService, string) {
	t.Helper()
	ms := newTestMountState(t)
	clusterID := GenerateClusterID(master)
	mnt := ComputeFuseMntPath(GenerateMountKeyWithFuseParams(master, fsPath, nil))
	if err := ms.AddMount(&MountInfo{
		MntPath:     mnt,
		ClusterID:   clusterID,
		FSPath:      fsPath,
		MasterAddrs: master,
		FusePID:     11,
		RefCount:    1,
		Volumes:     []string{ownerVolume},
	}); err != nil {
		t.Fatalf("AddMount: %v", err)
	}
	fm := newSeamFuseManager(ms)
	key := getProcessKey(mnt, clusterID)
	fm.processes[key] = &FuseProcess{MntPath: mnt, ClusterID: clusterID, PID: 11, StartTime: "11"}
	fm.processAliveFn = func(pid int) bool { return pid == 11 }
	fm.mountedInTable = func(string) (bool, error) { return true, nil }
	fm.probeMountRootFn = func(string) error { return nil }

	n := &nodeService{
		mountState:  ms,
		fuseManager: fm,
		publishOps:  newTestPublishOps(t),
		statPathFn:  statFn,
		targetBindMatchesFn: func(string, string, string, bool) (bool, error) {
			return false, nil
		},
		mountedInTable: func(string) (bool, error) { return false, nil },
		lazyUnmount:    func(string) error { return nil },
		mkdirAllFn:     func(path string, perm os.FileMode) error { return os.MkdirAll(path, perm) },
		bindMountFn: func(context.Context, string, string, bool) error {
			if bindCalls != nil {
				bindCalls.Add(1)
			}
			return nil
		},
	}
	return ms, fm, n, mnt
}

func stageRequest(volumeID, stagingPath, master, fsPath string) *csipb.NodeStageVolumeRequest {
	return &csipb.NodeStageVolumeRequest{
		VolumeId:          volumeID,
		StagingTargetPath: stagingPath,
		VolumeContext: map[string]string{
			"master-addrs": master,
			"fs-path":      fsPath,
		},
	}
}

func TestNodePublishRollsBackPendingOwnershipAfterUnrelatedStage(t *testing.T) {
	const (
		master = "m1:8995"
		fsPath = "/data"
	)
	ownerVolume := GenerateVolumeHandle(master, fsPath, "pvc-owner-epoch-stage")
	pendingVolume := GenerateVolumeHandle(master, fsPath, "pvc-pending-epoch-stage")
	stagedVolume := GenerateVolumeHandle(master, fsPath, "pvc-unrelated-stage")
	statEntered := make(chan struct{})
	releaseStat := make(chan struct{})
	var (
		statOnce    sync.Once
		releaseOnce sync.Once
	)
	release := func() { releaseOnce.Do(func() { close(releaseStat) }) }
	defer release()
	var bindCalls atomic.Int32
	ms, _, n, mnt := newHealthySharedPublishNode(t, ownerVolume, master, fsPath, func(string) (os.FileInfo, error) {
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

	mount, ok := ms.GetMount(mnt, clusterID)
	if !ok || !containsVolume(mount.StageVolumes, pendingVolume) {
		t.Fatalf("pending ownership missing before stage: %+v ok=%v", mount, ok)
	}
	epochBeforeStage := n.getMountEpoch(mnt, clusterID)

	stagingPath := filepath.Join(t.TempDir(), "staging")
	if _, err := n.NodeStageVolume(context.Background(), stageRequest(stagedVolume, stagingPath, master, fsPath)); err != nil {
		release()
		t.Fatalf("NodeStageVolume(unrelated): %v", err)
	}
	if got := n.getMountEpoch(mnt, clusterID); got == epochBeforeStage {
		release()
		t.Fatal("unrelated Stage did not advance the mount lifecycle epoch")
	}
	mount, ok = ms.GetMount(mnt, clusterID)
	if !ok || !containsVolume(mount.StageVolumes, pendingVolume) || !containsVolume(mount.StageVolumes, stagedVolume) {
		release()
		t.Fatalf("mount before pending rollback = %+v, want both staged volumes", mount)
	}

	release()
	select {
	case err := <-publishDone:
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("NodePublishVolume error code = %v, want Unavailable (err=%v)", status.Code(err), err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("NodePublishVolume did not finish after sub-path failure")
	}

	mount, ok = ms.GetMount(mnt, clusterID)
	if !ok {
		t.Fatal("shared mount disappeared after pending rollback")
	}
	if containsVolume(mount.StageVolumes, pendingVolume) || containsVolume(mount.Volumes, pendingVolume) {
		t.Fatalf("failed publish ownership was not rolled back after unrelated stage: %+v", mount)
	}
	if !containsVolume(mount.StageVolumes, stagedVolume) {
		t.Fatalf("unrelated staged reference was removed: %+v", mount)
	}
	if mount.RefCount != 1 || len(mount.Volumes) != 1 || mount.Volumes[0] != ownerVolume {
		t.Fatalf("owner references changed: %+v", mount)
	}
	if got := bindCalls.Load(); got != 0 {
		t.Fatalf("bind calls = %d, want 0 for failed publish", got)
	}
}

func TestNodePublishRollbackPreservesLaterStageClaim(t *testing.T) {
	const (
		master = "m1:8995"
		fsPath = "/data"
	)
	ownerVolume := GenerateVolumeHandle(master, fsPath, "pvc-owner-later-claim")
	pendingVolume := GenerateVolumeHandle(master, fsPath, "pvc-pending-later-claim")
	statEntered := make(chan struct{})
	releaseStat := make(chan struct{})
	var (
		statOnce    sync.Once
		releaseOnce sync.Once
	)
	release := func() { releaseOnce.Do(func() { close(releaseStat) }) }
	defer release()
	var bindCalls atomic.Int32
	ms, _, n, mnt := newHealthySharedPublishNode(t, ownerVolume, master, fsPath, func(string) (os.FileInfo, error) {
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

	if _, err := n.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: pendingVolume}); err != nil {
		release()
		t.Fatalf("NodeUnstageVolume(pending): %v", err)
	}
	stagingPath := filepath.Join(t.TempDir(), "staging")
	if _, err := n.NodeStageVolume(context.Background(), stageRequest(pendingVolume, stagingPath, master, fsPath)); err != nil {
		release()
		t.Fatalf("NodeStageVolume(pending): %v", err)
	}
	mount, ok := ms.GetMount(mnt, clusterID)
	if !ok || !containsVolume(mount.StageVolumes, pendingVolume) {
		release()
		t.Fatalf("later Stage claim missing before rollback: %+v ok=%v", mount, ok)
	}

	release()
	select {
	case err := <-publishDone:
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("NodePublishVolume error code = %v, want Unavailable (err=%v)", status.Code(err), err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("NodePublishVolume did not finish after sub-path failure")
	}

	mount, ok = ms.GetMount(mnt, clusterID)
	if !ok || !containsVolume(mount.StageVolumes, pendingVolume) {
		t.Fatalf("stale publish rollback removed later Stage claim: %+v ok=%v", mount, ok)
	}
	if pending, ok := ms.FindMountForVolume(pendingVolume); !ok || pending.MntPath != mnt {
		t.Fatalf("later staged volume not discoverable after stale rollback: %+v ok=%v", pending, ok)
	}
	if got := bindCalls.Load(); got != 0 {
		t.Fatalf("bind calls = %d, want 0 for failed publish", got)
	}
}

func TestNodePublishRepeatedSubPathTimeoutsSharePendingWork(t *testing.T) {
	const (
		ownerVolume = "vol-owner-repeat-timeout"
		volume      = "vol-repeat-timeout"
		master      = "m1:8995"
		fsPath      = "/data"
	)
	existingDir := t.TempDir()
	statEntered := make(chan struct{})
	releaseStat := make(chan struct{})
	var (
		statOnce    sync.Once
		releaseOnce sync.Once
		statCalls   atomic.Int32
	)
	release := func() { releaseOnce.Do(func() { close(releaseStat) }) }
	defer release()
	ms, _, n, mnt := newHealthySharedPublishNode(t, ownerVolume, master, fsPath, func(string) (os.FileInfo, error) {
		statCalls.Add(1)
		statOnce.Do(func() { close(statEntered) })
		<-releaseStat
		return os.Stat(existingDir)
	}, nil)
	clusterID := GenerateClusterID(master)
	n.subPathTimeout = 50 * time.Millisecond
	target := filepath.Join(t.TempDir(), "target")

	for attempt := 1; attempt <= 2; attempt++ {
		publishDone := make(chan error, 1)
		go func() {
			_, err := n.NodePublishVolume(context.Background(), publishRequest(
				volume, target,
				map[string]string{"master-addrs": master, "fs-path": fsPath, "curvine-path": "/data/pending"},
			))
			publishDone <- err
		}()
		if attempt == 1 {
			select {
			case <-statEntered:
			case <-time.After(2 * time.Second):
				t.Fatal("NodePublishVolume did not reach blocked sub-path stat")
			}
		}
		select {
		case err := <-publishDone:
			if status.Code(err) != codes.Unavailable {
				t.Fatalf("attempt %d error code = %v, want Unavailable (err=%v)", attempt, status.Code(err), err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("NodePublishVolume did not time out")
		}
		if got := statCalls.Load(); got != 1 {
			t.Fatalf("after attempt %d stat calls = %d, want 1 shared blocked stat", attempt, got)
		}
		n.subPathOpsMu.Lock()
		pendingOps := len(n.subPathOps)
		n.subPathOpsMu.Unlock()
		if pendingOps != 1 {
			t.Fatalf("after attempt %d pending sub-path ops = %d, want 1", attempt, pendingOps)
		}
		mount, ok := ms.GetMount(mnt, clusterID)
		if !ok {
			t.Fatal("shared mount disappeared after timed-out publish")
		}
		if containsVolume(mount.StageVolumes, volume) || containsVolume(mount.Volumes, volume) {
			t.Fatalf("attempt %d left pending ownership behind: %+v", attempt, mount)
		}
	}

	release()
	deadline := time.After(2 * time.Second)
	for {
		n.subPathOpsMu.Lock()
		pendingOps := len(n.subPathOps)
		n.subPathOpsMu.Unlock()
		if pendingOps == 0 {
			break
		}
		select {
		case <-deadline:
			t.Fatalf("pending sub-path ops = %d after blocked stat completed, want 0", pendingOps)
		case <-time.After(5 * time.Millisecond):
		}
	}
	if got := statCalls.Load(); got != 1 {
		t.Fatalf("stat calls = %d, want 1", got)
	}
}

func TestNodePublishPendingRollbackTearsDownMountAfterOwnerUnstage(t *testing.T) {
	const (
		master = "m1:8995"
		fsPath = "/data"
	)
	ownerVolume := GenerateVolumeHandle(master, fsPath, "pvc-owner-interleave")
	const pendingVolume = "opaque-pending-interleave"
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
	mount, ok := ms.GetMount(mnt, clusterID)
	if !ok || len(mount.Volumes) != 0 || !containsVolume(mount.StageVolumes, pendingVolume) {
		release()
		t.Fatalf("mount after owner unstage = %+v ok=%v, want only pending staged ref", mount, ok)
	}
	if _, ok := fm.GetFuseProcess(mnt, clusterID); !ok {
		release()
		t.Fatal("owner unstage stopped FUSE while pending publish reference remained")
	}

	release()
	select {
	case err := <-publishDone:
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("NodePublishVolume error code = %v, want Unavailable (err=%v)", status.Code(err), err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("NodePublishVolume did not finish after sub-path failure")
	}

	if mount, ok := ms.GetMount(mnt, clusterID); ok {
		t.Fatalf("last pending reference rollback leaked mount state: %+v", mount)
	}
	if process, ok := fm.GetFuseProcess(mnt, clusterID); ok {
		t.Fatalf("last pending reference rollback leaked FUSE process: %+v", process)
	}
	if got := bindCalls.Load(); got != 0 {
		t.Fatalf("bind calls = %d, want 0", got)
	}
}

func TestNodePublishPendingRollbackKeepsReferenceUntilTeardownSucceeds(t *testing.T) {
	const (
		master = "m1:8995"
		fsPath = "/data"
	)
	ownerVolume := GenerateVolumeHandle(master, fsPath, "pvc-owner-teardown-retry")
	const pendingVolume = "opaque-pending-teardown-retry"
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
			t.Fatalf("NodePublishVolume error code = %v, want Unavailable (err=%v)", status.Code(err), err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("NodePublishVolume did not finish after sub-path failure")
	}

	if pending, ok := ms.FindMountForVolume(pendingVolume); !ok || pending.MntPath != mnt ||
		pending.StageVolumes[0] != pendingVolume {
		t.Fatalf("failed teardown dropped final pending reference: %+v ok=%v", pending, ok)
	}

	fm.killPIDFn = func(int) error { return nil }
	if _, err := n.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: pendingVolume}); err != nil {
		t.Fatalf("retried NodeUnstageVolume(pending): %v", err)
	}
	if mount, ok := ms.GetMount(mnt, clusterID); ok {
		t.Fatalf("retried unstage left mount state behind: %+v", mount)
	}
	if process, ok := fm.GetFuseProcess(mnt, clusterID); ok {
		t.Fatalf("retried unstage left FUSE process behind: %+v", process)
	}
	if got := bindCalls.Load(); got != 0 {
		t.Fatalf("bind calls = %d, want 0", got)
	}
}
