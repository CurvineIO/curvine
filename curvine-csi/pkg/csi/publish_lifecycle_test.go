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
	"reflect"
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
	ktesting "k8s.io/client-go/testing"
)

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

func TestNodePublishHealthySharedMountPersistsPendingOwnership(t *testing.T) {
	const (
		ownerVolume   = "vol-owner"
		pendingVolume = "opaque-healthy-shared-publish-race"
		master        = "m1:8995"
		fsPath        = "/data"
	)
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

	existingDir := t.TempDir()
	statEntered := make(chan struct{})
	releaseStat := make(chan struct{})
	var (
		statOnce    sync.Once
		releaseOnce sync.Once
	)
	release := func() { releaseOnce.Do(func() { close(releaseStat) }) }
	defer release()

	var (
		bindCalls     atomic.Int32
		targetMounted atomic.Bool
	)
	n := &nodeService{publishOps: newTestPublishOps(t),
		mountState:  ms,
		fuseManager: fm,
		statPathFn: func(string) (os.FileInfo, error) {
			statOnce.Do(func() { close(statEntered) })
			<-releaseStat
			return os.Stat(existingDir)
		},
		targetBindMatchesFn: func(string, string, string, bool) (bool, error) { return false, nil },
		mountedInTable:      func(string) (bool, error) { return targetMounted.Load(), nil },
		lazyUnmount: func(string) error {
			targetMounted.Store(false)
			return nil
		},
		mkdirAllFn: func(path string, perm os.FileMode) error { return os.MkdirAll(path, perm) },
		bindMountFn: func(context.Context, string, string, bool) error {
			bindCalls.Add(1)
			targetMounted.Store(true)
			return nil
		},
	}

	target := filepath.Join(t.TempDir(), "target")
	publishDone := make(chan error, 1)
	go func() {
		_, err := n.NodePublishVolume(context.Background(), publishRequest(
			pendingVolume, target,
			map[string]string{"master-addrs": master, "fs-path": fsPath, "curvine-path": "/data/pvc-b"},
		))
		publishDone <- err
	}()
	select {
	case <-statEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("NodePublishVolume did not reach sub-path I/O")
	}

	pending, ok := ms.FindMountForVolume(pendingVolume)
	if !ok {
		t.Fatal("healthy-mount publish did not persist pending ownership before sub-path I/O")
	}
	if pending.MntPath != mnt || pending.ClusterID != clusterID || !containsVolume(pending.StageVolumes, pendingVolume) {
		t.Fatalf("pending ownership = %+v, want staged on %s@%s", pending, mnt, clusterID)
	}
	mount, ok := ms.GetMount(mnt, clusterID)
	if !ok || mount.RefCount != 1 || !reflect.DeepEqual(mount.Volumes, []string{ownerVolume}) {
		t.Fatalf("shared mount state changed before unstage: %+v ok=%v", mount, ok)
	}

	unstageDone := make(chan error, 1)
	go func() {
		_, err := n.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: pendingVolume})
		unstageDone <- err
	}()
	select {
	case err := <-unstageDone:
		if err != nil {
			t.Fatalf("NodeUnstageVolume: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("NodeUnstageVolume blocked on pending ownership")
	}

	mount, ok = ms.GetMount(mnt, clusterID)
	if !ok {
		t.Fatal("shared mount disappeared after unstaging pending volume")
	}
	if mount.RefCount != 1 || !reflect.DeepEqual(mount.Volumes, []string{ownerVolume}) || len(mount.StageVolumes) != 0 {
		t.Fatalf("mount after unstage = %+v, want only owner %s", mount, ownerVolume)
	}

	release()
	select {
	case err := <-publishDone:
		if err == nil {
			t.Fatal("NodePublishVolume succeeded after its pending ownership was released")
		}
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("NodePublishVolume error code = %v, want Unavailable (err=%v)", status.Code(err), err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("NodePublishVolume did not finish after releasing sub-path I/O")
	}
	if got := bindCalls.Load(); got != 0 {
		t.Fatalf("bind calls = %d, want 0 after unstage superseded publish", got)
	}
	if targetMounted.Load() {
		t.Fatal("target was mounted after unstage superseded publish")
	}
	if found, ok := ms.FindMountForVolume(pendingVolume); ok {
		t.Fatalf("pending volume ownership restored after unstage: %+v", found)
	}
	process, ok := fm.GetFuseProcess(mnt, clusterID)
	if !ok || process.PID != 11 {
		t.Fatalf("shared FUSE process changed after unstaging only the pending volume: %+v ok=%v", process, ok)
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

func TestStalePublishRollbackDoesNotUnmountNewerPublish(t *testing.T) {
	ms := newTestMountState(t)
	const (
		master  = "m1:8995"
		fsPath  = "/data"
		volume  = "vol-target-race"
		keepVol = "vol-keep"
	)
	clusterID := GenerateClusterID(master)
	mnt := ComputeFuseMntPath(GenerateMountKeyWithFuseParams(master, fsPath, nil))
	if err := ms.AddMount(&MountInfo{
		MntPath: mnt, ClusterID: clusterID, FSPath: fsPath, MasterAddrs: master, FusePID: 11,
		StageVolumes: []string{volume, keepVol},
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
	var targetMu sync.Mutex
	var mounted bool
	var unmountCalls atomic.Int32
	firstBindStarted := make(chan struct{})
	releaseFirstBind := make(chan struct{})
	var bindCalls atomic.Int32
	releaseOnce := sync.OnceFunc(func() { close(releaseFirstBind) })
	defer releaseOnce()

	n := &nodeService{publishOps: newTestPublishOps(t),
		mountState:  ms,
		fuseManager: fm,
		statPathFn: func(string) (os.FileInfo, error) {
			return os.Stat(existingDir)
		},
		mkdirAllFn: func(path string, perm os.FileMode) error {
			return os.MkdirAll(path, perm)
		},
		bindMountFn: func(_ context.Context, _, _ string, _ bool) error {
			if bindCalls.Add(1) == 1 {
				targetMu.Lock()
				mounted = true
				targetMu.Unlock()
				close(firstBindStarted)
				<-releaseFirstBind
				return nil
			}
			targetMu.Lock()
			mounted = true
			targetMu.Unlock()
			return nil
		},
		mountedInTable: func(string) (bool, error) {
			targetMu.Lock()
			defer targetMu.Unlock()
			return mounted, nil
		},
		lazyUnmount: func(string) error {
			unmountCalls.Add(1)
			targetMu.Lock()
			mounted = false
			targetMu.Unlock()
			return nil
		},
	}

	target := filepath.Join(t.TempDir(), "target")
	request := func() *csipb.NodePublishVolumeRequest {
		return publishRequest(volume, target, map[string]string{
			"master-addrs": master,
			"fs-path":      fsPath,
			"curvine-path": "/data/vol",
		})
	}

	olderDone := make(chan error, 1)
	go func() {
		_, err := n.NodePublishVolume(context.Background(), request())
		olderDone <- err
	}()
	select {
	case <-firstBindStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("older publish did not reach bind")
	}

	if _, err := n.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: volume}); err != nil {
		releaseOnce()
		t.Fatalf("NodeUnstageVolume: %v", err)
	}

	newerDone := make(chan error, 1)
	go func() {
		_, err := n.NodePublishVolume(context.Background(), request())
		newerDone <- err
	}()

	select {
	case err := <-newerDone:
		releaseOnce()
		t.Fatalf("newer publish completed while older publish still held the target: %v", err)
	case <-time.After(150 * time.Millisecond):
	}

	releaseOnce()
	select {
	case err := <-olderDone:
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("stale publish error code = %v, want Unavailable (err=%v)", status.Code(err), err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("stale publish did not finish after bind was released")
	}

	select {
	case err := <-newerDone:
		if err != nil {
			t.Fatalf("newer publish failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("newer publish did not finish")
	}

	targetMu.Lock()
	finalMounted := mounted
	targetMu.Unlock()
	if !finalMounted {
		t.Fatal("stale publish rollback unmounted the newer publish's mount")
	}
	if got := unmountCalls.Load(); got == 0 {
		t.Fatal("stale publish did not roll back its own bind")
	}
	mount, ok := ms.GetMount(mnt, clusterID)
	if !ok || !containsVolume(mount.Volumes, volume) {
		t.Fatalf("newer publish did not record volume reference: %+v ok=%v", mount, ok)
	}
}

func TestNodePublishCanceledRetryKeepsRecoveredStageOwnership(t *testing.T) {
	const (
		volume = "vol-recovered-ownership"
		master = "m1:8995"
		fsPath = "/data"
	)
	env := newPublishTestEnv(t, volume, fsPath, master)
	if err := env.ms.RemoveVolume(env.mnt, env.clusterID, volume); err != nil {
		t.Fatalf("RemoveVolume setup: %v", err)
	}
	if _, ok := env.ms.FindMountForVolume(volume); ok {
		t.Fatal("setup left a stored volume reference")
	}
	if mount, ok := env.ms.GetMount(env.mnt, env.clusterID); !ok || len(mount.StageVolumes) != 0 {
		t.Fatalf("setup mount = %+v ok=%v, want live mount without volume refs", mount, ok)
	}

	target := filepath.Join(t.TempDir(), "target")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var unmountCalls, bindCalls atomic.Int32
	env.n.targetBindMatchesFn = func(string, string, string, bool) (bool, error) {
		cancel()
		return true, nil
	}
	env.n.mountedInTable = func(string) (bool, error) {
		t.Error("mountedInTable called for a matching target")
		return false, nil
	}
	env.n.lazyUnmount = func(string) error {
		unmountCalls.Add(1)
		return nil
	}
	env.n.bindMountFn = func(context.Context, string, string, bool) error {
		bindCalls.Add(1)
		return fmt.Errorf("unexpected bind")
	}

	_, err := env.n.NodePublishVolume(ctx, publishRequest(
		volume, target,
		map[string]string{"master-addrs": master, "fs-path": fsPath, "curvine-path": "/data/vol"},
	))
	if status.Code(err) != codes.Canceled {
		t.Fatalf("NodePublishVolume error code = %v, want Canceled (err=%v)", status.Code(err), err)
	}
	if got := unmountCalls.Load(); got != 0 {
		t.Fatalf("lazyUnmount calls = %d, want 0", got)
	}
	if got := bindCalls.Load(); got != 0 {
		t.Fatalf("bind calls = %d, want 0", got)
	}

	mount, ok := env.ms.GetMount(env.mnt, env.clusterID)
	if !ok {
		t.Fatal("canceled retry dropped the live mount entry")
	}
	if !containsVolume(mount.StageVolumes, volume) || len(mount.Volumes) != 0 {
		t.Fatalf("mount refs after canceled retry = %+v, want recovered stage reference preserved", mount)
	}
	if _, ok := env.n.fuseManager.GetFuseProcess(env.mnt, env.clusterID); !ok {
		t.Fatal("canceled retry stopped the FUSE process backing the existing target bind")
	}
	reloaded := newTestMountStateFrom(t, env.ms.client)
	if mount, ok := reloaded.GetMount(env.mnt, env.clusterID); !ok || !containsVolume(mount.StageVolumes, volume) {
		t.Fatalf("persisted mount after canceled retry = %+v ok=%v, want recovered stage reference", mount, ok)
	}

	if _, err := env.n.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: volume}); err != nil {
		t.Fatalf("NodeUnstageVolume: %v", err)
	}
	if mount, ok := env.ms.GetMount(env.mnt, env.clusterID); ok {
		t.Fatalf("explicit Unstage left mount state behind: %+v", mount)
	}
	if process, ok := env.n.fuseManager.GetFuseProcess(env.mnt, env.clusterID); ok {
		t.Fatalf("explicit Unstage left FUSE process behind: %+v", process)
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
	n := &nodeService{publishOps: newTestPublishOps(t),
		mountState:  ms,
		fuseManager: fm,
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
	n := &nodeService{publishOps: newTestPublishOps(t),
		mountState:  ms,
		fuseManager: fm,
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
	n := &nodeService{publishOps: newTestPublishOps(t),
		mountState:  ms,
		fuseManager: fm,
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

func TestNodePublishAndStageRejectDisallowedParameters(t *testing.T) {
	n := &nodeService{publishOps: newTestPublishOps(t)}
	rejected := map[string]string{
		"master-addrs": "m1:8995",
		"curvine-path": "/data/vol",
		"fs-path":      "/data",
		"mnt-path":     "/tmp/escape",
	}

	_, err := n.NodePublishVolume(context.Background(), publishRequest("abcdef12@/data@pv", "/target", rejected))
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("NodePublish mnt-path error code = %v, want InvalidArgument", status.Code(err))
	}

	_, err = n.NodeStageVolume(context.Background(), &csipb.NodeStageVolumeRequest{
		VolumeId:          "abcdef12@/data@pv",
		StagingTargetPath: "/stage",
		VolumeContext:     rejected,
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("NodeStage mnt-path error code = %v, want InvalidArgument", status.Code(err))
	}
}

func TestNodePublishDoesNotTrustStaleFuseStateAndFailsWhenRestageFails(t *testing.T) {
	ms := newTestMountState(t)
	const master = "m1:8995"
	const fsPath = "/data"
	cluster := GenerateClusterID(master)
	mnt := ComputeFuseMntPath(GenerateMountKeyWithFuseParams(master, fsPath, nil))
	if err := ms.AddMount(&MountInfo{
		MntPath: mnt, ClusterID: cluster, FSPath: fsPath, MasterAddrs: master, FusePID: 999,
	}); err != nil {
		t.Fatal(err)
	}
	fm := newSeamFuseManager(ms)
	key := getProcessKey(mnt, cluster)
	fm.processes[key] = &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 999}
	fm.processAliveFn = func(int) bool { return false }
	fm.spawnFuseFn = func(context.Context, fuseSpawnRequest) (*FuseProcess, error) {
		return nil, errors.New("spawn failed")
	}
	n := &nodeService{publishOps: newTestPublishOps(t), mountState: ms, fuseManager: fm}
	target := filepath.Join(t.TempDir(), "target")

	_, err := n.NodePublishVolume(context.Background(), publishRequest(
		cluster+"@/data@pv", target,
		map[string]string{"master-addrs": master, "fs-path": fsPath, "curvine-path": "/data/vol"},
	))
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("error code = %v, want Unavailable (err=%v)", status.Code(err), err)
	}
	if _, statErr := os.Stat(target); !os.IsNotExist(statErr) {
		t.Fatalf("publish created the target path despite an unavailable FUSE mount: %v", statErr)
	}
}

func TestNodePublishRejectsRestageThatPreservesStageToken(t *testing.T) {
	root := t.TempDir()
	t.Setenv(EnvCSILockDir, root)
	t.Setenv(EnvFuseStagingBaseDir, root)
	const (
		master = "m1:8995"
		fsPath = "/data"
	)
	ownerVolume := GenerateVolumeHandle(master, fsPath, "pvc-owner-restaged-token")
	pendingVolume := GenerateVolumeHandle(master, fsPath, "pvc-pending-restaged-token")
	existingDir := t.TempDir()
	bindEntered := make(chan struct{})
	releaseBind := make(chan struct{})
	var bindOnce, releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseBind) }) }
	defer release()
	var bindCalls atomic.Int32
	ms, _, n, mnt := newHealthySharedPublishNode(t, ownerVolume, master, fsPath,
		func(string) (os.FileInfo, error) { return os.Stat(existingDir) }, &bindCalls)
	clusterID := GenerateClusterID(master)
	target := filepath.Join(root, "target")
	if err := ms.UpdateFusePID(mnt, clusterID, 11); err != nil {
		t.Fatalf("UpdateFusePID initial: %v", err)
	}
	initial, ok := ms.GetMount(mnt, clusterID)
	if !ok || initial.runtimeGeneration == 0 {
		t.Fatalf("initial mount generation missing: %+v ok=%v", initial, ok)
	}
	var rollbackCalls atomic.Int32
	n.lazyUnmount = func(string) error {
		rollbackCalls.Add(1)
		return nil
	}
	n.bindMountFn = func(context.Context, string, string, bool) error {
		bindCalls.Add(1)
		bindOnce.Do(func() { close(bindEntered) })
		<-releaseBind
		return nil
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
	case <-bindEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("NodePublishVolume did not reach bind")
	}
	beforeRestage, ok := ms.GetMount(mnt, clusterID)
	if !ok {
		t.Fatal("mount missing before restage")
	}
	pendingToken := beforeRestage.stageOwnershipToken(pendingVolume)
	if pendingToken == 0 || !containsVolume(beforeRestage.StageVolumes, pendingVolume) {
		t.Fatalf("pending stage token missing before restage: %+v", beforeRestage)
	}

	// Another CSI instance restages the shared mount under a new runtime
	// generation while the publishing volume's stage token is untouched.
	msB := newTestMountStateFrom(t, ms.client)
	if err := msB.UpdateFusePID(mnt, clusterID, 22); err != nil {
		release()
		t.Fatalf("restage UpdateFusePID B: %v", err)
	}
	afterRestage, ok := msB.GetMount(mnt, clusterID)
	if !ok {
		release()
		t.Fatal("mount missing after restage")
	}
	if got := afterRestage.stageOwnershipToken(pendingVolume); got != pendingToken {
		release()
		t.Fatalf("restage changed publishing stage token from %d to %d", pendingToken, got)
	}
	if afterRestage.runtimeGeneration <= initial.runtimeGeneration {
		release()
		t.Fatalf("restage runtime generation = %d, want > %d",
			afterRestage.runtimeGeneration, initial.runtimeGeneration)
	}

	release()
	select {
	case err := <-publishDone:
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("NodePublishVolume error code = %v, want Unavailable (err=%v)", status.Code(err), err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("NodePublishVolume did not finish after restage")
	}
	if got := bindCalls.Load(); got != 1 {
		t.Fatalf("bind calls = %d, want 1", got)
	}
	if got := rollbackCalls.Load(); got != 1 {
		t.Fatalf("rollback unmount calls = %d, want 1", got)
	}
	persisted, ok := newTestMountStateFrom(t, ms.client).GetMount(mnt, clusterID)
	if !ok {
		t.Fatal("shared mount disappeared after rejected publish")
	}
	if containsVolume(persisted.Volumes, pendingVolume) || containsVolume(persisted.StageVolumes, pendingVolume) {
		t.Fatalf("superseded publish retained ownership: %+v", persisted)
	}
	if !containsVolume(persisted.Volumes, ownerVolume) && !containsVolume(persisted.StageVolumes, ownerVolume) {
		t.Fatalf("owner reference lost after rejected publish: %+v", persisted)
	}
}

func TestNodePublishPromotesReadyMountAfterColdProcessAdoption(t *testing.T) {
	root := t.TempDir()
	t.Setenv(EnvCSILockDir, root)
	t.Setenv(EnvFuseStagingBaseDir, root)
	const (
		master = "m1:8995"
		fsPath = "/data"
	)
	const (
		adoptedPID          = 4242
		persistedGeneration = uint64(1) << 62
	)
	clusterID := GenerateClusterID(master)
	mnt := ComputeFuseMntPath(GenerateMountKeyWithFuseParams(master, fsPath, nil))
	ownerVolume := GenerateVolumeHandle(master, fsPath, "pvc-owner-cold-adopt")
	pendingVolume := GenerateVolumeHandle(master, fsPath, "pvc-pending-cold-adopt")

	previous := newTestMountState(t)
	if err := previous.AddMount(&MountInfo{
		MntPath:           mnt,
		ClusterID:         clusterID,
		FSPath:            fsPath,
		MasterAddrs:       master,
		FusePID:           adoptedPID,
		RefCount:          1,
		Volumes:           []string{ownerVolume},
		runtimeGeneration: persistedGeneration,
	}); err != nil {
		t.Fatalf("AddMount: %v", err)
	}

	cold := newTestMountStateFrom(t, previous.client)
	loaded, ok := cold.GetMount(mnt, clusterID)
	if !ok || loaded.FusePID != adoptedPID || loaded.runtimeGeneration != persistedGeneration {
		t.Fatalf("cold-loaded mount = %+v ok=%v, want PID %d generation %d",
			loaded, ok, adoptedPID, persistedGeneration)
	}

	fm := newSeamFuseManager(cold)
	fm.processAliveFn = func(pid int) bool { return pid == adoptedPID }
	fm.listFuseProcsFn = func(path string) []fuseProcInfo {
		if path != mnt {
			return nil
		}
		return []fuseProcInfo{{PID: adoptedPID, StartTime: "4242"}}
	}
	fm.mountedInTable = func(string) (bool, error) { return true, nil }
	fm.probeMountRootFn = func(string) error { return nil }
	fm.spawnFuseFn = func(context.Context, fuseSpawnRequest) (*FuseProcess, error) {
		return nil, errors.New("cold ready mount must not restage")
	}

	existingDir := t.TempDir()
	var bindCalls atomic.Int32
	n := &nodeService{
		mountState:  cold,
		fuseManager: fm,
		publishOps:  newTestPublishOps(t),
		statPathFn:  func(string) (os.FileInfo, error) { return os.Stat(existingDir) },
		targetBindMatchesFn: func(string, string, string, bool) (bool, error) {
			return false, nil
		},
		mountedInTable: func(string) (bool, error) { return false, nil },
		lazyUnmount:    func(string) error { return nil },
		mkdirAllFn:     func(path string, perm os.FileMode) error { return os.MkdirAll(path, perm) },
		bindMountFn: func(context.Context, string, string, bool) error {
			bindCalls.Add(1)
			return nil
		},
	}

	target := filepath.Join(t.TempDir(), "target")
	if _, err := n.NodePublishVolume(context.Background(), publishRequest(
		pendingVolume, target,
		map[string]string{"master-addrs": master, "fs-path": fsPath, "curvine-path": "/data/pending"},
	)); err != nil {
		t.Fatalf("NodePublishVolume after cold adoption: %v", err)
	}

	adopted, ok := fm.GetFuseProcess(mnt, clusterID)
	if !ok || adopted.PID != adoptedPID || !adopted.adopted {
		t.Fatalf("adopted process = %+v ok=%v, want adopted PID %d", adopted, ok, adoptedPID)
	}
	if adopted.generation == persistedGeneration {
		t.Fatalf("adopted process reused persisted generation %d", persistedGeneration)
	}
	if got := bindCalls.Load(); got != 1 {
		t.Fatalf("bind calls = %d, want 1", got)
	}
	mount, ok := cold.GetMount(mnt, clusterID)
	if !ok {
		t.Fatal("shared mount disappeared after cold-adopt publish")
	}
	if mount.runtimeGeneration != persistedGeneration {
		t.Fatalf("runtime generation = %d, want persisted %d", mount.runtimeGeneration, persistedGeneration)
	}
	if mount.RefCount != 2 || !containsVolume(mount.Volumes, ownerVolume) ||
		!containsVolume(mount.Volumes, pendingVolume) || containsVolume(mount.StageVolumes, pendingVolume) {
		t.Fatalf("promoted mount state = %+v, want %s and %s published", mount, ownerVolume, pendingVolume)
	}
}

func TestNodePublishRollsBackTargetOnBindError(t *testing.T) {
	const (
		volume = "vol-bind-error-rollback"
		master = "m1:8995"
		fsPath = "/data"
	)
	env := newPublishTestEnv(t, volume, fsPath, master)
	target := filepath.Join(t.TempDir(), "target")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var (
		mu           sync.Mutex
		mounted      bool
		unmountCalls atomic.Int32
	)
	env.n.targetBindMatchesFn = func(_ string, _ string, _ string, readOnly bool) (bool, error) {
		if !readOnly {
			t.Error("targetBindMatches readOnly = false, want true")
		}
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
	env.n.bindMountFn = func(_ context.Context, _ string, _ string, readOnly bool) error {
		if !readOnly {
			t.Error("bind readOnly = false, want true")
		}
		// Simulate mount(2) installing the bind and cancellation killing the
		// helper before it can report success.
		cancel()
		mu.Lock()
		mounted = true
		mu.Unlock()
		return context.Canceled
	}

	req := publishRequest(
		volume, target,
		map[string]string{"master-addrs": master, "fs-path": fsPath, "curvine-path": "/data/vol"},
	)
	req.Readonly = true
	_, err := env.n.NodePublishVolume(ctx, req)
	if err == nil {
		t.Fatal("NodePublishVolume succeeded although bind mount failed")
	}
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("NodePublishVolume error code = %v, want Unavailable (err=%v)", status.Code(err), err)
	}
	if got := unmountCalls.Load(); got != 1 {
		t.Fatalf("lazyUnmount calls = %d, want 1 rollback after bind error", got)
	}
	mu.Lock()
	stillMounted := mounted
	mu.Unlock()
	if stillMounted {
		t.Fatal("target remained mounted after bind error")
	}
	mount, ok := env.ms.GetMount(env.mnt, env.clusterID)
	if !ok {
		t.Fatal("mount state missing after failed bind")
	}
	if mount.RefCount != 0 || len(mount.Volumes) != 0 || !containsVolume(mount.StageVolumes, volume) {
		t.Fatalf("failed bind changed volume references: %+v", mount)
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
	n := &nodeService{publishOps: newTestPublishOps(t),
		mountState:  ms,
		fuseManager: fm,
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

func TestNodePublishImplicitStageSerializesWithUnstage(t *testing.T) {
	ms := newTestMountState(t)
	t.Setenv(EnvFuseStagingBaseDir, t.TempDir())
	useFakeFuseBinary(t)
	fm := newSeamFuseManager(ms)
	var spawned atomic.Bool
	var spawnCalls atomic.Int32
	fm.mountedInTable = func(string) (bool, error) { return spawned.Load(), nil }
	fm.processAliveFn = func(pid int) bool { return spawned.Load() && pid == 222 }
	fm.spawnFuseFn = func(_ context.Context, req fuseSpawnRequest) (*FuseProcess, error) {
		spawnCalls.Add(1)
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
	existingDir := t.TempDir()
	n := &nodeService{publishOps: newTestPublishOps(t),
		mountState:          ms,
		fuseManager:         fm,
		statPathFn:          func(string) (os.FileInfo, error) { return os.Stat(existingDir) },
		targetBindMatchesFn: func(string, string, string, bool) (bool, error) { return true, nil },
	}

	const (
		volumeID = "opaque-publish-stage-persistence-race"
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

	target := filepath.Join(t.TempDir(), "target")
	publishDone := make(chan error, 1)
	go func() {
		_, err := n.NodePublishVolume(context.Background(), publishRequest(
			volumeID, target,
			map[string]string{"master-addrs": master, "fs-path": fsPath, "curvine-path": "/data/pvc-a"},
		))
		publishDone <- err
	}()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("NodePublishVolume did not reach its first ownership persistence write")
	}

	unstageDone := make(chan error, 1)
	go func() {
		_, err := n.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: volumeID})
		unstageDone <- err
	}()
	select {
	case err := <-unstageDone:
		t.Fatalf("NodeUnstageVolume returned %v while Publish's first ownership write was still blocked", err)
	case <-time.After(150 * time.Millisecond):
	}

	release()
	select {
	case err := <-publishDone:
		if err != nil && status.Code(err) != codes.Unavailable {
			t.Fatalf("NodePublishVolume error = %v, want nil or Unavailable after Unstage supersedes it", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("NodePublishVolume did not finish after ownership write release")
	}
	select {
	case err := <-unstageDone:
		if err != nil {
			t.Fatalf("NodeUnstageVolume: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("NodeUnstageVolume did not run after Publish released the volume lock")
	}
	if got := spawnCalls.Load(); got != 1 {
		t.Fatalf("spawn calls = %d, want 1", got)
	}
	if _, ok := ms.FindMountForVolume(volumeID); ok {
		t.Fatal("mount ownership survived unstage after publish-stage persistence")
	}
	mnt := ComputeFuseMntPath(GenerateMountKeyWithFuseParams(master, fsPath, nil))
	clusterID := GenerateClusterID(master)
	if _, ok := fm.GetFuseProcess(mnt, clusterID); ok {
		t.Fatal("FUSE process survived unstage after publish-stage persistence")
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
	n := &nodeService{publishOps: newTestPublishOps(t),
		mountState:  ms,
		fuseManager: fm,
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

func TestNodePublishImplicitStageRollsBackOnSpawnFailure(t *testing.T) {
	const (
		master = "m1:8995"
		fsPath = "/data"
		volume = "opaque-implicit-stage-spawn-failure"
	)
	ms := newTestMountState(t)
	t.Setenv(EnvFuseStagingBaseDir, t.TempDir())
	useFakeFuseBinary(t)
	fm := newSeamFuseManager(ms)
	fm.spawnFuseFn = func(context.Context, fuseSpawnRequest) (*FuseProcess, error) {
		return nil, errors.New("forced spawn failure")
	}
	n := &nodeService{
		publishOps:  newTestPublishOps(t),
		mountState:  ms,
		fuseManager: fm,
	}
	mnt := ComputeFuseMntPath(GenerateMountKeyWithFuseParams(master, fsPath, nil))
	clusterID := GenerateClusterID(master)
	target := filepath.Join(t.TempDir(), "target")

	_, err := n.NodePublishVolume(context.Background(), publishRequest(
		volume, target,
		map[string]string{"master-addrs": master, "fs-path": fsPath, "curvine-path": "/data/pending"},
	))
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("NodePublishVolume error code = %v, want Unavailable (err=%v)", status.Code(err), err)
	}
	if mount, ok := ms.GetMount(mnt, clusterID); ok {
		t.Fatalf("failed implicit stage publish left mount state behind: %+v", mount)
	}
	if process, ok := fm.GetFuseProcess(mnt, clusterID); ok {
		t.Fatalf("failed implicit stage publish left FUSE process behind: %+v", process)
	}
}

func TestNodePublishImplicitStageRollsBackAfterMountNotReady(t *testing.T) {
	const (
		master = "m1:8995"
		fsPath = "/data"
		volume = "opaque-implicit-stage-post-ready-failure"
	)
	ms := newTestMountState(t)
	t.Setenv(EnvFuseStagingBaseDir, t.TempDir())
	useFakeFuseBinary(t)
	clusterID := GenerateClusterID(master)
	mnt := ComputeFuseMntPath(GenerateMountKeyWithFuseParams(master, fsPath, nil))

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
	n := &nodeService{
		publishOps:  newTestPublishOps(t),
		mountState:  ms,
		fuseManager: fm,
		statPathFn: func(string) (os.FileInfo, error) {
			return nil, errors.New("forced stat failure")
		},
	}
	target := filepath.Join(t.TempDir(), "target")

	_, err := n.NodePublishVolume(context.Background(), publishRequest(
		volume, target,
		map[string]string{"master-addrs": master, "fs-path": fsPath, "curvine-path": "/data/pending"},
	))
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("NodePublishVolume error code = %v, want Unavailable (err=%v)", status.Code(err), err)
	}
	if mount, ok := ms.GetMount(mnt, clusterID); ok {
		t.Fatalf("failed publish left implicit stage ownership behind: %+v", mount)
	}
	if process, ok := fm.GetFuseProcess(mnt, clusterID); ok {
		t.Fatalf("failed publish left FUSE process behind: %+v", process)
	}
}
