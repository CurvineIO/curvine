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
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
)

func TestMountIDForPathResolvesSymlinkedStagingRootWithUnicodeWhitespace(t *testing.T) {
	base := t.TempDir()
	canonical := filepath.Join(base, "canonical\u00a02026")
	if err := os.MkdirAll(canonical, 0750); err != nil {
		t.Fatalf("MkdirAll canonical: %v", err)
	}
	alias := filepath.Join(base, "alias")
	if err := os.Symlink(filepath.Base(canonical), alias); err != nil {
		t.Fatalf("Symlink alias: %v", err)
	}
	canonicalMount := filepath.Join(canonical, "fuse-mount")
	target := filepath.Join(alias, "fuse-mount")
	data := []byte("1 0 0:1 / / rw - rootfs rootfs rw\n" +
		fmt.Sprintf("42 1 0:42 /subdir %s rw shared:7 - fuse.curvinefs curvine rw\n", canonicalMount))

	for _, path := range []string{canonicalMount, target} {
		got, err := mountIDForPathData(data, path)
		if err != nil {
			t.Fatalf("mountIDForPathData(%q): %v", path, err)
		}
		if got != "42" {
			t.Fatalf("mountIDForPathData(%q) = %q, want 42", path, got)
		}
	}
}

func TestMountIDForPathSelectsNewestStackedMountID(t *testing.T) {
	data := []byte("1 0 0:1 / / rw - rootfs rootfs rw\n" +
		"41 1 0:42 /a /target rw - fuse.curvinefs curvine rw\n" +
		"42 1 0:43 /b /target rw - fuse.curvinefs curvine rw\n")
	got, err := mountIDForPathData(data, "/target")
	if err != nil {
		t.Fatalf("mountIDForPathData: %v", err)
	}
	if got != "42" {
		t.Fatalf("mountIDForPathData = %q, want 42", got)
	}
	if got, err := mountIDForPathData(data, "/missing"); err != nil || got != "" {
		t.Fatalf("mountIDForPathData(/missing) = (%q, %v), want (\"\", nil)", got, err)
	}
}

func TestStartFuseProcessValidatesOwnershipBeforeSideEffects(t *testing.T) {
	client := newTestK8sClient()
	t.Setenv(EnvFuseStagingBaseDir, t.TempDir())
	msA, err := NewMountState(client)
	if err != nil {
		t.Fatalf("NewMountState A: %v", err)
	}
	msB, err := NewMountState(client)
	if err != nil {
		t.Fatalf("NewMountState B: %v", err)
	}
	const (
		mnt     = "/mnt/owner-before-side-effects"
		cluster = "cluster-owner-before-side-effects"
		volume  = "vol-owner-before-side-effects"
	)
	info := &MountInfo{MntPath: mnt, ClusterID: cluster, FSPath: "/data", MasterAddrs: "m1:8995"}
	_, token, err := msA.ensureStageVolume(info, volume, true)
	if err != nil || token == 0 {
		t.Fatalf("ensureStageVolume = (token=%d err=%v)", token, err)
	}
	if err := msB.RefreshMountsFromSecret(); err != nil {
		t.Fatalf("RefreshMountsFromSecret B: %v", err)
	}
	cleanup, claim, err := msB.ReleaseVolumeForTeardown(mnt, cluster, volume)
	if err != nil || !cleanup || claim == "" {
		t.Fatalf("ReleaseVolumeForTeardown B = (cleanup=%v claim=%q err=%v)", cleanup, claim, err)
	}
	if err := msB.RemoveMountIfClaimed(mnt, cluster, claim); err != nil {
		t.Fatalf("RemoveMountIfClaimed B: %v", err)
	}

	fm := newSeamFuseManager(msA)
	var spawnCalls, unmountCalls atomic.Int32
	fm.spawnFuseFn = func(context.Context, fuseSpawnRequest) (*FuseProcess, error) {
		spawnCalls.Add(1)
		return &FuseProcess{PID: 4242, StartTime: "4242"}, nil
	}
	fm.lazyUnmount = func(string) error {
		unmountCalls.Add(1)
		return nil
	}

	err = fm.StartFuseProcess(context.Background(), mnt, cluster, "m1:8995", "/data", nil,
		stageOwnership{volumeID: volume, token: token})
	if !errors.Is(err, errStageOwnershipLost) {
		t.Fatalf("StartFuseProcess error = %v, want errStageOwnershipLost", err)
	}
	if spawnCalls.Load() != 0 {
		t.Fatalf("spawn calls = %d, want 0 after ownership loss", spawnCalls.Load())
	}
	if unmountCalls.Load() != 0 {
		t.Fatalf("unmount calls = %d, want 0 after ownership loss", unmountCalls.Load())
	}
	if proc, ok := fm.GetFuseProcess(mnt, cluster); ok {
		t.Fatalf("failed start tracked a process: %+v", proc)
	}
}

func TestStartFuseProcessFailedSpawnDetachesOnlyCapturedMount(t *testing.T) {
	for _, tc := range []struct {
		name             string
		replacementMount string
		wantUnmount      int32
	}{
		{name: "captured mount still present", replacementMount: "mount-spawned", wantUnmount: 1},
		{name: "replacement mount installed", replacementMount: "mount-replacement", wantUnmount: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := newTestK8sClient()
			t.Setenv(EnvFuseStagingBaseDir, t.TempDir())
			ms, err := NewMountState(client)
			if err != nil {
				t.Fatalf("NewMountState: %v", err)
			}
			const (
				mnt     = "/mnt/failed-owned-spawn"
				cluster = "cluster-failed-owned-spawn"
				volume  = "vol-failed-owned-spawn"
			)
			info := &MountInfo{MntPath: mnt, ClusterID: cluster, FSPath: "/data", MasterAddrs: "m1:8995"}
			_, token, err := ms.ensureStageVolume(info, volume, true)
			if err != nil || token == 0 {
				t.Fatalf("ensureStageVolume = (token=%d err=%v)", token, err)
			}

			fm := newSeamFuseManager(ms)
			fm.spawnFuseFn = func(_ context.Context, req fuseSpawnRequest) (*FuseProcess, error) {
				return &FuseProcess{
					MntPath: req.MntPath, ClusterID: req.ClusterID,
					PID: 4242, StartTime: "4242",
				}, nil
			}
			var killedPID atomic.Int32
			fm.killPIDFn = func(pid int) error {
				killedPID.Store(int32(pid))
				return nil
			}
			var currentMountID atomic.Value
			currentMountID.Store("mount-spawned")
			fm.mountIdentityFn = func(string) (string, error) {
				return currentMountID.Load().(string), nil
			}
			var unmountCalls atomic.Int32
			fm.lazyUnmount = func(string) error {
				unmountCalls.Add(1)
				return nil
			}
			var hookOnce sync.Once
			fm.beforeSyncMountStateFn = func(*FuseProcess) {
				hookOnce.Do(func() {
					if err := ms.RemoveMount(mnt, cluster); err != nil {
						t.Errorf("RemoveMount during spawn: %v", err)
					}
					currentMountID.Store(tc.replacementMount)
				})
			}

			err = fm.StartFuseProcess(context.Background(), mnt, cluster, "m1:8995", "/data", nil,
				stageOwnership{volumeID: volume, token: token})
			if !errors.Is(err, errStageOwnershipLost) {
				t.Fatalf("StartFuseProcess error = %v, want errStageOwnershipLost", err)
			}
			if killedPID.Load() != 4242 {
				t.Fatalf("failed spawn signalled PID %d, want 4242", killedPID.Load())
			}
			if got := unmountCalls.Load(); got != tc.wantUnmount {
				t.Fatalf("unmount calls = %d, want %d", got, tc.wantUnmount)
			}
			if proc, ok := fm.GetFuseProcess(mnt, cluster); ok {
				t.Fatalf("failed spawn left process tracking behind: %+v", proc)
			}
		})
	}
}

func TestRuntimeGenerationAllocatesAbovePersistedAfterRestart(t *testing.T) {
	client := newTestK8sClient()
	t.Setenv(EnvFuseStagingBaseDir, t.TempDir())
	ms, err := NewMountState(client)
	if err != nil {
		t.Fatalf("NewMountState: %v", err)
	}
	const (
		mnt     = "/mnt/restart-generation"
		cluster = "cluster-restart-generation"
		volume  = "vol-restart-generation"
		token   = uint64(77)
	)
	highGeneration := uint64(1) << 62
	if err := ms.AddMount(&MountInfo{
		MntPath: mnt, ClusterID: cluster, FSPath: "/data", MasterAddrs: "m1:8995",
		FusePID: 11, StageVolumes: []string{volume},
		StageOwnership: map[string]uint64{volume: token}, runtimeGeneration: highGeneration,
	}); err != nil {
		t.Fatalf("AddMount: %v", err)
	}
	if err := ms.InvalidateFusePIDs(); err != nil {
		t.Fatalf("InvalidateFusePIDs: %v", err)
	}
	persisted, ok := ms.GetMount(mnt, cluster)
	if !ok || persisted.FusePID != 0 || persisted.runtimeGeneration != highGeneration {
		t.Fatalf("mount after PID invalidation = %+v ok=%v", persisted, ok)
	}

	fm := newSeamFuseManager(ms)
	fm.mountedInTable = func(string) (bool, error) { return false, nil }
	fm.spawnFuseFn = func(_ context.Context, req fuseSpawnRequest) (*FuseProcess, error) {
		return &FuseProcess{
			MntPath: req.MntPath, ClusterID: req.ClusterID,
			PID: 4242, StartTime: "4242",
		}, nil
	}
	if err := fm.StartFuseProcess(context.Background(), mnt, cluster, "m1:8995", "/data", nil,
		stageOwnership{volumeID: volume, token: token}); err != nil {
		t.Fatalf("StartFuseProcess after restart: %v", err)
	}
	mount, ok := ms.GetMount(mnt, cluster)
	if !ok || mount.FusePID != 4242 {
		t.Fatalf("mount after replacement spawn = %+v ok=%v", mount, ok)
	}
	if mount.runtimeGeneration <= highGeneration {
		t.Fatalf("replacement runtime generation = %d, want > %d", mount.runtimeGeneration, highGeneration)
	}
	proc, ok := fm.GetFuseProcess(mnt, cluster)
	if !ok || proc.generation != mount.runtimeGeneration {
		t.Fatalf("process generation = %+v ok=%v, want %d", proc, ok, mount.runtimeGeneration)
	}
	replacementGeneration := mount.runtimeGeneration

	// MountReady must accept the replacement PID even though the local process
	// counter restarted below the generation retained in the Secret.
	fm.processAliveFn = func(pid int) bool { return pid == 4242 }
	fm.mountedInTable = func(string) (bool, error) { return true, nil }
	if err := ms.AddMount(&MountInfo{
		MntPath: mnt, ClusterID: cluster, FSPath: "/data", MasterAddrs: "m1:8995",
		FusePID: 0, StageVolumes: []string{volume},
		StageOwnership: map[string]uint64{volume: token}, runtimeGeneration: replacementGeneration,
	}); err != nil {
		t.Fatalf("AddMount persisted PID reset: %v", err)
	}
	ready, err := fm.MountReady(mnt, cluster)
	if err != nil || !ready {
		t.Fatalf("MountReady = (ready=%v err=%v), want ready", ready, err)
	}
	mount, ok = ms.GetMount(mnt, cluster)
	if !ok || mount.FusePID != 4242 || mount.runtimeGeneration != replacementGeneration {
		t.Fatalf("mount after MountReady = %+v ok=%v", mount, ok)
	}

	if err := ms.UpdateFusePID(mnt, cluster, 555); err != nil {
		t.Fatalf("UpdateFusePID: %v", err)
	}
	mount, ok = ms.GetMount(mnt, cluster)
	if !ok || mount.FusePID != 555 || mount.runtimeGeneration <= replacementGeneration {
		t.Fatalf("mount after UpdateFusePID = %+v ok=%v, want generation > %d",
			mount, ok, replacementGeneration)
	}
}

func TestUpdateFusePIDAllocatesAboveCompetingPersistedGeneration(t *testing.T) {
	ms := newTestMountState(t)
	const (
		mnt     = "/mnt/generation-conflict"
		cluster = "cluster-generation-conflict"
	)
	if err := ms.AddMount(&MountInfo{
		MntPath: mnt, ClusterID: cluster, FSPath: "/data", MasterAddrs: "m1:8995",
		FusePID: 11, runtimeGeneration: 100,
	}); err != nil {
		t.Fatalf("AddMount: %v", err)
	}
	competingGeneration := uint64(1) << 62
	client := ms.client
	clientset, ok := client.clientset.(*fake.Clientset)
	if !ok {
		t.Fatal("expected fake clientset")
	}
	gvr := corev1.SchemeGroupVersion.WithResource("secrets")
	var injectOnce atomic.Bool
	injectOnce.Store(true)
	clientset.PrependReactor("update", "secrets", func(ktesting.Action) (bool, runtime.Object, error) {
		if !injectOnce.Swap(false) {
			return false, nil, nil
		}
		obj, err := clientset.Tracker().Get(gvr, client.namespace, client.secretName)
		if err != nil {
			return true, nil, err
		}
		latest := obj.(*corev1.Secret).DeepCopy()
		mounts, err := decodeMounts(latest.Data[SecretDataKeyMounts])
		if err != nil {
			return true, nil, err
		}
		mount, exists := mounts[getMountKey(mnt, cluster)]
		if !exists {
			return true, nil, fmt.Errorf("missing mount %s", mnt)
		}
		mount.FusePID = 222
		mount.runtimeGeneration = competingGeneration
		data, err := encodeMounts(mounts)
		if err != nil {
			return true, nil, err
		}
		latest.Data[SecretDataKeyMounts] = data
		if err := clientset.Tracker().Update(gvr, latest, client.namespace); err != nil {
			return true, nil, err
		}
		return true, nil, apierrors.NewConflict(schema.GroupResource{Resource: "secrets"}, client.secretName, errors.New("injected conflict"))
	})

	if err := ms.UpdateFusePID(mnt, cluster, 555); err != nil {
		t.Fatalf("UpdateFusePID with conflict: %v", err)
	}
	mount, ok := ms.GetMount(mnt, cluster)
	if !ok || mount.FusePID != 555 {
		t.Fatalf("mount after retry = %+v ok=%v", mount, ok)
	}
	if mount.runtimeGeneration <= competingGeneration {
		t.Fatalf("runtime generation = %d, want > competing %d", mount.runtimeGeneration, competingGeneration)
	}
	reloaded := newTestMountStateFrom(t, client)
	persisted, ok := reloaded.GetMount(mnt, cluster)
	if !ok || persisted.FusePID != 555 || persisted.runtimeGeneration != mount.runtimeGeneration {
		t.Fatalf("persisted mount = %+v ok=%v, want PID 555 generation %d",
			persisted, ok, mount.runtimeGeneration)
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

func TestNodePublishRebindsPinValidationBeforePromotion(t *testing.T) {
	root := t.TempDir()
	t.Setenv(EnvCSILockDir, root)
	t.Setenv(EnvFuseStagingBaseDir, root)
	const (
		master = "m1:8995"
		fsPath = "/data"
	)
	ownerVolume := GenerateVolumeHandle(master, fsPath, "pvc-owner-pinned-revalidate")
	pendingVolume := GenerateVolumeHandle(master, fsPath, "pvc-pending-pinned-revalidate")
	existingDir := t.TempDir()
	var bindCalls atomic.Int32
	ms, _, n, mnt := newHealthySharedPublishNode(t, ownerVolume, master, fsPath,
		func(string) (os.FileInfo, error) { return os.Stat(existingDir) }, &bindCalls)
	clusterID := GenerateClusterID(master)
	target := filepath.Join(root, "target")
	var rollbackCalls atomic.Int32
	n.lazyUnmount = func(string) error {
		rollbackCalls.Add(1)
		return nil
	}
	var pinChanged atomic.Bool
	n.publishOps.(*testPublishOps).setVerify(func(int, string, string) error {
		if pinChanged.Load() {
			return fmt.Errorf("%w: pinned root mount id changed", errStageOwnershipLost)
		}
		return nil
	})
	n.bindMountFn = func(context.Context, string, string, bool) error {
		bindCalls.Add(1)
		pinChanged.Store(true)
		return nil
	}

	_, err := n.NodePublishVolume(context.Background(), publishRequest(
		pendingVolume, target,
		map[string]string{"master-addrs": master, "fs-path": fsPath, "curvine-path": "/data/pending"},
	))
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("NodePublishVolume error code = %v, want Unavailable (err=%v)", status.Code(err), err)
	}
	if got := bindCalls.Load(); got != 1 {
		t.Fatalf("bind calls = %d, want 1", got)
	}
	if got := rollbackCalls.Load(); got != 1 {
		t.Fatalf("rollback unmount calls = %d, want 1", got)
	}
	persisted, ok := newTestMountStateFrom(t, ms.client).GetMount(mnt, clusterID)
	if !ok {
		t.Fatal("shared mount disappeared after pinned identity mismatch")
	}
	if containsVolume(persisted.Volumes, pendingVolume) || containsVolume(persisted.StageVolumes, pendingVolume) {
		t.Fatalf("pinned identity mismatch retained pending ownership: %+v", persisted)
	}
	if !containsVolume(persisted.Volumes, ownerVolume) {
		t.Fatalf("owner reference lost after pinned identity mismatch: %+v", persisted)
	}
}
