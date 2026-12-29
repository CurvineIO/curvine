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
	"reflect"
	"sync/atomic"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
)

func TestMountStatePersistFailureRollsBackMemoryAndRetryPersists(t *testing.T) {
	ms := newTestMountState(t)
	const (
		mnt     = "/mnt/shared"
		cluster = "cluster-persist"
	)
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FSPath: "/data", MasterAddrs: "m1:8995"}); err != nil {
		t.Fatalf("AddMount: %v", err)
	}
	clientset, ok := ms.client.clientset.(*fake.Clientset)
	if !ok {
		t.Fatal("expected fake clientset")
	}
	var failNext atomic.Bool
	failNext.Store(true)
	clientset.PrependReactor("update", "secrets", func(action ktesting.Action) (bool, runtime.Object, error) {
		if failNext.Swap(false) {
			return true, nil, errors.New("injected secret update failure")
		}
		return false, nil, nil
	})

	if err := ms.AddStageVolume(mnt, cluster, "vol-a"); err == nil {
		t.Fatal("AddStageVolume succeeded despite failed persistence")
	}
	if mount, ok := ms.GetMount(mnt, cluster); !ok || len(mount.StageVolumes) != 0 {
		t.Fatalf("failed AddStageVolume mutated memory: %+v ok=%v", mount, ok)
	}
	reloaded := newTestMountStateFrom(t, ms.client)
	if mount, ok := reloaded.GetMount(mnt, cluster); !ok || len(mount.StageVolumes) != 0 {
		t.Fatalf("failed AddStageVolume persisted state: %+v ok=%v", mount, ok)
	}

	if err := ms.AddStageVolume(mnt, cluster, "vol-a"); err != nil {
		t.Fatalf("AddStageVolume retry: %v", err)
	}
	if mount, ok := ms.GetMount(mnt, cluster); !ok || !reflect.DeepEqual(mount.StageVolumes, []string{"vol-a"}) {
		t.Fatalf("retried AddStageVolume memory = %+v ok=%v", mount, ok)
	}
	reloaded = newTestMountStateFrom(t, ms.client)
	if mount, ok := reloaded.GetMount(mnt, cluster); !ok || !reflect.DeepEqual(mount.StageVolumes, []string{"vol-a"}) {
		t.Fatalf("retried AddStageVolume persisted = %+v ok=%v", mount, ok)
	}

	failNext.Store(true)
	if err := ms.AddVolume(mnt, cluster, "vol-a"); err == nil {
		t.Fatal("AddVolume succeeded despite failed persistence")
	}
	if mount, ok := ms.GetMount(mnt, cluster); !ok || mount.RefCount != 0 || len(mount.Volumes) != 0 ||
		!reflect.DeepEqual(mount.StageVolumes, []string{"vol-a"}) {
		t.Fatalf("failed AddVolume mutated memory: %+v ok=%v", mount, ok)
	}
	reloaded = newTestMountStateFrom(t, ms.client)
	if mount, ok := reloaded.GetMount(mnt, cluster); !ok || mount.RefCount != 0 || len(mount.Volumes) != 0 ||
		!reflect.DeepEqual(mount.StageVolumes, []string{"vol-a"}) {
		t.Fatalf("failed AddVolume persisted state: %+v ok=%v", mount, ok)
	}

	if err := ms.AddVolume(mnt, cluster, "vol-a"); err != nil {
		t.Fatalf("AddVolume retry: %v", err)
	}
	if mount, ok := ms.GetMount(mnt, cluster); !ok || mount.RefCount != 1 ||
		!reflect.DeepEqual(mount.Volumes, []string{"vol-a"}) || len(mount.StageVolumes) != 0 {
		t.Fatalf("retried AddVolume memory = %+v ok=%v", mount, ok)
	}
	reloaded = newTestMountStateFrom(t, ms.client)
	if mount, ok := reloaded.GetMount(mnt, cluster); !ok || mount.RefCount != 1 ||
		!reflect.DeepEqual(mount.Volumes, []string{"vol-a"}) || len(mount.StageVolumes) != 0 {
		t.Fatalf("retried AddVolume persisted = %+v ok=%v", mount, ok)
	}
}

func TestUpdateSecretDataRetriesConflict(t *testing.T) {
	client := &K8sClient{
		clientset:  fake.NewSimpleClientset(),
		namespace:  "curvine",
		nodeName:   "node-1",
		secretName: "curvine-csi-mount-node-1",
	}
	ctx := context.Background()
	if err := client.CreateSecret(ctx, map[string]string{SecretDataKeyMounts: "initial"}); err != nil {
		t.Fatalf("CreateSecret: %v", err)
	}
	clientset, ok := client.clientset.(*fake.Clientset)
	if !ok {
		t.Fatal("expected fake clientset")
	}
	var updates int32
	clientset.PrependReactor("update", "secrets", func(action ktesting.Action) (bool, runtime.Object, error) {
		if atomic.AddInt32(&updates, 1) <= 2 {
			return true, nil, apierrors.NewConflict(
				schema.GroupResource{Resource: "secrets"}, client.secretName, errors.New("conflict"))
		}
		return false, nil, nil
	})

	if err := client.UpdateSecretData(ctx, SecretDataKeyMounts, "updated"); err != nil {
		t.Fatalf("UpdateSecretData: %v", err)
	}
	if got := atomic.LoadInt32(&updates); got != 3 {
		t.Fatalf("secret update attempts = %d, want 3", got)
	}
	data, err := client.GetSecretData(ctx, SecretDataKeyMounts)
	if err != nil || data != "updated" {
		t.Fatalf("stored data = %q err=%v, want updated", data, err)
	}
}

func TestNewMountStateFailsClosedOnLoadError(t *testing.T) {
	client := newTestK8sClient()
	clientset := client.clientset.(*fake.Clientset)
	clientset.PrependReactor("get", "secrets", func(ktesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("apiserver unavailable")
	})

	if _, err := NewMountState(client); err == nil {
		t.Fatal("expected NewMountState to fail when the mount state cannot be read")
	}
}

func TestCreateSecretDoesNotOverwriteExisting(t *testing.T) {
	client := newTestK8sClient()
	ctx := context.Background()
	if err := client.CreateSecret(ctx, map[string]string{SecretDataKeyMounts: "first"}); err != nil {
		t.Fatalf("initial create: %v", err)
	}

	err := client.CreateSecret(ctx, map[string]string{SecretDataKeyMounts: "second"})
	if !apierrors.IsAlreadyExists(err) {
		t.Fatalf("expected AlreadyExists, got %v", err)
	}

	secret, getErr := client.GetSecret(ctx)
	if getErr != nil {
		t.Fatalf("GetSecret: %v", getErr)
	}
	if got := string(secret.Data[SecretDataKeyMounts]); got != "first" {
		t.Fatalf("existing Secret was overwritten: %q", got)
	}
}

func TestEnsureStageVolumePreservesExistingReferences(t *testing.T) {
	ms := newTestMountState(t)
	const (
		mnt     = "/mnt/ensure-stage"
		cluster = "cluster-ensure"
	)
	if err := ms.AddMount(&MountInfo{
		MntPath:      mnt,
		ClusterID:    cluster,
		FusePID:      11,
		RefCount:     1,
		Volumes:      []string{"vol-a"},
		StageVolumes: []string{"staged-a"},
	}); err != nil {
		t.Fatal(err)
	}

	if err := ms.EnsureStageVolume(&MountInfo{
		MntPath:     mnt,
		FSPath:      "/data",
		MasterAddrs: "m1:8995",
		ClusterID:   cluster,
	}, "vol-b"); err != nil {
		t.Fatalf("EnsureStageVolume: %v", err)
	}
	mount, ok := ms.GetMount(mnt, cluster)
	if !ok {
		t.Fatal("mount missing after EnsureStageVolume")
	}
	if mount.FusePID != 11 || mount.RefCount != 1 || !reflect.DeepEqual(mount.Volumes, []string{"vol-a"}) {
		t.Fatalf("EnsureStageVolume changed runtime/published state: %+v", mount)
	}
	if !reflect.DeepEqual(mount.StageVolumes, []string{"staged-a", "vol-b"}) {
		t.Fatalf("StageVolumes = %v, want [staged-a vol-b]", mount.StageVolumes)
	}
	if mount.FSPath != "/data" || mount.MasterAddrs != "m1:8995" {
		t.Fatalf("EnsureStageVolume did not fill missing metadata: %+v", mount)
	}
}

func TestMountStateTwoInstancesPreserveConcurrentOwnership(t *testing.T) {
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
		sharedMount = "/mnt/shared"
		sharedCID   = "cluster-shared"
		otherMount  = "/mnt/other"
		otherCID    = "cluster-other"
	)
	if err := msA.AddMount(&MountInfo{
		MntPath: sharedMount, ClusterID: sharedCID, FSPath: "/data", MasterAddrs: "m1:8995",
	}); err != nil {
		t.Fatalf("msA AddMount shared: %v", err)
	}
	// msB was loaded before msA created the Secret, so this write must merge with
	// the table msA persisted instead of replacing it with msB's stale snapshot.
	if err := msB.AddMount(&MountInfo{
		MntPath: otherMount, ClusterID: otherCID, FSPath: "/other", MasterAddrs: "m2:8995",
	}); err != nil {
		t.Fatalf("msB AddMount other: %v", err)
	}
	if err := msA.AddStageVolume(sharedMount, sharedCID, "vol-a"); err != nil {
		t.Fatalf("msA AddStageVolume: %v", err)
	}
	if err := msB.AddStageVolume(sharedMount, sharedCID, "vol-b"); err != nil {
		t.Fatalf("msB AddStageVolume: %v", err)
	}

	reloaded := newTestMountStateFrom(t, client)
	if _, ok := reloaded.GetMount(otherMount, otherCID); !ok {
		t.Fatal("concurrent write dropped the other mount entry")
	}
	mount, ok := reloaded.GetMount(sharedMount, sharedCID)
	if !ok {
		t.Fatal("shared mount entry missing after concurrent writes")
	}
	if !containsVolume(mount.StageVolumes, "vol-a") || !containsVolume(mount.StageVolumes, "vol-b") {
		t.Fatalf("StageVolumes = %v, want both vol-a and vol-b", mount.StageVolumes)
	}
}

func TestMountStateConflictRetryReappliesMutationAgainstLatestTable(t *testing.T) {
	ms := newTestMountState(t)
	const (
		mnt     = "/mnt/conflict"
		cluster = "cluster-conflict"
	)
	if err := ms.AddMount(&MountInfo{
		MntPath: mnt, ClusterID: cluster, FSPath: "/data", MasterAddrs: "m1:8995",
	}); err != nil {
		t.Fatalf("AddMount: %v", err)
	}

	client := ms.client
	clientset, ok := client.clientset.(*fake.Clientset)
	if !ok {
		t.Fatal("expected fake clientset")
	}
	gvr := corev1.SchemeGroupVersion.WithResource("secrets")
	var injectOnce atomic.Bool
	injectOnce.Store(true)
	clientset.PrependReactor("update", "secrets", func(action ktesting.Action) (bool, runtime.Object, error) {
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
		mount.StageVolumes = append(mount.StageVolumes, "vol-competing")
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

	if err := ms.AddStageVolume(mnt, cluster, "vol-local"); err != nil {
		t.Fatalf("AddStageVolume retry: %v", err)
	}

	assertOwnership := func(name string, state *MountState) {
		t.Helper()
		mount, exists := state.GetMount(mnt, cluster)
		if !exists {
			t.Fatalf("%s: mount missing", name)
		}
		if !containsVolume(mount.StageVolumes, "vol-local") || !containsVolume(mount.StageVolumes, "vol-competing") {
			t.Fatalf("%s: StageVolumes = %v, want both local and competing ownership", name, mount.StageVolumes)
		}
	}
	assertOwnership("memory", ms)
	assertOwnership("reload", newTestMountStateFrom(t, client))
}

func TestMountStateRacedSecretCreationMergesOwnership(t *testing.T) {
	client := newTestK8sClient()
	ms, err := NewMountState(client)
	if err != nil {
		t.Fatalf("NewMountState: %v", err)
	}

	clientset, ok := client.clientset.(*fake.Clientset)
	if !ok {
		t.Fatal("expected fake clientset")
	}
	gvr := corev1.SchemeGroupVersion.WithResource("secrets")
	var injectOnce atomic.Bool
	injectOnce.Store(true)
	clientset.PrependReactor("create", "secrets", func(action ktesting.Action) (bool, runtime.Object, error) {
		if !injectOnce.Swap(false) {
			return false, nil, nil
		}
		createAction := action.(ktesting.CreateAction)
		competitorMounts := map[string]*MountInfo{
			getMountKey("/mnt/other", "cluster-other"): {
				MntPath: "/mnt/other", ClusterID: "cluster-other", FSPath: "/data", MasterAddrs: "m1:8995",
			},
		}
		data, err := encodeMounts(competitorMounts)
		if err != nil {
			return true, nil, err
		}
		competitor := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Name:      client.secretName,
				Namespace: client.namespace,
			},
			Data: map[string][]byte{SecretDataKeyMounts: data},
		}
		if err := clientset.Tracker().Create(gvr, competitor, client.namespace); err != nil {
			return true, nil, err
		}
		return true, createAction.GetObject(), apierrors.NewAlreadyExists(schema.GroupResource{Resource: "secrets"}, client.secretName)
	})

	if err := ms.AddMount(&MountInfo{
		MntPath: "/mnt/local", ClusterID: "cluster-local", FSPath: "/data", MasterAddrs: "m2:8995",
	}); err != nil {
		t.Fatalf("AddMount after raced creation: %v", err)
	}

	secret, err := client.GetSecret(context.Background())
	if err != nil {
		t.Fatalf("GetSecret: %v", err)
	}
	mounts, err := decodeMounts(secret.Data[SecretDataKeyMounts])
	if err != nil {
		t.Fatalf("decodeMounts: %v", err)
	}
	if len(mounts) != 2 {
		t.Fatalf("persisted mounts = %d, want both conflicting creations merged", len(mounts))
	}
	if _, ok := ms.GetMount("/mnt/local", "cluster-local"); !ok {
		t.Fatal("local mount missing from memory")
	}
	if _, ok := ms.GetMount("/mnt/other", "cluster-other"); !ok {
		t.Fatal("competing mount missing from merged memory state")
	}
}

func TestMountStateNonLastReleaseDoesNotFenceStage(t *testing.T) {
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
		mnt     = "/mnt/shared-release"
		cluster = "cluster-shared-release"
	)
	info := &MountInfo{MntPath: mnt, ClusterID: cluster, FSPath: "/data", MasterAddrs: "m1:8995"}
	if err := msA.AddMount(info); err != nil {
		t.Fatalf("AddMount: %v", err)
	}
	if err := msA.AddVolume(mnt, cluster, "vol-a"); err != nil {
		t.Fatalf("AddVolume vol-a: %v", err)
	}
	if err := msA.AddVolume(mnt, cluster, "vol-b"); err != nil {
		t.Fatalf("AddVolume vol-b: %v", err)
	}
	cleanup, claim, err := msA.ReleaseVolumeForTeardown(mnt, cluster, "vol-a")
	if err != nil {
		t.Fatalf("ReleaseVolumeForTeardown: %v", err)
	}
	if cleanup || claim != "" {
		t.Fatalf("shared release = (cleanup=%v, claim=%q), want no teardown fence", cleanup, claim)
	}
	if err := msB.EnsureStageVolume(info, "vol-c"); err != nil {
		t.Fatalf("EnsureStageVolume while shared reference remains: %v", err)
	}
}

func TestMountStateRemoveIfClaimedRejectsStaleToken(t *testing.T) {
	ms := newTestMountState(t)
	const (
		mnt     = "/mnt/claim-fence"
		cluster = "cluster-claim"
	)
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster}); err != nil {
		t.Fatalf("AddMount: %v", err)
	}
	if err := ms.AddVolume(mnt, cluster, "vol-a"); err != nil {
		t.Fatalf("AddVolume: %v", err)
	}
	cleanup, claim, err := ms.ReleaseVolumeForTeardown(mnt, cluster, "vol-a")
	if err != nil {
		t.Fatalf("ReleaseVolumeForTeardown: %v", err)
	}
	if !cleanup || claim == "" {
		t.Fatalf("last release = (cleanup=%v, claim=%q), want teardown claim", cleanup, claim)
	}
	if err := ms.RemoveMountIfClaimed(mnt, cluster, claim+"-stale"); !errors.Is(err, errMountTeardownFenced) {
		t.Fatalf("RemoveMountIfClaimed stale error = %v, want errMountTeardownFenced", err)
	}
	if _, ok := ms.GetMount(mnt, cluster); !ok {
		t.Fatal("stale teardown token removed mount state")
	}
	if err := ms.RemoveMountIfClaimed(mnt, cluster, claim); err != nil {
		t.Fatalf("RemoveMountIfClaimed current: %v", err)
	}
	if _, ok := ms.GetMount(mnt, cluster); ok {
		t.Fatal("current teardown token did not remove mount state")
	}
}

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

func TestFindMountForVolumeReturnsIsolatedCopy(t *testing.T) {
	ms := newTestMountState(t)
	const cluster = "abcdef12"
	mnt1 := "/mnt/one"
	mnt2 := "/mnt/two"
	if err := ms.AddMount(&MountInfo{MntPath: mnt1, ClusterID: cluster, FSPath: "/data"}); err != nil {
		t.Fatal(err)
	}
	if err := ms.AddMount(&MountInfo{MntPath: mnt2, ClusterID: cluster, FSPath: "/data"}); err != nil {
		t.Fatal(err)
	}
	if err := ms.AddVolume(mnt2, cluster, "vol-b"); err != nil {
		t.Fatal(err)
	}

	mount, ok := ms.FindMountForVolume("vol-b")
	if !ok || mount.MntPath != mnt2 {
		t.Fatalf("FindMountForVolume = %+v ok=%v, want %s", mount, ok, mnt2)
	}
	mount.Volumes[0] = "mutated"
	stored, _ := ms.GetMount(mnt2, cluster)
	if stored.Volumes[0] != "vol-b" {
		t.Fatalf("returned MountInfo aliases state: %+v", stored)
	}

	matches := ms.FindMountsByClusterIDAndFSPath(cluster, "/data")
	if len(matches) != 2 {
		t.Fatalf("FindMountsByClusterIDAndFSPath returned %d mounts, want 2", len(matches))
	}
	if got := ms.FindMountsByClusterIDAndFSPath(cluster, "/other"); len(got) != 0 {
		t.Fatalf("FindMountsByClusterIDAndFSPath matched wrong fs-path: %+v", got)
	}
}

func TestMountSecretStageVolumesCompatibility(t *testing.T) {
	ms := newTestMountState(t)
	if err := ms.AddMount(&MountInfo{
		MntPath:      "/mnt/curvine",
		FSPath:       "/data",
		MasterAddrs:  "m1:8995",
		ClusterID:    "72b342c5",
		FusePID:      42,
		StageVolumes: []string{"opaque-static"},
	}); err != nil {
		t.Fatalf("AddMount: %v", err)
	}
	raw, err := ms.client.GetSecretData(context.Background(), SecretDataKeyMounts)
	if err != nil {
		t.Fatalf("GetSecretData: %v", err)
	}

	var legacy struct {
		Mounts []struct {
			MntPath     string   `json:"mnt-path"`
			FSPath      string   `json:"fs-path"`
			MasterAddrs string   `json:"master-addrs"`
			ClusterID   string   `json:"cluster-id"`
			FusePID     int      `json:"fuse-pid"`
			RefCount    int      `json:"ref-count"`
			Volumes     []string `json:"volumes"`
		} `json:"mounts"`
	}
	if err := json.Unmarshal([]byte(raw), &legacy); err != nil {
		t.Fatalf("legacy reader unmarshal: %v", err)
	}
	if len(legacy.Mounts) != 1 {
		t.Fatalf("legacy reader mounts = %+v", legacy.Mounts)
	}
	got := legacy.Mounts[0]
	if got.MntPath != "/mnt/curvine" || got.ClusterID != "72b342c5" || got.FusePID != 42 || got.RefCount != 0 || len(got.Volumes) != 0 {
		t.Fatalf("legacy reader changed fields: %+v raw=%s", got, raw)
	}

	var legacyState struct {
		Mounts []*MountInfo `json:"mounts"`
	}
	legacyRaw := `{"mounts":[{"mnt-path":"/mnt/curvine","fs-path":"/data","master-addrs":"m1:8995","cluster-id":"72b342c5","fuse-pid":42,"ref-count":1,"volumes":["72b342c5@/data@pvc-a"]}]}`
	if err := json.Unmarshal([]byte(legacyRaw), &legacyState); err != nil {
		t.Fatalf("new reader unmarshal legacy: %v", err)
	}
	if len(legacyState.Mounts) != 1 || len(legacyState.Mounts[0].StageVolumes) != 0 ||
		!reflect.DeepEqual(legacyState.Mounts[0].Volumes, []string{"72b342c5@/data@pvc-a"}) {
		t.Fatalf("new reader legacy state = %+v", legacyState.Mounts)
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
