// Copyright 2025 OPPO.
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
	"testing"
	"time"

	"k8s.io/client-go/kubernetes/fake"
)

func newTestMountState(t *testing.T) *MountState {
	t.Helper()

	client := &K8sClient{
		clientset:  fake.NewSimpleClientset(),
		namespace:  "curvine",
		nodeName:   "node-1",
		secretName: "curvine-csi-mount-node-1",
	}

	return newTestMountStateFrom(t, client)
}

func newTestMountStateFrom(t *testing.T, client *K8sClient) *MountState {
	t.Helper()
	ms, err := NewMountState(client)
	if err != nil {
		t.Fatalf("NewMountState: %v", err)
	}
	return ms
}

func TestRemoveVolumeIgnoresUnknownVolumeAndKeepsRefCount(t *testing.T) {
	ms := newTestMountState(t)

	if err := ms.AddMount(&MountInfo{MntPath: "/mnt/curvine", ClusterID: "cluster-1"}); err != nil {
		t.Fatalf("AddMount: %v", err)
	}
	if err := ms.AddVolume("/mnt/curvine", "cluster-1", "vol-a"); err != nil {
		t.Fatalf("AddVolume(vol-a): %v", err)
	}
	if err := ms.AddVolume("/mnt/curvine", "cluster-1", "vol-b"); err != nil {
		t.Fatalf("AddVolume(vol-b): %v", err)
	}

	mount, ok := ms.GetMount("/mnt/curvine", "cluster-1")
	if !ok {
		t.Fatal("mount state missing after AddVolume")
	}
	if mount.RefCount != 2 {
		t.Fatalf("RefCount = %d, want 2", mount.RefCount)
	}

	// A volume that was never registered must not decrement the shared mount.
	if err := ms.RemoveVolume("/mnt/curvine", "cluster-1", "vol-missing"); err != nil {
		t.Fatalf("RemoveVolume(unknown): %v", err)
	}
	mount, _ = ms.GetMount("/mnt/curvine", "cluster-1")
	if mount.RefCount != 2 {
		t.Fatalf("RefCount after removing unknown volume = %d, want 2", mount.RefCount)
	}
	if len(mount.Volumes) != 2 {
		t.Fatalf("Volumes = %v, want 2 entries", mount.Volumes)
	}

	// Removing a known volume decrements exactly once.
	if err := ms.RemoveVolume("/mnt/curvine", "cluster-1", "vol-a"); err != nil {
		t.Fatalf("RemoveVolume(vol-a): %v", err)
	}
	mount, _ = ms.GetMount("/mnt/curvine", "cluster-1")
	if mount.RefCount != 1 {
		t.Fatalf("RefCount after removing vol-a = %d, want 1", mount.RefCount)
	}

	// A repeated call is a no-op, so NodeUnpublish/NodeUnstage retries cannot
	// drive the counter to zero while vol-b is still published.
	if err := ms.RemoveVolume("/mnt/curvine", "cluster-1", "vol-a"); err != nil {
		t.Fatalf("RemoveVolume(vol-a) retry: %v", err)
	}
	mount, _ = ms.GetMount("/mnt/curvine", "cluster-1")
	if mount.RefCount != 1 {
		t.Fatalf("RefCount after repeated removal = %d, want 1", mount.RefCount)
	}
}

// DecrementRefCount and UpdateFusePID used to call saveToSecret while already
// holding ms.mutex, which self-deadlocks on sync.RWMutex. Guard against a
// regression by requiring both calls to return promptly.
func TestStateMutatorsDoNotDeadlockOnPersistence(t *testing.T) {
	ms := newTestMountState(t)
	if err := ms.AddMount(&MountInfo{MntPath: "/mnt/curvine", ClusterID: "cluster-1"}); err != nil {
		t.Fatalf("AddMount: %v", err)
	}
	if err := ms.AddVolume("/mnt/curvine", "cluster-1", "vol-a"); err != nil {
		t.Fatalf("AddVolume: %v", err)
	}

	done := make(chan error, 2)
	go func() { done <- ms.DecrementRefCount("/mnt/curvine", "cluster-1") }()
	go func() { done <- ms.UpdateFusePID("/mnt/curvine", "cluster-1", 4242) }()

	for i := 0; i < 2; i++ {
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("mutator returned error: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("state mutator deadlocked while persisting state")
		}
	}

	mount, ok := ms.GetMount("/mnt/curvine", "cluster-1")
	if !ok {
		t.Fatal("mount state missing")
	}
	if mount.RefCount != 0 {
		t.Fatalf("RefCount = %d, want 0", mount.RefCount)
	}
	if mount.FusePID != 4242 {
		t.Fatalf("FusePID = %d, want 4242", mount.FusePID)
	}
}

// A restage must not discard the volume references the entry accumulated:
// losing them lets a later unstage stop the daemon while another volume is
// still mounted on it.
func TestUpsertMountRuntimeKeepsVolumesAndRefCount(t *testing.T) {
	ms := newTestMountState(t)

	if err := ms.AddMount(&MountInfo{MntPath: "/mnt/curvine", ClusterID: "cluster-1", FusePID: 11}); err != nil {
		t.Fatalf("AddMount: %v", err)
	}
	for _, volume := range []string{"vol-a", "vol-b"} {
		if err := ms.AddVolume("/mnt/curvine", "cluster-1", volume); err != nil {
			t.Fatalf("AddVolume(%s): %v", volume, err)
		}
	}

	if err := ms.UpsertMountRuntime(&MountInfo{
		MntPath:     "/mnt/curvine",
		ClusterID:   "cluster-1",
		FusePID:     22,
		MasterAddrs: "master:8995",
		FSPath:      "/data",
	}); err != nil {
		t.Fatalf("UpsertMountRuntime: %v", err)
	}

	mount, ok := ms.GetMount("/mnt/curvine", "cluster-1")
	if !ok {
		t.Fatal("mount state missing after restage")
	}
	if mount.FusePID != 22 {
		t.Fatalf("FusePID = %d, want 22", mount.FusePID)
	}
	if mount.RefCount != 2 || len(mount.Volumes) != 2 {
		t.Fatalf("restage discarded references: RefCount=%d Volumes=%v", mount.RefCount, mount.Volumes)
	}
}

// UpsertMountRuntime still creates an entry for a mount the Secret has not seen.
func TestUpsertMountRuntimeCreatesMissingEntry(t *testing.T) {
	ms := newTestMountState(t)
	if err := ms.UpsertMountRuntime(&MountInfo{MntPath: "/mnt/new", ClusterID: "cluster-1", FusePID: 33}); err != nil {
		t.Fatalf("UpsertMountRuntime: %v", err)
	}
	mount, ok := ms.GetMount("/mnt/new", "cluster-1")
	if !ok || mount.FusePID != 33 {
		t.Fatalf("entry missing or wrong: %+v ok=%v", mount, ok)
	}
}

// Embedded mode invalidates PIDs on startup, in memory and in the Secret, so a
// publish after a plugin restart goes through staging instead of trusting a PID
// from the previous container.
func TestInvalidateFusePIDsClearsPersistedPIDs(t *testing.T) {
	ms := newTestMountState(t)
	if err := ms.AddMount(&MountInfo{MntPath: "/mnt/curvine", ClusterID: "cluster-1", FusePID: 44}); err != nil {
		t.Fatalf("AddMount: %v", err)
	}

	if err := ms.InvalidateFusePIDs(); err != nil {
		t.Fatalf("InvalidateFusePIDs: %v", err)
	}
	if mount, _ := ms.GetMount("/mnt/curvine", "cluster-1"); mount.FusePID != 0 {
		t.Fatalf("in-memory FusePID = %d, want 0", mount.FusePID)
	}

	reloaded := newTestMountStateFrom(t, ms.client)
	if mount, ok := reloaded.GetMount("/mnt/curvine", "cluster-1"); !ok || mount.FusePID != 0 {
		t.Fatalf("persisted FusePID not cleared: %+v ok=%v", mount, ok)
	}
}

// The map key is mnt-path@cluster-id, so the same path under two clusters is
// two separate mounts.
func TestMountsWithSamePathAndDifferentClustersAreIndependent(t *testing.T) {
	ms := newTestMountState(t)

	if err := ms.AddMount(&MountInfo{MntPath: "/mnt/curvine", ClusterID: "cluster-1", FusePID: 11}); err != nil {
		t.Fatalf("AddMount(cluster-1): %v", err)
	}
	if err := ms.AddMount(&MountInfo{MntPath: "/mnt/curvine", ClusterID: "cluster-2", FusePID: 22}); err != nil {
		t.Fatalf("AddMount(cluster-2): %v", err)
	}

	first, ok := ms.GetMount("/mnt/curvine", "cluster-1")
	if !ok || first.FusePID != 11 {
		t.Fatalf("GetMount(cluster-1) = %+v ok=%v, want FusePID 11", first, ok)
	}
	second, ok := ms.GetMount("/mnt/curvine", "cluster-2")
	if !ok || second.FusePID != 22 {
		t.Fatalf("GetMount(cluster-2) = %+v ok=%v, want FusePID 22", second, ok)
	}

	byCluster, ok := ms.GetMountByClusterID("cluster-2")
	if !ok || byCluster.ClusterID != "cluster-2" || byCluster.FusePID != 22 {
		t.Fatalf("GetMountByClusterID(cluster-2) = %+v ok=%v", byCluster, ok)
	}
	if _, ok := ms.GetMountByClusterID("cluster-3"); ok {
		t.Fatal("GetMountByClusterID(cluster-3) found a mount for an unknown cluster")
	}

	if err := ms.RemoveMount("/mnt/curvine", "cluster-1"); err != nil {
		t.Fatalf("RemoveMount(cluster-1): %v", err)
	}
	if _, ok := ms.GetMount("/mnt/curvine", "cluster-1"); ok {
		t.Fatal("cluster-1 mount still present after RemoveMount")
	}
	remaining, ok := ms.GetMount("/mnt/curvine", "cluster-2")
	if !ok || remaining.FusePID != 22 {
		t.Fatalf("cluster-2 mount changed by removing cluster-1: %+v ok=%v", remaining, ok)
	}
	if got := len(ms.GetAllMounts()); got != 1 {
		t.Fatalf("GetAllMounts() returned %d mounts, want 1", got)
	}
}

// GetMount, GetMountByClusterID and GetAllMounts return copies of the stored
// struct, so changing a scalar field on the result must not reach the state.
// The copies are shallow: the Volumes slice is not covered here.
func TestReturnedMountsAreCopiesOfScalarFields(t *testing.T) {
	ms := newTestMountState(t)
	if err := ms.AddMount(&MountInfo{
		MntPath:      "/mnt/curvine",
		FSPath:       "/data",
		MasterAddrs:  "master:8995",
		ClusterID:    "cluster-1",
		FusePID:      11,
		RefCount:     1,
		Volumes:      []string{"vol-a"},
		StageVolumes: []string{"staged-a"},
	}); err != nil {
		t.Fatalf("AddMount: %v", err)
	}

	mutate := func(m *MountInfo) {
		m.FSPath = "/changed"
		m.MasterAddrs = "changed:1"
		m.FusePID = 999
		m.RefCount = 999
		if len(m.Volumes) > 0 {
			m.Volumes[0] = "changed-vol"
		}
		m.Volumes = append(m.Volumes, "extra-vol")
		if len(m.StageVolumes) > 0 {
			m.StageVolumes[0] = "changed-staged"
		}
		m.StageVolumes = append(m.StageVolumes, "extra-staged")
	}

	got, _ := ms.GetMount("/mnt/curvine", "cluster-1")
	mutate(got)
	byCluster, _ := ms.GetMountByClusterID("cluster-1")
	mutate(byCluster)
	for _, m := range ms.GetAllMounts() {
		mutate(m)
	}

	stored, ok := ms.GetMount("/mnt/curvine", "cluster-1")
	if !ok {
		t.Fatal("mount missing")
	}
	want := MountInfo{
		MntPath:      "/mnt/curvine",
		FSPath:       "/data",
		MasterAddrs:  "master:8995",
		ClusterID:    "cluster-1",
		FusePID:      11,
		RefCount:     1,
		Volumes:      []string{"vol-a"},
		StageVolumes: []string{"staged-a"},
	}
	if stored.MntPath != want.MntPath || stored.FSPath != want.FSPath ||
		stored.MasterAddrs != want.MasterAddrs || stored.ClusterID != want.ClusterID ||
		stored.FusePID != want.FusePID || stored.RefCount != want.RefCount ||
		len(stored.Volumes) != 1 || stored.Volumes[0] != "vol-a" ||
		len(stored.StageVolumes) != 1 || stored.StageVolumes[0] != "staged-a" {
		t.Fatalf("stored mount changed through a returned copy: %+v, want %+v", stored, want)
	}
}

func TestRefCountIncrementDecrementAndErrors(t *testing.T) {
	ms := newTestMountState(t)
	if err := ms.AddMount(&MountInfo{MntPath: "/mnt/curvine", ClusterID: "cluster-1"}); err != nil {
		t.Fatalf("AddMount: %v", err)
	}

	refCount := func() int {
		t.Helper()
		mount, ok := ms.GetMount("/mnt/curvine", "cluster-1")
		if !ok {
			t.Fatal("mount missing")
		}
		return mount.RefCount
	}

	for want := 1; want <= 2; want++ {
		if err := ms.IncrementRefCount("/mnt/curvine", "cluster-1"); err != nil {
			t.Fatalf("IncrementRefCount: %v", err)
		}
		if got := refCount(); got != want {
			t.Fatalf("RefCount after increment = %d, want %d", got, want)
		}
	}

	for _, want := range []int{1, 0} {
		if err := ms.DecrementRefCount("/mnt/curvine", "cluster-1"); err != nil {
			t.Fatalf("DecrementRefCount: %v", err)
		}
		if got := refCount(); got != want {
			t.Fatalf("RefCount after decrement = %d, want %d", got, want)
		}
	}

	// The count never goes below zero.
	if err := ms.DecrementRefCount("/mnt/curvine", "cluster-1"); err != nil {
		t.Fatalf("DecrementRefCount at zero: %v", err)
	}
	if got := refCount(); got != 0 {
		t.Fatalf("RefCount after decrementing at zero = %d, want 0", got)
	}

	if err := ms.IncrementRefCount("/mnt/missing", "cluster-1"); err == nil {
		t.Fatal("IncrementRefCount on an unknown mount returned nil, want an error")
	}
	if err := ms.DecrementRefCount("/mnt/missing", "cluster-1"); err == nil {
		t.Fatal("DecrementRefCount on an unknown mount returned nil, want an error")
	}
	if _, ok := ms.GetMount("/mnt/missing", "cluster-1"); ok {
		t.Fatal("a failed ref count change created a mount entry")
	}
}

// AddVolume ignores a volume that is already registered, so a retried
// NodeStage/NodePublish cannot inflate the reference count.
func TestAddVolumeTwiceKeepsSingleEntryAndCount(t *testing.T) {
	ms := newTestMountState(t)
	if err := ms.AddMount(&MountInfo{MntPath: "/mnt/curvine", ClusterID: "cluster-1"}); err != nil {
		t.Fatalf("AddMount: %v", err)
	}

	for i := 0; i < 2; i++ {
		if err := ms.AddVolume("/mnt/curvine", "cluster-1", "vol-a"); err != nil {
			t.Fatalf("AddVolume(vol-a) call %d: %v", i+1, err)
		}
	}

	mount, ok := ms.GetMount("/mnt/curvine", "cluster-1")
	if !ok {
		t.Fatal("mount missing")
	}
	if len(mount.Volumes) != 1 || mount.Volumes[0] != "vol-a" {
		t.Fatalf("Volumes = %v, want [vol-a]", mount.Volumes)
	}
	if mount.RefCount != 1 {
		t.Fatalf("RefCount = %d, want 1", mount.RefCount)
	}

	if err := ms.AddVolume("/mnt/missing", "cluster-1", "vol-a"); err == nil {
		t.Fatal("AddVolume on an unknown mount returned nil, want an error")
	}
}

func TestUpdateFusePIDPersistsAndRejectsUnknownMount(t *testing.T) {
	ms := newTestMountState(t)
	if err := ms.AddMount(&MountInfo{MntPath: "/mnt/curvine", ClusterID: "cluster-1", FusePID: 11}); err != nil {
		t.Fatalf("AddMount: %v", err)
	}

	if err := ms.UpdateFusePID("/mnt/curvine", "cluster-1", 4242); err != nil {
		t.Fatalf("UpdateFusePID: %v", err)
	}
	if mount, _ := ms.GetMount("/mnt/curvine", "cluster-1"); mount.FusePID != 4242 {
		t.Fatalf("in-memory FusePID = %d, want 4242", mount.FusePID)
	}

	// A new MountState on the same fake client reads back what was saved.
	reloaded := newTestMountStateFrom(t, ms.client)
	mount, ok := reloaded.GetMount("/mnt/curvine", "cluster-1")
	if !ok || mount.FusePID != 4242 {
		t.Fatalf("persisted mount = %+v ok=%v, want FusePID 4242", mount, ok)
	}

	if err := ms.UpdateFusePID("/mnt/missing", "cluster-1", 1); err == nil {
		t.Fatal("UpdateFusePID on an unknown mount returned nil, want an error")
	}
	if _, ok := ms.GetMount("/mnt/missing", "cluster-1"); ok {
		t.Fatal("a failed UpdateFusePID created a mount entry")
	}
}
