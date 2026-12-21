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
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
)

func staticStageTestNode(t *testing.T, volumeID, masterAddrs, fsPath, curvinePath string) (*nodeService, *MountState, *FuseManager, string, string) {
	t.Helper()
	t.Setenv(EnvFuseStagingBaseDir, filepath.Join(t.TempDir(), "csi"))
	fuse := filepath.Join(t.TempDir(), "curvine-fuse")
	if err := os.WriteFile(fuse, []byte("#!/bin/sh\nexit 0\n"), 0755); err != nil {
		t.Fatalf("write fake fuse binary: %v", err)
	}
	t.Setenv("FUSE_BINARY_PATH", fuse)

	ms := newTestMountState(t)
	fm := newSeamFuseManager(ms)
	fm.spawnFuseFn = func(_ context.Context, req fuseSpawnRequest) (*FuseProcess, error) {
		return &FuseProcess{
			MntPath:     req.MntPath,
			ClusterID:   req.ClusterID,
			MasterAddrs: req.MasterAddrs,
			FSPath:      req.FSPath,
			PID:         123,
			StartTime:   "123",
		}, nil
	}
	n := &nodeService{mountState: ms, fuseManager: fm}
	resp, err := n.NodeStageVolume(context.Background(), &csipb.NodeStageVolumeRequest{
		VolumeId:          volumeID,
		StagingTargetPath: filepath.Join(t.TempDir(), "stage"),
		VolumeContext: map[string]string{
			"master-addrs": masterAddrs,
			"fs-path":      fsPath,
			"curvine-path": curvinePath,
		},
	})
	if err != nil || resp == nil {
		t.Fatalf("NodeStageVolume = (%v, %v), want success response", resp, err)
	}
	mnt := ComputeFuseMntPath(GenerateMountKeyWithFuseParams(masterAddrs, fsPath, nil))
	return n, ms, fm, mnt, GenerateClusterID(masterAddrs)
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

func TestMountSecretStageVolumesCompatibility(t *testing.T) {
	ms := newTestMountState(t)
	if err := ms.AddMount(&MountInfo{
		MntPath:                "/mnt/curvine",
		FSPath:                 "/data",
		MasterAddrs:            "m1:8995",
		ClusterID:              "72b342c5",
		FusePID:                42,
		RefCount:               1,
		Volumes:                []string{"72b342c5@/data@pvc-a"},
		StageVolumes:           []string{"opaque-static"},
		TeardownClaim:          "claim-1",
		TeardownClaimOwner:     "instance-1",
		TeardownClaimExpiresAt: 123456789,
		StageOwnership:         map[string]uint64{"opaque-static": 99},
		runtimeGeneration:      17,
	}); err != nil {
		t.Fatalf("AddMount: %v", err)
	}
	raw, err := ms.client.GetSecretData(context.Background(), SecretDataKeyMounts)
	if err != nil {
		t.Fatalf("GetSecretData: %v", err)
	}
	for _, key := range []string{
		`"staged-volumes"`, `"teardown-claim"`, `"teardown-claim-owner"`,
		`"teardown-claim-expires-at"`, `"stage-ownership"`, `"runtime-generation"`,
	} {
		if !strings.Contains(raw, key) {
			t.Fatalf("new writer omitted %s from %s", key, raw)
		}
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
	if got.MntPath != "/mnt/curvine" || got.ClusterID != "72b342c5" || got.FusePID != 42 ||
		got.RefCount != 1 || !reflect.DeepEqual(got.Volumes, []string{"72b342c5@/data@pvc-a"}) {
		t.Fatalf("legacy reader changed fields: %+v raw=%s", got, raw)
	}

	// An older binary ignores the new keys and rewrites the Secret without
	// them, dropping stage-only cleanup, teardown fencing and token ordering.
	downgraded, err := json.Marshal(legacy)
	if err != nil {
		t.Fatalf("legacy writer marshal: %v", err)
	}
	if string(downgraded) == raw {
		t.Fatal("legacy writer unexpectedly preserved new fields")
	}
	for _, key := range []string{
		`"staged-volumes"`, `"teardown-claim"`, `"teardown-claim-owner"`,
		`"teardown-claim-expires-at"`, `"stage-ownership"`, `"runtime-generation"`,
	} {
		if strings.Contains(string(downgraded), key) {
			t.Fatalf("legacy rewrite kept %s in %s", key, downgraded)
		}
	}
	roundTripped, err := decodeMounts(downgraded)
	if err != nil {
		t.Fatalf("new reader decode downgraded state: %v", err)
	}
	restored, ok := roundTripped[getMountKey("/mnt/curvine", "72b342c5")]
	if !ok {
		t.Fatalf("downgraded state lost mount: %s", downgraded)
	}
	if len(restored.StageVolumes) != 0 || restored.TeardownClaim != "" ||
		restored.TeardownClaimOwner != "" || restored.TeardownClaimExpiresAt != 0 ||
		restored.StageOwnership != nil || restored.runtimeGeneration != 0 {
		t.Fatalf("downgraded state new fields not defaulted: %+v", restored)
	}
	if restored.MntPath != "/mnt/curvine" || restored.FSPath != "/data" ||
		restored.MasterAddrs != "m1:8995" || restored.ClusterID != "72b342c5" ||
		restored.FusePID != 42 || restored.RefCount != 1 ||
		!reflect.DeepEqual(restored.Volumes, []string{"72b342c5@/data@pvc-a"}) {
		t.Fatalf("downgraded state changed legacy fields: %+v", restored)
	}

	var legacyState struct {
		Mounts []*MountInfo `json:"mounts"`
	}
	legacyRaw := `{"mounts":[{"mnt-path":"/mnt/curvine","fs-path":"/data","master-addrs":"m1:8995","cluster-id":"72b342c5","fuse-pid":42,"ref-count":1,"volumes":["72b342c5@/data@pvc-a"]}]}`
	if err := json.Unmarshal([]byte(legacyRaw), &legacyState); err != nil {
		t.Fatalf("new reader unmarshal legacy: %v", err)
	}
	if len(legacyState.Mounts) != 1 || len(legacyState.Mounts[0].StageVolumes) != 0 ||
		legacyState.Mounts[0].TeardownClaim != "" || legacyState.Mounts[0].TeardownClaimOwner != "" ||
		legacyState.Mounts[0].TeardownClaimExpiresAt != 0 || legacyState.Mounts[0].StageOwnership != nil ||
		legacyState.Mounts[0].runtimeGeneration != 0 ||
		!reflect.DeepEqual(legacyState.Mounts[0].Volumes, []string{"72b342c5@/data@pvc-a"}) {
		t.Fatalf("new reader legacy state = %+v", legacyState.Mounts)
	}
}
