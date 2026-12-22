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
	"path/filepath"
	"reflect"
	"testing"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
	"k8s.io/client-go/kubernetes/fake"
)

func TestEmbeddedMountSecretSchemaGolden(t *testing.T) {
	ctx := context.Background()
	clientset := fake.NewSimpleClientset()
	client := &K8sClient{
		clientset:  clientset,
		namespace:  "curvine",
		nodeName:   "node-1",
		secretName: "curvine-csi-mount-node-1",
	}
	ms := newTestMountStateFrom(t, client)

	mount := &MountInfo{
		MntPath:     "/mnt/curvine",
		FSPath:      "/data",
		MasterAddrs: "m1:8995",
		ClusterID:   "72b342c5",
		FusePID:     42,
		RefCount:    2,
		Volumes:     []string{"vol-a", "vol-b"},
	}
	if err := ms.AddMount(mount); err != nil {
		t.Fatalf("AddMount: %v", err)
	}

	secret, err := client.GetSecret(ctx)
	if err != nil {
		t.Fatalf("GetSecret: %v", err)
	}
	if secret.Name != "curvine-csi-mount-node-1" || secret.Namespace != "curvine" {
		t.Fatalf("secret identity = %s/%s", secret.Namespace, secret.Name)
	}
	wantLabels := map[string]string{
		"app":                  "curvine-csi",
		"component":            "node",
		"curvine.io/node-name": "node-1",
	}
	for key, want := range wantLabels {
		if got := secret.Labels[key]; got != want {
			t.Fatalf("secret label %s = %q, want %q", key, got, want)
		}
	}

	raw, ok := secret.Data[SecretDataKeyMounts]
	if !ok {
		t.Fatalf("secret missing key %q", SecretDataKeyMounts)
	}
	const wantJSON = `{"mounts":[{"mnt-path":"/mnt/curvine","fs-path":"/data","master-addrs":"m1:8995","cluster-id":"72b342c5","fuse-pid":42,"ref-count":2,"volumes":["vol-a","vol-b"]}]}`
	if string(raw) != wantJSON {
		t.Fatalf("mounts.json =\n%s\nwant\n%s", raw, wantJSON)
	}

	var decoded struct {
		Mounts []*MountInfo `json:"mounts"`
	}
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal mounts.json: %v", err)
	}
	if len(decoded.Mounts) != 1 || !reflect.DeepEqual(decoded.Mounts[0], mount) {
		t.Fatalf("decoded mounts = %+v, want %+v", decoded.Mounts, mount)
	}

	reloaded := newTestMountStateFrom(t, client)
	got, ok := reloaded.GetMount("/mnt/curvine", "72b342c5")
	if !ok || !reflect.DeepEqual(got, mount) {
		t.Fatalf("reloaded mount = %+v (ok=%v), want %+v", got, ok, mount)
	}
}

// TestEmbeddedStaticPVUnstageCleansRegisteredMount verifies that an
// unstructured static handle is located by exact reference and cleaned even
// when ParseVolumeHandle cannot decode it.
func TestEmbeddedStaticPVUnstageCleansRegisteredMount(t *testing.T) {
	ctx := context.Background()
	ms := newTestMountState(t)
	mnt := "/mnt/static"
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: "cluster-static", FusePID: 11}); err != nil {
		t.Fatalf("AddMount: %v", err)
	}
	if err := ms.AddVolume(mnt, "cluster-static", "legacy-static-pv"); err != nil {
		t.Fatalf("AddVolume: %v", err)
	}
	fm := newSeamFuseManager(ms)
	fm.processes[getProcessKey(mnt, "cluster-static")] = &FuseProcess{
		MntPath:   mnt,
		ClusterID: "cluster-static",
		PID:       11,
	}
	var unmounted []string
	fm.lazyUnmount = func(path string) error {
		unmounted = append(unmounted, path)
		return nil
	}
	n := &nodeService{mountState: ms, fuseManager: fm}

	resp, err := n.NodeUnstageVolume(ctx, &csipb.NodeUnstageVolumeRequest{VolumeId: "legacy-static-pv"})
	if err != nil || resp == nil {
		t.Fatalf("NodeUnstageVolume = (%v, %v), want success response", resp, err)
	}
	if mount, ok := ms.GetMount(mnt, "cluster-static"); ok {
		t.Fatalf("static PV unstage left mount state: %+v", mount)
	}
	if _, ok := fm.processes[getProcessKey(mnt, "cluster-static")]; ok {
		t.Fatal("static PV unstage left FUSE process entry")
	}
	if !reflect.DeepEqual(unmounted, []string{mnt}) {
		t.Fatalf("unmounted = %v, want [%s]", unmounted, mnt)
	}
}

// TestEmbeddedStageRegistersStageReferenceWithoutChangingPublishedFields pins
// the stage lifecycle shape: Stage records an internal stage reference that
// makes stage-only cleanup possible, while ref-count/volumes remain published-only.

// TestEmbeddedStageRegistersStageReferenceWithoutChangingPublishedFields pins
// the stage lifecycle shape: Stage records an internal stage reference that
// makes stage-only cleanup possible, while ref-count/volumes remain published-only.
func TestEmbeddedStageRegistersStageReferenceWithoutChangingPublishedFields(t *testing.T) {
	ctx := context.Background()
	base := filepath.Join(t.TempDir(), "csi")
	t.Setenv(EnvFuseStagingBaseDir, base)

	ms := newTestMountState(t)
	fm := newSeamFuseManager(ms)
	fm.spawnFuseFn = func(ctx context.Context, req fuseSpawnRequest) (*FuseProcess, error) {
		return &FuseProcess{PID: 123}, nil
	}
	n := &nodeService{mountState: ms, fuseManager: fm}

	const (
		masterAddrs = "m1:8995"
		fsPath      = "/data"
		volumeID    = "72b342c5@/data@pvc-a"
	)
	resp, err := n.NodeStageVolume(ctx, &csipb.NodeStageVolumeRequest{
		VolumeId:          volumeID,
		StagingTargetPath: filepath.Join(t.TempDir(), "stage"),
		VolumeContext: map[string]string{
			"master-addrs": masterAddrs,
			"fs-path":      fsPath,
			"curvine-path": "/data/pvc-a",
		},
	})
	if err != nil || resp == nil {
		t.Fatalf("NodeStageVolume = (%v, %v), want success response", resp, err)
	}

	mnt := ComputeFuseMntPath(GenerateMountKey(masterAddrs, fsPath))
	clusterID := GenerateClusterID(masterAddrs)
	mount, ok := ms.GetMount(mnt, clusterID)
	if !ok {
		t.Fatal("NodeStageVolume did not persist the started mount")
	}
	if mount.FusePID != 123 || mount.FSPath != fsPath || mount.MasterAddrs != masterAddrs {
		t.Fatalf("persisted mount = %+v, want PID=123 with fs/master fields", mount)
	}
	if mount.RefCount != 0 || len(mount.Volumes) != 0 {
		t.Fatalf("stage-only mount = %+v, want published RefCount=0 and no volumes", mount)
	}
	if !reflect.DeepEqual(mount.StageVolumes, []string{volumeID}) {
		t.Fatalf("stage-only mount StageVolumes = %v, want [%s]", mount.StageVolumes, volumeID)
	}
	if found, ok := ms.FindMountForVolume(volumeID); !ok || found.MntPath != mnt {
		t.Fatalf("FindMountForVolume = %+v ok=%v, want %s", found, ok, mnt)
	}
}
