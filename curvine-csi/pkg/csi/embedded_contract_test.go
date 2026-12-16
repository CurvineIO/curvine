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
	"strings"
	"testing"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/client-go/kubernetes/fake"
)

func TestEmbeddedIdentityAndCapabilitySurface(t *testing.T) {
	ctx := context.Background()
	d := &Driver{nodeServer: &nodeService{nodeID: "node-a"}}

	info, err := d.GetPluginInfo(ctx, &csipb.GetPluginInfoRequest{})
	if err != nil {
		t.Fatalf("GetPluginInfo: %v", err)
	}
	if info.Name != DriverName {
		t.Fatalf("plugin name = %q, want %q", info.Name, DriverName)
	}
	if info.VendorVersion != driverVersion {
		t.Fatalf("vendor version = %q, want %q", info.VendorVersion, driverVersion)
	}
	wantManifest := map[string]string{
		"built-by":   "curvine",
		"commit":     gitCommit,
		"build-date": buildDate,
	}
	if !reflect.DeepEqual(info.Manifest, wantManifest) {
		t.Fatalf("manifest = %v, want %v", info.Manifest, wantManifest)
	}

	caps, err := d.GetPluginCapabilities(ctx, &csipb.GetPluginCapabilitiesRequest{})
	if err != nil {
		t.Fatalf("GetPluginCapabilities: %v", err)
	}
	if len(caps.Capabilities) != 2 {
		t.Fatalf("plugin capabilities = %d, want 2", len(caps.Capabilities))
	}
	serviceCaps := make(map[csipb.PluginCapability_Service_Type]bool)
	expansionCaps := make(map[csipb.PluginCapability_VolumeExpansion_Type]bool)
	for _, capability := range caps.Capabilities {
		switch typed := capability.Type.(type) {
		case *csipb.PluginCapability_Service_:
			serviceCaps[typed.Service.Type] = true
		case *csipb.PluginCapability_VolumeExpansion_:
			expansionCaps[typed.VolumeExpansion.Type] = true
		default:
			t.Fatalf("unexpected plugin capability type %T", capability.Type)
		}
	}
	if !serviceCaps[csipb.PluginCapability_Service_CONTROLLER_SERVICE] {
		t.Fatal("CONTROLLER_SERVICE capability is not advertised")
	}
	// Current surface advertises offline expansion even though ControllerExpandVolume
	// is unimplemented. This test pins the present declaration so any change is explicit.
	if !expansionCaps[csipb.PluginCapability_VolumeExpansion_OFFLINE] {
		t.Fatal("OFFLINE expansion capability is not advertised")
	}

	probe, err := d.Probe(ctx, &csipb.ProbeRequest{})
	if err != nil {
		t.Fatalf("Probe: %v", err)
	}
	if probe == nil {
		t.Fatal("Probe returned nil response")
	}

	ctrlCaps, err := (&controllerService{}).ControllerGetCapabilities(ctx, &csipb.ControllerGetCapabilitiesRequest{})
	if err != nil {
		t.Fatalf("ControllerGetCapabilities: %v", err)
	}
	if len(ctrlCaps.Capabilities) != 1 {
		t.Fatalf("controller capabilities = %d, want 1", len(ctrlCaps.Capabilities))
	}
	rpcCap, ok := ctrlCaps.Capabilities[0].Type.(*csipb.ControllerServiceCapability_Rpc)
	if !ok || rpcCap.Rpc.Type != csipb.ControllerServiceCapability_RPC_CREATE_DELETE_VOLUME {
		t.Fatalf("controller capability = %+v, want CREATE_DELETE_VOLUME", ctrlCaps.Capabilities[0])
	}

	nodeCaps, err := d.nodeServer.NodeGetCapabilities(ctx, &csipb.NodeGetCapabilitiesRequest{})
	if err != nil {
		t.Fatalf("NodeGetCapabilities: %v", err)
	}
	if len(nodeCaps.Capabilities) != 1 {
		t.Fatalf("node capabilities = %d, want 1", len(nodeCaps.Capabilities))
	}
	nodeRPC, ok := nodeCaps.Capabilities[0].Type.(*csipb.NodeServiceCapability_Rpc)
	if !ok || nodeRPC.Rpc.Type != csipb.NodeServiceCapability_RPC_STAGE_UNSTAGE_VOLUME {
		t.Fatalf("node capability = %+v, want STAGE_UNSTAGE_VOLUME", nodeCaps.Capabilities[0])
	}

	nodeInfo, err := d.nodeServer.NodeGetInfo(ctx, &csipb.NodeGetInfoRequest{})
	if err != nil {
		t.Fatalf("NodeGetInfo: %v", err)
	}
	if nodeInfo.NodeId != "node-a" || nodeInfo.MaxVolumesPerNode != 0 || nodeInfo.AccessibleTopology != nil {
		t.Fatalf("NodeGetInfo = %+v, want only NodeId", nodeInfo)
	}
}

func TestEmbeddedUnimplementedRPCMatrix(t *testing.T) {
	ctx := context.Background()
	ctrl := &controllerService{}
	node := &nodeService{}

	cases := []struct {
		name string
		call func() error
	}{
		{"ControllerPublishVolume", func() error {
			_, err := ctrl.ControllerPublishVolume(ctx, &csipb.ControllerPublishVolumeRequest{})
			return err
		}},
		{"ControllerUnpublishVolume", func() error {
			_, err := ctrl.ControllerUnpublishVolume(ctx, &csipb.ControllerUnpublishVolumeRequest{})
			return err
		}},
		{"ValidateVolumeCapabilities", func() error {
			_, err := ctrl.ValidateVolumeCapabilities(ctx, &csipb.ValidateVolumeCapabilitiesRequest{})
			return err
		}},
		{"ListVolumes", func() error {
			_, err := ctrl.ListVolumes(ctx, &csipb.ListVolumesRequest{})
			return err
		}},
		{"GetCapacity", func() error {
			_, err := ctrl.GetCapacity(ctx, &csipb.GetCapacityRequest{})
			return err
		}},
		{"CreateSnapshot", func() error {
			_, err := ctrl.CreateSnapshot(ctx, &csipb.CreateSnapshotRequest{})
			return err
		}},
		{"DeleteSnapshot", func() error {
			_, err := ctrl.DeleteSnapshot(ctx, &csipb.DeleteSnapshotRequest{})
			return err
		}},
		{"ListSnapshots", func() error {
			_, err := ctrl.ListSnapshots(ctx, &csipb.ListSnapshotsRequest{})
			return err
		}},
		{"ControllerExpandVolume", func() error {
			_, err := ctrl.ControllerExpandVolume(ctx, &csipb.ControllerExpandVolumeRequest{})
			return err
		}},
		{"ControllerGetVolume", func() error {
			_, err := ctrl.ControllerGetVolume(ctx, &csipb.ControllerGetVolumeRequest{})
			return err
		}},
		{"NodeGetVolumeStats", func() error {
			_, err := node.NodeGetVolumeStats(ctx, &csipb.NodeGetVolumeStatsRequest{})
			return err
		}},
		{"NodeExpandVolume", func() error {
			_, err := node.NodeExpandVolume(ctx, &csipb.NodeExpandVolumeRequest{})
			return err
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if code := status.Code(tc.call()); code != codes.Unimplemented {
				t.Fatalf("code = %v, want Unimplemented", code)
			}
		})
	}
}

func TestEmbeddedAccessModeMatrix(t *testing.T) {
	cases := []struct {
		name string
		mode csipb.VolumeCapability_AccessMode_Mode
		want bool
	}{
		{"single node writer", csipb.VolumeCapability_AccessMode_SINGLE_NODE_WRITER, true},
		{"multi node multi writer", csipb.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER, true},
		{"multi node reader only", csipb.VolumeCapability_AccessMode_MULTI_NODE_READER_ONLY, true},
		{"single node reader only", csipb.VolumeCapability_AccessMode_SINGLE_NODE_READER_ONLY, false},
		{"multi node single writer", csipb.VolumeCapability_AccessMode_MULTI_NODE_SINGLE_WRITER, false},
		{"unknown mode", csipb.VolumeCapability_AccessMode_UNKNOWN, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			capability := &csipb.VolumeCapability{
				AccessMode: &csipb.VolumeCapability_AccessMode{Mode: tc.mode},
			}
			if got := isValidVolumeCapabilities([]*csipb.VolumeCapability{capability}); got != tc.want {
				t.Fatalf("isValidVolumeCapabilities(%v) = %v, want %v", tc.mode, got, tc.want)
			}
		})
	}
}

func TestEmbeddedIdentityAndLayoutGolden(t *testing.T) {
	base := filepath.Join(t.TempDir(), "csi-staging")
	t.Setenv(EnvFuseStagingBaseDir, base)

	const (
		masterAddrs = "m1:8995"
		fsPath      = "/data"
		pvName      = "pvc-a"
	)
	clusterID := GenerateClusterID(masterAddrs)
	if clusterID != "72b342c5" {
		t.Fatalf("cluster ID = %q, want 72b342c5", clusterID)
	}
	mountKey := GenerateMountKey(masterAddrs, fsPath)
	if mountKey != "4121a1be87305106d02a1ca9281c76dd" {
		t.Fatalf("mount key = %q, want 4121a1be87305106d02a1ca9281c76dd", mountKey)
	}
	paramKey := GenerateMountKeyWithFuseParams(masterAddrs, fsPath, map[string]string{
		"entry-timeout": "1",
		"attr-timeout":  "1",
	})
	if paramKey != "158b318984efafd5725888453782cb09" {
		t.Fatalf("param mount key = %q, want 158b318984efafd5725888453782cb09", paramKey)
	}

	gotMnt := ComputeFuseMntPath(mountKey)
	wantMnt := filepath.Join(base, mountKey, "fuse-mount")
	if gotMnt != wantMnt {
		t.Fatalf("mnt path = %q, want %q", gotMnt, wantMnt)
	}
	if got := getMountKey(gotMnt, clusterID); got != wantMnt+"@72b342c5" {
		t.Fatalf("state key = %q, want %q", got, wantMnt+"@72b342c5")
	}

	handle := GenerateVolumeHandle(masterAddrs, fsPath, pvName)
	if handle != "72b342c5@/data@pvc-a" {
		t.Fatalf("volume handle = %q, want 72b342c5@/data@pvc-a", handle)
	}
	components, err := ParseVolumeHandle(handle)
	if err != nil {
		t.Fatalf("ParseVolumeHandle: %v", err)
	}
	if components.ClusterID != clusterID || components.FSPath != fsPath || components.PVName != pvName {
		t.Fatalf("parsed handle = %+v", components)
	}
	if got := GetCurvinePath(fsPath, pvName); got != "/data/pvc-a" {
		t.Fatalf("curvine path = %q, want /data/pvc-a", got)
	}
	if !IsStaticVolumeID("legacy-static-handle") {
		t.Fatal("unstructured handle must be classified as static")
	}
	if IsStaticVolumeID(handle) {
		t.Fatal("structured handle must not be classified as static")
	}
}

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

func TestEmbeddedNodeRequestValidationMatrix(t *testing.T) {
	ctx := context.Background()
	validCapability := func(mode csipb.VolumeCapability_AccessMode_Mode) *csipb.VolumeCapability {
		return &csipb.VolumeCapability{
			AccessMode: &csipb.VolumeCapability_AccessMode{Mode: mode},
		}
	}

	cases := []struct {
		name string
		call func(*nodeService) error
	}{
		{"stage missing volume id", func(n *nodeService) error {
			_, err := n.NodeStageVolume(ctx, &csipb.NodeStageVolumeRequest{
				StagingTargetPath: "/stage",
				VolumeContext:     map[string]string{"master-addrs": "m1:8995", "fs-path": "/data"},
			})
			return err
		}},
		{"stage disallowed mnt-path", func(n *nodeService) error {
			_, err := n.NodeStageVolume(ctx, &csipb.NodeStageVolumeRequest{
				VolumeId:          "72b342c5@/data@pvc-a",
				StagingTargetPath: "/stage",
				VolumeContext: map[string]string{
					"master-addrs": "m1:8995",
					"fs-path":      "/data",
					"mnt-path":     "/tmp/escape",
				},
			})
			return err
		}},
		{"stage missing master-addrs", func(n *nodeService) error {
			_, err := n.NodeStageVolume(ctx, &csipb.NodeStageVolumeRequest{
				VolumeId:          "72b342c5@/data@pvc-a",
				StagingTargetPath: "/stage",
				VolumeContext:     map[string]string{"fs-path": "/data"},
			})
			return err
		}},
		{"stage relative fs-path", func(n *nodeService) error {
			_, err := n.NodeStageVolume(ctx, &csipb.NodeStageVolumeRequest{
				VolumeId:          "72b342c5@/data@pvc-a",
				StagingTargetPath: "/stage",
				VolumeContext:     map[string]string{"master-addrs": "m1:8995", "fs-path": "relative"},
			})
			return err
		}},
		{"stage curvine-path outside fs-path", func(n *nodeService) error {
			_, err := n.NodeStageVolume(ctx, &csipb.NodeStageVolumeRequest{
				VolumeId:          "72b342c5@/data@pvc-a",
				StagingTargetPath: "/stage",
				VolumeContext: map[string]string{
					"master-addrs": "m1:8995",
					"fs-path":      "/data",
					"curvine-path": "/other/pvc-a",
				},
			})
			return err
		}},
		{"publish missing volume id", func(n *nodeService) error {
			req := publishRequest("", "/target", map[string]string{"master-addrs": "m1:8995", "curvine-path": "/data/pvc-a"})
			_, err := n.NodePublishVolume(ctx, req)
			return err
		}},
		{"publish missing target path", func(n *nodeService) error {
			req := publishRequest("72b342c5@/data@pvc-a", "", map[string]string{"master-addrs": "m1:8995", "curvine-path": "/data/pvc-a"})
			_, err := n.NodePublishVolume(ctx, req)
			return err
		}},
		{"publish missing capability", func(n *nodeService) error {
			_, err := n.NodePublishVolume(ctx, &csipb.NodePublishVolumeRequest{
				VolumeId:   "72b342c5@/data@pvc-a",
				TargetPath: "/target",
				VolumeContext: map[string]string{
					"master-addrs": "m1:8995",
					"curvine-path": "/data/pvc-a",
				},
			})
			return err
		}},
		{"publish unsupported access mode", func(n *nodeService) error {
			_, err := n.NodePublishVolume(ctx, &csipb.NodePublishVolumeRequest{
				VolumeId:         "72b342c5@/data@pvc-a",
				TargetPath:       "/target",
				VolumeCapability: validCapability(csipb.VolumeCapability_AccessMode_SINGLE_NODE_READER_ONLY),
				VolumeContext: map[string]string{
					"master-addrs": "m1:8995",
					"curvine-path": "/data/pvc-a",
				},
			})
			return err
		}},
		{"publish disallowed mnt-path", func(n *nodeService) error {
			req := publishRequest("72b342c5@/data@pvc-a", "/target", map[string]string{
				"master-addrs": "m1:8995",
				"curvine-path": "/data/pvc-a",
				"fs-path":      "/data",
				"mnt-path":     "/tmp/escape",
			})
			_, err := n.NodePublishVolume(ctx, req)
			return err
		}},
		{"publish missing master-addrs", func(n *nodeService) error {
			req := publishRequest("72b342c5@/data@pvc-a", "/target", map[string]string{
				"curvine-path": "/data/pvc-a",
			})
			_, err := n.NodePublishVolume(ctx, req)
			return err
		}},
		{"publish missing curvine-path", func(n *nodeService) error {
			req := publishRequest("72b342c5@/data@pvc-a", "/target", map[string]string{
				"master-addrs": "m1:8995",
			})
			_, err := n.NodePublishVolume(ctx, req)
			return err
		}},
		{"publish relative curvine-path", func(n *nodeService) error {
			req := publishRequest("72b342c5@/data@pvc-a", "/target", map[string]string{
				"master-addrs": "m1:8995",
				"curvine-path": "relative/path",
			})
			_, err := n.NodePublishVolume(ctx, req)
			return err
		}},
		{"publish curvine-path outside fs-path", func(n *nodeService) error {
			req := publishRequest("72b342c5@/data@pvc-a", "/target", map[string]string{
				"master-addrs": "m1:8995",
				"fs-path":      "/data",
				"curvine-path": "/other/pvc-a",
			})
			_, err := n.NodePublishVolume(ctx, req)
			return err
		}},
		{"unpublish missing volume id", func(n *nodeService) error {
			_, err := n.NodeUnpublishVolume(ctx, &csipb.NodeUnpublishVolumeRequest{
				TargetPath: "/target",
			})
			return err
		}},
		{"unpublish missing target path", func(n *nodeService) error {
			_, err := n.NodeUnpublishVolume(ctx, &csipb.NodeUnpublishVolumeRequest{
				VolumeId: "72b342c5@/data@pvc-a",
			})
			return err
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			node := &nodeService{fuseManager: newSeamFuseManager(nil)}
			err := tc.call(node)
			if code := status.Code(err); code != codes.InvalidArgument {
				t.Fatalf("code = %v (err=%v), want InvalidArgument", code, err)
			}
			if msg := status.Convert(err).Message(); strings.TrimSpace(msg) == "" {
				t.Fatal("error message must not be empty")
			}
		})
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
