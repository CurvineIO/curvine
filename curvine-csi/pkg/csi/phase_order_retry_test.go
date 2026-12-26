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
	"reflect"
	"testing"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func phaseOrderNode(t *testing.T, volumeID string, mntPath, clusterID string) (*nodeService, *MountState, *FuseManager, *[]string) {
	t.Helper()
	ms := newTestMountState(t)
	if err := ms.AddMount(&MountInfo{MntPath: mntPath, ClusterID: clusterID, FSPath: "/data", MasterAddrs: "m1:8995", FusePID: 21}); err != nil {
		t.Fatal(err)
	}
	if err := ms.AddStageVolume(mntPath, clusterID, volumeID); err != nil {
		t.Fatal(err)
	}
	if err := ms.AddVolume(mntPath, clusterID, volumeID); err != nil {
		t.Fatal(err)
	}
	fm := newSeamFuseManager(ms)
	fm.processes[getProcessKey(mntPath, clusterID)] = &FuseProcess{MntPath: mntPath, ClusterID: clusterID, PID: 21}
	fm.processAliveFn = func(pid int) bool { return pid == 21 }
	var unmounted []string
	fm.lazyUnmount = func(path string) error {
		unmounted = append(unmounted, path)
		return nil
	}
	n := &nodeService{mountState: ms, fuseManager: fm}
	return n, ms, fm, &unmounted
}

func TestNodeUnpublishDoesNotReleaseReferenceAndIsIdempotent(t *testing.T) {
	const volumeID = "abcdef12@/data@pvc-a"
	const clusterID = "abcdef12"
	mnt := "/var/lib/kubelet/plugins/kubernetes.io/csi/curvine/key/fuse-mount"
	target := "/var/lib/kubelet/pods/p/volumes/kubernetes.io~csi/pvc-a/mount"
	n, ms, fm, _ := phaseOrderNode(t, volumeID, mnt, clusterID)

	mountedCalls := 0
	n.mountedInTable = func(path string) (bool, error) {
		if path != target {
			t.Fatalf("mountedInTable called with %s", path)
		}
		mountedCalls++
		return mountedCalls == 1, nil
	}
	var unmounted []string
	n.lazyUnmount = func(path string) error {
		unmounted = append(unmounted, path)
		return nil
	}

	for i := 0; i < 2; i++ {
		if _, err := n.NodeUnpublishVolume(context.Background(), &csipb.NodeUnpublishVolumeRequest{
			VolumeId: volumeID, TargetPath: target,
		}); err != nil {
			t.Fatalf("NodeUnpublishVolume call %d: %v", i+1, err)
		}
	}
	if len(unmounted) != 1 || unmounted[0] != target {
		t.Fatalf("unmounted = %v, want one unmount of %s", unmounted, target)
	}
	got, ok := ms.GetMount(mnt, clusterID)
	if !ok || got.RefCount != 1 || len(got.Volumes) != 1 || got.Volumes[0] != volumeID {
		t.Fatalf("state after unpublish = %+v ok=%v, want reference preserved", got, ok)
	}
	if _, ok := fm.GetFuseProcess(mnt, clusterID); !ok {
		t.Fatal("unpublish stopped the shared FUSE process")
	}

	if _, err := n.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: volumeID}); err != nil {
		t.Fatalf("NodeUnstageVolume: %v", err)
	}
	if _, ok := ms.GetMount(mnt, clusterID); ok {
		t.Fatal("unstage after unpublish left mount state behind")
	}
	if _, ok := fm.GetFuseProcess(mnt, clusterID); ok {
		t.Fatal("unstage after unpublish left FUSE process behind")
	}
}

func TestNodeUnstageStopFailureKeepsReferenceUntilRetrySucceeds(t *testing.T) {
	const volumeID = "abcdef12@/data@pvc-a"
	const clusterID = "abcdef12"
	mnt := "/var/lib/kubelet/plugins/kubernetes.io/csi/curvine/key/fuse-mount"
	n, ms, fm, _ := phaseOrderNode(t, volumeID, mnt, clusterID)

	stopErr := errors.New("injected kill failure")
	var attempts int
	fm.killPIDFn = func(int) error {
		attempts++
		if attempts == 1 {
			return stopErr
		}
		return nil
	}
	req := &csipb.NodeUnstageVolumeRequest{VolumeId: volumeID}
	_, err := n.NodeUnstageVolume(context.Background(), req)
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("first NodeUnstageVolume error = %v, want Unavailable", err)
	}
	got, ok := ms.GetMount(mnt, clusterID)
	if !ok || got.RefCount != 1 || len(got.Volumes) != 1 || got.Volumes[0] != volumeID || got.TeardownClaim == "" {
		t.Fatalf("state after failed stop = %+v ok=%v, want reference and teardown claim retained for retry", got, ok)
	}
	if _, ok := fm.GetFuseProcess(mnt, clusterID); !ok {
		t.Fatal("failed stop removed FUSE process ownership")
	}

	if _, err := n.NodeUnstageVolume(context.Background(), req); err != nil {
		t.Fatalf("retry NodeUnstageVolume: %v", err)
	}
	if attempts != 2 {
		t.Fatalf("stop attempts = %d, want 2", attempts)
	}
	if _, ok := ms.GetMount(mnt, clusterID); ok {
		t.Fatal("state remained after successful retry")
	}
	if _, ok := fm.GetFuseProcess(mnt, clusterID); ok {
		t.Fatal("FUSE process remained after successful retry")
	}

	// A third call is an idempotent no-op.
	if _, err := n.NodeUnstageVolume(context.Background(), req); err != nil {
		t.Fatalf("idempotent NodeUnstageVolume retry: %v", err)
	}
	if attempts != 2 {
		t.Fatalf("idempotent retry triggered another stop: attempts=%d", attempts)
	}
}

func TestNodeUnstageBeforeUnpublishAndRepeatedUnpublish(t *testing.T) {
	const volumeID = "abcdef12@/data@pvc-a"
	const clusterID = "abcdef12"
	mnt := "/var/lib/kubelet/plugins/kubernetes.io/csi/curvine/key/fuse-mount"
	target := "/var/lib/kubelet/pods/p/volumes/kubernetes.io~csi/pvc-a/mount"
	n, ms, fm, _ := phaseOrderNode(t, volumeID, mnt, clusterID)

	if _, err := n.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: volumeID}); err != nil {
		t.Fatalf("NodeUnstageVolume before unpublish: %v", err)
	}
	if _, ok := ms.GetMount(mnt, clusterID); ok {
		t.Fatal("mount state remained after premature unstage")
	}
	if _, ok := fm.GetFuseProcess(mnt, clusterID); ok {
		t.Fatal("FUSE process remained after premature unstage")
	}

	mounted := true
	n.mountedInTable = func(string) (bool, error) { return mounted, nil }
	var unmounted []string
	n.lazyUnmount = func(path string) error {
		unmounted = append(unmounted, path)
		mounted = false
		return nil
	}
	req := &csipb.NodeUnpublishVolumeRequest{VolumeId: volumeID, TargetPath: target}
	for i := 0; i < 2; i++ {
		if _, err := n.NodeUnpublishVolume(context.Background(), req); err != nil {
			t.Fatalf("NodeUnpublishVolume call %d: %v", i+1, err)
		}
	}
	if len(unmounted) != 1 || unmounted[0] != target {
		t.Fatalf("unmounted = %v, want one unmount of stale target", unmounted)
	}
}

func TestMountStateDuplicateReferencesAcrossStagePublishOrdering(t *testing.T) {
	const clusterID = "abcdef12"
	const volA = clusterID + "@/data@vol-a"
	const volB = clusterID + "@/data@vol-b"
	mnt := "/mnt/shared"
	ms := newTestMountState(t)
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: clusterID, FSPath: "/data", MasterAddrs: "m1:8995", FusePID: 5}); err != nil {
		t.Fatal(err)
	}

	// Stage retries and Publish retries must not duplicate references.
	for i := 0; i < 2; i++ {
		if err := ms.AddStageVolume(mnt, clusterID, volA); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 2; i++ {
		if err := ms.AddVolume(mnt, clusterID, volA); err != nil {
			t.Fatal(err)
		}
	}
	// Re-staging an already published volume must leave the published ref intact.
	if err := ms.AddStageVolume(mnt, clusterID, volA); err != nil {
		t.Fatal(err)
	}
	if err := ms.AddStageVolume(mnt, clusterID, volB); err != nil {
		t.Fatal(err)
	}

	got := orderMustMount(t, ms, mnt, clusterID)
	orderAssertStrings(t, "Volumes", got.Volumes, []string{volA})
	orderAssertStrings(t, "StageVolumes", got.StageVolumes, []string{volB})
	if got.RefCount != 1 {
		t.Fatalf("RefCount = %d, want 1", got.RefCount)
	}

	// Unstage of the staged-only volume must keep the published owner alive.
	fm := newSeamFuseManager(ms)
	fm.processes[getProcessKey(mnt, clusterID)] = &FuseProcess{MntPath: mnt, ClusterID: clusterID, PID: 5}
	fm.processAliveFn = func(pid int) bool { return pid == 5 }
	n := &nodeService{mountState: ms, fuseManager: fm}
	if _, err := n.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: volB}); err != nil {
		t.Fatalf("unstage staged-only volume: %v", err)
	}
	got = orderMustMount(t, ms, mnt, clusterID)
	orderAssertStrings(t, "Volumes after staged unstage", got.Volumes, []string{volA})
	orderAssertStrings(t, "StageVolumes after staged unstage", got.StageVolumes, nil)
	if _, ok := fm.GetFuseProcess(mnt, clusterID); !ok {
		t.Fatal("unstage of staged-only volume stopped shared FUSE process")
	}

	if _, err := n.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: volA}); err != nil {
		t.Fatalf("unstage published volume: %v", err)
	}
	if _, ok := ms.GetMount(mnt, clusterID); ok {
		t.Fatal("mount state remained after last reference unstage")
	}
	if _, ok := fm.GetFuseProcess(mnt, clusterID); ok {
		t.Fatal("FUSE process remained after last reference unstage")
	}
}

func orderMustMount(t *testing.T, ms *MountState, mntPath, clusterID string) *MountInfo {
	t.Helper()
	mount, ok := ms.GetMount(mntPath, clusterID)
	if !ok || mount == nil {
		t.Fatalf("mount state missing for %s@%s", mntPath, clusterID)
	}
	return mount
}

func orderAssertStrings(t *testing.T, label string, got, want []string) {
	t.Helper()
	if len(got) == 0 && len(want) == 0 {
		return
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("%s = %v, want %v", label, got, want)
	}
}
