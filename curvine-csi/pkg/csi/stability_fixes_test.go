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
	"os/exec"
	"path/filepath"
	"reflect"
	"syscall"
	"testing"
	"time"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func newSeamFuseManager(ms *MountState) *FuseManager {
	return &FuseManager{
		mountState:           ms,
		processes:            make(map[string]*FuseProcess),
		mountedInTable:       func(string) (bool, error) { return false, nil },
		lazyUnmount:          func(string) error { return nil },
		processAliveFn:       func(int) bool { return false },
		listFuseProcsFn:      func(string) []fuseProcInfo { return nil },
		killPIDFn:            func(int) error { return nil },
		reapUnmanagedFn:      func(int) {},
		probeMountRootFn:     func(string) error { return nil },
		mountIdentityFn:      func(string) (string, error) { return "", nil },
		exitReconcileTimeout: 0,
	}
}

func TestMountReadyClassifiesProbeErrors(t *testing.T) {
	cases := []struct {
		name    string
		mounted bool
		probe   error
		want    bool
	}{
		{"healthy", true, nil, true},
		{"backend EIO keeps mount", true, syscall.EIO, true},
		{"probe timeout keeps mount", true, errFuseProbeTimeout, true},
		{"not in mount table", false, nil, false},
		{"ENOTCONN is dead", true, syscall.ENOTCONN, false},
		{"ENOENT is dead", true, syscall.ENOENT, false},
		{"EBADF is dead", true, syscall.EBADF, false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ms := newTestMountState(t)
			mnt := filepath.Join(t.TempDir(), "fuse-mount")
			if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: "cluster-1", FusePID: 111}); err != nil {
				t.Fatal(err)
			}
			fm := newSeamFuseManager(ms)
			key := getProcessKey(mnt, "cluster-1")
			fm.processes[key] = &FuseProcess{MntPath: mnt, ClusterID: "cluster-1", PID: 111}
			fm.processAliveFn = func(pid int) bool { return pid == 111 }
			fm.mountedInTable = func(string) (bool, error) { return tc.mounted, nil }
			fm.probeMountRootFn = func(string) error { return tc.probe }

			ready, err := fm.MountReady(mnt, "cluster-1")
			if err != nil {
				t.Fatalf("MountReady error: %v", err)
			}
			if ready != tc.want {
				t.Fatalf("ready=%v, want %v", ready, tc.want)
			}
			if _, ok := ms.GetMount(mnt, "cluster-1"); !ok {
				t.Fatal("MountReady must not drop the persisted mount entry")
			}
		})
	}
}

func TestMountReadyAdoptsSuccessorAndSyncsStatePID(t *testing.T) {
	ms := newTestMountState(t)
	mnt := filepath.Join(t.TempDir(), "fuse-mount")
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: "cluster-1", FusePID: 111}); err != nil {
		t.Fatal(err)
	}
	if err := ms.AddVolume(mnt, "cluster-1", "vol-a"); err != nil {
		t.Fatal(err)
	}
	fm := newSeamFuseManager(ms)
	key := getProcessKey(mnt, "cluster-1")
	fm.processes[key] = &FuseProcess{MntPath: mnt, ClusterID: "cluster-1", PID: 111}
	fm.processAliveFn = func(int) bool { return false }
	fm.listFuseProcsFn = func(string) []fuseProcInfo {
		return []fuseProcInfo{{PID: 333, StartTime: "77"}}
	}
	fm.mountedInTable = func(string) (bool, error) { return true, nil }

	ready, err := fm.MountReady(mnt, "cluster-1")
	if err != nil || !ready {
		t.Fatalf("MountReady ready=%v err=%v, want ready after successor adoption", ready, err)
	}
	proc, ok := fm.GetFuseProcess(mnt, "cluster-1")
	if !ok || proc.PID != 333 || proc.StartTime != "77" {
		t.Fatalf("adopted process = %+v ok=%v, want PID 333 starttime 77", proc, ok)
	}
	mount, ok := ms.GetMount(mnt, "cluster-1")
	if !ok || mount.FusePID != 333 {
		t.Fatalf("persisted mount = %+v ok=%v, want FusePID 333", mount, ok)
	}
	if mount.RefCount != 1 || len(mount.Volumes) != 1 || mount.Volumes[0] != "vol-a" {
		t.Fatalf("PID sync changed volume references: %+v", mount)
	}
}

func TestHandleProcessExitClearsPIDWithoutSuccessor(t *testing.T) {
	ms := newTestMountState(t)
	mnt := filepath.Join(t.TempDir(), "fuse-mount")
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: "cluster-1", FusePID: 111}); err != nil {
		t.Fatal(err)
	}
	fm := newSeamFuseManager(ms)
	key := getProcessKey(mnt, "cluster-1")
	proc := &FuseProcess{MntPath: mnt, ClusterID: "cluster-1", PID: 111}
	fm.processes[key] = proc

	fm.handleProcessExit(key, proc)

	if _, ok := fm.GetFuseProcess(mnt, "cluster-1"); ok {
		t.Fatal("dead process remains in the process map")
	}
	mount, ok := ms.GetMount(mnt, "cluster-1")
	if !ok || mount.FusePID != 0 {
		t.Fatalf("persisted mount = %+v ok=%v, want FusePID 0", mount, ok)
	}
}

func TestHealthCheckerAdoptsHotRestartSuccessor(t *testing.T) {
	ms := newTestMountState(t)
	mnt := filepath.Join(t.TempDir(), "fuse-mount")
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: "cluster-1", FusePID: 111}); err != nil {
		t.Fatal(err)
	}
	if err := ms.AddVolume(mnt, "cluster-1", "vol-a"); err != nil {
		t.Fatal(err)
	}
	fm := newSeamFuseManager(ms)
	key := getProcessKey(mnt, "cluster-1")
	fm.processes[key] = &FuseProcess{MntPath: mnt, ClusterID: "cluster-1", PID: 111}
	fm.exitReconcileTimeout = time.Second
	fm.processAliveFn = func(pid int) bool { return pid == 333 }
	fm.listFuseProcsFn = func(string) []fuseProcInfo {
		return []fuseProcInfo{{PID: 333, StartTime: "88"}}
	}

	hc := &HealthChecker{fm: fm}
	hc.checkHealth()

	proc, ok := fm.GetFuseProcess(mnt, "cluster-1")
	if !ok || proc.PID != 333 || proc.StartTime != "88" {
		t.Fatalf("health check did not adopt successor: %+v ok=%v", proc, ok)
	}
	mount, ok := ms.GetMount(mnt, "cluster-1")
	if !ok || mount.FusePID != 333 {
		t.Fatalf("persisted mount = %+v ok=%v, want FusePID 333", mount, ok)
	}
	if mount.RefCount != 1 || len(mount.Volumes) != 1 || mount.Volumes[0] != "vol-a" {
		t.Fatalf("successor adoption changed volume references: %+v", mount)
	}

	// Stop the adopted-process watcher goroutine before the test returns.
	fm.mutex.Lock()
	delete(fm.processes, key)
	fm.mutex.Unlock()
}

func TestStartFuseProcessRestagesStaleMountAndPreservesReferences(t *testing.T) {
	ms := newTestMountState(t)
	mnt := t.TempDir()
	const cluster = "cluster-1"
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FSPath: "/data", MasterAddrs: "m1:8995", FusePID: 111}); err != nil {
		t.Fatal(err)
	}
	if err := ms.AddVolume(mnt, cluster, "vol-a"); err != nil {
		t.Fatal(err)
	}
	fm := newSeamFuseManager(ms)
	tableCalls := 0
	fm.mountedInTable = func(string) (bool, error) {
		tableCalls++
		// prepareMountPoint sees the stale mount, cleanup verifies it detached.
		if tableCalls <= 2 {
			return true, nil
		}
		return false, nil
	}
	var unmounted []string
	fm.lazyUnmount = func(path string) error {
		unmounted = append(unmounted, path)
		return nil
	}
	var spawned fuseSpawnRequest
	fm.spawnFuseFn = func(_ context.Context, req fuseSpawnRequest) (*FuseProcess, error) {
		spawned = req
		return &FuseProcess{MntPath: req.MntPath, ClusterID: req.ClusterID, PID: 222, StartTime: "222"}, nil
	}

	if err := fm.StartFuseProcess(context.Background(), mnt, cluster, "m1:8995", "/data", nil); err != nil {
		t.Fatalf("StartFuseProcess: %v", err)
	}

	if !reflect.DeepEqual(unmounted, []string{mnt}) {
		t.Fatalf("unmounted=%v, want only stale mount %s", unmounted, mnt)
	}
	if spawned.MntPath != mnt || spawned.FSPath != "/data" || spawned.ClusterID != cluster {
		t.Fatalf("unexpected spawn request: %+v", spawned)
	}
	mount, ok := ms.GetMount(mnt, cluster)
	if !ok {
		t.Fatal("mount state missing after restage")
	}
	if mount.FusePID != 222 {
		t.Fatalf("FusePID = %d, want 222", mount.FusePID)
	}
	if mount.RefCount != 1 || len(mount.Volumes) != 1 || mount.Volumes[0] != "vol-a" {
		t.Fatalf("restage discarded volume references: %+v", mount)
	}
}

func TestStartFuseProcessRestagesLiveDaemonOnDeadConnection(t *testing.T) {
	ms := newTestMountState(t)
	mnt := t.TempDir()
	const cluster = "cluster-1"
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FSPath: "/data", MasterAddrs: "m1:8995", FusePID: 111}); err != nil {
		t.Fatal(err)
	}
	if err := ms.AddVolume(mnt, cluster, "vol-a"); err != nil {
		t.Fatal(err)
	}
	fm := newSeamFuseManager(ms)
	key := getProcessKey(mnt, cluster)
	fm.processes[key] = &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 111}
	fm.processAliveFn = func(pid int) bool { return pid == 111 }
	tableCalls := 0
	fm.mountedInTable = func(string) (bool, error) {
		tableCalls++
		return tableCalls == 1, nil
	}
	fm.probeMountRootFn = func(string) error { return syscall.ENOTCONN }
	var killed []int
	fm.killPIDFn = func(pid int) error {
		killed = append(killed, pid)
		return nil
	}
	spawned := false
	fm.spawnFuseFn = func(_ context.Context, req fuseSpawnRequest) (*FuseProcess, error) {
		spawned = true
		return &FuseProcess{MntPath: req.MntPath, ClusterID: req.ClusterID, PID: 222, StartTime: "222"}, nil
	}

	if err := fm.StartFuseProcess(context.Background(), mnt, cluster, "m1:8995", "/data", nil); err != nil {
		t.Fatalf("StartFuseProcess: %v", err)
	}

	if !spawned {
		t.Fatal("dead FUSE connection was not restaged")
	}
	if !reflect.DeepEqual(killed, []int{111}) {
		t.Fatalf("killed=%v, want old daemon PID 111", killed)
	}
	mount, ok := ms.GetMount(mnt, cluster)
	if !ok || mount.FusePID != 222 {
		t.Fatalf("persisted mount = %+v ok=%v, want FusePID 222", mount, ok)
	}
	if mount.RefCount != 1 || len(mount.Volumes) != 1 || mount.Volumes[0] != "vol-a" {
		t.Fatalf("restage discarded volume references: %+v", mount)
	}
}

func TestStartFuseProcessReusesMountOnBackendErrors(t *testing.T) {
	for _, probeErr := range []error{syscall.EIO, errFuseProbeTimeout} {
		t.Run(probeErr.Error(), func(t *testing.T) {
			ms := newTestMountState(t)
			mnt := t.TempDir()
			const cluster = "cluster-1"
			if err := ms.AddMount(&MountInfo{
				MntPath: mnt, ClusterID: cluster, FSPath: "/data", MasterAddrs: "m1:8995", FusePID: 111,
			}); err != nil {
				t.Fatal(err)
			}
			fm := newSeamFuseManager(ms)
			key := getProcessKey(mnt, cluster)
			fm.processes[key] = &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 111}
			fm.processAliveFn = func(pid int) bool { return pid == 111 }
			fm.mountedInTable = func(string) (bool, error) { return true, nil }
			fm.probeMountRootFn = func(string) error { return probeErr }
			fm.spawnFuseFn = func(context.Context, fuseSpawnRequest) (*FuseProcess, error) {
				t.Fatal("must not restage while the FUSE daemon is alive and backend is degraded")
				return nil, nil
			}
			fm.killPIDFn = func(int) error {
				t.Fatal("must not kill a live FUSE daemon on EIO/timeout")
				return nil
			}
			fm.lazyUnmount = func(string) error {
				t.Fatal("must not unmount on EIO/timeout")
				return nil
			}

			if err := fm.StartFuseProcess(context.Background(), mnt, cluster, "m1:8995", "/data", nil); err != nil {
				t.Fatalf("StartFuseProcess: %v", err)
			}
			if proc, ok := fm.GetFuseProcess(mnt, cluster); !ok || proc.PID != 111 {
				t.Fatalf("process = %+v ok=%v, want reused PID 111", proc, ok)
			}
		})
	}
}

func TestNodeUnstageSelectsExactMountAndReleasesSharedReference(t *testing.T) {
	ms := newTestMountState(t)
	const cluster = "abcdef12"
	handleA := cluster + "@/data@vol-a"
	handleB := cluster + "@/data@vol-b"
	handleC := cluster + "@/data@vol-c"
	mnt1 := "/mnt/one"
	mnt2 := "/mnt/two"
	for _, m := range []*MountInfo{
		{MntPath: mnt1, ClusterID: cluster, FSPath: "/data", FusePID: 11},
		{MntPath: mnt2, ClusterID: cluster, FSPath: "/data", FusePID: 22},
	} {
		if err := ms.AddMount(m); err != nil {
			t.Fatal(err)
		}
	}
	if err := ms.AddVolume(mnt1, cluster, handleA); err != nil {
		t.Fatal(err)
	}
	if err := ms.AddVolume(mnt1, cluster, handleC); err != nil {
		t.Fatal(err)
	}
	if err := ms.AddVolume(mnt2, cluster, handleB); err != nil {
		t.Fatal(err)
	}

	fm := newSeamFuseManager(ms)
	fm.processes[getProcessKey(mnt1, cluster)] = &FuseProcess{MntPath: mnt1, ClusterID: cluster, PID: 11}
	fm.processes[getProcessKey(mnt2, cluster)] = &FuseProcess{MntPath: mnt2, ClusterID: cluster, PID: 22}
	var unmounted []string
	fm.lazyUnmount = func(path string) error {
		unmounted = append(unmounted, path)
		return nil
	}
	var killed []int
	fm.killPIDFn = func(pid int) error {
		killed = append(killed, pid)
		return nil
	}
	n := &nodeService{mountState: ms, fuseManager: fm}

	// Unstaging one volume of a shared mount keeps the FUSE daemon and the
	// other volume's reference intact.
	if _, err := n.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: handleA}); err != nil {
		t.Fatal(err)
	}
	if m, ok := ms.GetMount(mnt1, cluster); !ok || m.RefCount != 1 || len(m.Volumes) != 1 || m.Volumes[0] != handleC {
		t.Fatalf("shared mount after first unstage = %+v ok=%v", m, ok)
	}
	if len(unmounted) != 0 || len(killed) != 0 {
		t.Fatalf("shared mount was torn down too early: unmounted=%v killed=%v", unmounted, killed)
	}

	// The second mount shares cluster-id and fs-path; unstage must tear down
	// only the mount that owns handleB.
	if _, err := n.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: handleB}); err != nil {
		t.Fatal(err)
	}
	if _, ok := ms.GetMount(mnt2, cluster); ok {
		t.Fatal("unstage left the owning mount in state")
	}
	if _, ok := ms.GetMount(mnt1, cluster); !ok {
		t.Fatal("unstage removed the unrelated mount with the same cluster-id and fs-path")
	}
	if !reflect.DeepEqual(unmounted, []string{mnt2}) {
		t.Fatalf("unmounted=%v, want only %s", unmounted, mnt2)
	}
	if !reflect.DeepEqual(killed, []int{22}) {
		t.Fatalf("killed=%v, want only PID 22", killed)
	}

	if _, err := n.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: handleC}); err != nil {
		t.Fatal(err)
	}
	if _, ok := ms.GetMount(mnt1, cluster); ok {
		t.Fatal("last reference unstage left its mount in state")
	}
	if !reflect.DeepEqual(unmounted, []string{mnt2, mnt1}) {
		t.Fatalf("unmounted=%v, want [%s %s]", unmounted, mnt2, mnt1)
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

func publishRequest(volumeID, target string, contextData map[string]string) *csipb.NodePublishVolumeRequest {
	return &csipb.NodePublishVolumeRequest{
		VolumeId:   volumeID,
		TargetPath: target,
		VolumeCapability: &csipb.VolumeCapability{
			AccessMode: &csipb.VolumeCapability_AccessMode{
				Mode: csipb.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
			},
		},
		VolumeContext: contextData,
	}
}

func TestNodePublishAndStageRejectDisallowedParameters(t *testing.T) {
	n := &nodeService{}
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

func TestNodeStageRejectsCurvinePathOutsideFSPathBeforeStartingFuse(t *testing.T) {
	ms := newTestMountState(t)
	fm := newSeamFuseManager(ms)
	fm.spawnFuseFn = func(context.Context, fuseSpawnRequest) (*FuseProcess, error) {
		t.Fatal("invalid curvine-path must be rejected before spawning FUSE")
		return nil, errors.New("unreachable")
	}
	n := &nodeService{mountState: ms, fuseManager: fm}

	_, err := n.NodeStageVolume(context.Background(), &csipb.NodeStageVolumeRequest{
		VolumeId:          "abcdef12@/data@pv",
		StagingTargetPath: "/stage",
		VolumeContext: map[string]string{
			"master-addrs": "m1:8995",
			"fs-path":      "/data",
			"curvine-path": "/other/vol",
		},
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("error code = %v, want InvalidArgument (err=%v)", status.Code(err), err)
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
	n := &nodeService{mountState: ms, fuseManager: fm, publishOps: newTestPublishOps(t)}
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

func TestCmdlineServesMount(t *testing.T) {
	cases := []struct {
		name string
		args []string
		want bool
	}{
		{"spaced flag", []string{"/opt/curvine/curvine-fuse", "--master-addrs", "m1:8995", "--mnt-path", "/mnt/x"}, true},
		{"equals flag", []string{"/usr/local/bin/curvine-fuse", "--mnt-path=/mnt/x"}, true},
		{"different mount", []string{"/opt/curvine/curvine-fuse", "--mnt-path", "/mnt/y"}, false},
		{"not fuse binary", []string{"/bin/sleep", "--mnt-path", "/mnt/x"}, false},
		{"missing args", []string{"/opt/curvine/curvine-fuse"}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := cmdlineServesMount(tc.args, "/mnt/x"); got != tc.want {
				t.Fatalf("cmdlineServesMount(%v) = %v, want %v", tc.args, got, tc.want)
			}
		})
	}
}

func TestProcessAliveRejectsZombieAndUnmanagedReaperCollectsIt(t *testing.T) {
	cmd := exec.Command("sh", "-c", "exit 0")
	if err := cmd.Start(); err != nil {
		t.Skipf("cannot start child: %v", err)
	}
	pid := cmd.Process.Pid
	deadline := time.Now().Add(2 * time.Second)
	for {
		state, _, err := procStat(pid)
		if err == nil && state == "Z" {
			break
		}
		if time.Now().After(deadline) {
			_ = cmd.Wait()
			t.Fatalf("child %d did not become a zombie (state=%q err=%v)", pid, state, err)
		}
		time.Sleep(10 * time.Millisecond)
	}

	fm := &FuseManager{}
	if fm.processAlive(&FuseProcess{PID: pid}) {
		_ = cmd.Wait()
		t.Fatal("zombie process reported as alive")
	}
	if _, alive := procStartTimeIfLive(pid); alive {
		_ = cmd.Wait()
		t.Fatal("zombie process has a live identity")
	}
	fm.reapUnmanagedProcess(pid)
	if err := syscall.Kill(pid, 0); !errors.Is(err, syscall.ESRCH) {
		t.Fatalf("adopted successor was not reaped: kill(0) err=%v", err)
	}
}
