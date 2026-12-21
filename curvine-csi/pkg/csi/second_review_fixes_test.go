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

func injectSecretUpdateFailure(t *testing.T, ms *MountState) *atomic.Bool {
	t.Helper()
	clientset, ok := ms.client.clientset.(*fake.Clientset)
	if !ok {
		t.Fatal("expected fake clientset")
	}
	var fail atomic.Bool
	clientset.PrependReactor("update", "secrets", func(action ktesting.Action) (bool, runtime.Object, error) {
		if fail.Swap(false) {
			return true, nil, errors.New("injected secret update failure")
		}
		return false, nil, nil
	})
	return &fail
}

func injectSecretUpdateFailureAfter(t *testing.T, ms *MountState, allowed int) *atomic.Bool {
	t.Helper()
	clientset, ok := ms.client.clientset.(*fake.Clientset)
	if !ok {
		t.Fatal("expected fake clientset")
	}
	var failed atomic.Bool
	calls := 0
	clientset.PrependReactor("update", "secrets", func(action ktesting.Action) (bool, runtime.Object, error) {
		calls++
		if calls <= allowed || failed.Swap(true) {
			return false, nil, nil
		}
		return true, nil, errors.New("injected secret update failure")
	})
	return &failed
}

func injectSecretCreateFailure(t *testing.T, ms *MountState) *atomic.Bool {
	t.Helper()
	clientset, ok := ms.client.clientset.(*fake.Clientset)
	if !ok {
		t.Fatal("expected fake clientset")
	}
	var rejected atomic.Bool
	clientset.PrependReactor("create", "secrets", func(action ktesting.Action) (bool, runtime.Object, error) {
		rejected.Store(true)
		return true, nil, errors.New("injected secret create failure")
	})
	return &rejected
}

func useFakeFuseBinary(t *testing.T) {
	t.Helper()
	fuse := filepath.Join(t.TempDir(), "curvine-fuse")
	if err := os.WriteFile(fuse, []byte("#!/bin/sh\nexit 0\n"), 0755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("FUSE_BINARY_PATH", fuse)
}

func TestStartFuseProcessKeepsTrackingWhenRetirementFails(t *testing.T) {
	ms := newTestMountState(t)
	mnt := t.TempDir()
	const cluster = "cluster-retire"
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FSPath: "/data", MasterAddrs: "m1:8995", FusePID: 111}); err != nil {
		t.Fatal(err)
	}
	if err := ms.AddVolume(mnt, cluster, "vol-a"); err != nil {
		t.Fatal(err)
	}
	fm := newSeamFuseManager(ms)
	key := getProcessKey(mnt, cluster)
	fm.processes[key] = &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 111, StartTime: "111"}
	fm.processAliveFn = func(pid int) bool { return pid == 111 }
	fm.mountedInTable = func(string) (bool, error) { return true, nil }
	fm.probeMountRootFn = func(string) error { return syscall.ENOTCONN }
	fm.killPIDFn = func(int) error { return syscall.EPERM }
	fm.spawnFuseFn = func(context.Context, fuseSpawnRequest) (*FuseProcess, error) {
		t.Fatal("must not spawn a replacement while the old daemon may still be alive")
		return nil, nil
	}

	if err := fm.StartFuseProcess(context.Background(), mnt, cluster, "m1:8995", "/data", nil); err == nil {
		t.Fatal("StartFuseProcess succeeded although retirement failed")
	}
	if proc, ok := fm.GetFuseProcess(mnt, cluster); !ok || proc.PID != 111 {
		t.Fatalf("tracking lost after failed retirement: %+v ok=%v", proc, ok)
	}
	if mount, ok := ms.GetMount(mnt, cluster); !ok || mount.FusePID != 111 || mount.RefCount != 1 {
		t.Fatalf("mount state changed after failed retirement: %+v ok=%v", mount, ok)
	}
}

func TestStopFuseProcessKeepsTrackingWhenKillFails(t *testing.T) {
	ms := newTestMountState(t)
	const (
		mnt     = "/mnt/stop-kill"
		cluster = "cluster-stop"
	)
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FusePID: 11}); err != nil {
		t.Fatal(err)
	}
	fm := newSeamFuseManager(ms)
	key := getProcessKey(mnt, cluster)
	fm.processes[key] = &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 11}
	fm.killPIDFn = func(int) error { return syscall.EPERM }
	unmounted := 0
	fm.lazyUnmount = func(string) error {
		unmounted++
		return nil
	}

	if err := fm.StopFuseProcess(mnt, cluster); err == nil {
		t.Fatal("StopFuseProcess succeeded although the daemon was not signalled")
	}
	if _, ok := fm.GetFuseProcess(mnt, cluster); !ok {
		t.Fatal("failed stop dropped process tracking")
	}
	if _, ok := ms.GetMount(mnt, cluster); !ok {
		t.Fatal("failed stop removed the mount ownership record")
	}
	if unmounted != 0 {
		t.Fatalf("failed stop unmounted %d time(s), want 0", unmounted)
	}

	fm.killPIDFn = func(int) error { return nil }
	if err := fm.StopFuseProcess(mnt, cluster); err != nil {
		t.Fatalf("StopFuseProcess retry: %v", err)
	}
	if _, ok := fm.GetFuseProcess(mnt, cluster); ok {
		t.Fatal("retried stop left process tracking behind")
	}
	if _, ok := ms.GetMount(mnt, cluster); ok {
		t.Fatal("retried stop left mount state behind")
	}
}

func TestStopFuseProcessKeepsOwnershipWhenMountStateRemovalFails(t *testing.T) {
	ms := newTestMountState(t)
	const (
		mnt     = "/mnt/stop-persist"
		cluster = "cluster-stop-persist"
	)
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FusePID: 11}); err != nil {
		t.Fatal(err)
	}
	if err := ms.AddVolume(mnt, cluster, "vol-a"); err != nil {
		t.Fatal(err)
	}
	fm := newSeamFuseManager(ms)
	fm.processes[getProcessKey(mnt, cluster)] = &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 11}
	unmounted := 0
	fm.lazyUnmount = func(string) error {
		unmounted++
		return nil
	}
	failNext := injectSecretUpdateFailure(t, ms)
	failNext.Store(true)

	if err := fm.StopFuseProcess(mnt, cluster); err == nil {
		t.Fatal("StopFuseProcess succeeded although mount-state removal failed")
	}
	if mount, ok := ms.GetMount(mnt, cluster); !ok || mount.RefCount != 1 {
		t.Fatalf("failed removal lost ownership record: %+v ok=%v", mount, ok)
	}
	reloaded := newTestMountStateFrom(t, ms.client)
	if mount, ok := reloaded.GetMount(mnt, cluster); !ok || mount.RefCount != 1 {
		t.Fatalf("failed removal changed persisted state: %+v ok=%v", mount, ok)
	}

	if err := fm.StopFuseProcess(mnt, cluster); err != nil {
		t.Fatalf("StopFuseProcess retry: %v", err)
	}
	if _, ok := ms.GetMount(mnt, cluster); ok {
		t.Fatal("retried stop left mount state behind")
	}
	if unmounted != 2 {
		t.Fatalf("unmounts = %d, want 2", unmounted)
	}
}

func TestStopFuseProcessPropagatesStrayKillFailure(t *testing.T) {
	ms := newTestMountState(t)
	const (
		mnt     = "/mnt/stop-stray"
		cluster = "cluster-stop-stray"
	)
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FusePID: 11}); err != nil {
		t.Fatal(err)
	}
	fm := newSeamFuseManager(ms)
	fm.processes[getProcessKey(mnt, cluster)] = &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 11}
	fm.killPIDFn = func(pid int) error {
		if pid == 11 {
			return nil
		}
		return syscall.EPERM
	}
	fm.listFuseProcsFn = func(string) []fuseProcInfo {
		return []fuseProcInfo{{PID: 77, StartTime: "77"}}
	}
	unmounted := 0
	fm.lazyUnmount = func(string) error {
		unmounted++
		return nil
	}

	if err := fm.StopFuseProcess(mnt, cluster); err == nil {
		t.Fatal("StopFuseProcess succeeded although the stray daemon survived")
	}
	if _, ok := ms.GetMount(mnt, cluster); !ok {
		t.Fatal("failed stray cleanup removed the mount ownership record")
	}
	if unmounted != 1 {
		t.Fatalf("unmounts = %d, want 1", unmounted)
	}

	fm.listFuseProcsFn = func(string) []fuseProcInfo { return nil }
	if err := fm.StopFuseProcess(mnt, cluster); err != nil {
		t.Fatalf("StopFuseProcess retry: %v", err)
	}
	if _, ok := ms.GetMount(mnt, cluster); ok {
		t.Fatal("retried stop left mount state behind")
	}
}

func TestStartFuseProcessAbortsWhenStrayKillFails(t *testing.T) {
	ms := newTestMountState(t)
	mnt := t.TempDir()
	const cluster = "cluster-start-stray"
	fm := newSeamFuseManager(ms)
	var scans atomic.Int32
	fm.listFuseProcsFn = func(string) []fuseProcInfo {
		if scans.Add(1) == 1 {
			return nil
		}
		return []fuseProcInfo{{PID: 88, StartTime: "88"}}
	}
	fm.killPIDFn = func(int) error { return syscall.EPERM }
	fm.spawnFuseFn = func(context.Context, fuseSpawnRequest) (*FuseProcess, error) {
		t.Fatal("must not spawn a replacement while a stray daemon is still alive")
		return nil, nil
	}

	if err := fm.StartFuseProcess(context.Background(), mnt, cluster, "m1:8995", "/data", nil); err == nil {
		t.Fatal("StartFuseProcess succeeded although the stray daemon survived")
	}
	if proc, ok := fm.GetFuseProcess(mnt, cluster); ok {
		t.Fatalf("failed start installed process tracking: %+v", proc)
	}
}

func TestMountReadyProbeDoesNotBlockUnrelatedMounts(t *testing.T) {
	ms := newTestMountState(t)
	root := t.TempDir()
	mnt1 := filepath.Join(root, "one")
	mnt2 := filepath.Join(root, "two")
	if err := ms.AddMount(&MountInfo{MntPath: mnt1, ClusterID: "cluster-1", FSPath: "/data", MasterAddrs: "m1:8995", FusePID: 11}); err != nil {
		t.Fatal(err)
	}
	if err := ms.AddMount(&MountInfo{MntPath: mnt2, ClusterID: "cluster-2", FSPath: "/data", MasterAddrs: "m2:8995", FusePID: 22}); err != nil {
		t.Fatal(err)
	}
	fm := newSeamFuseManager(ms)
	fm.processes[getProcessKey(mnt1, "cluster-1")] = &FuseProcess{MntPath: mnt1, ClusterID: "cluster-1", PID: 11}
	fm.processes[getProcessKey(mnt2, "cluster-2")] = &FuseProcess{MntPath: mnt2, ClusterID: "cluster-2", PID: 22}
	fm.processAliveFn = func(pid int) bool { return pid == 11 || pid == 22 }
	fm.mountedInTable = func(string) (bool, error) { return true, nil }
	started := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	fm.probeMountRootFn = func(path string) error {
		if path == mnt1 {
			once.Do(func() { close(started) })
			<-release
		}
		return nil
	}

	first := make(chan error, 1)
	go func() {
		_, err := fm.MountReady(mnt1, "cluster-1")
		first <- err
	}()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("MountReady did not start probing")
	}

	second := make(chan error, 1)
	go func() {
		_, err := fm.MountReady(mnt2, "cluster-2")
		second <- err
	}()
	select {
	case err := <-second:
		if err != nil {
			t.Fatalf("unrelated MountReady: %v", err)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("MountReady probe held the global lock")
	}

	close(release)
	select {
	case err := <-first:
		if err != nil {
			t.Fatalf("blocked MountReady: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("blocked MountReady did not finish")
	}
}

func TestStartFuseProcessProbeDoesNotBlockUnrelatedMounts(t *testing.T) {
	ms := newTestMountState(t)
	root := t.TempDir()
	mnt1 := filepath.Join(root, "one")
	mnt2 := filepath.Join(root, "two")
	if err := ms.AddMount(&MountInfo{MntPath: mnt1, ClusterID: "cluster-1", FSPath: "/data", MasterAddrs: "m1:8995", FusePID: 11}); err != nil {
		t.Fatal(err)
	}
	if err := ms.AddMount(&MountInfo{MntPath: mnt2, ClusterID: "cluster-2", FSPath: "/data", MasterAddrs: "m2:8995", FusePID: 22}); err != nil {
		t.Fatal(err)
	}
	fm := newSeamFuseManager(ms)
	fm.processes[getProcessKey(mnt1, "cluster-1")] = &FuseProcess{MntPath: mnt1, ClusterID: "cluster-1", PID: 11}
	fm.processes[getProcessKey(mnt2, "cluster-2")] = &FuseProcess{MntPath: mnt2, ClusterID: "cluster-2", PID: 22}
	fm.processAliveFn = func(pid int) bool { return pid == 11 || pid == 22 }
	fm.mountedInTable = func(string) (bool, error) { return true, nil }
	started := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	fm.probeMountRootFn = func(path string) error {
		if path == mnt1 {
			once.Do(func() { close(started) })
			<-release
		}
		return nil
	}

	first := make(chan error, 1)
	go func() {
		first <- fm.StartFuseProcess(context.Background(), mnt1, "cluster-1", "m1:8995", "/data", nil)
	}()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("StartFuseProcess did not start probing")
	}

	second := make(chan struct{})
	go func() {
		fm.GetFuseProcess(mnt2, "cluster-2")
		close(second)
	}()
	select {
	case <-second:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("StartFuseProcess probe held the global lock")
	}

	close(release)
	select {
	case err := <-first:
		if err != nil {
			t.Fatalf("StartFuseProcess: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("StartFuseProcess did not finish")
	}
}

func TestMountReadyRevalidatesProcessAfterProbe(t *testing.T) {
	ms := newTestMountState(t)
	const (
		mnt     = "/mnt/revalidate"
		cluster = "cluster-revalidate"
	)
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FSPath: "/data", MasterAddrs: "m1:8995", FusePID: 111}); err != nil {
		t.Fatal(err)
	}
	fm := newSeamFuseManager(ms)
	key := getProcessKey(mnt, cluster)
	fm.processes[key] = &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 111}
	fm.processAliveFn = func(int) bool { return true }
	fm.mountedInTable = func(string) (bool, error) { return true, nil }
	started := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	fm.probeMountRootFn = func(string) error {
		once.Do(func() { close(started) })
		<-release
		return nil
	}

	result := make(chan bool, 1)
	go func() {
		ready, _ := fm.MountReady(mnt, cluster)
		result <- ready
	}()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("MountReady did not start probing")
	}

	fm.mutex.Lock()
	fm.processes[key] = &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 333, StartTime: "333"}
	fm.mutex.Unlock()
	close(release)
	select {
	case ready := <-result:
		if ready {
			t.Fatal("MountReady reported ready after the process entry changed during the probe")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("MountReady did not finish")
	}
	if mount, _ := ms.GetMount(mnt, cluster); mount.FusePID != 111 {
		t.Fatalf("MountReady persisted a stale process PID: %+v", mount)
	}
}

func TestMountReadyRejectsExitingProcess(t *testing.T) {
	ms := newTestMountState(t)
	const (
		mnt     = "/mnt/exiting"
		cluster = "cluster-exiting"
	)
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FSPath: "/data", MasterAddrs: "m1:8995", FusePID: 111}); err != nil {
		t.Fatal(err)
	}
	fm := newSeamFuseManager(ms)
	fm.processes[getProcessKey(mnt, cluster)] = &FuseProcess{
		MntPath:   mnt,
		ClusterID: cluster,
		PID:       111,
		exiting:   true,
	}
	fm.processAliveFn = func(int) bool { return true }
	fm.mountedInTable = func(string) (bool, error) { return true, nil }

	ready, err := fm.MountReady(mnt, cluster)
	if err != nil || ready {
		t.Fatalf("MountReady = (%v, %v), want (false, nil) for an exiting process", ready, err)
	}
}

func TestKillStrayProcessesSchedulesUnmanagedReap(t *testing.T) {
	const mnt = "/mnt/stray-reap"
	fm := newSeamFuseManager(nil)
	fm.listFuseProcsFn = func(string) []fuseProcInfo {
		return []fuseProcInfo{{PID: 555, StartTime: "555"}}
	}
	var killed []int
	fm.killPIDFn = func(pid int) error {
		killed = append(killed, pid)
		return nil
	}
	var reaped []int
	fm.reapUnmanagedFn = func(pid int) { reaped = append(reaped, pid) }

	fm.mutex.Lock()
	err := fm.killStrayProcessesLocked(mnt, nil)
	fm.mutex.Unlock()
	if err != nil {
		t.Fatalf("killStrayProcessesLocked: %v", err)
	}
	if !reflect.DeepEqual(killed, []int{555}) {
		t.Fatalf("killed = %v, want [555]", killed)
	}
	if !reflect.DeepEqual(reaped, []int{555}) {
		t.Fatalf("reaped = %v, want [555]", reaped)
	}

	// A retired process is already owned by its monitor/reaper; cleanup must
	// not signal or wait on it a second time.
	killed = nil
	reaped = nil
	fm.mutex.Lock()
	err = fm.killStrayProcessesLocked(mnt, []*FuseProcess{{PID: 555, StartTime: "555"}})
	fm.mutex.Unlock()
	if err != nil {
		t.Fatalf("killStrayProcessesLocked(retired): %v", err)
	}
	if len(killed) != 0 || len(reaped) != 0 {
		t.Fatalf("retired process was handled again: killed=%v reaped=%v", killed, reaped)
	}
}

func TestReapUnmanagedProcessRetriesDelayedReparenting(t *testing.T) {
	pid := os.Getpid()
	fm := &FuseManager{reapTimeout: 200 * time.Millisecond, reapInterval: time.Millisecond}
	var calls int32
	fm.wait4Fn = func(got int, _ *syscall.WaitStatus, _ int, _ *syscall.Rusage) (int, error) {
		if got != pid {
			t.Fatalf("Wait4 PID = %d, want %d", got, pid)
		}
		if atomic.AddInt32(&calls, 1) < 3 {
			return 0, syscall.ECHILD
		}
		return pid, nil
	}
	fm.reapUnmanagedProcess(pid)
	if got := atomic.LoadInt32(&calls); got != 3 {
		t.Fatalf("Wait4 attempts = %d, want 3 (retry until reparented)", got)
	}

	fm.processes = map[string]*FuseProcess{
		"owned": {
			PID: pid,
			Cmd: &exec.Cmd{Process: &os.Process{Pid: pid}},
		},
	}
	atomic.StoreInt32(&calls, 0)
	fm.reapUnmanagedProcess(pid)
	if got := atomic.LoadInt32(&calls); got != 0 {
		t.Fatalf("reaver called Wait4 %d time(s) for an owned child", got)
	}
}

func TestReapUnmanagedProcessStopsWhenPIDIsReused(t *testing.T) {
	fm := &FuseManager{reapTimeout: 200 * time.Millisecond, reapInterval: time.Millisecond}
	var calls int32
	fm.wait4Fn = func(int, *syscall.WaitStatus, int, *syscall.Rusage) (int, error) {
		atomic.AddInt32(&calls, 1)
		return 0, syscall.ECHILD
	}

	var stats int32
	fm.procStatFn = func(pid int) (string, string, error) {
		if atomic.AddInt32(&stats, 1) == 1 {
			return "S", "111", nil
		}
		return "S", "222", nil
	}
	fm.reapUnmanagedProcess(4321)
	if got := atomic.LoadInt32(&calls); got != 0 {
		t.Fatalf("Wait4 calls = %d after PID identity changed before Wait4, want 0", got)
	}

	atomic.StoreInt32(&stats, 0)
	atomic.StoreInt32(&calls, 0)
	fm.procStatFn = func(pid int) (string, string, error) {
		if atomic.AddInt32(&stats, 1) == 1 {
			return "S", "111", nil
		}
		return "S", "222", nil
	}
	fm.reapUnmanagedProcess(4321, "111")
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("Wait4 calls = %d before PID identity changed after ECHILD, want 1", got)
	}

	atomic.StoreInt32(&calls, 0)
	fm.procStatFn = func(int) (string, string, error) { return "", "", errors.New("gone") }
	fm.reapUnmanagedProcess(4321, "111")
	if got := atomic.LoadInt32(&calls); got != 0 {
		t.Fatalf("Wait4 calls = %d for an unreadable process, want 0", got)
	}

	atomic.StoreInt32(&calls, 0)
	var statsAfterWait int32
	fm.procStatFn = func(int) (string, string, error) {
		atomic.AddInt32(&statsAfterWait, 1)
		return "S", "555", nil
	}
	fm.wait4Fn = func(int, *syscall.WaitStatus, int, *syscall.Rusage) (int, error) {
		atomic.AddInt32(&calls, 1)
		return 4321, nil
	}
	fm.reapUnmanagedProcess(4321, "555")
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("Wait4 calls for matching start time = %d, want 1", got)
	}
	if got := atomic.LoadInt32(&statsAfterWait); got != 1 {
		t.Fatalf("procStat calls before successful reap = %d, want 1", got)
	}
}

func TestReapAdoptedUsesUnmanagedReaper(t *testing.T) {
	fm := newSeamFuseManager(nil)
	var reaped []int
	fm.reapUnmanagedFn = func(pid int) { reaped = append(reaped, pid) }

	fm.reapAdopted(&FuseProcess{PID: 321, adopted: true})
	if !reflect.DeepEqual(reaped, []int{321}) {
		t.Fatalf("reaped = %v, want [321]", reaped)
	}
	fm.reapAdopted(&FuseProcess{PID: 322})
	if !reflect.DeepEqual(reaped, []int{321}) {
		t.Fatalf("owned process was reaped: %v", reaped)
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

func TestNodeStagePersistsOwnershipBeforeSpawnFailure(t *testing.T) {
	ms := newTestMountState(t)
	t.Setenv(EnvFuseStagingBaseDir, t.TempDir())
	useFakeFuseBinary(t)
	fm := newSeamFuseManager(ms)
	fm.spawnFuseFn = func(context.Context, fuseSpawnRequest) (*FuseProcess, error) {
		return nil, errors.New("injected spawn failure")
	}
	n := &nodeService{mountState: ms, fuseManager: fm}
	const volumeID = "opaque-stage-spawn-failure"
	req := &csipb.NodeStageVolumeRequest{
		VolumeId:          volumeID,
		StagingTargetPath: t.TempDir(),
		VolumeContext: map[string]string{
			"master-addrs": "m1:8995",
			"fs-path":      "/data",
			"curvine-path": "/data/pvc-a",
		},
	}

	if _, err := n.NodeStageVolume(context.Background(), req); err == nil {
		t.Fatal("NodeStageVolume succeeded although the daemon did not start")
	}
	mount, ok := ms.FindMountForVolume(volumeID)
	if !ok {
		t.Fatal("failed stage lost its ownership record before spawning")
	}
	if mount.FusePID != 0 || mount.RefCount != 0 || len(mount.Volumes) != 0 ||
		!reflect.DeepEqual(mount.StageVolumes, []string{volumeID}) {
		t.Fatalf("failed stage ownership = %+v", mount)
	}

	if _, err := n.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: volumeID}); err != nil {
		t.Fatalf("NodeUnstageVolume after failed stage: %v", err)
	}
	if _, ok := ms.FindMountForVolume(volumeID); ok {
		t.Fatal("failed stage ownership survived unstage")
	}
}

func TestNodeStageDoesNotSpawnWhenOwnershipCannotBePersisted(t *testing.T) {
	ms := newTestMountState(t)
	t.Setenv(EnvFuseStagingBaseDir, t.TempDir())
	useFakeFuseBinary(t)
	fm := newSeamFuseManager(ms)
	spawned := false
	fm.spawnFuseFn = func(context.Context, fuseSpawnRequest) (*FuseProcess, error) {
		spawned = true
		return &FuseProcess{PID: 123, StartTime: "123"}, nil
	}
	n := &nodeService{mountState: ms, fuseManager: fm}
	const volumeID = "opaque-stage-persist-failure"
	req := &csipb.NodeStageVolumeRequest{
		VolumeId:          volumeID,
		StagingTargetPath: t.TempDir(),
		VolumeContext: map[string]string{
			"master-addrs": "m1:8995",
			"fs-path":      "/data",
			"curvine-path": "/data/pvc-a",
		},
	}
	createRejected := injectSecretCreateFailure(t, ms)

	if _, err := n.NodeStageVolume(context.Background(), req); err == nil {
		t.Fatal("NodeStageVolume succeeded although its ownership record was not persisted")
	}
	if !createRejected.Load() {
		t.Fatal("NodeStageVolume never attempted to persist ownership")
	}
	if spawned {
		t.Fatal("NodeStageVolume spawned a daemon before persisting its ownership")
	}
	if _, ok := ms.FindMountForVolume(volumeID); ok {
		t.Fatal("failed stage persisted an ownership record")
	}
}

func TestNodeStageRecordsOwnershipWhenRuntimePIDPersistenceFails(t *testing.T) {
	ms := newTestMountState(t)
	t.Setenv(EnvFuseStagingBaseDir, t.TempDir())
	useFakeFuseBinary(t)
	fm := newSeamFuseManager(ms)
	failNext := injectSecretUpdateFailure(t, ms)
	fm.spawnFuseFn = func(_ context.Context, req fuseSpawnRequest) (*FuseProcess, error) {
		failNext.Store(true)
		return &FuseProcess{
			MntPath:     req.MntPath,
			ClusterID:   req.ClusterID,
			MasterAddrs: req.MasterAddrs,
			FSPath:      req.FSPath,
			PID:         222,
			StartTime:   "222",
		}, nil
	}
	n := &nodeService{mountState: ms, fuseManager: fm}
	const volumeID = "opaque-stage-sync-failure"
	req := &csipb.NodeStageVolumeRequest{
		VolumeId:          volumeID,
		StagingTargetPath: t.TempDir(),
		VolumeContext: map[string]string{
			"master-addrs": "m1:8995",
			"fs-path":      "/data",
			"curvine-path": "/data/pvc-a",
		},
	}

	if _, err := n.NodeStageVolume(context.Background(), req); err == nil {
		t.Fatal("NodeStageVolume succeeded although the runtime PID was not persisted")
	}
	mount, ok := ms.FindMountForVolume(volumeID)
	if !ok {
		t.Fatal("stage ownership was lost when runtime PID persistence failed")
	}
	if !reflect.DeepEqual(mount.StageVolumes, []string{volumeID}) {
		t.Fatalf("StageVolumes = %v, want [%s]", mount.StageVolumes, volumeID)
	}
	if _, ok := fm.GetFuseProcess(mount.MntPath, mount.ClusterID); !ok {
		t.Fatal("started daemon was not tracked after sync failure")
	}

	if _, err := n.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: volumeID}); err != nil {
		t.Fatalf("NodeUnstageVolume: %v", err)
	}
	if _, ok := ms.FindMountForVolume(volumeID); ok {
		t.Fatal("unstage left the failed-stage mount behind")
	}
	if _, ok := fm.GetFuseProcess(mount.MntPath, mount.ClusterID); ok {
		t.Fatal("unstage left the failed-stage daemon behind")
	}
}

func TestNodeUnstagePropagatesReferencePersistenceFailure(t *testing.T) {
	ms := newTestMountState(t)
	const (
		mnt     = "/mnt/unstage-persist"
		cluster = "cluster-unstage-persist"
	)
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FSPath: "/data", FusePID: 11}); err != nil {
		t.Fatal(err)
	}
	for _, volume := range []string{"vol-a", "vol-b"} {
		if err := ms.AddVolume(mnt, cluster, volume); err != nil {
			t.Fatal(err)
		}
	}
	fm := newSeamFuseManager(ms)
	fm.processes[getProcessKey(mnt, cluster)] = &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 11}
	unmounted := 0
	fm.lazyUnmount = func(string) error {
		unmounted++
		return nil
	}
	n := &nodeService{mountState: ms, fuseManager: fm}
	failNext := injectSecretUpdateFailure(t, ms)
	failNext.Store(true)

	_, err := n.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: "vol-a"})
	if err == nil {
		t.Fatal("NodeUnstageVolume succeeded although reference removal was not persisted")
	}
	if code := status.Code(err); code != codes.Unavailable {
		t.Fatalf("NodeUnstageVolume code = %v, want Unavailable", code)
	}
	mount, ok := ms.GetMount(mnt, cluster)
	if !ok || mount.RefCount != 2 || !reflect.DeepEqual(mount.Volumes, []string{"vol-a", "vol-b"}) {
		t.Fatalf("failed unstage changed memory: %+v ok=%v", mount, ok)
	}
	if unmounted != 0 {
		t.Fatalf("failed unstage tore down the mount: unmounts=%d", unmounted)
	}

	if _, err := n.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: "vol-a"}); err != nil {
		t.Fatalf("NodeUnstageVolume retry: %v", err)
	}
	mount, ok = ms.GetMount(mnt, cluster)
	if !ok || mount.RefCount != 1 || !reflect.DeepEqual(mount.Volumes, []string{"vol-b"}) {
		t.Fatalf("retried unstage state = %+v ok=%v", mount, ok)
	}
	if unmounted != 0 {
		t.Fatalf("retried unstage tore down a shared mount: unmounts=%d", unmounted)
	}
}

func TestNodeUnstageKeepsLastReferenceUntilMountStateRemovalSucceeds(t *testing.T) {
	ms := newTestMountState(t)
	const (
		mnt     = "/mnt/unstage-last"
		cluster = "cluster-unstage-last"
	)
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FSPath: "/data", FusePID: 11}); err != nil {
		t.Fatal(err)
	}
	if err := ms.AddVolume(mnt, cluster, "vol-a"); err != nil {
		t.Fatal(err)
	}
	fm := newSeamFuseManager(ms)
	fm.processes[getProcessKey(mnt, cluster)] = &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 11}
	unmounted := 0
	fm.lazyUnmount = func(string) error {
		unmounted++
		return nil
	}
	n := &nodeService{mountState: ms, fuseManager: fm}
	failNext := injectSecretUpdateFailureAfter(t, ms, 1)

	if _, err := n.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: "vol-a"}); err == nil {
		t.Fatal("NodeUnstageVolume succeeded although mount-state removal failed")
	}
	mount, ok := ms.GetMount(mnt, cluster)
	if !ok || mount.RefCount != 1 || !reflect.DeepEqual(mount.Volumes, []string{"vol-a"}) {
		t.Fatalf("failed unstage dropped its last ownership record: %+v ok=%v", mount, ok)
	}
	if !failNext.Load() {
		t.Fatal("injected mount-state removal failure was not reached")
	}
	reloaded := newTestMountStateFrom(t, ms.client)
	if mount, ok := reloaded.GetMount(mnt, cluster); !ok || mount.RefCount != 1 {
		t.Fatalf("failed unstage changed persisted ownership: %+v ok=%v", mount, ok)
	}
	if unmounted != 1 {
		t.Fatalf("unmounts = %d, want 1", unmounted)
	}

	if _, err := n.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: "vol-a"}); err != nil {
		t.Fatalf("NodeUnstageVolume retry: %v", err)
	}
	if _, ok := ms.GetMount(mnt, cluster); ok {
		t.Fatal("retried unstage left mount state behind")
	}
	if unmounted != 2 {
		t.Fatalf("unmounts after retry = %d, want 2", unmounted)
	}
}
