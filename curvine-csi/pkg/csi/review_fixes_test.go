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
	"os/exec"
	"reflect"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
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
	if err := client.CreateOrUpdateSecret(ctx, map[string]string{SecretDataKeyMounts: "initial"}); err != nil {
		t.Fatalf("CreateOrUpdateSecret: %v", err)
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

func TestProbeMountRootSingleFlightAndTimeout(t *testing.T) {
	release := make(chan struct{})
	var calls int32
	fm := &FuseManager{
		probeTimeout: 25 * time.Millisecond,
		probeMountRootFn: func(string) error {
			atomic.AddInt32(&calls, 1)
			<-release
			return nil
		},
	}

	const callers = 4
	errs := make(chan error, callers)
	var wg sync.WaitGroup
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- fm.probeMountRoot("/mnt/probe")
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if !errors.Is(err, errFuseProbeTimeout) {
			t.Fatalf("probe error = %v, want timeout", err)
		}
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("probe calls = %d, want 1 shared call", got)
	}

	close(release)
	deadline := time.Now().Add(time.Second)
	for {
		fm.probeMu.Lock()
		pending := len(fm.probes)
		fm.probeMu.Unlock()
		if pending == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("completed probe entry was not cleared")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if err := fm.probeMountRoot("/mnt/probe"); err != nil {
		t.Fatalf("probe after release: %v", err)
	}
	if got := atomic.LoadInt32(&calls); got != 2 {
		t.Fatalf("probe calls after release = %d, want 2", got)
	}
}

func TestKillPIDWithIdentityRejectsStartTimeMismatch(t *testing.T) {
	cmd := exec.Command("sleep", "30")
	if err := cmd.Start(); err != nil {
		t.Skipf("cannot start child: %v", err)
	}
	defer func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	}()
	pid := cmd.Process.Pid
	state, startTime, err := procStat(pid)
	if err != nil || state == "" || startTime == "" {
		t.Fatalf("procStat(%d) = state=%q start=%q err=%v", pid, state, startTime, err)
	}

	if err := killPIDWithIdentity(pid, "not-"+startTime); err == nil {
		t.Fatal("killPIDWithIdentity accepted a mismatched start time")
	}
	if err := killPIDWithIdentity(pid, ""); err == nil {
		t.Fatal("killPIDWithIdentity accepted an empty start time")
	}
	if err := syscall.Kill(pid, 0); err != nil {
		t.Fatalf("mismatched identity still signaled the process: %v", err)
	}

	if err := killPIDWithIdentity(pid, startTime); err != nil {
		if errors.Is(err, syscall.ENOSYS) || errors.Is(err, syscall.EPERM) {
			t.Skipf("pidfd unavailable: %v", err)
		}
		t.Fatalf("killPIDWithIdentity with matching start time: %v", err)
	}
	if err := cmd.Wait(); err == nil {
		t.Fatal("child exited cleanly after SIGKILL")
	}
	if err := syscall.Kill(pid, 0); !errors.Is(err, syscall.ESRCH) {
		t.Fatalf("killed process still exists: kill(0) err=%v", err)
	}
}

func TestStartFuseProcessRestageReapsAdoptedProcess(t *testing.T) {
	ms := newTestMountState(t)
	mnt := t.TempDir()
	const cluster = "cluster-reap"
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FSPath: "/data", MasterAddrs: "m1:8995", FusePID: 111}); err != nil {
		t.Fatal(err)
	}
	fm := newSeamFuseManager(ms)
	key := getProcessKey(mnt, cluster)
	old := &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 111, StartTime: "111", adopted: true}
	fm.processes[key] = old
	fm.processAliveFn = func(pid int) bool { return pid == 111 }
	tableCalls := 0
	fm.mountedInTable = func(string) (bool, error) {
		tableCalls++
		return tableCalls <= 2, nil
	}
	fm.probeMountRootFn = func(string) error { return syscall.ENOTCONN }
	var reaped []*FuseProcess
	fm.reapAdoptedFn = func(proc *FuseProcess) { reaped = append(reaped, proc) }
	fm.spawnFuseFn = func(_ context.Context, req fuseSpawnRequest) (*FuseProcess, error) {
		return &FuseProcess{MntPath: req.MntPath, ClusterID: req.ClusterID, PID: 222, StartTime: "222"}, nil
	}

	if err := fm.StartFuseProcess(context.Background(), mnt, cluster, "m1:8995", "/data", nil); err != nil {
		t.Fatalf("StartFuseProcess: %v", err)
	}
	if len(reaped) != 1 || reaped[0] != old {
		t.Fatalf("reaped adopted processes = %+v, want retired process %+v", reaped, old)
	}
	if proc, ok := fm.GetFuseProcess(mnt, cluster); !ok || proc.PID != 222 {
		t.Fatalf("process after restage = %+v ok=%v, want PID 222", proc, ok)
	}
}

func TestReconcileLockedReapsReplacedAdoptedProcess(t *testing.T) {
	fm := newSeamFuseManager(nil)
	const (
		mnt     = "/mnt/reconcile"
		cluster = "cluster-reconcile"
	)
	key := getProcessKey(mnt, cluster)
	old := &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 111, StartTime: "111", adopted: true}
	fm.processes[key] = old
	fm.processAliveFn = func(int) bool { return false }
	fm.listFuseProcsFn = func(string) []fuseProcInfo {
		return []fuseProcInfo{{PID: 222, StartTime: "222"}}
	}
	var reaped []*FuseProcess
	fm.reapAdoptedFn = func(proc *FuseProcess) { reaped = append(reaped, proc) }

	fm.mutex.Lock()
	adopted, live := fm.reconcileLocked(key, mnt, cluster, nil)
	fm.mutex.Unlock()
	if !live || adopted == nil || adopted.PID != 222 {
		t.Fatalf("reconcile = %+v live=%v, want successor 222", adopted, live)
	}
	if len(reaped) != 1 || reaped[0] != old {
		t.Fatalf("reaped adopted processes = %+v, want %+v", reaped, old)
	}
}

func TestHandleProcessExitDoesNotClearReplacementPID(t *testing.T) {
	ms := newTestMountState(t)
	const (
		mnt     = "/mnt/replaced"
		cluster = "cluster-replaced"
	)
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FusePID: 222}); err != nil {
		t.Fatal(err)
	}
	fm := newSeamFuseManager(ms)
	key := getProcessKey(mnt, cluster)
	proc := &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 111}
	fm.processes[key] = proc

	fm.handleProcessExit(key, proc)

	mount, ok := ms.GetMount(mnt, cluster)
	if !ok || mount.FusePID != 222 {
		t.Fatalf("stale exit cleared replacement PID: %+v ok=%v, want FusePID 222", mount, ok)
	}
}

func TestNodeUnstageWaitsForMountLifecycleLock(t *testing.T) {
	ms := newTestMountState(t)
	const (
		mnt     = "/mnt/shared"
		cluster = "cluster-lock"
		volume  = "opaque-lock-vol"
	)
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FSPath: "/data", FusePID: 11}); err != nil {
		t.Fatal(err)
	}
	if err := ms.AddStageVolume(mnt, cluster, volume); err != nil {
		t.Fatal(err)
	}
	fm := newSeamFuseManager(ms)
	fm.processes[getProcessKey(mnt, cluster)] = &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 11}
	var unmounts int32
	fm.lazyUnmount = func(string) error {
		atomic.AddInt32(&unmounts, 1)
		return nil
	}
	n := &nodeService{mountState: ms, fuseManager: fm}

	unlock := n.lockMount(mnt, cluster)
	done := make(chan error, 1)
	go func() {
		_, err := n.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: volume})
		done <- err
	}()

	time.Sleep(30 * time.Millisecond)
	if got := atomic.LoadInt32(&unmounts); got != 0 {
		t.Fatalf("unstage bypassed lifecycle lock: unmounts=%d", got)
	}
	if mount, ok := ms.GetMount(mnt, cluster); !ok || len(mount.StageVolumes) != 1 {
		t.Fatalf("unstage mutated state while lock held: %+v ok=%v", mount, ok)
	}

	unlock()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("NodeUnstageVolume: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("NodeUnstageVolume did not proceed after lock release")
	}
	if got := atomic.LoadInt32(&unmounts); got != 1 {
		t.Fatalf("unmounts = %d, want 1", got)
	}
	if _, ok := ms.GetMount(mnt, cluster); ok {
		t.Fatal("mount state remained after last unstage")
	}
}
