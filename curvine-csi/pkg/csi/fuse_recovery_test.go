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

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
)

func TestStopFuseProcessFencedSkipsCompletedAndReplacementMounts(t *testing.T) {
	ms := newTestMountState(t)
	const (
		mnt     = "/mnt/stop-fence"
		cluster = "cluster-stop-fence"
	)
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FusePID: 11}); err != nil {
		t.Fatalf("AddMount: %v", err)
	}
	if err := ms.AddVolume(mnt, cluster, "vol-a"); err != nil {
		t.Fatalf("AddVolume: %v", err)
	}
	cleanup, claim, err := ms.ReleaseVolumeForTeardown(mnt, cluster, "vol-a")
	if err != nil || !cleanup || claim == "" {
		t.Fatalf("ReleaseVolumeForTeardown = (cleanup=%v claim=%q err=%v)", cleanup, claim, err)
	}
	fm := newSeamFuseManager(ms)
	key := getProcessKey(mnt, cluster)
	fm.processes[key] = &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 11, StartTime: "11"}
	var unmountCalls atomic.Int32
	fm.lazyUnmount = func(string) error {
		unmountCalls.Add(1)
		return nil
	}

	// Completed teardown (missing record) is a no-op before destructive work.
	if err := ms.RemoveMountIfClaimed(mnt, cluster, claim); err != nil {
		t.Fatalf("RemoveMountIfClaimed: %v", err)
	}
	if err := fm.StopFuseProcessFenced(context.Background(), mnt, cluster, claim); err != nil {
		t.Fatalf("StopFuseProcessFenced completed: %v", err)
	}
	if unmountCalls.Load() != 0 {
		t.Fatalf("completed teardown called lazyUnmount %d time(s)", unmountCalls.Load())
	}
	if _, ok := fm.GetFuseProcess(mnt, cluster); !ok {
		t.Fatal("completed teardown no-op removed local process entry")
	}

	// A replacement mount created after completion must not be touched by a
	// delayed Stop carrying the old claim.
	msB, err := NewMountState(ms.client)
	if err != nil {
		t.Fatalf("NewMountState B: %v", err)
	}
	if err := msB.EnsureStageVolume(&MountInfo{
		MntPath: mnt, ClusterID: cluster, FSPath: "/data", MasterAddrs: "m1:8995",
	}, "vol-new"); err != nil {
		t.Fatalf("EnsureStageVolume replacement: %v", err)
	}
	if err := fm.StopFuseProcessFenced(context.Background(), mnt, cluster, claim); !errors.Is(err, errMountTeardownFenced) {
		t.Fatalf("delayed Stop error = %v, want errMountTeardownFenced", err)
	}
	if unmountCalls.Load() != 0 {
		t.Fatalf("delayed Stop called lazyUnmount %d time(s)", unmountCalls.Load())
	}
	if mount, ok := msB.GetMount(mnt, cluster); !ok || !containsVolume(mount.StageVolumes, "vol-new") {
		t.Fatalf("replacement mount changed by delayed Stop: %+v ok=%v", mount, ok)
	}
}

func TestStopFuseProcessFencedLifecycleLockWaitHonorsContext(t *testing.T) {
	lockRoot := t.TempDir()
	t.Setenv(EnvCSILockDir, lockRoot)
	ms := newTestMountState(t)
	const (
		mnt     = "/mnt/stop-fence-context"
		cluster = "cluster-stop-fence-context"
	)
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FusePID: 11}); err != nil {
		t.Fatalf("AddMount: %v", err)
	}
	if err := ms.AddVolume(mnt, cluster, "vol-a"); err != nil {
		t.Fatalf("AddVolume: %v", err)
	}
	cleanup, claim, err := ms.ReleaseVolumeForTeardown(mnt, cluster, "vol-a")
	if err != nil || !cleanup || claim == "" {
		t.Fatalf("ReleaseVolumeForTeardown = (cleanup=%v claim=%q err=%v)", cleanup, claim, err)
	}
	fm := newSeamFuseManager(ms)
	key := getProcessKey(mnt, cluster)
	fm.processes[key] = &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 11, StartTime: "11"}

	unlock, err := acquireCrossProcessLock(context.Background(), "mount", mountLifecycleKey(mnt, cluster))
	if err != nil {
		t.Fatalf("hold lifecycle lock: %v", err)
	}
	defer unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
	defer cancel()
	if err := fm.StopFuseProcessFenced(ctx, mnt, cluster, claim); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("StopFuseProcessFenced while lifecycle lock held error = %v, want context deadline", err)
	}
}

func TestStartFuseProcessProbeKeyedByProcessGeneration(t *testing.T) {
	ms := newTestMountState(t)
	mnt := t.TempDir()
	const cluster = "cluster-probe-generation"
	if err := ms.AddMount(&MountInfo{
		MntPath: mnt, ClusterID: cluster, FSPath: "/data", MasterAddrs: "m1:8995", FusePID: 111,
	}); err != nil {
		t.Fatal(err)
	}
	fm := newSeamFuseManager(ms)
	key := getProcessKey(mnt, cluster)
	stale := &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 111, StartTime: "111", generation: 1}
	replacement := &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 222, StartTime: "222", generation: 2}
	fm.processes[key] = stale

	var livePID atomic.Int32
	livePID.Store(111)
	fm.processAliveFn = func(pid int) bool { return pid == int(livePID.Load()) }
	fm.mountedInTable = func(string) (bool, error) { return true, nil }
	var killCalls, spawnCalls atomic.Int32
	fm.killPIDFn = func(int) error {
		killCalls.Add(1)
		return nil
	}
	fm.spawnFuseFn = func(_ context.Context, req fuseSpawnRequest) (*FuseProcess, error) {
		spawnCalls.Add(1)
		return &FuseProcess{
			MntPath: req.MntPath, ClusterID: req.ClusterID, PID: 333, StartTime: "333",
		}, nil
	}

	firstProbeStarted := make(chan struct{})
	releaseFirstProbe := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseFirstProbe) }) }
	defer release()
	var probeCalls atomic.Int32
	fm.probeMountRootFn = func(string) error {
		if probeCalls.Add(1) == 1 {
			close(firstProbeStarted)
			<-releaseFirstProbe
			return syscall.ENOTCONN
		}
		return nil
	}

	firstDone := make(chan error, 1)
	go func() {
		firstDone <- fm.StartFuseProcess(context.Background(), mnt, cluster, "m1:8995", "/data", nil)
	}()
	select {
	case <-firstProbeStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("StartFuseProcess did not reach the retired process probe")
	}

	// The retired daemon is replaced while its probe is still blocked on the old
	// FUSE connection. The replacement's readiness probe must not share the
	// stale in-flight call.
	livePID.Store(222)
	fm.mutex.Lock()
	fm.processes[key] = replacement
	fm.mutex.Unlock()

	secondDone := make(chan error, 1)
	go func() {
		secondDone <- fm.StartFuseProcess(context.Background(), mnt, cluster, "m1:8995", "/data", nil)
	}()
	select {
	case err := <-secondDone:
		if err != nil {
			t.Fatalf("StartFuseProcess(replacement): %v", err)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("replacement StartFuseProcess reused the retired process's in-flight probe")
	}
	if got := probeCalls.Load(); got != 2 {
		t.Fatalf("probe calls while retired probe blocked = %d, want 2", got)
	}
	if got := killCalls.Load(); got != 0 {
		t.Fatalf("kill calls = %d, want 0 for healthy replacement", got)
	}
	if got := spawnCalls.Load(); got != 0 {
		t.Fatalf("spawn calls = %d, want 0 for healthy replacement", got)
	}
	current, ok := fm.GetFuseProcess(mnt, cluster)
	if !ok || current.PID != 222 || current.generation != replacement.generation {
		t.Fatalf("current process = %+v ok=%v, want replacement PID 222", current, ok)
	}

	release()
	select {
	case err := <-firstDone:
		if err != nil {
			t.Fatalf("retired StartFuseProcess: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("retired StartFuseProcess did not finish after probe release")
	}
	if got := killCalls.Load(); got != 0 {
		t.Fatalf("kill calls after retired start = %d, want 0", got)
	}
	if got := spawnCalls.Load(); got != 0 {
		t.Fatalf("spawn calls after retired start = %d, want 0", got)
	}
}

func TestStartFuseProcessDelayedSyncDoesNotOverwriteAdoptedSuccessor(t *testing.T) {
	ms := newTestMountState(t)
	mnt := t.TempDir()
	const cluster = "cluster-delayed-sync"
	if err := ms.AddMount(&MountInfo{
		MntPath: mnt, ClusterID: cluster, FSPath: "/data", MasterAddrs: "m1:8995", FusePID: 0,
	}); err != nil {
		t.Fatal(err)
	}
	fm := newSeamFuseManager(ms)
	key := getProcessKey(mnt, cluster)
	oldProc := &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 111, StartTime: "111"}
	fm.processes[key] = oldProc
	var live atomic.Int32
	live.Store(111)
	fm.processAliveFn = func(pid int) bool { return pid == int(live.Load()) }
	fm.listFuseProcsFn = func(string) []fuseProcInfo {
		return []fuseProcInfo{{PID: 222, StartTime: "222"}}
	}
	fm.mountedInTable = func(string) (bool, error) { return true, nil }
	fm.probeMountRootFn = func(string) error { return nil }

	syncStarted := make(chan struct{})
	releaseSync := make(chan struct{})
	var syncOnce sync.Once
	fm.beforeSyncMountStateFn = func(*FuseProcess) {
		syncOnce.Do(func() { close(syncStarted) })
		<-releaseSync
	}

	startDone := make(chan error, 1)
	go func() {
		startDone <- fm.StartFuseProcess(context.Background(), mnt, cluster, "m1:8995", "/data", nil)
	}()
	select {
	case <-syncStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("StartFuseProcess did not reach the delayed foreground sync")
	}

	// The daemon hot-restarts and its successor is adopted while the foreground
	// sync is still delayed.
	live.Store(222)
	exitDone := make(chan struct{})
	go func() {
		fm.handleProcessExit(key, oldProc)
		close(exitDone)
	}()
	select {
	case <-exitDone:
	case <-time.After(2 * time.Second):
		t.Fatal("handleProcessExit did not adopt the hot-restart successor")
	}
	if mount, ok := ms.GetMount(mnt, cluster); !ok || mount.FusePID != 222 {
		close(releaseSync)
		t.Fatalf("persisted mount after adoption = %+v ok=%v, want FusePID 222", mount, ok)
	}

	close(releaseSync)
	select {
	case err := <-startDone:
		if err != nil {
			t.Fatalf("StartFuseProcess: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("StartFuseProcess did not finish after delayed sync was released")
	}

	mount, ok := ms.GetMount(mnt, cluster)
	if !ok || mount.FusePID != 222 {
		t.Fatalf("delayed foreground sync overwrote successor PID: %+v ok=%v", mount, ok)
	}
	if mount.FSPath != "/data" || mount.MasterAddrs != "m1:8995" {
		t.Fatalf("delayed foreground sync changed mount metadata: %+v", mount)
	}
	fm.mutex.Lock()
	delete(fm.processes, key)
	fm.mutex.Unlock()
}

func TestMountReadyRejectsStatePIDChangedAfterProcessCheck(t *testing.T) {
	ms := newTestMountState(t)
	mnt := t.TempDir()
	const cluster = "cluster-mount-ready-race"
	if err := ms.AddMount(&MountInfo{
		MntPath: mnt, ClusterID: cluster, FSPath: "/data", MasterAddrs: "m1:8995", FusePID: 111,
	}); err != nil {
		t.Fatal(err)
	}
	fm := newSeamFuseManager(ms)
	key := getProcessKey(mnt, cluster)
	fm.processes[key] = &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 333, StartTime: "333"}
	fm.processAliveFn = func(pid int) bool { return pid == 333 }
	fm.mountedInTable = func(string) (bool, error) { return true, nil }
	fm.probeMountRootFn = func(string) error { return nil }

	hookStarted := make(chan struct{})
	releaseHook := make(chan struct{})
	var hookOnce sync.Once
	fm.beforeMountReadyStateSync = func() {
		hookOnce.Do(func() { close(hookStarted) })
		<-releaseHook
	}

	type readyResult struct {
		ready bool
		err   error
	}
	readyDone := make(chan readyResult, 1)
	go func() {
		ready, err := fm.MountReady(mnt, cluster)
		readyDone <- readyResult{ready: ready, err: err}
	}()
	select {
	case <-hookStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("MountReady did not reach the state PID update")
	}

	// Teardown/restaging persists a replacement PID after MountReady checked
	// the old process but before its conditional state write runs.
	if err := ms.UpdateFusePID(mnt, cluster, 222); err != nil {
		close(releaseHook)
		t.Fatalf("UpdateFusePID(replacement): %v", err)
	}
	close(releaseHook)

	select {
	case res := <-readyDone:
		if res.err != nil {
			t.Fatalf("MountReady: %v", res.err)
		}
		if res.ready {
			t.Fatal("MountReady succeeded although the persisted PID changed after the process check")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("MountReady did not finish")
	}
	mount, ok := ms.GetMount(mnt, cluster)
	if !ok || mount.FusePID != 222 {
		t.Fatalf("stale MountReady overwrote replacement PID: %+v ok=%v", mount, ok)
	}
}

func TestStopFuseProcessFencedRejectsReplacementAfterPausedClaimCheck(t *testing.T) {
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
		mnt     = "/mnt/stop-replacement"
		cluster = "cluster-stop-replacement"
		volume  = "vol-stop-replacement"
	)
	base := time.Unix(1700000000, 0)
	msA.nowFn = func() time.Time { return base }
	msB.nowFn = func() time.Time { return base.Add(teardownClaimLease + time.Second) }
	if err := msA.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster}); err != nil {
		t.Fatalf("AddMount: %v", err)
	}
	if err := msA.AddVolume(mnt, cluster, volume); err != nil {
		t.Fatalf("AddVolume: %v", err)
	}
	cleanup, claimA, err := msA.ReleaseVolumeForTeardown(mnt, cluster, volume)
	if err != nil || !cleanup || claimA == "" {
		t.Fatalf("ReleaseVolumeForTeardown A = (cleanup=%v claim=%q err=%v)", cleanup, claimA, err)
	}

	fmA := newSeamFuseManager(msA)
	fmB := newSeamFuseManager(msB)
	var currentID atomic.Value
	currentID.Store("mount-old")
	entered := make(chan struct{})
	release := make(chan struct{})
	var enteredOnce, releaseOnce sync.Once
	var callsA atomic.Int32
	fmA.mountIdentityFn = func(string) (string, error) {
		if callsA.Add(1) == 2 {
			enteredOnce.Do(func() { close(entered) })
			<-release
		}
		return currentID.Load().(string), nil
	}
	var unmountA, unmountB atomic.Int32
	fmA.lazyUnmount = func(string) error {
		unmountA.Add(1)
		return nil
	}
	fmB.mountIdentityFn = func(string) (string, error) {
		return currentID.Load().(string), nil
	}
	fmB.lazyUnmount = func(string) error {
		unmountB.Add(1)
		currentID.Store("")
		return nil
	}

	done := make(chan error, 1)
	go func() {
		done <- fmA.StopFuseProcessFenced(context.Background(), mnt, cluster, claimA)
	}()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("StopFuseProcessFenced did not pause at mount identity validation")
	}

	if err := msB.RefreshMountsFromSecret(); err != nil {
		t.Fatalf("RefreshMountsFromSecret B: %v", err)
	}
	cleanupB, claimB, err := msB.ReleaseVolumeForTeardown(mnt, cluster, volume)
	if err != nil || !cleanupB || claimB == "" || claimB == claimA {
		t.Fatalf("takeover release on B = (cleanup=%v claim=%q prev=%q err=%v)", cleanupB, claimB, claimA, err)
	}
	if err := fmB.StopFuseProcessFenced(context.Background(), mnt, cluster, claimB); err != nil {
		t.Fatalf("takeover StopFuseProcessFenced B: %v", err)
	}
	if err := msB.EnsureStageVolume(&MountInfo{
		MntPath: mnt, ClusterID: cluster, FSPath: "/data", MasterAddrs: "m1:8995",
	}, "vol-new"); err != nil {
		t.Fatalf("stage replacement on B: %v", err)
	}
	currentID.Store("mount-new")
	releaseOnce.Do(func() { close(release) })

	select {
	case err := <-done:
		if !errors.Is(err, errMountTeardownFenced) {
			t.Fatalf("paused Stop error = %v, want errMountTeardownFenced", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("paused StopFuseProcessFenced did not finish")
	}
	if unmountA.Load() != 0 {
		t.Fatalf("stale instance called lazyUnmount %d time(s)", unmountA.Load())
	}
	if unmountB.Load() != 1 {
		t.Fatalf("takeover instance lazyUnmount calls = %d, want 1", unmountB.Load())
	}
	reloaded := newTestMountStateFrom(t, client)
	mount, ok := reloaded.GetMount(mnt, cluster)
	if !ok || !containsVolume(mount.StageVolumes, "vol-new") {
		t.Fatalf("replacement mount state = %+v ok=%v", mount, ok)
	}
}

func TestStopFuseProcessFencedSecretValidationDoesNotHoldGlobalMutex(t *testing.T) {
	client := newTestK8sClient()
	ms, err := NewMountState(client)
	if err != nil {
		t.Fatalf("NewMountState: %v", err)
	}
	const (
		mnt     = "/mnt/stop-secret-lock"
		cluster = "cluster-stop-secret-lock"
	)
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster}); err != nil {
		t.Fatalf("AddMount: %v", err)
	}
	if err := ms.AddVolume(mnt, cluster, "vol-a"); err != nil {
		t.Fatalf("AddVolume: %v", err)
	}
	cleanup, claim, err := ms.ReleaseVolumeForTeardown(mnt, cluster, "vol-a")
	if err != nil || !cleanup || claim == "" {
		t.Fatalf("ReleaseVolumeForTeardown = (cleanup=%v claim=%q err=%v)", cleanup, claim, err)
	}
	fm := newSeamFuseManager(ms)
	fakeClient, ok := client.clientset.(*fake.Clientset)
	if !ok {
		t.Fatal("test client is not a fake clientset")
	}
	blocked := make(chan struct{})
	release := make(chan struct{})
	var blockedOnce, releaseOnce sync.Once
	var getCalls atomic.Int32
	fakeClient.PrependReactor("get", "secrets", func(ktesting.Action) (bool, runtime.Object, error) {
		if getCalls.Add(1) == 2 {
			blockedOnce.Do(func() { close(blocked) })
			<-release
		}
		return false, nil, nil
	})

	done := make(chan error, 1)
	go func() {
		done <- fm.StopFuseProcessFenced(context.Background(), mnt, cluster, claim)
	}()
	select {
	case <-blocked:
	case <-time.After(2 * time.Second):
		t.Fatal("StopFuseProcessFenced did not reach blocked Secret validation")
	}
	unlocked := make(chan struct{})
	go func() {
		fm.GetFuseProcess("/mnt/unrelated", "cluster-unrelated")
		close(unlocked)
	}()
	select {
	case <-unlocked:
	case <-time.After(2 * time.Second):
		t.Fatal("global FuseManager mutex stayed held during blocked Secret validation")
	}
	releaseOnce.Do(func() { close(release) })
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("StopFuseProcessFenced: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("StopFuseProcessFenced did not finish after Secret validation resumed")
	}
}

func TestStopFuseProcessFencedRevalidatesProcessEntryAfterPause(t *testing.T) {
	client := newTestK8sClient()
	ms, err := NewMountState(client)
	if err != nil {
		t.Fatalf("NewMountState: %v", err)
	}
	const (
		mnt     = "/mnt/stop-process-entry"
		cluster = "cluster-stop-process-entry"
	)
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster}); err != nil {
		t.Fatalf("AddMount: %v", err)
	}
	if err := ms.AddVolume(mnt, cluster, "vol-a"); err != nil {
		t.Fatalf("AddVolume: %v", err)
	}
	cleanup, claim, err := ms.ReleaseVolumeForTeardown(mnt, cluster, "vol-a")
	if err != nil || !cleanup || claim == "" {
		t.Fatalf("ReleaseVolumeForTeardown = (cleanup=%v claim=%q err=%v)", cleanup, claim, err)
	}
	fm := newSeamFuseManager(ms)
	key := getProcessKey(mnt, cluster)
	oldProc := &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 11, StartTime: "11"}
	fm.processes[key] = oldProc
	var killed atomic.Int32
	fm.killPIDFn = func(int) error {
		killed.Add(1)
		return nil
	}
	entered := make(chan struct{})
	release := make(chan struct{})
	var enteredOnce, releaseOnce sync.Once
	var calls atomic.Int32
	fm.mountIdentityFn = func(string) (string, error) {
		if calls.Add(1) == 2 {
			enteredOnce.Do(func() { close(entered) })
			<-release
		}
		return "mount-old", nil
	}

	done := make(chan error, 1)
	go func() {
		done <- fm.StopFuseProcessFenced(context.Background(), mnt, cluster, claim)
	}()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("StopFuseProcessFenced did not pause before retirement")
	}
	replacement := &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 99, StartTime: "99"}
	fm.processes[key] = replacement
	releaseOnce.Do(func() { close(release) })
	select {
	case err := <-done:
		if !errors.Is(err, errMountTeardownFenced) {
			t.Fatalf("Stop error = %v, want errMountTeardownFenced", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("StopFuseProcessFenced did not finish")
	}
	if killed.Load() != 0 {
		t.Fatalf("replacement process was signalled %d time(s)", killed.Load())
	}
	if proc, ok := fm.GetFuseProcess(mnt, cluster); !ok || proc.PID != 99 {
		t.Fatalf("process entry = %+v ok=%v, want replacement PID 99", proc, ok)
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
			errs <- fm.probeMountRoot("/mnt/probe", 1)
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
	if err := fm.probeMountRoot("/mnt/probe", 1); err != nil {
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

func TestStartFuseProcessSpawnsOutsideManagerLock(t *testing.T) {
	fm := newSeamFuseManager(nil)
	spawnEntered := make(chan struct{})
	spawnRelease := make(chan struct{})
	fm.spawnFuseFn = func(context.Context, fuseSpawnRequest) (*FuseProcess, error) {
		close(spawnEntered)
		<-spawnRelease
		return &FuseProcess{PID: 4242, StartTime: "1"}, nil
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- fm.StartFuseProcess(context.Background(), "/mnt/curvine", "cluster-1", "master:1", "/", nil)
	}()

	<-spawnEntered
	// While the daemon is still mounting, the manager lock must be free so
	// staging of unrelated mounts is not serialized behind this one.
	if !fm.mutex.TryLock() {
		t.Fatal("StartFuseProcess holds fm.mutex while spawning")
	}
	fm.mutex.Unlock()

	close(spawnRelease)
	if err := <-errCh; err != nil {
		t.Fatalf("StartFuseProcess: %v", err)
	}
}

func TestReconcileAdoptsNewestSuccessor(t *testing.T) {
	fm := newSeamFuseManager(nil)
	fm.processAliveFn = func(int) bool { return false }
	fm.listFuseProcsFn = func(string) []fuseProcInfo {
		return []fuseProcInfo{{PID: 10, StartTime: "100"}, {PID: 20, StartTime: "200"}}
	}
	fm.reapUnmanagedFn = func(int) {}

	proc, live := fm.reconcileLocked("key", "/mnt/curvine", "cluster-1", nil)
	if !live {
		t.Fatal("expected a successor to be adopted")
	}
	if proc.PID != 20 {
		t.Fatalf("adopted PID %d, want newest 20", proc.PID)
	}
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

	if err := fm.StopFuseProcess(context.Background(), mnt, cluster); err == nil {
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
	if err := fm.StopFuseProcess(context.Background(), mnt, cluster); err != nil {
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

	if err := fm.StopFuseProcess(context.Background(), mnt, cluster); err == nil {
		t.Fatal("StopFuseProcess succeeded although mount-state removal failed")
	}
	if mount, ok := ms.GetMount(mnt, cluster); !ok || mount.RefCount != 1 {
		t.Fatalf("failed removal lost ownership record: %+v ok=%v", mount, ok)
	}
	reloaded := newTestMountStateFrom(t, ms.client)
	if mount, ok := reloaded.GetMount(mnt, cluster); !ok || mount.RefCount != 1 {
		t.Fatalf("failed removal changed persisted state: %+v ok=%v", mount, ok)
	}

	if err := fm.StopFuseProcess(context.Background(), mnt, cluster); err != nil {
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

	if err := fm.StopFuseProcess(context.Background(), mnt, cluster); err == nil {
		t.Fatal("StopFuseProcess succeeded although the stray daemon survived")
	}
	if _, ok := ms.GetMount(mnt, cluster); !ok {
		t.Fatal("failed stray cleanup removed the mount ownership record")
	}
	if unmounted != 1 {
		t.Fatalf("unmounts = %d, want 1", unmounted)
	}

	fm.listFuseProcsFn = func(string) []fuseProcInfo { return nil }
	if err := fm.StopFuseProcess(context.Background(), mnt, cluster); err != nil {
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

func TestKillPIDWithIdentityTreatsStartTimeMismatchAsGone(t *testing.T) {
	cmd := exec.Command("sleep", "30")
	if err := cmd.Start(); err != nil {
		t.Fatalf("start helper process: %v", err)
	}
	pid := cmd.Process.Pid
	defer func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	}()

	startTime, alive := procStartTimeIfLive(pid)
	if !alive || startTime == "" {
		t.Fatalf("helper process %d has no start time (alive=%v)", pid, alive)
	}

	fm := &FuseManager{}
	err := fm.killFuseProcInfo(fuseProcInfo{PID: pid, StartTime: startTime + "-mismatch"})
	if !errors.Is(err, syscall.ESRCH) {
		t.Fatalf("killFuseProcInfo error = %v, want ESRCH for changed start time", err)
	}
	if err := syscall.Kill(pid, 0); err != nil {
		t.Fatalf("helper process %d was signalled despite start-time mismatch: %v", pid, err)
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

func TestHandleProcessExitDoesNotOverwriteNewerPID(t *testing.T) {
	ms := newTestMountState(t)
	const (
		mnt     = "/mnt/adopt-delayed-write"
		cluster = "cluster-adopt-delayed-write"
	)
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FusePID: 111}); err != nil {
		t.Fatal(err)
	}
	fm := newSeamFuseManager(ms)
	key := getProcessKey(mnt, cluster)
	oldProc := &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 111, StartTime: "111"}
	fm.processes[key] = oldProc
	fm.processAliveFn = func(pid int) bool { return pid == 222 }
	fm.listFuseProcsFn = func(string) []fuseProcInfo {
		return []fuseProcInfo{{PID: 222, StartTime: "222"}}
	}

	adoptionReached := make(chan struct{})
	releaseAdoption := make(chan struct{})
	adoptionDone := make(chan struct{})
	fm.updateAdoptedPIDFn = func(mntPath, clusterID string, oldPID, newPID int, generation uint64) error {
		close(adoptionReached)
		<-releaseAdoption
		fm.updateAdoptedPIDFn = nil
		err := fm.updateAdoptedStatePID(mntPath, clusterID, oldPID, newPID, generation)
		close(adoptionDone)
		return err
	}

	go fm.handleProcessExit(key, oldProc)
	select {
	case <-adoptionReached:
	case <-time.After(2 * time.Second):
		t.Fatal("handleProcessExit did not reach the adopted PID update")
	}

	// A concurrent restage persists its replacement daemon before the delayed
	// adoption write runs.
	if err := ms.UpdateFusePID(mnt, cluster, 333); err != nil {
		t.Fatalf("UpdateFusePID(replacement): %v", err)
	}
	close(releaseAdoption)
	select {
	case <-adoptionDone:
	case <-time.After(2 * time.Second):
		t.Fatal("adopted PID update did not finish")
	}

	mount, ok := ms.GetMount(mnt, cluster)
	if !ok {
		t.Fatal("mount state missing after delayed adoption write")
	}
	if mount.FusePID != 333 {
		t.Fatalf("FusePID = %d, want 333 (stale adoption overwrote the replacement daemon)", mount.FusePID)
	}
	fm.mutex.Lock()
	delete(fm.processes, key)
	fm.mutex.Unlock()
}

func TestHandleProcessExitPersistsAdoptedPID(t *testing.T) {
	ms := newTestMountState(t)
	const (
		mnt     = "/mnt/adopt-normal"
		cluster = "cluster-adopt-normal"
	)
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FusePID: 111}); err != nil {
		t.Fatal(err)
	}
	fm := newSeamFuseManager(ms)
	key := getProcessKey(mnt, cluster)
	oldProc := &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 111, StartTime: "111"}
	fm.processes[key] = oldProc
	fm.processAliveFn = func(pid int) bool { return pid == 222 }
	fm.listFuseProcsFn = func(string) []fuseProcInfo {
		return []fuseProcInfo{{PID: 222, StartTime: "222"}}
	}

	fm.handleProcessExit(key, oldProc)

	mount, ok := ms.GetMount(mnt, cluster)
	if !ok {
		t.Fatal("mount state missing after adoption")
	}
	if mount.FusePID != 222 {
		t.Fatalf("FusePID = %d, want 222", mount.FusePID)
	}
	fm.mutex.Lock()
	delete(fm.processes, key)
	fm.mutex.Unlock()
}

func TestCmdlineServesMountMatchesConfiguredRenamedAndSymlinkedBinary(t *testing.T) {
	dir := t.TempDir()
	realTarget := filepath.Join(dir, "curvine-fuse-real")
	if err := os.WriteFile(realTarget, []byte("#!/bin/sh\nexit 0\n"), 0755); err != nil {
		t.Fatal(err)
	}
	configuredLink := filepath.Join(dir, "hot-fuse-launcher")
	if err := os.Symlink(realTarget, configuredLink); err != nil {
		t.Fatal(err)
	}
	aliasLink := filepath.Join(dir, "hot-restart-alias")
	if err := os.Symlink(realTarget, aliasLink); err != nil {
		t.Fatal(err)
	}
	t.Setenv("FUSE_BINARY_PATH", configuredLink)

	cases := []struct {
		name string
		args []string
		want bool
	}{
		{"configured symlink path", []string{configuredLink, "--mnt-path", "/mnt/x"}, true},
		{"resolved target path", []string{realTarget, "--mnt-path", "/mnt/x"}, true},
		{"renamed symlink alias", []string{aliasLink, "--mnt-path=/mnt/x"}, true},
		{"configured basename only", []string{"hot-fuse-launcher", "--mnt-path", "/mnt/x"}, true},
		{"unconfigured fuse name", []string{"/usr/local/bin/curvine-fuse", "--mnt-path", "/mnt/x"}, false},
		{"unconfigured binary", []string{"/bin/sleep", "--mnt-path", "/mnt/x"}, false},
		{"different mount", []string{configuredLink, "--mnt-path", "/mnt/y"}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := cmdlineServesMount(tc.args, "/mnt/x"); got != tc.want {
				t.Fatalf("cmdlineServesMount(%v) = %v, want %v", tc.args, got, tc.want)
			}
		})
	}
}

func TestStartFuseProcessKeepsSpawnedProcessOverConcurrentAdoption(t *testing.T) {
	ms := newTestMountState(t)
	mnt := t.TempDir()
	const cluster = "cluster-spawn-adopted-race"
	if err := ms.AddMount(&MountInfo{
		MntPath: mnt, ClusterID: cluster, FSPath: "/data", MasterAddrs: "m1:8995", FusePID: 0,
	}); err != nil {
		t.Fatal(err)
	}
	fm := newSeamFuseManager(ms)

	child := exec.Command("sleep", "60")
	if err := child.Start(); err != nil {
		t.Fatalf("start helper child: %v", err)
	}
	defer func() {
		if child.Process != nil {
			_ = child.Process.Kill()
		}
	}()
	startTime, err := procStartTime(child.Process.Pid)
	if err != nil {
		t.Fatalf("procStartTime: %v", err)
	}

	var spawned, mounted, childStopped atomic.Bool
	fm.processAliveFn = func(pid int) bool {
		return pid == child.Process.Pid && !childStopped.Load()
	}
	fm.listFuseProcsFn = func(string) []fuseProcInfo {
		if !spawned.Load() || childStopped.Load() {
			return nil
		}
		return []fuseProcInfo{{PID: child.Process.Pid, StartTime: startTime}}
	}
	fm.mountedInTable = func(string) (bool, error) {
		return mounted.Load(), nil
	}

	var adoptedGeneration uint64
	fm.spawnFuseFn = func(_ context.Context, req fuseSpawnRequest) (*FuseProcess, error) {
		spawned.Store(true)
		mounted.Store(true)
		// A pre-bind MountReady runs while spawn is still verifying the mount
		// and adopts the just-started child as an unowned entry.
		ready, err := fm.MountReady(req.MntPath, req.ClusterID)
		if err != nil {
			t.Fatalf("concurrent MountReady: %v", err)
		}
		if !ready {
			t.Fatal("concurrent MountReady did not adopt the spawned child")
		}
		adopted, ok := fm.GetFuseProcess(req.MntPath, req.ClusterID)
		if !ok || !adopted.adopted || adopted.Cmd != nil ||
			adopted.PID != child.Process.Pid || adopted.StartTime != startTime {
			t.Fatalf("adopted entry = %+v ok=%v, want unowned child PID %d", adopted, ok, child.Process.Pid)
		}
		adoptedGeneration = adopted.generation
		return &FuseProcess{
			MntPath:     req.MntPath,
			ClusterID:   req.ClusterID,
			MasterAddrs: req.MasterAddrs,
			FSPath:      req.FSPath,
			PID:         child.Process.Pid,
			StartTime:   startTime,
			Cmd:         child,
		}, nil
	}

	if err := fm.StartFuseProcess(context.Background(), mnt, cluster, "m1:8995", "/data", nil); err != nil {
		t.Fatalf("StartFuseProcess: %v", err)
	}
	current, ok := fm.GetFuseProcess(mnt, cluster)
	if !ok {
		t.Fatal("process entry missing after StartFuseProcess")
	}
	if current.adopted || current.Cmd == nil || current.Cmd.Process == nil ||
		current.Cmd.Process.Pid != child.Process.Pid {
		t.Fatalf("process entry = %+v, want spawned owned entry for PID %d", current, child.Process.Pid)
	}
	if current.generation != adoptedGeneration {
		t.Fatalf("generation = %d, want adopted generation %d", current.generation, adoptedGeneration)
	}
	if err := child.Process.Signal(syscall.Signal(0)); err != nil {
		t.Fatalf("spawned child was stopped by StartFuseProcess: %v", err)
	}

	// The spawned entry's monitor must own Wait for the child and reconcile its
	// exit from the process map.
	childStopped.Store(true)
	if err := child.Process.Kill(); err != nil {
		t.Fatalf("kill helper child: %v", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		if _, ok := fm.GetFuseProcess(mnt, cluster); !ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("monitor did not observe the spawned child exit")
		}
		time.Sleep(10 * time.Millisecond)
	}
	mount, ok := ms.GetMount(mnt, cluster)
	if !ok || mount.FusePID != 0 {
		t.Fatalf("mount after child exit = %+v ok=%v, want FusePID 0", mount, ok)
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
