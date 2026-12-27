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
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
)

func mountInfoForPaths(paths ...string) []byte {
	var b strings.Builder
	b.WriteString("1 0 0:1 / / rw - rootfs rootfs rw\n")
	for i, path := range paths {
		b.WriteString(strconv.Itoa(100 + i))
		b.WriteString(" 1 0:42 / ")
		b.WriteString(path)
		b.WriteString(" rw - fuse.curvinefs curvinefs rw\n")
	}
	return []byte(b.String())
}

func stagingMountForTest(t *testing.T, mountKey string) (base, mnt string) {
	t.Helper()
	base = t.TempDir()
	mnt = filepath.Join(base, mountKey, "fuse-mount")
	return base, mnt
}

func newSeamReconciler(t *testing.T, ms *MountState, fm *FuseManager, n *nodeService) (*mountReconciler, *[]reconcileEvent) {
	t.Helper()
	if n == nil {
		n = &nodeService{mountState: ms, fuseManager: fm}
	}
	var mu sync.Mutex
	var events []reconcileEvent
	r := newMountReconciler(ms, fm, n.tryLockMountLifecycle)
	r.emit = func(ev reconcileEvent) {
		mu.Lock()
		events = append(events, ev)
		mu.Unlock()
	}
	return r, &events
}

func findReconcileEvent(t *testing.T, events []reconcileEvent, action, result string) reconcileEvent {
	t.Helper()
	for _, ev := range events {
		if ev.Action == action && ev.Result == result {
			return ev
		}
	}
	t.Fatalf("event action=%q result=%q not found in %+v", action, result, events)
	return reconcileEvent{}
}

func TestResolveReconcileOptions(t *testing.T) {
	t.Setenv(EnvReconcileInterval, "")
	if got := ResolveReconcileInterval(); got != defaultReconcileInterval {
		t.Fatalf("default interval = %v, want %v", got, defaultReconcileInterval)
	}
	t.Setenv(EnvReconcileInterval, "5s")
	if got := ResolveReconcileInterval(); got != 5*time.Second {
		t.Fatalf("interval = %v, want 5s", got)
	}
	for _, raw := range []string{"0s", "500ms", "not-a-duration"} {
		t.Setenv(EnvReconcileInterval, raw)
		if got := ResolveReconcileInterval(); got != defaultReconcileInterval {
			t.Fatalf("invalid interval %q = %v, want default %v", raw, got, defaultReconcileInterval)
		}
	}

	t.Setenv(EnvReconcileGraceRuns, "")
	if got := ResolveReconcileGraceRuns(); got != defaultReconcileGraceRuns {
		t.Fatalf("default grace = %d, want %d", got, defaultReconcileGraceRuns)
	}
	t.Setenv(EnvReconcileGraceRuns, "3")
	if got := ResolveReconcileGraceRuns(); got != 3 {
		t.Fatalf("grace = %d, want 3", got)
	}
	for _, raw := range []string{"0", "-1", "abc"} {
		t.Setenv(EnvReconcileGraceRuns, raw)
		if got := ResolveReconcileGraceRuns(); got != defaultReconcileGraceRuns {
			t.Fatalf("invalid grace %q = %d, want default %d", raw, got, defaultReconcileGraceRuns)
		}
	}
}

func TestReconcilerCleansStableZeroReferenceMountAndLogs(t *testing.T) {
	base, mnt := stagingMountForTest(t, "orphan-mount-key")
	const cluster = "cluster-orphan"
	ms := newTestMountState(t)
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FSPath: "/data", FusePID: 42}); err != nil {
		t.Fatal(err)
	}
	fm := newSeamFuseManager(ms)
	fm.mountIdentityFn = func(string) (string, error) { return "mount-42", nil }
	fm.processes[getProcessKey(mnt, cluster)] = &FuseProcess{
		MntPath: mnt, ClusterID: cluster, PID: 42, StartTime: "42",
	}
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
	r, events := newSeamReconciler(t, ms, fm, nil)
	r.stagingBase = func() string { return base }
	r.readMountInfo = func() ([]byte, error) { return mountInfoForPaths(mnt), nil }
	r.listFuseProcs = func() ([]fuseProcInfo, error) {
		return []fuseProcInfo{{PID: 4200, StartTime: "42", MntPath: mnt, ClusterID: cluster}}, nil
	}

	if err := r.ReconcileOnce(context.Background()); err != nil {
		t.Fatalf("first reconcile: %v", err)
	}
	if _, ok := ms.GetMount(mnt, cluster); !ok {
		t.Fatal("first observation cleaned the mount without the stability window")
	}
	if len(unmounted) != 0 || len(killed) != 0 {
		t.Fatalf("first observation had side effects: unmounted=%v killed=%v", unmounted, killed)
	}
	findReconcileEvent(t, *events, "stop_zero_reference_mount", "pending")

	if err := r.ReconcileOnce(context.Background()); err != nil {
		t.Fatalf("second reconcile: %v", err)
	}
	if _, ok := ms.GetMount(mnt, cluster); ok {
		t.Fatal("stable zero-reference mount state was not removed")
	}
	if _, ok := fm.GetFuseProcess(mnt, cluster); ok {
		t.Fatal("stable zero-reference process entry was not removed")
	}
	if len(unmounted) != 1 || unmounted[0] != mnt {
		t.Fatalf("unmounted = %v, want [%s]", unmounted, mnt)
	}
	if len(killed) != 1 || killed[0] != 42 {
		t.Fatalf("killed = %v, want [42]", killed)
	}
	ev := findReconcileEvent(t, *events, "stop_zero_reference_mount", "ok")
	if !strings.HasPrefix(ev.RequestID, "req-") {
		t.Fatalf("event requestID = %q, want req- prefix", ev.RequestID)
	}
	if ev.MountKey != getMountKey(mnt, cluster) {
		t.Fatalf("event mountKey = %q, want %q", ev.MountKey, getMountKey(mnt, cluster))
	}
	if ev.OldPID != 42 || ev.NewPID != 0 {
		t.Fatalf("event PIDs old=%d new=%d, want 42 -> 0", ev.OldPID, ev.NewPID)
	}
}

func TestReconcilerRecoversFailedTeardown(t *testing.T) {
	base, mnt := stagingMountForTest(t, "failed-teardown")
	const cluster = "cluster-failed-teardown"
	ms := newTestMountState(t)
	now := time.Unix(1700000000, 0)
	ms.nowFn = func() time.Time { return now }
	if err := ms.AddMount(&MountInfo{
		MntPath: mnt, ClusterID: cluster, FSPath: "/data", MasterAddrs: "m1:8995", FusePID: 42,
	}); err != nil {
		t.Fatal(err)
	}
	if err := ms.AddVolume(mnt, cluster, "vol-1"); err != nil {
		t.Fatal(err)
	}
	cleanup, claim, err := ms.ReleaseVolumeForTeardown(mnt, cluster, "vol-1")
	if err != nil || !cleanup || claim == "" {
		t.Fatalf("ReleaseVolumeForTeardown = (cleanup=%v claim=%q err=%v)", cleanup, claim, err)
	}
	released, ok := ms.GetMount(mnt, cluster)
	if !ok || released.RefCount != 1 || len(released.Volumes) != 1 || released.Volumes[0] != "vol-1" ||
		released.TeardownClaim != claim || !teardownClaimActive(released, now) {
		t.Fatalf("released mount = %+v ok=%v, want persisted reference with active claim", released, ok)
	}

	fm := newSeamFuseManager(ms)
	fm.mountIdentityFn = func(string) (string, error) { return "mount-42", nil }
	fm.processes[getProcessKey(mnt, cluster)] = &FuseProcess{
		MntPath: mnt, ClusterID: cluster, PID: 42, StartTime: "42",
	}
	unmountAttempts := 0
	claimDuringRetry := ""
	fm.lazyUnmount = func(string) error {
		unmountAttempts++
		if unmountAttempts == 1 {
			return errors.New("temporary unmount failure")
		}
		if current, ok := ms.GetMount(mnt, cluster); ok {
			claimDuringRetry = current.TeardownClaim
		}
		return nil
	}
	killed := 0
	fm.killPIDFn = func(int) error {
		killed++
		return nil
	}
	if err := fm.StopFuseProcessFenced(context.Background(), mnt, cluster, claim); err == nil {
		t.Fatal("StopFuseProcessFenced succeeded despite failing unmount")
	}
	if unmountAttempts != 1 {
		t.Fatalf("unmount attempts after failed teardown = %d, want 1", unmountAttempts)
	}
	if _, ok := ms.GetMount(mnt, cluster); !ok {
		t.Fatal("failed teardown removed persisted mount state")
	}

	r, events := newSeamReconciler(t, ms, fm, nil)
	r.stagingBase = func() string { return base }
	r.readMountInfo = func() ([]byte, error) { return mountInfoForPaths(mnt), nil }
	r.listFuseProcs = func() ([]fuseProcInfo, error) { return nil, nil }
	if err := r.ReconcileOnce(context.Background()); err != nil {
		t.Fatalf("first reconcile: %v", err)
	}
	if unmountAttempts != 1 {
		t.Fatal("failed teardown was cleaned without the stability window")
	}
	findReconcileEvent(t, *events, "stop_zero_reference_mount", "pending")
	if err := r.ReconcileOnce(context.Background()); err != nil {
		t.Fatalf("second reconcile: %v", err)
	}
	if unmountAttempts != 2 {
		t.Fatalf("unmount attempts after recovery = %d, want 2", unmountAttempts)
	}
	if killed != 1 {
		t.Fatalf("kill attempts = %d, want 1 from the failed teardown", killed)
	}
	if claimDuringRetry == "" || claimDuringRetry == claim {
		t.Fatalf("recovery claim = %q, want a fresh claim distinct from %q", claimDuringRetry, claim)
	}
	if _, ok := ms.GetMount(mnt, cluster); ok {
		t.Fatal("failed teardown mount state was not removed by the reconciler")
	}
	findReconcileEvent(t, *events, "stop_zero_reference_mount", "ok")
}

func TestReconcilerSkipsUnexpiredClaimOwnedByAnotherInstance(t *testing.T) {
	base, mnt := stagingMountForTest(t, "foreign-active-claim")
	const cluster = "cluster-foreign-active-claim"
	client := newTestK8sClient()
	msA, err := NewMountState(client)
	if err != nil {
		t.Fatalf("NewMountState A: %v", err)
	}
	now := time.Unix(1700000000, 0)
	msA.nowFn = func() time.Time { return now }
	if err := msA.AddMount(&MountInfo{
		MntPath: mnt, ClusterID: cluster, FSPath: "/data", MasterAddrs: "m1:8995", FusePID: 43,
	}); err != nil {
		t.Fatal(err)
	}
	if err := msA.AddVolume(mnt, cluster, "vol-1"); err != nil {
		t.Fatal(err)
	}
	cleanup, claimA, err := msA.ReleaseVolumeForTeardown(mnt, cluster, "vol-1")
	if err != nil || !cleanup || claimA == "" {
		t.Fatalf("ReleaseVolumeForTeardown on A = (cleanup=%v claim=%q err=%v)", cleanup, claimA, err)
	}

	msB, err := NewMountState(client)
	if err != nil {
		t.Fatalf("NewMountState B: %v", err)
	}
	if msA.claimOwnerID() == msB.claimOwnerID() {
		t.Fatal("test instances share a claim owner ID")
	}
	clockB := now.Add(time.Second)
	msB.nowFn = func() time.Time { return clockB }
	fm := newSeamFuseManager(msB)
	fm.mountIdentityFn = func(string) (string, error) { return "mount-43", nil }
	fm.processes[getProcessKey(mnt, cluster)] = &FuseProcess{
		MntPath: mnt, ClusterID: cluster, PID: 43, StartTime: "43",
	}
	unmounted := 0
	fm.lazyUnmount = func(string) error {
		unmounted++
		return nil
	}
	killed := 0
	fm.killPIDFn = func(int) error {
		killed++
		return nil
	}
	r, events := newSeamReconciler(t, msB, fm, nil)
	r.stagingBase = func() string { return base }
	r.readMountInfo = func() ([]byte, error) { return mountInfoForPaths(mnt), nil }
	r.listFuseProcs = func() ([]fuseProcInfo, error) {
		return []fuseProcInfo{{PID: 43, StartTime: "43", MntPath: mnt, ClusterID: cluster}}, nil
	}

	for i := 0; i < 4; i++ {
		if err := r.ReconcileOnce(context.Background()); err != nil {
			t.Fatalf("reconcile with foreign active claim: %v", err)
		}
	}
	if unmounted != 0 || killed != 0 {
		t.Fatalf("foreign active claim had side effects: unmounted=%d killed=%d", unmounted, killed)
	}
	if len(*events) != 0 {
		t.Fatalf("reconciler emitted events for foreign active claim: %+v", *events)
	}
	mount, ok := msB.GetMount(mnt, cluster)
	if !ok || mount.TeardownClaim != claimA || mount.TeardownClaimOwner != msA.claimOwnerID() {
		t.Fatalf("foreign active claim changed: %+v ok=%v", mount, ok)
	}
	if _, pending, err := msB.ClaimPendingTeardown(mnt, cluster); !errors.Is(err, errMountTeardownActive) || pending {
		t.Fatalf("ClaimPendingTeardown on foreign active claim = (pending=%v err=%v), want errMountTeardownActive", pending, err)
	}

	clockB = now.Add(teardownClaimLease + time.Second)
	if err := r.ReconcileOnce(context.Background()); err != nil {
		t.Fatalf("first reconcile after foreign claim expiry: %v", err)
	}
	if unmounted != 0 {
		t.Fatal("foreign expired claim was cleaned without the stability window")
	}
	findReconcileEvent(t, *events, "stop_zero_reference_mount", "pending")
	if err := r.ReconcileOnce(context.Background()); err != nil {
		t.Fatalf("second reconcile after foreign claim expiry: %v", err)
	}
	if unmounted != 1 || killed != 1 {
		t.Fatalf("expired foreign claim cleanup = (unmounted=%d killed=%d), want 1/1", unmounted, killed)
	}
	if _, ok := msB.GetMount(mnt, cluster); ok {
		t.Fatal("expired foreign claim mount state was not removed")
	}
	findReconcileEvent(t, *events, "stop_zero_reference_mount", "ok")
}

func TestReconcilerSkipsWhileMountOperationIsActive(t *testing.T) {
	base, mnt := stagingMountForTest(t, "active-mount")
	const cluster = "cluster-active"
	ms := newTestMountState(t)
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FusePID: 51}); err != nil {
		t.Fatal(err)
	}
	fm := newSeamFuseManager(ms)
	fm.mountIdentityFn = func(string) (string, error) { return "mount-51", nil }
	fm.processes[getProcessKey(mnt, cluster)] = &FuseProcess{
		MntPath: mnt, ClusterID: cluster, PID: 51, StartTime: "51",
	}
	unmounted := 0
	fm.lazyUnmount = func(string) error { unmounted++; return nil }
	fm.killPIDFn = func(int) error { return nil }
	n := &nodeService{mountState: ms, fuseManager: fm}
	r, events := newSeamReconciler(t, ms, fm, n)
	r.stagingBase = func() string { return base }
	r.readMountInfo = func() ([]byte, error) { return mountInfoForPaths(mnt), nil }
	r.listFuseProcs = func() ([]fuseProcInfo, error) {
		return []fuseProcInfo{{PID: 5100, StartTime: "51", MntPath: mnt, ClusterID: cluster}}, nil
	}

	unlock, err := n.lockMountLifecycle(context.Background(), mnt, cluster)
	if err != nil {
		t.Fatalf("acquire active operation: %v", err)
	}
	for i := 0; i < 3; i++ {
		if err := r.ReconcileOnce(context.Background()); err != nil {
			t.Fatalf("reconcile while active: %v", err)
		}
	}
	if _, ok := ms.GetMount(mnt, cluster); !ok {
		t.Fatal("reconciler removed state while mount lifecycle was active")
	}
	if unmounted != 0 {
		t.Fatalf("reconciler unmounted %d times during active operation", unmounted)
	}
	findReconcileEvent(t, *events, "stop_zero_reference_mount", "skip_busy")
	unlock()

	if err := r.ReconcileOnce(context.Background()); err != nil {
		t.Fatalf("first reconcile after unlock: %v", err)
	}
	if _, ok := ms.GetMount(mnt, cluster); !ok {
		t.Fatal("cleanup skipped the stability window after active operation ended")
	}
	if err := r.ReconcileOnce(context.Background()); err != nil {
		t.Fatalf("second reconcile after unlock: %v", err)
	}
	if _, ok := ms.GetMount(mnt, cluster); ok {
		t.Fatal("mount state was not cleaned after active operation ended")
	}
}

func TestReconcilerSkipsWhenCrossProcessLifecycleLockHeld(t *testing.T) {
	base, mnt := stagingMountForTest(t, "cross-held")
	const cluster = "cluster-cross-held"
	ms := newTestMountState(t)
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FusePID: 52}); err != nil {
		t.Fatal(err)
	}
	fm := newSeamFuseManager(ms)
	unmounted := 0
	fm.lazyUnmount = func(string) error { unmounted++; return nil }
	n := &nodeService{mountState: ms, fuseManager: fm}
	r, events := newSeamReconciler(t, ms, fm, n)
	r.stagingBase = func() string { return base }
	r.readMountInfo = func() ([]byte, error) { return mountInfoForPaths(mnt), nil }
	r.listFuseProcs = func() ([]fuseProcInfo, error) { return nil, nil }

	unlockCross, err := acquireCrossProcessLock(context.Background(), "lifecycle", mountLifecycleKey(mnt, cluster))
	if err != nil {
		t.Fatalf("acquire cross-process lock: %v", err)
	}
	for i := 0; i < 3; i++ {
		if err := r.ReconcileOnce(context.Background()); err != nil {
			t.Fatalf("reconcile with cross-process lock held: %v", err)
		}
	}
	findReconcileEvent(t, *events, "stop_zero_reference_mount", "skip_busy")
	if unmounted != 0 {
		t.Fatalf("reconciler unmounted %d times while cross-process lock held", unmounted)
	}

	unlockCross()
	for i := 0; i < 2; i++ {
		if err := r.ReconcileOnce(context.Background()); err != nil {
			t.Fatalf("reconcile after cross-process unlock: %v", err)
		}
	}
	if _, ok := ms.GetMount(mnt, cluster); ok {
		t.Fatal("mount state was not cleaned after cross-process lock was released")
	}
}

func TestReconcilerSkipsStaleSecretSnapshot(t *testing.T) {
	base, mnt := stagingMountForTest(t, "stale-mount")
	const cluster = "cluster-stale"
	ms := newTestMountState(t)
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FSPath: "/data", FusePID: 61}); err != nil {
		t.Fatal(err)
	}
	if err := ms.AddVolume(mnt, cluster, "vol-live"); err != nil {
		t.Fatal(err)
	}
	fm := newSeamFuseManager(ms)
	unmounted := 0
	fm.lazyUnmount = func(string) error { unmounted++; return nil }
	fm.killPIDFn = func(int) error { return nil }
	clientset, ok := ms.client.clientset.(*fake.Clientset)
	if !ok {
		t.Fatalf("unexpected clientset %T", ms.client.clientset)
	}
	stale := &MountInfo{MntPath: mnt, ClusterID: cluster, FSPath: "/data", FusePID: 61}
	staleJSON, err := encodeMounts(map[string]*MountInfo{getMountKey(mnt, cluster): stale})
	if err != nil {
		t.Fatal(err)
	}
	var staleMode atomic.Bool
	staleMode.Store(true)
	clientset.PrependReactor("get", "secrets", func(ktesting.Action) (bool, runtime.Object, error) {
		if !staleMode.Load() {
			return false, nil, nil
		}
		return true, &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: ms.client.secretName, Namespace: ms.client.namespace},
			Data:       map[string][]byte{SecretDataKeyMounts: staleJSON},
		}, nil
	})
	r, events := newSeamReconciler(t, ms, fm, nil)
	r.stagingBase = func() string { return base }
	r.readMountInfo = func() ([]byte, error) { return mountInfoForPaths(mnt), nil }
	r.listFuseProcs = func() ([]fuseProcInfo, error) {
		return []fuseProcInfo{{PID: 6100, StartTime: "61", MntPath: mnt, ClusterID: cluster}}, nil
	}

	for i := 0; i < 3; i++ {
		if err := r.ReconcileOnce(context.Background()); err != nil {
			t.Fatalf("reconcile with stale secret: %v", err)
		}
	}
	if unmounted != 0 {
		t.Fatalf("stale Secret snapshot triggered %d unmount(s)", unmounted)
	}
	mount, ok := ms.GetMount(mnt, cluster)
	if !ok || mount.RefCount != 1 || len(mount.Volumes) != 1 || mount.Volumes[0] != "vol-live" {
		t.Fatalf("stale snapshot altered live state: %+v ok=%v", mount, ok)
	}
	findReconcileEvent(t, *events, "validate_snapshot", "skip_stale")

	staleMode.Store(false)
	for i := 0; i < 3; i++ {
		if err := r.ReconcileOnce(context.Background()); err != nil {
			t.Fatalf("reconcile with fresh secret: %v", err)
		}
	}
	if unmounted != 0 {
		t.Fatalf("referenced mount was unmounted: %d", unmounted)
	}
	if mount, ok := ms.GetMount(mnt, cluster); !ok || mount.RefCount != 1 {
		t.Fatalf("live mount changed: %+v ok=%v", mount, ok)
	}
}

func TestReconcilerRevalidatesSecretUnderLifecycleLock(t *testing.T) {
	base, mnt := stagingMountForTest(t, "restaged-before-cleanup")
	const cluster = "cluster-restaged"
	ms := newTestMountState(t)
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FusePID: 105}); err != nil {
		t.Fatal(err)
	}
	fm := newSeamFuseManager(ms)
	fm.mountIdentityFn = func(string) (string, error) { return "mount-105", nil }
	fm.processes[getProcessKey(mnt, cluster)] = &FuseProcess{
		MntPath: mnt, ClusterID: cluster, PID: 105, StartTime: "105",
	}
	unmounted := 0
	killed := 0
	fm.lazyUnmount = func(string) error { unmounted++; return nil }
	fm.killPIDFn = func(int) error { killed++; return nil }

	r, events := newSeamReconciler(t, ms, fm, nil)
	r.graceRuns = 1
	r.stagingBase = func() string { return base }
	r.readMountInfo = func() ([]byte, error) { return mountInfoForPaths(mnt), nil }
	r.listFuseProcs = func() ([]fuseProcInfo, error) {
		return []fuseProcInfo{{PID: 1050, StartTime: "105", MntPath: mnt, ClusterID: cluster}}, nil
	}
	reads := 0
	readSecret := ms.readSecretSnapshot
	r.readSecretSnapshot = func(ctx context.Context) ([]*MountInfo, error) {
		snapshot, err := readSecret(ctx)
		reads++
		if err == nil && reads == 1 {
			// Simulate another node plugin instance staging a volume after this
			// pass took its snapshot but before cleanup acquires the lifecycle lock.
			other := newTestMountStateFrom(t, ms.client)
			if err := other.AddVolume(mnt, cluster, "vol-restaged"); err != nil {
				return nil, err
			}
		}
		return snapshot, err
	}

	if err := r.ReconcileOnce(context.Background()); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if reads < 2 {
		t.Fatalf("reconciler read Secret %d time(s), want snapshot revalidation under lock", reads)
	}
	findReconcileEvent(t, *events, "stop_zero_reference_mount", "skip_changed")
	if unmounted != 0 || killed != 0 {
		t.Fatalf("stale cleanup ran: unmounted=%d killed=%d", unmounted, killed)
	}
	reloaded := newTestMountStateFrom(t, ms.client)
	mount, ok := reloaded.GetMount(mnt, cluster)
	if !ok || mount.RefCount != 1 || len(mount.Volumes) != 1 || mount.Volumes[0] != "vol-restaged" {
		t.Fatalf("fresh Secret state was altered: %+v ok=%v", mount, ok)
	}
}

func TestReconcilerRevalidatesRuntimeOrphanSecretUnderLifecycleLock(t *testing.T) {
	base, mnt := stagingMountForTest(t, "runtime-orphan-restaged")
	const cluster = "cluster-runtime-restaged"
	client := newTestK8sClient()
	if err := client.CreateSecret(context.Background(), map[string]string{
		SecretDataKeyMounts: `{"mounts":[]}`,
	}); err != nil {
		t.Fatal(err)
	}
	ms := newTestMountStateFrom(t, client)
	fm := newSeamFuseManager(ms)
	fm.listFuseProcsFn = func(string) []fuseProcInfo {
		return []fuseProcInfo{{PID: 95, StartTime: "95", MntPath: mnt, ClusterID: cluster}}
	}
	unmounted := 0
	killed := 0
	fm.lazyUnmount = func(string) error { unmounted++; return nil }
	fm.killPIDFn = func(int) error { killed++; return nil }

	r, events := newSeamReconciler(t, ms, fm, nil)
	r.graceRuns = 1
	r.stagingBase = func() string { return base }
	r.readMountInfo = func() ([]byte, error) { return mountInfoForPaths(mnt), nil }
	r.listFuseProcs = func() ([]fuseProcInfo, error) {
		return []fuseProcInfo{{PID: 95, StartTime: "95", MntPath: mnt, ClusterID: cluster}}, nil
	}
	reads := 0
	readSecret := ms.readSecretSnapshot
	r.readSecretSnapshot = func(ctx context.Context) ([]*MountInfo, error) {
		snapshot, err := readSecret(ctx)
		reads++
		if err == nil && reads == 1 {
			other := newTestMountStateFrom(t, ms.client)
			if err := other.AddMount(&MountInfo{
				MntPath: mnt, ClusterID: cluster, FSPath: "/data", FusePID: 95,
			}); err != nil {
				return nil, err
			}
			if err := other.AddVolume(mnt, cluster, "vol-live"); err != nil {
				return nil, err
			}
		}
		return snapshot, err
	}

	if err := r.ReconcileOnce(context.Background()); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if reads < 2 {
		t.Fatalf("reconciler read Secret %d time(s), want snapshot revalidation under lock", reads)
	}
	findReconcileEvent(t, *events, "cleanup_orphan_mount", "skip_changed")
	if unmounted != 0 || killed != 0 {
		t.Fatalf("stale cleanup ran: unmounted=%d killed=%d", unmounted, killed)
	}
	reloaded := newTestMountStateFrom(t, ms.client)
	mount, ok := reloaded.GetMount(mnt, cluster)
	if !ok || mount.RefCount != 1 || len(mount.Volumes) != 1 || mount.Volumes[0] != "vol-live" {
		t.Fatalf("fresh Secret state was altered: %+v ok=%v", mount, ok)
	}
}

func TestReconcilerSkipsOnSnapshotErrors(t *testing.T) {
	base, mnt := stagingMountForTest(t, "error-mount")
	const cluster = "cluster-err"
	newSetup := func(t *testing.T) (*mountReconciler, *MountState, *FuseManager, *int) {
		t.Helper()
		ms := newTestMountState(t)
		if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FusePID: 71}); err != nil {
			t.Fatal(err)
		}
		fm := newSeamFuseManager(ms)
		fm.processes[getProcessKey(mnt, cluster)] = &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 71}
		unmounted := 0
		fm.lazyUnmount = func(string) error { unmounted++; return nil }
		fm.killPIDFn = func(int) error { return nil }
		r, _ := newSeamReconciler(t, ms, fm, nil)
		r.stagingBase = func() string { return base }
		r.readMountInfo = func() ([]byte, error) { return mountInfoForPaths(mnt), nil }
		r.listFuseProcs = func() ([]fuseProcInfo, error) {
			return []fuseProcInfo{{PID: 7100, StartTime: "71", MntPath: mnt, ClusterID: cluster}}, nil
		}
		return r, ms, fm, &unmounted
	}

	t.Run("secret read error", func(t *testing.T) {
		r, ms, _, unmounted := newSetup(t)
		r.readSecretSnapshot = func(context.Context) ([]*MountInfo, error) {
			return nil, errors.New("secret unavailable")
		}
		for i := 0; i < 3; i++ {
			if err := r.ReconcileOnce(context.Background()); err == nil {
				t.Fatal("ReconcileOnce succeeded despite Secret read error")
			}
		}
		if *unmounted != 0 {
			t.Fatalf("secret read error triggered unmount: %d", *unmounted)
		}
		if _, ok := ms.GetMount(mnt, cluster); !ok {
			t.Fatal("secret read error removed mount state")
		}
	})
	t.Run("mountinfo read error", func(t *testing.T) {
		r, ms, _, unmounted := newSetup(t)
		r.readMountInfo = func() ([]byte, error) { return nil, errors.New("mountinfo unavailable") }
		for i := 0; i < 3; i++ {
			if err := r.ReconcileOnce(context.Background()); err == nil {
				t.Fatal("ReconcileOnce succeeded despite mountinfo read error")
			}
		}
		if *unmounted != 0 {
			t.Fatalf("mountinfo error triggered unmount: %d", *unmounted)
		}
		if _, ok := ms.GetMount(mnt, cluster); !ok {
			t.Fatal("mountinfo error removed mount state")
		}
	})
	t.Run("empty mountinfo", func(t *testing.T) {
		r, ms, _, unmounted := newSetup(t)
		r.readMountInfo = func() ([]byte, error) { return []byte(""), nil }
		for i := 0; i < 3; i++ {
			if err := r.ReconcileOnce(context.Background()); err == nil {
				t.Fatal("ReconcileOnce accepted empty mountinfo")
			}
		}
		if *unmounted != 0 {
			t.Fatalf("empty mountinfo triggered unmount: %d", *unmounted)
		}
		if _, ok := ms.GetMount(mnt, cluster); !ok {
			t.Fatal("empty mountinfo removed mount state")
		}
	})
	t.Run("proc scan error", func(t *testing.T) {
		r, ms, _, unmounted := newSetup(t)
		r.listFuseProcs = func() ([]fuseProcInfo, error) {
			return nil, errors.New("/proc unavailable")
		}
		for i := 0; i < 3; i++ {
			if err := r.ReconcileOnce(context.Background()); err == nil {
				t.Fatal("ReconcileOnce succeeded despite proc scan error")
			}
		}
		if *unmounted != 0 {
			t.Fatalf("proc scan error triggered unmount: %d", *unmounted)
		}
		if _, ok := ms.GetMount(mnt, cluster); !ok {
			t.Fatal("proc scan error removed mount state")
		}
	})
	t.Run("locked secret revalidation error", func(t *testing.T) {
		r, ms, _, unmounted := newSetup(t)
		r.graceRuns = 1
		reads := 0
		readSecret := ms.readSecretSnapshot
		r.readSecretSnapshot = func(ctx context.Context) ([]*MountInfo, error) {
			reads++
			if reads == 1 {
				return readSecret(ctx)
			}
			return nil, errors.New("secret recheck unavailable")
		}
		if err := r.ReconcileOnce(context.Background()); err == nil {
			t.Fatal("ReconcileOnce succeeded despite locked Secret revalidation error")
		}
		if *unmounted != 0 {
			t.Fatalf("locked Secret revalidation error triggered unmount: %d", *unmounted)
		}
		if _, ok := ms.GetMount(mnt, cluster); !ok {
			t.Fatal("locked Secret revalidation error removed mount state")
		}
	})
}

func TestReconcilerRetriesCleanupFailure(t *testing.T) {
	base, mnt := stagingMountForTest(t, "retry-mount")
	const cluster = "cluster-retry"
	ms := newTestMountState(t)
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FusePID: 81}); err != nil {
		t.Fatal(err)
	}
	fm := newSeamFuseManager(ms)
	fm.mountIdentityFn = func(string) (string, error) { return "mount-81", nil }
	fm.processes[getProcessKey(mnt, cluster)] = &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 81, StartTime: "81"}
	failUnmount := atomic.Bool{}
	failUnmount.Store(true)
	unmountErr := errors.New("still busy")
	fm.lazyUnmount = func(string) error {
		if failUnmount.Load() {
			return unmountErr
		}
		return nil
	}
	fm.killPIDFn = func(int) error { return nil }
	r, events := newSeamReconciler(t, ms, fm, nil)
	r.stagingBase = func() string { return base }
	r.readMountInfo = func() ([]byte, error) { return mountInfoForPaths(mnt), nil }
	r.listFuseProcs = func() ([]fuseProcInfo, error) {
		return []fuseProcInfo{{PID: 8100, StartTime: "81", MntPath: mnt, ClusterID: cluster}}, nil
	}

	if err := r.ReconcileOnce(context.Background()); err != nil {
		t.Fatalf("first reconcile: %v", err)
	}
	if err := r.ReconcileOnce(context.Background()); err == nil {
		t.Fatal("reconcile succeeded despite unmount failure")
	}
	if _, ok := ms.GetMount(mnt, cluster); !ok {
		t.Fatal("unmount failure dropped mount ownership")
	}
	ev := findReconcileEvent(t, *events, "stop_zero_reference_mount", "error")
	if !strings.Contains(ev.Detail, unmountErr.Error()) {
		t.Fatalf("error detail = %q, want unmount error", ev.Detail)
	}

	failUnmount.Store(false)
	if err := r.ReconcileOnce(context.Background()); err != nil {
		t.Fatalf("retry reconcile: %v", err)
	}
	if _, ok := ms.GetMount(mnt, cluster); ok {
		t.Fatal("retry left mount state")
	}
	if _, ok := fm.GetFuseProcess(mnt, cluster); ok {
		t.Fatal("retry left process entry")
	}
	findReconcileEvent(t, *events, "stop_zero_reference_mount", "ok")
}

func TestReconcilerSkipsWhenSecretSnapshotUnavailable(t *testing.T) {
	base, mnt := stagingMountForTest(t, "missing-key")
	const cluster = "cluster-missing"
	ms := newTestMountState(t)
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FusePID: 131}); err != nil {
		t.Fatal(err)
	}
	fm := newSeamFuseManager(ms)
	fm.processes[getProcessKey(mnt, cluster)] = &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 131}
	unmounted := 0
	fm.lazyUnmount = func(string) error { unmounted++; return nil }
	fm.killPIDFn = func(int) error { return nil }
	clientset, ok := ms.client.clientset.(*fake.Clientset)
	if !ok {
		t.Fatalf("unexpected clientset %T", ms.client.clientset)
	}
	clientset.PrependReactor("get", "secrets", func(ktesting.Action) (bool, runtime.Object, error) {
		return true, &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: ms.client.secretName, Namespace: ms.client.namespace},
			Data:       map[string][]byte{"other-key": []byte("value")},
		}, nil
	})
	r, _ := newSeamReconciler(t, ms, fm, nil)
	r.stagingBase = func() string { return base }
	r.readMountInfo = func() ([]byte, error) { return mountInfoForPaths(mnt), nil }
	r.listFuseProcs = func() ([]fuseProcInfo, error) {
		return []fuseProcInfo{{PID: 1310, StartTime: "131", MntPath: mnt, ClusterID: cluster}}, nil
	}
	for i := 0; i < 4; i++ {
		if err := r.ReconcileOnce(context.Background()); err != nil {
			t.Fatalf("reconcile with unavailable snapshot: %v", err)
		}
	}
	if unmounted != 0 {
		t.Fatalf("unavailable Secret snapshot triggered unmount: %d", unmounted)
	}
	if _, ok := ms.GetMount(mnt, cluster); !ok {
		t.Fatal("unavailable Secret snapshot removed mount state")
	}
}

func TestReconcilerResetsObservationWhenEvidenceChanges(t *testing.T) {
	base, mnt := stagingMountForTest(t, "evidence-change")
	const cluster = "cluster-change"
	ms := newTestMountState(t)
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FusePID: 141}); err != nil {
		t.Fatal(err)
	}
	fm := newSeamFuseManager(ms)
	fm.processes[getProcessKey(mnt, cluster)] = &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 141, StartTime: "141"}
	fm.lazyUnmount = func(string) error { return nil }
	fm.killPIDFn = func(int) error { return nil }
	procPID := atomic.Int32{}
	procPID.Store(141)
	r, _ := newSeamReconciler(t, ms, fm, nil)
	r.stagingBase = func() string { return base }
	r.readMountInfo = func() ([]byte, error) { return mountInfoForPaths(mnt), nil }
	r.listFuseProcs = func() ([]fuseProcInfo, error) {
		return []fuseProcInfo{{PID: int(procPID.Load()), StartTime: strconv.Itoa(int(procPID.Load())), MntPath: mnt, ClusterID: cluster}}, nil
	}

	if err := r.ReconcileOnce(context.Background()); err != nil {
		t.Fatalf("first reconcile: %v", err)
	}
	if err := ms.UpdateFusePID(mnt, cluster, 142); err != nil {
		t.Fatalf("UpdateFusePID: %v", err)
	}
	fm.mutex.Lock()
	fm.processes[getProcessKey(mnt, cluster)] = &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 142, StartTime: "142"}
	fm.mutex.Unlock()
	procPID.Store(142)

	if err := r.ReconcileOnce(context.Background()); err != nil {
		t.Fatalf("second reconcile with changed PID: %v", err)
	}
	if _, ok := ms.GetMount(mnt, cluster); !ok {
		t.Fatal("changed evidence did not reset the stability window")
	}
	if err := r.ReconcileOnce(context.Background()); err != nil {
		t.Fatalf("third reconcile: %v", err)
	}
	if _, ok := ms.GetMount(mnt, cluster); ok {
		t.Fatal("mount was not cleaned after stable evidence window")
	}
}

func TestReconcilerCleansOrphanRuntimeWithoutState(t *testing.T) {
	base, mnt := stagingMountForTest(t, "runtime-orphan")
	const cluster = "cluster-runtime"
	client := newTestK8sClient()
	if err := client.CreateSecret(context.Background(), map[string]string{
		SecretDataKeyMounts: `{"mounts":[]}`,
	}); err != nil {
		t.Fatal(err)
	}
	ms := newTestMountStateFrom(t, client)
	fm := newSeamFuseManager(ms)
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
	fm.listFuseProcsFn = func(string) []fuseProcInfo {
		return []fuseProcInfo{{PID: 91, StartTime: "91", MntPath: mnt, ClusterID: cluster}}
	}
	probeCalls := 0
	fm.probeMountRootFn = func(string) error {
		probeCalls++
		return syscall.EIO
	}
	r, events := newSeamReconciler(t, ms, fm, nil)
	r.stagingBase = func() string { return base }
	r.readMountInfo = func() ([]byte, error) { return mountInfoForPaths(mnt), nil }
	r.listFuseProcs = func() ([]fuseProcInfo, error) {
		return []fuseProcInfo{{PID: 91, StartTime: "91", MntPath: mnt, ClusterID: cluster}}, nil
	}

	if err := r.ReconcileOnce(context.Background()); err != nil {
		t.Fatalf("first reconcile: %v", err)
	}
	if len(unmounted) != 0 || len(killed) != 0 {
		t.Fatalf("first observation had side effects: unmounted=%v killed=%v", unmounted, killed)
	}
	if err := r.ReconcileOnce(context.Background()); err != nil {
		t.Fatalf("second reconcile: %v", err)
	}
	if len(unmounted) != 1 || unmounted[0] != mnt {
		t.Fatalf("unmounted = %v, want [%s]", unmounted, mnt)
	}
	if len(killed) != 1 || killed[0] != 91 {
		t.Fatalf("killed = %v, want [91]", killed)
	}
	if probeCalls != 0 {
		t.Fatalf("reconciler probed mount root %d times; must rely on mountinfo/proc snapshots", probeCalls)
	}
	ev := findReconcileEvent(t, *events, "cleanup_orphan_mount", "ok")
	if ev.OldPID != 91 || ev.NewPID != 0 {
		t.Fatalf("event PIDs old=%d new=%d, want 91 -> 0", ev.OldPID, ev.NewPID)
	}
	if ev.MountKey != getMountKey(mnt, cluster) {
		t.Fatalf("event mountKey = %q, want %q", ev.MountKey, getMountKey(mnt, cluster))
	}
}

func TestReconcilerSkipsRuntimeOrphanWithoutUniqueClusterIdentity(t *testing.T) {
	base, mnt := stagingMountForTest(t, "runtime-no-id")
	client := newTestK8sClient()
	if err := client.CreateSecret(context.Background(), map[string]string{
		SecretDataKeyMounts: `{"mounts":[]}`,
	}); err != nil {
		t.Fatal(err)
	}
	ms := newTestMountStateFrom(t, client)
	fm := newSeamFuseManager(ms)
	unmounted := 0
	fm.lazyUnmount = func(string) error { unmounted++; return nil }
	fm.killPIDFn = func(int) error { return nil }
	fm.listFuseProcsFn = func(string) []fuseProcInfo {
		return []fuseProcInfo{{PID: 92, StartTime: "92", MntPath: mnt}}
	}
	r, events := newSeamReconciler(t, ms, fm, nil)
	r.stagingBase = func() string { return base }
	r.readMountInfo = func() ([]byte, error) { return mountInfoForPaths(mnt), nil }
	r.listFuseProcs = func() ([]fuseProcInfo, error) {
		return []fuseProcInfo{
			{PID: 92, StartTime: "92", MntPath: mnt},
			{PID: 93, StartTime: "93", MntPath: mnt, ClusterID: "cluster-a"},
			{PID: 94, StartTime: "94", MntPath: mnt, ClusterID: "cluster-b"},
		}, nil
	}

	for i := 0; i < 3; i++ {
		if err := r.ReconcileOnce(context.Background()); err != nil {
			t.Fatalf("reconcile: %v", err)
		}
	}
	findReconcileEvent(t, *events, "cleanup_orphan_mount", "skip_missing_identity")
	if unmounted != 0 {
		t.Fatalf("runtime orphan without unique identity was unmounted %d times", unmounted)
	}
}

func TestReconcilerSkipsDaemonlessRuntimeOrphan(t *testing.T) {
	base, mnt := stagingMountForTest(t, "runtime-no-daemon")
	client := newTestK8sClient()
	if err := client.CreateSecret(context.Background(), map[string]string{
		SecretDataKeyMounts: `{"mounts":[]}`,
	}); err != nil {
		t.Fatal(err)
	}
	ms := newTestMountStateFrom(t, client)
	fm := newSeamFuseManager(ms)
	unmounted := 0
	fm.lazyUnmount = func(string) error { unmounted++; return nil }
	r, events := newSeamReconciler(t, ms, fm, nil)
	r.stagingBase = func() string { return base }
	r.readMountInfo = func() ([]byte, error) { return mountInfoForPaths(mnt), nil }
	r.listFuseProcs = func() ([]fuseProcInfo, error) { return nil, nil }

	for i := 0; i < 3; i++ {
		if err := r.ReconcileOnce(context.Background()); err != nil {
			t.Fatalf("reconcile: %v", err)
		}
	}
	ev := findReconcileEvent(t, *events, "cleanup_orphan_mount", "skip_missing_identity")
	if ev.MountKey != mnt {
		t.Fatalf("event mountKey = %q, want %q", ev.MountKey, mnt)
	}
	if unmounted != 0 {
		t.Fatalf("daemon-less runtime orphan was unmounted %d times", unmounted)
	}
}

func TestReconcilerDoesNotTouchPathsOutsideStagingBase(t *testing.T) {
	const outside = "/mnt/outside/fuse-mount"
	const cluster = "cluster-outside"
	ms := newTestMountState(t)
	if err := ms.AddMount(&MountInfo{MntPath: outside, ClusterID: cluster, FusePID: 101}); err != nil {
		t.Fatal(err)
	}
	fm := newSeamFuseManager(ms)
	fm.processes[getProcessKey(outside, cluster)] = &FuseProcess{MntPath: outside, ClusterID: cluster, PID: 101}
	unmounted := 0
	fm.lazyUnmount = func(string) error { unmounted++; return nil }
	fm.killPIDFn = func(int) error { return nil }
	base := t.TempDir()
	r, _ := newSeamReconciler(t, ms, fm, nil)
	r.stagingBase = func() string { return base }
	r.readMountInfo = func() ([]byte, error) { return mountInfoForPaths(outside), nil }
	r.listFuseProcs = func() ([]fuseProcInfo, error) {
		return []fuseProcInfo{{PID: 10100, StartTime: "101", MntPath: outside, ClusterID: cluster}}, nil
	}
	for i := 0; i < 3; i++ {
		if err := r.ReconcileOnce(context.Background()); err != nil {
			t.Fatalf("reconcile: %v", err)
		}
	}
	if unmounted != 0 {
		t.Fatalf("reconciler unmounted path outside staging base: %d", unmounted)
	}
	if _, ok := ms.GetMount(outside, cluster); !ok {
		t.Fatal("reconciler removed state outside staging base")
	}
}

func TestReconcilerKeepsReferencedMountEvenOnBackendErrors(t *testing.T) {
	for _, probeErr := range []error{syscall.EIO, errFuseProbeTimeout} {
		t.Run(probeErr.Error(), func(t *testing.T) {
			base, mnt := stagingMountForTest(t, "backend-eio")
			const cluster = "cluster-eio"
			ms := newTestMountState(t)
			if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FSPath: "/data", FusePID: 111}); err != nil {
				t.Fatal(err)
			}
			if err := ms.AddVolume(mnt, cluster, "vol-eio"); err != nil {
				t.Fatal(err)
			}
			fm := newSeamFuseManager(ms)
			fm.processes[getProcessKey(mnt, cluster)] = &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 111}
			unmounted := 0
			fm.lazyUnmount = func(string) error { unmounted++; return nil }
			fm.killPIDFn = func(int) error { return nil }
			probeCalls := 0
			fm.probeMountRootFn = func(string) error {
				probeCalls++
				return probeErr
			}
			r, _ := newSeamReconciler(t, ms, fm, nil)
			r.stagingBase = func() string { return base }
			r.readMountInfo = func() ([]byte, error) { return mountInfoForPaths(mnt), nil }
			r.listFuseProcs = func() ([]fuseProcInfo, error) {
				return []fuseProcInfo{{PID: 11100, StartTime: "111", MntPath: mnt, ClusterID: cluster}}, nil
			}
			for i := 0; i < 3; i++ {
				if err := r.ReconcileOnce(context.Background()); err != nil {
					t.Fatalf("reconcile: %v", err)
				}
			}
			if unmounted != 0 {
				t.Fatalf("backend error triggered unmount: %d", unmounted)
			}
			if probeCalls != 0 {
				t.Fatalf("reconciler probed mount root %d times", probeCalls)
			}
			if _, ok := ms.GetMount(mnt, cluster); !ok {
				t.Fatal("referenced mount was removed")
			}
		})
	}
}

func TestNodeServiceStartsAndStopsReconcilerLoop(t *testing.T) {
	ms := newTestMountState(t)
	fm := newSeamFuseManager(ms)
	n := &nodeService{mountState: ms, fuseManager: fm}
	var calls atomic.Int32
	r := newMountReconciler(ms, fm, n.tryLockMountLifecycle)
	r.interval = 5 * time.Millisecond
	r.readSecretSnapshot = func(context.Context) ([]*MountInfo, error) {
		calls.Add(1)
		return nil, errMountSecretSnapshotUnavailable
	}
	n.reconciler = r
	n.startReconciler()

	deadline := time.Now().Add(2 * time.Second)
	for calls.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if calls.Load() < 2 {
		t.Fatalf("reconciler loop ran %d times, want at least 2", calls.Load())
	}
	n.Stop()
	n.Stop()
	after := calls.Load()
	time.Sleep(25 * time.Millisecond)
	if got := calls.Load(); got != after {
		t.Fatalf("reconciler loop continued after Stop: %d -> %d", after, got)
	}
}

func TestNodeServiceStopWaitsForInFlightReconcile(t *testing.T) {
	ms := newTestMountState(t)
	fm := newSeamFuseManager(ms)
	n := &nodeService{mountState: ms, fuseManager: fm}
	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	r := newMountReconciler(ms, fm, n.tryLockMountLifecycle)
	r.interval = 5 * time.Millisecond
	r.readSecretSnapshot = func(context.Context) ([]*MountInfo, error) {
		once.Do(func() { close(entered) })
		<-release
		return nil, errMountSecretSnapshotUnavailable
	}
	n.reconciler = r
	n.startReconciler()

	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("reconciler loop did not start a pass")
	}
	stopped := make(chan struct{})
	go func() {
		n.Stop()
		close(stopped)
	}()
	select {
	case <-stopped:
		t.Fatal("Stop returned before the in-flight reconcile pass finished")
	case <-time.After(30 * time.Millisecond):
	}
	close(release)
	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("Stop did not return after the reconcile pass finished")
	}
}

func TestTryLockMountLifecycle(t *testing.T) {
	n := &nodeService{}
	ctx := context.Background()
	unlock, ok, err := n.tryLockMountLifecycle(ctx, "/mnt/a", "cluster-a")
	if err != nil || !ok {
		t.Fatalf("tryLock free lock = (%v, %v, %v), want acquired", unlock != nil, ok, err)
	}
	if unlock == nil {
		t.Fatal("tryLock returned nil unlock")
	}
	if _, ok, err := n.tryLockMountLifecycle(ctx, "/mnt/a", "cluster-a"); err != nil || ok {
		t.Fatalf("tryLock held lock = ok:%v err:%v, want not acquired", ok, err)
	}
	if unlockOther, ok, err := n.tryLockMountLifecycle(ctx, "/mnt/b", "cluster-b"); err != nil || !ok {
		t.Fatalf("tryLock unrelated lock = ok:%v err:%v, want acquired", ok, err)
	} else {
		unlockOther()
	}
	unlock()
	if unlock, ok, err := n.tryLockMountLifecycle(ctx, "/mnt/a", "cluster-a"); err != nil || !ok {
		t.Fatalf("tryLock after unlock = ok:%v err:%v, want acquired", ok, err)
	} else {
		unlock()
	}

	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, ok, err := n.tryLockMountLifecycle(cancelled, "/mnt/a", "cluster-a"); err == nil || ok {
		t.Fatalf("tryLock canceled ctx = ok:%v err:%v, want context error", ok, err)
	}
}

// attachMonotonicSecretRV mimics Kubernetes apiserver's monotonic numeric
// ResourceVersion assignment on Secret Create/Update for fake.Clientset.
func attachMonotonicSecretRV(t *testing.T, client *K8sClient) {
	t.Helper()
	cs, ok := client.clientset.(*fake.Clientset)
	if !ok {
		t.Fatalf("unexpected clientset %T", client.clientset)
	}
	var rv atomic.Uint64
	bump := func(action ktesting.Action) (bool, runtime.Object, error) {
		var secret *corev1.Secret
		switch a := action.(type) {
		case ktesting.CreateAction:
			secret, _ = a.GetObject().(*corev1.Secret)
		case ktesting.UpdateAction:
			secret, _ = a.GetObject().(*corev1.Secret)
		}
		if secret != nil {
			secret.ResourceVersion = strconv.FormatUint(rv.Add(1), 10)
		}
		return false, nil, nil
	}
	cs.PrependReactor("create", "secrets", bump)
	cs.PrependReactor("update", "secrets", bump)
}

func TestReconcilerReclaimsExpiredForeignClaimFromOverlappingInstance(t *testing.T) {
	base, mnt := stagingMountForTest(t, "overlapping-foreign-claim")
	const cluster = "cluster-overlapping-foreign-claim"
	client := newTestK8sClient()
	attachMonotonicSecretRV(t, client)

	msA, err := NewMountState(client)
	if err != nil {
		t.Fatalf("NewMountState A: %v", err)
	}
	now := time.Unix(1700000000, 0)
	msA.nowFn = func() time.Time { return now }
	if err := msA.AddMount(&MountInfo{
		MntPath: mnt, ClusterID: cluster, FSPath: "/data", MasterAddrs: "m1:8995", FusePID: 43,
	}); err != nil {
		t.Fatal(err)
	}
	if err := msA.AddVolume(mnt, cluster, "vol-1"); err != nil {
		t.Fatal(err)
	}

	// Instance B starts while Instance A is still alive (e.g. rolling update / surge).
	msB, err := NewMountState(client)
	if err != nil {
		t.Fatalf("NewMountState B: %v", err)
	}

	// Instance A begins teardown and exits/crashes before StopFuseProcessFenced completes.
	if _, _, err := msA.ReleaseVolumeForTeardown(mnt, cluster, "vol-1"); err != nil {
		t.Fatalf("ReleaseVolumeForTeardown on A: %v", err)
	}

	// Teardown claim lease expires; Instance B is now the sole plugin on the node.
	msB.nowFn = func() time.Time { return now.Add(teardownClaimLease + time.Second) }
	fm := newSeamFuseManager(msB)
	fm.mountIdentityFn = func(string) (string, error) { return "mount-43", nil }
	mounted := true
	unmounted := 0
	fm.lazyUnmount = func(string) error {
		mounted = false
		unmounted++
		return nil
	}
	fm.killPIDFn = func(int) error { return nil }

	r, events := newSeamReconciler(t, msB, fm, nil)
	r.stagingBase = func() string { return base }
	r.readMountInfo = func() ([]byte, error) {
		if !mounted {
			return mountInfoForPaths(), nil
		}
		return mountInfoForPaths(mnt), nil
	}
	r.listFuseProcs = func() ([]fuseProcInfo, error) {
		if !mounted {
			return nil, nil
		}
		return []fuseProcInfo{{PID: 43, StartTime: "43", MntPath: mnt, ClusterID: cluster}}, nil
	}

	for i := 0; i < 4; i++ {
		if err := r.ReconcileOnce(context.Background()); err != nil {
			t.Fatalf("reconcile %d: %v", i+1, err)
		}
	}
	if unmounted != 1 {
		t.Fatalf("unmounted = %d, want 1", unmounted)
	}
	findReconcileEvent(t, *events, "sync_snapshot", "refreshed")
	if _, ok := msB.GetMount(mnt, cluster); ok {
		t.Fatal("expired teardown claim mount remained in memory after takeover")
	}
	reloaded := newTestMountStateFrom(t, client)
	if _, ok := reloaded.GetMount(mnt, cluster); ok {
		t.Fatal("expired teardown claim mount remained in Secret after takeover")
	}
}

func TestReconcilerSkipsLowerResourceVersionSecretSnapshot(t *testing.T) {
	base, mnt := stagingMountForTest(t, "lower-rv-stale")
	const cluster = "cluster-lower-rv"
	client := newTestK8sClient()
	attachMonotonicSecretRV(t, client)

	ms, err := NewMountState(client)
	if err != nil {
		t.Fatalf("NewMountState: %v", err)
	}
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FSPath: "/data", FusePID: 62}); err != nil {
		t.Fatal(err)
	}
	if err := ms.AddVolume(mnt, cluster, "vol-live"); err != nil {
		t.Fatal(err)
	}
	staleJSON, err := encodeMounts(map[string]*MountInfo{
		getMountKey(mnt, cluster): {MntPath: mnt, ClusterID: cluster, FSPath: "/data", FusePID: 62},
	})
	if err != nil {
		t.Fatal(err)
	}
	cs := client.clientset.(*fake.Clientset)
	cs.PrependReactor("get", "secrets", func(ktesting.Action) (bool, runtime.Object, error) {
		return true, &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Name:            client.secretName,
				Namespace:       client.namespace,
				ResourceVersion: "1", // strictly older than committed RV "2"
			},
			Data: map[string][]byte{SecretDataKeyMounts: staleJSON},
		}, nil
	})

	fm := newSeamFuseManager(ms)
	unmounted := 0
	fm.lazyUnmount = func(string) error { unmounted++; return nil }
	fm.killPIDFn = func(int) error { return nil }

	r, events := newSeamReconciler(t, ms, fm, nil)
	r.stagingBase = func() string { return base }
	r.readMountInfo = func() ([]byte, error) { return mountInfoForPaths(mnt), nil }
	r.listFuseProcs = func() ([]fuseProcInfo, error) {
		return []fuseProcInfo{{PID: 62, StartTime: "62", MntPath: mnt, ClusterID: cluster}}, nil
	}
	for i := 0; i < 3; i++ {
		if err := r.ReconcileOnce(context.Background()); err != nil {
			t.Fatalf("reconcile %d: %v", i+1, err)
		}
	}
	if unmounted != 0 {
		t.Fatalf("lower-RV stale Secret triggered %d unmount(s)", unmounted)
	}
	findReconcileEvent(t, *events, "validate_snapshot", "skip_stale")
}
