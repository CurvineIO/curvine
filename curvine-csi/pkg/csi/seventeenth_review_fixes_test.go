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
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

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

func TestNodeStageRejectsMissingStagingTargetPath(t *testing.T) {
	ms := newTestMountState(t)
	fm := newSeamFuseManager(ms)
	var spawned atomic.Bool
	fm.spawnFuseFn = func(context.Context, fuseSpawnRequest) (*FuseProcess, error) {
		spawned.Store(true)
		return &FuseProcess{PID: 123, StartTime: "123"}, nil
	}
	n := &nodeService{mountState: ms, fuseManager: fm}

	_, err := n.NodeStageVolume(context.Background(), &csipb.NodeStageVolumeRequest{
		VolumeId: "abcdef12@/data@pv",
		VolumeContext: map[string]string{
			"master-addrs": "m1:8995",
			"fs-path":      "/data",
			"curvine-path": "/data/pvc-a",
		},
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("NodeStageVolume error code = %v, want InvalidArgument (err=%v)", status.Code(err), err)
	}
	if spawned.Load() {
		t.Fatal("NodeStageVolume spawned a daemon without a staging target path")
	}
	if mounts := ms.GetAllMounts(); len(mounts) != 0 {
		t.Fatalf("NodeStageVolume persisted ownership without a staging target path: %+v", mounts)
	}
}

func TestNodePublishMkdirRejectsAncestorSymlinkOutsideMount(t *testing.T) {
	t.Setenv(EnvFuseStagingBaseDir, t.TempDir())
	const (
		volume = "vol-ancestor-symlink-escape"
		master = "m1:8995"
		fsPath = "/data"
	)
	env := newPublishTestEnv(t, volume, fsPath, master)
	if err := os.MkdirAll(env.mnt, 0750); err != nil {
		t.Fatalf("MkdirAll mount: %v", err)
	}
	outside := t.TempDir()
	if err := os.Symlink(outside, filepath.Join(env.mnt, "escape")); err != nil {
		t.Fatalf("Symlink escape: %v", err)
	}
	target := filepath.Join(t.TempDir(), "target")

	var matcherCalls, bindCalls atomic.Int32
	env.n.statPathFn = func(path string) (os.FileInfo, error) { return os.Stat(path) }
	env.n.targetBindMatchesFn = func(string, string, string, bool) (bool, error) {
		matcherCalls.Add(1)
		return false, nil
	}
	env.n.bindMountFn = func(context.Context, string, string, bool) error {
		bindCalls.Add(1)
		return nil
	}

	_, err := env.n.NodePublishVolume(context.Background(), publishRequest(
		volume, target,
		map[string]string{"master-addrs": master, "fs-path": fsPath, "curvine-path": "/data/escape/missing"},
	))
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("NodePublishVolume error code = %v, want InvalidArgument (err=%v)", status.Code(err), err)
	}
	if _, statErr := os.Stat(filepath.Join(outside, "missing")); !os.IsNotExist(statErr) {
		t.Fatalf("NodePublishVolume created a directory outside the mount: %v", statErr)
	}
	if matcherCalls.Load() != 0 || bindCalls.Load() != 0 {
		t.Fatalf("matcher/bind calls = %d/%d, want 0/0 for escaping ancestor symlink", matcherCalls.Load(), bindCalls.Load())
	}
}

func TestNodePublishMkdirCreatesNestedSubpathInsideMount(t *testing.T) {
	t.Setenv(EnvFuseStagingBaseDir, t.TempDir())
	const (
		volume = "vol-nested-mkdir"
		master = "m1:8995"
		fsPath = "/data"
	)
	env := newPublishTestEnv(t, volume, fsPath, master)
	if err := os.MkdirAll(env.mnt, 0750); err != nil {
		t.Fatalf("MkdirAll mount: %v", err)
	}
	target := filepath.Join(t.TempDir(), "target")

	env.n.statPathFn = func(path string) (os.FileInfo, error) { return os.Stat(path) }
	env.n.mountedInTable = func(string) (bool, error) { return false, nil }
	env.n.lazyUnmount = func(string) error { return nil }
	env.n.targetBindMatchesFn = func(string, string, string, bool) (bool, error) { return false, nil }
	var bindSource string
	env.n.bindMountFn = func(_ context.Context, source, _ string, _ bool) error {
		bindSource = source
		_, err := os.Stat(source)
		return err
	}

	if _, err := env.n.NodePublishVolume(context.Background(), publishRequest(
		volume, target,
		map[string]string{"master-addrs": master, "fs-path": fsPath, "curvine-path": "/data/a/b"},
	)); err != nil {
		t.Fatalf("NodePublishVolume: %v", err)
	}
	info, err := os.Stat(filepath.Join(env.mnt, "a", "b"))
	if err != nil || !info.IsDir() {
		t.Fatalf("nested sub-path was not created inside mount: info=%v err=%v", info, err)
	}
	if bindSource == "" {
		t.Fatal("bindMountFn was not called")
	}
}

func TestRunPublishSourceOpSharesPinnedHandleUntilLastRelease(t *testing.T) {
	if _, err := os.Stat("/proc/self/fd"); err != nil {
		t.Skip("/proc/self/fd unavailable")
	}
	root := t.TempDir()
	sourceDir := filepath.Join(root, "vol")
	if err := os.MkdirAll(sourceDir, 0750); err != nil {
		t.Fatalf("MkdirAll source: %v", err)
	}
	rootFd, err := openMountRootHandle(root)
	if err != nil {
		t.Fatalf("openMountRootHandle: %v", err)
	}
	fd, resolvedRoot, err := openPublishSourceBeneath(rootFd, "vol")
	_ = unix.Close(rootFd)
	if err != nil {
		t.Fatalf("openPublishSourceBeneath: %v", err)
	}
	if resolvedRoot != "/vol" {
		t.Fatalf("resolved root = %q, want /vol", resolvedRoot)
	}

	n := &nodeService{}
	entered := make(chan struct{})
	release := make(chan struct{})
	var opCalls atomic.Int32
	op := func() (*publishSource, error) {
		if opCalls.Add(1) == 1 {
			close(entered)
		}
		<-release
		return newPinnedPublishSource(fd, resolvedRoot), nil
	}

	type result struct {
		source *publishSource
		err    error
	}
	results := make(chan result, 2)
	call := func() {
		source, err := n.runPublishSourceOp(context.Background(), "mount", 1, "resolve", "/vol", op)
		results <- result{source: source, err: err}
	}
	go call()
	<-entered
	go call()
	deadline := time.Now().Add(2 * time.Second)
	for {
		n.subPathOpsMu.Lock()
		waiters := 0
		for _, active := range n.subPathOps {
			waiters = active.waiters
		}
		n.subPathOpsMu.Unlock()
		if waiters == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("second caller did not join shared resolve (waiters=%d)", waiters)
		}
		time.Sleep(time.Millisecond)
	}
	close(release)

	first := <-results
	second := <-results
	if first.err != nil || second.err != nil {
		t.Fatalf("runPublishSourceOp errors = %v, %v", first.err, second.err)
	}
	if first.source != second.source {
		t.Fatal("concurrent callers received different publishSource handles")
	}
	if opCalls.Load() != 1 {
		t.Fatalf("resolve op calls = %d, want 1", opCalls.Load())
	}
	if err := unix.Fstat(fd, &unix.Stat_t{}); err != nil {
		t.Fatalf("shared source fd invalid before release: %v", err)
	}
	first.source.release()
	if err := unix.Fstat(fd, &unix.Stat_t{}); err != nil {
		t.Fatalf("shared source fd closed while another waiter holds it: %v", err)
	}
	second.source.release()
	if err := unix.Fstat(fd, &unix.Stat_t{}); !errors.Is(err, unix.EBADF) {
		t.Fatalf("shared source fd after last release = %v, want EBADF", err)
	}
}

func TestNodePublishBindsPinnedSourceAfterSymlinkSwap(t *testing.T) {
	t.Setenv(EnvFuseStagingBaseDir, t.TempDir())
	const (
		volume = "vol-source-toctou"
		master = "m1:8995"
		fsPath = "/data"
	)
	env := newPublishTestEnv(t, volume, fsPath, master)
	realVol := filepath.Join(env.mnt, "real-vol")
	if err := os.MkdirAll(realVol, 0750); err != nil {
		t.Fatalf("MkdirAll real-vol: %v", err)
	}
	linkPath := filepath.Join(env.mnt, "vol-link")
	if err := os.Symlink("real-vol", linkPath); err != nil {
		t.Fatalf("Symlink vol-link: %v", err)
	}
	realInfo, err := os.Stat(realVol)
	if err != nil {
		t.Fatalf("Stat real-vol: %v", err)
	}
	outside := t.TempDir()
	target := filepath.Join(t.TempDir(), "target")

	env.n.statPathFn = func(path string) (os.FileInfo, error) { return os.Stat(path) }
	env.n.mountedInTable = func(string) (bool, error) { return false, nil }
	env.n.lazyUnmount = func(string) error { return nil }
	env.n.targetBindMatchesFn = func(_, _, expectedRoot string, _ bool) (bool, error) {
		if expectedRoot != "/real-vol" {
			t.Errorf("expectedRoot = %q, want /real-vol", expectedRoot)
		}
		if err := os.Remove(linkPath); err != nil {
			return false, err
		}
		if err := os.Symlink(outside, linkPath); err != nil {
			return false, err
		}
		return false, nil
	}
	var bindSource string
	env.n.bindMountFn = func(_ context.Context, source, _ string, _ bool) error {
		bindSource = source
		if !strings.HasPrefix(source, "/proc/") {
			t.Errorf("bind source = %q, want pinned /proc fd path", source)
		}
		resolved, err := os.Stat(source)
		if err != nil {
			t.Errorf("Stat pinned bind source %q: %v", source, err)
			return err
		}
		if !os.SameFile(realInfo, resolved) {
			t.Errorf("pinned bind source %q resolved to %+v, want original real-vol", source, resolved)
		}
		return nil
	}

	if _, err := env.n.NodePublishVolume(context.Background(), publishRequest(
		volume, target,
		map[string]string{"master-addrs": master, "fs-path": fsPath, "curvine-path": "/data/vol-link"},
	)); err != nil {
		t.Fatalf("NodePublishVolume: %v", err)
	}
	if bindSource == "" {
		t.Fatal("bindMountFn was not called")
	}
}

func TestNodeUnstageFencesOverlappingInstanceStage(t *testing.T) {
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
		mnt     = "/mnt/fenced-unstage"
		cluster = "cluster-fenced"
	)
	info := &MountInfo{MntPath: mnt, ClusterID: cluster, FSPath: "/data", MasterAddrs: "m1:8995", FusePID: 11}
	if err := msA.AddMount(info); err != nil {
		t.Fatalf("AddMount: %v", err)
	}
	if err := msA.AddVolume(mnt, cluster, "vol-a"); err != nil {
		t.Fatalf("AddVolume: %v", err)
	}

	fmA := newSeamFuseManager(msA)
	fmA.processes[getProcessKey(mnt, cluster)] = &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 11, StartTime: "11"}
	var stageDuringStopErr error
	fmA.lazyUnmount = func(string) error {
		stageDuringStopErr = msB.EnsureStageVolume(info, "vol-c")
		return nil
	}
	nodeA := &nodeService{mountState: msA, fuseManager: fmA}

	if _, err := nodeA.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{
		VolumeId: "vol-a",
	}); err != nil {
		t.Fatalf("NodeUnstageVolume: %v", err)
	}
	if !errors.Is(stageDuringStopErr, errMountTeardownActive) {
		t.Fatalf("overlapping stage during teardown error = %v, want errMountTeardownActive", stageDuringStopErr)
	}
	reloaded := newTestMountStateFrom(t, client)
	if _, ok := reloaded.GetMount(mnt, cluster); ok {
		t.Fatal("teardown left mount state behind")
	}
	if err := msB.EnsureStageVolume(info, "vol-c"); err != nil {
		t.Fatalf("stage after teardown completed: %v", err)
	}
}

func TestMountStateNonLastReleaseDoesNotFenceStage(t *testing.T) {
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
		mnt     = "/mnt/shared-release"
		cluster = "cluster-shared-release"
	)
	info := &MountInfo{MntPath: mnt, ClusterID: cluster, FSPath: "/data", MasterAddrs: "m1:8995"}
	if err := msA.AddMount(info); err != nil {
		t.Fatalf("AddMount: %v", err)
	}
	if err := msA.AddVolume(mnt, cluster, "vol-a"); err != nil {
		t.Fatalf("AddVolume vol-a: %v", err)
	}
	if err := msA.AddVolume(mnt, cluster, "vol-b"); err != nil {
		t.Fatalf("AddVolume vol-b: %v", err)
	}
	cleanup, claim, err := msA.ReleaseVolumeForTeardown(mnt, cluster, "vol-a")
	if err != nil {
		t.Fatalf("ReleaseVolumeForTeardown: %v", err)
	}
	if cleanup || claim != "" {
		t.Fatalf("shared release = (cleanup=%v, claim=%q), want no teardown fence", cleanup, claim)
	}
	if err := msB.EnsureStageVolume(info, "vol-c"); err != nil {
		t.Fatalf("EnsureStageVolume while shared reference remains: %v", err)
	}
}

func TestMountStateRemoveIfClaimedRejectsStaleToken(t *testing.T) {
	ms := newTestMountState(t)
	const (
		mnt     = "/mnt/claim-fence"
		cluster = "cluster-claim"
	)
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster}); err != nil {
		t.Fatalf("AddMount: %v", err)
	}
	if err := ms.AddVolume(mnt, cluster, "vol-a"); err != nil {
		t.Fatalf("AddVolume: %v", err)
	}
	cleanup, claim, err := ms.ReleaseVolumeForTeardown(mnt, cluster, "vol-a")
	if err != nil {
		t.Fatalf("ReleaseVolumeForTeardown: %v", err)
	}
	if !cleanup || claim == "" {
		t.Fatalf("last release = (cleanup=%v, claim=%q), want teardown claim", cleanup, claim)
	}
	if err := ms.RemoveMountIfClaimed(mnt, cluster, claim+"-stale"); !errors.Is(err, errMountTeardownFenced) {
		t.Fatalf("RemoveMountIfClaimed stale error = %v, want errMountTeardownFenced", err)
	}
	if _, ok := ms.GetMount(mnt, cluster); !ok {
		t.Fatal("stale teardown token removed mount state")
	}
	if err := ms.RemoveMountIfClaimed(mnt, cluster, claim); err != nil {
		t.Fatalf("RemoveMountIfClaimed current: %v", err)
	}
	if _, ok := ms.GetMount(mnt, cluster); ok {
		t.Fatal("current teardown token did not remove mount state")
	}
}
