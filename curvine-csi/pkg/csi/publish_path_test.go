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
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestTargetBindMatchesData(t *testing.T) {
	const (
		mnt    = "/mnt/curvine"
		target = "/var/lib/kubelet/pods/p/volumeDevices/target"
	)
	root := "1 0 8:1 / / rw shared:1 - ext4 /dev/sda rw\n" +
		fmt.Sprintf("41 1 0:42 / %s rw shared:2 - fuse.curvinefs curvine rw\n", mnt)
	cases := []struct {
		name      string
		data      string
		readOnly  bool
		wantMatch bool
	}{
		{
			name:      "matching rw bind",
			data:      root + fmt.Sprintf("42 1 0:42 /vol %s rw shared:3 - fuse.curvinefs curvine rw\n", target),
			wantMatch: true,
		},
		{
			name:      "read-only mismatch",
			data:      root + fmt.Sprintf("42 1 0:42 /vol %s rw shared:3 - fuse.curvinefs curvine rw\n", target),
			readOnly:  true,
			wantMatch: false,
		},
		{
			name:      "matching read-only bind",
			data:      root + fmt.Sprintf("42 1 0:42 /vol %s ro,relatime shared:3 - fuse.curvinefs curvine rw\n", target),
			readOnly:  true,
			wantMatch: true,
		},
		{
			name:      "wrong sub-path",
			data:      root + fmt.Sprintf("42 1 0:42 /other %s rw shared:3 - fuse.curvinefs curvine rw\n", target),
			wantMatch: false,
		},
		{
			name:      "stale bind to a restaged FUSE device",
			data:      root + fmt.Sprintf("42 1 0:43 /vol %s rw shared:3 - fuse.curvinefs curvine rw\n", target),
			wantMatch: false,
		},
		{
			name: "stacked bind layers",
			data: root +
				fmt.Sprintf("42 1 0:42 /vol %s rw shared:3 - fuse.curvinefs curvine rw\n", target) +
				fmt.Sprintf("43 1 0:42 /vol %s rw shared:4 - fuse.curvinefs curvine rw\n", target),
			wantMatch: false,
		},
		{
			name:      "target not mounted",
			data:      root,
			wantMatch: false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := targetBindMatchesData([]byte(tc.data), target, mnt, "/vol", tc.readOnly)
			if err != nil {
				t.Fatalf("targetBindMatchesData: %v", err)
			}
			if got != tc.wantMatch {
				t.Fatalf("targetBindMatchesData = %v, want %v", got, tc.wantMatch)
			}
		})
	}
}

func TestNodePublishReusesMatchingHealthyTarget(t *testing.T) {
	const (
		volume = "vol-idempotent-publish"
		master = "m1:8995"
		fsPath = "/data"
	)
	env := newPublishTestEnv(t, volume, fsPath, master)
	target := filepath.Join(t.TempDir(), "target")

	var (
		matcherCalls atomic.Int32
		unmountCalls atomic.Int32
		mkdirCalls   atomic.Int32
		bindCalls    atomic.Int32
	)
	env.n.targetBindMatchesFn = func(targetPath, mntPath, expectedRoot string, readOnly bool) (bool, error) {
		matcherCalls.Add(1)
		if targetPath != target {
			t.Errorf("targetBindMatches target = %q, want %q", targetPath, target)
		}
		if mntPath != env.mnt {
			t.Errorf("targetBindMatches mntPath = %q, want %q", mntPath, env.mnt)
		}
		if expectedRoot != "/vol" {
			t.Errorf("targetBindMatches root = %q, want /vol", expectedRoot)
		}
		if readOnly {
			t.Error("targetBindMatches readOnly = true, want false")
		}
		return true, nil
	}
	env.n.mountedInTable = func(string) (bool, error) {
		t.Error("mountedInTable called for an already-matching target")
		return false, nil
	}
	env.n.lazyUnmount = func(string) error {
		unmountCalls.Add(1)
		return nil
	}
	env.n.mkdirAllFn = func(string, os.FileMode) error {
		mkdirCalls.Add(1)
		return nil
	}
	env.n.bindMountFn = func(context.Context, string, string, bool) error {
		bindCalls.Add(1)
		return fmt.Errorf("bind must not be called for a matching target")
	}

	if _, err := env.n.NodePublishVolume(context.Background(), publishRequest(
		volume, target,
		map[string]string{"master-addrs": master, "fs-path": fsPath, "curvine-path": "/data/vol"},
	)); err != nil {
		t.Fatalf("NodePublishVolume: %v", err)
	}
	if got := matcherCalls.Load(); got != 1 {
		t.Fatalf("targetBindMatches calls = %d, want 1", got)
	}
	if got := unmountCalls.Load(); got != 0 {
		t.Fatalf("lazyUnmount calls = %d, want 0 for matching target", got)
	}
	if got := mkdirCalls.Load(); got != 0 {
		t.Fatalf("mkdir calls = %d, want 0 for matching target", got)
	}
	if got := bindCalls.Load(); got != 0 {
		t.Fatalf("bind calls = %d, want 0 for matching target", got)
	}
	mount, ok := env.ms.GetMount(env.mnt, env.clusterID)
	if !ok {
		t.Fatal("mount state missing after publish")
	}
	if mount.RefCount != 1 || len(mount.Volumes) != 1 || mount.Volumes[0] != volume {
		t.Fatalf("mount state = %+v, want refcount 1 with volume %q", mount, volume)
	}
	if len(mount.StageVolumes) != 0 {
		t.Fatalf("stage volumes = %v, want promoted", mount.StageVolumes)
	}
}

func TestNodePublishCanceledRetryKeepsMatchingTarget(t *testing.T) {
	const (
		volume = "vol-canceled-retry"
		master = "m1:8995"
		fsPath = "/data"
	)
	env := newPublishTestEnv(t, volume, fsPath, master)
	target := filepath.Join(t.TempDir(), "target")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var unmountCalls atomic.Int32
	env.n.targetBindMatchesFn = func(string, string, string, bool) (bool, error) {
		cancel()
		return true, nil
	}
	env.n.lazyUnmount = func(string) error {
		unmountCalls.Add(1)
		return nil
	}
	env.n.bindMountFn = func(context.Context, string, string, bool) error {
		t.Error("bind called for matching target")
		return nil
	}

	_, err := env.n.NodePublishVolume(ctx, publishRequest(
		volume, target,
		map[string]string{"master-addrs": master, "fs-path": fsPath, "curvine-path": "/data/vol"},
	))
	if status.Code(err) != codes.Canceled {
		t.Fatalf("NodePublishVolume error code = %v, want Canceled (err=%v)", status.Code(err), err)
	}
	if got := unmountCalls.Load(); got != 0 {
		t.Fatalf("lazyUnmount calls = %d, want 0; existing published target must survive canceled retry", got)
	}
}

func TestNodePublishReplacesMismatchedReadOnlyTarget(t *testing.T) {
	const (
		volume = "vol-readonly-rebind"
		master = "m1:8995"
		fsPath = "/data"
	)
	env := newPublishTestEnv(t, volume, fsPath, master)
	target := filepath.Join(t.TempDir(), "target")
	var (
		mounted      = true
		unmountCalls atomic.Int32
		bindCalls    atomic.Int32
	)
	env.n.targetBindMatchesFn = func(_ string, _ string, _ string, readOnly bool) (bool, error) {
		if !readOnly {
			t.Error("targetBindMatches readOnly = false, want true")
		}
		return false, nil
	}
	env.n.mountedInTable = func(string) (bool, error) { return mounted, nil }
	env.n.lazyUnmount = func(string) error {
		unmountCalls.Add(1)
		mounted = false
		return nil
	}
	env.n.mkdirAllFn = func(path string, perm os.FileMode) error { return os.MkdirAll(path, perm) }
	env.n.bindMountFn = func(_ context.Context, _ string, _ string, readOnly bool) error {
		bindCalls.Add(1)
		if !readOnly {
			t.Error("bind readOnly = false, want true")
		}
		mounted = true
		return nil
	}

	req := publishRequest(
		volume, target,
		map[string]string{"master-addrs": master, "fs-path": fsPath, "curvine-path": "/data/vol"},
	)
	req.Readonly = true
	if _, err := env.n.NodePublishVolume(context.Background(), req); err != nil {
		t.Fatalf("NodePublishVolume: %v", err)
	}
	if got := unmountCalls.Load(); got != 1 {
		t.Fatalf("lazyUnmount calls = %d, want 1", got)
	}
	if got := bindCalls.Load(); got != 1 {
		t.Fatalf("bind calls = %d, want 1", got)
	}
}

func TestNodePublishStaleTargetDoesNotBlockUnpublish(t *testing.T) {
	const (
		volume = "vol-stalled-target"
		master = "m1:8995"
		fsPath = "/data"
	)
	env := newPublishTestEnv(t, volume, fsPath, master)
	target := filepath.Join(t.TempDir(), "target")

	var (
		mu           sync.Mutex
		mounted      = true
		cleared      = make(chan struct{})
		clearOnce    sync.Once
		unmountCalls atomic.Int32
		bindCalls    atomic.Int32
		mkdirStarted = make(chan struct{}, 1)
	)
	env.n.targetBindMatchesFn = func(string, string, string, bool) (bool, error) { return false, nil }
	env.n.mountedInTable = func(string) (bool, error) {
		mu.Lock()
		defer mu.Unlock()
		return mounted, nil
	}
	clearStale := func() {
		clearOnce.Do(func() { close(cleared) })
		mu.Lock()
		mounted = false
		mu.Unlock()
	}
	env.n.lazyUnmount = func(string) error {
		unmountCalls.Add(1)
		clearStale()
		return nil
	}
	env.n.mkdirAllFn = func(path string, perm os.FileMode) error {
		select {
		case mkdirStarted <- struct{}{}:
		default:
		}
		mu.Lock()
		stale := mounted
		mu.Unlock()
		if stale {
			// Reproduces mkdir blocking through an existing stale bind while the
			// target lock is held.
			select {
			case <-cleared:
			case <-time.After(2 * time.Second):
				return syscall.ENOTCONN
			}
		}
		return os.MkdirAll(path, perm)
	}
	env.n.bindMountFn = func(context.Context, string, string, bool) error {
		bindCalls.Add(1)
		mu.Lock()
		mounted = true
		mu.Unlock()
		return nil
	}

	publishDone := make(chan error, 1)
	go func() {
		_, err := env.n.NodePublishVolume(context.Background(), publishRequest(
			volume, target,
			map[string]string{"master-addrs": master, "fs-path": fsPath, "curvine-path": "/data/vol"},
		))
		publishDone <- err
	}()
	select {
	case <-mkdirStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("NodePublishVolume never reached target preparation")
	}

	unpublishDone := make(chan error, 1)
	go func() {
		_, err := env.n.NodeUnpublishVolume(context.Background(), &csipb.NodeUnpublishVolumeRequest{
			VolumeId:   volume,
			TargetPath: target,
		})
		unpublishDone <- err
	}()

	select {
	case err := <-publishDone:
		if err != nil {
			t.Fatalf("NodePublishVolume: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("NodePublishVolume blocked on stale target while holding target lock")
	}
	select {
	case err := <-unpublishDone:
		if err != nil {
			t.Fatalf("NodeUnpublishVolume: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("NodeUnpublishVolume blocked behind stalled stale target")
	}
	if got := bindCalls.Load(); got != 1 {
		t.Fatalf("bind calls = %d, want 1", got)
	}
	if got := unmountCalls.Load(); got != 2 {
		t.Fatalf("lazyUnmount calls = %d, want 2 (stale cleanup + unpublish)", got)
	}
}

func TestNodeUnpublishRemovesStackedBindLayers(t *testing.T) {
	target := "/stacked/target"
	layers := 2
	calls := 0
	n := &nodeService{publishOps: newTestPublishOps(t),
		mountedInTable: func(string) (bool, error) { return layers > 0, nil },
		lazyUnmount: func(string) error {
			calls++
			layers--
			return nil
		},
	}

	req := &csipb.NodeUnpublishVolumeRequest{VolumeId: "vol-1", TargetPath: target}
	if _, err := n.NodeUnpublishVolume(context.Background(), req); err != nil {
		t.Fatalf("NodeUnpublishVolume: %v", err)
	}
	if calls != 2 {
		t.Fatalf("unmount calls = %d, want 2", calls)
	}
}

func TestNodePublishReplacesExistingBindBeforeBind(t *testing.T) {
	ms := newTestMountState(t)
	const (
		master   = "m1:8995"
		fsPath   = "/data"
		volumeID = "vol-rebind"
	)
	clusterID := GenerateClusterID(master)
	mnt := ComputeFuseMntPath(GenerateMountKeyWithFuseParams(master, fsPath, nil))
	if err := ms.AddMount(&MountInfo{
		MntPath: mnt, ClusterID: clusterID, FSPath: fsPath, MasterAddrs: master, FusePID: 11,
	}); err != nil {
		t.Fatal(err)
	}
	if err := ms.AddStageVolume(mnt, clusterID, volumeID); err != nil {
		t.Fatal(err)
	}
	fm := newSeamFuseManager(ms)
	key := getProcessKey(mnt, clusterID)
	fm.processes[key] = &FuseProcess{MntPath: mnt, ClusterID: clusterID, PID: 11, StartTime: "11"}
	fm.processAliveFn = func(pid int) bool { return pid == 11 }
	fm.mountedInTable = func(string) (bool, error) { return true, nil }
	fm.probeMountRootFn = func(string) error { return nil }
	fm.killPIDFn = func(int) error { return nil }

	existingDir := t.TempDir()
	var order []string
	n := &nodeService{publishOps: newTestPublishOps(t),
		mountState:  ms,
		fuseManager: fm,
		statPathFn: func(string) (os.FileInfo, error) {
			return os.Stat(existingDir)
		},
		mkdirAllFn: func(path string, perm os.FileMode) error {
			return os.MkdirAll(path, perm)
		},
	}
	target := filepath.Join(t.TempDir(), "target")
	remainingLayers := 1
	n.mountedInTable = func(p string) (bool, error) { return p == target && remainingLayers > 0, nil }
	n.lazyUnmount = func(p string) error {
		order = append(order, "unmount")
		remainingLayers--
		return nil
	}
	n.bindMountFn = func(context.Context, string, string, bool) error {
		order = append(order, "bind")
		return nil
	}

	if _, err := n.NodePublishVolume(context.Background(), publishRequest(
		volumeID, target,
		map[string]string{"master-addrs": master, "fs-path": fsPath, "curvine-path": "/data/vol"},
	)); err != nil {
		t.Fatalf("NodePublishVolume: %v", err)
	}
	if len(order) != 2 || order[0] != "unmount" || order[1] != "bind" {
		t.Fatalf("publish steps = %v, want existing bind removed before bind", order)
	}
	if mount, ok := ms.GetMount(mnt, clusterID); !ok || mount.RefCount != 1 {
		t.Fatalf("mount state after publish = %+v ok=%v, want refcount 1", mount, ok)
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

	n := &nodeService{publishOps: newTestPublishOps(t)}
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

func TestNodePublishClearsStaleTargetBindBeforeMkdir(t *testing.T) {
	ms := newTestMountState(t)
	const (
		master = "m1:8995"
		fsPath = "/data"
		volume = "vol-stale-target"
	)
	clusterID := GenerateClusterID(master)
	mnt := ComputeFuseMntPath(GenerateMountKeyWithFuseParams(master, fsPath, nil))
	if err := ms.AddMount(&MountInfo{
		MntPath: mnt, ClusterID: clusterID, FSPath: fsPath, MasterAddrs: master, FusePID: 11,
		StageVolumes: []string{volume},
	}); err != nil {
		t.Fatal(err)
	}
	fm := newSeamFuseManager(ms)
	key := getProcessKey(mnt, clusterID)
	fm.processes[key] = &FuseProcess{MntPath: mnt, ClusterID: clusterID, PID: 11, StartTime: "11"}
	fm.processAliveFn = func(pid int) bool { return pid == 11 }
	fm.mountedInTable = func(string) (bool, error) { return true, nil }
	fm.probeMountRootFn = func(string) error { return nil }

	existingDir := t.TempDir()
	target := filepath.Join(t.TempDir(), "target")
	var stateMu sync.Mutex
	staleBind := true
	var unmountCalls atomic.Int32

	n := &nodeService{publishOps: newTestPublishOps(t),
		mountState:  ms,
		fuseManager: fm,
		statPathFn:  func(string) (os.FileInfo, error) { return os.Stat(existingDir) },
		mkdirAllFn: func(path string, perm os.FileMode) error {
			stateMu.Lock()
			stale := staleBind
			stateMu.Unlock()
			if stale {
				return syscall.ENOTCONN
			}
			return os.MkdirAll(path, perm)
		},
		mountedInTable: func(string) (bool, error) {
			stateMu.Lock()
			defer stateMu.Unlock()
			return staleBind, nil
		},
		lazyUnmount: func(string) error {
			unmountCalls.Add(1)
			stateMu.Lock()
			staleBind = false
			stateMu.Unlock()
			return nil
		},
		bindMountFn: func(context.Context, string, string, bool) error { return nil },
	}

	if _, err := n.NodePublishVolume(context.Background(), publishRequest(
		volume, target,
		map[string]string{"master-addrs": master, "fs-path": fsPath, "curvine-path": "/data/stale"},
	)); err != nil {
		t.Fatalf("NodePublishVolume: %v", err)
	}
	if got := unmountCalls.Load(); got == 0 {
		t.Fatal("stale target bind was not detached before creating the target directory")
	}
}

func TestNodePublishSourceSymlinkUsesResolvedMountRoot(t *testing.T) {
	t.Setenv(EnvFuseStagingBaseDir, t.TempDir())
	const (
		volume = "vol-source-symlink"
		master = "m1:8995"
		fsPath = "/data"
	)
	env := newPublishTestEnv(t, volume, fsPath, master)
	if err := os.MkdirAll(filepath.Join(env.mnt, "real-vol"), 0750); err != nil {
		t.Fatalf("MkdirAll real-vol: %v", err)
	}
	if err := os.Symlink("real-vol", filepath.Join(env.mnt, "vol-link")); err != nil {
		t.Fatalf("Symlink vol-link: %v", err)
	}
	target := filepath.Join(t.TempDir(), "target")

	var gotRoot string
	env.n.targetBindMatchesFn = func(_, mntPath, expectedRoot string, readOnly bool) (bool, error) {
		if mntPath != env.mnt {
			t.Errorf("targetBindMatches mntPath = %q, want %q", mntPath, env.mnt)
		}
		if readOnly {
			t.Error("targetBindMatches readOnly = true, want false")
		}
		gotRoot = expectedRoot
		return true, nil
	}
	env.n.statPathFn = func(path string) (os.FileInfo, error) { return os.Stat(path) }
	env.n.mountedInTable = func(string) (bool, error) {
		t.Error("mountedInTable called for a matching target")
		return false, nil
	}
	env.n.lazyUnmount = func(string) error {
		t.Error("lazyUnmount called for an identical publish of a source symlink")
		return nil
	}
	env.n.mkdirAllFn = func(path string, perm os.FileMode) error {
		t.Error("mkdirAll called for an identical publish of a source symlink")
		return nil
	}
	env.n.bindMountFn = func(context.Context, string, string, bool) error {
		t.Error("bind called for an identical publish of a source symlink")
		return nil
	}

	if _, err := env.n.NodePublishVolume(context.Background(), publishRequest(
		volume, target,
		map[string]string{"master-addrs": master, "fs-path": fsPath, "curvine-path": "/data/vol-link"},
	)); err != nil {
		t.Fatalf("NodePublishVolume: %v", err)
	}
	if gotRoot != "/real-vol" {
		t.Fatalf("expected target root = %q, want /real-vol", gotRoot)
	}
	mount, ok := env.ms.GetMount(env.mnt, env.clusterID)
	if !ok || !containsVolume(mount.Volumes, volume) {
		t.Fatalf("mount after publish = %+v ok=%v, want published volume", mount, ok)
	}
}

func TestNodePublishSourceSymlinkOutsideMountRejected(t *testing.T) {
	t.Setenv(EnvFuseStagingBaseDir, t.TempDir())
	const (
		volume = "vol-source-escape"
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
	env.n.targetBindMatchesFn = func(string, string, string, bool) (bool, error) {
		matcherCalls.Add(1)
		return false, nil
	}
	env.n.statPathFn = func(path string) (os.FileInfo, error) { return os.Stat(path) }
	env.n.bindMountFn = func(context.Context, string, string, bool) error {
		bindCalls.Add(1)
		return nil
	}

	_, err := env.n.NodePublishVolume(context.Background(), publishRequest(
		volume, target,
		map[string]string{"master-addrs": master, "fs-path": fsPath, "curvine-path": "/data/escape"},
	))
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("NodePublishVolume error code = %v, want InvalidArgument (err=%v)", status.Code(err), err)
	}
	if got := matcherCalls.Load(); got != 0 {
		t.Fatalf("targetBindMatches calls = %d, want 0 for escaping symlink", got)
	}
	if got := bindCalls.Load(); got != 0 {
		t.Fatalf("bind calls = %d, want 0 for escaping symlink", got)
	}
}

func TestEnsurePublishSubPathUsesPinnedRootAfterPathReuse(t *testing.T) {
	oldRoot := filepath.Join(t.TempDir(), "mount")
	if err := os.MkdirAll(oldRoot, 0750); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	fd, err := openMountRootHandle(oldRoot)
	if err != nil {
		t.Fatalf("openMountRootHandle = (fd=%d err=%v)", fd, err)
	}
	state := publishMountState{rootFd: fd}
	defer state.closePinnedRoot()

	movedRoot := filepath.Join(t.TempDir(), "detached-mount")
	if err := os.Rename(oldRoot, movedRoot); err != nil {
		t.Fatalf("Rename detached root: %v", err)
	}
	if err := os.MkdirAll(oldRoot, 0750); err != nil {
		t.Fatalf("MkdirAll reused path: %v", err)
	}
	hostSubPath := filepath.Join(oldRoot, "vol")
	n := &nodeService{publishOps: newTestPublishOps(t)}
	if err := n.ensurePublishSubPath(oldRoot, hostSubPath, state.rootFd, 0750); err != nil {
		t.Fatalf("ensurePublishSubPath: %v", err)
	}
	if info, err := os.Stat(filepath.Join(movedRoot, "vol")); err != nil || !info.IsDir() {
		t.Fatalf("pinned root did not receive sub-path: info=%v err=%v", info, err)
	}
	if _, err := os.Stat(filepath.Join(oldRoot, "vol")); !os.IsNotExist(err) {
		t.Fatalf("reused pathname received sub-path creation: %v", err)
	}
}

func TestNodePublishBlockedSubPathTimesOutAndReleasesLock(t *testing.T) {
	ms := newTestMountState(t)
	const (
		master   = "m1:8995"
		fsPath   = "/data"
		volumeID = "vol-timeout-publish"
	)
	clusterID := GenerateClusterID(master)
	mnt := ComputeFuseMntPath(GenerateMountKeyWithFuseParams(master, fsPath, nil))
	if err := ms.AddMount(&MountInfo{
		MntPath: mnt, ClusterID: clusterID, FSPath: fsPath, MasterAddrs: master, FusePID: 11,
	}); err != nil {
		t.Fatal(err)
	}
	if err := ms.AddStageVolume(mnt, clusterID, volumeID); err != nil {
		t.Fatal(err)
	}
	fm := newSeamFuseManager(ms)
	key := getProcessKey(mnt, clusterID)
	fm.processes[key] = &FuseProcess{MntPath: mnt, ClusterID: clusterID, PID: 11, StartTime: "11"}
	fm.processAliveFn = func(pid int) bool { return pid == 11 }
	fm.mountedInTable = func(string) (bool, error) { return true, nil }
	fm.probeMountRootFn = func(string) error { return nil }
	fm.killPIDFn = func(int) error { return nil }

	existingDir := t.TempDir()
	statStarted := make(chan struct{})
	releaseStat := make(chan struct{})
	var statOnce sync.Once
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseStat) }) }
	defer release()
	var bindCalls atomic.Int32
	n := &nodeService{publishOps: newTestPublishOps(t),
		mountState:     ms,
		fuseManager:    fm,
		subPathTimeout: 50 * time.Millisecond,
		statPathFn: func(string) (os.FileInfo, error) {
			statOnce.Do(func() { close(statStarted) })
			<-releaseStat
			return os.Stat(existingDir)
		},
		mkdirAllFn: func(path string, perm os.FileMode) error {
			return os.MkdirAll(path, perm)
		},
		bindMountFn: func(context.Context, string, string, bool) error {
			bindCalls.Add(1)
			return nil
		},
		lazyUnmount: func(string) error { return nil },
	}
	target := filepath.Join(t.TempDir(), "target")
	publishDone := make(chan error, 1)
	go func() {
		_, err := n.NodePublishVolume(context.Background(), publishRequest(
			volumeID, target,
			map[string]string{"master-addrs": master, "fs-path": fsPath, "curvine-path": "/data/vol"},
		))
		publishDone <- err
	}()
	select {
	case <-statStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("NodePublishVolume did not reach the blocked sub-path lookup")
	}
	select {
	case err := <-publishDone:
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("timed-out NodePublishVolume error code = %v, want Unavailable (err=%v)", status.Code(err), err)
		}
	case <-time.After(2 * time.Second):
		release()
		t.Fatal("blocked sub-path lookup did not time out")
	}

	unstageDone := make(chan error, 1)
	go func() {
		_, err := n.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: volumeID})
		unstageDone <- err
	}()
	select {
	case err := <-unstageDone:
		if err != nil {
			release()
			t.Fatalf("NodeUnstageVolume after timed-out publish: %v", err)
		}
	case <-time.After(2 * time.Second):
		release()
		t.Fatal("NodeUnstageVolume did not acquire the lock after the publish timed out")
	}
	release()

	if got := bindCalls.Load(); got != 0 {
		t.Fatalf("bind mount called %d time(s) after a timed-out lookup, want 0", got)
	}
	if _, ok := ms.GetMount(mnt, clusterID); ok {
		t.Fatal("unstage left mount state behind after timed-out publish")
	}
}

func TestOpenPublishFallbackWhenOpenat2Unsupported(t *testing.T) {
	for _, unsupportedErr := range []error{unix.ENOSYS, unix.EOPNOTSUPP} {
		t.Run(unsupportedErr.Error(), func(t *testing.T) {
			stubOpenat2Unsupported(t, unsupportedErr)

			mntPath := filepath.Join(t.TempDir(), "mount")
			if err := os.MkdirAll(filepath.Join(mntPath, "real"), 0750); err != nil {
				t.Fatalf("MkdirAll: %v", err)
			}
			hostSubPath := filepath.Join(mntPath, "real", "child")

			rootFd, err := openMountRootHandle(mntPath)
			if err != nil {
				t.Fatalf("openMountRootHandle: %v", err)
			}
			defer unix.Close(rootFd)

			n := &nodeService{publishOps: newTestPublishOps(t)}
			if err := n.ensurePublishSubPath(mntPath, hostSubPath, rootFd, 0750); err != nil {
				t.Fatalf("ensurePublishSubPath: %v", err)
			}
			if info, err := os.Stat(filepath.Join(mntPath, "real", "child")); err != nil || !info.IsDir() {
				t.Fatalf("fallback mkdir did not create sub-path: info=%v err=%v", info, err)
			}

			source, err := n.openPinnedPublishSource(mntPath, hostSubPath, rootFd)
			if err != nil {
				t.Fatalf("openPinnedPublishSource: %v", err)
			}
			defer source.release()
			if !source.pinned() {
				t.Fatal("handle-relative fallback publish source did not report a pinned fd")
			}
			if got := source.bindPath(); !strings.HasPrefix(got, "/proc/") {
				t.Fatalf("fallback bind path = %q, want pinned /proc fd path", got)
			}
			if source.root != "/real/child" {
				t.Fatalf("fallback source root = %q, want /real/child", source.root)
			}
		})
	}
}

func TestOpenPublishFallbackRejectsEscapingSymlinkWhenOpenat2Unsupported(t *testing.T) {
	stubOpenat2Unsupported(t, unix.ENOSYS)

	mntPath := filepath.Join(t.TempDir(), "mount")
	outside := filepath.Join(t.TempDir(), "outside")
	if err := os.MkdirAll(mntPath, 0750); err != nil {
		t.Fatalf("MkdirAll mount: %v", err)
	}
	if err := os.MkdirAll(outside, 0750); err != nil {
		t.Fatalf("MkdirAll outside: %v", err)
	}
	if err := os.Symlink(outside, filepath.Join(mntPath, "escape")); err != nil {
		t.Fatalf("Symlink: %v", err)
	}
	hostSubPath := filepath.Join(mntPath, "escape", "new")

	rootFd, err := openMountRootHandle(mntPath)
	if err != nil {
		t.Fatalf("openMountRootHandle: %v", err)
	}
	defer unix.Close(rootFd)

	n := &nodeService{publishOps: newTestPublishOps(t)}
	if err := n.ensurePublishSubPath(mntPath, hostSubPath, rootFd, 0750); !errors.Is(err, errBindSourceOutsideMount) {
		t.Fatalf("ensurePublishSubPath error = %v, want errBindSourceOutsideMount", err)
	}
	if _, err := os.Stat(filepath.Join(outside, "new")); !os.IsNotExist(err) {
		t.Fatalf("fallback mkdir created directory outside mount: %v", err)
	}
	if _, err := n.openPinnedPublishSource(mntPath, hostSubPath, rootFd); !errors.Is(err, errBindSourceOutsideMount) {
		t.Fatalf("openPinnedPublishSource error = %v, want errBindSourceOutsideMount", err)
	}
}

func TestOpenPublishFallbackRejectsInMountSymlinkWhenOpenat2Unsupported(t *testing.T) {
	stubOpenat2Unsupported(t, unix.ENOSYS)

	mntPath := filepath.Join(t.TempDir(), "mount")
	if err := os.MkdirAll(filepath.Join(mntPath, "real"), 0750); err != nil {
		t.Fatalf("MkdirAll real: %v", err)
	}
	if err := os.Symlink("real", filepath.Join(mntPath, "alias")); err != nil {
		t.Fatalf("Symlink alias: %v", err)
	}
	hostSubPath := filepath.Join(mntPath, "alias", "child")

	rootFd, err := openMountRootHandle(mntPath)
	if err != nil {
		t.Fatalf("openMountRootHandle: %v", err)
	}
	defer unix.Close(rootFd)

	n := &nodeService{publishOps: newTestPublishOps(t)}
	if err := n.ensurePublishSubPath(mntPath, hostSubPath, rootFd, 0750); !errors.Is(err, errBindSourceOutsideMount) {
		t.Fatalf("ensurePublishSubPath error = %v, want errBindSourceOutsideMount", err)
	}
	if _, err := os.Stat(filepath.Join(mntPath, "real", "child")); !os.IsNotExist(err) {
		t.Fatalf("fallback mkdir followed an in-mount symlink: %v", err)
	}
	if _, err := n.openPinnedPublishSource(mntPath, hostSubPath, rootFd); !errors.Is(err, errBindSourceOutsideMount) {
		t.Fatalf("openPinnedPublishSource error = %v, want errBindSourceOutsideMount", err)
	}
}

func TestSharedSubPathWorkerKeepsDuplicatedRootAfterCallerReturns(t *testing.T) {
	if _, err := os.Stat("/proc/self/fd"); err != nil {
		t.Skip("/proc/self/fd unavailable")
	}
	root := filepath.Join(t.TempDir(), "mount")
	other := filepath.Join(t.TempDir(), "other")
	if err := os.MkdirAll(root, 0750); err != nil {
		t.Fatalf("MkdirAll root: %v", err)
	}
	if err := os.MkdirAll(other, 0750); err != nil {
		t.Fatalf("MkdirAll other: %v", err)
	}
	rootFd, err := openMountRootHandle(root)
	if err != nil {
		t.Fatalf("openMountRootHandle: %v", err)
	}
	var closedRoot, closedRecycled bool
	recycled := -1
	defer func() {
		if !closedRoot {
			_ = unix.Close(rootFd)
		}
		if recycled >= 0 && !closedRecycled {
			_ = unix.Close(recycled)
		}
	}()

	n := &nodeService{publishOps: newTestPublishOps(t), subPathTimeout: 30 * time.Millisecond}
	entered := make(chan int, 1)
	releaseWorker := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseWorker) }) }
	defer release()
	workerResult := make(chan error, 1)
	done := make(chan error, 1)
	go func() {
		done <- n.runSubPathOpWithRoot(context.Background(), "mount-key", 1, "mkdir-all", "/mount/vol", rootFd, func(workerFd int) error {
			entered <- workerFd
			<-releaseWorker
			info, err := os.Stat(procFDPath(workerFd))
			if err != nil {
				workerResult <- err
				return err
			}
			rootInfo, err := os.Stat(root)
			if err != nil {
				workerResult <- err
				return err
			}
			if !os.SameFile(rootInfo, info) {
				err := fmt.Errorf("worker fd %d no longer refers to mount root", workerFd)
				workerResult <- err
				return err
			}
			err = unix.Mkdirat(workerFd, "vol", 0750)
			workerResult <- err
			return err
		})
	}()

	var workerFd int
	select {
	case workerFd = <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("shared sub-path worker did not start")
	}
	select {
	case err := <-done:
		if !errors.Is(err, errSubPathOperationTimeout) {
			t.Fatalf("runSubPathOpWithRoot error = %v, want timeout", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("runSubPathOpWithRoot did not time out")
	}
	if workerFd == rootFd {
		t.Fatalf("worker reused caller root fd %d", rootFd)
	}
	if err := unix.Close(rootFd); err != nil {
		t.Fatalf("close caller root fd: %v", err)
	}
	closedRoot = true
	for i := 0; i < 64; i++ {
		fd, openErr := openMountRootHandle(other)
		if openErr != nil {
			t.Fatalf("recycle caller fd: %v", openErr)
		}
		if fd == rootFd {
			recycled = fd
			break
		}
		_ = unix.Close(fd)
	}
	if recycled < 0 {
		t.Fatal("could not recycle caller root fd number")
	}
	release()
	if err := <-workerResult; err != nil {
		t.Fatalf("shared sub-path worker: %v", err)
	}
	waitSubPathOpsEmpty(t, n)
	if info, err := os.Stat(filepath.Join(root, "vol")); err != nil || !info.IsDir() {
		t.Fatalf("worker did not create directory under pinned root: info=%v err=%v", info, err)
	}
	if _, err := os.Stat(filepath.Join(other, "vol")); !os.IsNotExist(err) {
		t.Fatalf("worker created directory under recycled path: %v", err)
	}
	if err := unix.Fstat(workerFd, &unix.Stat_t{}); !errors.Is(err, unix.EBADF) {
		t.Fatalf("worker root fd after completion = %v, want EBADF", err)
	}
	if err := unix.Close(recycled); err != nil {
		t.Fatalf("close recycled fd: %v", err)
	}
	closedRecycled = true
}

func TestSharedPublishSourceWorkerKeepsDuplicatedRootAfterCallerReturns(t *testing.T) {
	if _, err := os.Stat("/proc/self/fd"); err != nil {
		t.Skip("/proc/self/fd unavailable")
	}
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "vol"), 0750); err != nil {
		t.Fatalf("MkdirAll source: %v", err)
	}
	other := filepath.Join(t.TempDir(), "other")
	if err := os.MkdirAll(other, 0750); err != nil {
		t.Fatalf("MkdirAll other: %v", err)
	}
	rootFd, err := openMountRootHandle(root)
	if err != nil {
		t.Fatalf("openMountRootHandle: %v", err)
	}
	var closedRoot, closedRecycled bool
	recycled := -1
	defer func() {
		if !closedRoot {
			_ = unix.Close(rootFd)
		}
		if recycled >= 0 && !closedRecycled {
			_ = unix.Close(recycled)
		}
	}()

	n := &nodeService{publishOps: newTestPublishOps(t), subPathTimeout: 30 * time.Millisecond}
	entered := make(chan int, 1)
	releaseWorker := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseWorker) }) }
	defer release()
	workerResult := make(chan error, 1)
	observedSource := make(chan *publishSource, 1)
	done := make(chan error, 1)
	go func() {
		_, err := n.runPublishSourceOpWithRoot(context.Background(), "mount-key", 1, "resolve", "/vol", rootFd, func(workerFd int) (*publishSource, error) {
			entered <- workerFd
			<-releaseWorker
			info, err := os.Stat(procFDPath(workerFd))
			if err != nil {
				workerResult <- err
				return nil, err
			}
			rootInfo, err := os.Stat(root)
			if err != nil {
				workerResult <- err
				return nil, err
			}
			if !os.SameFile(rootInfo, info) {
				err := fmt.Errorf("worker fd %d no longer refers to mount root", workerFd)
				workerResult <- err
				return nil, err
			}
			srcFd, resolvedRoot, err := openPublishSourceBeneath(workerFd, "vol")
			if err != nil {
				workerResult <- err
				return nil, err
			}
			if resolvedRoot != "/vol" {
				_ = unix.Close(srcFd)
				err := fmt.Errorf("resolved root = %q, want /vol", resolvedRoot)
				workerResult <- err
				return nil, err
			}
			source := newPinnedPublishSource(srcFd, resolvedRoot)
			observedSource <- source
			workerResult <- nil
			return source, nil
		})
		done <- err
	}()

	var workerFd int
	select {
	case workerFd = <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("shared publish source worker did not start")
	}
	select {
	case err := <-done:
		if !errors.Is(err, errSubPathOperationTimeout) {
			t.Fatalf("runPublishSourceOpWithRoot error = %v, want timeout", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("runPublishSourceOpWithRoot did not time out")
	}
	if workerFd == rootFd {
		t.Fatalf("worker reused caller root fd %d", rootFd)
	}
	if err := unix.Close(rootFd); err != nil {
		t.Fatalf("close caller root fd: %v", err)
	}
	closedRoot = true
	for i := 0; i < 64; i++ {
		fd, openErr := openMountRootHandle(other)
		if openErr != nil {
			t.Fatalf("recycle caller fd: %v", openErr)
		}
		if fd == rootFd {
			recycled = fd
			break
		}
		_ = unix.Close(fd)
	}
	if recycled < 0 {
		t.Fatal("could not recycle caller root fd number")
	}
	release()
	if err := <-workerResult; err != nil {
		t.Fatalf("shared publish source worker: %v", err)
	}
	waitSubPathOpsEmpty(t, n)
	source := <-observedSource
	if source.pinned() {
		t.Fatal("abandoned source handle stayed pinned after worker completion")
	}
	if source.bindPath() != "" {
		t.Fatalf("abandoned source bindPath = %q, want empty", source.bindPath())
	}
	if err := unix.Fstat(workerFd, &unix.Stat_t{}); !errors.Is(err, unix.EBADF) {
		t.Fatalf("worker root fd after completion = %v, want EBADF", err)
	}
	if err := unix.Close(recycled); err != nil {
		t.Fatalf("close recycled fd: %v", err)
	}
	closedRecycled = true
}

func TestPinMountRootRejectsMissingMountIDInProduction(t *testing.T) {
	dir := t.TempDir()
	var n nodeService
	fd, mountID, err := n.pinMountRoot(dir)
	if fd >= 0 {
		_ = unix.Close(fd)
	}
	if err == nil {
		t.Fatalf("pinMountRoot(%s) = (fd=%d id=%q), want error for non-mount path", dir, fd, mountID)
	}
	if fd != -1 || mountID != "" {
		t.Fatalf("rejected pinMountRoot result = (fd=%d id=%q), want (-1, \"\")", fd, mountID)
	}

	rootFd, err := openMountRootHandle(dir)
	if err != nil {
		t.Fatalf("openMountRootHandle: %v", err)
	}
	defer unix.Close(rootFd)
	if err := verifyPinnedMountRoot(rootFd, "", dir); !errors.Is(err, errStageOwnershipLost) {
		t.Fatalf("verifyPinnedMountRoot with empty mount ID = %v, want errStageOwnershipLost", err)
	}
}

func TestMountIDForPathResolvesSymlinkedStagingRootWithUnicodeWhitespace(t *testing.T) {
	base := t.TempDir()
	canonical := filepath.Join(base, "canonical\u00a02026")
	if err := os.MkdirAll(canonical, 0750); err != nil {
		t.Fatalf("MkdirAll canonical: %v", err)
	}
	alias := filepath.Join(base, "alias")
	if err := os.Symlink(filepath.Base(canonical), alias); err != nil {
		t.Fatalf("Symlink alias: %v", err)
	}
	canonicalMount := filepath.Join(canonical, "fuse-mount")
	target := filepath.Join(alias, "fuse-mount")
	data := []byte("1 0 0:1 / / rw - rootfs rootfs rw\n" +
		fmt.Sprintf("42 1 0:42 /subdir %s rw shared:7 - fuse.curvinefs curvine rw\n", canonicalMount))

	for _, path := range []string{canonicalMount, target} {
		got, err := mountIDForPathData(data, path)
		if err != nil {
			t.Fatalf("mountIDForPathData(%q): %v", path, err)
		}
		if got != "42" {
			t.Fatalf("mountIDForPathData(%q) = %q, want 42", path, got)
		}
	}
}

func TestMountIDForPathSelectsNewestStackedMountID(t *testing.T) {
	data := []byte("1 0 0:1 / / rw - rootfs rootfs rw\n" +
		"41 1 0:42 /a /target rw - fuse.curvinefs curvine rw\n" +
		"42 1 0:43 /b /target rw - fuse.curvinefs curvine rw\n")
	got, err := mountIDForPathData(data, "/target")
	if err != nil {
		t.Fatalf("mountIDForPathData: %v", err)
	}
	if got != "42" {
		t.Fatalf("mountIDForPathData = %q, want 42", got)
	}
	if got, err := mountIDForPathData(data, "/missing"); err != nil || got != "" {
		t.Fatalf("mountIDForPathData(/missing) = (%q, %v), want (\"\", nil)", got, err)
	}
}

func TestNodePublishRebindsPinValidationBeforePromotion(t *testing.T) {
	root := t.TempDir()
	t.Setenv(EnvCSILockDir, root)
	t.Setenv(EnvFuseStagingBaseDir, root)
	const (
		master = "m1:8995"
		fsPath = "/data"
	)
	ownerVolume := GenerateVolumeHandle(master, fsPath, "pvc-owner-pinned-revalidate")
	pendingVolume := GenerateVolumeHandle(master, fsPath, "pvc-pending-pinned-revalidate")
	existingDir := t.TempDir()
	var bindCalls atomic.Int32
	ms, _, n, mnt := newHealthySharedPublishNode(t, ownerVolume, master, fsPath,
		func(string) (os.FileInfo, error) { return os.Stat(existingDir) }, &bindCalls)
	clusterID := GenerateClusterID(master)
	target := filepath.Join(root, "target")
	var rollbackCalls atomic.Int32
	n.lazyUnmount = func(string) error {
		rollbackCalls.Add(1)
		return nil
	}
	var pinChanged atomic.Bool
	n.publishOps.(*testPublishOps).setVerify(func(int, string, string) error {
		if pinChanged.Load() {
			return fmt.Errorf("%w: pinned root mount id changed", errStageOwnershipLost)
		}
		return nil
	})
	n.bindMountFn = func(context.Context, string, string, bool) error {
		bindCalls.Add(1)
		pinChanged.Store(true)
		return nil
	}

	_, err := n.NodePublishVolume(context.Background(), publishRequest(
		pendingVolume, target,
		map[string]string{"master-addrs": master, "fs-path": fsPath, "curvine-path": "/data/pending"},
	))
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("NodePublishVolume error code = %v, want Unavailable (err=%v)", status.Code(err), err)
	}
	if got := bindCalls.Load(); got != 1 {
		t.Fatalf("bind calls = %d, want 1", got)
	}
	if got := rollbackCalls.Load(); got != 1 {
		t.Fatalf("rollback unmount calls = %d, want 1", got)
	}
	persisted, ok := newTestMountStateFrom(t, ms.client).GetMount(mnt, clusterID)
	if !ok {
		t.Fatal("shared mount disappeared after pinned identity mismatch")
	}
	if containsVolume(persisted.Volumes, pendingVolume) || containsVolume(persisted.StageVolumes, pendingVolume) {
		t.Fatalf("pinned identity mismatch retained pending ownership: %+v", persisted)
	}
	if !containsVolume(persisted.Volumes, ownerVolume) {
		t.Fatalf("owner reference lost after pinned identity mismatch: %+v", persisted)
	}
}

func TestRunSubPathOpSharesPendingWorkAcrossRetries(t *testing.T) {
	n := &nodeService{publishOps: newTestPublishOps(t), subPathTimeout: 25 * time.Millisecond}

	opErr := errors.New("sub-path operation completed")
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	var calls atomic.Int32
	const (
		scope      = "/mnt@cluster-1"
		generation = uint64(1)
	)
	blocked := func() error {
		if calls.Add(1) == 1 {
			started <- struct{}{}
		}
		<-release
		return opErr
	}

	if err := n.runSubPathOp(context.Background(), scope, generation, "stat", "/mnt/sub", blocked); !errors.Is(err, errSubPathOperationTimeout) {
		t.Fatalf("first runSubPathOp error = %v, want timeout", err)
	}
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("sub-path operation did not start")
	}

	otherDone := make(chan error, 1)
	go func() {
		otherDone <- n.runSubPathOp(context.Background(), scope, generation, "mkdir-all", "/mnt/sub", func() error { return nil })
	}()
	select {
	case err := <-otherDone:
		if err != nil {
			t.Fatalf("independent sub-path operation failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("independent sub-path operation was blocked by a different operation on the same path")
	}

	if err := n.runSubPathOp(context.Background(), scope, generation, "stat", "/mnt/sub", blocked); !errors.Is(err, errSubPathOperationTimeout) {
		t.Fatalf("retried runSubPathOp error = %v, want timeout", err)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("blocked operation ran %d time(s) across retries, want 1", got)
	}

	n.subPathTimeout = 2 * time.Second
	go func() {
		time.Sleep(10 * time.Millisecond)
		close(release)
	}()
	if err := n.runSubPathOp(context.Background(), scope, generation, "stat", "/mnt/sub", blocked); !errors.Is(err, opErr) {
		t.Fatalf("waiter error = %v, want shared completion %v", err, opErr)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("waiter started a new operation: calls = %d, want 1", got)
	}

	if err := n.runSubPathOp(context.Background(), scope, generation, "stat", "/mnt/sub", func() error {
		calls.Add(1)
		return nil
	}); err != nil {
		t.Fatalf("post-completion runSubPathOp: %v", err)
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("post-completion call ran %d total operation(s), want 2", got)
	}

	n.subPathOpsMu.Lock()
	pending := len(n.subPathOps)
	n.subPathOpsMu.Unlock()
	if pending != 0 {
		t.Fatalf("pending sub-path operations = %d after completion, want 0", pending)
	}
}

func TestRunSubPathOpIsolatesReplacementMountGenerations(t *testing.T) {
	n := &nodeService{publishOps: newTestPublishOps(t), subPathTimeout: 25 * time.Millisecond}
	const scope = "/mnt@cluster-1"

	oldStarted := make(chan struct{})
	releaseOld := make(chan struct{})
	var oldCalls atomic.Int32
	oldOp := func() error {
		if oldCalls.Add(1) == 1 {
			close(oldStarted)
		}
		<-releaseOld
		return errors.New("old generation result")
	}

	if err := n.runSubPathOp(context.Background(), scope, 1, "stat", "/mnt/sub", oldOp); !errors.Is(err, errSubPathOperationTimeout) {
		t.Fatalf("old generation runSubPathOp error = %v, want timeout", err)
	}
	select {
	case <-oldStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("old generation operation did not start")
	}

	n.subPathTimeout = 2 * time.Second
	newResult := errors.New("new generation result")
	newDone := make(chan error, 1)
	go func() {
		newDone <- n.runSubPathOp(context.Background(), scope, 2, "stat", "/mnt/sub", func() error {
			return newResult
		})
	}()
	select {
	case err := <-newDone:
		if !errors.Is(err, newResult) {
			t.Fatalf("new generation runSubPathOp error = %v, want fresh result %v", err, newResult)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("replacement mount generation reused a stale pending operation")
	}

	close(releaseOld)
	if got := oldCalls.Load(); got != 1 {
		t.Fatalf("old generation operation ran %d time(s), want 1", got)
	}

	deadline := time.After(2 * time.Second)
	for {
		n.subPathOpsMu.Lock()
		pending := len(n.subPathOps)
		n.subPathOpsMu.Unlock()
		if pending == 0 {
			break
		}
		select {
		case <-deadline:
			t.Fatalf("pending sub-path operations = %d after both generations completed, want 0", pending)
		case <-time.After(5 * time.Millisecond):
		}
	}
}

func TestNodePublishRepeatedSubPathTimeoutsSharePendingWork(t *testing.T) {
	const (
		ownerVolume = "vol-owner-repeat-timeout"
		volume      = "vol-repeat-timeout"
		master      = "m1:8995"
		fsPath      = "/data"
	)
	existingDir := t.TempDir()
	statEntered := make(chan struct{})
	releaseStat := make(chan struct{})
	var (
		statOnce    sync.Once
		releaseOnce sync.Once
		statCalls   atomic.Int32
	)
	release := func() { releaseOnce.Do(func() { close(releaseStat) }) }
	defer release()
	ms, _, n, mnt := newHealthySharedPublishNode(t, ownerVolume, master, fsPath, func(string) (os.FileInfo, error) {
		statCalls.Add(1)
		statOnce.Do(func() { close(statEntered) })
		<-releaseStat
		return os.Stat(existingDir)
	}, nil)
	clusterID := GenerateClusterID(master)
	n.subPathTimeout = 50 * time.Millisecond
	target := filepath.Join(t.TempDir(), "target")

	for attempt := 1; attempt <= 2; attempt++ {
		publishDone := make(chan error, 1)
		go func() {
			_, err := n.NodePublishVolume(context.Background(), publishRequest(
				volume, target,
				map[string]string{"master-addrs": master, "fs-path": fsPath, "curvine-path": "/data/pending"},
			))
			publishDone <- err
		}()
		if attempt == 1 {
			select {
			case <-statEntered:
			case <-time.After(2 * time.Second):
				t.Fatal("NodePublishVolume did not reach blocked sub-path stat")
			}
		}
		select {
		case err := <-publishDone:
			if status.Code(err) != codes.Unavailable {
				t.Fatalf("attempt %d error code = %v, want Unavailable (err=%v)", attempt, status.Code(err), err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("NodePublishVolume did not time out")
		}
		if got := statCalls.Load(); got != 1 {
			t.Fatalf("after attempt %d stat calls = %d, want 1 shared blocked stat", attempt, got)
		}
		n.subPathOpsMu.Lock()
		pendingOps := len(n.subPathOps)
		n.subPathOpsMu.Unlock()
		if pendingOps != 1 {
			t.Fatalf("after attempt %d pending sub-path ops = %d, want 1", attempt, pendingOps)
		}
		mount, ok := ms.GetMount(mnt, clusterID)
		if !ok {
			t.Fatal("shared mount disappeared after timed-out publish")
		}
		if containsVolume(mount.StageVolumes, volume) || containsVolume(mount.Volumes, volume) {
			t.Fatalf("attempt %d left pending ownership behind: %+v", attempt, mount)
		}
	}

	release()
	deadline := time.After(2 * time.Second)
	for {
		n.subPathOpsMu.Lock()
		pendingOps := len(n.subPathOps)
		n.subPathOpsMu.Unlock()
		if pendingOps == 0 {
			break
		}
		select {
		case <-deadline:
			t.Fatalf("pending sub-path ops = %d after blocked stat completed, want 0", pendingOps)
		case <-time.After(5 * time.Millisecond):
		}
	}
	if got := statCalls.Load(); got != 1 {
		t.Fatalf("stat calls = %d, want 1", got)
	}
}
