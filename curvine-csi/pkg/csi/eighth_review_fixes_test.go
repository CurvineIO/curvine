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
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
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

type publishTestEnv struct {
	ms          *MountState
	n           *nodeService
	mnt         string
	clusterID   string
	existingDir string
}

func newPublishTestEnv(t *testing.T, volume, fsPath, master string) *publishTestEnv {
	t.Helper()
	ms := newTestMountState(t)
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
	n := &nodeService{
		mountState:  ms,
		fuseManager: fm,
		publishOps:  newTestPublishOps(t),
		statPathFn:  func(string) (os.FileInfo, error) { return os.Stat(existingDir) },
	}
	return &publishTestEnv{ms: ms, n: n, mnt: mnt, clusterID: clusterID, existingDir: existingDir}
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
