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
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
)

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

func TestNodeUnstageWaitsForStageFirstOwnershipPersistence(t *testing.T) {
	ms := newTestMountState(t)
	t.Setenv(EnvFuseStagingBaseDir, t.TempDir())
	useFakeFuseBinary(t)
	fm := newSeamFuseManager(ms)
	var spawnCalls atomic.Int32
	fm.spawnFuseFn = func(_ context.Context, req fuseSpawnRequest) (*FuseProcess, error) {
		spawnCalls.Add(1)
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

	const (
		volumeID = "opaque-stage-unstage-persistence-race"
		master   = "m1:8995"
		fsPath   = "/data"
	)
	clientset, ok := ms.client.clientset.(*fake.Clientset)
	if !ok {
		t.Fatal("expected fake clientset")
	}
	entered := make(chan struct{})
	releaseWrite := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseWrite) }) }
	defer release()
	var blockOnce atomic.Bool
	clientset.PrependReactor("create", "secrets", func(ktesting.Action) (bool, runtime.Object, error) {
		if blockOnce.CompareAndSwap(false, true) {
			close(entered)
			<-releaseWrite
		}
		return false, nil, nil
	})

	stageReq := &csipb.NodeStageVolumeRequest{
		VolumeId:          volumeID,
		StagingTargetPath: t.TempDir(),
		VolumeContext: map[string]string{
			"master-addrs": master,
			"fs-path":      fsPath,
			"curvine-path": "/data/pvc-a",
		},
	}
	stageDone := make(chan error, 1)
	go func() {
		_, err := n.NodeStageVolume(context.Background(), stageReq)
		stageDone <- err
	}()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("NodeStageVolume did not reach its first ownership persistence write")
	}

	unstageDone := make(chan error, 1)
	go func() {
		_, err := n.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: volumeID})
		unstageDone <- err
	}()
	select {
	case err := <-unstageDone:
		t.Fatalf("NodeUnstageVolume returned %v while the first Stage ownership write was still blocked", err)
	case <-time.After(150 * time.Millisecond):
	}

	release()
	select {
	case err := <-stageDone:
		if err != nil {
			t.Fatalf("NodeStageVolume: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("NodeStageVolume did not finish after ownership write release")
	}
	select {
	case err := <-unstageDone:
		if err != nil {
			t.Fatalf("NodeUnstageVolume: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("NodeUnstageVolume did not run after Stage completed")
	}
	if got := spawnCalls.Load(); got != 1 {
		t.Fatalf("spawn calls = %d, want 1", got)
	}
	if _, ok := ms.FindMountForVolume(volumeID); ok {
		t.Fatal("mount ownership survived unstage after stage persistence")
	}
	mnt := ComputeFuseMntPath(GenerateMountKeyWithFuseParams(master, fsPath, nil))
	clusterID := GenerateClusterID(master)
	if _, ok := fm.GetFuseProcess(mnt, clusterID); ok {
		t.Fatal("FUSE process survived unstage after stage persistence")
	}
}

func TestNodePublishRollsBackTargetOnBindError(t *testing.T) {
	const (
		volume = "vol-bind-error-rollback"
		master = "m1:8995"
		fsPath = "/data"
	)
	env := newPublishTestEnv(t, volume, fsPath, master)
	target := filepath.Join(t.TempDir(), "target")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var (
		mu           sync.Mutex
		mounted      bool
		unmountCalls atomic.Int32
	)
	env.n.targetBindMatchesFn = func(_ string, _ string, _ string, readOnly bool) (bool, error) {
		if !readOnly {
			t.Error("targetBindMatches readOnly = false, want true")
		}
		return false, nil
	}
	env.n.mountedInTable = func(string) (bool, error) {
		mu.Lock()
		defer mu.Unlock()
		return mounted, nil
	}
	env.n.lazyUnmount = func(string) error {
		unmountCalls.Add(1)
		mu.Lock()
		mounted = false
		mu.Unlock()
		return nil
	}
	env.n.mkdirAllFn = func(path string, perm os.FileMode) error { return os.MkdirAll(path, perm) }
	env.n.bindMountFn = func(_ context.Context, _ string, _ string, readOnly bool) error {
		if !readOnly {
			t.Error("bind readOnly = false, want true")
		}
		// Simulate mount(2) installing the bind and cancellation killing the
		// helper before it can report success.
		cancel()
		mu.Lock()
		mounted = true
		mu.Unlock()
		return context.Canceled
	}

	req := publishRequest(
		volume, target,
		map[string]string{"master-addrs": master, "fs-path": fsPath, "curvine-path": "/data/vol"},
	)
	req.Readonly = true
	_, err := env.n.NodePublishVolume(ctx, req)
	if err == nil {
		t.Fatal("NodePublishVolume succeeded although bind mount failed")
	}
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("NodePublishVolume error code = %v, want Unavailable (err=%v)", status.Code(err), err)
	}
	if got := unmountCalls.Load(); got != 1 {
		t.Fatalf("lazyUnmount calls = %d, want 1 rollback after bind error", got)
	}
	mu.Lock()
	stillMounted := mounted
	mu.Unlock()
	if stillMounted {
		t.Fatal("target remained mounted after bind error")
	}
	mount, ok := env.ms.GetMount(env.mnt, env.clusterID)
	if !ok {
		t.Fatal("mount state missing after failed bind")
	}
	if mount.RefCount != 0 || len(mount.Volumes) != 0 || !containsVolume(mount.StageVolumes, volume) {
		t.Fatalf("failed bind changed volume references: %+v", mount)
	}
}
