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
	"testing"
	"time"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestStalePublishRollbackDoesNotUnmountNewerPublish(t *testing.T) {
	ms := newTestMountState(t)
	const (
		master  = "m1:8995"
		fsPath  = "/data"
		volume  = "vol-target-race"
		keepVol = "vol-keep"
	)
	clusterID := GenerateClusterID(master)
	mnt := ComputeFuseMntPath(GenerateMountKeyWithFuseParams(master, fsPath, nil))
	if err := ms.AddMount(&MountInfo{
		MntPath: mnt, ClusterID: clusterID, FSPath: fsPath, MasterAddrs: master, FusePID: 11,
		StageVolumes: []string{volume, keepVol},
	}); err != nil {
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
	var targetMu sync.Mutex
	var mounted bool
	var unmountCalls atomic.Int32
	firstBindStarted := make(chan struct{})
	releaseFirstBind := make(chan struct{})
	var bindCalls atomic.Int32
	releaseOnce := sync.OnceFunc(func() { close(releaseFirstBind) })
	defer releaseOnce()

	n := &nodeService{
		mountState:  ms,
		fuseManager: fm,
		publishOps:  newTestPublishOps(t),
		statPathFn: func(string) (os.FileInfo, error) {
			return os.Stat(existingDir)
		},
		mkdirAllFn: func(path string, perm os.FileMode) error {
			return os.MkdirAll(path, perm)
		},
		bindMountFn: func(_ context.Context, _, _ string, _ bool) error {
			if bindCalls.Add(1) == 1 {
				targetMu.Lock()
				mounted = true
				targetMu.Unlock()
				close(firstBindStarted)
				<-releaseFirstBind
				return nil
			}
			targetMu.Lock()
			mounted = true
			targetMu.Unlock()
			return nil
		},
		mountedInTable: func(string) (bool, error) {
			targetMu.Lock()
			defer targetMu.Unlock()
			return mounted, nil
		},
		lazyUnmount: func(string) error {
			unmountCalls.Add(1)
			targetMu.Lock()
			mounted = false
			targetMu.Unlock()
			return nil
		},
	}

	target := filepath.Join(t.TempDir(), "target")
	request := func() *csipb.NodePublishVolumeRequest {
		return publishRequest(volume, target, map[string]string{
			"master-addrs": master,
			"fs-path":      fsPath,
			"curvine-path": "/data/vol",
		})
	}

	olderDone := make(chan error, 1)
	go func() {
		_, err := n.NodePublishVolume(context.Background(), request())
		olderDone <- err
	}()
	select {
	case <-firstBindStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("older publish did not reach bind")
	}

	if _, err := n.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: volume}); err != nil {
		releaseOnce()
		t.Fatalf("NodeUnstageVolume: %v", err)
	}

	newerDone := make(chan error, 1)
	go func() {
		_, err := n.NodePublishVolume(context.Background(), request())
		newerDone <- err
	}()

	select {
	case err := <-newerDone:
		releaseOnce()
		t.Fatalf("newer publish completed while older publish still held the target: %v", err)
	case <-time.After(150 * time.Millisecond):
	}

	releaseOnce()
	select {
	case err := <-olderDone:
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("stale publish error code = %v, want Unavailable (err=%v)", status.Code(err), err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("stale publish did not finish after bind was released")
	}

	select {
	case err := <-newerDone:
		if err != nil {
			t.Fatalf("newer publish failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("newer publish did not finish")
	}

	targetMu.Lock()
	finalMounted := mounted
	targetMu.Unlock()
	if !finalMounted {
		t.Fatal("stale publish rollback unmounted the newer publish's mount")
	}
	if got := unmountCalls.Load(); got == 0 {
		t.Fatal("stale publish did not roll back its own bind")
	}
	mount, ok := ms.GetMount(mnt, clusterID)
	if !ok || !containsVolume(mount.Volumes, volume) {
		t.Fatalf("newer publish did not record volume reference: %+v ok=%v", mount, ok)
	}
}
