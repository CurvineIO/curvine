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
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestNodePublishHealthySharedMountPersistsPendingOwnership(t *testing.T) {
	const (
		ownerVolume   = "vol-owner"
		pendingVolume = "opaque-healthy-shared-publish-race"
		master        = "m1:8995"
		fsPath        = "/data"
	)
	ms := newTestMountState(t)
	clusterID := GenerateClusterID(master)
	mnt := ComputeFuseMntPath(GenerateMountKeyWithFuseParams(master, fsPath, nil))
	if err := ms.AddMount(&MountInfo{
		MntPath:     mnt,
		ClusterID:   clusterID,
		FSPath:      fsPath,
		MasterAddrs: master,
		FusePID:     11,
		RefCount:    1,
		Volumes:     []string{ownerVolume},
	}); err != nil {
		t.Fatalf("AddMount: %v", err)
	}

	fm := newSeamFuseManager(ms)
	key := getProcessKey(mnt, clusterID)
	fm.processes[key] = &FuseProcess{MntPath: mnt, ClusterID: clusterID, PID: 11, StartTime: "11"}
	fm.processAliveFn = func(pid int) bool { return pid == 11 }
	fm.mountedInTable = func(string) (bool, error) { return true, nil }
	fm.probeMountRootFn = func(string) error { return nil }

	existingDir := t.TempDir()
	statEntered := make(chan struct{})
	releaseStat := make(chan struct{})
	var (
		statOnce    sync.Once
		releaseOnce sync.Once
	)
	release := func() { releaseOnce.Do(func() { close(releaseStat) }) }
	defer release()

	var (
		bindCalls     atomic.Int32
		targetMounted atomic.Bool
	)
	n := &nodeService{
		mountState:  ms,
		fuseManager: fm,
		publishOps:  newTestPublishOps(t),
		statPathFn: func(string) (os.FileInfo, error) {
			statOnce.Do(func() { close(statEntered) })
			<-releaseStat
			return os.Stat(existingDir)
		},
		targetBindMatchesFn: func(string, string, string, bool) (bool, error) { return false, nil },
		mountedInTable:      func(string) (bool, error) { return targetMounted.Load(), nil },
		lazyUnmount: func(string) error {
			targetMounted.Store(false)
			return nil
		},
		mkdirAllFn: func(path string, perm os.FileMode) error { return os.MkdirAll(path, perm) },
		bindMountFn: func(context.Context, string, string, bool) error {
			bindCalls.Add(1)
			targetMounted.Store(true)
			return nil
		},
	}

	target := filepath.Join(t.TempDir(), "target")
	publishDone := make(chan error, 1)
	go func() {
		_, err := n.NodePublishVolume(context.Background(), publishRequest(
			pendingVolume, target,
			map[string]string{"master-addrs": master, "fs-path": fsPath, "curvine-path": "/data/pvc-b"},
		))
		publishDone <- err
	}()
	select {
	case <-statEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("NodePublishVolume did not reach sub-path I/O")
	}

	pending, ok := ms.FindMountForVolume(pendingVolume)
	if !ok {
		t.Fatal("healthy-mount publish did not persist pending ownership before sub-path I/O")
	}
	if pending.MntPath != mnt || pending.ClusterID != clusterID || !containsVolume(pending.StageVolumes, pendingVolume) {
		t.Fatalf("pending ownership = %+v, want staged on %s@%s", pending, mnt, clusterID)
	}
	mount, ok := ms.GetMount(mnt, clusterID)
	if !ok || mount.RefCount != 1 || !reflect.DeepEqual(mount.Volumes, []string{ownerVolume}) {
		t.Fatalf("shared mount state changed before unstage: %+v ok=%v", mount, ok)
	}

	unstageDone := make(chan error, 1)
	go func() {
		_, err := n.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: pendingVolume})
		unstageDone <- err
	}()
	select {
	case err := <-unstageDone:
		if err != nil {
			t.Fatalf("NodeUnstageVolume: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("NodeUnstageVolume blocked on pending ownership")
	}

	mount, ok = ms.GetMount(mnt, clusterID)
	if !ok {
		t.Fatal("shared mount disappeared after unstaging pending volume")
	}
	if mount.RefCount != 1 || !reflect.DeepEqual(mount.Volumes, []string{ownerVolume}) || len(mount.StageVolumes) != 0 {
		t.Fatalf("mount after unstage = %+v, want only owner %s", mount, ownerVolume)
	}

	release()
	select {
	case err := <-publishDone:
		if err == nil {
			t.Fatal("NodePublishVolume succeeded after its pending ownership was released")
		}
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("NodePublishVolume error code = %v, want Unavailable (err=%v)", status.Code(err), err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("NodePublishVolume did not finish after releasing sub-path I/O")
	}
	if got := bindCalls.Load(); got != 0 {
		t.Fatalf("bind calls = %d, want 0 after unstage superseded publish", got)
	}
	if targetMounted.Load() {
		t.Fatal("target was mounted after unstage superseded publish")
	}
	if found, ok := ms.FindMountForVolume(pendingVolume); ok {
		t.Fatalf("pending volume ownership restored after unstage: %+v", found)
	}
	process, ok := fm.GetFuseProcess(mnt, clusterID)
	if !ok || process.PID != 11 {
		t.Fatalf("shared FUSE process changed after unstaging only the pending volume: %+v ok=%v", process, ok)
	}
}
