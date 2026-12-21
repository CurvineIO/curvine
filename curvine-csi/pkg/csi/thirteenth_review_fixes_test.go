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
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
)

func TestNodePublishImplicitStageSerializesWithUnstage(t *testing.T) {
	ms := newTestMountState(t)
	t.Setenv(EnvFuseStagingBaseDir, t.TempDir())
	useFakeFuseBinary(t)
	fm := newSeamFuseManager(ms)
	var spawned atomic.Bool
	var spawnCalls atomic.Int32
	fm.mountedInTable = func(string) (bool, error) { return spawned.Load(), nil }
	fm.processAliveFn = func(pid int) bool { return spawned.Load() && pid == 222 }
	fm.spawnFuseFn = func(_ context.Context, req fuseSpawnRequest) (*FuseProcess, error) {
		spawnCalls.Add(1)
		spawned.Store(true)
		return &FuseProcess{
			MntPath:     req.MntPath,
			ClusterID:   req.ClusterID,
			MasterAddrs: req.MasterAddrs,
			FSPath:      req.FSPath,
			PID:         222,
			StartTime:   "222",
		}, nil
	}
	existingDir := t.TempDir()
	n := &nodeService{
		mountState:          ms,
		fuseManager:         fm,
		publishOps:          newTestPublishOps(t),
		statPathFn:          func(string) (os.FileInfo, error) { return os.Stat(existingDir) },
		targetBindMatchesFn: func(string, string, string, bool) (bool, error) { return true, nil },
	}

	const (
		volumeID = "opaque-publish-stage-persistence-race"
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

	target := filepath.Join(t.TempDir(), "target")
	publishDone := make(chan error, 1)
	go func() {
		_, err := n.NodePublishVolume(context.Background(), publishRequest(
			volumeID, target,
			map[string]string{"master-addrs": master, "fs-path": fsPath, "curvine-path": "/data/pvc-a"},
		))
		publishDone <- err
	}()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("NodePublishVolume did not reach its first ownership persistence write")
	}

	unstageDone := make(chan error, 1)
	go func() {
		_, err := n.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: volumeID})
		unstageDone <- err
	}()
	select {
	case err := <-unstageDone:
		t.Fatalf("NodeUnstageVolume returned %v while Publish's first ownership write was still blocked", err)
	case <-time.After(150 * time.Millisecond):
	}

	release()
	select {
	case err := <-publishDone:
		if err != nil && status.Code(err) != codes.Unavailable {
			t.Fatalf("NodePublishVolume error = %v, want nil or Unavailable after Unstage supersedes it", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("NodePublishVolume did not finish after ownership write release")
	}
	select {
	case err := <-unstageDone:
		if err != nil {
			t.Fatalf("NodeUnstageVolume: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("NodeUnstageVolume did not run after Publish released the volume lock")
	}
	if got := spawnCalls.Load(); got != 1 {
		t.Fatalf("spawn calls = %d, want 1", got)
	}
	if _, ok := ms.FindMountForVolume(volumeID); ok {
		t.Fatal("mount ownership survived unstage after publish-stage persistence")
	}
	mnt := ComputeFuseMntPath(GenerateMountKeyWithFuseParams(master, fsPath, nil))
	clusterID := GenerateClusterID(master)
	if _, ok := fm.GetFuseProcess(mnt, clusterID); ok {
		t.Fatal("FUSE process survived unstage after publish-stage persistence")
	}
}
