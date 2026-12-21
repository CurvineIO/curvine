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
	"path/filepath"
	"testing"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
)

func newTestK8sClient() *K8sClient {
	return &K8sClient{
		clientset:  fake.NewSimpleClientset(),
		namespace:  "curvine",
		nodeName:   "node-1",
		secretName: "curvine-csi-mount-node-1",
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

func TestNewMountStateFailsClosedOnLoadError(t *testing.T) {
	client := newTestK8sClient()
	clientset := client.clientset.(*fake.Clientset)
	clientset.PrependReactor("get", "secrets", func(ktesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("apiserver unavailable")
	})

	if _, err := NewMountState(client); err == nil {
		t.Fatal("expected NewMountState to fail when the mount state cannot be read")
	}
}

func TestCreateSecretDoesNotOverwriteExisting(t *testing.T) {
	client := newTestK8sClient()
	ctx := context.Background()
	if err := client.CreateSecret(ctx, map[string]string{SecretDataKeyMounts: "first"}); err != nil {
		t.Fatalf("initial create: %v", err)
	}

	err := client.CreateSecret(ctx, map[string]string{SecretDataKeyMounts: "second"})
	if !apierrors.IsAlreadyExists(err) {
		t.Fatalf("expected AlreadyExists, got %v", err)
	}

	secret, getErr := client.GetSecret(ctx)
	if getErr != nil {
		t.Fatalf("GetSecret: %v", getErr)
	}
	if got := string(secret.Data[SecretDataKeyMounts]); got != "first" {
		t.Fatalf("existing Secret was overwritten: %q", got)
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

func TestNodeUnpublishRemovesStackedBindLayers(t *testing.T) {
	target := "/stacked/target"
	layers := 2
	calls := 0
	n := &nodeService{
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
