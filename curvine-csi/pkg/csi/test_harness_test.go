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
	"sync/atomic"
	"testing"
	"time"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
	"golang.org/x/sys/unix"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
)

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

func newHealthySharedPublishNode(t *testing.T, ownerVolume, master, fsPath string, statFn func(string) (os.FileInfo, error), bindCalls *atomic.Int32) (*MountState, *FuseManager, *nodeService, string) {
	t.Helper()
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

	n := &nodeService{
		mountState:  ms,
		fuseManager: fm,
		publishOps:  newTestPublishOps(t),
		statPathFn:  statFn,
		targetBindMatchesFn: func(string, string, string, bool) (bool, error) {
			return false, nil
		},
		mountedInTable: func(string) (bool, error) { return false, nil },
		lazyUnmount:    func(string) error { return nil },
		mkdirAllFn:     func(path string, perm os.FileMode) error { return os.MkdirAll(path, perm) },
		bindMountFn: func(context.Context, string, string, bool) error {
			if bindCalls != nil {
				bindCalls.Add(1)
			}
			return nil
		},
	}
	return ms, fm, n, mnt
}

func stageRequest(volumeID, stagingPath, master, fsPath string) *csipb.NodeStageVolumeRequest {
	return &csipb.NodeStageVolumeRequest{
		VolumeId:          volumeID,
		StagingTargetPath: stagingPath,
		VolumeContext: map[string]string{
			"master-addrs": master,
			"fs-path":      fsPath,
		},
	}
}

func newTestK8sClient() *K8sClient {
	return &K8sClient{
		clientset:  fake.NewSimpleClientset(),
		namespace:  "curvine",
		nodeName:   "node-1",
		secretName: "curvine-csi-mount-node-1",
	}
}

func injectSecretUpdateFailure(t *testing.T, ms *MountState) *atomic.Bool {
	t.Helper()
	clientset, ok := ms.client.clientset.(*fake.Clientset)
	if !ok {
		t.Fatal("expected fake clientset")
	}
	var fail atomic.Bool
	clientset.PrependReactor("update", "secrets", func(action ktesting.Action) (bool, runtime.Object, error) {
		if fail.Swap(false) {
			return true, nil, errors.New("injected secret update failure")
		}
		return false, nil, nil
	})
	return &fail
}

func injectSecretUpdateFailureAfter(t *testing.T, ms *MountState, allowed int) *atomic.Bool {
	t.Helper()
	clientset, ok := ms.client.clientset.(*fake.Clientset)
	if !ok {
		t.Fatal("expected fake clientset")
	}
	var failed atomic.Bool
	calls := 0
	clientset.PrependReactor("update", "secrets", func(action ktesting.Action) (bool, runtime.Object, error) {
		calls++
		if calls <= allowed || failed.Swap(true) {
			return false, nil, nil
		}
		return true, nil, errors.New("injected secret update failure")
	})
	return &failed
}

func injectSecretCreateFailure(t *testing.T, ms *MountState) *atomic.Bool {
	t.Helper()
	clientset, ok := ms.client.clientset.(*fake.Clientset)
	if !ok {
		t.Fatal("expected fake clientset")
	}
	var rejected atomic.Bool
	clientset.PrependReactor("create", "secrets", func(action ktesting.Action) (bool, runtime.Object, error) {
		rejected.Store(true)
		return true, nil, errors.New("injected secret create failure")
	})
	return &rejected
}

func useFakeFuseBinary(t *testing.T) {
	t.Helper()
	fuse := filepath.Join(t.TempDir(), "curvine-fuse")
	if err := os.WriteFile(fuse, []byte("#!/bin/sh\nexit 0\n"), 0755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("FUSE_BINARY_PATH", fuse)
}

func newSeamFuseManager(ms *MountState) *FuseManager {
	return &FuseManager{
		mountState:           ms,
		processes:            make(map[string]*FuseProcess),
		mountedInTable:       func(string) (bool, error) { return false, nil },
		lazyUnmount:          func(string) error { return nil },
		processAliveFn:       func(int) bool { return false },
		listFuseProcsFn:      func(string) []fuseProcInfo { return nil },
		killPIDFn:            func(int) error { return nil },
		reapUnmanagedFn:      func(int) {},
		probeMountRootFn:     func(string) error { return nil },
		mountIdentityFn:      func(string) (string, error) { return "", nil },
		exitReconcileTimeout: 0,
	}
}

func publishRequest(volumeID, target string, contextData map[string]string) *csipb.NodePublishVolumeRequest {
	return &csipb.NodePublishVolumeRequest{
		VolumeId:   volumeID,
		TargetPath: target,
		VolumeCapability: &csipb.VolumeCapability{
			AccessMode: &csipb.VolumeCapability_AccessMode{
				Mode: csipb.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
			},
		},
		VolumeContext: contextData,
	}
}

func staticStageTestNode(t *testing.T, volumeID, masterAddrs, fsPath, curvinePath string) (*nodeService, *MountState, *FuseManager, string, string) {
	t.Helper()
	t.Setenv(EnvFuseStagingBaseDir, filepath.Join(t.TempDir(), "csi"))
	fuse := filepath.Join(t.TempDir(), "curvine-fuse")
	if err := os.WriteFile(fuse, []byte("#!/bin/sh\nexit 0\n"), 0755); err != nil {
		t.Fatalf("write fake fuse binary: %v", err)
	}
	t.Setenv("FUSE_BINARY_PATH", fuse)

	ms := newTestMountState(t)
	fm := newSeamFuseManager(ms)
	fm.spawnFuseFn = func(_ context.Context, req fuseSpawnRequest) (*FuseProcess, error) {
		return &FuseProcess{
			MntPath:     req.MntPath,
			ClusterID:   req.ClusterID,
			MasterAddrs: req.MasterAddrs,
			FSPath:      req.FSPath,
			PID:         123,
			StartTime:   "123",
		}, nil
	}
	n := &nodeService{mountState: ms, fuseManager: fm}
	resp, err := n.NodeStageVolume(context.Background(), &csipb.NodeStageVolumeRequest{
		VolumeId:          volumeID,
		StagingTargetPath: filepath.Join(t.TempDir(), "stage"),
		VolumeContext: map[string]string{
			"master-addrs": masterAddrs,
			"fs-path":      fsPath,
			"curvine-path": curvinePath,
		},
	})
	if err != nil || resp == nil {
		t.Fatalf("NodeStageVolume = (%v, %v), want success response", resp, err)
	}
	mnt := ComputeFuseMntPath(GenerateMountKeyWithFuseParams(masterAddrs, fsPath, nil))
	return n, ms, fm, mnt, GenerateClusterID(masterAddrs)
}

func stubOpenat2Unsupported(t *testing.T, err error) {
	t.Helper()
	previous := openat2Path
	openat2Path = func(int, string, *unix.OpenHow) (int, error) {
		return -1, err
	}
	t.Cleanup(func() {
		openat2Path = previous
	})
}

func waitSubPathOpsEmpty(t *testing.T, n *nodeService) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		n.subPathOpsMu.Lock()
		active := len(n.subPathOps)
		n.subPathOpsMu.Unlock()
		if active == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d shared sub-path operation(s) stayed registered", active)
		}
		time.Sleep(time.Millisecond)
	}
}
