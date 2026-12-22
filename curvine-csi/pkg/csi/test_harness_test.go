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

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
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
