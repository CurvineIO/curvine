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

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestControllerOnlyMountModeSkipsNodeService(t *testing.T) {
	t.Setenv("MOUNT_MODE", "none")

	drv := NewDriver("unix:///tmp/csi-test.sock", "node-1")
	if _, ok := drv.nodeServer.(controllerOnlyNodeServer); !ok {
		t.Fatalf("node server = %T, want controllerOnlyNodeServer", drv.nodeServer)
	}
	_, err := drv.NodeGetInfo(context.Background(), &csipb.NodeGetInfoRequest{})
	if status.Code(err) != codes.Unimplemented {
		t.Fatalf("NodeGetInfo error code = %v, want Unimplemented (err=%v)", status.Code(err), err)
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

	n := &nodeService{
		mountState:  ms,
		fuseManager: fm,
		publishOps:  newTestPublishOps(t),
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
