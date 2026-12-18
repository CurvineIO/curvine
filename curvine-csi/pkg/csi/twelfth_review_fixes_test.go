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
	"os/exec"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

func TestStartFuseProcessKeepsSpawnedProcessOverConcurrentAdoption(t *testing.T) {
	ms := newTestMountState(t)
	mnt := t.TempDir()
	const cluster = "cluster-spawn-adopted-race"
	if err := ms.AddMount(&MountInfo{
		MntPath: mnt, ClusterID: cluster, FSPath: "/data", MasterAddrs: "m1:8995", FusePID: 0,
	}); err != nil {
		t.Fatal(err)
	}
	fm := newSeamFuseManager(ms)

	child := exec.Command("sleep", "60")
	if err := child.Start(); err != nil {
		t.Fatalf("start helper child: %v", err)
	}
	defer func() {
		if child.Process != nil {
			_ = child.Process.Kill()
		}
	}()
	startTime, err := procStartTime(child.Process.Pid)
	if err != nil {
		t.Fatalf("procStartTime: %v", err)
	}

	var spawned, mounted, childStopped atomic.Bool
	fm.processAliveFn = func(pid int) bool {
		return pid == child.Process.Pid && !childStopped.Load()
	}
	fm.listFuseProcsFn = func(string) []fuseProcInfo {
		if !spawned.Load() || childStopped.Load() {
			return nil
		}
		return []fuseProcInfo{{PID: child.Process.Pid, StartTime: startTime}}
	}
	fm.mountedInTable = func(string) (bool, error) {
		return mounted.Load(), nil
	}

	var adoptedGeneration uint64
	fm.spawnFuseFn = func(_ context.Context, req fuseSpawnRequest) (*FuseProcess, error) {
		spawned.Store(true)
		mounted.Store(true)
		// A pre-bind MountReady runs while spawn is still verifying the mount
		// and adopts the just-started child as an unowned entry.
		ready, err := fm.MountReady(req.MntPath, req.ClusterID)
		if err != nil {
			t.Fatalf("concurrent MountReady: %v", err)
		}
		if !ready {
			t.Fatal("concurrent MountReady did not adopt the spawned child")
		}
		adopted, ok := fm.GetFuseProcess(req.MntPath, req.ClusterID)
		if !ok || !adopted.adopted || adopted.Cmd != nil ||
			adopted.PID != child.Process.Pid || adopted.StartTime != startTime {
			t.Fatalf("adopted entry = %+v ok=%v, want unowned child PID %d", adopted, ok, child.Process.Pid)
		}
		adoptedGeneration = adopted.generation
		return &FuseProcess{
			MntPath:     req.MntPath,
			ClusterID:   req.ClusterID,
			MasterAddrs: req.MasterAddrs,
			FSPath:      req.FSPath,
			PID:         child.Process.Pid,
			StartTime:   startTime,
			Cmd:         child,
		}, nil
	}

	if err := fm.StartFuseProcess(context.Background(), mnt, cluster, "m1:8995", "/data", nil); err != nil {
		t.Fatalf("StartFuseProcess: %v", err)
	}
	current, ok := fm.GetFuseProcess(mnt, cluster)
	if !ok {
		t.Fatal("process entry missing after StartFuseProcess")
	}
	if current.adopted || current.Cmd == nil || current.Cmd.Process == nil ||
		current.Cmd.Process.Pid != child.Process.Pid {
		t.Fatalf("process entry = %+v, want spawned owned entry for PID %d", current, child.Process.Pid)
	}
	if current.generation != adoptedGeneration {
		t.Fatalf("generation = %d, want adopted generation %d", current.generation, adoptedGeneration)
	}
	if err := child.Process.Signal(syscall.Signal(0)); err != nil {
		t.Fatalf("spawned child was stopped by StartFuseProcess: %v", err)
	}

	// The spawned entry's monitor must own Wait for the child and reconcile its
	// exit from the process map.
	childStopped.Store(true)
	if err := child.Process.Kill(); err != nil {
		t.Fatalf("kill helper child: %v", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		if _, ok := fm.GetFuseProcess(mnt, cluster); !ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("monitor did not observe the spawned child exit")
		}
		time.Sleep(10 * time.Millisecond)
	}
	mount, ok := ms.GetMount(mnt, cluster)
	if !ok || mount.FusePID != 0 {
		t.Fatalf("mount after child exit = %+v ok=%v, want FusePID 0", mount, ok)
	}
}
