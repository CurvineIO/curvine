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
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestCSILockDirRejectsInvalidConfiguredRoot(t *testing.T) {
	t.Run("relative env", func(t *testing.T) {
		t.Setenv(EnvCSILockDir, "relative/locks")
		unlock, err := acquireCrossProcessLock(context.Background(), "lifecycle", "key")
		if err == nil {
			unlock()
			t.Fatal("relative CURVINE_CSI_LOCK_DIR was accepted")
		}
		if !strings.Contains(err.Error(), "must be an absolute path") {
			t.Fatalf("error = %v, want absolute path rejection", err)
		}
	})

	t.Run("blocked env path", func(t *testing.T) {
		blocked := filepath.Join(t.TempDir(), "not-a-directory")
		if err := os.WriteFile(blocked, []byte("x"), 0600); err != nil {
			t.Fatal(err)
		}
		t.Setenv(EnvCSILockDir, blocked)
		unlock, err := acquireCrossProcessLock(context.Background(), "lifecycle", "key")
		if err == nil {
			unlock()
			t.Fatal("blocked CURVINE_CSI_LOCK_DIR was accepted")
		}
		if !strings.Contains(err.Error(), "create CSI lock directory") {
			t.Fatalf("error = %v, want lock directory creation failure", err)
		}
	})
}

func TestCSILockFileLivesUnderConfiguredRootAndSerializes(t *testing.T) {
	root := filepath.Join(t.TempDir(), "lock-root")
	t.Setenv(EnvCSILockDir, root)
	dir, err := csiLockDir()
	if err != nil {
		t.Fatalf("csiLockDir: %v", err)
	}
	if want := filepath.Join(root, ".locks"); dir != want {
		t.Fatalf("lock directory = %q, want %q", dir, want)
	}

	unlock, err := acquireCrossProcessLock(context.Background(), "lifecycle", "mount-key")
	if err != nil {
		t.Fatalf("first lock: %v", err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir(%s): %v", dir, err)
	}
	if len(entries) != 1 || !strings.HasPrefix(entries[0].Name(), "lifecycle-") {
		t.Fatalf("lock files = %v, want one lifecycle lock", entries)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	second, err := acquireCrossProcessLock(ctx, "lifecycle", "mount-key")
	if err == nil {
		second()
		t.Fatal("second lock acquired while first lock was held")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("second lock error = %v, want context deadline", err)
	}
	unlock()

	third, err := acquireCrossProcessLock(context.Background(), "lifecycle", "mount-key")
	if err != nil {
		t.Fatalf("lock after release: %v", err)
	}
	third()
}

func TestCSILockDefaultsUnderStagingBase(t *testing.T) {
	t.Run("default directory", func(t *testing.T) {
		base := filepath.Join(t.TempDir(), "staging")
		t.Setenv(EnvCSILockDir, "")
		t.Setenv(EnvFuseStagingBaseDir, base)
		dir, err := csiLockDir()
		if err != nil {
			t.Fatalf("csiLockDir: %v", err)
		}
		if want := filepath.Join(base, ".locks"); dir != want {
			t.Fatalf("default lock directory = %q, want %q", dir, want)
		}
		unlock, err := acquireCrossProcessLock(context.Background(), "target", "/target/path")
		if err != nil {
			t.Fatalf("acquire default lock: %v", err)
		}
		defer unlock()
		if _, err := os.Stat(dir); err != nil {
			t.Fatalf("default lock directory missing: %v", err)
		}
	})

	t.Run("blocked staging base", func(t *testing.T) {
		blocked := filepath.Join(t.TempDir(), "not-a-directory")
		if err := os.WriteFile(blocked, []byte("x"), 0600); err != nil {
			t.Fatal(err)
		}
		t.Setenv(EnvCSILockDir, "")
		t.Setenv(EnvFuseStagingBaseDir, blocked)
		unlock, err := acquireCrossProcessLock(context.Background(), "lifecycle", "key")
		if err == nil {
			unlock()
			t.Fatal("blocked staging base was accepted as lock root")
		}
		if !strings.Contains(err.Error(), "create shared CSI lock directory") {
			t.Fatalf("error = %v, want shared lock directory failure", err)
		}
	})
}

func TestNodeStageAndUnstageFailClosedWhenLifecycleLockUnavailable(t *testing.T) {
	const (
		master = "m1:8995"
		fsPath = "/data"
		mnt    = "/mnt/lock-fail-closed"
	)
	t.Setenv(EnvCSILockDir, "relative-lock-dir")
	ms := newTestMountState(t)
	fm := newSeamFuseManager(ms)
	fm.spawnFuseFn = func(context.Context, fuseSpawnRequest) (*FuseProcess, error) {
		t.Fatal("FUSE spawn must not run without the lifecycle lock")
		return nil, errors.New("unreachable")
	}
	n := &nodeService{mountState: ms, fuseManager: fm}

	volumeID := GenerateVolumeHandle(master, fsPath, "pvc-lock-fail-closed")
	_, err := n.NodeStageVolume(context.Background(), &csipb.NodeStageVolumeRequest{
		VolumeId:          volumeID,
		StagingTargetPath: filepath.Join(t.TempDir(), "stage"),
		VolumeContext: map[string]string{
			"master-addrs": master,
			"fs-path":      fsPath,
		},
	})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("NodeStageVolume code = %v, want Unavailable (err=%v)", status.Code(err), err)
	}
	if len(ms.GetAllMounts()) != 0 {
		t.Fatalf("NodeStageVolume persisted state without lifecycle lock: %+v", ms.GetAllMounts())
	}

	if err := ms.AddMount(&MountInfo{
		MntPath: mnt, ClusterID: "cluster-lock", FSPath: fsPath, MasterAddrs: master, StageVolumes: []string{volumeID},
	}); err != nil {
		t.Fatalf("AddMount: %v", err)
	}
	_, err = n.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: volumeID})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("NodeUnstageVolume code = %v, want Unavailable (err=%v)", status.Code(err), err)
	}
	if _, ok := ms.GetMount(mnt, "cluster-lock"); !ok {
		t.Fatal("NodeUnstageVolume removed mount state without lifecycle lock")
	}
}

func TestCrossProcessLifecycleLockHelper(t *testing.T) {
	if os.Getenv("CURVINE_CSI_TEST_LOCK_HELPER") != "1" {
		return
	}
	unlock, err := acquireCrossProcessLock(context.Background(), "lifecycle", "cross-process-key")
	if err != nil {
		fmt.Fprintf(os.Stderr, "helper acquire: %v\n", err)
		os.Exit(2)
	}
	defer unlock()
	if err := os.WriteFile(os.Getenv("CURVINE_CSI_TEST_LOCK_READY"), []byte("ready"), 0600); err != nil {
		fmt.Fprintf(os.Stderr, "helper ready file: %v\n", err)
		os.Exit(2)
	}
	time.Sleep(30 * time.Second)
}

func TestCrossProcessLifecycleLockSerializesProcesses(t *testing.T) {
	lockRoot := filepath.Join(t.TempDir(), "shared-locks")
	ready := filepath.Join(t.TempDir(), "ready")
	t.Setenv(EnvCSILockDir, lockRoot)
	t.Setenv("CURVINE_CSI_TEST_LOCK_HELPER", "1")
	t.Setenv("CURVINE_CSI_TEST_LOCK_READY", ready)
	cmd := exec.Command(os.Args[0], "-test.run=^TestCrossProcessLifecycleLockHelper$")
	out, err := startHelperProcess(cmd)
	if err != nil {
		t.Fatalf("start lock helper: %v", err)
	}
	defer func() {
		_ = out.Process.Kill()
		_, _ = out.Process.Wait()
	}()
	waitForFile(t, ready)

	ctx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
	defer cancel()
	unlock, err := acquireCrossProcessLock(ctx, "lifecycle", "cross-process-key")
	if err == nil {
		unlock()
		t.Fatal("parent acquired lock while helper process held it")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("parent lock error = %v, want context deadline", err)
	}
	if err := out.Process.Kill(); err != nil {
		t.Fatalf("kill lock helper: %v", err)
	}
	if _, err := out.Process.Wait(); err != nil {
		t.Fatalf("wait lock helper: %v", err)
	}

	unlock, err = acquireCrossProcessLock(context.Background(), "lifecycle", "cross-process-key")
	if err != nil {
		t.Fatalf("parent lock after helper exit: %v", err)
	}
	unlock()
}

func startHelperProcess(cmd *exec.Cmd) (*exec.Cmd, error) {
	cmd.Env = os.Environ()
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	return cmd, nil
}

func waitForFile(t *testing.T, path string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		if _, err := os.Stat(path); err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("helper did not create %s", path)
		}
		time.Sleep(5 * time.Millisecond)
	}
}
