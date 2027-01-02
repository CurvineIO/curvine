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
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

func launchReadinessRequest(t *testing.T, key string) (fuseSpawnRequest, string) {
	t.Helper()
	req := fuseSpawnRequest{
		MntPath:     filepath.Join(t.TempDir(), "fuse-mount"),
		ClusterID:   "cluster-readiness",
		MasterAddrs: "m1:8995",
		FSPath:      "/data",
		MountKey:    key,
	}
	logPath := filepath.Join("/tmp", fmt.Sprintf("curvine-fuse-%s.log",
		strings.ReplaceAll(req.MountKey, "/", "_")))
	return req, logPath
}

func cleanupReadinessProcess(proc *FuseProcess, logPath string) {
	if proc != nil && proc.Cmd != nil && proc.Cmd.Process != nil {
		_ = proc.Cmd.Process.Kill()
		_, _ = proc.Cmd.Process.Wait()
	}
	if logPath != "" {
		_ = os.Remove(logPath)
	}
}

func TestLaunchFuseProcessDebugSwitch(t *testing.T) {
	useFakeFuseBinary(t)
	for _, tc := range []struct {
		name  string
		env   string
		param string
		want  int
	}{
		{"both enabled", "true", "true", 1},
		{"numeric env and parameter", "1", "true", 1},
		{"environment only", "1", "", 1},
		{"parameter only", "", "true", 1},
		{"false leaves environment enabled", "true", "false", 1},
		{"neither enabled", "", "", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("FUSE_DEBUG_ENABLED", tc.env)
			req, logPath := launchReadinessRequest(t, fmt.Sprintf("debug-%d", time.Now().UnixNano()))
			if tc.param != "" {
				req.FuseParams = map[string]string{"debug": tc.param}
			}
			fm := &FuseManager{
				processAliveFn:     func(int) bool { return true },
				verifyMountPointFn: func(string) error { return nil },
			}
			proc, err := fm.launchFuseProcess(context.Background(), req)
			defer cleanupReadinessProcess(proc, logPath)
			if err != nil {
				t.Fatal(err)
			}
			got := 0
			for _, arg := range proc.Cmd.Args[1:] {
				if arg == "-d" || arg == "--debug" {
					got++
				}
			}
			if got != tc.want {
				t.Fatalf("got %d debug switches, want %d in %q", got, tc.want, proc.Cmd.Args)
			}
		})
	}
}

func TestLaunchFuseProcessReturnsWhenMountIsAlreadyReady(t *testing.T) {
	useFakeFuseBinary(t)
	req, logPath := launchReadinessRequest(t, fmt.Sprintf("ready-fast-%d", time.Now().UnixNano()))

	var verifyCalls atomic.Int32
	fm := &FuseManager{
		processAliveFn: func(int) bool { return true },
		verifyMountPointFn: func(string) error {
			verifyCalls.Add(1)
			return nil
		},
	}
	startedAt := time.Now()
	proc, err := fm.launchFuseProcess(context.Background(), req)
	elapsed := time.Since(startedAt)
	if err != nil {
		t.Fatalf("launchFuseProcess: %v", err)
	}
	defer cleanupReadinessProcess(proc, logPath)

	if got := verifyCalls.Load(); got != 1 {
		t.Fatalf("verify calls = %d, want 1", got)
	}
	if elapsed >= 400*time.Millisecond {
		t.Fatalf("fast-ready launch elapsed = %s, want no fixed 500ms wait", elapsed)
	}
}

func TestLaunchFuseProcessPollsUntilMountIsReady(t *testing.T) {
	useFakeFuseBinary(t)
	req, logPath := launchReadinessRequest(t, fmt.Sprintf("ready-poll-%d", time.Now().UnixNano()))

	var verifyCalls atomic.Int32
	fm := &FuseManager{
		launchVerifyTimeout:      time.Second,
		launchVerifyPollInterval: 20 * time.Millisecond,
		processAliveFn:           func(int) bool { return true },
		verifyMountPointFn: func(string) error {
			if verifyCalls.Add(1) < 3 {
				return errors.New("mount point not ready")
			}
			return nil
		},
	}
	startedAt := time.Now()
	proc, err := fm.launchFuseProcess(context.Background(), req)
	elapsed := time.Since(startedAt)
	if err != nil {
		t.Fatalf("launchFuseProcess: %v", err)
	}
	defer cleanupReadinessProcess(proc, logPath)

	if got := verifyCalls.Load(); got != 3 {
		t.Fatalf("verify calls = %d, want 3", got)
	}
	if elapsed < 25*time.Millisecond {
		t.Fatalf("polled launch elapsed = %s, want at least two poll intervals", elapsed)
	}
}

func TestLaunchFuseProcessVerificationFailureKillsProcessAndCleansUp(t *testing.T) {
	dir := t.TempDir()
	pidFile := filepath.Join(dir, "fuse.pid")
	script := fmt.Sprintf("#!/bin/sh\necho $$ > %s\nexec sleep 30\n", pidFile)
	fusePath := filepath.Join(dir, "curvine-fuse")
	if err := os.WriteFile(fusePath, []byte(script), 0755); err != nil {
		t.Fatalf("write fake fuse binary: %v", err)
	}
	t.Setenv("FUSE_BINARY_PATH", fusePath)

	mntPath := filepath.Join(dir, "fuse-mount")
	if err := os.MkdirAll(mntPath, 0750); err != nil {
		t.Fatalf("create mount dir: %v", err)
	}
	key := fmt.Sprintf("ready-fail-%d", time.Now().UnixNano())
	logPath := filepath.Join("/tmp", fmt.Sprintf("curvine-fuse-%s.log", key))
	defer os.Remove(logPath)

	fm := &FuseManager{
		mountedInTable:           func(string) (bool, error) { return false, nil },
		lazyUnmount:              func(string) error { return nil },
		processAliveFn:           func(int) bool { return true },
		launchVerifyTimeout:      40 * time.Millisecond,
		launchVerifyPollInterval: 5 * time.Millisecond,
		verifyMountPointFn: func(string) error {
			return errors.New("not a mount point")
		},
	}
	req := fuseSpawnRequest{
		MntPath:     mntPath,
		ClusterID:   "cluster-readiness",
		MasterAddrs: "m1:8995",
		FSPath:      "/data",
		MountKey:    key,
	}

	startedAt := time.Now()
	proc, err := fm.launchFuseProcess(context.Background(), req)
	elapsed := time.Since(startedAt)
	if err == nil {
		t.Fatal("launchFuseProcess succeeded despite verification failure")
	}
	if proc != nil {
		t.Fatalf("launchFuseProcess returned process %+v alongside error", proc)
	}
	if !strings.Contains(err.Error(), "failed to verify mount point") {
		t.Fatalf("error = %v, want failed to verify mount point", err)
	}
	if elapsed > time.Second {
		t.Fatalf("failure path elapsed = %s, want bounded timeout", elapsed)
	}

	pidData, readErr := os.ReadFile(pidFile)
	if readErr != nil {
		t.Fatalf("read fake fuse pid: %v", readErr)
	}
	var pid int
	if _, scanErr := fmt.Sscanf(strings.TrimSpace(string(pidData)), "%d", &pid); scanErr != nil {
		t.Fatalf("parse fake fuse pid %q: %v", string(pidData), scanErr)
	}
	deadline := time.Now().Add(time.Second)
	for syscall.Kill(pid, 0) == nil && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if killErr := syscall.Kill(pid, 0); killErr == nil {
		t.Fatalf("FUSE process %d still alive after verification failure", pid)
	}
	info, statErr := os.Stat(mntPath)
	if statErr != nil || !info.IsDir() {
		t.Fatalf("mount point directory was not recreated after cleanup: stat=%v err=%v", info, statErr)
	}
}

func TestLaunchFuseProcessVerificationTimeoutKeepsRunningProcess(t *testing.T) {
	useFakeFuseBinary(t)
	req, logPath := launchReadinessRequest(t, fmt.Sprintf("ready-timeout-%d", time.Now().UnixNano()))

	release := make(chan struct{})
	fm := &FuseManager{
		launchVerifyTimeout:      50 * time.Millisecond,
		launchVerifyPollInterval: 5 * time.Millisecond,
		processAliveFn:           func(int) bool { return true },
		verifyMountPointFn: func(string) error {
			<-release
			return nil
		},
	}
	proc, err := fm.launchFuseProcess(context.Background(), req)
	close(release)
	if err != nil {
		t.Fatalf("launchFuseProcess: %v", err)
	}
	defer cleanupReadinessProcess(proc, logPath)
	if proc == nil || proc.Cmd == nil || proc.Cmd.Process == nil {
		t.Fatal("timeout path did not return running process")
	}
}

func TestLaunchFuseProcessFailsFastWhenProcessExits(t *testing.T) {
	useFakeFuseBinary(t)
	req, logPath := launchReadinessRequest(t, fmt.Sprintf("ready-exit-%d", time.Now().UnixNano()))
	defer os.Remove(logPath)

	var aliveChecks atomic.Int32
	var verifyCalls atomic.Int32
	fm := &FuseManager{
		mountedInTable:           func(string) (bool, error) { return false, nil },
		lazyUnmount:              func(string) error { return nil },
		launchVerifyTimeout:      2 * time.Second,
		launchVerifyPollInterval: 20 * time.Millisecond,
		processAliveFn: func(int) bool {
			return aliveChecks.Add(1) == 1
		},
		verifyMountPointFn: func(string) error {
			verifyCalls.Add(1)
			return errors.New("mount point not ready")
		},
	}

	startedAt := time.Now()
	proc, err := fm.launchFuseProcess(context.Background(), req)
	elapsed := time.Since(startedAt)
	if err == nil {
		t.Fatal("launchFuseProcess succeeded after FUSE process exited")
	}
	if proc != nil {
		t.Fatalf("launchFuseProcess returned process %+v alongside error", proc)
	}
	if !strings.Contains(err.Error(), "FUSE process exited before mount point became ready") {
		t.Fatalf("error = %v, want process exited before mount ready", err)
	}
	if !errors.Is(err, errFuseLaunchProcessExited) {
		t.Fatalf("error = %v, want errors.Is(err, errFuseLaunchProcessExited)", err)
	}
	if got := verifyCalls.Load(); got != 1 {
		t.Fatalf("verify calls = %d, want 1", got)
	}
	if elapsed > time.Second {
		t.Fatalf("early exit elapsed = %s, want fast failure before 2s timeout", elapsed)
	}
}
