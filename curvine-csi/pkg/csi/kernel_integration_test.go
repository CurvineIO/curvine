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
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
	"golang.org/x/sys/unix"
)

// TestKernelStagePublishUnstageWithLiveFUSE exercises the production
// Stage -> Publish (read-write and read-only) -> Unpublish -> Unstage path
// against a real FUSE mount and the real kernel mount namespace. It is gated
// because it needs root, /dev/fuse, mount(2) privileges and libfuse3 build
// tools; run it explicitly with CURVINE_CSI_KERNEL_INTEGRATION=1.
func TestKernelStagePublishUnstageWithLiveFUSE(t *testing.T) {
	if os.Getenv("CURVINE_CSI_KERNEL_INTEGRATION") != "1" {
		t.Skip("set CURVINE_CSI_KERNEL_INTEGRATION=1 to run the real-kernel FUSE integration test")
	}
	if runtime.GOOS != "linux" {
		t.Skip("real-kernel FUSE integration requires Linux")
	}
	if os.Geteuid() != 0 {
		t.Skip("real-kernel FUSE integration requires root for mount(2)")
	}
	if _, err := os.Stat("/dev/fuse"); err != nil {
		t.Skipf("/dev/fuse unavailable: %v", err)
	}
	for _, tool := range []string{"cc", "pkg-config", "mountpoint", "mount"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skipf("real-kernel FUSE integration requires %s: %v", tool, err)
		}
	}
	logIntegrationVersions(t)

	pkgConfig, err := exec.Command("pkg-config", "--cflags", "--libs", "fuse3").Output()
	if err != nil {
		t.Fatalf("pkg-config fuse3: %v", err)
	}
	root, err := os.MkdirTemp("", "curvine-csi-kernel-integration-")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	helperBinary := filepath.Join(root, "fuse-helper")
	buildArgs := append([]string{
		filepath.Join("testdata", "fuse_helper.c"), "-o", helperBinary, "-Wall", "-Wextra", "-O2",
	}, strings.Fields(string(pkgConfig))...)
	if out, err := exec.Command("cc", buildArgs...).CombinedOutput(); err != nil {
		_ = os.RemoveAll(root)
		t.Fatalf("build libfuse3 helper: %v\n%s", err, out)
	}

	helperPID := 0
	mntPath := ""
	targetRW := filepath.Join(root, "target-rw")
	targetRO := filepath.Join(root, "target-ro")
	defer func() {
		for _, path := range []string{targetRW, targetRO, mntPath} {
			if path != "" {
				_ = umountLazy(path)
			}
		}
		if helperPID > 0 {
			waitProcessGone(t, helperPID, 5*time.Second, false)
		}
		_ = os.RemoveAll(root)
	}()

	t.Setenv(EnvFuseStagingBaseDir, filepath.Join(root, "staging"))
	t.Setenv("FUSE_BINARY_PATH", helperBinary)
	ms := newTestMountState(t)
	fm := NewFuseManager(ms)
	if fm.healthCheck != nil {
		defer fm.healthCheck.Stop()
	}
	n := &nodeService{mountState: ms, fuseManager: fm}

	const (
		master      = "127.0.0.1:8995"
		fsPath      = "/data"
		subName     = "pvc-kernel-integration"
		curvinePath = "/data/" + subName
	)
	volumeID := GenerateVolumeHandle(master, fsPath, subName)
	mntPath = ComputeFuseMntPath(GenerateMountKeyWithFuseParams(master, fsPath, nil))
	stagingPath := filepath.Join(root, "stage")

	abs, err := filepath.Abs(mntPath)
	if err != nil {
		t.Fatalf("resolve mnt path: %v", err)
	}
	mntPath = abs

	if _, err := n.NodeStageVolume(context.Background(), &csipb.NodeStageVolumeRequest{
		VolumeId:          volumeID,
		StagingTargetPath: stagingPath,
		VolumeContext: map[string]string{
			"master-addrs": master,
			"fs-path":      fsPath,
		},
	}); err != nil {
		t.Fatalf("NodeStageVolume: %v", err)
	}
	mount, ok := ms.FindMountForVolume(volumeID)
	if !ok || mount.FusePID <= 0 {
		t.Fatalf("mount state after stage = %+v ok=%v, want live FUSE PID", mount, ok)
	}
	helperPID = mount.FusePID
	mntEntry := requireSingleMountInfo(t, mntPath)
	if !strings.HasPrefix(mntEntry.fsType, "fuse") {
		t.Fatalf("FUSE mount %s filesystem type = %q, want fuse.*", mntPath, mntEntry.fsType)
	}
	if mntEntry.root != "/" || mntEntry.readOnly {
		t.Fatalf("FUSE mount %s = %+v, want root / read-write", mntPath, mntEntry)
	}
	t.Logf("stage ok: pid=%d fstype=%s dev=%s", helperPID, mntEntry.fsType, mntEntry.dev)

	publishContext := map[string]string{
		"master-addrs": master,
		"fs-path":      fsPath,
		"curvine-path": curvinePath,
	}
	if _, err := n.NodePublishVolume(context.Background(), publishRequest(volumeID, targetRW, publishContext)); err != nil {
		t.Fatalf("NodePublishVolume(read-write): %v", err)
	}
	rwEntry := requireSingleMountInfo(t, targetRW)
	if rwEntry.dev != mntEntry.dev || rwEntry.root != "/"+subName || rwEntry.readOnly {
		t.Fatalf("read-write bind %s = %+v, want dev %s root /%s rw", targetRW, rwEntry, mntEntry.dev, subName)
	}
	sourceInfo, err := os.Stat(filepath.Join(mntPath, subName))
	if err != nil {
		t.Fatalf("stat FUSE sub-path: %v", err)
	}
	targetInfo, err := os.Stat(targetRW)
	if err != nil {
		t.Fatalf("stat read-write target: %v", err)
	}
	if !os.SameFile(sourceInfo, targetInfo) {
		t.Fatalf("read-write target does not refer to FUSE sub-path inode")
	}
	t.Logf("publish rw ok: root=%s dev=%s", rwEntry.root, rwEntry.dev)

	readOnlyReq := publishRequest(volumeID, targetRO, publishContext)
	readOnlyReq.Readonly = true
	if _, err := n.NodePublishVolume(context.Background(), readOnlyReq); err != nil {
		t.Fatalf("NodePublishVolume(read-only): %v", err)
	}
	roEntry := requireSingleMountInfo(t, targetRO)
	if roEntry.dev != mntEntry.dev || roEntry.root != "/"+subName || !roEntry.readOnly {
		t.Fatalf("read-only bind %s = %+v, want dev %s root /%s ro", targetRO, roEntry, mntEntry.dev, subName)
	}
	if _, err := os.Stat(targetRO); err != nil {
		t.Fatalf("stat read-only target: %v", err)
	}
	t.Logf("publish ro ok: root=%s dev=%s ro=%v", roEntry.root, roEntry.dev, roEntry.readOnly)

	for _, target := range []string{targetRW, targetRO} {
		if _, err := n.NodeUnpublishVolume(context.Background(), &csipb.NodeUnpublishVolumeRequest{
			VolumeId: volumeID, TargetPath: target,
		}); err != nil {
			t.Fatalf("NodeUnpublishVolume(%s): %v", target, err)
		}
		if mountTableHasPath(t, target) {
			t.Fatalf("target %s still mounted after NodeUnpublishVolume", target)
		}
	}
	if _, err := n.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: volumeID}); err != nil {
		t.Fatalf("NodeUnstageVolume: %v", err)
	}
	if mountTableHasPath(t, mntPath) {
		t.Fatalf("FUSE mount %s still mounted after NodeUnstageVolume", mntPath)
	}
	if entries := ms.GetAllMounts(); len(entries) != 0 {
		t.Fatalf("mount state after unstage = %+v, want empty", entries)
	}
	waitProcessGone(t, helperPID, 5*time.Second, true)
	t.Logf("unpublish and unstage ok: mount and FUSE daemon removed")

	exercisePinnedPathKernelOps(t, root)
}

func exercisePinnedPathKernelOps(t *testing.T, root string) {
	t.Helper()
	mountRoot := filepath.Join(root, "pinned-root")
	if err := os.MkdirAll(mountRoot, 0700); err != nil {
		t.Fatalf("mkdir tmpfs root: %v", err)
	}
	if err := unix.Mount("tmpfs", mountRoot, "tmpfs", 0, ""); err != nil {
		t.Fatalf("mount tmpfs at %s: %v", mountRoot, err)
	}
	defer func() {
		if err := umountLazy(mountRoot); err != nil {
			t.Logf("unmount tmpfs %s: %v", mountRoot, err)
		}
	}()
	rootFd, err := openMountRootHandle(mountRoot)
	if err != nil {
		t.Fatalf("pin tmpfs root: %v", err)
	}
	defer unix.Close(rootFd)

	outside := filepath.Join(root, "outside")
	if err := os.MkdirAll(outside, 0700); err != nil {
		t.Fatalf("mkdir outside tree: %v", err)
	}
	if err := os.Symlink(outside, filepath.Join(mountRoot, "escape")); err != nil {
		t.Fatalf("create escape symlink: %v", err)
	}

	if _, _, err := openPublishSourceBeneath(rootFd, "escape"); !errors.Is(err, errBindSourceOutsideMount) {
		t.Fatalf("openat2 escape symlink error = %v, want errBindSourceOutsideMount", err)
	}
	if err := mkdirAllBeneathRoot(rootFd, "escape/child", 0750); !errors.Is(err, errBindSourceOutsideMount) {
		t.Fatalf("mkdirat escape symlink error = %v, want errBindSourceOutsideMount", err)
	}

	previousOpenat2 := openat2Path
	openat2Path = func(int, string, *unix.OpenHow) (int, error) {
		return -1, unix.ENOSYS
	}
	defer func() { openat2Path = previousOpenat2 }()

	if _, _, err := openPublishSourceBeneath(rootFd, "escape"); !errors.Is(err, errBindSourceOutsideMount) {
		t.Fatalf("openat fallback escape symlink error = %v, want errBindSourceOutsideMount", err)
	}
	if err := mkdirAllBeneathRoot(rootFd, "escape/child", 0750); !errors.Is(err, errBindSourceOutsideMount) {
		t.Fatalf("openat fallback mkdir escape symlink error = %v, want errBindSourceOutsideMount", err)
	}
	if err := mkdirAllBeneathRoot(rootFd, "nested/child", 0750); err != nil {
		t.Fatalf("openat fallback mkdirat: %v", err)
	}
	info, err := os.Stat(filepath.Join(mountRoot, "nested", "child"))
	if err != nil || !info.IsDir() {
		t.Fatalf("stat created tmpfs sub-path: info=%v err=%v", info, err)
	}
	srcFd, rootRel, err := openPublishSourceBeneath(rootFd, "nested/child")
	if err != nil {
		t.Fatalf("openat fallback open source: %v", err)
	}
	_ = unix.Close(srcFd)
	if rootRel != "/nested/child" {
		t.Fatalf("openat fallback source root = %q, want /nested/child", rootRel)
	}
	t.Logf("pinned path kernel ops ok: openat2/fallback symlink escape rejected, fallback mkdirat/open succeeded")
}

type integrationMountEntry struct {
	dev      string
	root     string
	fsType   string
	readOnly bool
}

func requireSingleMountInfo(t *testing.T, path string) integrationMountEntry {
	t.Helper()
	entries := readIntegrationMountInfo(t, path)
	if len(entries) != 1 {
		t.Fatalf("mountinfo entries for %s = %+v, want exactly 1", path, entries)
	}
	return entries[0]
}

func readIntegrationMountInfo(t *testing.T, path string) []integrationMountEntry {
	t.Helper()
	data, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		t.Fatalf("read mountinfo: %v", err)
	}
	clean := filepath.Clean(path)
	var entries []integrationMountEntry
	for _, line := range strings.Split(string(data), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		fields := strings.Split(line, " ")
		separator := -1
		for i := 6; i < len(fields); i++ {
			if fields[i] == "-" {
				separator = i
				break
			}
		}
		if separator < 6 || len(fields) < separator+4 {
			continue
		}
		mountPoint, err := unescapeMountPath(fields[4])
		if err != nil || filepath.Clean(mountPoint) != clean {
			continue
		}
		root, err := unescapeMountPath(fields[3])
		if err != nil {
			t.Fatalf("unescape mount root %q: %v", fields[3], err)
		}
		readOnly := false
		for _, option := range strings.Split(fields[5], ",") {
			if option == "ro" {
				readOnly = true
			}
		}
		entries = append(entries, integrationMountEntry{
			dev:      fields[2],
			root:     filepath.Clean(root),
			fsType:   fields[separator+1],
			readOnly: readOnly,
		})
	}
	return entries
}

func mountTableHasPath(t *testing.T, path string) bool {
	t.Helper()
	return len(readIntegrationMountInfo(t, path)) > 0
}

func waitProcessGone(t *testing.T, pid int, timeout time.Duration, report bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if _, err := os.Stat(filepath.Join("/proc", strconv.Itoa(pid))); err != nil {
			if os.IsNotExist(err) {
				return
			}
		}
		if time.Now().After(deadline) {
			if report {
				t.Fatalf("process %d still present after %s", pid, timeout)
			}
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func logIntegrationVersions(t *testing.T) {
	t.Helper()
	commands := []struct {
		name string
		args []string
	}{
		{"kernel", []string{"uname", "-srmo"}},
		{"util-linux mount", []string{"mount", "--version"}},
		{"libfuse3", []string{"pkg-config", "--modversion", "fuse3"}},
		{"fusermount3", []string{"fusermount3", "-V"}},
	}
	for _, c := range commands {
		out, err := exec.Command(c.args[0], c.args[1:]...).CombinedOutput()
		if err != nil {
			t.Logf("%s: unavailable (%v)", c.name, err)
			continue
		}
		t.Logf("%s: %s", c.name, strings.TrimSpace(string(out)))
	}
}
