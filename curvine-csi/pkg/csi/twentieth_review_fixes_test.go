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
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/sys/unix"
)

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

func TestOpenPublishFallbackWhenOpenat2Unsupported(t *testing.T) {
	for _, unsupportedErr := range []error{unix.ENOSYS, unix.EOPNOTSUPP} {
		t.Run(unsupportedErr.Error(), func(t *testing.T) {
			stubOpenat2Unsupported(t, unsupportedErr)

			mntPath := filepath.Join(t.TempDir(), "mount")
			if err := os.MkdirAll(filepath.Join(mntPath, "real"), 0750); err != nil {
				t.Fatalf("MkdirAll: %v", err)
			}
			hostSubPath := filepath.Join(mntPath, "real", "child")

			rootFd, err := openMountRootHandle(mntPath)
			if err != nil {
				t.Fatalf("openMountRootHandle: %v", err)
			}
			defer unix.Close(rootFd)

			n := &nodeService{}
			if err := n.ensurePublishSubPath(mntPath, hostSubPath, rootFd, 0750); err != nil {
				t.Fatalf("ensurePublishSubPath: %v", err)
			}
			if info, err := os.Stat(filepath.Join(mntPath, "real", "child")); err != nil || !info.IsDir() {
				t.Fatalf("fallback mkdir did not create sub-path: info=%v err=%v", info, err)
			}

			source, err := n.openPinnedPublishSource(mntPath, hostSubPath, rootFd)
			if err != nil {
				t.Fatalf("openPinnedPublishSource: %v", err)
			}
			defer source.release()
			if !source.pinned() {
				t.Fatal("handle-relative fallback publish source did not report a pinned fd")
			}
			if got := source.bindPath(); !strings.HasPrefix(got, "/proc/") {
				t.Fatalf("fallback bind path = %q, want pinned /proc fd path", got)
			}
			if source.root != "/real/child" {
				t.Fatalf("fallback source root = %q, want /real/child", source.root)
			}
		})
	}
}

func TestOpenPublishFallbackRejectsEscapingSymlinkWhenOpenat2Unsupported(t *testing.T) {
	stubOpenat2Unsupported(t, unix.ENOSYS)

	mntPath := filepath.Join(t.TempDir(), "mount")
	outside := filepath.Join(t.TempDir(), "outside")
	if err := os.MkdirAll(mntPath, 0750); err != nil {
		t.Fatalf("MkdirAll mount: %v", err)
	}
	if err := os.MkdirAll(outside, 0750); err != nil {
		t.Fatalf("MkdirAll outside: %v", err)
	}
	if err := os.Symlink(outside, filepath.Join(mntPath, "escape")); err != nil {
		t.Fatalf("Symlink: %v", err)
	}
	hostSubPath := filepath.Join(mntPath, "escape", "new")

	rootFd, err := openMountRootHandle(mntPath)
	if err != nil {
		t.Fatalf("openMountRootHandle: %v", err)
	}
	defer unix.Close(rootFd)

	n := &nodeService{}
	if err := n.ensurePublishSubPath(mntPath, hostSubPath, rootFd, 0750); !errors.Is(err, errBindSourceOutsideMount) {
		t.Fatalf("ensurePublishSubPath error = %v, want errBindSourceOutsideMount", err)
	}
	if _, err := os.Stat(filepath.Join(outside, "new")); !os.IsNotExist(err) {
		t.Fatalf("fallback mkdir created directory outside mount: %v", err)
	}
	if _, err := n.openPinnedPublishSource(mntPath, hostSubPath, rootFd); !errors.Is(err, errBindSourceOutsideMount) {
		t.Fatalf("openPinnedPublishSource error = %v, want errBindSourceOutsideMount", err)
	}
}

func TestOpenPublishFallbackRejectsInMountSymlinkWhenOpenat2Unsupported(t *testing.T) {
	stubOpenat2Unsupported(t, unix.ENOSYS)

	mntPath := filepath.Join(t.TempDir(), "mount")
	if err := os.MkdirAll(filepath.Join(mntPath, "real"), 0750); err != nil {
		t.Fatalf("MkdirAll real: %v", err)
	}
	if err := os.Symlink("real", filepath.Join(mntPath, "alias")); err != nil {
		t.Fatalf("Symlink alias: %v", err)
	}
	hostSubPath := filepath.Join(mntPath, "alias", "child")

	rootFd, err := openMountRootHandle(mntPath)
	if err != nil {
		t.Fatalf("openMountRootHandle: %v", err)
	}
	defer unix.Close(rootFd)

	n := &nodeService{}
	if err := n.ensurePublishSubPath(mntPath, hostSubPath, rootFd, 0750); !errors.Is(err, errBindSourceOutsideMount) {
		t.Fatalf("ensurePublishSubPath error = %v, want errBindSourceOutsideMount", err)
	}
	if _, err := os.Stat(filepath.Join(mntPath, "real", "child")); !os.IsNotExist(err) {
		t.Fatalf("fallback mkdir followed an in-mount symlink: %v", err)
	}
	if _, err := n.openPinnedPublishSource(mntPath, hostSubPath, rootFd); !errors.Is(err, errBindSourceOutsideMount) {
		t.Fatalf("openPinnedPublishSource error = %v, want errBindSourceOutsideMount", err)
	}
}
