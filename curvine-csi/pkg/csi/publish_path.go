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
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"

	"golang.org/x/sys/unix"
)

// publishSource is a bind source pinned beneath the FUSE mount root. The open
// directory handle keeps the validated inode reachable even if another writer
// replaces a symlink or renames the path before mount(2).
type publishSource struct {
	mu   sync.Mutex
	fd   int
	refs int
	root string
}

func newPinnedPublishSource(fd int, root string) *publishSource {
	return &publishSource{fd: fd, root: root}
}

// publishOps isolates the kernel-facing pinned-mount operations from the node
// publish state machine. Production always uses hostPublishOps; tests inject a
// fake that follows the same pinned-handle control flow instead of a separate
// lexical fallback path.
type publishOps interface {
	pinMountRoot(mntPath string) (int, string, error)
	verifyPinnedMountRoot(rootFd int, expectedID, mntPath string) error
	ensureSubPath(mntPath, hostSubPath string, rootFd int, perm os.FileMode) error
	openSource(mntPath, hostSubPath string, rootFd int) (*publishSource, error)
}

type hostPublishOps struct{}

func (n *nodeService) publishOperations() publishOps {
	if n.publishOps != nil {
		return n.publishOps
	}
	return hostPublishOps{}
}

func (s *publishSource) setRefs(n int) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.refs = n
	if n == 0 && s.fd >= 0 {
		_ = unix.Close(s.fd)
		s.fd = -1
	}
}

func (s *publishSource) release() {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.refs > 0 {
		s.refs--
	}
	if s.refs == 0 && s.fd >= 0 {
		_ = unix.Close(s.fd)
		s.fd = -1
	}
}

func (s *publishSource) bindPath() string {
	if s == nil {
		return ""
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fd < 0 {
		return ""
	}
	return procFDPath(s.fd)
}

func (s *publishSource) pinned() bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.fd >= 0
}

func procFDPath(fd int) string {
	return fmt.Sprintf("/proc/%d/fd/%d", os.Getpid(), fd)
}

func openMountRootHandle(mntPath string) (int, error) {
	fd, err := unix.Open(mntPath, unix.O_PATH|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return -1, err
	}
	return fd, nil
}

func mountIDForPath(target string) (string, error) {
	data, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		return "", err
	}
	return mountIDForPathData(data, target)
}

func mountIDForPathData(data []byte, target string) (string, error) {
	entries, err := parseMountInfoEntries(data)
	if err != nil {
		return "", err
	}
	mounts := make(map[string]bool, len(entries))
	for path := range entries {
		mounts[path] = true
	}
	cleanup := newMountCleanup()
	resolved, err := cleanup.resolveMountPath(context.Background(), target, mounts)
	if err != nil {
		return "", err
	}
	bestID := 0
	best := ""
	for _, entry := range entries[resolved] {
		id, convErr := strconv.Atoi(entry.id)
		if convErr != nil {
			continue
		}
		if best == "" || id > bestID {
			bestID = id
			best = entry.id
		}
	}
	return best, nil
}

func pinnedMountRootID(rootFd int) (string, error) {
	data, err := os.ReadFile(fmt.Sprintf("/proc/self/fdinfo/%d", rootFd))
	if err != nil {
		return "", err
	}
	for _, line := range strings.Split(string(data), "\n") {
		if strings.HasPrefix(line, "mnt_id:") {
			return strings.TrimSpace(strings.TrimPrefix(line, "mnt_id:")), nil
		}
	}
	return "", fmt.Errorf("mount id missing from fdinfo for fd %d", rootFd)
}

func verifyPinnedMountRoot(rootFd int, expectedID, mntPath string) error {
	if rootFd < 0 {
		return nil
	}
	if expectedID == "" {
		return fmt.Errorf("%w: pinned mount root for %s has no mount id", errStageOwnershipLost, mntPath)
	}
	actual, err := pinnedMountRootID(rootFd)
	if err != nil {
		return fmt.Errorf("verify pinned mount root: %w", err)
	}
	if actual != expectedID {
		return fmt.Errorf("%w: pinned root mount id is %s, expected %s", errStageOwnershipLost, actual, expectedID)
	}
	current, err := mountIDForPath(mntPath)
	if err != nil {
		return fmt.Errorf("verify current mount id for %s: %w", mntPath, err)
	}
	if current != expectedID {
		return fmt.Errorf("%w: mount %s is now mount id %q, expected %q", errStageOwnershipLost, mntPath, current, expectedID)
	}
	return nil
}

func dupPinnedRootFD(rootFd int) (int, error) {
	if rootFd < 0 {
		return -1, nil
	}
	dup, err := unix.FcntlInt(uintptr(rootFd), unix.F_DUPFD_CLOEXEC, 0)
	if err != nil {
		return -1, fmt.Errorf("duplicate pinned mount root fd %d: %w", rootFd, err)
	}
	return dup, nil
}

func (s *publishMountState) closePinnedRoot() {
	if s.rootFd >= 0 {
		_ = unix.Close(s.rootFd)
		s.rootFd = -1
	}
}

func (n *nodeService) pinMountRoot(mntPath string) (int, string, error) {
	return n.publishOperations().pinMountRoot(mntPath)
}

func (hostPublishOps) pinMountRoot(mntPath string) (int, string, error) {
	expectedID, err := mountIDForPath(mntPath)
	if err != nil {
		return -1, "", fmt.Errorf("resolve mount id for %s: %w", mntPath, err)
	}
	if expectedID == "" {
		return -1, "", fmt.Errorf("mount %s is not present in the mount table", mntPath)
	}
	fd, err := openMountRootHandle(mntPath)
	if err != nil {
		return -1, "", fmt.Errorf("open mount root %s: %w", mntPath, err)
	}
	actual, idErr := pinnedMountRootID(fd)
	if idErr != nil {
		_ = unix.Close(fd)
		return -1, "", fmt.Errorf("read pinned mount root id for %s: %w", mntPath, idErr)
	}
	if actual != expectedID {
		_ = unix.Close(fd)
		return -1, "", fmt.Errorf("pinned mount root %s changed: expected mount id %s, got %s", mntPath, expectedID, actual)
	}
	return fd, expectedID, nil
}

func (hostPublishOps) verifyPinnedMountRoot(rootFd int, expectedID, mntPath string) error {
	return verifyPinnedMountRoot(rootFd, expectedID, mntPath)
}

// openat2Path is a seam so tests can exercise kernels without openat2.
var openat2Path = func(dirfd int, path string, how *unix.OpenHow) (int, error) {
	return unix.Openat2(dirfd, path, how)
}

func openPublishPathBeneath(rootFd int, rel string, flags uint64) (int, error) {
	if rel == "" || rel == "." {
		return unix.Openat(rootFd, ".", int(flags)|unix.O_CLOEXEC, 0)
	}
	how := &unix.OpenHow{
		Flags:   flags,
		Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_MAGICLINKS,
	}
	for attempt := 0; attempt < 3; attempt++ {
		fd, err := openat2Path(rootFd, rel, how)
		if err == nil {
			return fd, nil
		}
		if errors.Is(err, unix.EAGAIN) {
			continue
		}
		if errors.Is(err, unix.ENOSYS) || errors.Is(err, unix.EOPNOTSUPP) {
			return openPublishPathBeneathNoSymlinks(rootFd, rel, flags)
		}
		if errors.Is(err, unix.EXDEV) {
			return -1, fmt.Errorf("%w: %s", errBindSourceOutsideMount, rel)
		}
		return -1, err
	}
	return -1, fmt.Errorf("resolve %s beneath mount: too many concurrent changes", rel)
}

// openPublishPathBeneathNoSymlinks is the handle-relative fallback for kernels
// without openat2. It walks one component at a time from the pinned root with
// O_NOFOLLOW and rejects symlinks instead of returning a mutable pathname.
func openPublishPathBeneathNoSymlinks(rootFd int, rel string, flags uint64) (int, error) {
	parts := strings.Split(rel, "/")
	for _, part := range parts {
		if part == "" || part == "." || part == ".." {
			return -1, fmt.Errorf("%w: invalid component in %q", errBindSourceOutsideMount, rel)
		}
	}
	current := rootFd
	owned := false
	for i, part := range parts {
		openFlags := int(flags) | unix.O_NOFOLLOW | unix.O_CLOEXEC
		if i < len(parts)-1 {
			openFlags |= unix.O_DIRECTORY
		}
		fd, err := unix.Openat(current, part, openFlags, 0)
		if err != nil {
			symlink := errors.Is(err, unix.ENOTDIR) && pathComponentIsSymlink(current, part)
			if owned {
				_ = unix.Close(current)
			}
			if errors.Is(err, unix.ELOOP) || symlink {
				return -1, fmt.Errorf("%w: %s", errBindSourceOutsideMount, rel)
			}
			return -1, err
		}
		if owned {
			_ = unix.Close(current)
		}
		current = fd
		owned = true
		var st unix.Stat_t
		if err := unix.Fstat(fd, &st); err != nil {
			_ = unix.Close(fd)
			return -1, err
		}
		if st.Mode&unix.S_IFMT == unix.S_IFLNK {
			_ = unix.Close(fd)
			return -1, fmt.Errorf("%w: %s", errBindSourceOutsideMount, rel)
		}
		if i < len(parts)-1 && st.Mode&unix.S_IFMT != unix.S_IFDIR {
			_ = unix.Close(fd)
			return -1, &os.PathError{Op: "openat", Path: part, Err: unix.ENOTDIR}
		}
	}
	return current, nil
}

func pathComponentIsSymlink(parentFd int, part string) bool {
	fd, err := unix.Openat(parentFd, part, unix.O_PATH|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return false
	}
	defer unix.Close(fd)
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return false
	}
	return st.Mode&unix.S_IFMT == unix.S_IFLNK
}

func openPublishSourceBeneath(rootFd int, rel string) (int, string, error) {
	srcFd, err := openPublishPathBeneath(rootFd, rel, unix.O_PATH|unix.O_CLOEXEC)
	if err != nil {
		return -1, "", err
	}
	root, err := mountRootForFD(rootFd, srcFd)
	if err != nil {
		_ = unix.Close(srcFd)
		return -1, "", err
	}
	return srcFd, root, nil
}

func mountRootForFD(rootFd, srcFd int) (string, error) {
	rootPath, err := os.Readlink(procFDPath(rootFd))
	if err != nil {
		return "", fmt.Errorf("resolve mount root handle: %w", err)
	}
	srcPath, err := os.Readlink(procFDPath(srcFd))
	if err != nil {
		return "", fmt.Errorf("resolve source handle: %w", err)
	}
	rel, err := filepath.Rel(rootPath, srcPath)
	if err != nil || filepath.IsAbs(rel) || relativeEscapesBase(rel) {
		return "", fmt.Errorf("%w: %s", errBindSourceOutsideMount, srcPath)
	}
	return mountRootFromRel(rel), nil
}

func relativeMountSubPath(mntPath, hostSubPath string) (string, error) {
	cleanMount := filepath.Clean(mntPath)
	cleanHost := filepath.Clean(hostSubPath)
	rel, err := filepath.Rel(cleanMount, cleanHost)
	if err != nil || filepath.IsAbs(rel) || relativeEscapesBase(rel) {
		return "", fmt.Errorf("%w: %s", errBindSourceOutsideMount, hostSubPath)
	}
	if rel == "." {
		return "", nil
	}
	return filepath.ToSlash(rel), nil
}

// mkdirAllBeneathRoot creates missing path components relative to a pinned
// mount-root handle. Existing components are validated with openat2 so a
// symlink escaping the mount is rejected before any directory is created; each
// missing component is created with mkdirat on the pinned parent handle.
func mkdirAllBeneathRoot(rootFd int, rel string, perm fs.FileMode) error {
	if rel == "" || rel == "." {
		return nil
	}
	parts := strings.Split(rel, "/")
	for i := range parts {
		if parts[i] == "" || parts[i] == "." || parts[i] == ".." {
			return fmt.Errorf("%w: invalid component in %q", errBindSourceOutsideMount, rel)
		}
	}
	for i, part := range parts {
		prefix := strings.Join(parts[:i+1], "/")
		fd, err := openPublishPathBeneath(rootFd, prefix, unix.O_PATH|unix.O_DIRECTORY|unix.O_CLOEXEC)
		if err == nil {
			_ = unix.Close(fd)
			continue
		}
		if !errors.Is(err, unix.ENOENT) {
			if errors.Is(err, unix.ENOTDIR) {
				return fmt.Errorf("mount sub-path %s is not a directory: %w", prefix, err)
			}
			return fmt.Errorf("validate mount sub-path %s: %w", prefix, err)
		}
		parentFd := rootFd
		closeParent := false
		if i > 0 {
			parentPrefix := strings.Join(parts[:i], "/")
			parentFd, err = openPublishPathBeneath(rootFd, parentPrefix, unix.O_PATH|unix.O_DIRECTORY|unix.O_CLOEXEC)
			if err != nil {
				return fmt.Errorf("validate mount sub-path parent %s: %w", parentPrefix, err)
			}
			closeParent = true
		}
		mkErr := unix.Mkdirat(parentFd, part, uint32(perm))
		if closeParent {
			_ = unix.Close(parentFd)
		}
		if mkErr != nil && !errors.Is(mkErr, unix.EEXIST) {
			return fmt.Errorf("create mount sub-path %s: %w", prefix, mkErr)
		}
		reopenFd, reopenErr := openPublishPathBeneath(rootFd, prefix, unix.O_PATH|unix.O_DIRECTORY|unix.O_CLOEXEC)
		if reopenErr != nil {
			return fmt.Errorf("verify mount sub-path %s: %w", prefix, reopenErr)
		}
		_ = unix.Close(reopenFd)
	}
	return nil
}

func (n *nodeService) ensurePublishSubPath(mntPath, hostSubPath string, pinnedRootFd int, perm os.FileMode) error {
	return n.publishOperations().ensureSubPath(mntPath, hostSubPath, pinnedRootFd, perm)
}

func (hostPublishOps) ensureSubPath(mntPath, hostSubPath string, rootFd int, perm os.FileMode) error {
	if rootFd < 0 {
		return fmt.Errorf("pinned mount root unavailable for %s", mntPath)
	}
	rel, err := relativeMountSubPath(mntPath, hostSubPath)
	if err != nil {
		return err
	}
	return mkdirAllBeneathRoot(rootFd, rel, perm)
}

func (n *nodeService) openPinnedPublishSource(mntPath, hostSubPath string, pinnedRootFd int) (*publishSource, error) {
	return n.publishOperations().openSource(mntPath, hostSubPath, pinnedRootFd)
}

func (hostPublishOps) openSource(mntPath, hostSubPath string, rootFd int) (*publishSource, error) {
	if rootFd < 0 {
		return nil, fmt.Errorf("pinned mount root unavailable for %s", mntPath)
	}
	rel, err := relativeMountSubPath(mntPath, hostSubPath)
	if err != nil {
		return nil, err
	}
	srcFd, root, err := openPublishSourceBeneath(rootFd, rel)
	if err != nil {
		return nil, err
	}
	return newPinnedPublishSource(srcFd, root), nil
}
