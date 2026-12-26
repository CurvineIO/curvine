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
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

const EnvCSILockDir = "CURVINE_CSI_LOCK_DIR"

var errCrossProcessLockInterrupted = errors.New("cross-process lock interrupted")

// csiLockDir returns the shared directory for cross-process lock files. Locking
// is fail-closed: an unusable directory fails the operation instead of falling
// back to a per-container path that other CSI plugin instances cannot see.
func csiLockDir() (string, error) {
	if value := strings.TrimSpace(os.Getenv(EnvCSILockDir)); value != "" {
		if !filepath.IsAbs(value) {
			return "", fmt.Errorf("%s must be an absolute path, got %q", EnvCSILockDir, value)
		}
		dir := filepath.Join(filepath.Clean(value), ".locks")
		if err := os.MkdirAll(dir, 0700); err != nil {
			return "", fmt.Errorf("create CSI lock directory %s: %w", dir, err)
		}
		return dir, nil
	}
	shared := filepath.Join(ResolveFuseStagingBaseDir(), ".locks")
	if err := os.MkdirAll(shared, 0700); err != nil {
		return "", fmt.Errorf("create shared CSI lock directory %s: %w", shared, err)
	}
	return shared, nil
}

func openCrossProcessLock(kind, key string) (*os.File, string, error) {
	dir, err := csiLockDir()
	if err != nil {
		return nil, "", err
	}
	sum := sha256.Sum256([]byte(key))
	lockPath := filepath.Join(dir, fmt.Sprintf("%s-%s.lock", kind, hex.EncodeToString(sum[:16])))
	file, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, "", fmt.Errorf("open CSI lock %s: %w", lockPath, err)
	}
	return file, lockPath, nil
}

func crossProcessUnlock(file *os.File) func() {
	return func() {
		_ = unix.Flock(int(file.Fd()), unix.LOCK_UN)
		_ = file.Close()
	}
}

func tryAcquireCrossProcessLock(ctx context.Context, kind, key string) (func(), bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	file, lockPath, err := openCrossProcessLock(kind, key)
	if err != nil {
		return nil, false, err
	}
	for {
		err = unix.Flock(int(file.Fd()), unix.LOCK_EX|unix.LOCK_NB)
		if err == nil {
			return crossProcessUnlock(file), true, nil
		}
		if errors.Is(err, syscall.EINTR) {
			continue
		}
		_ = file.Close()
		if errors.Is(err, unix.EWOULDBLOCK) || errors.Is(err, unix.EAGAIN) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("lock %s: %w", lockPath, err)
	}
}

func acquireCrossProcessLock(ctx context.Context, kind, key string) (func(), error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	dir, err := csiLockDir()
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256([]byte(key))
	lockPath := filepath.Join(dir, fmt.Sprintf("%s-%s.lock", kind, hex.EncodeToString(sum[:16])))
	file, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, fmt.Errorf("open CSI lock %s: %w", lockPath, err)
	}
	for {
		err = unix.Flock(int(file.Fd()), unix.LOCK_EX|unix.LOCK_NB)
		if err == nil {
			break
		}
		if errors.Is(err, syscall.EINTR) {
			continue
		}
		if !errors.Is(err, unix.EWOULDBLOCK) && !errors.Is(err, unix.EAGAIN) {
			_ = file.Close()
			return nil, fmt.Errorf("lock %s: %w", lockPath, err)
		}
		timer := time.NewTimer(5 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			_ = file.Close()
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
	return crossProcessUnlock(file), nil
}

func (fm *FuseManager) lockMountLifecycle(ctx context.Context, mntPath, clusterID string) (func(), error) {
	return acquireCrossProcessLock(ctx, "mount", mountLifecycleKey(mntPath, clusterID))
}
