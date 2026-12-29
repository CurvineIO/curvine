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
	"fmt"
	"os"
	"testing"
)

func TestMain(m *testing.M) {
	base, err := os.MkdirTemp("", "curvine-csi-standalone-test-*")
	if err != nil {
		fmt.Fprintf(os.Stderr, "create standalone test mount base: %v\n", err)
		os.Exit(1)
	}
	if err := os.Setenv(EnvStandaloneHostMountBaseDir, base); err != nil {
		_ = os.RemoveAll(base)
		fmt.Fprintf(os.Stderr, "set %s: %v\n", EnvStandaloneHostMountBaseDir, err)
		os.Exit(1)
	}
	// Tests that spawn helper processes may pre-set a shared lock directory;
	// keep it so the child observes the same lock files as its parent.
	lockDir := os.Getenv(EnvCSILockDir)
	var ownedLockDir string
	if lockDir == "" {
		lockDir, err = os.MkdirTemp("", "curvine-csi-lock-test-*")
		if err != nil {
			_ = os.RemoveAll(base)
			fmt.Fprintf(os.Stderr, "create CSI lock test dir: %v\n", err)
			os.Exit(1)
		}
		ownedLockDir = lockDir
		if err := os.Setenv(EnvCSILockDir, lockDir); err != nil {
			_ = os.RemoveAll(base)
			_ = os.RemoveAll(lockDir)
			fmt.Fprintf(os.Stderr, "set %s: %v\n", EnvCSILockDir, err)
			os.Exit(1)
		}
	}
	code := m.Run()
	if ownedLockDir != "" {
		if err := os.RemoveAll(ownedLockDir); err != nil {
			fmt.Fprintf(os.Stderr, "remove CSI lock test dir: %v\n", err)
			if code == 0 {
				code = 1
			}
		}
	}
	if err := os.RemoveAll(base); err != nil {
		fmt.Fprintf(os.Stderr, "remove standalone test mount base: %v\n", err)
		if code == 0 {
			code = 1
		}
	}
	os.Exit(code)
}
