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
	"fmt"
	"path/filepath"
	"testing"
	"time"
)

func TestLockTargetUsesFixedStripes(t *testing.T) {
	base, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	stripes := make(map[int]string)
	var pathA, pathB string
	for i := 0; i < 10000; i++ {
		path := filepath.Join(base, fmt.Sprintf("pod-%d", i), "volumes", "vol")
		stripe := targetLockStripe(path)
		if stripe < 0 || stripe >= targetLockStripeCount {
			t.Fatalf("targetLockStripe(%q) = %d, out of range", path, stripe)
		}
		if stripe != targetLockStripe(path) {
			t.Fatalf("targetLockStripe(%q) is not deterministic", path)
		}
		if prev, ok := stripes[stripe]; ok {
			pathA, pathB = prev, path
			break
		}
		stripes[stripe] = path
	}
	if pathA == "" || pathB == "" {
		t.Fatal("failed to find two paths sharing a target lock stripe")
	}

	var n nodeService
	unlockA, err := n.lockTarget(context.Background(), pathA)
	if err != nil {
		t.Fatalf("lockTarget(%q): %v", pathA, err)
	}
	acquired := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		unlockB, err := n.lockTarget(context.Background(), pathB)
		if err != nil {
			t.Errorf("lockTarget(%q): %v", pathB, err)
			return
		}
		close(acquired)
		unlockB()
	}()
	select {
	case <-acquired:
		t.Fatal("targets sharing a stripe acquired their lock concurrently")
	case <-time.After(50 * time.Millisecond):
	}
	unlockA()
	select {
	case <-acquired:
	case <-time.After(time.Second):
		t.Fatal("target lock was not released")
	}
	<-done
}
