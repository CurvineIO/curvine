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
	"testing"
	"time"
)

func TestDecodeMountsRejectsInvalidSnapshots(t *testing.T) {
	cases := []struct {
		name string
		data string
	}{
		{"null mount", `{"mounts":[null]}`},
		{"empty mount path", `{"mounts":[{"cluster-id":"c1"}]}`},
		{"relative mount path", `{"mounts":[{"mnt-path":"relative/path","cluster-id":"c1"}]}`},
		{"missing cluster id", `{"mounts":[{"mnt-path":"/mnt/a"}]}`},
		{"negative fuse pid", `{"mounts":[{"mnt-path":"/mnt/a","cluster-id":"c1","fuse-pid":-1}]}`},
		{"negative ref count", `{"mounts":[{"mnt-path":"/mnt/a","cluster-id":"c1","ref-count":-1}]}`},
		{"ref count drift", `{"mounts":[{"mnt-path":"/mnt/a","cluster-id":"c1","ref-count":2,"volumes":["vol-a"]}]}`},
		{"duplicate mount key", `{"mounts":[{"mnt-path":"/mnt/a","cluster-id":"c1"},{"mnt-path":"/mnt/a","cluster-id":"c1"}]}`},
		{"duplicate volume", `{"mounts":[{"mnt-path":"/mnt/a","cluster-id":"c1","ref-count":2,"volumes":["vol-a","vol-a"]}]}`},
		{"duplicate staged volume", `{"mounts":[{"mnt-path":"/mnt/a","cluster-id":"c1","staged-volumes":["vol-a","vol-a"]}]}`},
		{"overlapping published and staged volume", `{"mounts":[{"mnt-path":"/mnt/a","cluster-id":"c1","ref-count":1,"volumes":["vol-a"],"staged-volumes":["vol-a"]}]}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := decodeMounts([]byte(tc.data)); err == nil {
				t.Fatalf("decodeMounts accepted invalid snapshot: %s", tc.data)
			}
		})
	}
}

func TestReadSecretSnapshotHandlesAbsentAndInvalidData(t *testing.T) {
	ctx := context.Background()

	t.Run("absent secret", func(t *testing.T) {
		ms := &MountState{client: newTestK8sClient()}
		_, err := ms.readSecretSnapshot(ctx)
		if !errors.Is(err, errMountSecretSnapshotUnavailable) {
			t.Fatalf("readSecretSnapshot error = %v, want errMountSecretSnapshotUnavailable", err)
		}
	})

	t.Run("missing mounts key", func(t *testing.T) {
		client := newTestK8sClient()
		if err := client.CreateSecret(ctx, map[string]string{"other-key": "value"}); err != nil {
			t.Fatal(err)
		}
		ms := &MountState{client: client}
		_, err := ms.readSecretSnapshot(ctx)
		if !errors.Is(err, errMountSecretSnapshotUnavailable) {
			t.Fatalf("readSecretSnapshot error = %v, want errMountSecretSnapshotUnavailable", err)
		}
	})

	t.Run("empty mounts data", func(t *testing.T) {
		client := newTestK8sClient()
		if err := client.CreateSecret(ctx, map[string]string{SecretDataKeyMounts: ""}); err != nil {
			t.Fatal(err)
		}
		ms := &MountState{client: client}
		mounts, err := ms.readSecretSnapshot(ctx)
		if err != nil {
			t.Fatalf("readSecretSnapshot: %v", err)
		}
		if len(mounts) != 0 {
			t.Fatalf("mounts = %+v, want empty", mounts)
		}
	})

	t.Run("invalid snapshot", func(t *testing.T) {
		client := newTestK8sClient()
		if err := client.CreateSecret(ctx, map[string]string{SecretDataKeyMounts: `{"mounts":[`}); err != nil {
			t.Fatal(err)
		}
		ms := &MountState{client: client}
		if _, err := ms.readSecretSnapshot(ctx); err == nil {
			t.Fatal("readSecretSnapshot accepted invalid JSON")
		}
	})
}

func TestReadSecretSnapshotIsSortedAndDeepCopied(t *testing.T) {
	ctx := context.Background()
	client := newTestK8sClient()
	// Deliberately provide mounts in descending key order.
	data := `{"mounts":[` +
		`{"mnt-path":"/mnt/b","cluster-id":"c1","ref-count":1,"volumes":["vol-b"],"stage-ownership":{"vol-b":2}},` +
		`{"mnt-path":"/mnt/a","cluster-id":"c1","ref-count":1,"volumes":["vol-a"],"stage-ownership":{"vol-a":1}}]}`
	if err := client.CreateSecret(ctx, map[string]string{SecretDataKeyMounts: data}); err != nil {
		t.Fatal(err)
	}
	ms := &MountState{client: client}
	first, err := ms.readSecretSnapshot(ctx)
	if err != nil {
		t.Fatalf("readSecretSnapshot: %v", err)
	}
	if len(first) != 2 {
		t.Fatalf("mounts = %d, want 2", len(first))
	}
	if first[0].MntPath != "/mnt/a" || first[1].MntPath != "/mnt/b" {
		t.Fatalf("snapshot order = [%s %s], want [/mnt/a /mnt/b]", first[0].MntPath, first[1].MntPath)
	}
	first[0].Volumes[0] = "mutated"
	first[0].StageOwnership["vol-a"] = 99

	second, err := ms.readSecretSnapshot(ctx)
	if err != nil {
		t.Fatalf("second readSecretSnapshot: %v", err)
	}
	if second[0].Volumes[0] != "vol-a" || second[0].StageOwnership["vol-a"] != 1 {
		t.Fatalf("snapshot aliases shared state: %+v", second[0])
	}
}

func TestCopyMountInfoCopiesStageOwnership(t *testing.T) {
	original := &MountInfo{
		MntPath:        "/mnt/a",
		ClusterID:      "c1",
		StageOwnership: map[string]uint64{"vol-a": 7},
	}
	cloned := copyMountInfo(original)
	cloned.StageOwnership["vol-a"] = 8
	cloned.StageOwnership["vol-b"] = 9
	if original.StageOwnership["vol-a"] != 7 || len(original.StageOwnership) != 1 {
		t.Fatalf("copy aliases StageOwnership: %+v", original.StageOwnership)
	}
}

func TestMountInfoSnapshotEqualityCoversSafetyFields(t *testing.T) {
	base := func() *MountInfo {
		return &MountInfo{
			MntPath:                "/mnt/a",
			FSPath:                 "/data",
			MasterAddrs:            "m1:8995",
			ClusterID:              "c1",
			FusePID:                10,
			RefCount:               1,
			Volumes:                []string{"vol-a"},
			StageVolumes:           []string{"staged-a"},
			TeardownClaim:          "claim-1",
			TeardownClaimOwner:     "node-1",
			TeardownClaimExpiresAt: 123,
			StageOwnership:         map[string]uint64{"vol-a": 5},
			runtimeGeneration:      9,
		}
	}
	if !mountInfoEqual(base(), base()) {
		t.Fatal("identical mounts reported unequal")
	}
	mutations := []struct {
		name   string
		mutate func(*MountInfo)
	}{
		{"teardown claim", func(m *MountInfo) { m.TeardownClaim = "claim-2" }},
		{"teardown owner", func(m *MountInfo) { m.TeardownClaimOwner = "node-2" }},
		{"teardown expiry", func(m *MountInfo) { m.TeardownClaimExpiresAt++ }},
		{"stage ownership", func(m *MountInfo) { m.StageOwnership["vol-a"] = 6 }},
		{"extra stage ownership", func(m *MountInfo) { m.StageOwnership["vol-b"] = 6 }},
		{"runtime generation", func(m *MountInfo) { m.runtimeGeneration++ }},
		{"volumes", func(m *MountInfo) { m.Volumes = []string{"vol-b"} }},
		{"stage volumes", func(m *MountInfo) { m.StageVolumes = []string{"staged-b"} }},
	}
	for _, tc := range mutations {
		t.Run(tc.name, func(t *testing.T) {
			changed := base()
			tc.mutate(changed)
			if mountInfoEqual(base(), changed) {
				t.Fatalf("mountInfoEqual ignored %s change", tc.name)
			}
		})
	}
	if mountInfoEqual(base(), nil) || mountInfoEqual(nil, base()) {
		t.Fatal("nil comparison should not be equal")
	}
	if !mountInfoEqual(nil, nil) {
		t.Fatal("nil mounts should be equal")
	}
}

func TestHealthCheckerStopIsIdempotentAndWaits(t *testing.T) {
	hc := NewHealthChecker(&FuseManager{})
	hc.checkInterval = time.Millisecond
	done := make(chan struct{})
	go func() {
		hc.Start()
		close(done)
	}()

	deadline := time.Now().Add(time.Second)
	for {
		hc.mu.Lock()
		started := hc.started
		hc.mu.Unlock()
		if started {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("health checker did not start")
		}
		time.Sleep(time.Millisecond)
	}

	hc.Stop()
	hc.Stop()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("health checker Stop did not wait for loop exit")
	}
}

func TestHealthCheckerStopBeforeStart(t *testing.T) {
	hc := NewHealthChecker(&FuseManager{})
	hc.Stop()
	hc.Stop()
	done := make(chan struct{})
	go func() {
		hc.Start()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("health checker Start blocked after Stop")
	}
}

func TestFuseManagerStopBackground(t *testing.T) {
	fm := NewFuseManager(nil)
	finished := make(chan struct{})
	go func() {
		fm.StopBackground()
		fm.StopBackground()
		close(finished)
	}()
	select {
	case <-finished:
	case <-time.After(2 * time.Second):
		t.Fatal("StopBackground did not return")
	}
	// A seam FuseManager without a health checker must also be safe to stop.
	newSeamFuseManager(nil).StopBackground()
}

func TestFuseProcessIdentityFromCmdline(t *testing.T) {
	names := map[string]struct{}{"curvine-fuse": {}}
	mntPath, clusterID, ok := cmdlineFuseProcessIdentity(
		[]string{"/usr/local/bin/curvine-fuse", "--master-addrs=m1:8995,m2:8995", "--mnt-path", "/mnt/x"},
		names,
	)
	if !ok || mntPath != "/mnt/x" {
		t.Fatalf("identity = (%q, %q, %v), want /mnt/x", mntPath, clusterID, ok)
	}
	if want := GenerateClusterID("m1:8995,m2:8995"); clusterID != want {
		t.Fatalf("clusterID = %q, want %q", clusterID, want)
	}
	if _, _, ok := cmdlineFuseProcessIdentity(
		[]string{"/usr/local/bin/curvine-fuse", "--master-addrs", "m1:8995"}, names,
	); ok {
		t.Fatal("cmdline without --mnt-path accepted")
	}
}

func TestReconcilerSnapshotComparisonMaps(t *testing.T) {
	left := []*MountInfo{{MntPath: "/mnt/a", ClusterID: "c1", StageOwnership: map[string]uint64{"v": 1}}}
	right := []*MountInfo{{MntPath: "/mnt/a", ClusterID: "c1", StageOwnership: map[string]uint64{"v": 1}}}
	if !mountSnapshotsEqual(left, right) {
		t.Fatal("identical snapshots unequal")
	}
	right[0].StageOwnership["v"] = 2
	if mountSnapshotsEqual(left, right) {
		t.Fatal("snapshots with different stage ownership equal")
	}
	if got := differingMountSnapshotKeys(left, right); len(got) != 1 || got[0] != "/mnt/a@c1" {
		t.Fatalf("differing keys = %v", got)
	}
}
