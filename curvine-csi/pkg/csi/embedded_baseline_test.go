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
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
)

type embeddedCapacityShape struct {
	name          string
	shared        bool
	buildMountSet func(n int) (map[string]*MountInfo, string)
}

func embeddedPerMountTypical(n int) (map[string]*MountInfo, string) {
	mounts := make(map[string]*MountInfo, n)
	const master = "master-1:8995"
	clusterID := GenerateClusterID(master)
	lastVolume := ""
	for i := 0; i < n; i++ {
		fsPath := fmt.Sprintf("/data/t%05d", i)
		volumeID := fmt.Sprintf("pvc-%036d", i)
		mntPath := ComputeFuseMntPath(GenerateMountKey(master, fsPath))
		mounts[getMountKey(mntPath, clusterID)] = &MountInfo{
			MntPath:     mntPath,
			FSPath:      fsPath,
			MasterAddrs: master,
			ClusterID:   clusterID,
			FusePID:     1000 + i,
			RefCount:    1,
			Volumes:     []string{volumeID},
		}
		lastVolume = volumeID
	}
	return mounts, lastVolume
}

func embeddedPerMountLarge(n int) (map[string]*MountInfo, string) {
	mounts := make(map[string]*MountInfo, n)
	const master = "master-1:8995,master-2:8995,master-3:8995"
	clusterID := GenerateClusterID(master)
	fsSuffix := strings.Repeat("t", 16)
	volumePrefix := strings.Repeat("x", 64)
	lastVolume := ""
	for i := 0; i < n; i++ {
		fsPath := fmt.Sprintf("/data/tenant-%08d-%s", i, fsSuffix)
		volumeID := fmt.Sprintf("pvc-%s-%08d", volumePrefix, i)
		mntPath := ComputeFuseMntPath(GenerateMountKey(master, fsPath))
		mounts[getMountKey(mntPath, clusterID)] = &MountInfo{
			MntPath:     mntPath,
			FSPath:      fsPath,
			MasterAddrs: master,
			ClusterID:   clusterID,
			FusePID:     1000 + i,
			RefCount:    1,
			Volumes:     []string{volumeID},
		}
		lastVolume = volumeID
	}
	return mounts, lastVolume
}

func embeddedSharedTypical(n int) (map[string]*MountInfo, string) {
	const master = "master-1:8995"
	const fsPath = "/data"
	clusterID := GenerateClusterID(master)
	mntPath := ComputeFuseMntPath(GenerateMountKey(master, fsPath))
	volumes := make([]string, 0, n)
	for i := 0; i < n; i++ {
		volumes = append(volumes, fmt.Sprintf("pvc-%036d", i))
	}
	mounts := map[string]*MountInfo{
		getMountKey(mntPath, clusterID): {
			MntPath:     mntPath,
			FSPath:      fsPath,
			MasterAddrs: master,
			ClusterID:   clusterID,
			FusePID:     1000,
			RefCount:    n,
			Volumes:     volumes,
		},
	}
	return mounts, volumes[len(volumes)-1]
}

var embeddedCapacityShapes = []embeddedCapacityShape{
	{name: "per-mount-typical", buildMountSet: embeddedPerMountTypical},
	{name: "per-mount-large", buildMountSet: embeddedPerMountLarge},
	{name: "shared-typical", shared: true, buildMountSet: embeddedSharedTypical},
}

// TestEmbeddedCapacityBaseline reports the size and in-memory persistence cost
// of the current mounts.json Secret projection. It records measurements rather
// than enforcing timing thresholds, so the same test can be rerun after the
// refactor to compare capacity and allocation behavior.
func TestEmbeddedCapacityBaseline(t *testing.T) {
	t.Setenv(EnvFuseStagingBaseDir, DefaultFuseStagingBaseDir)
	ctx := context.Background()
	sizes := []int{100, 1000, 5000, 10000}

	for _, shape := range embeddedCapacityShapes {
		for _, n := range sizes {
			t.Run(fmt.Sprintf("%s-%d", shape.name, n), func(t *testing.T) {
				mounts, targetVolume := shape.buildMountSet(n)
				clientset := fake.NewSimpleClientset()
				client := &K8sClient{
					clientset:  clientset,
					namespace:  "curvine",
					nodeName:   "node-1",
					secretName: "curvine-csi-mount-node-1",
				}
				ms := &MountState{
					client: client,
					mounts: mounts,
					ctx:    context.Background(),
				}

				saveStart := time.Now()
				if err := ms.saveToSecret(); err != nil {
					t.Fatalf("saveToSecret: %v", err)
				}
				saveDuration := time.Since(saveStart)

				secret, err := client.GetSecret(ctx)
				if err != nil {
					t.Fatalf("GetSecret: %v", err)
				}
				payload := len(secret.Data[SecretDataKeyMounts])
				if payload == 0 {
					t.Fatal("mounts.json is empty")
				}

				expectedMounts := n
				if shape.shared {
					expectedMounts = 1
				}
				loadStart := time.Now()
				reloaded, err := NewMountState(client)
				if err != nil {
					t.Fatalf("NewMountState reload: %v", err)
				}
				loadDuration := time.Since(loadStart)
				if got := len(reloaded.GetAllMounts()); got != expectedMounts {
					t.Fatalf("reloaded mounts = %d, want %d", got, expectedMounts)
				}

				const lookupIterations = 100
				lookupStart := time.Now()
				for i := 0; i < lookupIterations; i++ {
					if _, ok := reloaded.FindMountForVolume(targetVolume); !ok {
						t.Fatalf("FindMountForVolume(%q) missed", targetVolume)
					}
				}
				lookupDuration := time.Since(lookupStart) / lookupIterations

				const secretLimit = 1 << 20
				percentOfLimit := float64(payload) * 100 / float64(secretLimit)
				t.Logf("shape=%s n=%d mounts=%d payload=%d bytes (%.2f%% of 1MiB) save_fake=%s load=%s lookup_avg=%s",
					shape.name, n, expectedMounts, payload, percentOfLimit, saveDuration, loadDuration, lookupDuration)
			})
		}
	}
}

func BenchmarkEmbeddedMountStatePersistence(b *testing.B) {
	b.Setenv(EnvFuseStagingBaseDir, DefaultFuseStagingBaseDir)
	for _, shape := range embeddedCapacityShapes {
		for _, n := range []int{100, 1000} {
			b.Run(fmt.Sprintf("%s-%d", shape.name, n), func(b *testing.B) {
				mounts, _ := shape.buildMountSet(n)
				client := &K8sClient{
					clientset:  fake.NewSimpleClientset(),
					namespace:  "curvine",
					nodeName:   "node-1",
					secretName: "curvine-csi-mount-node-1",
				}
				ms := &MountState{
					client: client,
					mounts: mounts,
					ctx:    context.Background(),
				}
				if err := ms.saveToSecret(); err != nil {
					b.Fatalf("initial saveToSecret: %v", err)
				}
				secret, err := client.GetSecret(context.Background())
				if err != nil {
					b.Fatalf("GetSecret: %v", err)
				}
				b.ReportMetric(float64(len(secret.Data[SecretDataKeyMounts])), "payload-B")
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if err := ms.saveToSecret(); err != nil {
						b.Fatalf("saveToSecret: %v", err)
					}
				}
			})
		}
	}
}

func BenchmarkEmbeddedMountStateLookup(b *testing.B) {
	b.Setenv(EnvFuseStagingBaseDir, DefaultFuseStagingBaseDir)
	for _, shape := range embeddedCapacityShapes {
		for _, n := range []int{100, 1000, 10000} {
			b.Run(fmt.Sprintf("%s-%d", shape.name, n), func(b *testing.B) {
				mounts, targetVolume := shape.buildMountSet(n)
				ms := &MountState{
					client: &K8sClient{},
					mounts: mounts,
					ctx:    context.Background(),
				}
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if _, ok := ms.FindMountForVolume(targetVolume); !ok {
						b.Fatalf("FindMountForVolume(%q) missed", targetVolume)
					}
				}
			})
		}
	}
}

// TestEmbeddedBaselineStateLockDuringSecretWrite observes whether a concurrent
// state read must wait while saveToSecret is blocked inside the Kubernetes API
// call. It records the outcome instead of requiring the read to block, so the
// test passes both before and after narrowing the lock scope.
func TestEmbeddedBaselineStateLockDuringSecretWrite(t *testing.T) {
	clientset := fake.NewSimpleClientset()
	client := &K8sClient{
		clientset:  clientset,
		namespace:  "curvine",
		nodeName:   "node-1",
		secretName: "curvine-csi-mount-node-1",
	}
	ms := newTestMountStateFrom(t, client)
	const (
		mntPath   = "/mnt/curvine"
		clusterID = "cluster-baseline"
	)
	if err := ms.AddMount(&MountInfo{MntPath: mntPath, ClusterID: clusterID, FusePID: 42}); err != nil {
		t.Fatalf("AddMount: %v", err)
	}

	updateEntered := make(chan struct{})
	releaseUpdate := make(chan struct{})
	updateOnce := sync.Once{}
	clientset.PrependReactor("update", "secrets", func(action ktesting.Action) (bool, runtime.Object, error) {
		updateOnce.Do(func() { close(updateEntered) })
		<-releaseUpdate
		return false, nil, nil
	})

	writeDone := make(chan error, 1)
	go func() {
		writeDone <- ms.UpdateFusePID(mntPath, clusterID, 77)
	}()

	select {
	case <-updateEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("UpdateFusePID did not reach the Secret update API call")
	}

	type readResult struct {
		mount *MountInfo
		ok    bool
	}
	readStarted := make(chan struct{})
	readDone := make(chan readResult, 1)
	readAt := time.Now()
	go func() {
		close(readStarted)
		mount, ok := ms.GetMount(mntPath, clusterID)
		readDone <- readResult{mount: mount, ok: ok}
	}()
	<-readStarted

	readBlocked := false
	var early readResult
	select {
	case early = <-readDone:
	case <-time.After(50 * time.Millisecond):
		readBlocked = true
	}
	close(releaseUpdate)

	if err := <-writeDone; err != nil {
		t.Fatalf("UpdateFusePID: %v", err)
	}
	var final readResult
	if readBlocked {
		final = <-readDone
	} else {
		final = early
	}
	readDuration := time.Since(readAt)
	if !final.ok || final.mount == nil {
		t.Fatal("GetMount did not return the mount entry")
	}
	if final.mount.FusePID != 42 && final.mount.FusePID != 77 {
		t.Fatalf("GetMount observed unexpected PID %d", final.mount.FusePID)
	}
	stored, ok := ms.GetMount(mntPath, clusterID)
	if !ok || stored.FusePID != 77 {
		t.Fatalf("stored mount = %+v (ok=%v), want PID 77", stored, ok)
	}
	t.Logf("read_blocked_while_secret_write_in_progress=%v read_wait=%s read_result_pid=%d final_pid=%d",
		readBlocked, readDuration, final.mount.FusePID, stored.FusePID)
}

// TestEmbeddedBaselineFuseLifecycleConcurrency records how many independent
// mount starts can overlap under the current FuseManager lock. It asserts only
// that every call succeeds with one process entry per mount, so the test stays
// valid when per-mount serialization is introduced and the overlap increases.
func TestEmbeddedBaselineFuseLifecycleConcurrency(t *testing.T) {
	const (
		workers   = 8
		spawnWait = 20 * time.Millisecond
	)

	fm := newSeamFuseManager(nil)
	var (
		active    int32
		maxActive int32
		spawns    int32
	)
	fm.spawnFuseFn = func(ctx context.Context, req fuseSpawnRequest) (*FuseProcess, error) {
		seq := atomic.AddInt32(&spawns, 1)
		current := atomic.AddInt32(&active, 1)
		for {
			previous := atomic.LoadInt32(&maxActive)
			if current <= previous || atomic.CompareAndSwapInt32(&maxActive, previous, current) {
				break
			}
		}
		time.Sleep(spawnWait)
		atomic.AddInt32(&active, -1)
		return &FuseProcess{PID: int(seq)}, nil
	}

	base := filepath.Join(t.TempDir(), "csi")
	mountPoints := make([]string, workers)
	for i := range mountPoints {
		mountPoints[i] = filepath.Join(base, fmt.Sprintf("mount-%d", i), "fuse-mount")
	}

	start := make(chan struct{})
	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	startedAt := time.Now()
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			if err := fm.StartFuseProcess(context.Background(), mountPoints[i], "cluster-baseline", "m1:8995", fmt.Sprintf("/data/t%d", i), nil); err != nil {
				errCh <- err
			}
		}(i)
	}
	close(start)
	wg.Wait()
	elapsed := time.Since(startedAt)
	close(errCh)
	for err := range errCh {
		t.Fatalf("StartFuseProcess failed: %v", err)
	}

	if got := atomic.LoadInt32(&spawns); got != workers {
		t.Fatalf("spawn calls = %d, want %d", got, workers)
	}
	if got := len(fm.processes); got != workers {
		t.Fatalf("process entries = %d, want %d", got, workers)
	}
	observedMax := atomic.LoadInt32(&maxActive)
	if observedMax < 1 || observedMax > workers {
		t.Fatalf("max concurrent spawns = %d, want 1..%d", observedMax, workers)
	}
	t.Logf("fuse_start_workers=%d max_concurrent_spawns=%d elapsed=%s serial_floor=%s spawn_delay=%s",
		workers, observedMax, elapsed, time.Duration(workers)*spawnWait, spawnWait)
}

// TestEmbeddedBaselineStateLockDuringSecretWrite observes whether a concurrent
// state read must wait while saveToSecret is blocked inside the Kubernetes API
// call. It records the outcome instead of requiring the read to block, so the
// test passes both before and after narrowing the lock scope.
