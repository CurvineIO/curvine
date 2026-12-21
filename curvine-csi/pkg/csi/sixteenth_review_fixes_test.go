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
	"sync/atomic"
	"testing"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
)

func TestMountStateTwoInstancesPreserveConcurrentOwnership(t *testing.T) {
	client := newTestK8sClient()
	msA, err := NewMountState(client)
	if err != nil {
		t.Fatalf("NewMountState A: %v", err)
	}
	msB, err := NewMountState(client)
	if err != nil {
		t.Fatalf("NewMountState B: %v", err)
	}

	const (
		sharedMount = "/mnt/shared"
		sharedCID   = "cluster-shared"
		otherMount  = "/mnt/other"
		otherCID    = "cluster-other"
	)
	if err := msA.AddMount(&MountInfo{
		MntPath: sharedMount, ClusterID: sharedCID, FSPath: "/data", MasterAddrs: "m1:8995",
	}); err != nil {
		t.Fatalf("msA AddMount shared: %v", err)
	}
	// msB was loaded before msA created the Secret, so this write must merge with
	// the table msA persisted instead of replacing it with msB's stale snapshot.
	if err := msB.AddMount(&MountInfo{
		MntPath: otherMount, ClusterID: otherCID, FSPath: "/other", MasterAddrs: "m2:8995",
	}); err != nil {
		t.Fatalf("msB AddMount other: %v", err)
	}
	if err := msA.AddStageVolume(sharedMount, sharedCID, "vol-a"); err != nil {
		t.Fatalf("msA AddStageVolume: %v", err)
	}
	if err := msB.AddStageVolume(sharedMount, sharedCID, "vol-b"); err != nil {
		t.Fatalf("msB AddStageVolume: %v", err)
	}

	reloaded := newTestMountStateFrom(t, client)
	if _, ok := reloaded.GetMount(otherMount, otherCID); !ok {
		t.Fatal("concurrent write dropped the other mount entry")
	}
	mount, ok := reloaded.GetMount(sharedMount, sharedCID)
	if !ok {
		t.Fatal("shared mount entry missing after concurrent writes")
	}
	if !containsVolume(mount.StageVolumes, "vol-a") || !containsVolume(mount.StageVolumes, "vol-b") {
		t.Fatalf("StageVolumes = %v, want both vol-a and vol-b", mount.StageVolumes)
	}
}

func TestMountStateConflictRetryReappliesMutationAgainstLatestTable(t *testing.T) {
	ms := newTestMountState(t)
	const (
		mnt     = "/mnt/conflict"
		cluster = "cluster-conflict"
	)
	if err := ms.AddMount(&MountInfo{
		MntPath: mnt, ClusterID: cluster, FSPath: "/data", MasterAddrs: "m1:8995",
	}); err != nil {
		t.Fatalf("AddMount: %v", err)
	}

	client := ms.client
	clientset, ok := client.clientset.(*fake.Clientset)
	if !ok {
		t.Fatal("expected fake clientset")
	}
	gvr := corev1.SchemeGroupVersion.WithResource("secrets")
	var injectOnce atomic.Bool
	injectOnce.Store(true)
	clientset.PrependReactor("update", "secrets", func(action ktesting.Action) (bool, runtime.Object, error) {
		if !injectOnce.Swap(false) {
			return false, nil, nil
		}
		obj, err := clientset.Tracker().Get(gvr, client.namespace, client.secretName)
		if err != nil {
			return true, nil, err
		}
		latest := obj.(*corev1.Secret).DeepCopy()
		mounts, err := decodeMounts(latest.Data[SecretDataKeyMounts])
		if err != nil {
			return true, nil, err
		}
		mount, exists := mounts[getMountKey(mnt, cluster)]
		if !exists {
			return true, nil, fmt.Errorf("missing mount %s", mnt)
		}
		mount.StageVolumes = append(mount.StageVolumes, "vol-competing")
		data, err := encodeMounts(mounts)
		if err != nil {
			return true, nil, err
		}
		latest.Data[SecretDataKeyMounts] = data
		if err := clientset.Tracker().Update(gvr, latest, client.namespace); err != nil {
			return true, nil, err
		}
		return true, nil, apierrors.NewConflict(schema.GroupResource{Resource: "secrets"}, client.secretName, errors.New("injected conflict"))
	})

	if err := ms.AddStageVolume(mnt, cluster, "vol-local"); err != nil {
		t.Fatalf("AddStageVolume retry: %v", err)
	}

	assertOwnership := func(name string, state *MountState) {
		t.Helper()
		mount, exists := state.GetMount(mnt, cluster)
		if !exists {
			t.Fatalf("%s: mount missing", name)
		}
		if !containsVolume(mount.StageVolumes, "vol-local") || !containsVolume(mount.StageVolumes, "vol-competing") {
			t.Fatalf("%s: StageVolumes = %v, want both local and competing ownership", name, mount.StageVolumes)
		}
	}
	assertOwnership("memory", ms)
	assertOwnership("reload", newTestMountStateFrom(t, client))
}

func TestMountStateRacedSecretCreationMergesOwnership(t *testing.T) {
	client := newTestK8sClient()
	ms, err := NewMountState(client)
	if err != nil {
		t.Fatalf("NewMountState: %v", err)
	}

	clientset, ok := client.clientset.(*fake.Clientset)
	if !ok {
		t.Fatal("expected fake clientset")
	}
	gvr := corev1.SchemeGroupVersion.WithResource("secrets")
	var injectOnce atomic.Bool
	injectOnce.Store(true)
	clientset.PrependReactor("create", "secrets", func(action ktesting.Action) (bool, runtime.Object, error) {
		if !injectOnce.Swap(false) {
			return false, nil, nil
		}
		createAction := action.(ktesting.CreateAction)
		competitorMounts := map[string]*MountInfo{
			getMountKey("/mnt/other", "cluster-other"): {
				MntPath: "/mnt/other", ClusterID: "cluster-other", FSPath: "/data", MasterAddrs: "m1:8995",
			},
		}
		data, err := encodeMounts(competitorMounts)
		if err != nil {
			return true, nil, err
		}
		competitor := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Name:      client.secretName,
				Namespace: client.namespace,
			},
			Data: map[string][]byte{SecretDataKeyMounts: data},
		}
		if err := clientset.Tracker().Create(gvr, competitor, client.namespace); err != nil {
			return true, nil, err
		}
		return true, createAction.GetObject(), apierrors.NewAlreadyExists(schema.GroupResource{Resource: "secrets"}, client.secretName)
	})

	if err := ms.AddMount(&MountInfo{
		MntPath: "/mnt/local", ClusterID: "cluster-local", FSPath: "/data", MasterAddrs: "m2:8995",
	}); err != nil {
		t.Fatalf("AddMount after raced creation: %v", err)
	}

	secret, err := client.GetSecret(context.Background())
	if err != nil {
		t.Fatalf("GetSecret: %v", err)
	}
	mounts, err := decodeMounts(secret.Data[SecretDataKeyMounts])
	if err != nil {
		t.Fatalf("decodeMounts: %v", err)
	}
	if len(mounts) != 2 {
		t.Fatalf("persisted mounts = %d, want both conflicting creations merged", len(mounts))
	}
	if _, ok := ms.GetMount("/mnt/local", "cluster-local"); !ok {
		t.Fatal("local mount missing from memory")
	}
	if _, ok := ms.GetMount("/mnt/other", "cluster-other"); !ok {
		t.Fatal("competing mount missing from merged memory state")
	}
}

func TestNodePublishSourceSymlinkUsesResolvedMountRoot(t *testing.T) {
	t.Setenv(EnvFuseStagingBaseDir, t.TempDir())
	const (
		volume = "vol-source-symlink"
		master = "m1:8995"
		fsPath = "/data"
	)
	env := newPublishTestEnv(t, volume, fsPath, master)
	if err := os.MkdirAll(filepath.Join(env.mnt, "real-vol"), 0750); err != nil {
		t.Fatalf("MkdirAll real-vol: %v", err)
	}
	if err := os.Symlink("real-vol", filepath.Join(env.mnt, "vol-link")); err != nil {
		t.Fatalf("Symlink vol-link: %v", err)
	}
	target := filepath.Join(t.TempDir(), "target")

	var gotRoot string
	env.n.targetBindMatchesFn = func(_, mntPath, expectedRoot string, readOnly bool) (bool, error) {
		if mntPath != env.mnt {
			t.Errorf("targetBindMatches mntPath = %q, want %q", mntPath, env.mnt)
		}
		if readOnly {
			t.Error("targetBindMatches readOnly = true, want false")
		}
		gotRoot = expectedRoot
		return true, nil
	}
	env.n.statPathFn = func(path string) (os.FileInfo, error) { return os.Stat(path) }
	env.n.mountedInTable = func(string) (bool, error) {
		t.Error("mountedInTable called for a matching target")
		return false, nil
	}
	env.n.lazyUnmount = func(string) error {
		t.Error("lazyUnmount called for an identical publish of a source symlink")
		return nil
	}
	env.n.mkdirAllFn = func(path string, perm os.FileMode) error {
		t.Error("mkdirAll called for an identical publish of a source symlink")
		return nil
	}
	env.n.bindMountFn = func(context.Context, string, string, bool) error {
		t.Error("bind called for an identical publish of a source symlink")
		return nil
	}

	if _, err := env.n.NodePublishVolume(context.Background(), publishRequest(
		volume, target,
		map[string]string{"master-addrs": master, "fs-path": fsPath, "curvine-path": "/data/vol-link"},
	)); err != nil {
		t.Fatalf("NodePublishVolume: %v", err)
	}
	if gotRoot != "/real-vol" {
		t.Fatalf("expected target root = %q, want /real-vol", gotRoot)
	}
	mount, ok := env.ms.GetMount(env.mnt, env.clusterID)
	if !ok || !containsVolume(mount.Volumes, volume) {
		t.Fatalf("mount after publish = %+v ok=%v, want published volume", mount, ok)
	}
}

func TestNodePublishSourceSymlinkOutsideMountRejected(t *testing.T) {
	t.Setenv(EnvFuseStagingBaseDir, t.TempDir())
	const (
		volume = "vol-source-escape"
		master = "m1:8995"
		fsPath = "/data"
	)
	env := newPublishTestEnv(t, volume, fsPath, master)
	if err := os.MkdirAll(env.mnt, 0750); err != nil {
		t.Fatalf("MkdirAll mount: %v", err)
	}
	outside := t.TempDir()
	if err := os.Symlink(outside, filepath.Join(env.mnt, "escape")); err != nil {
		t.Fatalf("Symlink escape: %v", err)
	}
	target := filepath.Join(t.TempDir(), "target")

	var matcherCalls, bindCalls atomic.Int32
	env.n.targetBindMatchesFn = func(string, string, string, bool) (bool, error) {
		matcherCalls.Add(1)
		return false, nil
	}
	env.n.statPathFn = func(path string) (os.FileInfo, error) { return os.Stat(path) }
	env.n.bindMountFn = func(context.Context, string, string, bool) error {
		bindCalls.Add(1)
		return nil
	}

	_, err := env.n.NodePublishVolume(context.Background(), publishRequest(
		volume, target,
		map[string]string{"master-addrs": master, "fs-path": fsPath, "curvine-path": "/data/escape"},
	))
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("NodePublishVolume error code = %v, want InvalidArgument (err=%v)", status.Code(err), err)
	}
	if got := matcherCalls.Load(); got != 0 {
		t.Fatalf("targetBindMatches calls = %d, want 0 for escaping symlink", got)
	}
	if got := bindCalls.Load(); got != 0 {
		t.Fatalf("bind calls = %d, want 0 for escaping symlink", got)
	}
}

func TestNodePublishCanceledRetryKeepsRecoveredStageOwnership(t *testing.T) {
	const (
		volume = "vol-recovered-ownership"
		master = "m1:8995"
		fsPath = "/data"
	)
	env := newPublishTestEnv(t, volume, fsPath, master)
	if err := env.ms.RemoveVolume(env.mnt, env.clusterID, volume); err != nil {
		t.Fatalf("RemoveVolume setup: %v", err)
	}
	if _, ok := env.ms.FindMountForVolume(volume); ok {
		t.Fatal("setup left a stored volume reference")
	}
	if mount, ok := env.ms.GetMount(env.mnt, env.clusterID); !ok || len(mount.StageVolumes) != 0 {
		t.Fatalf("setup mount = %+v ok=%v, want live mount without volume refs", mount, ok)
	}

	target := filepath.Join(t.TempDir(), "target")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var unmountCalls, bindCalls atomic.Int32
	env.n.targetBindMatchesFn = func(string, string, string, bool) (bool, error) {
		cancel()
		return true, nil
	}
	env.n.mountedInTable = func(string) (bool, error) {
		t.Error("mountedInTable called for a matching target")
		return false, nil
	}
	env.n.lazyUnmount = func(string) error {
		unmountCalls.Add(1)
		return nil
	}
	env.n.bindMountFn = func(context.Context, string, string, bool) error {
		bindCalls.Add(1)
		return fmt.Errorf("unexpected bind")
	}

	_, err := env.n.NodePublishVolume(ctx, publishRequest(
		volume, target,
		map[string]string{"master-addrs": master, "fs-path": fsPath, "curvine-path": "/data/vol"},
	))
	if status.Code(err) != codes.Canceled {
		t.Fatalf("NodePublishVolume error code = %v, want Canceled (err=%v)", status.Code(err), err)
	}
	if got := unmountCalls.Load(); got != 0 {
		t.Fatalf("lazyUnmount calls = %d, want 0", got)
	}
	if got := bindCalls.Load(); got != 0 {
		t.Fatalf("bind calls = %d, want 0", got)
	}

	mount, ok := env.ms.GetMount(env.mnt, env.clusterID)
	if !ok {
		t.Fatal("canceled retry dropped the live mount entry")
	}
	if !containsVolume(mount.StageVolumes, volume) || len(mount.Volumes) != 0 {
		t.Fatalf("mount refs after canceled retry = %+v, want recovered stage reference preserved", mount)
	}
	if _, ok := env.n.fuseManager.GetFuseProcess(env.mnt, env.clusterID); !ok {
		t.Fatal("canceled retry stopped the FUSE process backing the existing target bind")
	}
	reloaded := newTestMountStateFrom(t, env.ms.client)
	if mount, ok := reloaded.GetMount(env.mnt, env.clusterID); !ok || !containsVolume(mount.StageVolumes, volume) {
		t.Fatalf("persisted mount after canceled retry = %+v ok=%v, want recovered stage reference", mount, ok)
	}

	if _, err := env.n.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: volume}); err != nil {
		t.Fatalf("NodeUnstageVolume: %v", err)
	}
	if mount, ok := env.ms.GetMount(env.mnt, env.clusterID); ok {
		t.Fatalf("explicit Unstage left mount state behind: %+v", mount)
	}
	if process, ok := env.n.fuseManager.GetFuseProcess(env.mnt, env.clusterID); ok {
		t.Fatalf("explicit Unstage left FUSE process behind: %+v", process)
	}
}
