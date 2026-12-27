// Copyright 2025 OPPO.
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
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/klog"
)

const (
	// SecretDataKeyMounts is the key for mount state data in Secret
	SecretDataKeyMounts = "mounts.json"

	teardownClaimLease = 2 * time.Minute
)

var (
	runtimeGenerationSeq   atomic.Uint64
	stageOwnershipTokenSeq atomic.Uint64
	teardownClaimSeq       atomic.Uint64
	instanceIDSeq          atomic.Uint64
)

var (
	errMountTeardownActive            = errors.New("mount teardown in progress")
	errMountTeardownFenced            = errors.New("mount teardown fenced by another owner")
	errMountTeardownCompleted         = errors.New("mount teardown completed")
	errStageOwnershipLost             = errors.New("stage ownership was superseded")
	errMountSecretSnapshotUnavailable = errors.New("mount secret snapshot unavailable")
)

func nextTeardownClaimToken() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err == nil {
		return hex.EncodeToString(b[:])
	}
	return fmt.Sprintf("%d-%d-%d", os.Getpid(), time.Now().UnixNano(), teardownClaimSeq.Add(1))
}

func nextInstanceID() string {
	return nextTeardownClaimToken()
}

func nextRuntimeGeneration() uint64 {
	return runtimeGenerationSeq.Add(1)
}

func maxPersistedRuntimeGeneration(mounts map[string]*MountInfo) uint64 {
	var maxGeneration uint64
	for _, mount := range mounts {
		if mount != nil && mount.runtimeGeneration > maxGeneration {
			maxGeneration = mount.runtimeGeneration
		}
	}
	return maxGeneration
}

// allocateRuntimeGeneration picks a generation above every generation already
// present in the latest persisted table, so a restarted CSI instance with a
// fresh local counter cannot allocate below one retained in the Secret.
func allocateRuntimeGeneration(mounts map[string]*MountInfo, candidate uint64) uint64 {
	maxGeneration := maxPersistedRuntimeGeneration(mounts)
	if maxGeneration == ^uint64(0) {
		return candidate
	}
	next := maxGeneration + 1
	if candidate > next {
		return candidate
	}
	return next
}

func nextStageOwnershipToken() uint64 {
	var b [8]byte
	if _, err := rand.Read(b[:]); err == nil {
		if token := binary.LittleEndian.Uint64(b[:]); token != 0 {
			return token
		}
	}
	return stageOwnershipTokenSeq.Add(1)
}

// MountInfo represents information about a FUSE mount point
type MountInfo struct {
	MntPath     string   `json:"mnt-path"`
	FSPath      string   `json:"fs-path"`
	MasterAddrs string   `json:"master-addrs"`
	ClusterID   string   `json:"cluster-id"`
	FusePID     int      `json:"fuse-pid"`
	RefCount    int      `json:"ref-count"`
	Volumes     []string `json:"volumes"`
	// StageVolumes keeps Stage-to-Unstage references until Publish promotes
	// them into Volumes. Existing ref-count/volumes fields stay published-only.
	StageVolumes []string `json:"staged-volumes,omitempty"`
	// TeardownClaim fences concurrent Stage/Publish ownership writes while an
	// instance is stopping the last-reference daemon. Together with the owner
	// instance and lease expiry it is persisted in the Secret so overlapping
	// CSI instances observe one serialized teardown and can recover abandoned
	// owners after the lease expires.
	TeardownClaim          string `json:"teardown-claim,omitempty"`
	TeardownClaimOwner     string `json:"teardown-claim-owner,omitempty"`
	TeardownClaimExpiresAt int64  `json:"teardown-claim-expires-at,omitempty"`
	// StageOwnership maps each staged volume to the globally unique token
	// issued when that reference was created or claimed. Persisting it lets a
	// delayed Publish rollback detect that another instance has since claimed
	// or recreated the same staged reference.
	StageOwnership map[string]uint64 `json:"stage-ownership,omitempty"`
	// runtimeGeneration is the captured FUSE process generation whose PID is
	// recorded here. It orders concurrent background and foreground runtime
	// persistence across CSI instances, so it is serialized to the Secret as
	// runtime-generation even though the struct field remains unexported.
	runtimeGeneration uint64
}

type mountInfoAlias MountInfo

func (m MountInfo) MarshalJSON() ([]byte, error) {
	return json.Marshal(struct {
		mountInfoAlias
		RuntimeGeneration uint64 `json:"runtime-generation,omitempty"`
	}{
		mountInfoAlias:    mountInfoAlias(m),
		RuntimeGeneration: m.runtimeGeneration,
	})
}

func (m *MountInfo) UnmarshalJSON(data []byte) error {
	var aux struct {
		mountInfoAlias
		RuntimeGeneration uint64 `json:"runtime-generation,omitempty"`
	}
	if err := json.Unmarshal(data, &aux); err != nil {
		return err
	}
	*m = MountInfo(aux.mountInfoAlias)
	m.runtimeGeneration = aux.RuntimeGeneration
	return nil
}

// MountState manages mount point state persisted in Kubernetes Secret
type MountState struct {
	client   *K8sClient
	mounts   map[string]*MountInfo // key: mnt-path@cluster-id
	secretRV string                // last Kubernetes Secret ResourceVersion committed into memory
	mutex    sync.RWMutex
	// writeMu serializes read-modify-persist updates. Memory is committed only
	// after the Secret write succeeds, so a failed save cannot leave an
	// in-memory reference that is missing from the persisted state.
	writeMu sync.Mutex
	ctx     context.Context

	instanceID string
	nowFn      func() time.Time
}

// NewMountState creates a new MountState manager. A load failure is fatal for
// the node plugin: starting with an empty map would let the first persist
// overwrite the Secret with a table that lost every existing mount's ownership
// record.
func NewMountState(client *K8sClient) (*MountState, error) {
	return newMountStateWithContext(context.Background(), client)
}

func newMountStateWithContext(ctx context.Context, client *K8sClient) (*MountState, error) {
	ms := &MountState{
		client: client,
		mounts: make(map[string]*MountInfo),
		// Runtime operations keep Background; ctx only bounds this startup read.
		ctx:        context.Background(),
		instanceID: nextInstanceID(),
	}

	if err := ms.loadFromSecret(ctx); err != nil {
		return nil, fmt.Errorf("failed to load mount state from Secret: %w", err)
	}

	return ms, nil
}

// getMountKey generates a key for mount map
func getMountKey(mntPath, clusterID string) string {
	return fmt.Sprintf("%s@%s", mntPath, clusterID)
}

// loadFromSecret loads mount state from Kubernetes Secret. A missing Secret or
// key means this node has never staged a volume and is not an error; every
// other failure (API error, corrupt JSON) is returned so the caller fails
// closed instead of overwriting persisted ownership with an empty table.
func (ms *MountState) loadFromSecret(ctx context.Context) error {
	ms.mutex.Lock()
	defer ms.mutex.Unlock()

	secret, err := ms.client.GetSecret(ctx)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		return err
	}

	data := secret.Data[SecretDataKeyMounts]
	if len(data) == 0 {
		ms.secretRV = secret.ResourceVersion
		klog.V(5).Infof("Secret data is empty, starting with empty mount state")
		return nil
	}

	mounts, err := decodeMounts(data)
	if err != nil {
		return err
	}
	ms.mounts = mounts
	ms.secretRV = secret.ResourceVersion

	klog.Infof("Loaded %d mount(s) from Secret", len(ms.mounts))
	return nil
}

// readSecretSnapshot returns the persisted mount snapshot for reconciliation.
// A missing Secret or key is reported as unavailable so callers never treat
// absence of evidence as proof that a mount is orphaned.
func (ms *MountState) readSecretSnapshot(ctx context.Context) ([]*MountInfo, error) {
	mounts, _, err := ms.readSecretSnapshotWithRV(ctx)
	return mounts, err
}

func (ms *MountState) readSecretSnapshotWithRV(ctx context.Context) ([]*MountInfo, string, error) {
	if ms == nil || ms.client == nil {
		return nil, "", errMountSecretSnapshotUnavailable
	}
	secret, err := ms.client.GetSecret(ctx)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil, "", errMountSecretSnapshotUnavailable
		}
		return nil, "", err
	}
	raw, ok := secret.Data[SecretDataKeyMounts]
	if !ok {
		return nil, "", errMountSecretSnapshotUnavailable
	}
	decoded, err := decodeMounts(raw)
	if err != nil {
		return nil, "", fmt.Errorf("invalid mount state Secret: %w", err)
	}
	mounts := make([]*MountInfo, 0, len(decoded))
	for _, mount := range decoded {
		mounts = append(mounts, copyMountInfo(mount))
	}
	sort.Slice(mounts, func(i, j int) bool {
		return getMountKey(mounts[i].MntPath, mounts[i].ClusterID) <
			getMountKey(mounts[j].MntPath, mounts[j].ClusterID)
	})
	return mounts, secret.ResourceVersion, nil
}

// isNewerResourceVersion reports whether candidate is strictly newer than
// current using Kubernetes numeric ResourceVersion ordering. Empty or
// non-numeric versions fail closed so stale snapshots without a higher RV
// never overwrite live in-memory ownership.
func isNewerResourceVersion(candidate, current string) bool {
	if candidate == "" {
		return false
	}
	candNum, err := strconv.ParseUint(candidate, 10, 64)
	if err != nil {
		return false
	}
	if current == "" {
		return true
	}
	currNum, err := strconv.ParseUint(current, 10, 64)
	if err != nil {
		return false
	}
	return candNum > currNum
}

// syncFromNewerSecret refreshes the in-memory mount table when a Secret
// snapshot carries a strictly newer ResourceVersion than the last committed
// state. Serialized with writeMu so it never clobbers a concurrent local
// mutation, and preserves local runtimeGeneration counters.
func (ms *MountState) syncFromNewerSecret(secretMounts []*MountInfo, secretRV string) bool {
	ms.writeMu.Lock()
	defer ms.writeMu.Unlock()

	ms.mutex.Lock()
	defer ms.mutex.Unlock()

	if !isNewerResourceVersion(secretRV, ms.secretRV) {
		return false
	}
	next := make(map[string]*MountInfo, len(secretMounts))
	for _, mount := range secretMounts {
		cloned := copyMountInfo(mount)
		key := getMountKey(cloned.MntPath, cloned.ClusterID)
		if existing, ok := ms.mounts[key]; ok && existing.runtimeGeneration > cloned.runtimeGeneration {
			cloned.runtimeGeneration = existing.runtimeGeneration
		}
		next[key] = cloned
	}
	ms.mounts = next
	ms.secretRV = secretRV
	return true
}

func decodeMounts(data []byte) (map[string]*MountInfo, error) {
	mounts := make(map[string]*MountInfo)
	if len(data) == 0 {
		return mounts, nil
	}
	var mountsData struct {
		Mounts []*MountInfo `json:"mounts"`
	}
	if err := json.Unmarshal(data, &mountsData); err != nil {
		return nil, fmt.Errorf("failed to unmarshal mount state: %v", err)
	}
	for i, mount := range mountsData.Mounts {
		if mount == nil {
			return nil, fmt.Errorf("mount[%d] is null", i)
		}
		if mount.MntPath == "" || !filepath.IsAbs(mount.MntPath) {
			return nil, fmt.Errorf("mount[%d] has invalid mnt-path %q", i, mount.MntPath)
		}
		if mount.ClusterID == "" {
			return nil, fmt.Errorf("mount[%d] %s has empty cluster-id", i, mount.MntPath)
		}
		if mount.FusePID < 0 {
			return nil, fmt.Errorf("mount[%d] %s has negative fuse-pid %d", i, mount.MntPath, mount.FusePID)
		}
		if mount.RefCount < 0 || mount.RefCount != len(mount.Volumes) {
			return nil, fmt.Errorf("mount[%d] %s has ref-count %d for %d volume(s)",
				i, mount.MntPath, mount.RefCount, len(mount.Volumes))
		}
		key := getMountKey(mount.MntPath, mount.ClusterID)
		if _, exists := mounts[key]; exists {
			return nil, fmt.Errorf("duplicate mount key %s", key)
		}
		volumes := make(map[string]bool, len(mount.Volumes)+len(mount.StageVolumes))
		for _, v := range mount.Volumes {
			if volumes[v] {
				return nil, fmt.Errorf("mount %s has duplicate volume %q", key, v)
			}
			volumes[v] = true
		}
		for _, v := range mount.StageVolumes {
			if volumes[v] {
				return nil, fmt.Errorf("mount %s has duplicate or overlapping staged volume %q", key, v)
			}
			volumes[v] = true
		}
		mounts[key] = mount
	}
	return mounts, nil
}

func encodeMounts(mounts map[string]*MountInfo) ([]byte, error) {
	mountsList := make([]*MountInfo, 0, len(mounts))
	for _, mount := range mounts {
		mountsList = append(mountsList, mount)
	}
	data, err := json.Marshal(struct {
		Mounts []*MountInfo `json:"mounts"`
	}{Mounts: mountsList})
	if err != nil {
		return nil, fmt.Errorf("failed to marshal mount state: %v", err)
	}
	return data, nil
}

type localMountRuntime struct {
	generation uint64
}

// snapshotLocalRuntime captures process-local fields that are not persisted in
// the Secret so they can be overlaid on the latest table before replaying a
// mutation.
func (ms *MountState) snapshotLocalRuntime() map[string]localMountRuntime {
	ms.mutex.RLock()
	defer ms.mutex.RUnlock()

	local := make(map[string]localMountRuntime)
	for key, mount := range ms.mounts {
		if mount.runtimeGeneration == 0 {
			continue
		}
		local[key] = localMountRuntime{generation: mount.runtimeGeneration}
	}
	return local
}

func overlayLocalRuntime(next map[string]*MountInfo, local map[string]localMountRuntime) {
	for key, meta := range local {
		mount, exists := next[key]
		if !exists {
			continue
		}
		if meta.generation > mount.runtimeGeneration {
			mount.runtimeGeneration = meta.generation
		}
	}
}

// updateMountsLocked applies mutate to the latest persisted mount table and
// commits it to memory only after the Secret write succeeds. Callers must hold
// writeMu. Replaying against the latest table preserves ownership written by
// another CSI instance between read and update retries.
func (ms *MountState) updateMountsLocked(mutate func(next map[string]*MountInfo) (bool, error)) error {
	return ms.updateMountsLockedWithOverlay(mutate, true)
}

func (ms *MountState) updateMountsLockedWithOverlay(mutate func(next map[string]*MountInfo) (bool, error), overlay bool) error {
	var local map[string]localMountRuntime
	if overlay {
		local = ms.snapshotLocalRuntime()
	}
	var last map[string]*MountInfo

	baseCtx := ms.ctx
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	ctx, cancel := context.WithTimeout(baseCtx, 5*time.Second)
	defer cancel()

	klog.Infof("Saving mount state to Secret (timeout: 5s)")
	rv, err := ms.client.mutateSecretDataWithRV(ctx, SecretDataKeyMounts, func(current []byte, _ bool) ([]byte, bool, error) {
		next, err := decodeMounts(current)
		if err != nil {
			return nil, false, err
		}
		if overlay {
			overlayLocalRuntime(next, local)
		}
		changed, err := mutate(next)
		if err != nil {
			return nil, false, err
		}
		last = next
		if !changed {
			return nil, false, nil
		}
		data, err := encodeMounts(next)
		if err != nil {
			return nil, false, err
		}
		return data, true, nil
	})
	if err != nil {
		klog.Errorf("Failed to save mount state to Secret: %v", err)
		return err
	}
	if last != nil {
		ms.mutex.Lock()
		ms.mounts = last
		if rv != "" {
			ms.secretRV = rv
		}
		ms.mutex.Unlock()
	}
	klog.Infof("Mount state saved to Secret successfully")
	return nil
}

// saveToSecret persists the current in-memory state. It is kept for callers
// that construct MountState directly (tests/benchmarks).
func (ms *MountState) saveToSecret() error {
	ms.writeMu.Lock()
	defer ms.writeMu.Unlock()

	ms.mutex.RLock()
	snapshot := cloneMounts(ms.mounts)
	ms.mutex.RUnlock()
	return ms.persistMounts(snapshot)
}

// persistMounts writes next to the Secret and only then makes it the live
// in-memory state. Callers must hold writeMu.
func (ms *MountState) persistMounts(next map[string]*MountInfo) error {
	rv, err := ms.saveMountsToSecretWithRV(next)
	if err != nil {
		return err
	}
	ms.mutex.Lock()
	ms.mounts = next
	if rv != "" {
		ms.secretRV = rv
	}
	ms.mutex.Unlock()
	return nil
}

// saveMountsToSecret serializes a private snapshot and writes it to the Secret.
// It does not take ms.mutex: the caller owns snapshot and holds writeMu.
func (ms *MountState) saveMountsToSecret(mounts map[string]*MountInfo) error {
	_, err := ms.saveMountsToSecretWithRV(mounts)
	return err
}

func (ms *MountState) saveMountsToSecretWithRV(mounts map[string]*MountInfo) (string, error) {
	mountsList := make([]*MountInfo, 0, len(mounts))
	for _, mount := range mounts {
		mountsList = append(mountsList, mount)
	}

	mountsData := struct {
		Mounts []*MountInfo `json:"mounts"`
	}{
		Mounts: mountsList,
	}

	data, err := json.Marshal(mountsData)
	if err != nil {
		return "", fmt.Errorf("failed to marshal mount state: %v", err)
	}

	// Use context with timeout to avoid blocking indefinitely
	baseCtx := ms.ctx
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	ctx, cancel := context.WithTimeout(baseCtx, 5*time.Second)
	defer cancel()

	klog.Infof("Saving mount state to Secret (timeout: 5s)")
	rv, err := ms.client.updateSecretDataWithRV(ctx, SecretDataKeyMounts, string(data))
	if err != nil {
		klog.Errorf("Failed to save mount state to Secret: %v", err)
		return "", err
	}
	klog.Infof("Mount state saved to Secret successfully")
	return rv, nil
}

func cloneMounts(mounts map[string]*MountInfo) map[string]*MountInfo {
	cloned := make(map[string]*MountInfo, len(mounts))
	for key, mount := range mounts {
		cloned[key] = copyMountInfo(mount)
	}
	return cloned
}

// GetMount retrieves mount information
func (ms *MountState) GetMount(mntPath, clusterID string) (*MountInfo, bool) {
	ms.mutex.RLock()
	defer ms.mutex.RUnlock()

	key := getMountKey(mntPath, clusterID)
	mount, exists := ms.mounts[key]
	if !exists {
		return nil, false
	}
	// Return a copy to avoid race conditions
	return copyMountInfo(mount), true
}

// GetMountByClusterID finds mount information by cluster-id (returns first match)
func (ms *MountState) GetMountByClusterID(clusterID string) (*MountInfo, bool) {
	ms.mutex.RLock()
	defer ms.mutex.RUnlock()

	for _, mount := range ms.mounts {
		if mount.ClusterID == clusterID {
			// Return a copy to avoid race conditions
			return copyMountInfo(mount), true
		}
	}
	return nil, false
}

// FindMountForVolume returns the mount entry that references volumeID.
func (ms *MountState) FindMountForVolume(volumeID string) (*MountInfo, bool) {
	ms.mutex.RLock()
	defer ms.mutex.RUnlock()

	for _, mount := range ms.mounts {
		for _, v := range mount.Volumes {
			if v == volumeID {
				return copyMountInfo(mount), true
			}
		}
		for _, v := range mount.StageVolumes {
			if v == volumeID {
				return copyMountInfo(mount), true
			}
		}
	}
	return nil, false
}

// FindMountsByClusterIDAndFSPath returns all mount entries for a cluster and
// fs-path. The same pair can map to more than one mount when FUSE parameters
// differ, so callers must not assume the first match is their volume's mount.
func (ms *MountState) FindMountsByClusterIDAndFSPath(clusterID, fsPath string) []*MountInfo {
	ms.mutex.RLock()
	defer ms.mutex.RUnlock()

	var matches []*MountInfo
	for _, mount := range ms.mounts {
		// Volume handles carry the raw fs-path from the PV, which may not be
		// cleaned ("/data/"); the staged entry stores the normalised form.
		if mount.ClusterID == clusterID && path.Clean(mount.FSPath) == path.Clean(fsPath) {
			matches = append(matches, copyMountInfo(mount))
		}
	}
	return matches
}

func copyMountInfo(mount *MountInfo) *MountInfo {
	mountCopy := *mount
	if mount.Volumes != nil {
		mountCopy.Volumes = append([]string(nil), mount.Volumes...)
	}
	if mount.StageVolumes != nil {
		mountCopy.StageVolumes = append([]string(nil), mount.StageVolumes...)
	}
	if mount.StageOwnership != nil {
		mountCopy.StageOwnership = make(map[string]uint64, len(mount.StageOwnership))
		for volumeID, token := range mount.StageOwnership {
			mountCopy.StageOwnership[volumeID] = token
		}
	}
	return &mountCopy
}

func (mount *MountInfo) setStageOwnership(volumeID string, token uint64) {
	if token == 0 {
		return
	}
	if mount.StageOwnership == nil {
		mount.StageOwnership = make(map[string]uint64)
	}
	mount.StageOwnership[volumeID] = token
}

func (mount *MountInfo) clearStageOwnership(volumeID string) {
	if mount.StageOwnership == nil {
		return
	}
	delete(mount.StageOwnership, volumeID)
	if len(mount.StageOwnership) == 0 {
		mount.StageOwnership = nil
	}
}

func (mount *MountInfo) stageOwnershipToken(volumeID string) uint64 {
	if mount.StageOwnership == nil {
		return 0
	}
	return mount.StageOwnership[volumeID]
}

// GetAllMounts returns all mount information
func (ms *MountState) GetAllMounts() []*MountInfo {
	ms.mutex.RLock()
	defer ms.mutex.RUnlock()

	mounts := make([]*MountInfo, 0, len(ms.mounts))
	for _, mount := range ms.mounts {
		mounts = append(mounts, copyMountInfo(mount))
	}
	return mounts
}

// InvalidateFusePIDs forgets the FUSE PIDs loaded from the Secret. Embedded
// mode runs the daemon as this container's child, so a persisted PID cannot
// name anything in the new container; a zero PID routes NodePublishVolume
// through NodeStageVolume, whose staging path restages a stale mount.
func (ms *MountState) InvalidateFusePIDs() error {
	ms.writeMu.Lock()
	defer ms.writeMu.Unlock()

	invalidated := 0
	err := ms.updateMountsLocked(func(next map[string]*MountInfo) (bool, error) {
		invalidated = 0
		for _, mount := range next {
			if mount.FusePID != 0 {
				mount.FusePID = 0
				invalidated++
			}
		}
		return invalidated > 0, nil
	})
	if err != nil {
		return err
	}
	if invalidated > 0 {
		klog.Infof("Invalidated %d persisted FUSE PID(s): they belong to a previous container", invalidated)
	}
	return nil
}

// UpsertMountRuntime records the FUSE process serving a mount. An existing
// entry keeps its volumes and reference count: replacing them with an empty
// list would let a later unstage stop this daemon while another volume still
// uses it.
func (ms *MountState) UpsertMountRuntime(info *MountInfo) error {
	ms.writeMu.Lock()
	defer ms.writeMu.Unlock()

	candidate := nextRuntimeGeneration()
	return ms.updateMountsLocked(func(next map[string]*MountInfo) (bool, error) {
		generation := allocateRuntimeGeneration(next, candidate)
		key := getMountKey(info.MntPath, info.ClusterID)
		if mount, exists := next[key]; exists {
			mount.FusePID = info.FusePID
			if mount.FSPath == "" {
				mount.FSPath = info.FSPath
			}
			if mount.MasterAddrs == "" {
				mount.MasterAddrs = info.MasterAddrs
			}
			mount.runtimeGeneration = generation
		} else {
			created := copyMountInfo(info)
			created.runtimeGeneration = generation
			next[key] = created
		}
		return true, nil
	})
}

// SyncMountRuntime records foreground runtime info only while no newer process
// generation has already been persisted for the mount. A delayed foreground
// sync must not overwrite the PID of a hot-restart successor or restaged daemon.
func (ms *MountState) SyncMountRuntime(info *MountInfo, generation uint64) (bool, error) {
	return ms.syncMountRuntime(info, generation, "", 0)
}

// SyncMountRuntimeOwned records foreground runtime info only while the stage
// ownership captured before spawning is still present and unclaimed in the
// latest persisted state. A paused Stage must not recreate a mount that another
// instance already unstaged and removed.
func (ms *MountState) SyncMountRuntimeOwned(info *MountInfo, generation uint64, volumeID string, token uint64) (bool, error) {
	if volumeID == "" {
		return ms.SyncMountRuntime(info, generation)
	}
	return ms.syncMountRuntime(info, generation, volumeID, token)
}

func (ms *MountState) syncMountRuntime(info *MountInfo, generation uint64, volumeID string, token uint64) (bool, error) {
	ms.writeMu.Lock()
	defer ms.writeMu.Unlock()

	updated := false
	err := ms.updateMountsLocked(func(next map[string]*MountInfo) (bool, error) {
		updated = false
		key := getMountKey(info.MntPath, info.ClusterID)
		mount, exists := next[key]
		if !exists {
			if volumeID != "" {
				return false, fmt.Errorf("%w: mount %s no longer exists", errStageOwnershipLost, key)
			}
			created := copyMountInfo(info)
			created.runtimeGeneration = generation
			next[key] = created
			updated = true
			return true, nil
		}
		if volumeID != "" {
			if err := mount.validateStageOwnership(volumeID, token); err != nil {
				return false, err
			}
		}
		if mount.runtimeGeneration > generation {
			return false, nil
		}
		if mount.runtimeGeneration == generation && mount.FusePID != info.FusePID {
			return false, nil
		}
		mount.FusePID = info.FusePID
		if mount.FSPath == "" {
			mount.FSPath = info.FSPath
		}
		if mount.MasterAddrs == "" {
			mount.MasterAddrs = info.MasterAddrs
		}
		mount.runtimeGeneration = generation
		updated = true
		return true, nil
	})
	if err != nil {
		return false, err
	}
	return updated, nil
}

// SyncMountRuntimeFresh commits runtime info for a daemon spawned against a
// captured persisted runtime generation. Ownership and generation are validated
// against the latest Secret before the new generation is allocated above every
// persisted generation. A mismatch reports errStageOwnershipLost so the caller
// can stop and detach the unrecorded daemon.
func (ms *MountState) SyncMountRuntimeFresh(info *MountInfo, candidate, baseGeneration uint64, volumeID string, token uint64) (uint64, bool, error) {
	ms.writeMu.Lock()
	defer ms.writeMu.Unlock()

	var assigned uint64
	updated := false
	err := ms.updateMountsLockedWithOverlay(func(next map[string]*MountInfo) (bool, error) {
		assigned = 0
		updated = false
		key := getMountKey(info.MntPath, info.ClusterID)
		mount, exists := next[key]
		if !exists {
			if volumeID != "" {
				return false, fmt.Errorf("%w: mount %s no longer exists", errStageOwnershipLost, key)
			}
			generation := allocateRuntimeGeneration(next, candidate)
			created := copyMountInfo(info)
			created.runtimeGeneration = generation
			next[key] = created
			assigned = generation
			updated = true
			return true, nil
		}
		if volumeID != "" {
			if err := mount.validateStageOwnership(volumeID, token); err != nil {
				return false, err
			}
		}
		if mount.runtimeGeneration != baseGeneration {
			return false, fmt.Errorf("%w: mount %s runtime generation changed from %d to %d",
				errStageOwnershipLost, key, baseGeneration, mount.runtimeGeneration)
		}
		generation := allocateRuntimeGeneration(next, candidate)
		mount.FusePID = info.FusePID
		if mount.FSPath == "" {
			mount.FSPath = info.FSPath
		}
		if mount.MasterAddrs == "" {
			mount.MasterAddrs = info.MasterAddrs
		}
		mount.runtimeGeneration = generation
		assigned = generation
		updated = true
		return true, nil
	}, false)
	if err != nil {
		return 0, false, err
	}
	return assigned, updated, nil
}

func (mount *MountInfo) validateStageOwnership(volumeID string, token uint64) error {
	if mount.TeardownClaim != "" {
		return fmt.Errorf("%w: teardown claimed the mount", errStageOwnershipLost)
	}
	if containsVolume(mount.Volumes, volumeID) {
		return nil
	}
	if !containsVolume(mount.StageVolumes, volumeID) {
		return fmt.Errorf("%w: volume %s is no longer staged", errStageOwnershipLost, volumeID)
	}
	if token != 0 && mount.stageOwnershipToken(volumeID) != token {
		return fmt.Errorf("%w: volume %s stage token changed", errStageOwnershipLost, volumeID)
	}
	return nil
}

// CheckStageOwnership verifies against the latest persisted Secret that the
// captured staged reference is still owned by token (or already published). It
// is read-only and refreshes the local cache from the latest write.
func (ms *MountState) CheckStageOwnership(mntPath, clusterID, volumeID string, token uint64) error {
	_, err := ms.CheckStageOwnershipSnapshot(mntPath, clusterID, volumeID, token)
	return err
}

// CheckStageOwnershipSnapshot validates ownership against the latest persisted
// table and returns a copy of that mount with its current runtime generation.
func (ms *MountState) CheckStageOwnershipSnapshot(mntPath, clusterID, volumeID string, token uint64) (*MountInfo, error) {
	ms.writeMu.Lock()
	defer ms.writeMu.Unlock()

	var snapshot *MountInfo
	err := ms.updateMountsLockedWithOverlay(func(next map[string]*MountInfo) (bool, error) {
		snapshot = nil
		key := getMountKey(mntPath, clusterID)
		mount, exists := next[key]
		if !exists {
			if volumeID != "" {
				return false, fmt.Errorf("%w: mount %s no longer exists", errStageOwnershipLost, key)
			}
			return false, nil
		}
		if volumeID != "" {
			if err := mount.validateStageOwnership(volumeID, token); err != nil {
				return false, err
			}
		}
		snapshot = copyMountInfo(mount)
		return false, nil
	}, false)
	if err != nil {
		return nil, err
	}
	return snapshot, nil
}

// AddMount adds or updates a mount point
func (ms *MountState) AddMount(mount *MountInfo) error {
	ms.writeMu.Lock()
	defer ms.writeMu.Unlock()

	return ms.updateMountsLocked(func(next map[string]*MountInfo) (bool, error) {
		key := getMountKey(mount.MntPath, mount.ClusterID)
		next[key] = copyMountInfo(mount)
		return true, nil
	})
}

// RemoveMount removes a mount point
func (ms *MountState) RemoveMount(mntPath, clusterID string) error {
	return ms.removeMount(mntPath, clusterID, "")
}

// RemoveMountIfClaimed removes a mount point only while the persisted
// teardown claim still belongs to claimID. A stale teardown instance cannot
// delete ownership created or fenced by a newer instance.
func (ms *MountState) RemoveMountIfClaimed(mntPath, clusterID, claimID string) error {
	if claimID == "" {
		return fmt.Errorf("remove mount %s@%s: empty teardown claim", mntPath, clusterID)
	}
	return ms.removeMount(mntPath, clusterID, claimID)
}

// CheckTeardownClaim verifies against the latest persisted Secret that
// claimID still fences this mount for this instance and extends the lease
// before a destructive step. A missing entry means teardown already completed
// and callers must skip destructive side effects.
func (ms *MountState) CheckTeardownClaim(mntPath, clusterID, claimID string) error {
	if claimID == "" {
		return fmt.Errorf("check teardown claim %s@%s: empty claim", mntPath, clusterID)
	}
	ms.writeMu.Lock()
	defer ms.writeMu.Unlock()

	owner := ms.claimOwnerID()
	return ms.updateMountsLocked(func(next map[string]*MountInfo) (bool, error) {
		key := getMountKey(mntPath, clusterID)
		mount, exists := next[key]
		if !exists {
			return false, fmt.Errorf("%w: %s", errMountTeardownCompleted, key)
		}
		if mount.TeardownClaim == "" || mount.TeardownClaim != claimID || mount.TeardownClaimOwner != owner {
			return false, fmt.Errorf("%w: %s", errMountTeardownFenced, key)
		}
		now := ms.nowTime()
		if mount.TeardownClaimExpiresAt-now.UnixNano() <= int64(teardownClaimLease/2) {
			setMountTeardownClaim(mount, owner, claimID, now)
			return true, nil
		}
		return false, nil
	})
}

// ClaimPendingTeardown takes ownership of an existing teardown fence, or
// persists a fence for a legacy zero-reference entry, so a retried
// Stage/Publish or the reconciler can finish cleanup left by a failed
// rollback. An active fence owned by another live instance is rejected; an
// expired fence is taken over so a crashed owner cannot block the mount
// forever.
func (ms *MountState) ClaimPendingTeardown(mntPath, clusterID string) (string, bool, error) {
	ms.writeMu.Lock()
	defer ms.writeMu.Unlock()

	owner := ms.claimOwnerID()
	var claim string
	var pending bool
	err := ms.updateMountsLocked(func(next map[string]*MountInfo) (bool, error) {
		claim = ""
		pending = false
		key := getMountKey(mntPath, clusterID)
		mount, exists := next[key]
		if !exists {
			return false, nil
		}
		now := ms.nowTime()
		if mount.TeardownClaim == "" {
			if !isZeroReferenceMount(mount) {
				return false, nil
			}
		} else if mount.TeardownClaimOwner != owner && teardownClaimActive(mount, now) {
			return false, fmt.Errorf("%w: %s", errMountTeardownActive, key)
		}
		claim = nextTeardownClaimToken()
		pending = true
		setMountTeardownClaim(mount, owner, claim, now)
		return true, nil
	})
	if err != nil {
		return "", false, err
	}
	return claim, pending, nil
}

func (ms *MountState) removeMount(mntPath, clusterID, claimID string) error {
	ms.writeMu.Lock()
	defer ms.writeMu.Unlock()

	return ms.updateMountsLocked(func(next map[string]*MountInfo) (bool, error) {
		key := getMountKey(mntPath, clusterID)
		mount, exists := next[key]
		if !exists {
			return false, nil
		}
		if claimID != "" && mount.TeardownClaim != claimID {
			return false, fmt.Errorf("%w: %s", errMountTeardownFenced, key)
		}
		delete(next, key)
		return true, nil
	})
}

// RefreshMountsFromSecret replaces the cached table with the latest persisted
// Secret before an Unstage decides a volume is unregistered. Local runtime
// generations are preserved for entries that still exist.
func (ms *MountState) RefreshMountsFromSecret() error {
	ms.writeMu.Lock()
	defer ms.writeMu.Unlock()

	baseCtx := ms.ctx
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	ctx, cancel := context.WithTimeout(baseCtx, 5*time.Second)
	defer cancel()
	secret, err := ms.client.GetSecret(ctx)
	if err != nil {
		if apierrors.IsNotFound(err) {
			ms.mutex.Lock()
			ms.mounts = make(map[string]*MountInfo)
			ms.secretRV = ""
			ms.mutex.Unlock()
			return nil
		}
		return err
	}
	mounts, err := decodeMounts(secret.Data[SecretDataKeyMounts])
	if err != nil {
		return err
	}
	ms.mutex.RLock()
	for key, mount := range mounts {
		if existing, ok := ms.mounts[key]; ok && existing.runtimeGeneration > mount.runtimeGeneration {
			mount.runtimeGeneration = existing.runtimeGeneration
		}
	}
	ms.mutex.RUnlock()
	ms.mutex.Lock()
	ms.mounts = mounts
	ms.secretRV = secret.ResourceVersion
	ms.mutex.Unlock()
	return nil
}

func (ms *MountState) nowTime() time.Time {
	if ms.nowFn != nil {
		return ms.nowFn()
	}
	return time.Now()
}

func (ms *MountState) claimOwnerID() string {
	if ms.instanceID == "" {
		ms.instanceID = nextInstanceID()
	}
	return ms.instanceID
}

func isZeroReferenceMount(mount *MountInfo) bool {
	if mount == nil {
		return false
	}
	return mount.RefCount == 0 && len(mount.Volumes) == 0 && len(mount.StageVolumes) == 0
}

func teardownClaimActive(mount *MountInfo, now time.Time) bool {
	return mount.TeardownClaim != "" && mount.TeardownClaimExpiresAt > now.UnixNano()
}

func setMountTeardownClaim(mount *MountInfo, owner, claim string, now time.Time) {
	mount.TeardownClaim = claim
	mount.TeardownClaimOwner = owner
	mount.TeardownClaimExpiresAt = now.Add(teardownClaimLease).UnixNano()
}

func (ms *MountState) acquireTeardownClaim(mount *MountInfo, owner string, now time.Time) (string, error) {
	if mount.TeardownClaim != "" && mount.TeardownClaimOwner != owner && teardownClaimActive(mount, now) {
		return "", fmt.Errorf("%w: teardown owned by another instance", errMountTeardownActive)
	}
	claim := nextTeardownClaimToken()
	setMountTeardownClaim(mount, owner, claim, now)
	return claim, nil
}

// EnsureStageVolume persists a Stage-to-Unstage ownership reference before a
// FUSE daemon is started. It creates the mount entry when absent and never
// replaces an existing entry's runtime or published references, so a concurrent
// consumer of the same mount is preserved. Calling it for an already staged
// volume transfers ownership to this caller so an older pending Publish
// rollback cannot remove the newly confirmed stage reference.
func (ms *MountState) EnsureStageVolume(info *MountInfo, volumeID string) error {
	_, _, err := ms.ensureStageVolume(info, volumeID, true)
	return err
}

// ensureStageVolume is EnsureStageVolume with a report of whether it added a
// new stage reference for volumeID and the ownership token for that reference.
// Publish requests pass claim=false so they only own a reference they created;
// Stage requests pass claim=true so a later Stage protects its reference from
// stale Publish rollback.
func (ms *MountState) ensureStageVolume(info *MountInfo, volumeID string, claim bool) (bool, uint64, error) {
	ms.writeMu.Lock()
	defer ms.writeMu.Unlock()

	var added bool
	var token uint64
	err := ms.updateMountsLocked(func(next map[string]*MountInfo) (bool, error) {
		added = false
		token = 0
		key := getMountKey(info.MntPath, info.ClusterID)
		mount, exists := next[key]
		if !exists {
			token = nextStageOwnershipToken()
			next[key] = &MountInfo{
				MntPath:        info.MntPath,
				FSPath:         info.FSPath,
				MasterAddrs:    info.MasterAddrs,
				ClusterID:      info.ClusterID,
				StageVolumes:   []string{volumeID},
				StageOwnership: map[string]uint64{volumeID: token},
			}
			added = true
			return true, nil
		}
		if mount.TeardownClaim != "" {
			return false, fmt.Errorf("%w: %s", errMountTeardownActive, key)
		}

		changed := false
		if mount.FSPath == "" && info.FSPath != "" {
			mount.FSPath = info.FSPath
			changed = true
		}
		if mount.MasterAddrs == "" && info.MasterAddrs != "" {
			mount.MasterAddrs = info.MasterAddrs
			changed = true
		}
		if !containsVolume(mount.Volumes, volumeID) {
			switch {
			case !containsVolume(mount.StageVolumes, volumeID):
				token = nextStageOwnershipToken()
				mount.StageVolumes = append(mount.StageVolumes, volumeID)
				mount.setStageOwnership(volumeID, token)
				changed = true
				added = true
			case claim:
				token = nextStageOwnershipToken()
				if mount.stageOwnershipToken(volumeID) != token {
					mount.setStageOwnership(volumeID, token)
					changed = true
				}
			default:
				token = mount.stageOwnershipToken(volumeID)
			}
		}
		return changed, nil
	})
	if err != nil {
		return false, 0, err
	}
	return added, token, nil
}

// ReleaseVolume removes a volume's published and staged references. When this
// was the mount's last reference the persisted entry is kept and fenced with a
// teardown claim, returning cleanup=true: that entry is the ownership record a
// retried opaque-handle Unstage needs until teardown removes it. Other
// references still present are persisted immediately.
func (ms *MountState) ReleaseVolume(mntPath, clusterID, volumeID string) (bool, error) {
	cleanup, _, err := ms.releaseVolume(mntPath, clusterID, volumeID)
	return cleanup, err
}

// ReleaseVolumeForTeardown is ReleaseVolume returning the persisted teardown
// claim token that must be presented to StopFuseProcessFenced/RemoveMountIfClaimed.
func (ms *MountState) ReleaseVolumeForTeardown(mntPath, clusterID, volumeID string) (bool, string, error) {
	return ms.releaseVolume(mntPath, clusterID, volumeID)
}

func (ms *MountState) releaseVolume(mntPath, clusterID, volumeID string) (bool, string, error) {
	ms.writeMu.Lock()
	defer ms.writeMu.Unlock()

	owner := ms.claimOwnerID()
	cleanup, claim := false, ""
	err := ms.updateMountsLocked(func(next map[string]*MountInfo) (bool, error) {
		cleanup, claim = false, ""
		key := getMountKey(mntPath, clusterID)
		mount, exists := next[key]
		if !exists {
			return false, nil
		}

		newVolumes, removedPublished := removeVolume(mount.Volumes, volumeID)
		newStaged, removedStaged := removeVolume(mount.StageVolumes, volumeID)
		if len(newVolumes) == 0 && len(newStaged) == 0 {
			var err error
			claim, err = ms.acquireTeardownClaim(mount, owner, ms.nowTime())
			if err != nil {
				return false, fmt.Errorf("%w: %s", err, key)
			}
			cleanup = true
			return true, nil
		}
		if !removedPublished && !removedStaged {
			return false, nil
		}

		mount.Volumes = newVolumes
		mount.StageVolumes = newStaged
		mount.clearStageOwnership(volumeID)
		mount.RefCount = len(newVolumes)
		return true, nil
	})
	if err != nil {
		return false, "", err
	}
	return cleanup, claim, nil
}

// ReleaseStageVolume removes a staged reference only when it is still owned
// by token. When other references remain it persists the removal and reports
// cleanup=false. When this is the last reference it preserves the persisted
// entry and reports cleanup=true so the caller can stop the FUSE process and
// retry teardown if stopping fails, matching ReleaseVolume's last-reference
// contract. Ownership tokens are persisted in StageOwnership, so a delayed
// rollback compares against the latest Secret and cannot remove a reference a
// newer Stage claimed or recreated.
func (ms *MountState) ReleaseStageVolume(mntPath, clusterID, volumeID string, token uint64) (matched bool, cleanup bool, err error) {
	matched, cleanup, _, err = ms.releaseStageVolume(mntPath, clusterID, volumeID, token)
	return matched, cleanup, err
}

// ReleaseStageVolumeForTeardown is ReleaseStageVolume returning the persisted
// teardown claim token used to fence the subsequent daemon stop.
func (ms *MountState) ReleaseStageVolumeForTeardown(mntPath, clusterID, volumeID string, token uint64) (matched bool, cleanup bool, claim string, err error) {
	return ms.releaseStageVolume(mntPath, clusterID, volumeID, token)
}

func (ms *MountState) releaseStageVolume(mntPath, clusterID, volumeID string, token uint64) (matched bool, cleanup bool, claim string, err error) {
	if token == 0 {
		return false, false, "", nil
	}
	ms.writeMu.Lock()
	defer ms.writeMu.Unlock()

	owner := ms.claimOwnerID()
	matched, cleanup, claim = false, false, ""
	err = ms.updateMountsLocked(func(next map[string]*MountInfo) (bool, error) {
		matched = false
		cleanup = false
		claim = ""
		key := getMountKey(mntPath, clusterID)
		mount, exists := next[key]
		if !exists || !containsVolume(mount.StageVolumes, volumeID) || mount.stageOwnershipToken(volumeID) != token {
			return false, nil
		}

		newStaged, removed := removeVolume(mount.StageVolumes, volumeID)
		if !removed {
			return false, nil
		}
		matched = true
		if len(mount.Volumes) == 0 && len(newStaged) == 0 {
			var err error
			claim, err = ms.acquireTeardownClaim(mount, owner, ms.nowTime())
			if err != nil {
				return false, fmt.Errorf("%w: %s", err, key)
			}
			cleanup = true
			return true, nil
		}
		mount.StageVolumes = newStaged
		mount.clearStageOwnership(volumeID)
		return true, nil
	})
	if err != nil {
		return false, false, "", err
	}
	return matched, cleanup, claim, nil
}

// AddStageVolume records a Stage-to-Unstage reference without changing the
// published ref-count/volumes projection.
func (ms *MountState) AddStageVolume(mntPath, clusterID, volumeID string) error {
	ms.writeMu.Lock()
	defer ms.writeMu.Unlock()

	return ms.updateMountsLocked(func(next map[string]*MountInfo) (bool, error) {
		key := getMountKey(mntPath, clusterID)
		mount, exists := next[key]
		if !exists {
			return false, fmt.Errorf("mount not found: %s", key)
		}
		if mount.TeardownClaim != "" {
			return false, fmt.Errorf("%w: %s", errMountTeardownActive, key)
		}
		if containsVolume(mount.Volumes, volumeID) || containsVolume(mount.StageVolumes, volumeID) {
			return false, nil
		}
		mount.StageVolumes = append(mount.StageVolumes, volumeID)
		mount.setStageOwnership(volumeID, nextStageOwnershipToken())
		return true, nil
	})
}

// PromoteStageVolume atomically promotes a staged reference into the
// published volume list only while the captured stage token still owns it.
// An already published volume succeeds idempotently without touching removed
// references.
func (ms *MountState) PromoteStageVolume(mntPath, clusterID, volumeID string, token uint64) error {
	return ms.promoteStageVolume(mntPath, clusterID, volumeID, token, nil, true)
}

// PromoteStageVolumeIfRuntimeGeneration promotes only while the latest
// persisted mount still records the runtime generation captured before the
// bind. Another instance restaging the shared mount advances that generation
// even when this volume's stage token is preserved.
func (ms *MountState) PromoteStageVolumeIfRuntimeGeneration(mntPath, clusterID, volumeID string, token uint64, generation uint64) error {
	return ms.promoteStageVolume(mntPath, clusterID, volumeID, token, &generation, false)
}

func (ms *MountState) promoteStageVolume(mntPath, clusterID, volumeID string, token uint64, expectedGeneration *uint64, overlay bool) error {
	ms.writeMu.Lock()
	defer ms.writeMu.Unlock()

	return ms.updateMountsLockedWithOverlay(func(next map[string]*MountInfo) (bool, error) {
		key := getMountKey(mntPath, clusterID)
		mount, exists := next[key]
		if !exists {
			return false, fmt.Errorf("%w: mount %s no longer exists", errStageOwnershipLost, key)
		}
		if mount.TeardownClaim != "" {
			return false, fmt.Errorf("%w: %s", errMountTeardownActive, key)
		}
		if expectedGeneration != nil && mount.runtimeGeneration != *expectedGeneration {
			return false, fmt.Errorf("%w: mount %s runtime generation changed from %d to %d",
				errStageOwnershipLost, key, *expectedGeneration, mount.runtimeGeneration)
		}
		changed := false
		if containsVolume(mount.Volumes, volumeID) {
			if filtered, removed := removeVolume(mount.StageVolumes, volumeID); removed {
				mount.StageVolumes = filtered
				mount.clearStageOwnership(volumeID)
				changed = true
			}
			return changed, nil
		}
		if !containsVolume(mount.StageVolumes, volumeID) {
			return false, fmt.Errorf("%w: volume %s is no longer staged", errStageOwnershipLost, volumeID)
		}
		if token != 0 && mount.stageOwnershipToken(volumeID) != token {
			return false, fmt.Errorf("%w: volume %s stage token changed", errStageOwnershipLost, volumeID)
		}
		mount.Volumes = append(mount.Volumes, volumeID)
		mount.RefCount++
		if filtered, removed := removeVolume(mount.StageVolumes, volumeID); removed {
			mount.StageVolumes = filtered
			mount.clearStageOwnership(volumeID)
		}
		return true, nil
	}, overlay)
}

// AddVolume promotes a staged reference into the published volume list.
func (ms *MountState) AddVolume(mntPath, clusterID, volumeID string) error {
	ms.writeMu.Lock()
	defer ms.writeMu.Unlock()

	return ms.updateMountsLocked(func(next map[string]*MountInfo) (bool, error) {
		key := getMountKey(mntPath, clusterID)
		mount, exists := next[key]
		if !exists {
			return false, fmt.Errorf("mount not found: %s", key)
		}
		if mount.TeardownClaim != "" {
			return false, fmt.Errorf("%w: %s", errMountTeardownActive, key)
		}

		changed := false
		if !containsVolume(mount.Volumes, volumeID) {
			mount.Volumes = append(mount.Volumes, volumeID)
			mount.RefCount++
			changed = true
		}
		if filtered, removed := removeVolume(mount.StageVolumes, volumeID); removed {
			mount.StageVolumes = filtered
			mount.clearStageOwnership(volumeID)
			changed = true
		}
		return changed, nil
	})
}

func containsVolume(volumes []string, volumeID string) bool {
	for _, v := range volumes {
		if v == volumeID {
			return true
		}
	}
	return false
}

func removeVolume(volumes []string, volumeID string) ([]string, bool) {
	filtered := make([]string, 0, len(volumes))
	removed := false
	for _, v := range volumes {
		if v == volumeID {
			removed = true
			continue
		}
		filtered = append(filtered, v)
	}
	if !removed {
		return volumes, false
	}
	if len(filtered) == 0 {
		return nil, true
	}
	return filtered, true
}

// RemoveVolume removes a volume from a mount's volume list
func (ms *MountState) RemoveVolume(mntPath, clusterID, volumeID string) error {
	ms.writeMu.Lock()
	defer ms.writeMu.Unlock()

	return ms.updateMountsLocked(func(next map[string]*MountInfo) (bool, error) {
		key := getMountKey(mntPath, clusterID)
		mount, exists := next[key]
		if !exists {
			return false, fmt.Errorf("mount not found: %s", key)
		}

		// Remove volume from list. Only adjust the reference count when the
		// volume was actually present, otherwise a repeated (idempotent)
		// NodeUnpublish/NodeUnstage call would keep decrementing the shared
		// mount's refcount and could stop a FUSE mount still in use.
		newVolumes, removedPublished := removeVolume(mount.Volumes, volumeID)
		newStaged, removedStaged := removeVolume(mount.StageVolumes, volumeID)
		if !removedPublished && !removedStaged {
			return false, nil
		}

		mount.Volumes = newVolumes
		mount.StageVolumes = newStaged
		mount.clearStageOwnership(volumeID)
		mount.RefCount = len(newVolumes)
		return true, nil
	})
}

// UpdateFusePID updates FUSE process ID for a mount
func (ms *MountState) UpdateFusePID(mntPath, clusterID string, pid int) error {
	ms.writeMu.Lock()
	defer ms.writeMu.Unlock()

	candidate := nextRuntimeGeneration()
	return ms.updateMountsLocked(func(next map[string]*MountInfo) (bool, error) {
		key := getMountKey(mntPath, clusterID)
		mount, exists := next[key]
		if !exists {
			return false, fmt.Errorf("mount not found: %s", key)
		}

		mount.FusePID = pid
		mount.runtimeGeneration = allocateRuntimeGeneration(next, candidate)
		return true, nil
	})
}

// UpdateFusePIDIfMatches updates the persisted FUSE PID only while it still
// equals oldPID and no newer process generation has been persisted. It reports
// whether the update was persisted.
func (ms *MountState) UpdateFusePIDIfMatches(mntPath, clusterID string, oldPID, newPID int, generation uint64) (bool, error) {
	ms.writeMu.Lock()
	defer ms.writeMu.Unlock()

	updated := false
	err := ms.updateMountsLocked(func(next map[string]*MountInfo) (bool, error) {
		updated = false
		key := getMountKey(mntPath, clusterID)
		mount, exists := next[key]
		if !exists || mount.FusePID != oldPID || mount.runtimeGeneration > generation {
			return false, nil
		}

		mount.FusePID = newPID
		mount.runtimeGeneration = generation
		updated = true
		return true, nil
	})
	if err != nil {
		return false, err
	}
	return updated, nil
}

// UpdateFusePIDForAdoption persists a hot-restart successor PID using the
// successor's process generation. A mount already recording a newer generation
// is left untouched, while a stale pre-sync state older than the successor is
// replaced. Untracked legacy state keeps the exact old-PID match guard.
func (ms *MountState) UpdateFusePIDForAdoption(mntPath, clusterID string, oldPID, newPID int, generation uint64) (bool, error) {
	ms.writeMu.Lock()
	defer ms.writeMu.Unlock()

	updated := false
	err := ms.updateMountsLocked(func(next map[string]*MountInfo) (bool, error) {
		updated = false
		key := getMountKey(mntPath, clusterID)
		mount, exists := next[key]
		if !exists || mount.runtimeGeneration > generation {
			return false, nil
		}
		if mount.runtimeGeneration == generation && mount.FusePID != oldPID && mount.FusePID != newPID {
			return false, nil
		}
		if mount.runtimeGeneration == 0 && mount.FusePID != 0 && mount.FusePID != oldPID && mount.FusePID != newPID {
			return false, nil
		}

		mount.FusePID = newPID
		mount.runtimeGeneration = generation
		updated = true
		return true, nil
	})
	if err != nil {
		return false, err
	}
	return updated, nil
}

// ClearFusePIDIfMatches clears the persisted FUSE PID only while it still
// equals pid and no newer process generation has been persisted. An exited
// process handler uses this so a replacement daemon that already persisted its
// PID cannot be zeroed by stale cleanup.
func (ms *MountState) ClearFusePIDIfMatches(mntPath, clusterID string, pid int, generation uint64) error {
	ms.writeMu.Lock()
	defer ms.writeMu.Unlock()

	return ms.updateMountsLocked(func(next map[string]*MountInfo) (bool, error) {
		key := getMountKey(mntPath, clusterID)
		mount, exists := next[key]
		if !exists || mount.FusePID != pid || mount.runtimeGeneration > generation {
			return false, nil
		}

		mount.FusePID = 0
		mount.runtimeGeneration = generation
		return true, nil
	})
}
