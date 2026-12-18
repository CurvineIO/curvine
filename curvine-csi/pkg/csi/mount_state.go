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
	"encoding/json"
	"fmt"
	"path"
	"sync"
	"sync/atomic"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/klog"
)

const (
	// SecretDataKeyMounts is the key for mount state data in Secret
	SecretDataKeyMounts = "mounts.json"
)

var (
	runtimeGenerationSeq   atomic.Uint64
	stageOwnershipTokenSeq atomic.Uint64
)

func nextRuntimeGeneration() uint64 {
	return runtimeGenerationSeq.Add(1)
}

func nextStageOwnershipToken() uint64 {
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
	// runtimeGeneration is the captured FUSE process generation whose PID is
	// recorded here. It orders concurrent background and foreground runtime
	// persistence without changing the Secret schema.
	runtimeGeneration uint64
	// stageOwnership maps each staged volume to the process-local token issued
	// when that reference was created or claimed. Cleanup can then remove only
	// the reference its request owns, even when unrelated lifecycle operations
	// have since changed the mount epoch. Tokens are only needed while the
	// originating request is in flight, so they stay out of the Secret schema.
	stageOwnership map[string]uint64
}

// MountState manages mount point state persisted in Kubernetes Secret
type MountState struct {
	client *K8sClient
	mounts map[string]*MountInfo // key: mnt-path@cluster-id
	mutex  sync.RWMutex
	// writeMu serializes read-modify-persist updates. Memory is committed only
	// after the Secret write succeeds, so a failed save cannot leave an
	// in-memory reference that is missing from the persisted state.
	writeMu sync.Mutex
	ctx     context.Context
}

// NewMountState creates a new MountState manager. A load failure is fatal for
// the node plugin: starting with an empty map would let the first persist
// overwrite the Secret with a table that lost every existing mount's ownership
// record.
func NewMountState(client *K8sClient) (*MountState, error) {
	ms := &MountState{
		client: client,
		mounts: make(map[string]*MountInfo),
		ctx:    context.Background(),
	}

	if err := ms.loadFromSecret(); err != nil {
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
func (ms *MountState) loadFromSecret() error {
	ms.mutex.Lock()
	defer ms.mutex.Unlock()

	secret, err := ms.client.GetSecret(ms.ctx)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		return err
	}

	data := secret.Data[SecretDataKeyMounts]
	if len(data) == 0 {
		klog.V(5).Infof("Secret data is empty, starting with empty mount state")
		return nil
	}

	var mountsData struct {
		Mounts []*MountInfo `json:"mounts"`
	}

	if err := json.Unmarshal(data, &mountsData); err != nil {
		return fmt.Errorf("failed to unmarshal mount state: %v", err)
	}

	ms.mounts = make(map[string]*MountInfo)
	for _, mount := range mountsData.Mounts {
		if mount == nil {
			continue
		}
		key := getMountKey(mount.MntPath, mount.ClusterID)
		ms.mounts[key] = mount
	}

	klog.Infof("Loaded %d mount(s) from Secret", len(ms.mounts))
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
	if err := ms.saveMountsToSecret(next); err != nil {
		return err
	}
	ms.mutex.Lock()
	ms.mounts = next
	ms.mutex.Unlock()
	return nil
}

// saveMountsToSecret serializes a private snapshot and writes it to the Secret.
// It does not take ms.mutex: the caller owns snapshot and holds writeMu.
func (ms *MountState) saveMountsToSecret(mounts map[string]*MountInfo) error {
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
		return fmt.Errorf("failed to marshal mount state: %v", err)
	}

	// Use context with timeout to avoid blocking indefinitely
	baseCtx := ms.ctx
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	ctx, cancel := context.WithTimeout(baseCtx, 5*time.Second)
	defer cancel()

	klog.Infof("Saving mount state to Secret (timeout: 5s)")
	err = ms.client.UpdateSecretData(ctx, SecretDataKeyMounts, string(data))
	if err != nil {
		klog.Errorf("Failed to save mount state to Secret: %v", err)
		return err
	}
	klog.Infof("Mount state saved to Secret successfully")
	return nil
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
	if mount.stageOwnership != nil {
		mountCopy.stageOwnership = make(map[string]uint64, len(mount.stageOwnership))
		for volumeID, token := range mount.stageOwnership {
			mountCopy.stageOwnership[volumeID] = token
		}
	}
	return &mountCopy
}

func (mount *MountInfo) setStageOwnership(volumeID string, token uint64) {
	if token == 0 {
		return
	}
	if mount.stageOwnership == nil {
		mount.stageOwnership = make(map[string]uint64)
	}
	mount.stageOwnership[volumeID] = token
}

func (mount *MountInfo) clearStageOwnership(volumeID string) {
	if mount.stageOwnership == nil {
		return
	}
	delete(mount.stageOwnership, volumeID)
	if len(mount.stageOwnership) == 0 {
		mount.stageOwnership = nil
	}
}

func (mount *MountInfo) stageOwnershipToken(volumeID string) uint64 {
	if mount.stageOwnership == nil {
		return 0
	}
	return mount.stageOwnership[volumeID]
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

	ms.mutex.RLock()
	next := cloneMounts(ms.mounts)
	ms.mutex.RUnlock()

	invalidated := 0
	for _, mount := range next {
		if mount.FusePID != 0 {
			mount.FusePID = 0
			invalidated++
		}
	}
	if invalidated == 0 {
		return nil
	}
	klog.Infof("Invalidated %d persisted FUSE PID(s): they belong to a previous container", invalidated)
	return ms.persistMounts(next)
}

// UpsertMountRuntime records the FUSE process serving a mount. An existing
// entry keeps its volumes and reference count: replacing them with an empty
// list would let a later unstage stop this daemon while another volume still
// uses it.
func (ms *MountState) UpsertMountRuntime(info *MountInfo) error {
	ms.writeMu.Lock()
	defer ms.writeMu.Unlock()

	ms.mutex.RLock()
	next := cloneMounts(ms.mounts)
	ms.mutex.RUnlock()

	key := getMountKey(info.MntPath, info.ClusterID)
	generation := nextRuntimeGeneration()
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
	return ms.persistMounts(next)
}

// SyncMountRuntime records foreground runtime info only while no newer process
// generation has already been persisted for the mount. A delayed foreground
// sync must not overwrite the PID of a hot-restart successor or restaged daemon.
func (ms *MountState) SyncMountRuntime(info *MountInfo, generation uint64) (bool, error) {
	ms.writeMu.Lock()
	defer ms.writeMu.Unlock()

	ms.mutex.RLock()
	next := cloneMounts(ms.mounts)
	ms.mutex.RUnlock()

	key := getMountKey(info.MntPath, info.ClusterID)
	if mount, exists := next[key]; exists {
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
	} else {
		created := copyMountInfo(info)
		created.runtimeGeneration = generation
		next[key] = created
	}
	if err := ms.persistMounts(next); err != nil {
		return false, err
	}
	return true, nil
}

// AddMount adds or updates a mount point
func (ms *MountState) AddMount(mount *MountInfo) error {
	ms.writeMu.Lock()
	defer ms.writeMu.Unlock()

	ms.mutex.RLock()
	next := cloneMounts(ms.mounts)
	ms.mutex.RUnlock()

	key := getMountKey(mount.MntPath, mount.ClusterID)
	next[key] = copyMountInfo(mount)
	return ms.persistMounts(next)
}

// RemoveMount removes a mount point
func (ms *MountState) RemoveMount(mntPath, clusterID string) error {
	ms.writeMu.Lock()
	defer ms.writeMu.Unlock()

	ms.mutex.RLock()
	next := cloneMounts(ms.mounts)
	ms.mutex.RUnlock()

	key := getMountKey(mntPath, clusterID)
	delete(next, key)
	return ms.persistMounts(next)
}

// IncrementRefCount increments reference count for a mount
func (ms *MountState) IncrementRefCount(mntPath, clusterID string) error {
	ms.writeMu.Lock()
	defer ms.writeMu.Unlock()

	ms.mutex.RLock()
	next := cloneMounts(ms.mounts)
	ms.mutex.RUnlock()

	key := getMountKey(mntPath, clusterID)
	mount, exists := next[key]
	if !exists {
		return fmt.Errorf("mount not found: %s", key)
	}

	mount.RefCount++
	return ms.persistMounts(next)
}

// DecrementRefCount decrements reference count for a mount
func (ms *MountState) DecrementRefCount(mntPath, clusterID string) error {
	ms.writeMu.Lock()
	defer ms.writeMu.Unlock()

	ms.mutex.RLock()
	next := cloneMounts(ms.mounts)
	ms.mutex.RUnlock()

	key := getMountKey(mntPath, clusterID)
	mount, exists := next[key]
	if !exists {
		return fmt.Errorf("mount not found: %s", key)
	}

	if mount.RefCount > 0 {
		mount.RefCount--
	}
	return ms.persistMounts(next)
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

	ms.mutex.RLock()
	next := cloneMounts(ms.mounts)
	ms.mutex.RUnlock()

	key := getMountKey(info.MntPath, info.ClusterID)
	mount, exists := next[key]
	if !exists {
		token := nextStageOwnershipToken()
		next[key] = &MountInfo{
			MntPath:        info.MntPath,
			FSPath:         info.FSPath,
			MasterAddrs:    info.MasterAddrs,
			ClusterID:      info.ClusterID,
			StageVolumes:   []string{volumeID},
			stageOwnership: map[string]uint64{volumeID: token},
		}
		if err := ms.persistMounts(next); err != nil {
			return false, 0, err
		}
		return true, token, nil
	}

	changed := false
	added := false
	var token uint64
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
			mount.setStageOwnership(volumeID, token)
		}
	}
	if changed {
		if err := ms.persistMounts(next); err != nil {
			return false, 0, err
		}
		return added, token, nil
	}
	if token != 0 {
		// Ownership tokens are runtime-only, so a claim that does not change
		// the persisted stage reference only updates the live map entry.
		ms.mutex.Lock()
		if live, ok := ms.mounts[key]; ok {
			live.setStageOwnership(volumeID, token)
		}
		ms.mutex.Unlock()
	}
	return added, token, nil
}

// ReleaseVolume removes a volume's published and staged references. When this
// was the mount's last reference the persisted entry is intentionally left
// untouched and cleanup=true is returned: that entry is the ownership record a
// retried opaque-handle Unstage needs until teardown removes it. Other
// references still present are persisted immediately.
func (ms *MountState) ReleaseVolume(mntPath, clusterID, volumeID string) (bool, error) {
	ms.writeMu.Lock()
	defer ms.writeMu.Unlock()

	ms.mutex.RLock()
	next := cloneMounts(ms.mounts)
	ms.mutex.RUnlock()

	key := getMountKey(mntPath, clusterID)
	mount, exists := next[key]
	if !exists {
		return false, nil
	}

	newVolumes, removedPublished := removeVolume(mount.Volumes, volumeID)
	newStaged, removedStaged := removeVolume(mount.StageVolumes, volumeID)
	if len(newVolumes) == 0 && len(newStaged) == 0 {
		return true, nil
	}
	if !removedPublished && !removedStaged {
		return false, nil
	}

	mount.Volumes = newVolumes
	mount.StageVolumes = newStaged
	mount.clearStageOwnership(volumeID)
	mount.RefCount = len(newVolumes)
	if err := ms.persistMounts(next); err != nil {
		return false, err
	}
	return false, nil
}

// ReleaseStageVolume removes a staged reference only when it is still owned
// by token. When other references remain it persists the removal and reports
// cleanup=false. When this is the last reference it preserves the persisted
// entry and reports cleanup=true so the caller can stop the FUSE process and
// retry teardown if stopping fails, matching ReleaseVolume's last-reference
// contract. Tokens are process-local, so a reference restored from Secret has
// no token and cannot be rolled back by a delayed request; its own Unstage
// remains the owner that releases it.
func (ms *MountState) ReleaseStageVolume(mntPath, clusterID, volumeID string, token uint64) (matched bool, cleanup bool, err error) {
	if token == 0 {
		return false, false, nil
	}
	ms.writeMu.Lock()
	defer ms.writeMu.Unlock()

	ms.mutex.RLock()
	next := cloneMounts(ms.mounts)
	ms.mutex.RUnlock()

	key := getMountKey(mntPath, clusterID)
	mount, exists := next[key]
	if !exists || !containsVolume(mount.StageVolumes, volumeID) || mount.stageOwnershipToken(volumeID) != token {
		return false, false, nil
	}

	newStaged, removed := removeVolume(mount.StageVolumes, volumeID)
	if !removed {
		return false, false, nil
	}
	if len(mount.Volumes) == 0 && len(newStaged) == 0 {
		return true, true, nil
	}
	mount.StageVolumes = newStaged
	mount.clearStageOwnership(volumeID)
	if err := ms.persistMounts(next); err != nil {
		return false, false, err
	}
	return true, false, nil
}

// AddStageVolume records a Stage-to-Unstage reference without changing the
// published ref-count/volumes projection.
func (ms *MountState) AddStageVolume(mntPath, clusterID, volumeID string) error {
	ms.writeMu.Lock()
	defer ms.writeMu.Unlock()

	ms.mutex.RLock()
	next := cloneMounts(ms.mounts)
	ms.mutex.RUnlock()

	key := getMountKey(mntPath, clusterID)
	mount, exists := next[key]
	if !exists {
		return fmt.Errorf("mount not found: %s", key)
	}
	if containsVolume(mount.Volumes, volumeID) || containsVolume(mount.StageVolumes, volumeID) {
		return nil
	}
	mount.StageVolumes = append(mount.StageVolumes, volumeID)
	mount.setStageOwnership(volumeID, nextStageOwnershipToken())
	return ms.persistMounts(next)
}

// AddVolume promotes a staged reference into the published volume list.
func (ms *MountState) AddVolume(mntPath, clusterID, volumeID string) error {
	ms.writeMu.Lock()
	defer ms.writeMu.Unlock()

	ms.mutex.RLock()
	next := cloneMounts(ms.mounts)
	ms.mutex.RUnlock()

	key := getMountKey(mntPath, clusterID)
	mount, exists := next[key]
	if !exists {
		return fmt.Errorf("mount not found: %s", key)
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
	if !changed {
		return nil
	}
	return ms.persistMounts(next)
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

	ms.mutex.RLock()
	next := cloneMounts(ms.mounts)
	ms.mutex.RUnlock()

	key := getMountKey(mntPath, clusterID)
	mount, exists := next[key]
	if !exists {
		return fmt.Errorf("mount not found: %s", key)
	}

	// Remove volume from list. Only adjust the reference count when the
	// volume was actually present, otherwise a repeated (idempotent)
	// NodeUnpublish/NodeUnstage call would keep decrementing the shared
	// mount's refcount and could stop a FUSE mount still in use.
	newVolumes, removedPublished := removeVolume(mount.Volumes, volumeID)
	newStaged, removedStaged := removeVolume(mount.StageVolumes, volumeID)
	if !removedPublished && !removedStaged {
		return nil
	}

	mount.Volumes = newVolumes
	mount.StageVolumes = newStaged
	mount.clearStageOwnership(volumeID)
	mount.RefCount = len(newVolumes)
	return ms.persistMounts(next)
}

// UpdateFusePID updates FUSE process ID for a mount
func (ms *MountState) UpdateFusePID(mntPath, clusterID string, pid int) error {
	ms.writeMu.Lock()
	defer ms.writeMu.Unlock()

	ms.mutex.RLock()
	next := cloneMounts(ms.mounts)
	ms.mutex.RUnlock()

	key := getMountKey(mntPath, clusterID)
	mount, exists := next[key]
	if !exists {
		return fmt.Errorf("mount not found: %s", key)
	}

	mount.FusePID = pid
	mount.runtimeGeneration = nextRuntimeGeneration()
	return ms.persistMounts(next)
}

// UpdateFusePIDIfMatches updates the persisted FUSE PID only while it still
// equals oldPID and no newer process generation has been persisted. It reports
// whether the update was persisted.
func (ms *MountState) UpdateFusePIDIfMatches(mntPath, clusterID string, oldPID, newPID int, generation uint64) (bool, error) {
	ms.writeMu.Lock()
	defer ms.writeMu.Unlock()

	ms.mutex.RLock()
	next := cloneMounts(ms.mounts)
	ms.mutex.RUnlock()

	key := getMountKey(mntPath, clusterID)
	mount, exists := next[key]
	if !exists || mount.FusePID != oldPID || mount.runtimeGeneration > generation {
		return false, nil
	}

	mount.FusePID = newPID
	mount.runtimeGeneration = generation
	if err := ms.persistMounts(next); err != nil {
		return false, err
	}
	return true, nil
}

// UpdateFusePIDForAdoption persists a hot-restart successor PID using the
// successor's process generation. A mount already recording a newer generation
// is left untouched, while a stale pre-sync state older than the successor is
// replaced. Untracked legacy state keeps the exact old-PID match guard.
func (ms *MountState) UpdateFusePIDForAdoption(mntPath, clusterID string, oldPID, newPID int, generation uint64) (bool, error) {
	ms.writeMu.Lock()
	defer ms.writeMu.Unlock()

	ms.mutex.RLock()
	next := cloneMounts(ms.mounts)
	ms.mutex.RUnlock()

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
	if err := ms.persistMounts(next); err != nil {
		return false, err
	}
	return true, nil
}

// ClearFusePIDIfMatches clears the persisted FUSE PID only while it still
// equals pid and no newer process generation has been persisted. An exited
// process handler uses this so a replacement daemon that already persisted its
// PID cannot be zeroed by stale cleanup.
func (ms *MountState) ClearFusePIDIfMatches(mntPath, clusterID string, pid int, generation uint64) error {
	ms.writeMu.Lock()
	defer ms.writeMu.Unlock()

	ms.mutex.RLock()
	next := cloneMounts(ms.mounts)
	ms.mutex.RUnlock()

	key := getMountKey(mntPath, clusterID)
	mount, exists := next[key]
	if !exists || mount.FusePID != pid || mount.runtimeGeneration > generation {
		return nil
	}

	mount.FusePID = 0
	mount.runtimeGeneration = generation
	return ms.persistMounts(next)
}
