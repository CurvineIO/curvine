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
	"sync"
	"time"

	"k8s.io/klog"
)

const (
	// SecretDataKeyMounts is the key for mount state data in Secret
	SecretDataKeyMounts = "mounts.json"
)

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
}

// MountState manages mount point state persisted in Kubernetes Secret
type MountState struct {
	client *K8sClient
	mounts map[string]*MountInfo // key: mnt-path@cluster-id
	mutex  sync.RWMutex
	ctx    context.Context
}

// NewMountState creates a new MountState manager
func NewMountState(client *K8sClient) (*MountState, error) {
	ms := &MountState{
		client: client,
		mounts: make(map[string]*MountInfo),
		ctx:    context.Background(),
	}

	// Load existing state from Secret
	if err := ms.loadFromSecret(); err != nil {
		klog.Warningf("Failed to load mount state from Secret: %v, starting with empty state", err)
	}

	return ms, nil
}

// getMountKey generates a key for mount map
func getMountKey(mntPath, clusterID string) string {
	return fmt.Sprintf("%s@%s", mntPath, clusterID)
}

// loadFromSecret loads mount state from Kubernetes Secret
func (ms *MountState) loadFromSecret() error {
	ms.mutex.Lock()
	defer ms.mutex.Unlock()

	data, err := ms.client.GetSecretData(ms.ctx, SecretDataKeyMounts)
	if err != nil {
		return err
	}

	if data == "" {
		klog.V(5).Infof("Secret data is empty, starting with empty mount state")
		return nil
	}

	var mountsData struct {
		Mounts []*MountInfo `json:"mounts"`
	}

	if err := json.Unmarshal([]byte(data), &mountsData); err != nil {
		return fmt.Errorf("failed to unmarshal mount state: %v", err)
	}

	ms.mounts = make(map[string]*MountInfo)
	for _, mount := range mountsData.Mounts {
		key := getMountKey(mount.MntPath, mount.ClusterID)
		ms.mounts[key] = mount
	}

	klog.Infof("Loaded %d mount(s) from Secret", len(ms.mounts))
	return nil
}

// saveToSecret saves mount state to Kubernetes Secret
func (ms *MountState) saveToSecret() error {
	ms.mutex.Lock()
	defer ms.mutex.Unlock()

	mountsList := make([]*MountInfo, 0, len(ms.mounts))
	for _, mount := range ms.mounts {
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
	ctx, cancel := context.WithTimeout(ms.ctx, 5*time.Second)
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

// GetMount retrieves mount information
func (ms *MountState) GetMount(mntPath, clusterID string) (*MountInfo, bool) {
	klog.Infof("GetMount: acquiring RLock for mntPath: %s, clusterID: %s", mntPath, clusterID)
	ms.mutex.RLock()
	defer ms.mutex.RUnlock()
	klog.Infof("GetMount: RLock acquired, checking mounts map")

	key := getMountKey(mntPath, clusterID)
	klog.Infof("GetMount: looking for key: %s", key)
	mount, exists := ms.mounts[key]
	if exists {
		klog.Infof("GetMount: mount found, FusePID: %d", mount.FusePID)
		// Return a copy to avoid race conditions
		return copyMountInfo(mount), true
	}
	klog.Infof("GetMount: mount not found for key: %s", key)
	return nil, false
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
		if mount.ClusterID == clusterID && mount.FSPath == fsPath {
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
	return &mountCopy
}

// GetAllMounts returns all mount information
func (ms *MountState) GetAllMounts() []*MountInfo {
	ms.mutex.RLock()
	defer ms.mutex.RUnlock()

	mounts := make([]*MountInfo, 0, len(ms.mounts))
	for _, mount := range ms.mounts {
		// Return a copy to avoid race conditions
		mountCopy := *mount
		mounts = append(mounts, &mountCopy)
	}
	return mounts
}

// InvalidateFusePIDs forgets the FUSE PIDs loaded from the Secret. Embedded
// mode runs the daemon as this container's child, so a persisted PID cannot
// name anything in the new container; a zero PID routes NodePublishVolume
// through NodeStageVolume, whose staging path restages a stale mount.
func (ms *MountState) InvalidateFusePIDs() error {
	ms.mutex.Lock()
	invalidated := 0
	for _, mount := range ms.mounts {
		if mount.FusePID != 0 {
			mount.FusePID = 0
			invalidated++
		}
	}
	ms.mutex.Unlock()

	if invalidated == 0 {
		return nil
	}
	klog.Infof("Invalidated %d persisted FUSE PID(s): they belong to a previous container", invalidated)
	return ms.saveToSecret()
}

// UpsertMountRuntime records the FUSE process serving a mount. An existing
// entry keeps its volumes and reference count: replacing them with an empty
// list would let a later unstage stop this daemon while another volume still
// uses it.
func (ms *MountState) UpsertMountRuntime(info *MountInfo) error {
	ms.mutex.Lock()
	key := getMountKey(info.MntPath, info.ClusterID)
	if mount, exists := ms.mounts[key]; exists {
		mount.FusePID = info.FusePID
		if mount.FSPath == "" {
			mount.FSPath = info.FSPath
		}
		if mount.MasterAddrs == "" {
			mount.MasterAddrs = info.MasterAddrs
		}
	} else {
		ms.mounts[key] = info
	}
	ms.mutex.Unlock()

	return ms.saveToSecret()
}

// AddMount adds or updates a mount point
func (ms *MountState) AddMount(mount *MountInfo) error {
	ms.mutex.Lock()
	key := getMountKey(mount.MntPath, mount.ClusterID)
	ms.mounts[key] = mount
	ms.mutex.Unlock()

	// Save to secret without holding the lock to avoid blocking
	return ms.saveToSecret()
}

// RemoveMount removes a mount point
func (ms *MountState) RemoveMount(mntPath, clusterID string) error {
	ms.mutex.Lock()
	key := getMountKey(mntPath, clusterID)
	delete(ms.mounts, key)
	ms.mutex.Unlock()

	// Save to secret without holding the lock to avoid blocking
	return ms.saveToSecret()
}

// IncrementRefCount increments reference count for a mount
func (ms *MountState) IncrementRefCount(mntPath, clusterID string) error {
	ms.mutex.Lock()
	key := getMountKey(mntPath, clusterID)
	mount, exists := ms.mounts[key]
	if !exists {
		ms.mutex.Unlock()
		return fmt.Errorf("mount not found: %s", key)
	}

	mount.RefCount++
	ms.mutex.Unlock()

	// Save to secret without holding the lock to avoid blocking
	return ms.saveToSecret()
}

// DecrementRefCount decrements reference count for a mount
func (ms *MountState) DecrementRefCount(mntPath, clusterID string) error {
	ms.mutex.Lock()

	key := getMountKey(mntPath, clusterID)
	mount, exists := ms.mounts[key]
	if !exists {
		ms.mutex.Unlock()
		return fmt.Errorf("mount not found: %s", key)
	}

	if mount.RefCount > 0 {
		mount.RefCount--
	}
	// Release the lock before persisting: saveToSecret acquires the same
	// mutex, so calling it while holding the lock deadlocks the node plugin.
	ms.mutex.Unlock()

	return ms.saveToSecret()
}

// AddStageVolume records a Stage-to-Unstage reference without changing the
// published ref-count/volumes projection.
func (ms *MountState) AddStageVolume(mntPath, clusterID, volumeID string) error {
	ms.mutex.Lock()
	key := getMountKey(mntPath, clusterID)
	mount, exists := ms.mounts[key]
	if !exists {
		ms.mutex.Unlock()
		return fmt.Errorf("mount not found: %s", key)
	}
	if containsVolume(mount.Volumes, volumeID) || containsVolume(mount.StageVolumes, volumeID) {
		ms.mutex.Unlock()
		return nil
	}
	mount.StageVolumes = append(mount.StageVolumes, volumeID)
	ms.mutex.Unlock()

	return ms.saveToSecret()
}

// AddVolume promotes a staged reference into the published volume list.
func (ms *MountState) AddVolume(mntPath, clusterID, volumeID string) error {
	ms.mutex.Lock()
	key := getMountKey(mntPath, clusterID)
	mount, exists := ms.mounts[key]
	if !exists {
		ms.mutex.Unlock()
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
		changed = true
	}
	ms.mutex.Unlock()

	if !changed {
		return nil
	}
	// Save to secret without holding the lock to avoid blocking
	return ms.saveToSecret()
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
	ms.mutex.Lock()
	key := getMountKey(mntPath, clusterID)
	mount, exists := ms.mounts[key]
	if !exists {
		ms.mutex.Unlock()
		return fmt.Errorf("mount not found: %s", key)
	}

	// Remove volume from list. Only adjust the reference count when the
	// volume was actually present, otherwise a repeated (idempotent)
	// NodeUnpublish/NodeUnstage call would keep decrementing the shared
	// mount's refcount and could stop a FUSE mount still in use.
	newVolumes, removedPublished := removeVolume(mount.Volumes, volumeID)
	newStaged, removedStaged := removeVolume(mount.StageVolumes, volumeID)
	if !removedPublished && !removedStaged {
		ms.mutex.Unlock()
		return nil
	}

	mount.Volumes = newVolumes
	mount.StageVolumes = newStaged
	mount.RefCount = len(newVolumes)
	ms.mutex.Unlock()

	// Save to secret without holding the lock to avoid blocking
	return ms.saveToSecret()
}

// UpdateFusePID updates FUSE process ID for a mount
func (ms *MountState) UpdateFusePID(mntPath, clusterID string, pid int) error {
	ms.mutex.Lock()

	key := getMountKey(mntPath, clusterID)
	mount, exists := ms.mounts[key]
	if !exists {
		ms.mutex.Unlock()
		return fmt.Errorf("mount not found: %s", key)
	}

	mount.FusePID = pid
	// Release the lock before persisting: saveToSecret acquires the same
	// mutex, so calling it while holding the lock deadlocks the node plugin.
	ms.mutex.Unlock()

	return ms.saveToSecret()
}
