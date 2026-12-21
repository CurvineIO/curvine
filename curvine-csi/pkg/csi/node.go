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
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/klog"
)

var (
	volumeCaps = []csi.VolumeCapability_AccessMode{
		{
			Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
		},
		{
			Mode: csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER,
		},
		{
			Mode: csi.VolumeCapability_AccessMode_MULTI_NODE_READER_ONLY,
		},
	}
)

type nodeService struct {
	nodeID      string
	fuseManager *FuseManager
	mountState  *MountState
	k8sClient   *K8sClient
	// Recovery seams; nil means the package implementations.
	mountedInTable func(string) (bool, error)
	lazyUnmount    func(string) error
	statPathFn     func(string) (os.FileInfo, error)
	mkdirAllFn     func(string, os.FileMode) error
	bindMountFn    func(context.Context, string, string, bool) error

	mountLocksMu sync.Mutex
	mountLocks   map[string]*sync.Mutex
	mountEpochs  map[string]uint64

	volumeLocks [targetLockStripeCount]sync.Mutex
}

const targetLockStripeCount = 256

func mountLifecycleKey(mntPath, clusterID string) string {
	return mntPath + "@" + clusterID
}

var _ csi.NodeServer = &nodeService{}

func (n *nodeService) lockMount(mntPath, clusterID string) func() {
	key := mountLifecycleKey(mntPath, clusterID)
	n.mountLocksMu.Lock()
	if n.mountLocks == nil {
		n.mountLocks = make(map[string]*sync.Mutex)
	}
	mu := n.mountLocks[key]
	if mu == nil {
		mu = &sync.Mutex{}
		n.mountLocks[key] = mu
	}
	n.mountLocksMu.Unlock()
	mu.Lock()
	return mu.Unlock
}

func lockStripe(key string) int {
	hash := uint32(2166136261)
	for i := 0; i < len(key); i++ {
		hash ^= uint32(key[i])
		hash *= 16777619
	}
	return int(hash % targetLockStripeCount)
}

func targetLockStripe(targetPath string) int {
	return lockStripe(targetPath)
}

func (n *nodeService) lockVolume(volumeID string) func() {
	// Stage and Unstage discovery must be serialized per volume from request
	// entry, including the first Stage ownership persistence window, so an
	// Unstage arriving during that write waits instead of acknowledging
	// cleanup before Stage commits and starts its daemon.
	mu := &n.volumeLocks[lockStripe(volumeID)]
	mu.Lock()
	return mu.Unlock
}

func (n *nodeService) getMountEpoch(mntPath, clusterID string) uint64 {
	key := mountLifecycleKey(mntPath, clusterID)
	n.mountLocksMu.Lock()
	defer n.mountLocksMu.Unlock()
	return n.mountEpochs[key]
}

func (n *nodeService) bumpMountEpoch(mntPath, clusterID string) {
	key := mountLifecycleKey(mntPath, clusterID)
	n.mountLocksMu.Lock()
	if n.mountEpochs == nil {
		n.mountEpochs = make(map[string]uint64)
	}
	n.mountEpochs[key]++
	n.mountLocksMu.Unlock()
}

func (n *nodeService) lockMountEpoch(ctx context.Context, mntPath, clusterID string, epoch uint64) (func(), error) {
	unlock := n.lockMount(mntPath, clusterID)
	if err := ctx.Err(); err != nil {
		unlock()
		return nil, status.FromContextError(err).Err()
	}
	if n.getMountEpoch(mntPath, clusterID) != epoch {
		unlock()
		return nil, status.Errorf(codes.Unavailable, "FUSE mount %s changed while publishing", mntPath)
	}
	return unlock, nil
}

func (n *nodeService) statPath(path string) (os.FileInfo, error) {
	if n.statPathFn != nil {
		return n.statPathFn(path)
	}
	return os.Stat(path)
}

func (n *nodeService) mkdirAllPath(path string, perm os.FileMode) error {
	if n.mkdirAllFn != nil {
		return n.mkdirAllFn(path, perm)
	}
	return os.MkdirAll(path, perm)
}

// ensureStageVolumeWithResume records stage ownership, or resumes a pending
// claimed teardown left by a failed last-reference rollback before retrying.
// It reports whether teardown side effects ran so callers can re-check mount
// liveness before continuing.
func (n *nodeService) ensureStageVolumeWithResume(info *MountInfo, volumeID string, claim bool) (bool, uint64, bool, error) {
	resumed := false
	var (
		added bool
		token uint64
		err   error
	)
	for attempt := 0; attempt < 2; attempt++ {
		added, token, err = n.mountState.ensureStageVolume(info, volumeID, claim)
		if !errors.Is(err, errMountTeardownActive) {
			return added, token, resumed, err
		}
		claimID, pending, claimErr := n.mountState.ClaimPendingTeardown(info.MntPath, info.ClusterID)
		if claimErr != nil {
			return false, 0, resumed, claimErr
		}
		if !pending {
			continue
		}
		if n.fuseManager == nil {
			return false, 0, resumed, errMountTeardownActive
		}
		if stopErr := n.fuseManager.StopFuseProcessFenced(info.MntPath, info.ClusterID, claimID); stopErr != nil {
			return false, 0, resumed, stopErr
		}
		resumed = true
	}
	return false, 0, resumed, err
}

// stageVolumeLocked ensures the shared FUSE mount is live and records the
// volume's stage reference. Callers must hold the per-mount lifecycle lock.
// It returns the ownership token captured for the staged reference.
func (n *nodeService) stageVolumeLocked(ctx context.Context, requestID, volumeID, masterAddrs, fsPathToMount string, fuseParams map[string]string, mntPath, clusterID, stagingPath string) (uint64, error) {
	if IsStaticVolumeID(volumeID) {
		validateCtx, cancel := context.WithTimeout(ctx, fuseValidateTimeout())
		defer cancel()
		if err := ValidateFuseParameters(validateCtx, masterAddrs, fsPathToMount, fuseParams); err != nil {
			klog.Errorf("RequestID: %s, validate-config failed for static PV: %v", requestID, err)
			return 0, StatusFromValidateConfigError(err)
		}
	}

	// Persist the Stage-to-Unstage ownership before spawning. Once a daemon is
	// running, an opaque static handle that was not recorded here cannot be
	// resolved by a later Unstage, which would leave the daemon behind. If a
	// failed last-reference rollback left a teardown claim, finish that teardown
	// first so the retried Stage can restage safely.
	_, token, _, err := n.ensureStageVolumeWithResume(&MountInfo{
		MntPath:     mntPath,
		FSPath:      fsPathToMount,
		MasterAddrs: masterAddrs,
		ClusterID:   clusterID,
	}, volumeID, true)
	if err != nil {
		klog.Errorf("RequestID: %s, Failed to record stage volume reference: %v", requestID, err)
		return 0, status.Errorf(codes.Unavailable, "Failed to record stage volume reference: %v", err)
	}
	n.bumpMountEpoch(mntPath, clusterID)

	// Ensure a healthy FUSE process serves this mount key. StartFuseProcess
	// verifies the live process, mount table and connection before reusing the
	// mount, adopts a SIGUSR1 hot-restart successor, and restages a dead mount.
	// It also validates the persisted stage ownership before recording runtime
	// state so a paused Stage cannot recreate a mount another instance unstaged.
	klog.Infof("RequestID: %s, Ensuring FUSE process for cluster: %s, mounting curvine path: %s to: %s",
		requestID, clusterID, fsPathToMount, mntPath)
	if err := n.fuseManager.StartFuseProcess(ctx, mntPath, clusterID, masterAddrs, fsPathToMount, fuseParams, stageOwnership{volumeID: volumeID, token: token}); err != nil {
		klog.Errorf("RequestID: %s, Failed to start FUSE process: %v", requestID, err)
		return 0, status.Errorf(codes.Unavailable, "Failed to start FUSE process: %v", err)
	}

	// The implicit Publish-to-Stage path passes the FUSE root as stagingPath;
	// StartFuseProcess already prepared it and recreating it here could block on
	// a stalled daemon while the per-mount lifecycle lock is held.
	if stagingPath != mntPath {
		if err := n.mkdirAllPath(stagingPath, 0750); err != nil {
			klog.Errorf("RequestID: %s, Failed to create staging directory at %s: %v", requestID, stagingPath, err)
			return 0, status.Errorf(codes.Internal, "Failed to create staging directory at %s: %v", stagingPath, err)
		}
	}
	return token, nil
}

func newNodeService(nodeID string) (*nodeService, error) {
	// Initialize Kubernetes client
	kubernetesNamespace := os.Getenv("KUBERNETES_NAMESPACE")
	if kubernetesNamespace == "" {
		kubernetesNamespace = "curvine"
	}
	k8sClient, err := NewK8sClient(kubernetesNamespace, nodeID)
	if err != nil {
		return nil, fmt.Errorf("failed to create k8s client: %v", err)
	}

	// Initialize mount state
	mountState, err := NewMountState(k8sClient)
	if err != nil {
		return nil, fmt.Errorf("failed to create mount state: %v", err)
	}

	// Embedded mode runs the FUSE daemon inside this container, so every PID
	// a previous plugin persisted is meaningless here (and may name an
	// unrelated process after PID reuse). Zeroing them routes publish through
	// staging, which restages a mount whose daemon is gone.
	if err := mountState.InvalidateFusePIDs(); err != nil {
		klog.Warningf("Failed to persist invalidated FUSE PIDs: %v", err)
	}

	// Initialize FUSE manager
	fuseManager := NewFuseManager(mountState)

	return &nodeService{
		nodeID:      nodeID,
		fuseManager: fuseManager,
		mountState:  mountState,
		k8sClient:   k8sClient,
	}, nil
}

func (n *nodeService) NodeStageVolume(ctx context.Context, request *csi.NodeStageVolumeRequest) (*csi.NodeStageVolumeResponse, error) {
	requestID := generateRequestID()
	klog.Infof("RequestID: %s, NodeStageVolume called with request: %+v", requestID, request)

	volumeID := request.GetVolumeId()
	if len(volumeID) == 0 {
		klog.Errorf("RequestID: %s, Volume ID not provided in NodeStageVolume request", requestID)
		return nil, status.Error(codes.InvalidArgument, "Volume ID not provided")
	}
	stagingTargetPath := request.GetStagingTargetPath()
	if len(stagingTargetPath) == 0 {
		klog.Errorf("RequestID: %s, Staging target path not provided in NodeStageVolume request", requestID)
		return nil, status.Error(codes.InvalidArgument, "Staging target path not provided")
	}

	volumeUnlock := n.lockVolume(volumeID)
	defer volumeUnlock()

	// Get VolumeContext and PublishContext
	volumeContext := request.GetVolumeContext()
	if volumeContext == nil {
		volumeContext = make(map[string]string)
	}

	publishContext := request.GetPublishContext()
	if publishContext == nil {
		publishContext = make(map[string]string)
	}

	if err := RejectDisallowedVolumeParameters(volumeContext, publishContext, requestID); err != nil {
		return nil, err
	}

	// Get required parameters
	masterAddrs := volumeContext["master-addrs"]
	if masterAddrs == "" {
		masterAddrs = publishContext["master-addrs"]
	}
	if masterAddrs == "" {
		klog.Errorf("RequestID: %s, master-addrs not found in volume context or publish context", requestID)
		return nil, status.Error(codes.InvalidArgument, "master-addrs parameter is required")
	}

	// Get fs-path from VolumeContext or PublishContext (used for FUSE mount)
	// If not specified, default to root path "/"
	fsPathToMount := volumeContext["fs-path"]
	if fsPathToMount == "" {
		fsPathToMount = publishContext["fs-path"]
	}
	if fsPathToMount == "" {
		fsPathToMount = "/"
		klog.Infof("RequestID: %s, fs-path not specified, using default root path: /", requestID)
	} else {
		klog.Infof("RequestID: %s, Using fs-path from context: %s", requestID, fsPathToMount)
	}
	fsPathToMount, err := NormalizeCurvinePath(fsPathToMount)
	if err != nil {
		klog.Errorf("RequestID: %s, Invalid fs-path: %v", requestID, err)
		return nil, status.Errorf(codes.InvalidArgument, "invalid fs-path: %v", err)
	}

	// Validate the volume sub-path before starting any FUSE process so a bad PV
	// cannot cause a mount to be created for a path outside fs-path.
	curvinePath := volumeContext["curvine-path"]
	if curvinePath == "" {
		curvinePath = publishContext["curvine-path"]
	}
	if curvinePath != "" {
		normalizedCurvinePath, err := NormalizeCurvinePath(curvinePath)
		if err != nil {
			klog.Errorf("RequestID: %s, Invalid curvine-path: %v", requestID, err)
			return nil, status.Errorf(codes.InvalidArgument, "invalid curvine-path: %v", err)
		}
		if _, err := CurvineSubPath(fsPathToMount, normalizedCurvinePath); err != nil {
			klog.Errorf("RequestID: %s, curvine-path %s is not within fs-path %s: %v",
				requestID, normalizedCurvinePath, fsPathToMount, err)
			return nil, status.Errorf(codes.InvalidArgument,
				"curvine-path %s does not match fs-path %s: %v", normalizedCurvinePath, fsPathToMount, err)
		}
	}

	// Generate cluster-id from master-addrs
	clusterID := GenerateClusterID(masterAddrs)

	// Collect FUSE parameters from VolumeContext or PublishContext
	fuseParams := CollectPassthroughParams(volumeContext, publishContext)

	// Generate mnt-path based on mount-key (master-addrs + fs-path + fuse-params)
	// Including fuse params ensures that StorageClasses with the same cluster endpoint
	// and fs-path but different FUSE parameters each get their own mount point and FUSE process.
	mountKey := GenerateMountKeyWithFuseParams(masterAddrs, fsPathToMount, fuseParams)
	mntPath := ComputeFuseMntPath(mountKey)
	klog.Infof("RequestID: %s, Generated mnt-path: %s (mount-key: %s, cluster-id: %s, master-addrs: %s, fs-path: %s)",
		requestID, mntPath, mountKey, clusterID, masterAddrs, fsPathToMount)

	unlock := n.lockMount(mntPath, clusterID)
	defer unlock()
	if _, err := n.stageVolumeLocked(ctx, requestID, volumeID, masterAddrs, fsPathToMount, fuseParams, mntPath, clusterID, stagingTargetPath); err != nil {
		return nil, err
	}

	klog.Infof("RequestID: %s, Successfully staged volume: %s", requestID, volumeID)
	return &csi.NodeStageVolumeResponse{}, nil
}

// NodeUnstageVolume is called by the CO when a workload that was using the specified volume is being moved to a different node.
func (n *nodeService) NodeUnstageVolume(ctx context.Context, request *csi.NodeUnstageVolumeRequest) (*csi.NodeUnstageVolumeResponse, error) {
	requestID := generateRequestID()
	klog.Infof("RequestID: %s, NodeUnstageVolume called with request: %+v", requestID, request)

	volumeID := request.GetVolumeId()
	if len(volumeID) == 0 {
		klog.Errorf("RequestID: %s, Volume ID not provided in NodeUnstageVolume request", requestID)
		return nil, status.Error(codes.InvalidArgument, "Volume ID not provided")
	}

	volumeUnlock := n.lockVolume(volumeID)
	defer volumeUnlock()

	// Another CSI instance may have staged an opaque static volume after this
	// instance loaded its cache. Resolve ownership from the latest Secret before
	// treating the volume as unregistered, and fail closed when the read fails.
	if err := n.mountState.RefreshMountsFromSecret(); err != nil {
		klog.Errorf("RequestID: %s, Failed to refresh mount state before unstage: %v", requestID, err)
		return nil, status.Errorf(codes.Unavailable, "Failed to refresh mount state: %v", err)
	}

	// Locate this volume's mount precisely before consulting the handle format.
	// Static PVs use opaque handles, and a registered stage/publish reference is
	// the authoritative ownership record. A cluster can also have several mounts
	// (different fs-path or FUSE parameters), so picking the first by cluster-id
	// can select another mount and leave this volume's FUSE and state behind.
	mountInfo, exists := n.mountState.FindMountForVolume(volumeID)
	var components *VolumeHandleComponents
	if !exists {
		var parseErr error
		components, parseErr = ParseVolumeHandle(volumeID)
		if parseErr != nil {
			// Non-structured volumeHandle with no registered mount: nothing to clean.
			klog.Warningf("RequestID: %s, Failed to parse volumeHandle and volume is not registered: %v", requestID, parseErr)
			return &csi.NodeUnstageVolumeResponse{}, nil
		}
		matches := n.mountState.FindMountsByClusterIDAndFSPath(components.ClusterID, components.FSPath)
		if len(matches) == 1 {
			mountInfo, exists = matches[0], true
		} else if len(matches) > 1 {
			klog.Warningf("RequestID: %s, Multiple mounts match cluster-id %s and fs-path %s, but volume %s is not registered on any; skipping",
				requestID, components.ClusterID, components.FSPath, volumeID)
			return &csi.NodeUnstageVolumeResponse{}, nil
		}
	}
	if !exists {
		clusterID := ""
		if components != nil {
			clusterID = components.ClusterID
		}
		klog.Warningf("RequestID: %s, Mount info not found for volume %s (cluster-id %s), skipping cleanup",
			requestID, volumeID, clusterID)
		return &csi.NodeUnstageVolumeResponse{}, nil
	}
	mntPath := mountInfo.MntPath
	clusterID := mountInfo.ClusterID
	if clusterID == "" && components != nil {
		clusterID = components.ClusterID
	}
	if mntPath == "" {
		klog.Warningf("RequestID: %s, mnt-path not found in mount state, skipping cleanup", requestID)
		return &csi.NodeUnstageVolumeResponse{}, nil
	}

	unlock := n.lockMount(mntPath, clusterID)
	defer unlock()

	// Release this volume's reference. For the last reference the persisted
	// entry is kept until teardown succeeds, so a retried Unstage can still
	// resolve an opaque static handle.
	cleanup, teardownClaim, err := n.mountState.ReleaseVolumeForTeardown(mntPath, clusterID, volumeID)
	if err != nil {
		klog.Errorf("RequestID: %s, Failed to release volume reference: %v", requestID, err)
		return nil, status.Errorf(codes.Unavailable, "Failed to release volume reference: %v", err)
	}

	// Advance the mount generation after every successful release, including
	// shared mounts, so a stalled publish cannot restore a released volume
	// reference on the same mount generation.
	n.bumpMountEpoch(mntPath, clusterID)

	if cleanup {
		// No more published or staged volumes use this mount; stop FUSE process.
		// Cleanup failures must reach kubelet so it retries instead of leaking
		// the mount and its ownership record.
		klog.Infof("RequestID: %s, No more volumes using mount point %s@%s, stopping FUSE process",
			requestID, mntPath, clusterID)
		if err := n.fuseManager.StopFuseProcessFenced(mntPath, clusterID, teardownClaim); err != nil {
			klog.Errorf("RequestID: %s, Failed to stop FUSE process: %v", requestID, err)
			return nil, status.Errorf(codes.Unavailable, "Failed to stop FUSE process: %v", err)
		}
	}

	klog.Infof("RequestID: %s, Successfully unstaged volume: %s", requestID, volumeID)
	return &csi.NodeUnstageVolumeResponse{}, nil
}

// NodePublishVolume mounts the volume on the node.
func (n *nodeService) NodePublishVolume(ctx context.Context, request *csi.NodePublishVolumeRequest) (*csi.NodePublishVolumeResponse, error) {
	requestID := generateRequestID()
	klog.Infof("RequestID: %s, NodePublishVolume called with request: %+v", requestID, request)

	volumeID := request.GetVolumeId()
	if len(volumeID) == 0 {
		klog.Errorf("RequestID: %s, Volume ID not provided in NodePublishVolume request", requestID)
		return nil, status.Error(codes.InvalidArgument, "Volume ID not provided")
	}

	// Validate basic request parameters
	targetPath := request.GetTargetPath()
	if len(targetPath) == 0 {
		klog.Errorf("RequestID: %s, Target path not provided for volume ID: %s", requestID, volumeID)
		return nil, status.Error(codes.InvalidArgument, "Target path not provided")
	}

	if request.GetVolumeCapability() == nil {
		klog.Errorf("RequestID: %s, Volume capability not provided for volume ID: %s", requestID, volumeID)
		return nil, status.Error(codes.InvalidArgument, "Volume capability not provided")
	}

	if !isValidVolumeCapabilities([]*csi.VolumeCapability{request.GetVolumeCapability()}) {
		klog.Errorf("RequestID: %s, Volume capability not supported for volume ID: %s, capability: %+v",
			requestID, volumeID, request.GetVolumeCapability())
		return nil, status.Error(codes.InvalidArgument, "Volume capability not supported")
	}

	// Get VolumeContext and PublishContext
	volumeContext := request.GetVolumeContext()
	if volumeContext == nil {
		volumeContext = make(map[string]string)
	}

	publishContext := request.GetPublishContext()
	if publishContext == nil {
		publishContext = make(map[string]string)
	}

	// Get required parameters
	masterAddrs := volumeContext["master-addrs"]
	if masterAddrs == "" {
		masterAddrs = publishContext["master-addrs"]
	}
	if masterAddrs == "" {
		klog.Errorf("RequestID: %s, master-addrs not found in volume context or publish context", requestID)
		return nil, status.Error(codes.InvalidArgument, "master-addrs parameter is required")
	}

	// Get curvine-path
	curvinePath := volumeContext["curvine-path"]
	if curvinePath == "" {
		curvinePath = publishContext["curvine-path"]
	}
	if curvinePath == "" {
		klog.Errorf("RequestID: %s, curvine-path not found in volume context or publish context", requestID)
		return nil, status.Error(codes.InvalidArgument, "curvine-path parameter is required")
	}
	// Static PVs bypass StorageClass parameter validation, so the node plugin
	// must validate the path itself before any host path is derived from it.
	curvinePath, err := NormalizeCurvinePath(curvinePath)
	if err != nil {
		klog.Errorf("RequestID: %s, Invalid curvine-path: %v", requestID, err)
		return nil, status.Errorf(codes.InvalidArgument, "invalid curvine-path: %v", err)
	}

	// Get fs-path from VolumeContext or PublishContext (used for mnt-path generation)
	// If not specified, default to root path "/"
	fsPath := volumeContext["fs-path"]
	if fsPath == "" {
		fsPath = publishContext["fs-path"]
	}
	if fsPath == "" {
		fsPath = "/"
	}
	fsPath, err = NormalizeCurvinePath(fsPath)
	if err != nil {
		klog.Errorf("RequestID: %s, Invalid fs-path: %v", requestID, err)
		return nil, status.Errorf(codes.InvalidArgument, "invalid fs-path: %v", err)
	}

	// Generate cluster-id and mnt-path (same as NodeStageVolume)
	clusterID := GenerateClusterID(masterAddrs)
	fuseParams := CollectPassthroughParams(volumeContext, publishContext)
	mountKey := GenerateMountKeyWithFuseParams(masterAddrs, fsPath, fuseParams)
	mntPath := ComputeFuseMntPath(mountKey)

	// Ensure shared mount point is ready (call NodeStageVolume logic if needed)
	klog.Infof("RequestID: %s, Checking mount state for mntPath: %s, clusterID: %s, curvine-path: %s",
		requestID, mntPath, clusterID, curvinePath)
	mountInfo, exists := n.mountState.GetMount(mntPath, clusterID)
	if !exists || mountInfo.FusePID == 0 {
		klog.Infof("RequestID: %s, Mount state not found or FUSE PID is 0, need to stage volume", requestID)
		// Need to stage the volume first
		// Merge volumeContext into publishContext for NodeStageVolume
		mergedPublishContext := make(map[string]string)
		for k, v := range publishContext {
			mergedPublishContext[k] = v
		}
		for k, v := range volumeContext {
			if _, exists := mergedPublishContext[k]; !exists {
				mergedPublishContext[k] = v
			}
		}
		stageReq := &csi.NodeStageVolumeRequest{
			VolumeId:          volumeID,
			StagingTargetPath: mntPath,
			PublishContext:    mergedPublishContext,
			VolumeContext:     volumeContext,
		}
		klog.Infof("RequestID: %s, Calling NodeStageVolume from NodePublishVolume", requestID)
		if _, err := n.NodeStageVolume(ctx, stageReq); err != nil {
			klog.Errorf("RequestID: %s, Failed to stage volume: %v", requestID, err)
			return nil, status.Errorf(codes.Internal, "Failed to stage volume: %v", err)
		}
		klog.Infof("RequestID: %s, NodeStageVolume completed successfully", requestID)
	} else {
		klog.Infof("RequestID: %s, Mount state exists, FUSE PID: %d", requestID, mountInfo.FusePID)
	}

	// Calculate host sub-path based on fs-path.
	// fs-path and curvine-path were validated and normalised above; the
	// containment check uses path components, so "/data" and "/database" are
	// not treated as parent/child.
	relativePath, err := CurvineSubPath(fsPath, curvinePath)
	if err != nil {
		klog.Errorf("RequestID: %s, curvine-path %s is not within fs-path %s: %v",
			requestID, curvinePath, fsPath, err)
		return nil, status.Errorf(codes.InvalidArgument,
			"curvine-path %s does not match fs-path %s: %v", curvinePath, fsPath, err)
	}
	hostSubPath, err := JoinMountSubPath(mntPath, relativePath)
	if err != nil {
		klog.Errorf("RequestID: %s, Refusing mount sub-path: %v", requestID, err)
		return nil, status.Errorf(codes.Internal, "invalid mount sub-path: %v", err)
	}
	klog.Infof("RequestID: %s, Calculated host sub-path: %s (mnt-path: %s, fs-path: %s, curvine-path: %s)",
		requestID, hostSubPath, mntPath, fsPath, curvinePath)

	// Check if sub-path exists (should be created by Controller in remote storage)
	klog.Infof("RequestID: %s, Checking if sub-path exists: %s", requestID, hostSubPath)
	if _, err := os.Stat(hostSubPath); os.IsNotExist(err) {
		// Sub-path not found - Controller may have failed to create it, or FUSE hasn't synced yet
		klog.Warningf("RequestID: %s, Sub-path %s not found in FUSE mount point. "+
			"This may indicate Controller CreateVolume failed. "+
			"Attempting to create through FUSE as fallback...", requestID, hostSubPath)

		// Try to create through FUSE (will create in remote storage)
		if err := os.MkdirAll(hostSubPath, 0750); err != nil {
			klog.Errorf("RequestID: %s, Failed to create sub-path %s through FUSE: %v",
				requestID, hostSubPath, err)
			return nil, status.Errorf(codes.Internal,
				"Sub-path not found and failed to create through FUSE: %v. "+
					"Please check if Controller CreateVolume succeeded.", err)
		}
		klog.Infof("RequestID: %s, Sub-path created through FUSE (fallback): %s", requestID, hostSubPath)
	} else if err != nil {
		// Other error (permission, etc.)
		klog.Errorf("RequestID: %s, Failed to stat sub-path %s: %v", requestID, hostSubPath, err)
		return nil, status.Errorf(codes.Internal, "Failed to access sub-path: %v", err)
	} else {
		// Sub-path exists (created by Controller as expected)
		klog.Infof("RequestID: %s, Sub-path already exists (created by Controller): %s",
			requestID, hostSubPath)
	}

	// Ensure target path exists
	klog.Infof("RequestID: %s, Creating target path: %s", requestID, targetPath)
	if err := os.MkdirAll(targetPath, 0750); err != nil {
		klog.Errorf("RequestID: %s, Failed to create target path %s: %v", requestID, targetPath, err)
		return nil, status.Errorf(codes.Internal, "Failed to create target path: %v", err)
	}
	klog.Infof("RequestID: %s, Target path created successfully", requestID)

	// Bind mount sub-path to target path
	klog.Infof("RequestID: %s, Bind mounting %s to %s", requestID, hostSubPath, targetPath)
	readOnly := IsReadOnlyRequest(request)
	if err := BindMount(hostSubPath, targetPath, readOnly); err != nil {
		klog.Errorf("RequestID: %s, %v", requestID, err)
		return nil, status.Errorf(codes.Internal, "Failed to bind mount: %v", err)
	}
	klog.Infof("RequestID: %s, Bound %s at %s (readOnly=%v)", requestID, hostSubPath, targetPath, readOnly)

	// Add volume to mount state and increment reference count (async to avoid blocking)
	klog.Infof("RequestID: %s, Updating mount state for volume", requestID)
	go func() {
		if err := n.mountState.AddVolume(mntPath, clusterID, volumeID); err != nil {
			klog.Warningf("RequestID: %s, Failed to update mount state: %v", requestID, err)
		} else {
			klog.Infof("RequestID: %s, Mount state updated successfully", requestID)
		}
	}()

	klog.Infof("RequestID: %s, Successfully published volume %s at %s", requestID, volumeID, targetPath)
	return &csi.NodePublishVolumeResponse{}, nil
}

// NodeUnpublishVolume unmount the volume from the target path
func (n *nodeService) NodeUnpublishVolume(ctx context.Context, request *csi.NodeUnpublishVolumeRequest) (*csi.NodeUnpublishVolumeResponse, error) {
	requestID := generateRequestID()
	klog.Infof("RequestID: %s, NodeUnpublishVolume called with request: %+v", requestID, request)

	volumeID := request.GetVolumeId()
	if len(volumeID) == 0 {
		klog.Errorf("RequestID: %s, Volume ID not provided in NodeUnpublishVolume request", requestID)
		return nil, status.Error(codes.InvalidArgument, "Volume ID not provided")
	}

	target := request.GetTargetPath()
	if len(target) == 0 {
		klog.Errorf("RequestID: %s, Target path not provided for volume ID: %s", requestID, volumeID)
		return nil, status.Error(codes.InvalidArgument, "Target path not provided")
	}

	// Decide mounted-ness from the mount table, never from stat/mountpoint:
	// a bind target whose FUSE daemon died returns ENOTCONN to stat, and
	// mountpoint(1) then reports "not a mount point" for a mount that is still
	// attached. That leaves the pod Terminating with the dead mount in place.
	mountedInTable := n.mountedInTable
	if mountedInTable == nil {
		mountedInTable = mountTableHas
	}
	lazyUnmount := n.lazyUnmount
	if lazyUnmount == nil {
		lazyUnmount = umountLazy
	}
	mounted, err := mountedInTable(target)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "Failed to inspect mount table for %s: %v", target, err)
	}
	if !mounted {
		klog.Infof("RequestID: %s, Target path %s is not in the mount table, treating as already unmounted", requestID, target)
	} else {
		klog.Infof("RequestID: %s, Unmounting volume %s from %s", requestID, volumeID, target)
		if err := lazyUnmount(target); err != nil {
			klog.Errorf("RequestID: %s, Failed to unmount volume %s from %s: %v", requestID, volumeID, target, err)
			return nil, status.Errorf(codes.Internal, "Failed to unmount volume %s from %s: %v", volumeID, target, err)
		}
	}
	// NodeUnpublishVolume is scoped to a single target path. The volume-level
	// reference is owned by NodeStageVolume and must only be released in
	// NodeUnstageVolume: the same volume may be published to several target
	// paths on this node, and releasing the shared mount here would stop a
	// FUSE mount that other pods are still using.
	klog.Infof("RequestID: %s, Successfully unpublished volume %s from %s", requestID, volumeID, target)
	return &csi.NodeUnpublishVolumeResponse{}, nil
}

// NodeGetVolumeStats get the volume stats
func (n *nodeService) NodeGetVolumeStats(ctx context.Context, request *csi.NodeGetVolumeStatsRequest) (*csi.NodeGetVolumeStatsResponse, error) {
	// Generate request ID for log tracking
	requestID := generateRequestID()
	klog.Infof("RequestID: %s, NodeGetVolumeStats called with request: %+v", requestID, request)
	return nil, status.Error(codes.Unimplemented, "NodeGetVolumeStats not implemented")
}

// NodeExpandVolume expand the volume
func (n *nodeService) NodeExpandVolume(ctx context.Context, request *csi.NodeExpandVolumeRequest) (*csi.NodeExpandVolumeResponse, error) {
	// Generate request ID for log tracking
	requestID := generateRequestID()
	klog.Infof("RequestID: %s, NodeExpandVolume called with request: %+v", requestID, request)
	return nil, status.Error(codes.Unimplemented, "NodeExpandVolume not implemented")
}

// NodeGetCapabilities get the node capabilities
func (n *nodeService) NodeGetCapabilities(ctx context.Context, request *csi.NodeGetCapabilitiesRequest) (*csi.NodeGetCapabilitiesResponse, error) {
	// Generate request ID for log tracking
	requestID := generateRequestID()
	klog.Infof("RequestID: %s, NodeGetCapabilities called with request: %+v", requestID, request)

	// According to CSI spec v1.8.0, need to return node capabilities
	// Here we declare support for STAGE_UNSTAGE_VOLUME capability, indicating support for NodeStageVolume and NodeUnstageVolume methods
	capabilities := []*csi.NodeServiceCapability{
		{
			Type: &csi.NodeServiceCapability_Rpc{
				Rpc: &csi.NodeServiceCapability_RPC{
					Type: csi.NodeServiceCapability_RPC_STAGE_UNSTAGE_VOLUME,
				},
			},
		},
	}

	response := &csi.NodeGetCapabilitiesResponse{
		Capabilities: capabilities,
	}

	klog.Infof("RequestID: %s, NodeGetCapabilities returning capabilities: %+v", requestID, response)
	return response, nil
}

// NodeGetInfo get the node info
func (n *nodeService) NodeGetInfo(ctx context.Context, request *csi.NodeGetInfoRequest) (*csi.NodeGetInfoResponse, error) {
	// Generate request ID for log tracking
	requestID := generateRequestID()
	klog.Infof("RequestID: %s, NodeGetInfo called with request: %+v", requestID, request)

	// According to CSI spec v1.8.0, node_id field in NodeGetInfoResponse is required
	// Other fields like max_volumes_per_node and accessible_topology are optional
	response := &csi.NodeGetInfoResponse{
		NodeId: n.nodeID,
		// Can set maximum number of volumes node can publish, if not set or zero, CO will decide how many volumes can be published
		// MaxVolumesPerNode: 0,
		// Can set node topology info, if not set, CO will assume this node can access all volumes
		// AccessibleTopology: nil,
	}

	klog.Infof("RequestID: %s, NodeGetInfo returning: %+v", requestID, response)
	return response, nil
}

func isValidVolumeCapabilities(volCaps []*csi.VolumeCapability) bool {
	hasSupport := func(cap *csi.VolumeCapability) bool {
		for _, c := range volumeCaps {
			if c.GetMode() == cap.AccessMode.GetMode() {
				return true
			}
		}
		return false
	}

	foundAll := true
	for _, c := range volCaps {
		if !hasSupport(c) {
			foundAll = false
		}
	}
	return foundAll
}

// getCurvinePath determines the curvine filesystem path to mount
func getCurvinePath(publishContext, volumeContext map[string]string, volumeID, requestID string) string {
	// First try to get curvinePath from publishContext
	if curvinePath := publishContext["curvinePath"]; curvinePath != "" {
		klog.Infof("RequestID: %s, Using curvinePath from publishContext: %s", requestID, curvinePath)
		return curvinePath
	}

	// If not in publishContext, try to get from volumeContext
	if curvinePath := volumeContext["curvinePath"]; curvinePath != "" {
		klog.Infof("RequestID: %s, Using curvinePath from volumeContext: %s", requestID, curvinePath)
		return curvinePath
	}

	// If neither exists, use volumeID as curvinePath
	klog.Infof("RequestID: %s, curvinePath not found in contexts, using volumeID as curvinePath: %s", requestID, volumeID)
	return volumeID
}

// buildMountOptions constructs mount options from the request
func buildMountOptions(request *csi.NodePublishVolumeRequest, requestID string) string {
	var mountFlags []string
	volCap := request.GetVolumeCapability()

	// Add mount flags from volume capability
	if m := volCap.GetMount(); m != nil {
		mountFlags = append(mountFlags, m.MountFlags...)
	}

	// Check if volume should be mounted as read-only
	readOnly := request.GetReadonly() ||
		volCap.AccessMode.GetMode() == csi.VolumeCapability_AccessMode_MULTI_NODE_READER_ONLY

	if readOnly {
		mountFlags = append(mountFlags, "ro")
		klog.Infof("RequestID: %s, Volume will be mounted as read-only", requestID)
	} else {
		klog.Infof("RequestID: %s, Volume will be mounted as read-write", requestID)
	}

	// Format mount options as command line arguments
	if len(mountFlags) > 0 {
		return "-o " + strings.Join(mountFlags, ",")
	}
	return ""
}
