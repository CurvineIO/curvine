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
	"sync"
	"time"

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
	// targetBindMatchesFn overrides detection of an already-published target.
	targetBindMatchesFn func(targetPath, mntPath, expectedRoot string, readOnly bool) (bool, error)
	beforeTargetLockFn  func(targetPath string)
	statPathFn          func(string) (os.FileInfo, error)
	mkdirAllFn          func(string, os.FileMode) error
	bindMountFn         func(context.Context, string, string, bool) error
	subPathTimeout      time.Duration

	mountLocksMu sync.Mutex
	mountLocks   map[string]*sync.Mutex
	mountEpochs  map[string]uint64

	subPathOpsMu sync.Mutex
	subPathOps   map[subPathOpKey]*subPathOpCall

	targetLocks [targetLockStripeCount]sync.Mutex
	volumeLocks [targetLockStripeCount]sync.Mutex
}

const targetLockStripeCount = 256

type subPathOpKey struct {
	operation  string
	mountKey   string
	generation uint64
	path       string
}

type subPathOpCall struct {
	done chan struct{}
	err  error
}

type publishMountState struct {
	epoch                uint64
	connectionGeneration uint64
	pendingStageAdded    bool
	pendingStageToken    uint64
}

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

func (n *nodeService) lockTarget(targetPath string) func() {
	// Pod target paths churn for the process lifetime, so a keyed map would
	// retain every path ever published. Fixed stripes bound memory and still
	// serialize operations on the same target.
	mu := &n.targetLocks[targetLockStripe(targetPath)]
	mu.Lock()
	return mu.Unlock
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

func (n *nodeService) bindMountPath(ctx context.Context, source, target string, readOnly bool) error {
	if n.bindMountFn != nil {
		return n.bindMountFn(ctx, source, target, readOnly)
	}
	return BindMountContext(ctx, source, target, readOnly)
}

func (n *nodeService) rollbackTargetPath(requestID, targetPath string) {
	lazyUnmount := n.lazyUnmount
	if lazyUnmount == nil {
		lazyUnmount = umountLazy
	}
	if err := lazyUnmount(targetPath); err != nil {
		klog.Warningf("RequestID: %s, Failed to roll back bind mount at %s: %v", requestID, targetPath, err)
	}
}

func publishContextError(ctx context.Context, requestID, phase string) error {
	if err := ctx.Err(); err != nil {
		klog.Errorf("RequestID: %s, NodePublishVolume canceled during %s: %v", requestID, phase, err)
		return status.FromContextError(err).Err()
	}
	return nil
}

var errSubPathOperationTimeout = errors.New("FUSE sub-path operation timed out")

// runSubPathOp bounds a potentially blocking FUSE metadata operation so a
// stalled daemon cannot keep a publish request parked forever. Pending work is
// shared per FUSE connection generation, path, and operation and stays
// registered until it actually finishes, so retries do not accumulate blocked
// goroutines while a replacement connection cannot reuse stale results.
func (n *nodeService) runSubPathOp(ctx context.Context, mountKey string, generation uint64, operation, path string, op func() error) error {
	key := subPathOpKey{operation: operation, mountKey: mountKey, generation: generation, path: path}
	n.subPathOpsMu.Lock()
	if n.subPathOps == nil {
		n.subPathOps = make(map[subPathOpKey]*subPathOpCall)
	}
	call, ok := n.subPathOps[key]
	if !ok {
		call = &subPathOpCall{done: make(chan struct{})}
		n.subPathOps[key] = call
		go func() {
			call.err = op()
			n.subPathOpsMu.Lock()
			delete(n.subPathOps, key)
			n.subPathOpsMu.Unlock()
			close(call.done)
		}()
	}
	n.subPathOpsMu.Unlock()

	timeout := n.subPathTimeout
	if timeout <= 0 {
		timeout = fuseProbeTimeout
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-call.done:
		return call.err
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return errSubPathOperationTimeout
	}
}

// stageVolumeLocked ensures the shared FUSE mount is live and records the
// volume's stage reference. Callers must hold the per-mount lifecycle lock.
func (n *nodeService) stageVolumeLocked(ctx context.Context, requestID, volumeID, masterAddrs, fsPathToMount string, fuseParams map[string]string, mntPath, clusterID, stagingPath string) error {
	if IsStaticVolumeID(volumeID) {
		validateCtx, cancel := context.WithTimeout(ctx, fuseValidateTimeout())
		defer cancel()
		if err := ValidateFuseParameters(validateCtx, masterAddrs, fsPathToMount, fuseParams); err != nil {
			klog.Errorf("RequestID: %s, validate-config failed for static PV: %v", requestID, err)
			return StatusFromValidateConfigError(err)
		}
	}

	// Persist the Stage-to-Unstage ownership before spawning. Once a daemon is
	// running, an opaque static handle that was not recorded here cannot be
	// resolved by a later Unstage, which would leave the daemon behind.
	if err := n.mountState.EnsureStageVolume(&MountInfo{
		MntPath:     mntPath,
		FSPath:      fsPathToMount,
		MasterAddrs: masterAddrs,
		ClusterID:   clusterID,
	}, volumeID); err != nil {
		klog.Errorf("RequestID: %s, Failed to record stage volume reference: %v", requestID, err)
		return status.Errorf(codes.Unavailable, "Failed to record stage volume reference: %v", err)
	}
	n.bumpMountEpoch(mntPath, clusterID)

	// Ensure a healthy FUSE process serves this mount key. StartFuseProcess
	// verifies the live process, mount table and connection before reusing the
	// mount, adopts a SIGUSR1 hot-restart successor, and restages a dead mount.
	klog.Infof("RequestID: %s, Ensuring FUSE process for cluster: %s, mounting curvine path: %s to: %s",
		requestID, clusterID, fsPathToMount, mntPath)
	if err := n.fuseManager.StartFuseProcess(ctx, mntPath, clusterID, masterAddrs, fsPathToMount, fuseParams); err != nil {
		klog.Errorf("RequestID: %s, Failed to start FUSE process: %v", requestID, err)
		return status.Errorf(codes.Unavailable, "Failed to start FUSE process: %v", err)
	}

	// The implicit Publish-to-Stage path passes the FUSE root as stagingPath;
	// StartFuseProcess already prepared it and recreating it here could block on
	// a stalled daemon while the per-mount lifecycle lock is held.
	if stagingPath != mntPath {
		if err := n.mkdirAllPath(stagingPath, 0750); err != nil {
			klog.Errorf("RequestID: %s, Failed to create staging directory at %s: %v", requestID, stagingPath, err)
			return status.Errorf(codes.Internal, "Failed to create staging directory at %s: %v", stagingPath, err)
		}
	}
	return nil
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

// Two ways use curvine
// 1. curvine path -> node staging path -> pod target path
// 2. curvine path -> pod target path
// NodeStageVolume is called by the CO when a workload that wants to use the specified volume is placed (scheduled) on a node.
func (n *nodeService) NodeStageVolume(ctx context.Context, request *csi.NodeStageVolumeRequest) (*csi.NodeStageVolumeResponse, error) {
	requestID := generateRequestID()
	klog.Infof("RequestID: %s, NodeStageVolume called with request: %+v", requestID, request)

	volumeID := request.GetVolumeId()
	if len(volumeID) == 0 {
		klog.Errorf("RequestID: %s, Volume ID not provided in NodeStageVolume request", requestID)
		return nil, status.Error(codes.InvalidArgument, "Volume ID not provided")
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
	if err := n.stageVolumeLocked(ctx, requestID, volumeID, masterAddrs, fsPathToMount, fuseParams, mntPath, clusterID, request.GetStagingTargetPath()); err != nil {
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
	cleanup, err := n.mountState.ReleaseVolume(mntPath, clusterID, volumeID)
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
		if err := n.fuseManager.StopFuseProcess(mntPath, clusterID); err != nil {
			klog.Errorf("RequestID: %s, Failed to stop FUSE process: %v", requestID, err)
			return nil, status.Errorf(codes.Unavailable, "Failed to stop FUSE process: %v", err)
		}
	}

	klog.Infof("RequestID: %s, Successfully unstaged volume: %s", requestID, volumeID)
	return &csi.NodeUnstageVolumeResponse{}, nil
}

// releasePendingStageOwnership rolls back the pending stage reference added by
// a Publish that failed before it could promote the volume to published. The
// ownership token limits cleanup to the reference this request created, so
// unrelated lifecycle operations cannot suppress rollback while a later Stage
// claim remains protected.
func (n *nodeService) releasePendingStageOwnership(requestID, volumeID, mntPath, clusterID string, token uint64) {
	volumeUnlock := n.lockVolume(volumeID)
	defer volumeUnlock()
	unlock := n.lockMount(mntPath, clusterID)
	defer unlock()
	matched, cleanup, err := n.mountState.ReleaseStageVolume(mntPath, clusterID, volumeID, token)
	if err != nil {
		klog.Errorf("RequestID: %s, Failed to release pending stage reference for volume %s: %v", requestID, volumeID, err)
		return
	}
	if matched {
		n.bumpMountEpoch(mntPath, clusterID)
	}
	if cleanup {
		klog.Infof("RequestID: %s, No more volumes using mount point %s@%s after pending rollback, stopping FUSE process",
			requestID, mntPath, clusterID)
		if err := n.fuseManager.StopFuseProcess(mntPath, clusterID); err != nil {
			klog.Errorf("RequestID: %s, Failed to stop FUSE process after pending rollback for volume %s: %v", requestID, volumeID, err)
		}
	}
}

// mountConnectionGeneration returns the generation of the live FUSE process
// serving this mount. It changes only when the connection is replaced or
// adopted, so pending sub-path work is shared across retries of the same
// connection even when mount ownership epochs advance.
func (n *nodeService) mountConnectionGeneration(mntPath, clusterID string) uint64 {
	if n.fuseManager == nil {
		return 0
	}
	proc, ok := n.fuseManager.GetFuseProcess(mntPath, clusterID)
	if !ok {
		return 0
	}
	return proc.generation
}

// ensurePublishMountLocked verifies or stages the shared FUSE mount, records
// the volume's pending stage ownership, and returns the lifecycle epoch,
// connection generation, and ownership token captured under the lifecycle
// lock. Callers must hold the per-volume lock and the per-mount lifecycle
// lock.
func (n *nodeService) ensurePublishMountLocked(ctx context.Context, requestID, volumeID, masterAddrs, fsPath string, fuseParams map[string]string, mntPath, clusterID, curvinePath string) (publishMountState, error) {
	// Ensure the shared mount point is live before publishing. State alone is
	// not evidence: after a FUSE connection abort the persisted PID can be
	// stale while the mount is dead, and binding its ordinary directory would
	// silently publish an empty local filesystem.
	klog.Infof("RequestID: %s, Checking mount liveness for mntPath: %s, clusterID: %s, curvine-path: %s",
		requestID, mntPath, clusterID, curvinePath)
	ready, err := n.fuseManager.MountReady(mntPath, clusterID)
	if err != nil {
		klog.Errorf("RequestID: %s, Failed to verify FUSE mount: %v", requestID, err)
		return publishMountState{}, status.Errorf(codes.Unavailable, "Failed to verify FUSE mount: %v", err)
	}
	if !ready {
		klog.Infof("RequestID: %s, FUSE mount is not live, staging volume", requestID)
		klog.Infof("RequestID: %s, Calling NodeStageVolume from NodePublishVolume", requestID)
		if err := n.stageVolumeLocked(ctx, requestID, volumeID, masterAddrs, fsPath, fuseParams, mntPath, clusterID, mntPath); err != nil {
			klog.Errorf("RequestID: %s, Failed to stage volume: %v", requestID, err)
			return publishMountState{}, err
		}
		ready, err = n.fuseManager.MountReady(mntPath, clusterID)
		if err != nil || !ready {
			klog.Errorf("RequestID: %s, FUSE mount %s is not ready after staging: ready=%v err=%v",
				requestID, mntPath, ready, err)
			return publishMountState{}, status.Errorf(codes.Unavailable, "FUSE mount not ready after staging")
		}
		klog.Infof("RequestID: %s, NodeStageVolume completed successfully", requestID)
		return publishMountState{
			epoch:                n.getMountEpoch(mntPath, clusterID),
			connectionGeneration: n.mountConnectionGeneration(mntPath, clusterID),
		}, nil
	}

	// Record pending ownership even when the shared mount is already live.
	// Otherwise an Unstage for this volume can find no reference during the
	// unlocked sub-path work, return success, and let this publish record the
	// volume afterward.
	added, token, err := n.mountState.ensureStageVolume(&MountInfo{
		MntPath:     mntPath,
		FSPath:      fsPath,
		MasterAddrs: masterAddrs,
		ClusterID:   clusterID,
	}, volumeID, false)
	if err != nil {
		klog.Errorf("RequestID: %s, Failed to record stage volume reference: %v", requestID, err)
		return publishMountState{}, status.Errorf(codes.Unavailable, "Failed to record stage volume reference: %v", err)
	}
	return publishMountState{
		epoch:                n.getMountEpoch(mntPath, clusterID),
		connectionGeneration: n.mountConnectionGeneration(mntPath, clusterID),
		pendingStageAdded:    added,
		pendingStageToken:    token,
	}, nil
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

	// Calculate host sub-path based on fs-path. Validate containment before
	// touching the FUSE mount so a bad publish request cannot trigger staging.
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

	// Generate cluster-id and mnt-path (same as NodeStageVolume)
	clusterID := GenerateClusterID(masterAddrs)
	fuseParams := CollectPassthroughParams(volumeContext, publishContext)
	mountKey := GenerateMountKeyWithFuseParams(masterAddrs, fsPath, fuseParams)
	mntPath := ComputeFuseMntPath(mountKey)

	// The implicit Publish->Stage fallback records the volume's initial stage
	// reference and may start the daemon. Take the per-volume lock before the
	// mount lock (same order as Stage/Unstage), then release both before
	// sub-path I/O so Unstage cannot acknowledge cleanup during that first
	// ownership write.
	volumeUnlock := n.lockVolume(volumeID)
	unlock := n.lockMount(mntPath, clusterID)
	publishState, err := n.ensurePublishMountLocked(ctx, requestID, volumeID, masterAddrs, fsPath, fuseParams, mntPath, clusterID, curvinePath)
	unlock()
	volumeUnlock()
	if err != nil {
		return nil, err
	}
	if publishState.pendingStageAdded {
		defer func() {
			if publishState.pendingStageAdded {
				n.releasePendingStageOwnership(requestID, volumeID, mntPath, clusterID, publishState.pendingStageToken)
			}
		}()
	}

	hostSubPath, err := JoinMountSubPath(mntPath, relativePath)
	if err != nil {
		klog.Errorf("RequestID: %s, Refusing mount sub-path: %v", requestID, err)
		return nil, status.Errorf(codes.Internal, "invalid mount sub-path: %v", err)
	}
	klog.Infof("RequestID: %s, Calculated host sub-path: %s (mnt-path: %s, fs-path: %s, curvine-path: %s)",
		requestID, hostSubPath, mntPath, fsPath, curvinePath)

	// Sub-path stat/creation and bind work may block on an unresponsive FUSE
	// daemon. Do not hold the per-mount lifecycle lock across them: teardown
	// must be able to stop the daemon and advance the mount generation.
	if err := publishContextError(ctx, requestID, "sub-path preparation"); err != nil {
		return nil, err
	}
	klog.Infof("RequestID: %s, Checking if sub-path exists: %s", requestID, hostSubPath)
	statErr := n.runSubPathOp(ctx, mountLifecycleKey(mntPath, clusterID), publishState.connectionGeneration, "stat", hostSubPath, func() error {
		_, err := n.statPath(hostSubPath)
		return err
	})
	if statErr != nil {
		if ctx.Err() != nil {
			return nil, publishContextError(ctx, requestID, "sub-path stat")
		}
		if errors.Is(statErr, errSubPathOperationTimeout) {
			klog.Errorf("RequestID: %s, Timed out checking sub-path %s", requestID, hostSubPath)
			return nil, status.Errorf(codes.Unavailable, "Timed out accessing sub-path: %s", hostSubPath)
		}
		if os.IsNotExist(statErr) {
			// Sub-path not found - Controller may have failed to create it, or FUSE hasn't synced yet
			klog.Warningf("RequestID: %s, Sub-path %s not found in FUSE mount point. "+
				"This may indicate Controller CreateVolume failed. "+
				"Attempting to create through FUSE as fallback...", requestID, hostSubPath)

			// Try to create through FUSE (will create in remote storage)
			mkdirErr := n.runSubPathOp(ctx, mountLifecycleKey(mntPath, clusterID), publishState.connectionGeneration, "mkdir-all", hostSubPath, func() error {
				return n.mkdirAllPath(hostSubPath, 0750)
			})
			if mkdirErr != nil {
				if ctx.Err() != nil {
					return nil, publishContextError(ctx, requestID, "sub-path creation")
				}
				if errors.Is(mkdirErr, errSubPathOperationTimeout) {
					klog.Errorf("RequestID: %s, Timed out creating sub-path %s through FUSE", requestID, hostSubPath)
					return nil, status.Errorf(codes.Unavailable, "Timed out creating sub-path through FUSE: %s", hostSubPath)
				}
				klog.Errorf("RequestID: %s, Failed to create sub-path %s through FUSE: %v",
					requestID, hostSubPath, mkdirErr)
				return nil, status.Errorf(codes.Unavailable,
					"Sub-path not found and failed to create through FUSE: %v. "+
						"Please check if Controller CreateVolume succeeded.", mkdirErr)
			}
			klog.Infof("RequestID: %s, Sub-path created through FUSE (fallback): %s", requestID, hostSubPath)
		} else {
			// Other error (permission, backend/connection failure)
			klog.Errorf("RequestID: %s, Failed to stat sub-path %s: %v", requestID, hostSubPath, statErr)
			return nil, status.Errorf(codes.Unavailable, "Failed to access sub-path: %v", statErr)
		}
	} else {
		// Sub-path exists (created by Controller as expected)
		klog.Infof("RequestID: %s, Sub-path already exists (created by Controller): %s",
			requestID, hostSubPath)
	}
	if err := publishContextError(ctx, requestID, "sub-path setup"); err != nil {
		return nil, err
	}
	if unlock, err := n.lockMountEpoch(ctx, mntPath, clusterID, publishState.epoch); err != nil {
		return nil, err
	} else {
		unlock()
	}

	// Re-check liveness before bind-mounting: if the FUSE connection died while
	// the sub-path was being checked/created, binding now would expose the
	// underlying ordinary directory instead of Curvine storage.
	ready, err := n.fuseManager.MountReady(mntPath, clusterID)
	if err != nil || !ready {
		klog.Errorf("RequestID: %s, FUSE mount %s became unavailable before bind mount: ready=%v err=%v",
			requestID, mntPath, ready, err)
		return nil, status.Errorf(codes.Unavailable, "FUSE mount became unavailable before bind mount")
	}
	if err := publishContextError(ctx, requestID, "mount liveness recheck"); err != nil {
		return nil, err
	}
	if unlock, err := n.lockMountEpoch(ctx, mntPath, clusterID, publishState.epoch); err != nil {
		return nil, err
	} else {
		unlock()
	}

	// Serialize target preparation, bind, commit, and rollback per target
	// without holding the shared-mount lifecycle lock. A superseded publish
	// must finish rolling back its own bind before a newer publish can bind
	// the same target, otherwise the stale rollback unmounts the new mount.
	if n.beforeTargetLockFn != nil {
		n.beforeTargetLockFn(targetPath)
	}
	targetUnlock := n.lockTarget(targetPath)
	defer targetUnlock()

	if err := publishContextError(ctx, requestID, "target lock acquisition"); err != nil {
		return nil, err
	}
	// Re-check generation after waiting for the target lock: a restage and a
	// newer Publish may have completed while this request was queued. Do not
	// inspect or tear down the target on behalf of a superseded request.
	if unlock, err := n.lockMountEpoch(ctx, mntPath, clusterID, publishState.epoch); err != nil {
		klog.Warningf("RequestID: %s, Aborting publish before touching target because the mount was superseded: %v", requestID, err)
		return nil, err
	} else {
		unlock()
	}

	readOnly := IsReadOnlyRequest(request)
	expectedTargetRoot := "/"
	if relativePath != "" {
		expectedTargetRoot = "/" + relativePath
	}
	matchingTargetBind := n.targetBindMatchesFn
	if matchingTargetBind == nil {
		matchingTargetBind = targetBindMatches
	}
	alreadyPublished, err := matchingTargetBind(targetPath, mntPath, expectedTargetRoot, readOnly)
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "Failed to inspect existing target mount %s: %v", targetPath, err)
	}
	if alreadyPublished {
		klog.Infof("RequestID: %s, Target %s already has a matching healthy bind; reusing it", requestID, targetPath)
	} else {
		// A target can still carry a bind to a dead FUSE connection; creating or
		// statting the directory through it returns ENOTCONN before the cleanup
		// loop would run. Detach every existing layer before preparing the target,
		// which also flattens the bind layers a retried Publish (kubelet timeout,
		// plugin restart) may have stacked.
		mountedInTable := n.mountedInTable
		if mountedInTable == nil {
			mountedInTable = mountTableHas
		}
		lazyUnmount := n.lazyUnmount
		if lazyUnmount == nil {
			lazyUnmount = umountLazy
		}
		const maxExistingBindLayers = 8
		for layer := 0; ; layer++ {
			mounted, err := mountedInTable(targetPath)
			if err != nil {
				return nil, status.Errorf(codes.Unavailable, "Failed to inspect mount table for %s: %v", targetPath, err)
			}
			if !mounted {
				break
			}
			if layer >= maxExistingBindLayers {
				return nil, status.Errorf(codes.Unavailable, "Target %s still carries bind mounts after %d unmount attempts", targetPath, maxExistingBindLayers)
			}
			klog.Infof("RequestID: %s, Target %s already carries a bind mount, replacing it (layer %d)", requestID, targetPath, layer+1)
			if err := lazyUnmount(targetPath); err != nil {
				return nil, status.Errorf(codes.Unavailable, "Failed to clear existing bind at %s: %v", targetPath, err)
			}
		}

		// Ensure target path exists
		klog.Infof("RequestID: %s, Creating target path: %s", requestID, targetPath)
		if err := n.mkdirAllPath(targetPath, 0750); err != nil {
			klog.Errorf("RequestID: %s, Failed to create target path %s: %v", requestID, targetPath, err)
			return nil, status.Errorf(codes.Internal, "Failed to create target path: %v", err)
		}
		klog.Infof("RequestID: %s, Target path created successfully", requestID)
		if err := publishContextError(ctx, requestID, "target path creation"); err != nil {
			return nil, err
		}
		if unlock, err := n.lockMountEpoch(ctx, mntPath, clusterID, publishState.epoch); err != nil {
			return nil, err
		} else {
			unlock()
		}

		// Bind mount sub-path to target path
		klog.Infof("RequestID: %s, Bind mounting %s to %s", requestID, hostSubPath, targetPath)
		if err := n.bindMountPath(ctx, hostSubPath, targetPath, readOnly); err != nil {
			klog.Errorf("RequestID: %s, %v", requestID, err)
			n.rollbackTargetPath(requestID, targetPath)
			return nil, status.Errorf(codes.Unavailable, "Failed to bind mount: %v", err)
		}
		klog.Infof("RequestID: %s, Bound %s at %s (readOnly=%v)", requestID, hostSubPath, targetPath, readOnly)
	}

	// Record the volume reference synchronously. Publishing must not
	// acknowledge success while the shared mount still has no reference: a
	// later unstage or publish would otherwise race the state update. Re-check
	// the generation while holding the lifecycle lock so canceled or superseded
	// publishes cannot attach a reference to a replacement mount.
	klog.Infof("RequestID: %s, Updating mount state for volume", requestID)
	unlock, err = n.lockMountEpoch(ctx, mntPath, clusterID, publishState.epoch)
	if err != nil {
		klog.Warningf("RequestID: %s, Aborting publish after bind mount because the mount was superseded: %v", requestID, err)
		if !alreadyPublished {
			n.rollbackTargetPath(requestID, targetPath)
		}
		return nil, err
	}
	defer unlock()
	if err := n.mountState.AddVolume(mntPath, clusterID, volumeID); err != nil {
		klog.Errorf("RequestID: %s, Failed to update mount state: %v", requestID, err)
		if !alreadyPublished {
			n.rollbackTargetPath(requestID, targetPath)
		}
		return nil, status.Errorf(codes.Unavailable, "Failed to record volume reference: %v", err)
	}
	publishState.pendingStageAdded = false
	klog.Infof("RequestID: %s, Mount state updated successfully", requestID)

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

	targetUnlock := n.lockTarget(target)
	defer targetUnlock()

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
	// Unmount every layer: a retried publish could have stacked bind mounts on
	// this target, and a single unmount would leave the older layers attached.
	const maxUnmountLayers = 8
	for layer := 0; ; layer++ {
		mounted, err := mountedInTable(target)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "Failed to inspect mount table for %s: %v", target, err)
		}
		if !mounted {
			if layer == 0 {
				klog.Infof("RequestID: %s, Target path %s is not in the mount table, treating as already unmounted", requestID, target)
			}
			break
		}
		if layer >= maxUnmountLayers {
			return nil, status.Errorf(codes.Internal, "Target %s still carries bind mounts after %d unmount attempts", target, maxUnmountLayers)
		}
		klog.Infof("RequestID: %s, Unmounting volume %s from %s (layer %d)", requestID, volumeID, target, layer+1)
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
