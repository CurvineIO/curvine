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
	"golang.org/x/sys/unix"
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
	publishOps          publishOps
	subPathTimeout      time.Duration

	mountLocksMu sync.Mutex
	mountLocks   map[string]*sync.Mutex
	mountEpochs  map[string]uint64

	subPathOpsMu sync.Mutex
	subPathOps   map[subPathOpKey]*subPathOpCall

	targetLocks [targetLockStripeCount]ctxMutex
	volumeLocks [targetLockStripeCount]sync.Mutex

	reconciler       *mountReconciler
	reconcilerCancel context.CancelFunc
	reconcilerDone   chan struct{}
	stopOnce         sync.Once
}

const targetLockStripeCount = 256

// ctxMutex is a context-aware mutex so a target lock wait can observe request
// cancellation instead of blocking until a peer finishes.
type ctxMutex struct {
	once sync.Once
	held chan struct{}
}

func (m *ctxMutex) lock(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	m.once.Do(func() {
		m.held = make(chan struct{}, 1)
		m.held <- struct{}{}
	})
	select {
	case <-m.held:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (m *ctxMutex) unlock() {
	m.held <- struct{}{}
}

type subPathOpKey struct {
	operation  string
	mountKey   string
	generation uint64
	path       string
}

type subPathOpCall struct {
	done      chan struct{}
	value     string
	source    *publishSource
	err       error
	completed bool
	waiters   int
}

type publishMountState struct {
	epoch                uint64
	connectionGeneration uint64
	runtimeGeneration    uint64
	pendingStageAdded    bool
	pendingStageToken    uint64
	rootFd               int
	rootMountID          string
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

// lockMountLifecycle serializes Stage, Unstage, Publish and teardown state
// transitions for one mount both inside this process and across CSI plugin
// instances sharing the lock directory. FuseManager uses a separate "mount"
// lock kind internally, so holding this lock while calling into FuseManager
// does not self-deadlock.
func (n *nodeService) lockMountLifecycle(ctx context.Context, mntPath, clusterID string) (func(), error) {
	unlockLocal := n.lockMount(mntPath, clusterID)
	unlockCrossProcess, err := acquireCrossProcessLock(ctx, "lifecycle", mountLifecycleKey(mntPath, clusterID))
	if err != nil {
		unlockLocal()
		return nil, err
	}
	return func() {
		unlockCrossProcess()
		unlockLocal()
	}, nil
}

// tryLockMountLifecycle reports whether the mount lifecycle is currently free
// without waiting for an active operation. It is used by background
// reconciliation so cleanup skips rather than blocking a request path.
func (n *nodeService) tryLockMountLifecycle(ctx context.Context, mntPath, clusterID string) (func(), bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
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
	if !mu.TryLock() {
		return nil, false, nil
	}
	unlockCrossProcess, acquired, err := tryAcquireCrossProcessLock(ctx, "lifecycle", key)
	if err != nil || !acquired {
		mu.Unlock()
		return nil, false, err
	}
	return func() {
		unlockCrossProcess()
		mu.Unlock()
	}, true, nil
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

func (n *nodeService) lockTarget(ctx context.Context, targetPath string) (func(), error) {
	key, err := resolveTargetLockKey(ctx, targetPath)
	if err != nil {
		return nil, err
	}
	// Pod target paths churn for the process lifetime, so a keyed map would
	// retain every path ever published. Fixed stripes bound memory and still
	// serialize operations on the same target.
	mu := &n.targetLocks[targetLockStripe(key)]
	if err := mu.lock(ctx); err != nil {
		return nil, err
	}
	unlockCrossProcess, err := acquireCrossProcessLock(ctx, "target", key)
	if err != nil {
		mu.unlock()
		return nil, err
	}
	return func() {
		unlockCrossProcess()
		mu.unlock()
	}, nil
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
	unlock, err := n.lockMountLifecycle(ctx, mntPath, clusterID)
	if err != nil {
		if ctx.Err() != nil {
			return nil, status.FromContextError(ctx.Err()).Err()
		}
		return nil, status.Errorf(codes.Unavailable, "Failed to lock mount lifecycle for %s: %v", mntPath, err)
	}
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

func (n *nodeService) bindMountPublishSource(ctx context.Context, source *publishSource, target string, readOnly bool) error {
	path := source.bindPath()
	if n.bindMountFn != nil {
		return n.bindMountFn(ctx, path, target, readOnly)
	}
	if source.pinned() {
		return BindMountPinnedContext(ctx, path, target, readOnly)
	}
	return BindMountContext(ctx, path, target, readOnly)
}

func (n *nodeService) verifyPublishMountRoot(rootFd int, expectedID, mntPath string) error {
	return n.publishOperations().verifyPinnedMountRoot(rootFd, expectedID, mntPath)
}

func (n *nodeService) mountRuntimeGeneration(mntPath, clusterID string) uint64 {
	if n.mountState == nil {
		return 0
	}
	if mount, ok := n.mountState.GetMount(mntPath, clusterID); ok {
		return mount.runtimeGeneration
	}
	return 0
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
	_, err := n.runSubPathValueOp(ctx, mountKey, generation, operation, path, func() (string, error) {
		return "", op()
	})
	return err
}

// runSubPathOpWithRoot is runSubPathOp for operations that use the pinned mount
// root descriptor. The worker receives its own duplicate, taken before the
// goroutine starts, so a timed-out caller may close its descriptor safely.
func (n *nodeService) runSubPathOpWithRoot(ctx context.Context, mountKey string, generation uint64, operation, path string, rootFd int, op func(int) error) error {
	_, err := n.runSubPathValueOpWithRoot(ctx, mountKey, generation, operation, path, rootFd, func(workerRootFd int) (string, error) {
		return "", op(workerRootFd)
	})
	return err
}

func (n *nodeService) runSubPathValueOp(ctx context.Context, mountKey string, generation uint64, operation, path string, op func() (string, error)) (string, error) {
	return n.runSubPathValueOpWithRoot(ctx, mountKey, generation, operation, path, -1, func(int) (string, error) {
		return op()
	})
}

func (n *nodeService) runSubPathValueOpWithRoot(ctx context.Context, mountKey string, generation uint64, operation, path string, rootFd int, op func(int) (string, error)) (string, error) {
	key := subPathOpKey{operation: operation, mountKey: mountKey, generation: generation, path: path}
	n.subPathOpsMu.Lock()
	if n.subPathOps == nil {
		n.subPathOps = make(map[subPathOpKey]*subPathOpCall)
	}
	call, ok := n.subPathOps[key]
	if !ok {
		workerRootFd, dupErr := dupPinnedRootFD(rootFd)
		if dupErr != nil {
			n.subPathOpsMu.Unlock()
			return "", dupErr
		}
		call = &subPathOpCall{done: make(chan struct{})}
		n.subPathOps[key] = call
		go func() {
			call.value, call.err = op(workerRootFd)
			if workerRootFd >= 0 {
				_ = unix.Close(workerRootFd)
			}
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
		return call.value, call.err
	case <-ctx.Done():
		return "", ctx.Err()
	case <-timer.C:
		return "", errSubPathOperationTimeout
	}
}

// runPublishSourceOp shares a bounded openat2 source-handle resolution per
// mount generation. Waiters share one pinned directory handle through a
// refcount so the caller can keep it open across target preparation and bind.
func (n *nodeService) runPublishSourceOp(ctx context.Context, mountKey string, generation uint64, operation, path string, op func() (*publishSource, error)) (*publishSource, error) {
	return n.runPublishSourceOpWithRoot(ctx, mountKey, generation, operation, path, -1, func(int) (*publishSource, error) {
		return op()
	})
}

// runPublishSourceOpWithRoot is runPublishSourceOp for operations that use the
// pinned mount root descriptor. The worker owns a duplicate taken before its
// goroutine starts and closes it once source resolution finishes.
func (n *nodeService) runPublishSourceOpWithRoot(ctx context.Context, mountKey string, generation uint64, operation, path string, rootFd int, op func(int) (*publishSource, error)) (*publishSource, error) {
	key := subPathOpKey{operation: operation, mountKey: mountKey, generation: generation, path: path}
	n.subPathOpsMu.Lock()
	if n.subPathOps == nil {
		n.subPathOps = make(map[subPathOpKey]*subPathOpCall)
	}
	call, ok := n.subPathOps[key]
	if !ok {
		workerRootFd, dupErr := dupPinnedRootFD(rootFd)
		if dupErr != nil {
			n.subPathOpsMu.Unlock()
			return nil, dupErr
		}
		call = &subPathOpCall{done: make(chan struct{})}
		n.subPathOps[key] = call
		go func() {
			source, err := op(workerRootFd)
			if workerRootFd >= 0 {
				_ = unix.Close(workerRootFd)
			}
			n.subPathOpsMu.Lock()
			call.source, call.err = source, err
			if source != nil {
				source.setRefs(call.waiters)
			}
			if n.subPathOps[key] == call {
				delete(n.subPathOps, key)
			}
			call.completed = true
			close(call.done)
			n.subPathOpsMu.Unlock()
		}()
	}
	call.waiters++
	n.subPathOpsMu.Unlock()

	timeout := n.subPathTimeout
	if timeout <= 0 {
		timeout = fuseProbeTimeout
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-call.done:
		if call.err != nil {
			return nil, call.err
		}
		return call.source, nil
	case <-ctx.Done():
		return nil, n.abandonPublishSourceCall(call, ctx.Err())
	case <-timer.C:
		return nil, n.abandonPublishSourceCall(call, errSubPathOperationTimeout)
	}
}

func (n *nodeService) abandonPublishSourceCall(call *subPathOpCall, reason error) error {
	n.subPathOpsMu.Lock()
	completed := call.completed
	var source *publishSource
	if completed {
		source = call.source
	} else {
		call.waiters--
	}
	n.subPathOpsMu.Unlock()
	if completed && source != nil {
		source.release()
	}
	return reason
}

// ensureStageVolumeWithResume records stage ownership, or resumes a pending
// claimed teardown left by a failed last-reference rollback before retrying.
// It reports whether teardown side effects ran so callers can re-check mount
// liveness before continuing.
func (n *nodeService) ensureStageVolumeWithResume(ctx context.Context, info *MountInfo, volumeID string, claim bool) (bool, uint64, bool, error) {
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
		if stopErr := n.fuseManager.StopFuseProcessFenced(ctx, info.MntPath, info.ClusterID, claimID); stopErr != nil {
			return false, 0, resumed, stopErr
		}
		resumed = true
	}
	return false, 0, resumed, err
}

// stageVolumeLocked ensures the shared FUSE mount is live and records the
// volume's stage reference. Callers must hold the per-mount lifecycle lock.
// It reports whether this call added a new stage reference and returns the
// ownership token for that reference. On failure after ownership was written,
// it still returns the added flag and token so an implicit Publish caller can
// roll back what it created; explicit Stage keeps its persisted ownership.
func (n *nodeService) stageVolumeLocked(ctx context.Context, requestID, volumeID, masterAddrs, fsPathToMount string, fuseParams map[string]string, mntPath, clusterID, stagingPath string, claim bool) (bool, uint64, error) {
	if IsStaticVolumeID(volumeID) {
		validateCtx, cancel := context.WithTimeout(ctx, fuseValidateTimeout())
		defer cancel()
		if err := ValidateFuseParameters(validateCtx, masterAddrs, fsPathToMount, fuseParams); err != nil {
			klog.Errorf("RequestID: %s, validate-config failed for static PV: %v", requestID, err)
			return false, 0, StatusFromValidateConfigError(err)
		}
	}

	// Persist the Stage-to-Unstage ownership before spawning. Once a daemon is
	// running, an opaque static handle that was not recorded here cannot be
	// resolved by a later Unstage, which would leave the daemon behind. If a
	// failed last-reference rollback left a teardown claim, finish that teardown
	// first so the retried Stage can restage safely.
	added, token, _, err := n.ensureStageVolumeWithResume(ctx, &MountInfo{
		MntPath:     mntPath,
		FSPath:      fsPathToMount,
		MasterAddrs: masterAddrs,
		ClusterID:   clusterID,
	}, volumeID, claim)
	if err != nil {
		klog.Errorf("RequestID: %s, Failed to record stage volume reference: %v", requestID, err)
		return false, 0, status.Errorf(codes.Unavailable, "Failed to record stage volume reference: %v", err)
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
		return added, token, status.Errorf(codes.Unavailable, "Failed to start FUSE process: %v", err)
	}

	// The implicit Publish-to-Stage path passes the FUSE root as stagingPath;
	// StartFuseProcess already prepared it and recreating it here could block on
	// a stalled daemon while the per-mount lifecycle lock is held.
	if stagingPath != mntPath {
		if err := n.mkdirAllPath(stagingPath, 0750); err != nil {
			klog.Errorf("RequestID: %s, Failed to create staging directory at %s: %v", requestID, stagingPath, err)
			return added, token, status.Errorf(codes.Internal, "Failed to create staging directory at %s: %v", stagingPath, err)
		}
	}
	return added, token, nil
}

func newNodeService(ctx context.Context, nodeID string) (*nodeService, error) {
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
	mountState, err := newMountStateWithContext(ctx, k8sClient)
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

	service := &nodeService{
		nodeID:      nodeID,
		fuseManager: fuseManager,
		mountState:  mountState,
		k8sClient:   k8sClient,
	}
	service.reconciler = newMountReconciler(mountState, fuseManager, service.tryLockMountLifecycle)
	service.startReconciler()
	return service, nil
}

func (n *nodeService) startReconciler() {
	if n.reconciler == nil || n.reconcilerCancel != nil {
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	n.reconcilerCancel = cancel
	n.reconcilerDone = make(chan struct{})
	go func(done chan struct{}) {
		defer close(done)
		n.reconciler.Run(ctx)
	}(n.reconcilerDone)
}

func (n *nodeService) stopReconciler() {
	if n.reconcilerCancel != nil {
		n.reconcilerCancel()
	}
	if n.reconcilerDone != nil {
		<-n.reconcilerDone
	}
}

// Stop shuts down background loops owned by the node service.
func (n *nodeService) Stop() {
	n.stopOnce.Do(func() {
		n.stopReconciler()
		if n.fuseManager != nil {
			n.fuseManager.StopBackground()
		}
	})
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

	unlock, err := n.lockMountLifecycle(ctx, mntPath, clusterID)
	if err != nil {
		if ctx.Err() != nil {
			return nil, status.FromContextError(ctx.Err()).Err()
		}
		klog.Errorf("RequestID: %s, Failed to lock mount lifecycle for %s: %v", requestID, mntPath, err)
		return nil, status.Errorf(codes.Unavailable, "Failed to lock mount lifecycle: %v", err)
	}
	defer unlock()
	if _, _, err := n.stageVolumeLocked(ctx, requestID, volumeID, masterAddrs, fsPathToMount, fuseParams, mntPath, clusterID, stagingTargetPath, true); err != nil {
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

	unlock, err := n.lockMountLifecycle(ctx, mntPath, clusterID)
	if err != nil {
		if ctx.Err() != nil {
			return nil, status.FromContextError(ctx.Err()).Err()
		}
		klog.Errorf("RequestID: %s, Failed to lock mount lifecycle for %s: %v", requestID, mntPath, err)
		return nil, status.Errorf(codes.Unavailable, "Failed to acquire mount lifecycle lock: %v", err)
	}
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
		if err := n.fuseManager.StopFuseProcessFenced(ctx, mntPath, clusterID, teardownClaim); err != nil {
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
	cleanupCtx, cancel := context.WithTimeout(context.Background(), volumeCleanupTimeout)
	defer cancel()
	unlock, err := n.lockMountLifecycle(cleanupCtx, mntPath, clusterID)
	if err != nil {
		klog.Errorf("RequestID: %s, Failed to lock mount lifecycle for %s: %v", requestID, mntPath, err)
		return
	}
	defer unlock()
	matched, cleanup, teardownClaim, err := n.mountState.ReleaseStageVolumeForTeardown(mntPath, clusterID, volumeID, token)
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
		if err := n.fuseManager.StopFuseProcessFenced(cleanupCtx, mntPath, clusterID, teardownClaim); err != nil {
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

func (n *nodeService) attachPinnedMountRoot(state *publishMountState, mntPath string) error {
	fd, mountID, err := n.pinMountRoot(mntPath)
	if err != nil {
		return status.Errorf(codes.Unavailable, "Failed to pin FUSE mount root %s: %v", mntPath, err)
	}
	state.rootFd = fd
	state.rootMountID = mountID
	return nil
}

// ensurePublishMountLocked verifies or stages the shared FUSE mount, records
// the volume's pending stage ownership, and returns the lifecycle epoch,
// connection generation, and ownership token captured under the lifecycle
// lock. Callers must hold the per-volume lock and the per-mount lifecycle
// lock.
func (n *nodeService) ensurePublishMountLocked(ctx context.Context, requestID, volumeID, masterAddrs, fsPath string, fuseParams map[string]string, mntPath, clusterID, curvinePath string) (publishMountState, error) {
	state := publishMountState{rootFd: -1}
	recordPendingStage := func(added bool, token uint64) {
		if added {
			state.pendingStageAdded = true
			state.pendingStageToken = token
			return
		}
		if token == 0 {
			return
		}
		// A different token means another Stage claimed the reference after an
		// earlier attempt added it; this Publish no longer owns that reference.
		if state.pendingStageAdded && state.pendingStageToken != token {
			state.pendingStageAdded = false
		}
		state.pendingStageToken = token
	}
	for attempt := 0; attempt < 3; attempt++ {
		// Ensure the shared mount point is live before publishing. State alone is
		// not evidence: after a FUSE connection abort the persisted PID can be
		// stale while the mount is dead, and binding its ordinary directory would
		// silently publish an empty local filesystem.
		klog.Infof("RequestID: %s, Checking mount liveness for mntPath: %s, clusterID: %s, curvine-path: %s",
			requestID, mntPath, clusterID, curvinePath)
		ready, err := n.fuseManager.MountReady(mntPath, clusterID)
		if err != nil {
			klog.Errorf("RequestID: %s, Failed to verify FUSE mount: %v", requestID, err)
			return state, status.Errorf(codes.Unavailable, "Failed to verify FUSE mount: %v", err)
		}
		if !ready {
			klog.Infof("RequestID: %s, FUSE mount is not live, staging volume", requestID)
			klog.Infof("RequestID: %s, Calling NodeStageVolume from NodePublishVolume", requestID)
			added, token, err := n.stageVolumeLocked(ctx, requestID, volumeID, masterAddrs, fsPath, fuseParams, mntPath, clusterID, mntPath, false)
			recordPendingStage(added, token)
			if err != nil {
				klog.Errorf("RequestID: %s, Failed to stage volume: %v", requestID, err)
				return state, err
			}
			ready, err = n.fuseManager.MountReady(mntPath, clusterID)
			if err != nil || !ready {
				klog.Errorf("RequestID: %s, FUSE mount %s is not ready after staging: ready=%v err=%v",
					requestID, mntPath, ready, err)
				return state, status.Errorf(codes.Unavailable, "FUSE mount not ready after staging")
			}
			klog.Infof("RequestID: %s, NodeStageVolume completed successfully", requestID)
			state.epoch = n.getMountEpoch(mntPath, clusterID)
			state.connectionGeneration = n.mountConnectionGeneration(mntPath, clusterID)
			state.runtimeGeneration = n.mountRuntimeGeneration(mntPath, clusterID)
			if err := n.attachPinnedMountRoot(&state, mntPath); err != nil {
				return state, err
			}
			return state, nil
		}

		// Pin the verified mount root while the lifecycle lock still holds the
		// ready mount, so delayed sub-path work cannot reopen a reused pathname.
		if err := n.attachPinnedMountRoot(&state, mntPath); err != nil {
			return state, err
		}

		// Record pending ownership even when the shared mount is already live.
		// Otherwise an Unstage for this volume can find no reference during the
		// unlocked sub-path work, return success, and let this publish record the
		// volume afterward.
		added, token, resumed, err := n.ensureStageVolumeWithResume(ctx, &MountInfo{
			MntPath:     mntPath,
			FSPath:      fsPath,
			MasterAddrs: masterAddrs,
			ClusterID:   clusterID,
		}, volumeID, false)
		if err != nil {
			state.closePinnedRoot()
			klog.Errorf("RequestID: %s, Failed to record stage volume reference: %v", requestID, err)
			return state, status.Errorf(codes.Unavailable, "Failed to record stage volume reference: %v", err)
		}
		recordPendingStage(added, token)
		if resumed {
			state.closePinnedRoot()
			continue
		}
		state.epoch = n.getMountEpoch(mntPath, clusterID)
		state.connectionGeneration = n.mountConnectionGeneration(mntPath, clusterID)
		state.runtimeGeneration = n.mountRuntimeGeneration(mntPath, clusterID)
		return state, nil
	}
	return state, status.Errorf(codes.Unavailable, "FUSE mount %s remained in teardown", mntPath)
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
	unlock, lockErr := n.lockMountLifecycle(ctx, mntPath, clusterID)
	if lockErr != nil {
		volumeUnlock()
		if ctx.Err() != nil {
			return nil, status.FromContextError(ctx.Err()).Err()
		}
		klog.Errorf("RequestID: %s, Failed to lock mount lifecycle for %s: %v", requestID, mntPath, lockErr)
		return nil, status.Errorf(codes.Unavailable, "Failed to lock mount lifecycle: %v", lockErr)
	}
	publishState, err := n.ensurePublishMountLocked(ctx, requestID, volumeID, masterAddrs, fsPath, fuseParams, mntPath, clusterID, curvinePath)
	unlock()
	volumeUnlock()
	if err != nil {
		publishState.closePinnedRoot()
		if publishState.pendingStageAdded {
			n.releasePendingStageOwnership(requestID, volumeID, mntPath, clusterID, publishState.pendingStageToken)
		}
		return nil, err
	}
	defer publishState.closePinnedRoot()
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

			// Reject superseded publishes before creation so a delayed ENOENT
			// cannot create directories after Unstage detached the mount. The
			// pinned root handle keeps creation on the captured mount instance.
			if unlock, err := n.lockMountEpoch(ctx, mntPath, clusterID, publishState.epoch); err != nil {
				return nil, err
			} else {
				unlock()
			}
			if err := n.verifyPublishMountRoot(publishState.rootFd, publishState.rootMountID, mntPath); err != nil {
				klog.Errorf("RequestID: %s, Refusing sub-path creation because the mount was superseded: %v", requestID, err)
				return nil, status.Errorf(codes.Unavailable, "Publish was superseded before creating sub-path: %v", err)
			}
			if n.mountState != nil {
				if err := n.mountState.CheckStageOwnership(mntPath, clusterID, volumeID, publishState.pendingStageToken); err != nil {
					klog.Errorf("RequestID: %s, Refusing sub-path creation because stage ownership was superseded: %v", requestID, err)
					return nil, status.Errorf(codes.Unavailable, "Publish was superseded before creating sub-path: %v", err)
				}
			}

			// Try to create through FUSE (will create in remote storage)
			mkdirErr := n.runSubPathOpWithRoot(ctx, mountLifecycleKey(mntPath, clusterID), publishState.connectionGeneration, "mkdir-all", hostSubPath, publishState.rootFd, func(rootFd int) error {
				return n.ensurePublishSubPath(mntPath, hostSubPath, rootFd, 0750)
			})
			if mkdirErr != nil {
				if ctx.Err() != nil {
					return nil, publishContextError(ctx, requestID, "sub-path creation")
				}
				if errors.Is(mkdirErr, errSubPathOperationTimeout) {
					klog.Errorf("RequestID: %s, Timed out creating sub-path %s through FUSE", requestID, hostSubPath)
					return nil, status.Errorf(codes.Unavailable, "Timed out creating sub-path through FUSE: %s", hostSubPath)
				}
				if errors.Is(mkdirErr, errBindSourceOutsideMount) {
					klog.Errorf("RequestID: %s, Refusing to create sub-path %s outside mount %s: %v", requestID, hostSubPath, mntPath, mkdirErr)
					return nil, status.Errorf(codes.InvalidArgument, "bind source %s resolves outside mount", hostSubPath)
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
	targetUnlock, err := n.lockTarget(ctx, targetPath)
	if err != nil {
		if ctx.Err() != nil {
			return nil, publishContextError(ctx, requestID, "target lock acquisition")
		}
		return nil, status.Errorf(codes.Unavailable, "Failed to resolve target lock path %s: %v", targetPath, err)
	}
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
	publishSource, err := n.runPublishSourceOpWithRoot(
		ctx,
		mountLifecycleKey(mntPath, clusterID),
		publishState.connectionGeneration,
		"resolve-bind-root",
		hostSubPath,
		publishState.rootFd,
		func(rootFd int) (*publishSource, error) {
			if err := n.verifyPublishMountRoot(rootFd, publishState.rootMountID, mntPath); err != nil {
				return nil, err
			}
			return n.openPinnedPublishSource(mntPath, hostSubPath, rootFd)
		},
	)
	if err != nil {
		if ctx.Err() != nil {
			return nil, publishContextError(ctx, requestID, "bind source resolution")
		}
		if errors.Is(err, errSubPathOperationTimeout) {
			klog.Errorf("RequestID: %s, Timed out resolving bind source %s", requestID, hostSubPath)
			return nil, status.Errorf(codes.Unavailable, "Timed out resolving bind source: %s", hostSubPath)
		}
		if errors.Is(err, errBindSourceOutsideMount) {
			klog.Errorf("RequestID: %s, Refusing bind source %s outside mount %s: %v", requestID, hostSubPath, mntPath, err)
			return nil, status.Errorf(codes.InvalidArgument, "bind source %s resolves outside mount", hostSubPath)
		}
		klog.Errorf("RequestID: %s, Failed to resolve bind source %s: %v", requestID, hostSubPath, err)
		return nil, status.Errorf(codes.Unavailable, "Failed to resolve bind source %s: %v", hostSubPath, err)
	}
	defer publishSource.release()
	expectedTargetRoot := publishSource.root
	matchingTargetBind := n.targetBindMatchesFn
	if matchingTargetBind == nil {
		matchingTargetBind = targetBindMatches
	}
	alreadyPublished, err := matchingTargetBind(targetPath, mntPath, expectedTargetRoot, readOnly)
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "Failed to inspect existing target mount %s: %v", targetPath, err)
	}
	if alreadyPublished {
		// The target already carries this mount's bind, so any stage reference
		// added above is recovered ownership for an existing mount. Keep it if a
		// canceled retry or persistence failure aborts before promotion; only a
		// successful AddVolume or an explicit Unstage may release it.
		publishState.pendingStageAdded = false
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

		if err := n.verifyPublishMountRoot(publishState.rootFd, publishState.rootMountID, mntPath); err != nil {
			klog.Errorf("RequestID: %s, Refusing bind mount because the pinned mount was superseded: %v", requestID, err)
			return nil, status.Errorf(codes.Unavailable, "Publish was superseded before bind mount: %v", err)
		}
		// Bind the pinned source handle rather than re-resolving hostSubPath, so a
		// symlink replacement after validation cannot redirect the bind outside
		// the FUSE mount.
		bindSource := publishSource.bindPath()
		klog.Infof("RequestID: %s, Bind mounting %s to %s", requestID, bindSource, targetPath)
		if err := n.bindMountPublishSource(ctx, publishSource, targetPath, readOnly); err != nil {
			klog.Errorf("RequestID: %s, %v", requestID, err)
			n.rollbackTargetPath(requestID, targetPath)
			return nil, status.Errorf(codes.Unavailable, "Failed to bind mount: %v", err)
		}
		klog.Infof("RequestID: %s, Bound %s at %s (readOnly=%v)", requestID, bindSource, targetPath, readOnly)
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
	if err := n.verifyPublishMountRoot(publishState.rootFd, publishState.rootMountID, mntPath); err != nil {
		klog.Errorf("RequestID: %s, Rolling back bind mount because the pinned mount was superseded: %v", requestID, err)
		if !alreadyPublished {
			n.rollbackTargetPath(requestID, targetPath)
		}
		return nil, status.Errorf(codes.Unavailable, "Publish was superseded before recording volume: %v", err)
	}
	if err := n.mountState.PromoteStageVolumeIfRuntimeGeneration(mntPath, clusterID, volumeID, publishState.pendingStageToken, publishState.runtimeGeneration); err != nil {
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

	targetUnlock, err := n.lockTarget(ctx, target)
	if err != nil {
		if ctx.Err() != nil {
			return nil, status.FromContextError(ctx.Err()).Err()
		}
		return nil, status.Errorf(codes.Internal, "Failed to resolve target lock path %s: %v", target, err)
	}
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
