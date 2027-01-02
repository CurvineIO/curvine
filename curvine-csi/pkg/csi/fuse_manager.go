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
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
	"k8s.io/klog"
)

const (
	defaultExitReconcileTimeout  = 2 * time.Second
	fuseProbeTimeout             = 2 * time.Second
	fuseLaunchVerifyTimeout      = 5 * time.Second
	fuseLaunchVerifyPollInterval = 50 * time.Millisecond
	maxStartReconcileAttempts    = 3
	defaultReapTimeout           = 5 * time.Second
	defaultReapInterval          = 20 * time.Millisecond
)

var (
	errFuseProbeTimeout        = errors.New("FUSE mount root probe timed out")
	errFuseLaunchProcessExited = errors.New("FUSE process exited before mount point became ready")
)

// FuseManager manages FUSE process lifecycle
type FuseManager struct {
	mountState  *MountState
	processes   map[string]*FuseProcess // key: mnt-path@cluster-id
	mutex       sync.RWMutex
	healthCheck *HealthChecker
	mountOpsMu  sync.Mutex
	mountOps    map[string]*sync.Mutex

	// Recovery decisions are seams so the branch selection can be tested
	// without a live FUSE mount.
	//
	// mountedInTable reports whether the kernel mount table lists the path. It
	// must not stat the path: stat on a FUSE mount whose daemon died fails with
	// ENOTCONN even though the mount is still attached, and that is exactly the
	// state the recovery has to unmount.
	mountedInTable func(path string) (bool, error)
	// lazyUnmount detaches the path, tolerating "not mounted".
	lazyUnmount func(path string) error
	// Remaining seams isolate /proc and process-control calls from the tests.
	processAliveFn            func(pid int) bool
	listFuseProcsFn           func(mntPath string) []fuseProcInfo
	probeMountRootFn          func(mntPath string) error
	probeTimeout              time.Duration
	probeMu                   sync.Mutex
	probes                    map[mountProbeKey]*mountProbe
	killPIDFn                 func(pid int) error
	killProcessFn             func(proc *FuseProcess) error
	reapAdoptedFn             func(proc *FuseProcess)
	reapUnmanagedFn           func(pid int)
	updateAdoptedPIDFn        func(mntPath, clusterID string, oldPID, newPID int, generation uint64) error
	beforeSyncMountStateFn    func(proc *FuseProcess)
	beforeMountReadyStateSync func()
	wait4Fn                   func(pid int, status *syscall.WaitStatus, options int, rusage *syscall.Rusage) (int, error)
	reapTimeout               time.Duration
	reapInterval              time.Duration
	spawnFuseFn               func(context.Context, fuseSpawnRequest) (*FuseProcess, error)
	exitReconcileTimeout      time.Duration
	mountIdentityFn           func(mntPath string) (string, error)
	verifyMountPointFn        func(mntPath string) error
	launchVerifyTimeout       time.Duration
	launchVerifyPollInterval  time.Duration
}

// stageOwnership binds a foreground StartFuseProcess runtime sync to the
// persisted staged reference captured before spawning.
type stageOwnership struct {
	volumeID string
	token    uint64
}

func (fm *FuseManager) lockMountOp(key string) func() {
	fm.mountOpsMu.Lock()
	if fm.mountOps == nil {
		fm.mountOps = make(map[string]*sync.Mutex)
	}
	mu := fm.mountOps[key]
	if mu == nil {
		mu = &sync.Mutex{}
		fm.mountOps[key] = mu
	}
	fm.mountOpsMu.Unlock()
	mu.Lock()
	return mu.Unlock
}

func (fm *FuseManager) currentMountIdentity(mntPath string) (string, error) {
	if fm.mountIdentityFn != nil {
		return fm.mountIdentityFn(mntPath)
	}
	return mountIDForPath(mntPath)
}

type mountProbeKey struct {
	mntPath    string
	generation uint64
}

type mountProbe struct {
	done chan struct{}
	err  error
}

type fuseProcInfo struct {
	PID       int
	StartTime string
	MntPath   string
	ClusterID string
}

type fuseSpawnRequest struct {
	MntPath     string
	ClusterID   string
	MasterAddrs string
	FSPath      string
	MountKey    string
	FuseParams  map[string]string
}

// FuseProcess represents a running FUSE process
type FuseProcess struct {
	MntPath     string
	ClusterID   string
	MasterAddrs string
	FSPath      string
	PID         int
	StartTime   string
	Cmd         *exec.Cmd
	StartedAt   time.Time
	exiting     bool
	adopted     bool
	generation  uint64
}

// NewFuseManager creates a new FUSE manager
func NewFuseManager(mountState *MountState) *FuseManager {
	fm := &FuseManager{
		mountState:           mountState,
		processes:            make(map[string]*FuseProcess),
		mountedInTable:       mountTableHas,
		lazyUnmount:          umountLazy,
		exitReconcileTimeout: defaultExitReconcileTimeout,
	}

	// Start health checker
	fm.healthCheck = NewHealthChecker(fm)
	go fm.healthCheck.Start()

	return fm
}

// getProcessKey generates a key for process map
func getProcessKey(mntPath, clusterID string) string {
	return fmt.Sprintf("%s@%s", mntPath, clusterID)
}

// isCurrentProcessLocked reports whether proc still owns the mount key and is
// not on its exit path. Callers re-check this after releasing fm.mutex for a
// probe, so a daemon replaced or retired meanwhile cannot be reused.
func (fm *FuseManager) isCurrentProcessLocked(key string, proc *FuseProcess) bool {
	current, ok := fm.processes[key]
	return ok && current == proc && !current.exiting
}

// ensureProcessGenerationLocked stamps a process instance with its monotonic
// generation so runtime persistence can reject stale foreground writes.
// Callers must hold fm.mutex.
func (fm *FuseManager) ensureProcessGenerationLocked(proc *FuseProcess) uint64 {
	if proc.generation == 0 {
		proc.generation = nextRuntimeGeneration()
	}
	return proc.generation
}

// StartFuseProcess ensures a healthy FUSE mount exists for the given mount
// point. It reuses a live daemon after PID takeover (SIGUSR1 hot restart),
// restages a stale mount, and records the effective PID in the mount state.
func (fm *FuseManager) StartFuseProcess(ctx context.Context, mntPath, clusterID, masterAddrs, fsPath string, fuseParams map[string]string, ownership ...stageOwnership) error {
	key := getProcessKey(mntPath, clusterID)
	var owned *stageOwnership
	if len(ownership) > 0 && ownership[0].volumeID != "" {
		o := ownership[0]
		owned = &o
	}

	for attempt := 0; ; attempt++ {
		fm.mutex.Lock()
		proc, live := fm.reconcileLocked(key, mntPath, clusterID, nil)
		if live {
			generation := proc.generation
			// Probing a FUSE root can block for the probe timeout. Do it without
			// fm.mutex so one stalled mount cannot freeze every other mount.
			fm.mutex.Unlock()
			healthy, err := fm.mountReadyForReuse(mntPath, generation)
			if err != nil {
				return err
			}
			if healthy {
				fm.mutex.Lock()
				current := fm.isCurrentProcessLocked(key, proc)
				fm.mutex.Unlock()
				if current {
					unlockLifecycle, err := fm.lockMountLifecycle(ctx, mntPath, clusterID)
					if err != nil {
						return err
					}
					fm.mutex.Lock()
					current = fm.isCurrentProcessLocked(key, proc)
					fm.mutex.Unlock()
					if !current {
						unlockLifecycle()
						if attempt+1 >= maxStartReconcileAttempts {
							return fmt.Errorf("FUSE process for %s changed while probing", key)
						}
						continue
					}
					var snapshot *MountInfo
					if fm.mountState != nil {
						volumeID, token := "", uint64(0)
						if owned != nil {
							volumeID, token = owned.volumeID, owned.token
						}
						snapshot, err = fm.mountState.CheckStageOwnershipSnapshot(mntPath, clusterID, volumeID, token)
						if err != nil {
							unlockLifecycle()
							return err
						}
					}
					var baseGeneration uint64
					if snapshot != nil {
						baseGeneration = snapshot.runtimeGeneration
					}
					klog.Infof("FUSE mount %s is already live (PID: %d), reusing", mntPath, proc.PID)
					err = fm.syncMountStateFresh(proc, masterAddrs, fsPath, owned, baseGeneration)
					unlockLifecycle()
					if err != nil && !(owned == nil && errors.Is(err, errStageOwnershipLost)) {
						return err
					}
					if err != nil {
						klog.Infof("Skipping stale foreground FUSE runtime sync for %s@%s: PID %d was superseded",
							proc.MntPath, clusterID, proc.PID)
					}
					return nil
				}
				if attempt+1 >= maxStartReconcileAttempts {
					return fmt.Errorf("FUSE process for %s changed while probing", key)
				}
				continue
			}
			// The live daemon's mount is unusable; restage it under the cross-process
			// lifecycle lock below.
		} else {
			fm.mutex.Unlock()
		}

		unlockLifecycle, err := fm.lockMountLifecycle(ctx, mntPath, clusterID)
		if err != nil {
			return err
		}
		var baseGeneration uint64
		if fm.mountState != nil {
			volumeID, token := "", uint64(0)
			if owned != nil {
				volumeID, token = owned.volumeID, owned.token
			}
			snapshot, err := fm.mountState.CheckStageOwnershipSnapshot(mntPath, clusterID, volumeID, token)
			if err != nil {
				unlockLifecycle()
				return err
			}
			if snapshot != nil {
				baseGeneration = snapshot.runtimeGeneration
			}
		}

		fm.mutex.Lock()
		var procNow *FuseProcess
		if existing, exists := fm.processes[key]; exists && !existing.exiting && fm.processAlive(existing) {
			fm.ensureProcessGenerationLocked(existing)
			procNow = existing
		}
		if procNow != nil && procNow != proc {
			// The process entry changed while waiting for the lifecycle lock; probe the
			// new process before deciding whether it can be reused.
			fm.mutex.Unlock()
			unlockLifecycle()
			if attempt+1 >= maxStartReconcileAttempts {
				return fmt.Errorf("FUSE process for %s changed while probing", key)
			}
			continue
		}
		var retired []*FuseProcess
		if procNow != nil {
			if !fm.isCurrentProcessLocked(key, procNow) || !fm.processAlive(procNow) {
				fm.mutex.Unlock()
				unlockLifecycle()
				if attempt+1 >= maxStartReconcileAttempts {
					return fmt.Errorf("FUSE process for %s changed while probing", key)
				}
				continue
			}
			klog.Warningf("FUSE process %s (PID: %d) is alive but mount %s is not usable, restaging", key, procNow.PID, mntPath)
			if err := fm.retireProcessLocked(procNow); err != nil {
				fm.mutex.Unlock()
				unlockLifecycle()
				return fmt.Errorf("failed to stop unhealthy FUSE process %d for %s: %w", procNow.PID, mntPath, err)
			}
			delete(fm.processes, key)
			retired = append(retired, procNow)
		} else if existing, exists := fm.processes[key]; exists {
			// An exiting daemon keeps its entry until its handler finishes
			// adopting a successor or removing it; the spawn below overwrites it
			// when this start wins the race. Non-exiting dead entries are
			// removed here.
			if !existing.exiting {
				fm.reapAdopted(existing)
				delete(fm.processes, key)
				retired = append(retired, existing)
			}
		}

		// A stale daemon discovered outside the process map must not race with
		// the replacement daemon on the same mount point. If it cannot be
		// stopped, abort before changing the mount or spawning a replacement.
		if err := fm.killStrayProcessesLocked(mntPath, retired); err != nil {
			fm.mutex.Unlock()
			unlockLifecycle()
			return err
		}

		// Bring the mount point into a state a fresh FUSE process can mount on.
		// An unowned mount left by a previous plugin is detached and restaged,
		// and leftovers in an unmounted directory are cleared.
		reuse, err := fm.prepareMountPoint(mntPath, key)
		if err != nil {
			fm.mutex.Unlock()
			unlockLifecycle()
			return err
		}
		if reuse {
			fm.mutex.Unlock()
			unlockLifecycle()
			return nil
		}

		spawn := fm.spawnFuseFn
		if spawn == nil {
			spawn = fm.launchFuseProcess
		}
		// Spawning waits for the daemon to mount using bounded readiness polling.
		// Release fm.mutex so one slow mount cannot serialize staging of unrelated
		// mounts; the cross-process lifecycle lock keeps starts and teardown for this
		// mount serialized, and the map is re-checked after re-locking.
		fm.mutex.Unlock()
		spawned, err := spawn(ctx, fuseSpawnRequest{
			MntPath:     mntPath,
			ClusterID:   clusterID,
			MasterAddrs: masterAddrs,
			FSPath:      fsPath,
			MountKey:    key,
			FuseParams:  fuseParams,
		})
		fm.mutex.Lock()
		if err != nil {
			fm.mutex.Unlock()
			unlockLifecycle()
			return err
		}
		proc = spawned
		if existing, ok := fm.processes[key]; ok && existing != proc && !existing.exiting && fm.processAlive(existing) {
			if !sameProcessIdentity(existing.PID, existing.StartTime, proc.PID, proc.StartTime) {
				// A concurrent start won the race. Keep its daemon and discard ours
				// rather than replacing a mount other requests may already use.
				fm.mutex.Unlock()
				stopSpawnedProcess(proc)
				unlockLifecycle()
				return fmt.Errorf("FUSE process for %s was started concurrently (PID: %d)", key, existing.PID)
			}
			// A concurrent MountReady adopted this child and stored an unowned entry
			// for the same daemon. Keep the spawned entry so its owned Cmd drives
			// monitoring, and preserve the generation for the same process instance.
			if proc.generation == 0 {
				proc.generation = existing.generation
			}
		}
		if proc.MntPath == "" {
			proc.MntPath = mntPath
		}
		if proc.ClusterID == "" {
			proc.ClusterID = clusterID
		}
		if proc.MasterAddrs == "" {
			proc.MasterAddrs = masterAddrs
		}
		if proc.FSPath == "" {
			proc.FSPath = fsPath
		}
		if proc.StartedAt.IsZero() {
			proc.StartedAt = time.Now()
		}
		fm.ensureProcessGenerationLocked(proc)
		fm.processes[key] = proc
		fm.mutex.Unlock()

		klog.Infof("Started FUSE process for %s (PID: %d)", key, proc.PID)

		// Monitor process in background
		go fm.monitorProcess(key, proc)

		spawnedMountID, identityErr := fm.currentMountIdentity(mntPath)
		if identityErr != nil {
			klog.Warningf("Failed to capture mount identity for %s after spawn: %v", key, identityErr)
		}
		if err := fm.syncMountStateFresh(proc, masterAddrs, fsPath, owned, baseGeneration); err != nil {
			if owned != nil && errors.Is(err, errStageOwnershipLost) {
				fm.stopFailedOwnedProcess(key, proc, spawnedMountID)
			}
			unlockLifecycle()
			return fmt.Errorf("FUSE started (PID %d) but mount state was not recorded: %w", proc.PID, err)
		}
		unlockLifecycle()
		return nil
	}
}

func (fm *FuseManager) launchFuseProcess(ctx context.Context, req fuseSpawnRequest) (*FuseProcess, error) {
	fuseBinaryPath := ResolveFuseBinaryPath()
	fuseArgv := BuildFuseExecArgs(FuseExecArgsInput{
		MasterAddrs: req.MasterAddrs,
		FSPath:      req.FSPath,
		MntPath:     req.MntPath,
		Passthrough: req.FuseParams,
	})
	args := []string{fuseBinaryPath}
	if debugEnabled := os.Getenv("FUSE_DEBUG_ENABLED"); debugEnabled == "true" || debugEnabled == "1" {
		// BuildFuseExecArgs already emits --debug when the volume enables it.
		if req.FuseParams["debug"] != "true" {
			args = append(args, "-d")
		}
		klog.Infof("FUSE debug mode enabled for %s", req.MountKey)
	}
	args = append(args, fuseArgv...)

	// Use background context for FUSE process, as it should run independently
	// of the request context. The request context may be cancelled after the
	// request completes, which would terminate the FUSE process.
	cmd := exec.CommandContext(context.Background(), args[0], args[1:]...)

	// Set up log file
	logFile := filepath.Join("/tmp", fmt.Sprintf("curvine-fuse-%s.log", strings.ReplaceAll(req.MountKey, "/", "_")))
	logFileHandle, err := os.OpenFile(logFile, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return nil, fmt.Errorf("failed to create log file: %v", err)
	}
	defer logFileHandle.Close()

	cmd.Stdout = logFileHandle
	cmd.Stderr = logFileHandle

	// Start process
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("failed to start FUSE process: %v", err)
	}

	if cmd.Process == nil {
		return nil, fmt.Errorf("FUSE process failed to start")
	}
	startTime, _ := procStartTime(cmd.Process.Pid)
	processAlive := func() bool {
		return fm.processAlive(&FuseProcess{PID: cmd.Process.Pid, StartTime: startTime})
	}

	// FUSE mount points may take a moment to become accessible. Poll for
	// readiness with a bounded total timeout instead of sleeping a fixed time.
	klog.Infof("Verifying mount point %s for FUSE process (PID: %d)", req.MntPath, cmd.Process.Pid)
	ready, verifyErr := fm.waitForLaunchMountReady(req.MntPath, processAlive)
	if !ready {
		if verifyErr != nil {
			// Kill the process if mount failed. A kill failure (e.g. ESRCH for a
			// daemon that already exited) must not turn into an unbounded wait.
			klog.Errorf("Mount point verification failed for %s: %v", req.MntPath, verifyErr)
			if killErr := cmd.Process.Kill(); killErr != nil && !errors.Is(killErr, os.ErrProcessDone) {
				klog.Warningf("Failed to kill FUSE process %d after verification failure: %v", cmd.Process.Pid, killErr)
			}
			reaped := make(chan struct{})
			go func() {
				_, _ = cmd.Process.Wait()
				close(reaped)
			}()
			select {
			case <-reaped:
			case <-time.After(2 * time.Second):
				klog.Warningf("Timed out waiting for FUSE process %d to exit after verification failure", cmd.Process.Pid)
			}
			// Do not leave a half-initialized directory behind: the next retry
			// would otherwise fail with "Mnt ... is not empty".
			if cleanupErr := fm.cleanupMountPoint(req.MntPath); cleanupErr != nil {
				klog.Warningf("Failed to clean up mount point %s after verification failure: %v", req.MntPath, cleanupErr)
			}
			return nil, fmt.Errorf("failed to verify mount point: %w", verifyErr)
		}
		// Timeout without a probe error - assume mount is OK if process is running
		klog.Warningf("Mount point verification timeout for %s, but FUSE process is running (PID: %d)", req.MntPath, cmd.Process.Pid)
	} else {
		klog.Infof("Mount point %s verified successfully", req.MntPath)
	}

	return &FuseProcess{
		MntPath:     req.MntPath,
		ClusterID:   req.ClusterID,
		MasterAddrs: req.MasterAddrs,
		FSPath:      req.FSPath,
		PID:         cmd.Process.Pid,
		StartTime:   startTime,
		Cmd:         cmd,
		StartedAt:   time.Now(),
	}, nil
}

func (fm *FuseManager) waitForLaunchMountReady(mntPath string, processAlive func() bool) (bool, error) {
	verify := fm.verifyMountPointFn
	if verify == nil {
		verify = fm.verifyMountPoint
	}
	timeout := fm.launchVerifyTimeout
	if timeout <= 0 {
		timeout = fuseLaunchVerifyTimeout
	}
	interval := fm.launchVerifyPollInterval
	if interval <= 0 {
		interval = fuseLaunchVerifyPollInterval
	}
	return waitForMountReady(mntPath, verify, timeout, interval, processAlive)
}

func fuseProcessExitedError(lastErr error) error {
	if lastErr == nil {
		return errFuseLaunchProcessExited
	}
	return fmt.Errorf("%w: %v", errFuseLaunchProcessExited, lastErr)
}

func waitForMountReady(mntPath string, verify func(string) error, timeout, interval time.Duration, processAlive func() bool) (bool, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	var lastErr error
	for {
		if processAlive != nil && !processAlive() {
			return false, fuseProcessExitedError(lastErr)
		}
		result := make(chan error, 1)
		go func() {
			result <- verify(mntPath)
		}()
		select {
		case err := <-result:
			if err == nil {
				return true, nil
			}
			lastErr = err
		case <-ctx.Done():
			if processAlive != nil && !processAlive() {
				return false, fuseProcessExitedError(lastErr)
			}
			return false, lastErr
		}
		if processAlive != nil && !processAlive() {
			return false, fuseProcessExitedError(lastErr)
		}

		timer := time.NewTimer(interval)
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			if processAlive != nil && !processAlive() {
				return false, fuseProcessExitedError(lastErr)
			}
			return false, lastErr
		case <-timer.C:
		}
	}
}

// stopSpawnedProcess terminates and reaps a daemon this call started but lost a
// race for. Fake processes from test seams have no handle and are left alone.
func stopSpawnedProcess(proc *FuseProcess) {
	if proc == nil || proc.Cmd == nil || proc.Cmd.Process == nil {
		return
	}
	_ = proc.Cmd.Process.Kill()
	_, _ = proc.Cmd.Process.Wait()
}

func (fm *FuseManager) stopFailedOwnedProcess(key string, proc *FuseProcess, capturedMountID string) {
	fm.mutex.Lock()
	current, ok := fm.processes[key]
	if !ok || current != proc {
		fm.mutex.Unlock()
		return
	}
	if err := fm.retireProcessLocked(proc); err != nil {
		fm.mutex.Unlock()
		klog.Errorf("Failed to stop unrecorded FUSE process %d for %s: %v", proc.PID, key, err)
		return
	}
	delete(fm.processes, key)
	fm.mutex.Unlock()

	if capturedMountID == "" {
		return
	}
	currentMountID, err := fm.currentMountIdentity(proc.MntPath)
	if err != nil {
		klog.Warningf("Skipping detach for failed FUSE spawn %s: cannot resolve mount identity: %v", key, err)
		return
	}
	if currentMountID != capturedMountID {
		klog.Warningf("Skipping detach for failed FUSE spawn %s: mount identity changed from %q to %q",
			key, capturedMountID, currentMountID)
		return
	}
	lazyUnmount := fm.lazyUnmount
	if lazyUnmount == nil {
		lazyUnmount = umountLazy
	}
	if err := lazyUnmount(proc.MntPath); err != nil {
		klog.Errorf("Failed to detach mount %s for failed FUSE spawn %s: %v", proc.MntPath, key, err)
	}
}

// syncMountState records the effective FUSE runtime in the persisted state.
// UpsertMountRuntime updates the PID in place and preserves existing volume
// references, so a restage cannot drop a volume a concurrent publish added.
func (fm *FuseManager) processGeneration(proc *FuseProcess) uint64 {
	fm.mutex.RLock()
	defer fm.mutex.RUnlock()
	return proc.generation
}

func (fm *FuseManager) syncMountState(proc *FuseProcess, masterAddrs, fsPath string, owned *stageOwnership) error {
	if fm.mountState == nil {
		return nil
	}
	if fm.beforeSyncMountStateFn != nil {
		fm.beforeSyncMountStateFn(proc)
	}
	clusterID := proc.ClusterID
	if clusterID == "" {
		clusterID = GenerateClusterID(masterAddrs)
	}
	if owned == nil {
		if existing, ok := fm.mountState.GetMount(proc.MntPath, clusterID); ok &&
			existing.FusePID == proc.PID && existing.FSPath != "" && existing.MasterAddrs != "" {
			return nil
		}
	}
	if masterAddrs == "" {
		masterAddrs = proc.MasterAddrs
	}
	if fsPath == "" {
		fsPath = proc.FSPath
	}
	info := &MountInfo{
		MntPath:     proc.MntPath,
		FSPath:      fsPath,
		MasterAddrs: masterAddrs,
		ClusterID:   clusterID,
		FusePID:     proc.PID,
		RefCount:    0,
		Volumes:     []string{},
	}
	generation := fm.processGeneration(proc)
	var (
		updated bool
		err     error
	)
	if owned != nil {
		updated, err = fm.mountState.SyncMountRuntimeOwned(info, generation, owned.volumeID, owned.token)
	} else {
		updated, err = fm.mountState.SyncMountRuntime(info, generation)
	}
	if err != nil {
		return err
	}
	if !updated {
		klog.Infof("Skipping stale foreground FUSE runtime sync for %s@%s: PID %d was superseded",
			proc.MntPath, clusterID, proc.PID)
	}
	return nil
}

// syncMountStateFresh records the spawned or reused daemon against the runtime
// generation captured before the lifecycle lock was released for the probe or
// spawn. It allocates a generation above the latest persisted table and rejects
// overwriting a mount that another instance changed meanwhile.
func (fm *FuseManager) syncMountStateFresh(proc *FuseProcess, masterAddrs, fsPath string, owned *stageOwnership, baseGeneration uint64) error {
	if fm.mountState == nil {
		return nil
	}
	if fm.beforeSyncMountStateFn != nil {
		fm.beforeSyncMountStateFn(proc)
	}
	clusterID := proc.ClusterID
	if clusterID == "" {
		clusterID = GenerateClusterID(masterAddrs)
	}
	if owned == nil {
		if existing, ok := fm.mountState.GetMount(proc.MntPath, clusterID); ok &&
			existing.FusePID == proc.PID && existing.FSPath != "" && existing.MasterAddrs != "" {
			return nil
		}
	}
	if masterAddrs == "" {
		masterAddrs = proc.MasterAddrs
	}
	if fsPath == "" {
		fsPath = proc.FSPath
	}
	info := &MountInfo{
		MntPath:     proc.MntPath,
		FSPath:      fsPath,
		MasterAddrs: masterAddrs,
		ClusterID:   clusterID,
		FusePID:     proc.PID,
		RefCount:    0,
		Volumes:     []string{},
	}
	volumeID, token := "", uint64(0)
	if owned != nil {
		volumeID, token = owned.volumeID, owned.token
	}
	assigned, updated, err := fm.mountState.SyncMountRuntimeFresh(info, fm.processGeneration(proc), baseGeneration, volumeID, token)
	if err != nil {
		return err
	}
	if updated && assigned != 0 {
		fm.mutex.Lock()
		proc.generation = assigned
		fm.mutex.Unlock()
	}
	if !updated {
		klog.Infof("Skipping stale foreground FUSE runtime sync for %s@%s: PID %d was superseded",
			proc.MntPath, clusterID, proc.PID)
	}
	return nil
}

func (fm *FuseManager) updateStatePID(mntPath, clusterID string, pid int) error {
	if fm.mountState == nil {
		return nil
	}
	if existing, ok := fm.mountState.GetMount(mntPath, clusterID); ok && existing.FusePID == pid {
		return nil
	}
	return fm.mountState.UpdateFusePID(mntPath, clusterID, pid)
}

// updateAdoptedStatePID persists a hot-restart successor PID only while the
// mount still records the exited process. A concurrent restage may already have
// persisted a newer process, and this background path must not overwrite it.
func (fm *FuseManager) updateAdoptedStatePID(mntPath, clusterID string, oldPID, newPID int, generation uint64) error {
	if fm.updateAdoptedPIDFn != nil {
		return fm.updateAdoptedPIDFn(mntPath, clusterID, oldPID, newPID, generation)
	}
	if fm.mountState == nil {
		return nil
	}
	updated, err := fm.mountState.UpdateFusePIDForAdoption(mntPath, clusterID, oldPID, newPID, generation)
	if err != nil {
		return err
	}
	if !updated {
		klog.Infof("Skipping stale adopted FUSE PID %d -> %d for %s@%s: mount state already records another process",
			oldPID, newPID, mntPath, clusterID)
	}
	return nil
}

// MountReady reports whether the FUSE process and its kernel mount for this
// mount key are live and its persisted PID is current. It never spawns a
// daemon; callers use it to avoid publishing through a dead mount.
func (fm *FuseManager) MountReady(mntPath, clusterID string) (bool, error) {
	key := getProcessKey(mntPath, clusterID)
	fm.mutex.Lock()
	proc, live := fm.reconcileLocked(key, mntPath, clusterID, nil)
	var probeGeneration uint64
	if live {
		probeGeneration = proc.generation
	}
	fm.mutex.Unlock()
	if !live {
		return false, nil
	}

	// The probe may block; run it without fm.mutex and re-check the process
	// entry afterwards so a replaced daemon cannot publish through a stale one.
	healthy, err := fm.mountReadyForReuse(mntPath, probeGeneration)
	if err != nil || !healthy {
		return false, err
	}
	fm.mutex.Lock()
	stillCurrent := fm.isCurrentProcessLocked(key, proc)
	procGeneration := proc.generation
	var statePID int
	var stateExists bool
	if stillCurrent && fm.mountState != nil {
		existing, ok := fm.mountState.GetMount(mntPath, clusterID)
		if ok {
			statePID = existing.FusePID
			stateExists = true
		}
	}
	fm.mutex.Unlock()
	if !stillCurrent {
		return false, nil
	}
	if fm.beforeMountReadyStateSync != nil {
		fm.beforeMountReadyStateSync()
	}
	if fm.mountState != nil {
		if !stateExists {
			return false, nil
		}
		if statePID != proc.PID {
			updated, err := fm.mountState.UpdateFusePIDIfMatches(mntPath, clusterID, statePID, proc.PID, procGeneration)
			if err != nil {
				return false, err
			}
			if !updated {
				return false, nil
			}
		}
	}
	return true, nil
}

// StopFuseProcess stops a FUSE process and clears its mount state.
func (fm *FuseManager) StopFuseProcess(ctx context.Context, mntPath, clusterID string) error {
	return fm.StopFuseProcessFenced(ctx, mntPath, clusterID, "")
}

func (fm *FuseManager) verifyTeardownClaim(mntPath, clusterID, claimID string) (bool, error) {
	if claimID == "" || fm.mountState == nil {
		return false, nil
	}
	err := fm.mountState.CheckTeardownClaim(mntPath, clusterID, claimID)
	if err == nil {
		return false, nil
	}
	if errors.Is(err, errMountTeardownCompleted) {
		return true, nil
	}
	return false, err
}

// StopFuseProcessFenced stops a FUSE process only while claimID still owns the
// persisted teardown lease. The lease is revalidated immediately before each
// destructive step so a delayed instance cannot unmount or signal a replacement
// mount created after another owner completed teardown. A missing mount record
// means teardown already completed and returns success before side effects.
func (fm *FuseManager) StopFuseProcessFenced(ctx context.Context, mntPath, clusterID, claimID string) error {
	key := getProcessKey(mntPath, clusterID)
	unlockMount := fm.lockMountOp(key)
	defer unlockMount()

	checkClaim := func() (bool, error) {
		done, err := fm.verifyTeardownClaim(mntPath, clusterID, claimID)
		if err != nil {
			return false, fmt.Errorf("failed to verify teardown claim for %s: %w", key, err)
		}
		if done {
			klog.Infof("Teardown for %s already completed, skipping cleanup", key)
		}
		return done, nil
	}
	if done, err := checkClaim(); err != nil || done {
		return err
	}
	originalMountID, err := fm.currentMountIdentity(mntPath)
	if err != nil {
		return fmt.Errorf("failed to resolve mount identity for %s: %w", key, err)
	}
	verifyMountIdentity := func(allowMissing bool) error {
		current, err := fm.currentMountIdentity(mntPath)
		if err != nil {
			return fmt.Errorf("failed to resolve mount identity for %s: %w", key, err)
		}
		if current == originalMountID {
			return nil
		}
		if allowMissing && current == "" && originalMountID != "" {
			return nil
		}
		return fmt.Errorf("%w: mount %s identity changed from %q to %q during teardown",
			errMountTeardownFenced, key, originalMountID, current)
	}

	fm.mutex.Lock()
	proc, exists := fm.processes[key]
	fm.mutex.Unlock()

	var retired []*FuseProcess
	if !exists {
		klog.Warningf("FUSE process not found for %s, cleaning up mount and state", key)
	} else {
		if done, err := checkClaim(); err != nil || done {
			return err
		}
		if err := verifyMountIdentity(false); err != nil {
			return err
		}
		fm.mutex.Lock()
		current, ok := fm.processes[key]
		if !ok || current != proc {
			fm.mutex.Unlock()
			return fmt.Errorf("%w: FUSE process entry for %s changed during teardown", errMountTeardownFenced, key)
		}
		// Keep the process entry and mount state until the daemon is actually
		// signalled: a failed kill must leave the ownership record behind so a
		// retried Unstage can find it again.
		if err := fm.retireProcessLocked(proc); err != nil {
			fm.mutex.Unlock()
			return fmt.Errorf("failed to stop FUSE process %d for %s: %w", proc.PID, mntPath, err)
		}
		delete(fm.processes, key)
		retired = append(retired, proc)
		fm.mutex.Unlock()
	}

	// Secret I/O and mount identity checks stay outside fm.mutex so slow API
	// reads for one mount cannot stall unrelated mounts' lifecycle operations.
	if done, err := checkClaim(); err != nil || done {
		return err
	}
	if err := verifyMountIdentity(false); err != nil {
		return err
	}
	unlockLifecycle, err := fm.lockMountLifecycle(ctx, mntPath, clusterID)
	if err != nil {
		return fmt.Errorf("failed to lock mount lifecycle for %s: %w", key, err)
	}
	defer unlockLifecycle()
	// Another instance may have completed teardown and restaged while this
	// instance waited for the lifecycle lock. Revalidate before any destructive
	// side effect.
	if done, err := checkClaim(); err != nil || done {
		return err
	}
	if err := verifyMountIdentity(false); err != nil {
		return err
	}
	lazyUnmount := fm.lazyUnmount
	if lazyUnmount == nil {
		lazyUnmount = umountLazy
	}
	if err := lazyUnmount(mntPath); err != nil {
		return fmt.Errorf("failed to unmount %s: %w", mntPath, err)
	}

	if done, err := checkClaim(); err != nil || done {
		return err
	}
	if err := verifyMountIdentity(true); err != nil {
		return err
	}
	// Stop a successor or stray daemon still serving this mount point.
	fm.mutex.Lock()
	if err := fm.killStrayProcessesLocked(mntPath, retired); err != nil {
		fm.mutex.Unlock()
		return err
	}
	fm.mutex.Unlock()

	// Remove from mount state only after teardown succeeded. If this fails the
	// persisted entry remains the ownership record for a retried Unstage. The
	// Secret write has its own conflict retries, so it runs outside fm.mutex:
	// a slow API server must not block lifecycle operations for other mounts.
	// Stage/Unstage for this mount stay serialized by the node lifecycle lock.
	if fm.mountState != nil {
		var err error
		if claimID != "" {
			err = fm.mountState.RemoveMountIfClaimed(mntPath, clusterID, claimID)
		} else {
			err = fm.mountState.RemoveMount(mntPath, clusterID)
		}
		if err != nil {
			return fmt.Errorf("failed to remove mount state for %s: %w", key, err)
		}
	}

	klog.Infof("Stopped FUSE process for %s", key)
	return nil
}

// cleanupOrphanMount detaches a runtime mount that has no mount-state entry and
// stops every daemon still serving that mount point without touching persisted
// mount state. The caller must have verified that no mount-state entry owns the
// path and must not already hold FuseManager's operation or mount lock for it.
func (fm *FuseManager) cleanupOrphanMount(ctx context.Context, mntPath, clusterID string) error {
	key := getProcessKey(mntPath, clusterID)
	unlockMount := fm.lockMountOp(key)
	defer unlockMount()
	unlockLifecycle, err := fm.lockMountLifecycle(ctx, mntPath, clusterID)
	if err != nil {
		return fmt.Errorf("failed to lock mount lifecycle for %s: %w", key, err)
	}
	defer unlockLifecycle()

	lazyUnmount := fm.lazyUnmount
	if lazyUnmount == nil {
		lazyUnmount = umountLazy
	}
	if err := lazyUnmount(mntPath); err != nil {
		return fmt.Errorf("failed to unmount %s: %w", mntPath, err)
	}

	fm.mutex.Lock()
	var tracked []*FuseProcess
	var trackedKeys []string
	for procKey, proc := range fm.processes {
		if proc != nil && proc.MntPath == mntPath {
			tracked = append(tracked, proc)
			trackedKeys = append(trackedKeys, procKey)
		}
	}
	for i, proc := range tracked {
		if err := fm.retireProcessLocked(proc); err != nil {
			fm.mutex.Unlock()
			return fmt.Errorf("failed to stop FUSE process %d for %s: %w", proc.PID, mntPath, err)
		}
		if current, ok := fm.processes[trackedKeys[i]]; ok && current == proc {
			delete(fm.processes, trackedKeys[i])
		}
	}
	if err := fm.killStrayProcessesLocked(mntPath, tracked); err != nil {
		fm.mutex.Unlock()
		return err
	}
	fm.mutex.Unlock()
	return nil
}

// GetFuseProcess retrieves FUSE process information
func (fm *FuseManager) GetFuseProcess(mntPath, clusterID string) (*FuseProcess, bool) {
	fm.mutex.RLock()
	defer fm.mutex.RUnlock()

	key := getProcessKey(mntPath, clusterID)
	proc, exists := fm.processes[key]
	if exists {
		// Return a copy
		procCopy := *proc
		return &procCopy, true
	}
	return nil, false
}

func (fm *FuseManager) processAlive(proc *FuseProcess) bool {
	if proc == nil || proc.PID <= 0 {
		return false
	}
	if fm.processAliveFn != nil {
		return fm.processAliveFn(proc.PID)
	}
	if !isProcessRunning(proc.PID) {
		return false
	}
	startTime, alive := procStartTimeIfLive(proc.PID)
	if !alive {
		return false
	}
	if proc.StartTime != "" && startTime != proc.StartTime {
		return false
	}
	return true
}

func (fm *FuseManager) discoverFuseProcesses(mntPath string) []fuseProcInfo {
	if fm.listFuseProcsFn != nil {
		return fm.listFuseProcsFn(mntPath)
	}
	return listFuseProcesses(mntPath)
}

func killPIDWithIdentity(pid int, startTime string) error {
	if pid <= 0 {
		return nil
	}
	if startTime == "" {
		return fmt.Errorf("refusing to signal PID %d without a recorded start time", pid)
	}
	fd, err := unix.PidfdOpen(pid, 0)
	if err != nil {
		return err
	}
	defer unix.Close(fd)
	_, currentStart, err := procStat(pid)
	if err != nil {
		return err
	}
	if currentStart != startTime {
		// A changed start time proves the recorded daemon is already gone; the
		// PID now belongs to an unrelated process. Treat it as ESRCH, matching
		// the owned-handle fallback, so teardown can detach the stale mount.
		return syscall.ESRCH
	}
	return unix.PidfdSendSignal(fd, unix.SIGKILL, nil, 0)
}

func killProcessIdentity(proc *FuseProcess) error {
	if proc == nil || proc.PID <= 0 {
		return nil
	}
	if proc.Cmd != nil && proc.Cmd.Process != nil && proc.Cmd.Process.Pid != proc.PID {
		return fmt.Errorf("owned process handle PID %d does not match recorded PID %d", proc.Cmd.Process.Pid, proc.PID)
	}
	// Prefer pidfd plus start-time signaling for owned children too: once the
	// monitor has reaped the child its PID can be reused, and a raw kill on the
	// os.Process handle would then signal an unrelated process.
	if proc.StartTime != "" {
		err := killPIDWithIdentity(proc.PID, proc.StartTime)
		if err == nil || errors.Is(err, syscall.ESRCH) || errors.Is(err, fs.ErrNotExist) {
			return err
		}
		if proc.Cmd == nil || proc.Cmd.Process == nil || !pidfdUnavailable(err) {
			return err
		}
		// Some container runtimes block pidfd_open. An owned child still has a
		// handle, so re-verify its identity through /proc right before killing.
		klog.Warningf("pidfd signaling unavailable for PID %d (%v), using owned process handle", proc.PID, err)
		state, currentStart, statErr := procStat(proc.PID)
		if statErr != nil {
			if errors.Is(statErr, fs.ErrNotExist) {
				return syscall.ESRCH
			}
			return statErr
		}
		if currentStart != proc.StartTime || procStateIsGone(state) {
			return syscall.ESRCH
		}
	}
	if proc.Cmd != nil && proc.Cmd.Process != nil {
		err := proc.Cmd.Process.Kill()
		if errors.Is(err, os.ErrProcessDone) {
			return syscall.ESRCH
		}
		return err
	}
	return fmt.Errorf("refusing to signal PID %d without a recorded start time", proc.PID)
}

// pidfdUnavailable reports errors that mean the kernel or container runtime
// does not provide pidfd_open, as opposed to the target being gone.
func pidfdUnavailable(err error) bool {
	return errors.Is(err, syscall.EPERM) || errors.Is(err, syscall.EACCES) ||
		errors.Is(err, syscall.ENOSYS) || errors.Is(err, syscall.EINVAL)
}

func (fm *FuseManager) killFuseProcInfo(info fuseProcInfo) error {
	if info.PID <= 0 {
		return nil
	}
	if fm.killPIDFn != nil {
		return fm.killPIDFn(info.PID)
	}
	return killPIDWithIdentity(info.PID, info.StartTime)
}

func (fm *FuseManager) killProcessLocked(proc *FuseProcess) error {
	if proc == nil {
		return nil
	}
	var err error
	switch {
	case fm.killProcessFn != nil:
		err = fm.killProcessFn(proc)
	case fm.killPIDFn != nil:
		err = fm.killPIDFn(proc.PID)
	default:
		err = killProcessIdentity(proc)
	}
	if err != nil && !errors.Is(err, syscall.ESRCH) && !errors.Is(err, fs.ErrNotExist) {
		klog.Errorf("Failed to kill FUSE process %d: %v", proc.PID, err)
		return err
	}
	return nil
}

func (fm *FuseManager) reapAdopted(proc *FuseProcess) {
	if proc == nil || !proc.adopted {
		return
	}
	if fm.reapAdoptedFn != nil {
		fm.reapAdoptedFn(proc)
		return
	}
	fm.reapUnmanagedProcessAsync(proc.PID)
}

func (fm *FuseManager) retireProcessLocked(proc *FuseProcess) error {
	if err := fm.killProcessLocked(proc); err != nil {
		return err
	}
	fm.reapAdopted(proc)
	return nil
}

func sameProcessIdentity(pid int, startTime string, otherPID int, otherStartTime string) bool {
	if pid != otherPID {
		return false
	}
	if startTime != "" && otherStartTime != "" {
		return startTime == otherStartTime
	}
	return true
}

func sameFuseProcess(info fuseProcInfo, proc *FuseProcess) bool {
	return proc != nil && sameProcessIdentity(info.PID, info.StartTime, proc.PID, proc.StartTime)
}

// newestFuseProcInfo returns the match with the latest start time so a hot
// restart successor wins over the daemon it is replacing; /proc read order is
// not meaningful.
func newestFuseProcInfo(matches []fuseProcInfo) fuseProcInfo {
	best := matches[0]
	bestStart := parseProcStart(best.StartTime)
	for _, match := range matches[1:] {
		if start := parseProcStart(match.StartTime); start > bestStart {
			best, bestStart = match, start
		}
	}
	return best
}

func parseProcStart(value string) uint64 {
	start, err := strconv.ParseUint(value, 10, 64)
	if err != nil {
		return 0
	}
	return start
}

// hasOwnedChildLocked reports whether pid is a direct child started by this
// process. Its monitor owns Wait, so no other reaper may collect it.
func (fm *FuseManager) hasOwnedChildLocked(pid int) bool {
	for _, proc := range fm.processes {
		if proc.PID == pid && proc.Cmd != nil && proc.Cmd.Process != nil {
			return true
		}
	}
	return false
}

// killStrayProcessesLocked stops daemons found by scanning /proc. Entries that
// are the retired process (or one of its identities) are skipped: its own
// monitor/reaper already owns the wait, and racing Wait4 here would be unsafe.
func (fm *FuseManager) killStrayProcessesLocked(mntPath string, retired []*FuseProcess) error {
	for _, info := range fm.discoverFuseProcesses(mntPath) {
		skip := false
		for _, proc := range retired {
			if sameFuseProcess(info, proc) {
				skip = true
				break
			}
		}
		if skip {
			continue
		}
		if err := fm.killFuseProcInfo(info); err != nil {
			if errors.Is(err, syscall.ESRCH) || errors.Is(err, fs.ErrNotExist) {
				continue
			}
			return fmt.Errorf("failed to stop stray FUSE process %d for %s: %w", info.PID, mntPath, err)
		}
		if fm.hasOwnedChildLocked(info.PID) {
			continue
		}
		fm.reapUnmanagedProcessAsync(info.PID)
	}
	return nil
}

// reapUnmanagedProcessAsync arranges a reap for a daemon this process did not
// start, either found by scanning /proc or adopted after a hot restart.
// Reparenting can be delayed, so the reaper retries ECHILD instead of leaving
// the killed process as a zombie.
func (fm *FuseManager) reapUnmanagedProcessAsync(pid int) {
	if pid <= 0 {
		return
	}
	if fm.reapUnmanagedFn != nil {
		fm.reapUnmanagedFn(pid)
		return
	}
	go fm.reapUnmanagedProcess(pid)
}

func (fm *FuseManager) ownsChildPID(pid int) bool {
	fm.mutex.RLock()
	defer fm.mutex.RUnlock()
	return fm.hasOwnedChildLocked(pid)
}

// reapUnmanagedProcess waits for a process this manager cannot wait on through
// a monitor. Delayed reparenting makes Wait4 report ECHILD for a process that
// is about to become our child, so it retries until the PID is collected or
// disappears.
func (fm *FuseManager) reapUnmanagedProcess(pid int) {
	timeout := fm.reapTimeout
	if timeout <= 0 {
		timeout = defaultReapTimeout
	}
	interval := fm.reapInterval
	if interval <= 0 {
		interval = defaultReapInterval
	}
	deadline := time.Now().Add(timeout)
	wait4 := syscall.Wait4
	if fm.wait4Fn != nil {
		wait4 = fm.wait4Fn
	}

	for {
		if fm.ownsChildPID(pid) {
			return
		}
		var status syscall.WaitStatus
		waited, err := wait4(pid, &status, syscall.WNOHANG, nil)
		if waited == pid {
			return
		}
		if err != nil && !errors.Is(err, syscall.EINTR) && !errors.Is(err, syscall.ECHILD) {
			return
		}
		if _, _, statErr := procStat(pid); statErr != nil {
			return
		}
		if time.Now().After(deadline) {
			return
		}
		time.Sleep(interval)
	}
}

// reconcileLocked keeps the process map in sync with a live daemon for the
// mount. An owned PID that is still alive is trusted; otherwise /proc is
// scanned for a successor (SIGUSR1 hot restart spawns a new process on the same
// --mnt-path). It never deletes the caller's dead map entry when no successor
// exists: exit handling owns that transition and the persisted PID update.
func (fm *FuseManager) reconcileLocked(key, mntPath, clusterID string, fallback *FuseProcess) (*FuseProcess, bool) {
	if existing, ok := fm.processes[key]; ok && !existing.exiting && fm.processAlive(existing) {
		fm.ensureProcessGenerationLocked(existing)
		return existing, true
	}

	var old *FuseProcess
	if existing, ok := fm.processes[key]; ok {
		old = existing
	} else if fallback != nil {
		old = fallback
	}

	matches := fm.discoverFuseProcesses(mntPath)
	if len(matches) == 0 {
		return nil, false
	}
	info := newestFuseProcInfo(matches)
	if len(matches) > 1 {
		klog.Warningf("Multiple FUSE processes serve %s (%+v), adopting PID %d", mntPath, matches, info.PID)
	}
	adopted := &FuseProcess{
		MntPath:    mntPath,
		ClusterID:  clusterID,
		PID:        info.PID,
		StartTime:  info.StartTime,
		StartedAt:  time.Now(),
		adopted:    true,
		generation: nextRuntimeGeneration(),
	}
	if old != nil {
		if old.ClusterID != "" {
			adopted.ClusterID = old.ClusterID
		}
		adopted.MasterAddrs = old.MasterAddrs
		adopted.FSPath = old.FSPath
		fm.reapAdopted(old)
	}
	fm.processes[key] = adopted
	return adopted, true
}

func (fm *FuseManager) effectiveProbeTimeout() time.Duration {
	if fm.probeTimeout > 0 {
		return fm.probeTimeout
	}
	return fuseProbeTimeout
}

func (fm *FuseManager) probeMountRoot(mntPath string, generation uint64) error {
	probe := fm.probeMountRootFn
	if probe == nil {
		probe = probeFuseMountRoot
	}
	key := mountProbeKey{mntPath: mntPath, generation: generation}
	fm.probeMu.Lock()
	if fm.probes == nil {
		fm.probes = make(map[mountProbeKey]*mountProbe)
	}
	if inFlight, ok := fm.probes[key]; ok {
		fm.probeMu.Unlock()
		select {
		case <-inFlight.done:
			return inFlight.err
		case <-time.After(fm.effectiveProbeTimeout()):
			return errFuseProbeTimeout
		}
	}
	current := &mountProbe{done: make(chan struct{})}
	fm.probes[key] = current
	fm.probeMu.Unlock()

	go func() {
		err := probe(mntPath)
		fm.probeMu.Lock()
		current.err = err
		if fm.probes[key] == current {
			delete(fm.probes, key)
		}
		close(current.done)
		fm.probeMu.Unlock()
	}()

	select {
	case <-current.done:
		return current.err
	case <-time.After(fm.effectiveProbeTimeout()):
		return errFuseProbeTimeout
	}
}

func (fm *FuseManager) mountReadyForReuse(mntPath string, generation uint64) (bool, error) {
	mounted, err := fm.mountedInTable(mntPath)
	if err != nil {
		return false, fmt.Errorf("cannot inspect mount table for %s: %v", mntPath, err)
	}
	if !mounted {
		return false, nil
	}

	if err := fm.probeMountRoot(mntPath, generation); err != nil {
		if isDeadFuseProbeError(err) {
			klog.Warningf("FUSE mount %s is attached but its connection is dead: %v", mntPath, err)
			return false, nil
		}
		// EIO/timeout can come from an unavailable Curvine backend while the
		// FUSE daemon and connection are healthy. Do not restage in that case.
		klog.Warningf("FUSE mount %s probe failed with %v; keeping mount while backend may be degraded", mntPath, err)
	}
	return true, nil
}

// probeFuseMountRoot performs the bare stat; timeouts and single-flight are
// owned by probeMountRoot so concurrent probes share one blocked call.
func probeFuseMountRoot(mntPath string) error {
	_, err := os.Stat(mntPath)
	return err
}

func isDeadFuseProbeError(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, syscall.ENOTCONN) || errors.Is(err, syscall.ENOENT) || errors.Is(err, syscall.EBADF)
}

// prepareMountPoint decides what to do with an existing mount point. It runs
// with fm.mutex held, so it only does bounded work: one mount-table read, an
// optional lazy unmount and directory removal.
//
// A mount that is not in the process map cannot be adopted: embedded mode runs
// the daemon as this container's child, so the mount belongs to a previous
// container (or a surge peer). Reusing it would leave the health checker and
// StopFuseProcess blind to it. Only a mount owned by a running process is
// reused; everything else is detached and restaged.
func (fm *FuseManager) prepareMountPoint(mntPath, key string) (bool, error) {
	if proc, exists := fm.processes[key]; exists {
		// A process on its exit path must not be reused: its replacement (or the
		// successor it is adopting) owns the mount from now on.
		if !proc.exiting && fm.processAlive(proc) {
			klog.Infof("Mount point %s is in use by our FUSE process (PID: %d), will reuse", mntPath, proc.PID)
			return true, nil
		}
		delete(fm.processes, key)
		fm.reapAdopted(proc)
	}

	mounted, err := fm.mountedInTable(mntPath)
	if err != nil {
		return false, fmt.Errorf("cannot inspect mount table for %s: %v", mntPath, err)
	}
	if mounted {
		klog.Warningf("Mount point %s is mounted but not owned by this plugin (stale mount from a previous csi-plugin), detaching and restaging", mntPath)
	} else if dirHasEntries(mntPath) {
		klog.Warningf("Mount point directory %s holds leftovers from a previous FUSE session, clearing it", mntPath)
	} else {
		klog.Infof("Mount point directory %s is ready", mntPath)
		return false, nil
	}

	if err := fm.cleanupMountPoint(mntPath); err != nil {
		return false, err
	}
	return false, nil
}

// mountTableHas reports whether path is listed in the kernel mount table.
// It deliberately does not stat the path: os.Stat on a FUSE mount whose daemon
// died returns ENOTCONN even though the mount is still attached, so a stat-based
// "is it mounted" check skips the unmount for exactly the mounts this recovery
// exists for.
//
// Stale mounts from an earlier container are visible here because the
// daemonset mounts /var/lib/kubelet with mountPropagation: Bidirectional, which
// puts this container's mounts on the host and brings host mounts back into
// this namespace. If the hostPath is narrowed so it no longer covers the
// stage/publish paths, or the propagation is dropped, a live host mount becomes
// invisible here and the recovery path would treat it as detached.
func mountTableHas(path string) (bool, error) {
	mc := newMountCleanup()
	data, err := mc.readInfo()
	if err != nil {
		return false, err
	}
	return mountTableHasData(data, path)
}

// mountTableHasData is the testable half of mountTableHas. The kernel records
// canonical mount points, while the CSI path may traverse a symlinked kubelet
// root; resolve ancestors against mountinfo before comparing, without stat-ing
// the mount endpoint itself (a dead FUSE mount fails that with ENOTCONN).
func mountTableHasData(data []byte, path string) (bool, error) {
	mounts, err := parseMountInfo(data)
	if err != nil {
		return false, err
	}
	mc := newMountCleanup()
	resolved, err := mc.resolveMountPath(context.Background(), path, mounts)
	if err != nil {
		return false, err
	}
	return mounts[resolved], nil
}

// umountLazy detaches path with a lazy unmount, treating "not mounted" and a
// missing path as success. The syscall is used instead of umount(8): it cannot
// block on the FUSE daemon, needs no request context and reports the cases as
// errnos instead of message text (EINVAL: not a mount point, ENOENT: no path).
func umountLazy(path string) error {
	err := syscall.Unmount(path, syscall.MNT_DETACH)
	switch {
	case err == nil,
		errors.Is(err, syscall.EINVAL),
		errors.Is(err, syscall.ENOENT):
		return nil
	default:
		return fmt.Errorf("umount %s: %w", path, err)
	}
}

// dirHasEntries reports whether path exists and contains entries.
func dirHasEntries(path string) bool {
	entries, err := os.ReadDir(path)
	return err == nil && len(entries) > 0
}

// clearDirectoryTree removes the empty directory chains a previous FUSE session
// left under path, refusing to delete anything else: once the path is detached
// from the mount table, a remaining regular file means something nobody here
// understands is in there, and deleting it could lose data.
func clearDirectoryTree(path string) error {
	info, err := os.Lstat(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	if !info.IsDir() {
		return fmt.Errorf("%s exists and is not a directory", path)
	}
	return removeEmptyDirs(path)
}

func removeEmptyDirs(path string) error {
	entries, err := os.ReadDir(path)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		child := filepath.Join(path, entry.Name())
		if entry.IsDir() {
			if err := removeEmptyDirs(child); err != nil {
				return err
			}
			continue
		}
		return fmt.Errorf("refusing to delete %s: mount point is not empty after unmount", child)
	}
	return os.Remove(path)
}

// cleanupMountPoint detaches a stale mount (if any) and recreates an empty
// mount point directory so a fresh FUSE process can mount on it.
func (fm *FuseManager) cleanupMountPoint(mntPath string) error {
	mounted, err := fm.mountedInTable(mntPath)
	if err != nil {
		return fmt.Errorf("cannot inspect mount table for %s: %v", mntPath, err)
	}
	if mounted {
		lazyUnmount := fm.lazyUnmount
		if lazyUnmount == nil {
			lazyUnmount = umountLazy
		}
		if err := lazyUnmount(mntPath); err != nil {
			return fmt.Errorf("failed to unmount stale mount point %s: %v", mntPath, err)
		}
		// The detach must be observable in the mount table before the
		// directory is touched: deleting through a still-attached FUSE mount
		// would recurse into the Curvine namespace.
		stillMounted, err := fm.mountedInTable(mntPath)
		if err != nil {
			return fmt.Errorf("cannot verify unmount of %s: %v", mntPath, err)
		}
		if stillMounted {
			return fmt.Errorf("mount point %s is still mounted after unmount", mntPath)
		}
		klog.Infof("Successfully unmounted stale mount point: %s", mntPath)
	}

	if err := clearDirectoryTree(mntPath); err != nil {
		return fmt.Errorf("failed to clear mount point directory %s: %v", mntPath, err)
	}
	if err := os.MkdirAll(mntPath, 0750); err != nil {
		return fmt.Errorf("failed to recreate mount point directory %s: %v", mntPath, err)
	}
	return nil
}

// verifyMountPoint verifies that mount point is accessible
func (fm *FuseManager) verifyMountPoint(mntPath string) error {
	// Check if directory exists
	if _, err := os.Stat(mntPath); err != nil {
		return fmt.Errorf("mount point does not exist: %v", err)
	}

	// Check if it's a mount point
	cmd := exec.Command("mountpoint", "-q", mntPath)
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("not a mount point: %v", err)
	}

	return nil
}

// unmount unmounts a mount point
func (fm *FuseManager) unmount(mntPath string) error {
	cmd := exec.Command("umount", mntPath)
	output, err := cmd.CombinedOutput()
	if err != nil {
		// Check if already unmounted
		if strings.Contains(string(output), "not mounted") {
			return nil
		}
		return fmt.Errorf("failed to unmount %s: %v, output: %s", mntPath, err, string(output))
	}
	return nil
}

// monitorProcess monitors a FUSE process and handles abnormal exits
func (fm *FuseManager) monitorProcess(key string, proc *FuseProcess) {
	if proc.Cmd == nil || proc.Cmd.Process == nil {
		return
	}

	state, err := proc.Cmd.Process.Wait()
	if err != nil {
		klog.Errorf("Error waiting for FUSE process %s (PID: %d): %v", key, proc.PID, err)
	} else if !state.Success() {
		klog.Errorf("FUSE process %s (PID: %d) exited unexpectedly with code %d", key, proc.PID, state.ExitCode())
	} else {
		klog.Infof("FUSE process %s (PID: %d) exited cleanly, checking for hot-restart successor", key, proc.PID)
	}
	fm.handleProcessExit(key, proc)
}

// handleProcessExit reconciles the process map and persisted PID after a daemon
// exits. A SIGUSR1 hot restart exits the old process after spawning a successor
// with the same --mnt-path; that successor is adopted and its PID persisted.
func (fm *FuseManager) handleProcessExit(key string, proc *FuseProcess) {
	if proc == nil {
		return
	}

	fm.mutex.Lock()
	current, ok := fm.processes[key]
	if !ok || current != proc {
		fm.mutex.Unlock()
		return
	}
	if current.exiting {
		fm.mutex.Unlock()
		return
	}
	current.exiting = true
	fm.ensureProcessGenerationLocked(current)
	fm.mutex.Unlock()

	if proc.adopted {
		fm.reapAdopted(proc)
	}

	deadline := time.Now().Add(fm.exitReconcileTimeout)
	for {
		fm.mutex.Lock()
		current, ok = fm.processes[key]
		if !ok || current != proc {
			fm.mutex.Unlock()
			return
		}
		adopted, live := fm.reconcileLocked(key, proc.MntPath, proc.ClusterID, proc)
		if live {
			adoptedGeneration := adopted.generation
			fm.mutex.Unlock()
			klog.Infof("Adopted FUSE successor for %s: PID %d -> %d", key, proc.PID, adopted.PID)
			if err := fm.updateAdoptedStatePID(proc.MntPath, adopted.ClusterID, proc.PID, adopted.PID, adoptedGeneration); err != nil {
				klog.Warningf("Failed to persist adopted FUSE PID for %s: %v", proc.MntPath, err)
			}
			go fm.watchAdoptedProcess(key, adopted)
			return
		}
		fm.mutex.Unlock()
		if fm.exitReconcileTimeout <= 0 || !time.Now().Before(deadline) {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}

	fm.mutex.Lock()
	current, ok = fm.processes[key]
	removed := false
	procGeneration := proc.generation
	if ok && current == proc {
		delete(fm.processes, key)
		removed = true
	}
	fm.mutex.Unlock()

	if removed {
		klog.Warningf("FUSE process %s (PID: %d) exited without a successor, clearing FUSE PID", key, proc.PID)
		if fm.mountState != nil {
			if err := fm.mountState.ClearFusePIDIfMatches(proc.MntPath, proc.ClusterID, proc.PID, procGeneration); err != nil {
				klog.Warningf("Failed to clear FUSE PID for %s: %v", proc.MntPath, err)
			}
		}
	}
}

// watchAdoptedProcess polls a FUSE successor that is not our direct child (so
// Wait is unavailable) and reconciles its exit or next hot restart.
func (fm *FuseManager) watchAdoptedProcess(key string, proc *FuseProcess) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	for range ticker.C {
		fm.mutex.RLock()
		current, ok := fm.processes[key]
		alive := ok && current == proc && fm.processAlive(proc)
		fm.mutex.RUnlock()
		if !ok || current != proc {
			return
		}
		if alive {
			continue
		}
		fm.handleProcessExit(key, proc)
		return
	}
}

// isProcessRunning checks if a process is still running
func isProcessRunning(pid int) bool {
	process, err := os.FindProcess(pid)
	if err != nil {
		return false
	}

	// Send signal 0 to check if process exists
	// Signal 0 doesn't actually send a signal, it just checks if the process exists
	err = process.Signal(syscall.Signal(0))
	if err != nil {
		// Process doesn't exist or we don't have permission
		return false
	}
	return true
}

// listAllFuseProcesses scans /proc for every live curvine-fuse daemon and
// reports the mount path and cluster identity parsed from its command line. A
// failure to read /proc is returned so callers can skip cleanup rather than
// treat it as no daemons.
func listAllFuseProcesses() ([]fuseProcInfo, error) {
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return nil, err
	}
	executableNames := fuseExecutableNames()
	var procs []fuseProcInfo
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		pid, err := strconv.Atoi(entry.Name())
		if err != nil || pid <= 0 {
			continue
		}
		// Read the identity before and after cmdline. A PID reused between the
		// two reads would otherwise pair a new process's start time with the old
		// process's command line, and a later kill could hit an unrelated PID.
		startBefore, alive := procStartTimeIfLive(pid)
		if !alive {
			continue
		}
		raw, err := os.ReadFile(filepath.Join("/proc", entry.Name(), "cmdline"))
		if err != nil || len(raw) == 0 {
			continue
		}
		startAfter, alive := procStartTimeIfLive(pid)
		if !alive || startAfter != startBefore {
			continue
		}
		args := strings.Split(strings.TrimSuffix(string(raw), "\x00"), "\x00")
		mntPath, clusterID, ok := cmdlineFuseProcessIdentity(args, executableNames)
		if !ok {
			continue
		}
		procs = append(procs, fuseProcInfo{
			PID:       pid,
			StartTime: startBefore,
			MntPath:   mntPath,
			ClusterID: clusterID,
		})
	}
	sort.Slice(procs, func(i, j int) bool { return procs[i].PID < procs[j].PID })
	return procs, nil
}

// listFuseProcesses scans /proc for curvine-fuse daemons serving mntPath.
func listFuseProcesses(mntPath string) []fuseProcInfo {
	procs, err := listAllFuseProcesses()
	if err != nil {
		return nil
	}
	filtered := make([]fuseProcInfo, 0, len(procs))
	for _, info := range procs {
		if info.MntPath == mntPath {
			filtered = append(filtered, info)
		}
	}
	return filtered
}

func cmdlineServesMount(args []string, mntPath string) bool {
	return cmdlineServesMountWithExecutable(args, mntPath, fuseExecutableNames())
}

// fuseExecutableNames returns the accepted executable basenames for a FUSE
// daemon: the configured binary path and its resolved symlink target. A hot
// restart can re-exec either identity, and a renamed/symlinked launch can keep
// either argv[0] basename.
func fuseExecutableNames() map[string]struct{} {
	names := make(map[string]struct{})
	addPath := func(path string) {
		if path == "" {
			return
		}
		names[filepath.Base(path)] = struct{}{}
	}
	configured := ResolveFuseBinaryPath()
	if configured == "" {
		configured = "curvine-fuse"
	}
	addPath(configured)
	if abs, err := filepath.Abs(configured); err == nil {
		addPath(abs)
		if resolved, err := filepath.EvalSymlinks(abs); err == nil {
			addPath(resolved)
		}
	}
	if resolved, err := filepath.EvalSymlinks(configured); err == nil {
		addPath(resolved)
	}
	return names
}

func fuseExecutableMatches(argv0 string, names map[string]struct{}) bool {
	if argv0 == "" {
		return false
	}
	if _, ok := names[filepath.Base(argv0)]; ok {
		return true
	}
	// A renamed symlink to the configured binary may appear in argv[0] even
	// though the configured path has a different basename.
	if resolved, err := filepath.EvalSymlinks(argv0); err == nil {
		_, ok := names[filepath.Base(resolved)]
		return ok
	}
	return false
}

func cmdlineServesMountWithExecutable(args []string, mntPath string, executableNames map[string]struct{}) bool {
	got, ok := cmdlineMountPath(args, executableNames)
	return ok && got == mntPath
}

func cmdlineMountPath(args []string, executableNames map[string]struct{}) (string, bool) {
	if len(args) == 0 || !fuseExecutableMatches(args[0], executableNames) {
		return "", false
	}
	for i := 1; i < len(args); i++ {
		if args[i] == "--mnt-path" {
			if i+1 < len(args) && args[i+1] != "" {
				return args[i+1], true
			}
			return "", false
		}
		if strings.HasPrefix(args[i], "--mnt-path=") {
			value := strings.TrimPrefix(args[i], "--mnt-path=")
			if value != "" {
				return value, true
			}
			return "", false
		}
	}
	return "", false
}

func cmdlineFuseProcessIdentity(args []string, executableNames map[string]struct{}) (string, string, bool) {
	mntPath, ok := cmdlineMountPath(args, executableNames)
	if !ok {
		return "", "", false
	}
	clusterID := ""
	for i := 1; i < len(args); i++ {
		masterAddrs := ""
		switch {
		case args[i] == "--master-addrs" && i+1 < len(args):
			masterAddrs = args[i+1]
			i++
		case strings.HasPrefix(args[i], "--master-addrs="):
			masterAddrs = strings.TrimPrefix(args[i], "--master-addrs=")
		}
		if masterAddrs != "" {
			clusterID = GenerateClusterID(masterAddrs)
			break
		}
	}
	return mntPath, clusterID, true
}

// procStat returns the process state and start time (clock ticks since boot) so
// PID reuse or a zombie cannot be mistaken for the live FUSE daemon.
// procStateIsGone reports states whose identity must not be signalled or
// adopted: zombies are already dead, and X/x are exiting.
func procStateIsGone(state string) bool {
	return state == "Z" || state == "X" || state == "x"
}

func procStartTimeIfLive(pid int) (string, bool) {
	state, startTime, err := procStat(pid)
	if err != nil || startTime == "" || procStateIsGone(state) {
		return "", false
	}
	return startTime, true
}

func procStat(pid int) (string, string, error) {
	data, err := os.ReadFile(filepath.Join("/proc", strconv.Itoa(pid), "stat"))
	if err != nil {
		return "", "", err
	}
	text := string(data)
	closeIdx := strings.LastIndexByte(text, ')')
	if closeIdx < 0 || closeIdx+1 >= len(text) {
		return "", "", fmt.Errorf("malformed proc stat for %d", pid)
	}
	fields := strings.Fields(text[closeIdx+1:])
	// fields[0] is state (field 3); starttime is field 22.
	if len(fields) <= 19 {
		return "", "", fmt.Errorf("short proc stat for %d", pid)
	}
	return fields[0], fields[19], nil
}

func procStartTime(pid int) (string, error) {
	_, startTime, err := procStat(pid)
	return startTime, err
}

// StopBackground stops the health checker and waits for it to exit.
func (fm *FuseManager) StopBackground() {
	if fm.healthCheck != nil {
		fm.healthCheck.Stop()
	}
}

// HealthChecker periodically checks FUSE process health
type HealthChecker struct {
	fm            *FuseManager
	checkInterval time.Duration
	stopCh        chan struct{}
	doneCh        chan struct{}
	stopOnce      sync.Once
	mu            sync.Mutex
	started       bool
	stopped       bool
}

// NewHealthChecker creates a new health checker
func NewHealthChecker(fm *FuseManager) *HealthChecker {
	return &HealthChecker{
		fm:            fm,
		checkInterval: 30 * time.Second,
		stopCh:        make(chan struct{}),
		doneCh:        make(chan struct{}),
	}
}

// Start starts the health checker
func (hc *HealthChecker) Start() {
	hc.mu.Lock()
	if hc.started {
		hc.mu.Unlock()
		return
	}
	hc.started = true
	stopped := hc.stopped
	hc.mu.Unlock()
	if stopped {
		close(hc.doneCh)
		return
	}
	defer close(hc.doneCh)
	ticker := time.NewTicker(hc.checkInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			hc.checkHealth()
		case <-hc.stopCh:
			return
		}
	}
}

// Stop stops the health checker and waits for a running loop to exit.
func (hc *HealthChecker) Stop() {
	hc.mu.Lock()
	hc.stopped = true
	started := hc.started
	hc.mu.Unlock()
	hc.stopOnce.Do(func() { close(hc.stopCh) })
	if started {
		<-hc.doneCh
	}
}

// checkHealth checks health of all FUSE processes
func (hc *HealthChecker) checkHealth() {
	hc.fm.mutex.RLock()
	processes := make([]*FuseProcess, 0, len(hc.fm.processes))
	for _, proc := range hc.fm.processes {
		processes = append(processes, proc)
	}
	hc.fm.mutex.RUnlock()

	for _, proc := range processes {
		if hc.fm.processAlive(proc) {
			continue
		}
		klog.Warningf("FUSE process for %s@%s (PID: %d) is not running, reconciling",
			proc.MntPath, proc.ClusterID, proc.PID)
		hc.fm.handleProcessExit(getProcessKey(proc.MntPath, proc.ClusterID), proc)
	}
}
