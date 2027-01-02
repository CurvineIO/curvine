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
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"k8s.io/klog"
)

const (
	// EnvReconcileInterval overrides the reconciler pass interval. Values below
	// minReconcileInterval are rejected so a typo cannot spin the loop.
	EnvReconcileInterval = "RECONCILE_INTERVAL"
	// EnvReconcileGraceRuns overrides how many consecutive stable passes a
	// cleanup candidate must be observed before cleanup.
	EnvReconcileGraceRuns = "RECONCILE_GRACE_RUNS"

	defaultReconcileInterval  = 30 * time.Second
	defaultReconcileGraceRuns = 2
	minReconcileInterval      = time.Second
)

// ResolveReconcileInterval returns the configured reconciler interval.
// Invalid values fall back to the conservative default.
func ResolveReconcileInterval() time.Duration {
	raw := strings.TrimSpace(os.Getenv(EnvReconcileInterval))
	if raw == "" {
		return defaultReconcileInterval
	}
	interval, err := time.ParseDuration(raw)
	if err != nil || interval < minReconcileInterval {
		klog.Errorf("%s must be a duration >= %s, got %q: using %s",
			EnvReconcileInterval, minReconcileInterval, raw, defaultReconcileInterval)
		return defaultReconcileInterval
	}
	return interval
}

// ResolveReconcileGraceRuns returns the configured stability window in passes.
// Invalid values fall back to the conservative default.
func ResolveReconcileGraceRuns() int {
	raw := strings.TrimSpace(os.Getenv(EnvReconcileGraceRuns))
	if raw == "" {
		return defaultReconcileGraceRuns
	}
	runs, err := strconv.Atoi(raw)
	if err != nil || runs < 1 {
		klog.Errorf("%s must be an integer >= 1, got %q: using %d",
			EnvReconcileGraceRuns, raw, defaultReconcileGraceRuns)
		return defaultReconcileGraceRuns
	}
	return runs
}

type reconcileEvent struct {
	RequestID string
	MountKey  string
	OldPID    int
	NewPID    int
	Action    string
	Result    string
	Detail    string
}

type mountReconciler struct {
	mountState  *MountState
	fuseManager *FuseManager

	tryLock func(context.Context, string, string) (func(), bool, error)

	readSecretSnapshot func(context.Context) ([]*MountInfo, error)
	readMountInfo      func() ([]byte, error)
	listFuseProcs      func() ([]fuseProcInfo, error)
	stagingBase        func() string
	emit               func(reconcileEvent)
	stopZeroReference  func(context.Context, string, string, string) error
	cleanupOrphan      func(context.Context, string, string) error

	interval  time.Duration
	graceRuns int

	runMu    sync.Mutex
	observed map[string]reconcileObservation
}

type reconcileObservation struct {
	signature string
	count     int
}

type reconcileCandidate struct {
	key           string
	mountKey      string
	mntPath       string
	clusterID     string
	state         *MountInfo
	oldPID        int
	action        string
	runtimeOrphan bool
	missingID     bool
}

func newMountReconciler(mountState *MountState, fuseManager *FuseManager, tryLock func(context.Context, string, string) (func(), bool, error)) *mountReconciler {
	r := &mountReconciler{
		mountState:    mountState,
		fuseManager:   fuseManager,
		tryLock:       tryLock,
		observed:      make(map[string]reconcileObservation),
		interval:      ResolveReconcileInterval(),
		graceRuns:     ResolveReconcileGraceRuns(),
		listFuseProcs: listAllFuseProcesses,
		readMountInfo: func() ([]byte, error) { return os.ReadFile("/proc/self/mountinfo") },
		stagingBase:   ResolveFuseStagingBaseDir,
	}
	if r.tryLock == nil {
		r.tryLock = func(context.Context, string, string) (func(), bool, error) {
			return func() {}, true, nil
		}
	}
	if fuseManager != nil {
		r.stopZeroReference = fuseManager.StopFuseProcessFenced
		r.cleanupOrphan = fuseManager.cleanupOrphanMount
	}
	r.emit = func(ev reconcileEvent) {
		klog.Infof("Reconcile: requestID=%s mountKey=%s oldPID=%d newPID=%d action=%s result=%s detail=%q",
			ev.RequestID, ev.MountKey, ev.OldPID, ev.NewPID, ev.Action, ev.Result, ev.Detail)
	}
	return r
}

// Run invokes ReconcileOnce on the configured interval until ctx is canceled.
func (r *mountReconciler) Run(ctx context.Context) {
	interval := r.interval
	if interval <= 0 {
		interval = defaultReconcileInterval
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := r.ReconcileOnce(ctx); err != nil && ctx.Err() == nil {
				klog.Warningf("Reconcile pass failed: %v", err)
			}
		}
	}
}

func (r *mountReconciler) resetObserved() {
	r.observed = make(map[string]reconcileObservation)
}

// ReconcileOnce compares the in-memory, Secret, mountinfo and /proc views and
// cleans a proven pending-teardown, legacy zero-reference or runtime-orphan
// mount only after it stayed unchanged for the stability window and while its
// lifecycle lock is free.
func (r *mountReconciler) readSnapshot(ctx context.Context) ([]*MountInfo, string, error) {
	if r.readSecretSnapshot != nil {
		mounts, err := r.readSecretSnapshot(ctx)
		return mounts, "", err
	}
	return r.mountState.readSecretSnapshotWithRV(ctx)
}

func (r *mountReconciler) ReconcileOnce(ctx context.Context) error {
	r.runMu.Lock()
	defer r.runMu.Unlock()

	requestID := generateRequestID()
	secretMounts, secretRV, err := r.readSnapshot(ctx)
	if err != nil {
		r.resetObserved()
		if errors.Is(err, errMountSecretSnapshotUnavailable) {
			klog.Warningf("Reconcile: requestID=%s Secret snapshot unavailable, skipping cleanup: %v", requestID, err)
			return nil
		}
		return fmt.Errorf("read Secret mount snapshot: %w", err)
	}

	memoryMounts := r.mountState.GetAllMounts()
	if !mountSnapshotsEqual(memoryMounts, secretMounts) {
		if r.mountState.syncFromNewerSecret(secretMounts, secretRV) {
			memoryMounts = r.mountState.GetAllMounts()
			if mountSnapshotsEqual(memoryMounts, secretMounts) {
				r.emit(reconcileEvent{
					RequestID: requestID,
					Action:    "sync_snapshot",
					Result:    "refreshed",
					Detail:    fmt.Sprintf("synced in-memory mount state to Secret resourceVersion %s", secretRV),
				})
			}
		}
		if !mountSnapshotsEqual(memoryMounts, secretMounts) {
			for _, key := range differingMountSnapshotKeys(memoryMounts, secretMounts) {
				r.emit(reconcileEvent{
					RequestID: requestID,
					MountKey:  key,
					Action:    "validate_snapshot",
					Result:    "skip_stale",
					Detail:    "in-memory and Secret mount snapshots differ",
				})
			}
			r.resetObserved()
			return nil
		}
	}

	mountInfoData, err := r.readMountInfo()
	if err != nil {
		r.resetObserved()
		return fmt.Errorf("read mountinfo: %w", err)
	}
	mountedPaths, err := parseMountInfo(mountInfoData)
	if err != nil {
		r.resetObserved()
		return fmt.Errorf("parse mountinfo: %w", err)
	}
	procs, err := r.listFuseProcs()
	if err != nil {
		r.resetObserved()
		return fmt.Errorf("list FUSE processes: %w", err)
	}

	base := filepath.Clean(r.stagingBase())
	procsByPath := make(map[string][]fuseProcInfo)
	for _, info := range procs {
		if info.MntPath == "" {
			continue
		}
		procsByPath[info.MntPath] = append(procsByPath[info.MntPath], info)
	}

	statePaths := make(map[string]bool, len(memoryMounts))
	for _, mount := range memoryMounts {
		statePaths[mount.MntPath] = true
	}

	seen := make(map[string]bool)
	candidates := make([]reconcileCandidate, 0)
	now := r.mountState.nowTime()
	for _, mount := range memoryMounts {
		if !r.isReclaimableMount(mount, now) || !isCSIFusePath(base, mount.MntPath) {
			continue
		}
		oldPID := mount.FusePID
		if oldPID == 0 {
			if pathProcs := procsByPath[mount.MntPath]; len(pathProcs) > 0 {
				oldPID = pathProcs[0].PID
			}
		}
		key := getMountKey(mount.MntPath, mount.ClusterID)
		seen[key] = true
		candidates = append(candidates, reconcileCandidate{
			key:       key,
			mountKey:  key,
			mntPath:   mount.MntPath,
			clusterID: mount.ClusterID,
			state:     mount,
			oldPID:    oldPID,
			action:    "stop_zero_reference_mount",
		})
	}

	orphanPaths := make(map[string]bool)
	for path, mounted := range mountedPaths {
		if mounted && isCSIFusePath(base, path) && !statePaths[path] {
			orphanPaths[path] = true
		}
	}
	for path := range procsByPath {
		if isCSIFusePath(base, path) && !statePaths[path] {
			orphanPaths[path] = true
		}
	}
	for path := range orphanPaths {
		clusterID := ""
		oldPID := 0
		missingID := false
		identities := make(map[string]struct{})
		for _, info := range procsByPath[path] {
			if oldPID == 0 || info.PID < oldPID {
				oldPID = info.PID
			}
			if info.ClusterID != "" {
				identities[info.ClusterID] = struct{}{}
			}
		}
		if len(identities) == 1 {
			for id := range identities {
				clusterID = id
			}
		} else {
			missingID = true
		}
		mountKey := path
		if clusterID != "" {
			mountKey = getMountKey(path, clusterID)
		}
		key := "orphan:" + path
		seen[key] = true
		candidates = append(candidates, reconcileCandidate{
			key:           key,
			mountKey:      mountKey,
			mntPath:       path,
			clusterID:     clusterID,
			oldPID:        oldPID,
			action:        "cleanup_orphan_mount",
			runtimeOrphan: true,
			missingID:     missingID,
		})
	}
	sort.Slice(candidates, func(i, j int) bool { return candidates[i].key < candidates[j].key })

	for key := range r.observed {
		if !seen[key] {
			delete(r.observed, key)
		}
	}

	var firstErr error
	for _, candidate := range candidates {
		if ctx.Err() != nil {
			if firstErr == nil {
				firstErr = ctx.Err()
			}
			break
		}
		if candidate.missingID {
			delete(r.observed, candidate.key)
			r.emit(reconcileEvent{
				RequestID: requestID,
				MountKey:  candidate.mountKey,
				OldPID:    candidate.oldPID,
				Action:    candidate.action,
				Result:    "skip_missing_identity",
				Detail:    "runtime orphan has no unique cluster identity",
			})
			continue
		}
		free, err := r.locksFree(ctx, candidate.mntPath, candidate.clusterID)
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		if !free {
			delete(r.observed, candidate.key)
			r.emit(reconcileEvent{
				RequestID: requestID,
				MountKey:  candidate.mountKey,
				OldPID:    candidate.oldPID,
				Action:    candidate.action,
				Result:    "skip_busy",
				Detail:    "mount lifecycle lock is held by an active operation",
			})
			continue
		}
		r.observed[candidate.key] = advanceObservation(r.observed[candidate.key], candidate)
		count := r.observed[candidate.key].count
		if count < r.graceRuns {
			r.emit(reconcileEvent{
				RequestID: requestID,
				MountKey:  candidate.mountKey,
				OldPID:    candidate.oldPID,
				Action:    candidate.action,
				Result:    "pending",
				Detail:    fmt.Sprintf("stability window %d/%d", count, r.graceRuns),
			})
			continue
		}
		if err := r.cleanupCandidate(ctx, requestID, candidate); err != nil {
			if firstErr == nil {
				firstErr = err
			}
		}
	}
	return firstErr
}

func advanceObservation(previous reconcileObservation, candidate reconcileCandidate) reconcileObservation {
	signature := fmt.Sprintf("%s|%s|%s|%d", candidate.action, candidate.mntPath, candidate.clusterID, candidate.oldPID)
	if previous.signature != signature {
		return reconcileObservation{signature: signature, count: 1}
	}
	previous.count++
	return previous
}

func (r *mountReconciler) locksFree(ctx context.Context, mntPath, clusterID string) (bool, error) {
	unlock, ok, err := r.tryLock(ctx, mntPath, clusterID)
	if err != nil {
		return false, fmt.Errorf("try lock mount lifecycle for %s: %w", getMountKey(mntPath, clusterID), err)
	}
	if !ok {
		return false, nil
	}
	unlock()
	return true, nil
}

func (r *mountReconciler) cleanupCandidate(ctx context.Context, requestID string, candidate reconcileCandidate) error {
	unlock, ok, err := r.tryLock(ctx, candidate.mntPath, candidate.clusterID)
	if err != nil {
		return fmt.Errorf("lock mount lifecycle for %s: %w", candidate.mountKey, err)
	}
	if !ok {
		delete(r.observed, candidate.key)
		r.emit(reconcileEvent{
			RequestID: requestID,
			MountKey:  candidate.mountKey,
			OldPID:    candidate.oldPID,
			Action:    candidate.action,
			Result:    "skip_busy",
			Detail:    "mount lifecycle lock is held by an active operation",
		})
		return nil
	}
	defer unlock()

	cleanupCtx, cancel := context.WithTimeout(ctx, volumeCleanupTimeout)
	defer cancel()

	oldPID := candidate.oldPID
	freshMounts, _, err := r.readSnapshot(cleanupCtx)
	if err != nil {
		err = fmt.Errorf("read Secret mount snapshot before cleanup: %w", err)
	} else if candidate.runtimeOrphan {
		if r.mountStateHasPath(candidate.mntPath) || snapshotHasPath(freshMounts, candidate.mntPath) {
			delete(r.observed, candidate.key)
			r.emit(reconcileEvent{
				RequestID: requestID,
				MountKey:  candidate.mountKey,
				OldPID:    oldPID,
				Action:    candidate.action,
				Result:    "skip_changed",
				Detail:    "mount state appeared while waiting to clean runtime orphan",
			})
			return nil
		}
		if r.cleanupOrphan == nil {
			err = errors.New("runtime orphan cleanup is unavailable")
		} else {
			err = r.cleanupOrphan(cleanupCtx, candidate.mntPath, candidate.clusterID)
		}
	} else {
		current, exists := r.mountState.GetMount(candidate.mntPath, candidate.clusterID)
		fresh, freshExists := findSnapshotMount(freshMounts, candidate.mntPath, candidate.clusterID)
		now := r.mountState.nowTime()
		if !exists || !r.isReclaimableMount(current, now) || !freshExists || !r.isReclaimableMount(fresh, now) {
			delete(r.observed, candidate.key)
			r.emit(reconcileEvent{
				RequestID: requestID,
				MountKey:  candidate.mountKey,
				OldPID:    oldPID,
				Action:    candidate.action,
				Result:    "skip_changed",
				Detail:    "mount state changed before cleanup",
			})
			return nil
		}
		if fresh.FusePID != 0 {
			oldPID = fresh.FusePID
		} else if current.FusePID != 0 {
			oldPID = current.FusePID
		}
		if r.stopZeroReference == nil {
			err = errors.New("zero-reference mount cleanup is unavailable")
		} else {
			claimID, pending, claimErr := r.mountState.ClaimPendingTeardown(candidate.mntPath, candidate.clusterID)
			switch {
			case claimErr != nil:
				if errors.Is(claimErr, errMountTeardownActive) {
					delete(r.observed, candidate.key)
					r.emit(reconcileEvent{
						RequestID: requestID,
						MountKey:  candidate.mountKey,
						OldPID:    oldPID,
						Action:    candidate.action,
						Result:    "skip_busy",
						Detail:    "teardown claim is owned by another instance",
					})
					return nil
				}
				err = fmt.Errorf("claim pending teardown before cleanup: %w", claimErr)
			case !pending:
				delete(r.observed, candidate.key)
				r.emit(reconcileEvent{
					RequestID: requestID,
					MountKey:  candidate.mountKey,
					OldPID:    oldPID,
					Action:    candidate.action,
					Result:    "skip_changed",
					Detail:    "mount teardown state changed before cleanup",
				})
				return nil
			default:
				err = r.stopZeroReference(cleanupCtx, candidate.mntPath, candidate.clusterID, claimID)
			}
		}
	}
	if err != nil {
		// Keep the observation so a later pass can retry once the persisted
		// teardown state is reclaimable again; ownership records stay intact
		// for that retry.
		klog.Errorf("Reconcile: requestID=%s mountKey=%s action=%s failed: %v",
			requestID, candidate.mountKey, candidate.action, err)
		r.emit(reconcileEvent{
			RequestID: requestID,
			MountKey:  candidate.mountKey,
			OldPID:    oldPID,
			Action:    candidate.action,
			Result:    "error",
			Detail:    err.Error(),
		})
		return err
	}
	delete(r.observed, candidate.key)
	r.emit(reconcileEvent{
		RequestID: requestID,
		MountKey:  candidate.mountKey,
		OldPID:    oldPID,
		NewPID:    0,
		Action:    candidate.action,
		Result:    "ok",
	})
	return nil
}

func (r *mountReconciler) mountStateHasPath(mntPath string) bool {
	return snapshotHasPath(r.mountState.GetAllMounts(), mntPath)
}

func snapshotHasPath(mounts []*MountInfo, mntPath string) bool {
	for _, mount := range mounts {
		if mount != nil && mount.MntPath == mntPath {
			return true
		}
	}
	return false
}

func findSnapshotMount(mounts []*MountInfo, mntPath, clusterID string) (*MountInfo, bool) {
	key := getMountKey(mntPath, clusterID)
	for _, mount := range mounts {
		if mount != nil && getMountKey(mount.MntPath, mount.ClusterID) == key {
			return mount, true
		}
	}
	return nil, false
}

// isReclaimableMount matches legacy zero-reference entries, pending teardowns
// whose claim lease has expired, and unexpired claims owned by this instance
// so a failed local cleanup can retry after the stability window. Active
// claims owned by another instance stay untouched.
func (r *mountReconciler) isReclaimableMount(mount *MountInfo, now time.Time) bool {
	if mount == nil {
		return false
	}
	if mount.TeardownClaim != "" {
		if mount.TeardownClaimOwner == r.mountState.claimOwnerID() {
			return true
		}
		return !teardownClaimActive(mount, now)
	}
	return isZeroReferenceMount(mount)
}

func isCSIFusePath(base, path string) bool {
	if base == "" || !filepath.IsAbs(base) || !filepath.IsAbs(path) {
		return false
	}
	rel, err := filepath.Rel(filepath.Clean(base), filepath.Clean(path))
	if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(os.PathSeparator)) {
		return false
	}
	parts := strings.Split(rel, string(os.PathSeparator))
	return len(parts) == 2 && parts[0] != "" && parts[0] != "." && parts[0] != ".." && parts[1] == "fuse-mount"
}

func mountSnapshotsEqual(a, b []*MountInfo) bool {
	if len(a) != len(b) {
		return false
	}
	left := make(map[string]*MountInfo, len(a))
	for _, mount := range a {
		if mount == nil {
			return false
		}
		left[getMountKey(mount.MntPath, mount.ClusterID)] = mount
	}
	for _, mount := range b {
		if mount == nil {
			return false
		}
		key := getMountKey(mount.MntPath, mount.ClusterID)
		other, ok := left[key]
		if !ok || !mountInfoEqual(other, mount) {
			return false
		}
		delete(left, key)
	}
	return len(left) == 0
}

func mountInfoEqual(a, b *MountInfo) bool {
	if a == nil || b == nil {
		return a == b
	}
	if a.MntPath != b.MntPath || a.FSPath != b.FSPath || a.MasterAddrs != b.MasterAddrs ||
		a.ClusterID != b.ClusterID || a.FusePID != b.FusePID || a.RefCount != b.RefCount ||
		a.TeardownClaim != b.TeardownClaim || a.TeardownClaimOwner != b.TeardownClaimOwner ||
		a.TeardownClaimExpiresAt != b.TeardownClaimExpiresAt ||
		a.runtimeGeneration != b.runtimeGeneration {
		return false
	}
	return sortedStringsEqual(a.Volumes, b.Volumes) &&
		sortedStringsEqual(a.StageVolumes, b.StageVolumes) &&
		stageOwnershipEqual(a.StageOwnership, b.StageOwnership)
}

func stageOwnershipEqual(a, b map[string]uint64) bool {
	if len(a) != len(b) {
		return false
	}
	for key, value := range a {
		other, ok := b[key]
		if !ok || other != value {
			return false
		}
	}
	return true
}

func sortedStringsEqual(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	as := append([]string(nil), a...)
	bs := append([]string(nil), b...)
	sort.Strings(as)
	sort.Strings(bs)
	for i := range as {
		if as[i] != bs[i] {
			return false
		}
	}
	return true
}

func differingMountSnapshotKeys(a, b []*MountInfo) []string {
	left := make(map[string]*MountInfo, len(a))
	for _, mount := range a {
		if mount != nil {
			left[getMountKey(mount.MntPath, mount.ClusterID)] = mount
		}
	}
	right := make(map[string]*MountInfo, len(b))
	for _, mount := range b {
		if mount != nil {
			right[getMountKey(mount.MntPath, mount.ClusterID)] = mount
		}
	}
	keys := make(map[string]bool)
	for key, mount := range left {
		other, ok := right[key]
		if !ok || !mountInfoEqual(mount, other) {
			keys[key] = true
		}
	}
	for key := range right {
		if _, ok := left[key]; !ok {
			keys[key] = true
		}
	}
	out := make([]string, 0, len(keys))
	for key := range keys {
		out = append(out, key)
	}
	sort.Strings(out)
	return out
}
