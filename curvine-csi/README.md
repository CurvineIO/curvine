# Curvine CSI driver

A [Container Storage Interface](https://github.com/container-storage-interface/spec) driver that exposes Curvine directories to Kubernetes workloads as persistent volumes. For end-user setup, see the [CSI driver guide](https://curvineio.github.io/docs/User-Manuals/K8S-CSI-Driver/). This page is the map for working in this directory.

## What the driver does

- **Registers as `curvine`.** That name is used by the `CSIDriver` object in [`deploy/csidriver.yaml`](deploy/csidriver.yaml) and by the `provisioner` field of a StorageClass.
- **Dynamic provisioning.** Each volume is the Curvine directory `<fs-path>/<pv-name>`. `CreateVolume` creates it, and a missing `fs-path`, only when the StorageClass sets `path-type: DirectoryOrCreate`. With the default, `Directory`, both must already exist or provisioning fails ([`pkg/csi/validator.go`](pkg/csi/validator.go), [`pkg/csi/controller.go`](pkg/csi/controller.go)). When a PV with the `Delete` reclaim policy is released, `DeleteVolume` removes the directory, using the `master-addrs` stored in the PV to reach the cluster.
- **Static provisioning.** A PersistentVolume can point at an existing Curvine directory.
- **Access modes.** `ReadWriteOnce`, `ReadWriteMany` and `ReadOnlyMany`.
- **Mounting.** The node plugin stages a `curvine-fuse` mount and bind-mounts each volume's directory into the pod. On each node, volumes with the same `master-addrs`, `fs-path` and FUSE parameters share one FUSE mount.

### Mount modes

The `MOUNT_MODE` environment variable chooses where `curvine-fuse` runs:

| `MOUNT_MODE` | Where `curvine-fuse` runs | Code |
| --- | --- | --- |
| `standalone` (default) | In a separate mount pod per FUSE mount, created by the node plugin in its own namespace from `STANDALONE_IMAGE` with `STANDALONE_SERVICE_ACCOUNT`. Mount state is kept in a ConfigMap, and the pod restarts if its FUSE mount becomes unhealthy. | [`pkg/csi/node_standalone.go`](pkg/csi/node_standalone.go), [`pkg/csi/standalone_manager.go`](pkg/csi/standalone_manager.go) |
| `embedded` | Inside the CSI node container (legacy) | [`pkg/csi/node.go`](pkg/csi/node.go) |
| `none` | Nowhere; controller-only. Node mount state is not initialized, so the controller ServiceAccount needs no Secret access. Used by `deployment.yaml`. | [`pkg/csi/driver.go`](pkg/csi/driver.go) |

### Abandoned staging in standalone mode

New volume references carry a durable pending-stage attempt ID until readiness
and its state update succeed. A failed or cancelled attempt can be reclaimed by
the node plugin's existing garbage collector even if its PV still exists:
each category starts two minutes after startup and waits ten minutes between
completed passes. Pending stages, orphan Pods and deleted-PV references run
independently, with up to four concurrent Pod groups per category. Operations
sharing a physical Pod remain serialized. Cleanup
waits for in-flight staging and rechecks the attempt ID, preserving successful
restaging and other volumes sharing the FUSE Pod. Publish requires an established
reference for that volume. Failed deletion, host unmount or state persistence
retains cleanup ownership for retry. Annotated Pods created after a timed-out
Create are discovered independently of reference state on a later pass. Before
deleting an orphan Pod, cleanup persists an empty state entry so host unmount
can still be retried after the Pod disappears or the plugin restarts.

Pod adoption and deletion validate the node binding and, when present, the full
mount-key annotation. Shortened Pod-name collisions are rejected before new
stage intent is recorded. Previously recorded rejected attempts clean their own
local mount and reference without deleting the other owner's Pod. Snapshot-pending
references are excluded from PV-based collection and use attempt-checked cleanup.

This applies to newly tracked, incomplete stages, not all unused PVs. Established
and legacy references still require unstage or PV deletion; they are never
expired merely because a consumer disappears. If promotion committed but its
response was lost and the plugin restarted, recovery conservatively treats that
reference as established. Older binaries ignore the optional pending-stage field;
downgrading can lose automatic cleanup eligibility. No consumer-data deletion or
embedded-mode behavior changes are involved.

## Layout

| Path | Contents |
| --- | --- |
| `main.go` | Entry point. Flags: `--endpoint`, `--nodeid`, `--version`, `--version-json` |
| `pkg/csi/` | Driver: identity, controller and node services, mount modes, FUSE command line, Kubernetes clients |
| `deploy/` | Manifests that install the driver in the `curvine` namespace |
| `examples/` | StorageClass, PVC, PV, Pod, Deployment and StatefulSet examples, see [examples/README.md](examples/README.md) |
| `Dockerfile` | Full image build: compiles Curvine (`curvine-fuse`, `curvine-cli`) and the CSI binary from the repository root |
| `Dockerfile.quick` | Development image: layers locally built binaries over the published image |
| `go.mod` | Go module `github.com/curvineio/curvine-csi` |

## Build and test

You need the Go version in [`go.mod`](go.mod) (currently 1.26). The CSI driver targets Linux; it mounts filesystems and includes Linux-specific mount/syscall code. The native `go build`, `go test`, `go vet`, and `make format-csi` commands require a Linux environment.

From `curvine-csi/` on Linux:

```bash
go build -o bin/csi .
go test ./...

# List unformatted files and vet, as build/format-csi.sh does
gofmt -l .
go vet ./...
```

From the repository root on Linux:

```bash
make format-csi
```

To build a Linux binary from macOS, cross-compile from `curvine-csi/`:

```bash
# Linux AMD64
GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -o bin/csi .
# Linux ARM64
GOOS=linux GOARCH=arm64 CGO_ENABLED=0 go build -o bin/csi .
```

The result is a Linux executable. Cross-compiling tests is not enough to run them: `GOOS=linux` does not make the test binary executable on macOS. Run `go test`, `go vet`, and `make format-csi` in a Linux container/VM or on a Linux host.

The normal test suite is hermetic. A gated integration test exercises
`NodeStageVolume` -> `NodePublishVolume` (read-write and read-only) ->
`NodeUnpublishVolume` -> `NodeUnstageVolume` against a live `libfuse3` test
filesystem and the real kernel mount namespace, checking `/proc/self/mountinfo`.
It needs Linux, root, `/dev/fuse`, a C compiler, `pkg-config`, the `libfuse3`
development package, and the `mountpoint`, `mount` and `fusermount3` commands:

```bash
sudo env CURVINE_CSI_KERNEL_INTEGRATION=1 "$(command -v go)" test ./pkg/csi \
  -count=1 -run TestKernelStagePublishUnstageWithLiveFUSE -v
```

The test logs the kernel, util-linux and libfuse3 versions it ran against.
Pinned volume binds call `mount(2)` directly with `/proc/self/fd/<N>` sources,
so they do not depend on util-linux's `mount -c` / `--no-canonicalize` extension;
the node plugin still uses `mountpoint(1)` for mount verification and the
standard mount table for recovery.

The container image needs the rest of the repository, because it also builds `curvine-fuse` and `curvine-cli`. Build it from the repository root:

```bash
docker build -f curvine-csi/Dockerfile -t curvine-csi:dev .
```

For a faster loop, `Dockerfile.quick` starts from `ghcr.io/curvineio/curvine-csi:latest` and copies in `curvine-csi/csi-binary`, `curvine-csi/quick-build/curvine-cli` and `curvine-csi/quick-build/curvine-fuse`, which you build first.

## Deploy

Apply the manifests in this order:

```bash
kubectl apply -f curvine-csi/deploy/namespace.yaml
kubectl apply -f curvine-csi/deploy/serviceaccount.yaml
kubectl apply -f curvine-csi/deploy/clusterrole.yaml
kubectl apply -f curvine-csi/deploy/clusterrolebinding.yaml
kubectl apply -f curvine-csi/deploy/csidriver.yaml
kubectl apply -f curvine-csi/deploy/deployment.yaml   # controller: CSI plugin, csi-provisioner, liveness-probe
kubectl apply -f curvine-csi/deploy/daemonset.yaml    # node plugin, plus the ClusterRole and binding for mount pods
```

Check that the driver is registered and the pods are ready:

```bash
kubectl get csidriver curvine
kubectl -n curvine get pods
```

What to edit before you apply, if your cluster differs:

- **Namespace.** Everything uses `curvine`. Change the `namespace` fields and the ClusterRoleBinding subjects in `clusterrolebinding.yaml` and `daemonset.yaml` together.
- **Kubelet directory.** The manifests assume `/var/lib/kubelet`, in the node plugin's `hostPath` volumes and in `DRIVER_REG_SOCK_PATH`. Two driver paths default to the same root and can be overridden by environment variable, for distributions that keep the kubelet root elsewhere (k0s uses `/var/lib/k0s/kubelet`):

  | Variable | Default | Used by |
  | --- | --- | --- |
  | `FUSE_STAGING_BASE_DIR` | `/var/lib/kubelet/plugins/kubernetes.io/csi/curvine` | Embedded mode: each mount is staged at `<base>/<mount-key>/fuse-mount`. This is the container's view of `<kubelet-root>/plugins/kubernetes.io/csi/curvine`, i.e. the directory kubelet's bind targets live under. |
  | `STANDALONE_HOST_MOUNT_BASE_DIR` | `/var/lib/kubelet/plugins/curvine` | Standalone mode: `<base>/<mount-key>/fuse-mount` on the **host**, mounted into each mount pod and bound into the pod volumes. It must also be visible at the same path inside the node plugin container, because the driver binds from there. |

  The two values describe different namespaces (container vs host), so they differ whenever the kubelet root is mounted under another path in the node plugin. **Changing these env vars alone is not enough:** the node plugin's `hostPath` volumes must mount the kubelet root that contains the paths named here, and use `mountPropagation: Bidirectional`; for standalone mode the host-side and container-side paths must be identical. Otherwise the driver writes to a path the container cannot see (or that kubelet never looks at), and staging fails or times out with the pod stuck in `ContainerCreating`. For k0s with the kubelet root mounted at its real path, set both, and adjust the manifest `hostPath` volumes and `DRIVER_REG_SOCK_PATH` accordingly:

  ```yaml
  env:
    - name: FUSE_STAGING_BASE_DIR
      value: /var/lib/k0s/kubelet/plugins/kubernetes.io/csi/curvine
    - name: STANDALONE_HOST_MOUNT_BASE_DIR
      value: /var/lib/k0s/kubelet/plugins/curvine
  ```

  If the node plugin mounts the host kubelet root at `/var/lib/kubelet` inside the container (as the stock manifests do), keep `FUSE_STAGING_BASE_DIR` at its default; only the host-side value needs changing.

  Both values are read when the node plugin starts and must be absolute; the plugin refuses to start otherwise. Changing them on a running node does not migrate existing mounts: mount state is keyed by the full staging path (`<base>/<mount-key>/fuse-mount`), so the old entries and the FUSE mounts under the previous base stay behind — drain the node before changing them.

  Cross-process mount lifecycle and target locks live under
  `<CURVINE_CSI_LOCK_DIR>/.locks` when `CURVINE_CSI_LOCK_DIR` is set. That
  variable must be an absolute path; the plugin rejects a relative value and
  has no `/tmp` fallback. When it is unset, locks live under
  `<FUSE_STAGING_BASE_DIR>/.locks`. Every CSI instance that can act on the same
  mount or target must resolve to the same lock directory: with the stock
  DaemonSet, `/var/lib/kubelet` is mounted with `mountPropagation: Bidirectional`,
  so the default under the kubelet plugin directory is shared with the host and
  a restarted container. Set `CURVINE_CSI_LOCK_DIR` when the staging base is
  read-only or when multiple node plugin instances share mounts, on a filesystem
  with working `flock(2)` support across those instances. Mount, publish and
  unpublish operations fail closed when the lock directory cannot be created or
  locked.
- **Images.** `deployment.yaml` and `daemonset.yaml` use `ghcr.io/curvineio/curvine-csi:latest`. `STANDALONE_IMAGE` sets the mount pod image; when it is empty, the node plugin uses its own image. Mount pods run on the node that needs the mount and use `imagePullPolicy: Never`, so their image must already be on every node. The node plugin's own image is, because the DaemonSet pulled it; load any other image onto every node first.
- **Mount mode.** Set `MOUNT_MODE` in `daemonset.yaml`. `STANDALONE_SERVICE_ACCOUNT` must stay equal to the node plugin's ServiceAccount, `curvine-csi-node-sa`.

### Upgrading the controller manifest

`deploy/deployment.yaml` changes the controller from an embedded node plugin to
a controller-only pod and updates its sidecars:

- `MOUNT_MODE` changes from `embedded` to `none`. The old embedded controller
  initialized node mount state by reading a Secret that the controller
  ServiceAccount in `clusterrole.yaml` cannot access; the controller now serves
  only controller RPCs and does not initialize node mount state or read
  mount-state Secrets.
- `csi-provisioner` changes from `quay.io/k8scsi/csi-provisioner:v1.6.0` to
  `registry.k8s.io/sig-storage/csi-provisioner:v5.0.1`. The manifest keeps the
  existing `--csi-address=$(ADDRESS)`, `--timeout=300s` and `--v=5` arguments,
  which v5.0.1 supports. That release supports CSI spec v1.7.0 and requires
  Kubernetes 1.20 or newer (1.27+ recommended); a cluster older than 1.20 needs
  a supported Kubernetes version before applying this manifest.
- The `csi-attacher` sidecar is removed along with its attach flags. `CSIDriver`
  sets `attachRequired: false` and
  `ControllerPublishVolume`/`ControllerUnpublishVolume` return `Unimplemented`,
  so no attacher is needed; remove any custom attacher sidecar or separate
  attacher deployment you added for this driver.

Do not rely on a default rolling update for this transition. The Deployment has
one replica, a default `RollingUpdate` strategy and no provisioner leader
election; an old pod still runs the embedded template (and fails if it tries to
read mount-state Secrets) while a new pod has no Secret permissions and a
different provisioner version, and both can issue provisioning calls at once.
Before applying the new manifest, stop the old controller (`kubectl -n curvine
scale deployment curvine-csi-controller --replicas=0`), then apply the manifest
and scale back to `1` (or use a `Recreate` strategy). Node plugins and existing
mounts are unaffected by this controller restart. If an attacher sidecar or
deployment was added outside this manifest, remove it only after confirming it
manages no other driver's attachments.

## Use

[examples/README.md](examples/README.md) walks through dynamic provisioning with a StorageClass, static provisioning with a PV, and Pod, Deployment and StatefulSet workloads, plus troubleshooting and clean-up.

## Configuration

Volumes are configured through StorageClass `parameters` for dynamic provisioning and PersistentVolume `volumeAttributes` for static provisioning. The driver handles `master-addrs`, `fs-path` and `path-type` itself, a static PV also takes `curvine-path`, and both reject `mnt-path`. Any other key is passed to `curvine-fuse` as `--key value`, for example FUSE flags such as `io-threads` or client overrides such as `client.block-size`. The comments at the top of [`examples/storage-class.yaml`](examples/storage-class.yaml) and [`examples/pv-curvine.yaml`](examples/pv-curvine.yaml) explain the rules, and the [CSI driver guide](https://curvineio.github.io/docs/User-Manuals/K8S-CSI-Driver/) covers the rest.

## Known limitations

- **No volume expansion.** `ControllerExpandVolume` in [`pkg/csi/controller.go`](pkg/csi/controller.go) and `NodeExpandVolume` in both node services return `Unimplemented`, and `deploy/` has no `csi-resizer` sidecar, so a PVC cannot be resized. [`examples/storage-class.yaml`](examples/storage-class.yaml) sets `allowVolumeExpansion: false` for this reason.
- **No volume stats.** `NodeGetVolumeStats` returns `Unimplemented`, so kubelet reports no capacity or usage metrics for these volumes.
- **No snapshots or capacity reporting.** The snapshot RPCs, `ListVolumes`, `GetCapacity` and `ControllerGetVolume` return `Unimplemented`.

#### Mount-state schema compatibility and downgrade

Mount rows written to the mount-state Secret (`mounts.json`) include optional
fields added for stage-only cleanup, ownership and concurrency fencing:
`staged-volumes`, `teardown-claim`, `teardown-claim-owner`,
`teardown-claim-expires-at`, `stage-ownership` and `runtime-generation`. New
binaries decode older rows and default missing fields to empty/zero, so upgrades
can keep existing mount state. Older binaries ignore these keys while reading,
but rewrite a row without them on the next state update. After a downgrade, a
staged-but-unpublished opaque static volume can lose its only ownership record,
teardown claims and lease takeover stop fencing concurrent instances, and
runtime generation ordering is lost, allowing a delayed publish to overwrite
newer runtime state. Drain and unstage volumes before running an older binary on
a node.

#### Ownership-state loss and host mount verification

If the node's state ConfigMap or `state.json` is missing during recovery, the
plugin records an uncertain-ownership recovery epoch. It does not adopt or
reclaim Pods from before that epoch merely because their references are absent.
New Pods carry the epoch annotation and remain eligible for normal cleanup.
The uncertainty and epoch survive subsequent state writes and restarts.
Previously existing Pods require operator reconciliation of their volume owners
and restoration of valid ownership state; do not clear the uncertainty flag on
an empty state file as a cleanup shortcut. Downgrading to a version unaware of
these fields loses this protection.

Stage and publish require a Curvine FUSE mount visible in the node plugin's
mount namespace, not just a Ready Pod or an existing directory. Legacy
`fuse` mounts with source `curvinefs` are accepted alongside `fuse.curvinefs`.
Missing, malformed, foreign, or ambiguous stacked mounts fail closed. Publishing
holds the mount lifecycle lock through the bind operation. A failed new stage
keeps its pending intent so garbage collection can reclaim a late Ready Pod
whose host mount has disappeared and a subsequent stage can recreate it.
