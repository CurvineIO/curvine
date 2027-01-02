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
| `embedded` (default) | Inside the CSI node container (mainline). | [`pkg/csi/node.go`](pkg/csi/node.go) |
| `standalone` | In a separate mount pod per FUSE mount, created by the node plugin in its own namespace from `STANDALONE_IMAGE` with `STANDALONE_SERVICE_ACCOUNT`. Mount state is kept in a ConfigMap, and the pod restarts if its FUSE mount becomes unhealthy. Legacy mode retained for migration only. | [`pkg/csi/node_standalone.go`](pkg/csi/node_standalone.go), [`pkg/csi/standalone_manager.go`](pkg/csi/standalone_manager.go) |
| `none` | Nowhere; controller-only. Node mount state is not initialized, so the controller ServiceAccount needs no Secret access. Used by `deployment.yaml`. | [`pkg/csi/driver.go`](pkg/csi/driver.go) |

#### Migrating from standalone to embedded

Embedded and standalone persist node mount state in different objects: embedded
uses the `curvine-csi-mount-<node>` Secret, while standalone mount Pods and their
ownership state use `curvine-standalone-state-<node>` ConfigMaps. Embedded node
initialization does not adopt standalone state, and `NodeUnstageVolume` treats a
volume absent from the Secret as already clean. Reapplying `daemonset.yaml` on a
node that still has standalone volumes can therefore acknowledge unstage without
removing mount Pods or host FUSE mounts.

Before changing `MOUNT_MODE` from `standalone` to `embedded` (including by
applying the default DaemonSet), on each node:

1. Keep `MOUNT_MODE=standalone` while draining the node, then unpublish and
   unstage every Curvine volume.
2. Confirm no Curvine standalone mount Pods remain and no host `curvinefs` /
   `fuse.curvinefs` mounts remain under the standalone mount base directory.
3. Only then switch the node plugin to `MOUNT_MODE=embedded`.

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

You need the Go version declared in [`go.mod`](go.mod). The CSI driver targets Linux; it mounts filesystems and includes Linux-specific mount/syscall code. The native `go build`, `go test`, `go vet`, and `make format-csi` commands require a Linux environment.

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
It also pins a tmpfs root to exercise `openat2` and the `openat` fallback,
`mkdirat`, mount-ID verification, and symlink-escape rejection.
It needs Linux, root, `/dev/fuse`, a C compiler, `pkg-config`, the `libfuse3`
development package, and the `mountpoint`, `mount` and `fusermount3` commands:

```bash
sudo env CURVINE_CSI_KERNEL_INTEGRATION=1 "$(command -v go)" test ./pkg/csi \
  -count=1 -run TestKernelStagePublishUnstageWithLiveFUSE -v
```

On a Linux host with unprivileged user namespaces enabled, the same test can run
without host root by mapping the current user to root inside a throwaway user and
mount namespace:

```bash
unshare -Urm bash -c 'CURVINE_CSI_KERNEL_INTEGRATION=1 go test ./pkg/csi \
  -count=1 -run TestKernelStagePublishUnstageWithLiveFUSE -v'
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
- **Node networking.** The node DaemonSet runs with `hostNetwork: true`, matching standalone mount Pods, so node-local `master-addrs` such as `127.0.0.1:8995` remain reachable. If you disable host networking, every `master-addrs` endpoint must be reachable from the Pod network.
- **Kubelet directory.** The manifests assume `/var/lib/kubelet`, in the node plugin's `hostPath` volumes and in `DRIVER_REG_SOCK_PATH`. Two driver paths default to the same root and can be overridden by environment variable, for distributions that keep the kubelet root elsewhere (k0s uses `/var/lib/k0s/kubelet`):

  | Variable | Default | Used by |
  | --- | --- | --- |
  | `FUSE_STAGING_BASE_DIR` | `/var/lib/kubelet/plugins/kubernetes.io/csi/curvine` | Embedded mode: each mount is staged at `<base>/<mount-key>/fuse-mount`. This is the container's view of `<kubelet-root>/plugins/kubernetes.io/csi/curvine`, i.e. the directory kubelet's bind targets live under. |
  | `STANDALONE_HOST_MOUNT_BASE_DIR` | `/var/lib/kubelet/plugins/curvine` | Standalone mode: `<base>/<mount-key>/fuse-mount` on the **host**, mounted into each mount pod and bound into the pod volumes. It must also be visible at the same path inside the node plugin container, because the driver binds from there. |
  | `RECONCILE_INTERVAL` | `30s` | Embedded node plugin: background reconcile scan interval (minimum `1s`; invalid values log an error and fall back to the default). Cleanup still requires the stable window below. |
  | `RECONCILE_GRACE_RUNS` | `2` | Embedded node plugin: consecutive stable passes required before removing a zero-reference mount or a stateless runtime orphan (minimum `1`; invalid values fall back to the default). |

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
- **Mount mode.** `MOUNT_MODE` defaults to `embedded` in code and `daemonset.yaml`. Set it explicitly to `standalone` only when running the legacy mount-pod mode; `STANDALONE_SERVICE_ACCOUNT` must stay equal to the node plugin's ServiceAccount, `curvine-csi-node-sa`. Do not switch a node that still has standalone volumes directly to `embedded`: follow [Migrating from standalone to embedded](#migrating-from-standalone-to-embedded) so unstage is still handled by the mode that owns the mount state.

## Use

[examples/README.md](examples/README.md) walks through dynamic provisioning with a StorageClass, static provisioning with a PV, and Pod, Deployment and StatefulSet workloads, plus troubleshooting and clean-up.

## Configuration

Volumes are configured through StorageClass `parameters` for dynamic provisioning and PersistentVolume `volumeAttributes` for static provisioning. The driver handles `master-addrs`, `fs-path` and `path-type` itself, a static PV also takes `curvine-path`, and both reject `mnt-path`. Any other key is passed to `curvine-fuse` as `--key value`, for example FUSE flags such as `io-threads` or client overrides such as `client.block-size`. The comments at the top of [`examples/storage-class.yaml`](examples/storage-class.yaml) and [`examples/pv-curvine.yaml`](examples/pv-curvine.yaml) explain the rules, and the [CSI driver guide](https://curvineio.github.io/docs/User-Manuals/K8S-CSI-Driver/) covers the rest.

The CSI driver runs `curvine-fuse validate-config --allow-unknown` before provisioning or staging a volume. During rolling upgrades, a shared cluster TOML can contain `[fuse]` keys that older nodes do not recognize. These keys do not block provisioning. Invalid values for known keys and unsupported CLI flags still fail validation. If you override `FUSE_BINARY_PATH`, install a binary that supports `--allow-unknown` before upgrading the driver.

## Known limitations

- **No volume expansion.** `ControllerExpandVolume` in [`pkg/csi/controller.go`](pkg/csi/controller.go) and `NodeExpandVolume` in both node services return `Unimplemented`, and `deploy/` has no `csi-resizer` sidecar, so a PVC cannot be resized. [`examples/storage-class.yaml`](examples/storage-class.yaml) sets `allowVolumeExpansion: false` for this reason.
- **No volume stats.** `NodeGetVolumeStats` returns `Unimplemented`, so kubelet reports no capacity or usage metrics for these volumes.
- **No snapshots or capacity reporting.** The snapshot RPCs, `ListVolumes`, `GetCapacity` and `ControllerGetVolume` return `Unimplemented`.
- **Daemon-less stateless mount cleanup.** The background reconciler skips a staging `fuse-mount` path that appears only in mountinfo with no live FUSE process and no persisted mount-state entry, because there is no cluster identity to derive a lifecycle lock key. Detach such a leftover mount manually.
- **Embedded FUSE stops when the node-plugin container restarts.** `curvine-fuse` runs inside the CSI node container, so a container restart or DaemonSet rollout terminates all embedded FUSE daemons on the node. Startup invalidates persisted PIDs and starts with an empty process table; existing Pod bind mounts still point at the old FUSE connection and can fail with `ENOTCONN` until the volume is republished and restaged (for example after the affected Pod is recreated). Drain nodes before rolling upgrades, and restart affected workloads after an unplanned node-plugin restart; use `standalone` mode where active mounts must survive node-plugin restarts.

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
