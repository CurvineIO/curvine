# CSI Components Reference

## Architecture Overview

```
┌─────────────────────────────────────────────────────────────┐
│                    Kubernetes Node                          │
├─────────────────────────────────────────────────────────────┤
│  ┌──────────────────┐    ┌──────────────────────────────┐  │
│  │  CSI Node Pod    │    │      MountPod                │  │
│  │  (restartable)   │    │  (independent, persistent FUSE) │
│  │                  │    │                              │  │
│  │  - NodeService   │    │  - curvine-fuse process      │  │
│  │  - StandaloneMgr│───▶│  - mount: /mnt/curvine       │  │
│  │                  │    │  - HostPath: Bidirectional   │  │
│  └──────────────────┘    └──────────────────────────────┘  │
│           │                         │                       │
│           ▼                         ▼                       │
│  ┌──────────────────────────────────────────────────────┐  │
│  │              Host Mount Namespace                     │  │
│  │     /var/lib/kubelet/plugins/kubernetes.io/csi/...   │  │
│  └──────────────────────────────────────────────────────┘  │
│                          │                                  │
│                          ▼                                  │
│  ┌──────────────────────────────────────────────────────┐  │
│  │              Application Pod                          │  │
│  │     Bind Mount from host → /usr/share/nginx/html     │  │
│  └──────────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────┘
```

## Prerequisites

### Namespace
```yaml
# File: curvine-csi/deploy/namespace.yaml
apiVersion: v1
kind: Namespace
metadata:
  name: curvine
```

### ServiceAccounts
```yaml
# File: curvine-csi/deploy/serviceaccount.yaml
# Creates:
# - curvine-csi-controller-sa
# - curvine-csi-node-sa
```

### RBAC
- Files: `curvine-csi/deploy/clusterrole.yaml`, `clusterrolebinding.yaml`
  - `curvine-csi-node-role` — secrets CRUD for the node plugin
  - `curvine-csi-controller-role` — PVs, PVCs, StorageClasses, events, CSINodes, nodes, VolumeAttachments
- The RBAC for standalone pod management (`curvine-csi-standalone-role`: pods, configmaps, events, PVs) ships inside `curvine-csi/deploy/daemonset.yaml` and binds `curvine-csi-node-sa` in the `curvine` namespace, so applying the daemonset is what enables it

## Core Components

### CSIDriver
```yaml
# File: curvine-csi/deploy/csidriver.yaml
apiVersion: storage.k8s.io/v1
kind: CSIDriver
metadata:
  name: curvine
spec:
  attachRequired: false
  podInfoOnMount: false
```

### CSI Controller (Optional)
- File: `curvine-csi/deploy/deployment.yaml`
- For dynamic provisioning
- Includes csi-provisioner sidecar

### CSI Node Plugin
Two modes available, selected by the `MOUNT_MODE` environment variable on the node pod:

**Standalone Mode (MountPod — Recommended, shipped default)**
- File: `curvine-csi/deploy/daemonset.yaml`
- FUSE runs in a separate standalone pod created by the CSI node pod
- Enables smooth CSI restart
- Environment variables:
  ```yaml
  env:
    - name: MOUNT_MODE
      value: "standalone"
    - name: STANDALONE_IMAGE
      value: "$CSI_REGISTRY/curvine-csi:latest"
    - name: STANDALONE_SERVICE_ACCOUNT
      value: "curvine-csi-node-sa"
  ```

  `CSI_REGISTRY` is the registry reachable from the test cluster; export it instead of
  hardcoding a host. There is no separate `daemonset-mountpod.yaml` manifest.

**Embedded Mode (legacy)**
- Same file: `curvine-csi/deploy/daemonset.yaml` with `MOUNT_MODE=embedded`
- FUSE runs in the CSI container
- Simpler but loses mounts on restart

## Storage Configuration

### StorageClass
```yaml
# File: curvine-csi/examples/storage-class.yaml
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata:
  name: curvine-sc
provisioner: curvine
reclaimPolicy: Delete
volumeBindingMode: Immediate
allowVolumeExpansion: true
parameters:
  master-addrs: "m0:8995,m1:8995,m2:8995"  # Required
  fs-path: "/test-data"                      # Required
  path-type: "DirectoryOrCreate"            # Optional
```

**Parameters:**
- `master-addrs`: Curvine master addresses (required)
- `fs-path`: Filesystem path prefix for dynamic PVs (required)
- `path-type`: "DirectoryOrCreate" or "Directory" (optional, default: "Directory")

**Path Generation:**
```
actual mount path = fs-path + "/" + pv-name
example: "/test-data/pvc-1234-5678-abcd"
```

## MountPod Details

### MountPod Lifecycle
1. Created during NodeStageVolume
2. One standalone pod per mount key per node. The key is `GenerateMountKeyWithFuseParams(master-addrs, fs-path, fuse-params)`, so two StorageClasses that share a cluster endpoint and fs-path but differ in FUSE parameters get separate pods
3. Standalone state is persisted in the ConfigMap `curvine-standalone-state-<nodeName>` (key `state.json`) in the CSI node pod's namespace. Embedded mode instead keeps its `MountState` in the Secret `curvine-csi-mount-<nodeName>` (key `mounts.json`)
4. Survives CSI Node Pod restart
5. Deleted when refCount=0 in NodeUnstageVolume

### Standalone Pod Identity
- Name: `curvine-csi-standalone-<mountKey8>-<nodeHash8>`
- Labels: `app=curvine-standalone`, `curvine.io/cluster-id`, `curvine.io/node`

### MountPod Configuration
- `hostNetwork: true`
- `hostPID: true`
- `MountPropagation: Bidirectional`
- Mount point: `/mnt/curvine`
- Host path: the per-mount key host directory (`GetHostMountPath`)

### MountPod Health Checks
- StartupProbe / ReadinessProbe / LivenessProbe all run `grep -qE '^[^ ]+ /mnt/curvine fuse' /proc/mounts`
  (the probe reads `/proc/mounts` instead of calling `mountpoint(1)`, which can block on FUSE backends)

