# curvine-ufs-cosn

Native UFS adapter for Tencent COS via the Hadoop **COSN** connector (`hadoop-cos` jar) and **libhdfs**.

Scheme: `cosn://<bucket>-<appid>/...`

## Build

```bash
# Workspace / distribution
make build ARGS='--ufs cosn'
# or
./build/build.sh --ufs cosn

# Crate-only check (needs libhdfs + JVM on the link path)
cargo check -p curvine-ufs-cosn --features cosn
```

Runtime requirements:

- `libhdfs.so` (Hadoop 3.1.x C API; this crate uses `hdfs-sys` feature `hdfs_3_1`)
- `hadoop-cos` (or equivalent) on the Hadoop classpath
- JVM available to libhdfs

## Mount properties

Per-mount credentials are passed through `hdfsBuilderConfSetStr` with
`hdfsBuilderSetForceNewInstance`, so multiple mounts can use different accounts.

Short form (`cv mount -c`; required columns apply to the default `static` mode):

| Key | Required | Maps to |
|-----|----------|---------|
| `cosn.secretId` | yes | `fs.cosn.userinfo.secretId` |
| `cosn.secretKey` | yes | `fs.cosn.userinfo.secretKey` |
| `cosn.region` | yes | `fs.cosn.bucket.region` |
| `cosn.endpoint_suffix` | no | `fs.cosn.bucket.endpoint_suffix` |
| `cosn.appid` | no | `fs.cosn.userinfo.appid` — used by hadoop-cos / the CHDFS trsf adapter on the Java side to resolve short bucket names; the mount URI authority is handed to libhdfs unchanged |
| `cosn.user` | no | Hadoop user (`hdfsBuilderSetUserName`) |
| `cosn.credentials.type` | no | `static` (default) or `auto`; see below |

Hadoop keys may be used directly instead of the short form.

### `static` vs `auto`

| Aspect | `static` (default) | `auto` |
|---|---|---|
| Where COS config comes from | Mount properties (`-c` short keys or raw `fs.cosn.*` keys) | Worker node's classpath `core-site.xml` only |
| Required COS config on the mount | `cosn.secretId`, `cosn.secretKey`, `cosn.region` | `cosn.credentials.type=auto` only |
| Other COS keys on the mount | Allowed; resolved values override `core-site.xml`, unset keys fall back to it. `fs.cosn.credentials.provider` additionally requires `cosn_allow_env_credentials = true` on the master. | Rejected: any `cosn.*` (except the type key), `fs.cosn.*`, or `fs.AbstractFileSystem.cosn.impl` fails the mount. This includes `cosn.appid`, `cosn.user`, `fs.cosn.impl`, `fs.cosn.credentials.provider` and `fs.cosn.trsf.*`. |
| What Curvine passes to libhdfs | Defaults for `fs.cosn.impl` / `fs.AbstractFileSystem.cosn.impl`, resolved userinfo/region, and passthrough `fs.cosn.*` | Nothing; libhdfs's Hadoop `Configuration` resolves every value from `core-site.xml` |
| Node `core-site.xml` | Optional fallback for keys the mount does not set | Must define `fs.cosn.impl`, `fs.AbstractFileSystem.cosn.impl`, AK/SK, region, appid, endpoint/trsf/provider keys |
| Master opt-in | Not needed, except a mount setting `fs.cosn.credentials.provider` requires `cosn_allow_env_credentials = true` | `cosn_allow_env_credentials = true` required (default `false`) |
| Account isolation | Per mount | Per worker node: all `auto` mounts on one worker share the node's `core-site.xml` identity |
| Switching modes | `static` → `auto`: `cv mount --update` keeps the stored properties and `cv mount` has no remove flag, so the stale COS keys would still be rejected; unmount and mount again instead. | `auto` → `static`: update in one step with `-c cosn.credentials.type=static` plus explicit credentials (`-c cosn.secretId=... -c cosn.secretKey=... -c cosn.region=...`); the merged properties reset the type and pass validation. |

Validation boundaries:

- Validation and the master gate run before any UFS probe and before persistence, including through the web API, bind views, and subdirectory mounts that inherit a parent mount's properties.
- Scheme matching is case-insensitive, so `cosn://` and `COSN://` hit the same gate.
- In `static` mode, a mount that sets `fs.cosn.credentials.provider` is rejected unless the master opts in with `cosn_allow_env_credentials = true`: a credential provider can resolve the node's environment/instance identity instead of the explicit AK/SK.
- `--skip-ufs-probe` only skips the reachability probe; the property validation and gate still run on the master. The CLI probe on the local host still needs a matching `core-site.xml`, so the CLI warns and suggests `--skip-ufs-probe`.

### `cosn.credentials.type = auto` (node `core-site.xml`)

In `auto` mode the mount carries **no** COS configuration and Curvine forwards
nothing to libhdfs: libhdfs's Hadoop `Configuration` resolves every
`fs.cosn.*` property from the `core-site.xml` on the worker's classpath. Set
`fs.cosn.impl`, the userinfo/region/appid/endpoint keys, trsf flags and any
credential provider there, and point the worker's `CLASSPATH` at that private
directory:

```xml
<property><name>fs.cosn.impl</name><value>org.apache.hadoop.fs.CosFileSystem</value></property>
<property><name>fs.AbstractFileSystem.cosn.impl</name><value>org.apache.hadoop.fs.CosN</value></property>
<property><name>fs.cosn.userinfo.secretId</name><value>AKIDxxx</value></property>
<property><name>fs.cosn.userinfo.secretKey</name><value>yyy</value></property>
<property><name>fs.cosn.bucket.region</name><value>ap-guangzhou</value></property>
<property><name>fs.cosn.userinfo.appid</name><value>1250000000</value></property>
```

```bash
cv mount cosn://mybucket-1250000000/ /mnt/cosn \
  --provider cosn \
  -c cosn.credentials.type=auto \
  --skip-ufs-probe
```

Any `cosn.*` / `fs.cosn.*` property other than `cosn.credentials.type` on an
`auto` mount is rejected, so a stale credential cannot silently be ignored.
Because the mount borrows the node identity and the mount RPC is not
authenticated, the master must explicitly opt in with
`cosn_allow_env_credentials = true` in `curvine-cluster.toml` (default
`false`). Each worker reads its own node's `core-site.xml`.

Example (URI already `bucket-appid`, default static credentials):

```bash
cv mount cosn://mybucket-1250000000/ /mnt/cosn \
  -c cosn.secretId=AKIDxxx \
  -c cosn.secretKey=yyy \
  -c cosn.region=ap-guangzhou \
  --provider cosn
```

Hive LOCATION using the short bucket (`cosn://mybucket/...`) must keep that short name on the mount UFS path so CosnProxy can map prefixes. Curvine hands the mount URI authority to libhdfs unchanged (same as native Hadoop), so pass appid plus the trsf short-bucketname flag and let the Java side resolve the full bucket name:

```bash
cv mount cosn://mybucket/warehouse/db/hot_table/ /cache/db/hot_table \
  --provider cosn \
  -c cosn.secretId=AKIDxxx \
  -c cosn.secretKey=yyy \
  -c cosn.region=ap-guangzhou \
  -c cosn.appid=1250000000 \
  -c fs.cosn.trsf.fs.ofs.use.short.bucketname=true
```

The OFS client reads `fs.ofs.use.short.bucketname` (mapped from `fs.cosn.trsf.*`) as "the URI bucket is short, append `-<appid>` yourself" (`CHDFSHadoopFileSystemAdapter.initialize` appends blindly and never strips an existing suffix). So the rules match native Hadoop exactly: **short bucket URI + flag = OK; full `bucket-appid` URI + flag = appid doubled** (`mount_fs` fails with `MountPointNotExists` and mountPointId `<bucket>-<appid>-<appid>`); full `bucket-appid` URI without the flag = OK.

## Hive cache proxy (no table LOCATION change)

Use `io.curvine.CosnProxyFileSystem` as `fs.cosn.impl` so Hive keeps `cosn://...` locations:

- **Reads** of paths mounted in Curvine → Curvine (miss can fall back to COSN)
- **Reads** of unmounted paths → native CosFileSystem
- **All writes** → native CosFileSystem (never through Curvine)
- Per-job switch: `fs.cv.proxy.enabled=true|false`

See [hive-cosn-cache.md](../../../curvine-libsdk/hive-cosn-cache.md).

## Limitations

- **Append is not supported** (COSN buckets in this deployment do not enable append).
- Directory rename is supported via native libhdfs (`FsKind::Cosn` reports `support_rename`).

## Integration tests

Ignored by default (need a real bucket):

```bash
export COSN_BUCKET=mybucket-1250000000
export COSN_SECRET_ID=...
export COSN_SECRET_KEY=...
export COSN_REGION=ap-guangzhou
# Optional: confine all test objects under this bucket prefix
export COSN_PREFIX=tmp/curvine-it

# Adapter-level (no Curvine cluster)
cargo test -p curvine-ufs-cosn --features cosn --test integration -- --ignored

# Through UfsFileSystem (needs full test harness / cluster deps)
cargo test -p curvine-tests --features cosn --test cosn_ufs_test -- --ignored
```
