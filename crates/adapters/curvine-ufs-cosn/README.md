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

## Embedded libhdfs JVM

`hdfs-sys` vendors libhdfs, which creates a HotSpot JVM **inside the Curvine
process** on the first COSN access (worker, transfer, a fuse client built with
`--ufs cosn`, or a CLI probe that opens the mount). All COSN mounts in one
process share that JVM, and a JVM that already exists cannot be resized;
restart the process after changing its options. The JVM has no isolation from
the process: a Java heap OOM does not kill the process — libhdfs turns it into
an `errno` and a failed pread for every COSN mount in that process — but the
resident heap makes the process the kernel OOM-killer's first candidate when
the node runs out of memory. There is no Curvine-side thread limit for JVM
threads; they are bounded only by OS/cgroup limits (`pids.max`,
`RLIMIT_NPROC`).

With no explicit heap flags, HotSpot uses Parallel GC and sets `MaxHeapSize`
to **1/4 of physical RAM**. A load leaves old-gen garbage that Parallel GC
does not collect until a Full GC, so the committed heap (and the process RSS)
stays close to that bound while the process is idle. For example, on a 126 GB
node the JVM caps the heap at 30 GiB (`ParOldGen` ~20 GB + `PSYoungGen`
~10 GB); after a load the process RSS stays around 30 GB even though live
objects after a Full GC are only a few tens of MB. This is JVM behavior, not a
Curvine allocator leak.

### Sizing and tuning

libhdfs reads `LIBHDFS_OPTS` (space-separated JVM options passed to
`JNI_CreateJavaVM`) and forwards `JAVA_TOOL_OPTIONS`; `curvine-hdfs-jni`'s
`JVM_HEAP_SIZE` does not apply to this path. Export the options in
`conf/curvine-env.sh` so only Curvine processes inherit them and co-located
YARN/Spark clients keep their own JVM settings:

```bash
export LIBHDFS_OPTS="-Xmx4g -XX:MaxMetaspaceSize=512m"
```

Guidance:

- The 1/4-RAM default is safe; keep it unless the node needs the headroom.
- Do not go below 4 GiB on busy COSN mounts. A read issues 8 MiB preads
  concurrently (`load_task.parallel_streams` streams, 8 by default; the run
  that motivated this guidance used 20), and `-Xmx2g` failed with
  `java.lang.OutOfMemoryError: Java heap space` on that path. Also avoid
  forcing G1 on JDK 8: 8 MiB response arrays become humongous allocations.
- On nodes shared with YARN or other large JVMs, budget each Curvine process
  that opens a COSN mount as `Curvine process memory + 1/4 physical RAM` (for
  example, at least ~30 GiB per such process on a 126 GB node) instead of only
  the Rust-side cache memory; a worker and a fuse client on the same node each
  hold a JVM. Otherwise the kernel OOM-killer is likely to pick one of them
  when the node is full.
- `core-site.xml` cannot set JVM heap options (it only carries Hadoop
  properties such as `fs.cosn.*`); use the environment above.

Verify from the PID of a process that opened a COSN mount (worker, transfer,
or fuse client):

```bash
jcmd <pid> VM.flags | tr ' ' '\n' | grep MaxHeapSize
jcmd <pid> GC.heap_info
jstat -gc <pid>
```

## Mount properties

Per-mount credentials are passed through `hdfsBuilderConfSetStr` with
`hdfsBuilderSetForceNewInstance`, so multiple mounts can use different accounts.

Short form (`cv mount -c`):

| Key | Required | Maps to |
|-----|----------|---------|
| `cosn.secretId` | yes | `fs.cosn.userinfo.secretId` |
| `cosn.secretKey` | yes | `fs.cosn.userinfo.secretKey` |
| `cosn.region` | yes | `fs.cosn.bucket.region` |
| `cosn.endpoint_suffix` | no | `fs.cosn.bucket.endpoint_suffix` |
| `cosn.appid` | no | `fs.cosn.userinfo.appid` — used by hadoop-cos / the CHDFS trsf adapter on the Java side to resolve short bucket names; the mount URI authority is handed to libhdfs unchanged |
| `cosn.user` | no | Hadoop user (`hdfsBuilderSetUserName`) |

Hadoop keys may be used directly instead of the short form.

Example (URI already `bucket-appid`):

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
