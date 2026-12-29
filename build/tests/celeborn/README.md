# Using Curvine as remote shuffle storage for Apache Celeborn

Celeborn can use Curvine through its HDFS storage tier and the Hadoop
FileSystem API. Workers write shuffle data and indexes to `cv://` paths,
and the master cleans up application directories. No HDFS service or FUSE
mount is required.

## Configure a Celeborn cluster

Put the Curvine Hadoop client (`curvine-hadoop-*-client.jar`) on the classpath
of the Celeborn master and workers. Use a client built with the JNI library
for each host's OS and architecture.

For remote-only storage, leave `celeborn.worker.storage.dirs` unset and set
these properties in `celeborn-defaults.conf` on the master and workers.

```properties
celeborn.storage.availableTypes HDFS
celeborn.storage.hdfs.dir cv://analytics/celeborn
celeborn.hadoop.fs.cv.impl io.curvine.CurvineFileSystem
celeborn.hadoop.fs.cv.analytics.master_addrs curvine-master:8995
```

The Curvine cluster alias `analytics` in the URI must match the alias in
`celeborn.hadoop.fs.cv.analytics.master_addrs`. Use a Curvine master RPC
address reachable from every process.

Give each Celeborn cluster its own `celeborn.storage.hdfs.dir` and keep
`celeborn.worker.storage.workingDir` relative to it. If clusters share a
working directory, one master can delete another cluster's shuffle data.

## Configure Spark

Spark executors read shuffle data directly from Curvine. Install the Curvine
Hadoop client and the matching Celeborn Spark client on the driver and
executors. In `spark-defaults.conf`, prefix the storage settings with `spark.`
and specify the Celeborn master separately from the Curvine master.

```properties
spark.shuffle.manager org.apache.spark.shuffle.celeborn.SparkShuffleManager
spark.serializer org.apache.spark.serializer.KryoSerializer
spark.celeborn.master.endpoints celeborn-master:9097
spark.celeborn.storage.availableTypes HDFS
spark.celeborn.storage.hdfs.dir cv://analytics/celeborn
spark.celeborn.hadoop.fs.cv.impl io.curvine.CurvineFileSystem
spark.celeborn.hadoop.fs.cv.analytics.master_addrs curvine-master:8995
```

For a single Celeborn worker, set `spark.celeborn.client.push.replicate.enabled=false`.

## Run a Spark shuffle smoke test

Use a dedicated Linux host, Bash, JDK 17, Spark 3.5 (Scala 2.12, Hadoop 3),
and fresh distributions of Curvine and Celeborn. In the respective source trees,
build Curvine with `bash build/build.sh -p server -p cli -p java` (JDK 8)
and Celeborn with `./build/make-distribution.sh -Pspark-3.5` (JDK 17).
Set `JAVA_HOME`, `SPARK_HOME`, `CURVINE_HOME` (Curvine's `build/dist`) and
`CELEBORN_HOME` (Celeborn's `dist`) to absolute paths. Use JDK 17 for the
following steps. Run from this directory.

```bash
export CURVINE_MASTER_HOSTNAME=localhost
"$CURVINE_HOME/bin/curvine-master.sh" start
"$CURVINE_HOME/bin/curvine-worker.sh" start
"$CURVINE_HOME/bin/cv" report
```

Wait for a live Curvine worker with available space. The [sample configuration](celeborn-defaults.conf)
uses one replica and reserves `cv://analytics/celeborn-smoke` for the test.
It expects Curvine on port 8995 and Celeborn on port 9097.

```bash
export CELEBORN_CONF_DIR="$CELEBORN_HOME/conf"
cp "$CURVINE_HOME"/lib/curvine-hadoop-*-client.jar "$CELEBORN_HOME/master-jars/"
cp "$CURVINE_HOME"/lib/curvine-hadoop-*-client.jar "$CELEBORN_HOME/worker-jars/"
cp celeborn-defaults.conf "$CELEBORN_CONF_DIR/"
"$CELEBORN_HOME/sbin/start-master.sh"
"$CELEBORN_HOME/sbin/start-worker.sh"
```

Once the Celeborn master logs a registered worker with HDFS slots, run
[`./run.sh`](run.sh). The runner uses the installed configuration and client
jars. It compiles [CurvineShuffleTest.java](CurvineShuffleTest.java) in a
temporary directory and submits a Spark job in `local[4]` mode with shuffle
fallback disabled.

The job repartitions 1,000,000 generated IDs and checks their count and sum
(`499999500000`). The test requires all eight partitions in one shuffle
directory to have nonempty data files and matching nonempty indexes. It
measures Hadoop's JVM-wide `cv` bytes read during the query, before inspecting
the files. This count includes index reads and must be at least the total
size of the eight partitions' data files.

After stopping Spark, the test waits up to 90 seconds for Celeborn to remove
the application's directory. A successful run ends with
`PASS: Celeborn cleaned up cv://...`. On timeout, inspect the reported path
and the Celeborn master log. The test never deletes shuffle files.

Stop the services you started after the test.

```bash
"$CELEBORN_HOME/sbin/stop-worker.sh"
"$CELEBORN_HOME/sbin/stop-master.sh"
"$CURVINE_HOME/bin/curvine-worker.sh" stop
"$CURVINE_HOME/bin/curvine-master.sh" stop
```
