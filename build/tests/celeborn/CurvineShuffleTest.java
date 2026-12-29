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

import java.io.IOException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.celeborn.common.util.Utils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.StorageStatistics;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import scala.collection.JavaConverters;

import static org.apache.spark.sql.functions.col;

public class CurvineShuffleTest {
    private static final int PARTITIONS = 8;

    // Celeborn names primary data files <partitionId>-<epoch>-0.
    private static final Pattern PRIMARY_FILE = Pattern.compile("(\\d+)-\\d+-0");

    public static void main(String[] args) throws Exception {
        Map<String, String> conf = JavaConverters.mapAsJavaMap(Utils.getPropertiesFromFile(args[0]));
        String root = conf.getOrDefault("celeborn.storage.hdfs.dir", "");
        if (!"HDFS".equals(conf.get("celeborn.storage.availableTypes")) || !root.startsWith("cv://")) {
            throw new IllegalArgumentException("Expected HDFS storage with a cv:// directory in " + args[0]);
        }
        String alias = new Path(root).toUri().getAuthority();
        String addressKey = "celeborn.hadoop.fs.cv." + alias + ".master_addrs";
        if (alias != null && conf.getOrDefault(addressKey, "").isEmpty()) {
            throw new IllegalArgumentException("Missing " + addressKey + " for " + root);
        }
        Path workDir = new Path(root, conf.getOrDefault("celeborn.worker.storage.workingDir",
                "celeborn-worker/shuffle_data"));
        Configuration hadoop = new Configuration();
        Path app;
        FileSystem fs;
        try (SparkSession spark = startSpark(conf, hadoop)) {
            app = new Path(workDir, spark.sparkContext().applicationId());
            long bytes = runShuffle(spark);
            fs = app.getFileSystem(hadoop);
            verifyPartitions(fs, app, bytes);
        }

        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(90);
        while (fs.exists(app)) {
            if (System.nanoTime() >= deadline) {
                throw new AssertionError("Celeborn did not clean up " + app);
            }
            Thread.sleep(1000);
        }
        System.out.println("PASS: Celeborn cleaned up " + app);
    }

    private static SparkSession startSpark(Map<String, String> conf, Configuration hadoop) {
        SparkSession.Builder builder = SparkSession.builder()
                .appName("CurvineShuffleTest")
                .config("spark.shuffle.manager", "org.apache.spark.shuffle.celeborn.SparkShuffleManager")
                .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
                .config("spark.sql.adaptive.localShuffleReader.enabled", "false")
                .config("spark.celeborn.client.push.replicate.enabled", "false")
                .config("spark.celeborn.client.spark.shuffle.fallback.policy", "NEVER");
        conf.forEach((key, value) -> {
            if (key.equals("celeborn.master.endpoints") || key.startsWith("celeborn.storage.")
                    || key.startsWith("celeborn.hadoop.")) {
                builder.config("spark." + key, value);
            }
            if (key.startsWith("celeborn.hadoop.")) {
                hadoop.set(key.substring("celeborn.hadoop.".length()), value);
            }
        });

        return builder.getOrCreate();
    }

    private static long runShuffle(SparkSession spark) {
        // The local executor shares this JVM. Measure before inspecting any files.
        long before = bytesRead();
        long rows = 1_000_000;
        Row result = spark.range(0, rows, 1, PARTITIONS).repartition(PARTITIONS, col("id"))
                .selectExpr("count(*)", "sum(id)").first();
        if (result.getLong(0) != rows || result.getLong(1) != rows * (rows - 1) / 2) {
            throw new AssertionError("Unexpected count and sum: " + result);
        }
        long bytes = bytesRead() - before;
        System.out.println("count=" + rows + " sum=" + result.getLong(1) + " cvBytesRead=" + bytes);
        return bytes;
    }

    private static long bytesRead() {
        StorageStatistics stats = FileSystem.getGlobalStorageStatistics().get("cv");
        return stats == null ? 0 : stats.getLong("bytesRead");
    }

    private static void verifyPartitions(FileSystem fs, Path app, long bytesRead) throws IOException {
        // The final aggregation has its own shuffle with just one partition.
        for (FileStatus shuffle : fs.listStatus(app)) {
            if (!shuffle.isDirectory()) {
                continue;
            }
            Map<String, Long> files = new HashMap<>();
            for (FileStatus file : fs.listStatus(shuffle.getPath())) {
                if (file.isFile() && file.getLen() > 0) {
                    files.put(file.getPath().getName(), file.getLen());
                }
            }

            Set<Integer> partitions = new HashSet<>();
            long dataBytes = 0;
            for (String name : files.keySet()) {
                Matcher file = PRIMARY_FILE.matcher(name);
                if (!file.matches() || !files.containsKey(name + ".index")) {
                    continue;
                }
                int id = Integer.parseInt(file.group(1));
                if (id < PARTITIONS) {
                    partitions.add(id);
                    dataBytes += files.get(name);
                }
            }
            if (partitions.size() != PARTITIONS) {
                continue;
            }
            if (bytesRead < dataBytes) {
                throw new AssertionError("Read " + bytesRead + " bytes from Curvine, expected at least "
                        + dataBytes + " for " + shuffle.getPath());
            }
            System.out.println("shuffle=" + shuffle.getPath() + " partitions=" + partitions.size()
                    + " dataBytes=" + dataBytes);
            return;
        }
        throw new AssertionError("Expected " + PARTITIONS + " nonempty partitions with indexes "
                + "in one shuffle under " + app);
    }
}
