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

package io.curvine;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.permission.FsAction;
import org.apache.hadoop.hdfs.DistributedFileSystem;

import java.io.IOException;
import java.net.URI;

/**
 * Transparent Curvine read acceleration for {@code hdfs://} paths.
 *
 * <p>Enable with {@code fs.hdfs.impl=io.curvine.HdfsProxyFileSystem}. Reads of cached files
 * under a CacheMode Curvine mount of the HDFS path are served from Curvine. Everything else uses
 * the native {@link DistributedFileSystem}: unmounted paths, FsMode mounts, cache misses, and all
 * writes, metadata operations and delegation tokens. If Curvine is disabled or fails to open a
 * file, the read falls back to HDFS.
 *
 * <p>Metadata stays on HDFS, so only CacheMode mounts (HDFS authoritative) are accelerated; see
 * {@link CurvineProxyOpener}. Before a file is served from Curvine, the caller's read
 * permission is checked with the NameNode ({@code access(path, READ)}), so HDFS permissions and
 * ACLs still apply: a hit saves the data transfer, not the NameNode round trip.
 *
 * <p>{@code openFile()} needs no override: {@link DistributedFileSystem} does not override
 * {@code openFileWithOptions}, whose default implementation delegates to {@link #open(Path, int)}.
 */
public class HdfsProxyFileSystem extends DistributedFileSystem {
    private CurvineFilesystemProvider provider;

    @Override
    public void initialize(URI uri, Configuration conf) throws IOException {
        super.initialize(uri, conf);
        provider = new CurvineFilesystemProvider(conf);
    }

    @Override
    public FSDataInputStream open(Path path, int bufferSize) throws IOException {
        // Mount points are keyed by the full UFS URI, so resolve relative paths first. The
        // deferred fallback must reopen this same file even if the working directory changes
        // before a later read fails, so every open below uses the path qualified now.
        Path qualified = makeQualified(path);
        FSDataInputStream cvInputStream = CurvineProxyOpener.tryOpen(curvineFs(), qualified, bufferSize,
                () -> checkUfsRead(qualified), () -> openUfs(qualified, bufferSize));
        return cvInputStream != null ? cvInputStream : openUfs(qualified, bufferSize);
    }

    /** The Curvine filesystem, or {@code null} when the proxy is disabled. */
    CurvineFileSystem curvineFs() {
        return provider == null ? null : provider.getFs();
    }

    /** Throws when the caller may not read {@code path} in HDFS (AccessControlException etc.). */
    void checkUfsRead(Path path) throws IOException {
        access(path, FsAction.READ);
    }

    FSDataInputStream openUfs(Path path, int bufferSize) throws IOException {
        return super.open(path, bufferSize);
    }

    @Override
    public void close() throws IOException {
        try {
            super.close();
        } finally {
            if (provider != null) {
                provider.close();
            }
        }
    }
}
