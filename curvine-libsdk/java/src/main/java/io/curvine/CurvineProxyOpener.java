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

import io.curvine.exception.CurvineException;
import io.curvine.proto.MountInfoProto;
import io.curvine.proto.WriteTypeProto;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FSInputStream;
import org.apache.hadoop.fs.Path;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Optional;

/**
 * Read path shared by the transparent proxy filesystems ({@link S3aProxyFileSystem},
 * {@link CosnProxyFileSystem}, {@link HdfsProxyFileSystem}): a UFS path on a CacheMode mount in
 * Curvine is served from Curvine; anything else is left to the native filesystem.
 *
 * <p>Only CacheMode mounts are accelerated. The proxies answer metadata calls
 * ({@code getFileStatus}, {@code listStatus}) from the UFS, which is the authority only in
 * CacheMode. On an FsMode mount Curvine is the authority and the UFS holds a write-back copy
 * that may lag, so serving bytes from Curvine could disagree with the length the caller got
 * from the UFS; those files are read natively.
 */
final class CurvineProxyOpener {
    private static final Logger LOGGER = LoggerFactory.getLogger(CurvineProxyOpener.class);

    /** Opens the same file through the native (UFS) filesystem. */
    @FunctionalInterface
    interface UfsOpener {
        FSDataInputStream open() throws IOException;
    }

    /**
     * Checks through the native filesystem that the caller may read the file, e.g. HDFS
     * {@code access(path, READ)}. A Curvine cache hit never reaches the UFS, so without this
     * check it would skip the UFS authorization.
     */
    @FunctionalInterface
    interface ReadAuthorizer {
        void checkRead() throws IOException;

        ReadAuthorizer NONE = () -> { };
    }

    private CurvineProxyOpener() {
    }

    /** {@link #tryOpen(CurvineFileSystem, Path, int, ReadAuthorizer, UfsOpener)} with no read check. */
    static FSDataInputStream tryOpen(CurvineFileSystem fs, Path ufsPath, int bufferSize,
                                     UfsOpener ufsOpener) {
        return tryOpen(fs, ufsPath, bufferSize, ReadAuthorizer.NONE, ufsOpener);
    }

    /**
     * Try to open {@code ufsPath} through Curvine.
     *
     * @param fs         the Curvine filesystem, or {@code null} when the proxy is disabled
     * @param ufsPath    fully qualified UFS path (e.g. {@code hdfs://ns/warehouse/a.parquet})
     * @param authorizer checks the caller may read the file natively, before Curvine serves it
     * @param ufsOpener  reopens the file natively when a Curvine read fails mid-stream
     * @return a stream served by Curvine, or {@code null} when the caller must use the native
     *         filesystem (proxy disabled, path not on a CacheMode mount, read check failed, or
     *         Curvine open failed)
     */
    static FSDataInputStream tryOpen(CurvineFileSystem fs, Path ufsPath, int bufferSize,
                                     ReadAuthorizer authorizer, UfsOpener ufsOpener) {
        if (fs == null) {
            return null;
        }

        Path cvPath;
        try {
            cvPath = fs.togglePath(ufsPath, true).orElse(null);
            if (cvPath == null) {
                return null;
            }
            // Resolved once, at open: the stream keeps the mode of the mount it was opened
            // from, and a mid-stream fallback needs no further lookup.
            if (!isCacheMode(fs.getMountInfo(cvPath))) {
                LOGGER.debug("{} is not on a CacheMode mount, reading it natively", ufsPath);
                return null;
            }
        } catch (Exception e) {
            LOGGER.warn("Failed to look up the curvine mount of {}: {}", ufsPath, e.getMessage());
            return null;
        }

        try {
            authorizer.checkRead();
        } catch (Exception e) {
            // The native open runs the same check and reports the denial to the caller.
            LOGGER.debug("Native read check of {} failed, reading it natively: {}", ufsPath, e.getMessage());
            return null;
        }

        try {
            FSInputStream inputStream = (FSInputStream) fs.open(cvPath, bufferSize).getWrappedStream();
            if (fs.getFilesystemConf().enable_fallback_read_ufs) {
                // CacheMode: the UFS is the authority, so a failed read may continue from it.
                inputStream = new CurvineFallbackInputStream(inputStream, () -> {
                    try {
                        return ufsOpener.open();
                    } catch (IOException e) {
                        throw new UncheckedIOException(e);
                    }
                });
            }
            return new FSDataInputStream(inputStream);
        } catch (Exception e) {
            if (isCacheMiss(e)) {
                // Mounted but not cached (or cache invalid): the normal miss path.
                LOGGER.debug("Curvine cache miss {} -> {}", ufsPath, cvPath);
            } else {
                LOGGER.warn("Failed to open curvine file {} -> {}: {}", cvPath, ufsPath, e.getMessage());
            }
            return null;
        }
    }

    /** Whether the mount is in CacheMode; a path that is not mounted is not. */
    static boolean isCacheMode(Optional<MountInfoProto> mountInfo) {
        return mountInfo
                .map(info -> info.getWriteType() == WriteTypeProto.WRITE_TYPE_PROTO_CACHE_MODE)
                .orElse(false);
    }

    /**
     * The proxy requires {@code enable_rust_read_ufs=false}, so on a miss Curvine refuses to
     * read the UFS itself and reports {@code UNSUPPORTED_UFS_READ}; the caller then reads natively.
     */
    static boolean isCacheMiss(Exception e) {
        return e instanceof CurvineException
                && ((CurvineException) e).getErrno() == CurvineException.UNSUPPORTED_UFS_READ;
    }
}
