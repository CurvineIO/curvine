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

import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FSInputStream;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.security.AccessControlException;
import org.junit.Test;

import io.curvine.exception.CurvineException;
import io.curvine.proto.MountInfoProto;
import io.curvine.proto.WriteTypeProto;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Pure-Java tests for the transparent HDFS proxy read path. The native library is not
 * required: {@link FakeCurvineFs} replaces mount lookup and Curvine reads.
 */
public class HdfsProxyFileSystemTest {
    private static final String UFS_ROOT = "hdfs://ns1/warehouse";
    private static final String CV_ROOT = "/hdfs-cache/warehouse";

    private static final byte[] CV_DATA = "curvine-data".getBytes(StandardCharsets.UTF_8);
    private static final byte[] UFS_DATA = "hdfs!!-data!".getBytes(StandardCharsets.UTF_8);

    @Test
    public void disabledProxyUsesNativeFilesystem() throws Exception {
        assertNull(CurvineProxyOpener.tryOpen(null, new Path(UFS_ROOT + "/a"), 4096, failingUfs()));
    }

    @Test
    public void unmountedPathUsesNativeFilesystem() throws Exception {
        FakeCurvineFs fs = new FakeCurvineFs(true);
        assertNull(CurvineProxyOpener.tryOpen(fs, new Path("hdfs://ns1/other/a"), 4096, failingUfs()));
        assertTrue(fs.opened.isEmpty());
    }

    @Test
    public void mountedPathIsServedFromCurvine() throws Exception {
        FakeCurvineFs fs = new FakeCurvineFs(true);
        FSDataInputStream in = CurvineProxyOpener.tryOpen(fs, new Path(UFS_ROOT + "/a"), 4096, failingUfs());

        assertEquals(1, fs.opened.size());
        assertEquals(new Path(CV_ROOT + "/a"), fs.opened.get(0));
        assertTrue(in.getWrappedStream() instanceof CurvineFallbackInputStream);
        assertArrayEquals(CV_DATA, readAll(in));
        // The mount mode is looked up once, at open.
        assertEquals(1, fs.mountInfoLookups);
        assertEquals(new Path(CV_ROOT + "/a"), fs.mountInfoPaths.get(0));
    }

    @Test
    public void fallbackWrapperIsSkippedWhenDisabled() throws Exception {
        FakeCurvineFs fs = new FakeCurvineFs(false);
        FSDataInputStream in = CurvineProxyOpener.tryOpen(fs, new Path(UFS_ROOT + "/a"), 4096, failingUfs());
        assertTrue(in.getWrappedStream() instanceof BytesInputStream);
    }

    @Test
    public void curvineOpenFailureUsesNativeFilesystem() throws Exception {
        FakeCurvineFs fs = new FakeCurvineFs(true);
        fs.openError = new IOException("curvine unavailable");
        assertNull(CurvineProxyOpener.tryOpen(fs, new Path(UFS_ROOT + "/a"), 4096, failingUfs()));
    }

    @Test
    public void cacheMissUsesNativeFilesystem() throws Exception {
        FakeCurvineFs fs = new FakeCurvineFs(true);
        fs.openError = CurvineException.create(
                CurvineException.UNSUPPORTED_UFS_READ, "File /hdfs-cache/warehouse/a unsupported ufs read");
        assertNull(CurvineProxyOpener.tryOpen(fs, new Path(UFS_ROOT + "/a"), 4096, failingUfs()));
    }

    @Test
    public void onlyUnsupportedUfsReadIsCacheMiss() {
        assertTrue(CurvineProxyOpener.isCacheMiss(CurvineException.create(
                CurvineException.UNSUPPORTED_UFS_READ, "File /a unsupported ufs read")));
        assertFalse(CurvineProxyOpener.isCacheMiss(
                new CurvineException(CurvineException.TIMEOUT, "rpc timeout")));
        assertFalse(CurvineProxyOpener.isCacheMiss(new IOException("worker down")));
    }

    @Test
    public void curvineReadFailureContinuesFromUfsAtSamePosition() throws Exception {
        FakeCurvineFs fs = new FakeCurvineFs(true);
        fs.failReadAt = 4;
        FSDataInputStream in = CurvineProxyOpener.tryOpen(fs, new Path(UFS_ROOT + "/a"), 4096,
                () -> new FSDataInputStream(new BytesInputStream(UFS_DATA, -1)));

        byte[] out = readAll(in);
        // First 4 bytes come from Curvine, the rest from HDFS starting at offset 4.
        assertEquals(UFS_DATA.length, out.length);
        assertEquals("curv",new String(out, 0, 4, StandardCharsets.UTF_8));
        assertEquals("!!-data!", new String(out, 4, out.length - 4, StandardCharsets.UTF_8));
    }

    @Test
    public void fsModeMountIsReadNatively() throws Exception {
        // FsMode: Curvine is the authority and HDFS holds a write-back copy that may lag, while
        // the proxy answers getFileStatus from HDFS. Serving Curvine bytes could disagree with
        // that length, so the file is left to the native filesystem.
        FakeCurvineFs fs = new FakeCurvineFs(true);
        fs.writeType = WriteTypeProto.WRITE_TYPE_PROTO_FS_MODE;
        assertNull(CurvineProxyOpener.tryOpen(fs, new Path(UFS_ROOT + "/a"), 4096,
                failingAuthorizer(), failingUfs()));
        assertTrue(fs.opened.isEmpty());
    }

    @Test
    public void mountLookupFailureReadsNatively() throws Exception {
        FakeCurvineFs fs = new FakeCurvineFs(true);
        fs.mountInfoError = new IOException("master unreachable");
        assertNull(CurvineProxyOpener.tryOpen(fs, new Path(UFS_ROOT + "/a"), 4096,
                failingAuthorizer(), failingUfs()));
        assertTrue(fs.opened.isEmpty());
    }

    @Test
    public void mountRemovedBeforeLookupReadsNatively() throws Exception {
        // The local mount cache still maps the path, but the master no longer has the mount.
        FakeCurvineFs fs = new FakeCurvineFs(true);
        fs.writeType = null;
        assertNull(CurvineProxyOpener.tryOpen(fs, new Path(UFS_ROOT + "/a"), 4096,
                failingAuthorizer(), failingUfs()));
        assertTrue(fs.opened.isEmpty());
    }

    @Test
    public void midStreamFallbackKeepsTheModeResolvedAtOpen() throws Exception {
        // The stream was opened from a CacheMode mount; a later remount does not change how
        // its failed read continues, and the failure path makes no mount lookup.
        FakeCurvineFs fs = new FakeCurvineFs(true);
        fs.failReadAt = 4;
        FSDataInputStream in = CurvineProxyOpener.tryOpen(fs, new Path(UFS_ROOT + "/a"), 4096,
                () -> new FSDataInputStream(new BytesInputStream(UFS_DATA, -1)));
        fs.writeType = WriteTypeProto.WRITE_TYPE_PROTO_FS_MODE;
        fs.mountInfoError = new IOException("master unreachable");

        byte[] out = readAll(in);
        assertEquals("curv", new String(out, 0, 4, StandardCharsets.UTF_8));
        assertEquals("!!-data!", new String(out, 4, out.length - 4, StandardCharsets.UTF_8));
        assertEquals(1, fs.mountInfoLookups);
    }

    @Test
    public void onlyCacheModeIsAccelerated() {
        assertFalse(CurvineProxyOpener.isCacheMode(Optional.empty()));
        assertTrue(CurvineProxyOpener.isCacheMode(
                Optional.of(mountInfo(WriteTypeProto.WRITE_TYPE_PROTO_CACHE_MODE))));
        assertFalse(CurvineProxyOpener.isCacheMode(
                Optional.of(mountInfo(WriteTypeProto.WRITE_TYPE_PROTO_FS_MODE))));
    }

    @Test
    public void readCheckRunsBeforeCurvineServesTheFile() throws Exception {
        FakeCurvineFs fs = new FakeCurvineFs(true);
        List<String> calls = new ArrayList<>();
        FSDataInputStream in = CurvineProxyOpener.tryOpen(fs, new Path(UFS_ROOT + "/a"), 4096,
                () -> calls.add("check:" + fs.opened.size()), failingUfs());

        assertEquals(1, calls.size());
        assertEquals("check:0", calls.get(0));
        assertArrayEquals(CV_DATA, readAll(in));
    }

    @Test
    public void failedReadCheckLeavesTheFileToTheNativeOpen() throws Exception {
        FakeCurvineFs fs = new FakeCurvineFs(true);
        assertNull(CurvineProxyOpener.tryOpen(fs, new Path(UFS_ROOT + "/a"), 4096, () -> {
            throw new AccessControlException("Permission denied: user=alice, access=READ");
        }, failingUfs()));
        assertTrue(fs.opened.isEmpty());
    }

    @Test
    public void readCheckIsSkippedForFilesNotServedByCurvine() throws Exception {
        // No extra NameNode call for unmounted paths or FsMode mounts.
        FakeCurvineFs fs = new FakeCurvineFs(true);
        assertNull(CurvineProxyOpener.tryOpen(fs, new Path("hdfs://ns1/other/a"), 4096,
                failingAuthorizer(), failingUfs()));
        fs.writeType = WriteTypeProto.WRITE_TYPE_PROTO_FS_MODE;
        assertNull(CurvineProxyOpener.tryOpen(fs, new Path(UFS_ROOT + "/a"), 4096,
                failingAuthorizer(), failingUfs()));
    }

    @Test
    public void proxyChecksHdfsReadPermissionOnCacheHit() throws Exception {
        FakeCurvineFs fs = new FakeCurvineFs(true);
        TestProxy proxy = new TestProxy(fs);
        proxy.setWorkingDirectory(new Path("/warehouse"));

        assertArrayEquals(CV_DATA, readAll(proxy.open(new Path("a"), 4096)));
        assertEquals(1, proxy.readChecks.size());
        assertEquals(new Path(UFS_ROOT + "/a"), proxy.readChecks.get(0));
        assertEquals(0, proxy.ufsOpens);
    }

    @Test
    public void proxyDeniedReadGoesToHdfsAndIsNotServedFromCurvine() throws Exception {
        FakeCurvineFs fs = new FakeCurvineFs(true);
        TestProxy proxy = new TestProxy(fs);
        proxy.denyRead = true;

        try {
            proxy.open(new Path("/warehouse/a"), 4096);
            fail("expected the HDFS permission error");
        } catch (AccessControlException e) {
            assertEquals("Permission denied", e.getMessage());
        }
        assertTrue(fs.opened.isEmpty());
        assertEquals(1, proxy.ufsOpens);
    }

    @Test
    public void proxyQualifiesPathAndFallsBackToHdfs() throws Exception {
        FakeCurvineFs fs = new FakeCurvineFs(true);
        TestProxy proxy = new TestProxy(fs);

        FSDataInputStream mounted = proxy.open(new Path("/warehouse/a"), 4096);
        assertArrayEquals(CV_DATA, readAll(mounted));
        assertEquals(new Path(CV_ROOT + "/a"), fs.opened.get(0));
        assertEquals(0, proxy.ufsOpens);

        FSDataInputStream unmounted = proxy.open(new Path("/other/a"), 4096);
        assertArrayEquals(UFS_DATA, readAll(unmounted));
        assertEquals(1, proxy.ufsOpens);
    }

    @Test
    public void proxyUsesHdfsWhenCurvineDisabled() throws Exception {
        TestProxy proxy = new TestProxy(null);
        assertArrayEquals(UFS_DATA, readAll(proxy.open(new Path("/warehouse/a"), 4096)));
        assertEquals(1, proxy.ufsOpens);
    }

    @Test
    public void fallbackReopensPathQualifiedAtOpenTime() throws Exception {
        FakeCurvineFs fs = new FakeCurvineFs(true);
        fs.failReadAt = 4;
        TestProxy proxy = new TestProxy(fs);
        proxy.setWorkingDirectory(new Path("/warehouse"));

        FSDataInputStream in = proxy.open(new Path("a"), 4096);
        // The Curvine read fails after the working directory moved; fallback must still
        // reopen the file that was opened, not "a" relative to the new directory.
        proxy.setWorkingDirectory(new Path("/other"));
        byte[] out = readAll(in);

        assertEquals(new Path(CV_ROOT + "/a"), fs.opened.get(0));
        assertEquals(1, proxy.ufsPaths.size());
        assertEquals(new Path(UFS_ROOT + "/a"), proxy.ufsPaths.get(0));
        assertEquals("!!-data!", new String(out, 4, out.length - 4, StandardCharsets.UTF_8));
    }

    @Test
    public void nativeOpenUsesQualifiedPath() throws Exception {
        TestProxy proxy = new TestProxy(null);
        proxy.setWorkingDirectory(new Path("/warehouse"));
        readAll(proxy.open(new Path("a"), 4096));
        assertEquals(new Path(UFS_ROOT + "/a"), proxy.ufsPaths.get(0));
    }

    @Test
    public void fallbackOpenFailureSurfacesAsIOException() throws Exception {
        FakeCurvineFs fs = new FakeCurvineFs(true);
        fs.failReadAt = 4;
        FSDataInputStream in = CurvineProxyOpener.tryOpen(fs, new Path(UFS_ROOT + "/a"), 4096, () -> {
            throw new IOException("hdfs unavailable");
        });

        byte[] buf = new byte[CV_DATA.length];
        assertEquals(4, in.read(buf, 0, buf.length));
        try {
            in.read(buf, 0, buf.length);
            fail("expected IOException from the native fallback open");
        } catch (IOException e) {
            assertEquals("hdfs unavailable", e.getMessage());
            assertEquals(1, e.getSuppressed().length);
            assertEquals("worker down", e.getSuppressed()[0].getMessage());
        }
    }

    private static CurvineProxyOpener.UfsOpener failingUfs() {
        return () -> {
            throw new AssertionError("native filesystem must not be opened");
        };
    }

    private static CurvineProxyOpener.ReadAuthorizer failingAuthorizer() {
        return () -> {
            throw new AssertionError("read check must not run");
        };
    }

    private static MountInfoProto mountInfo(WriteTypeProto writeType) {
        return MountInfoProto.newBuilder().setWriteType(writeType).buildPartial();
    }

    private static byte[] readAll(FSDataInputStream in) throws IOException {
        java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream();
        byte[] buf = new byte[3];
        int n;
        while ((n = in.read(buf, 0, buf.length)) != -1) {
            out.write(buf, 0, n);
        }
        in.close();
        return out.toByteArray();
    }

    /** Proxy with the HDFS client and Curvine provider replaced; no cluster needed. */
    private static class TestProxy extends HdfsProxyFileSystem {
        private final CurvineFileSystem cv;
        private Path workingDir = new Path("hdfs://ns1/");
        final List<Path> ufsPaths = new ArrayList<>();
        final List<Path> readChecks = new ArrayList<>();
        boolean denyRead;
        int ufsOpens;

        TestProxy(CurvineFileSystem cv) {
            this.cv = cv;
        }

        @Override
        public URI getUri() {
            return URI.create("hdfs://ns1");
        }

        @Override
        public Path getWorkingDirectory() {
            return workingDir;
        }

        @Override
        public void setWorkingDirectory(Path dir) {
            // Tests pass absolute paths only.
            workingDir = new Path("hdfs://ns1" + dir.toUri().getPath());
        }

        @Override
        CurvineFileSystem curvineFs() {
            return cv;
        }

        @Override
        void checkUfsRead(Path path) throws IOException {
            readChecks.add(path);
            if (denyRead) {
                throw new AccessControlException("Permission denied");
            }
        }

        @Override
        FSDataInputStream openUfs(Path path, int bufferSize) throws IOException {
            ufsOpens++;
            ufsPaths.add(path);
            if (denyRead) {
                // The NameNode enforces the same permission on the native open.
                throw new AccessControlException("Permission denied");
            }
            return new FSDataInputStream(new BytesInputStream(UFS_DATA, -1));
        }
    }

    /** Mounts {@link #UFS_ROOT} at {@link #CV_ROOT} and serves {@link #CV_DATA}. */
    private static class FakeCurvineFs extends CurvineFileSystem {
        private final FilesystemConf conf;
        final List<Path> opened = new ArrayList<>();
        IOException openError;
        int failReadAt = -1;
        /** Mode reported for the mount; {@code null} reports the path as no longer mounted. */
        WriteTypeProto writeType = WriteTypeProto.WRITE_TYPE_PROTO_CACHE_MODE;
        IOException mountInfoError;
        int mountInfoLookups;
        final List<Path> mountInfoPaths = new ArrayList<>();

        FakeCurvineFs(boolean fallback) throws Exception {
            conf = new FilesystemConf(new Configuration(false));
            conf.enable_fallback_read_ufs = fallback;
        }

        @Override
        public FilesystemConf getFilesystemConf() {
            return conf;
        }

        @Override
        public Optional<Path> togglePath(Path path, boolean checkCache) {
            String p = path.toString();
            if (p.equals(UFS_ROOT) || p.startsWith(UFS_ROOT + "/")) {
                return Optional.of(new Path(CV_ROOT + p.substring(UFS_ROOT.length())));
            }
            return Optional.empty();
        }

        @Override
        public Optional<MountInfoProto> getMountInfo(Path path) throws IOException {
            mountInfoLookups++;
            mountInfoPaths.add(path);
            if (mountInfoError != null) {
                throw mountInfoError;
            }
            return writeType == null ? Optional.empty() : Optional.of(mountInfo(writeType));
        }

        @Override
        public FSDataInputStream open(Path path, int bufferSize) throws IOException {
            if (openError != null) {
                throw openError;
            }
            opened.add(path);
            return new FSDataInputStream(new BytesInputStream(CV_DATA, failReadAt));
        }
    }

    /** In-memory seekable stream that throws once {@code failAt} bytes have been read. */
    private static class BytesInputStream extends FSInputStream {
        private final byte[] data;
        private final int failAt;
        private int pos;

        BytesInputStream(byte[] data, int failAt) {
            this.data = data;
            this.failAt = failAt;
        }

        @Override
        public int read() throws IOException {
            byte[] one = new byte[1];
            return read(one, 0, 1) == -1 ? -1 : one[0] & 0xff;
        }

        @Override
        public int read(byte[] buf, int off, int len) throws IOException {
            if (failAt >= 0 && pos >= failAt) {
                throw new IOException("worker down");
            }
            if (pos >= data.length) {
                return -1;
            }
            int limit = failAt >= 0 ? Math.min(data.length, failAt) : data.length;
            int n = Math.min(len, limit - pos);
            System.arraycopy(data, pos, buf, off, n);
            pos += n;
            return n;
        }

        @Override
        public void seek(long target) {
            pos = (int) target;
        }

        @Override
        public long getPos() {
            return pos;
        }

        @Override
        public boolean seekToNewSource(long target) {
            return false;
        }
    }
}
