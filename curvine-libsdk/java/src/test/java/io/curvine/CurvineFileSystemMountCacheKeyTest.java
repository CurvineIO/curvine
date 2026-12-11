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
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertTrue;

/**
 * Pure-Java tests for {@link CurvineFileSystem#mountCacheKey(FilesystemConf)}.
 * Does not load JNI.
 */
public class CurvineFileSystemMountCacheKeyTest {

    @Test
    public void sameMasterDifferentUnifiedFsProducesDifferentKeys() throws Exception {
        FilesystemConf unified = conf("localhost:8995", true, false);
        FilesystemConf pureCv = conf("localhost:8995", false, false);

        String unifiedKey = CurvineFileSystem.mountCacheKey(unified);
        String pureCvKey = CurvineFileSystem.mountCacheKey(pureCv);

        assertEquals("localhost:8995|unified=true|rust_ufs=false|rust_fallback=true", unifiedKey);
        assertEquals("localhost:8995|unified=false|rust_ufs=false|rust_fallback=true", pureCvKey);
        assertNotEquals(unifiedKey, pureCvKey);
    }

    @Test
    public void sameMasterDifferentRustUfsProducesDifferentKeys() throws Exception {
        FilesystemConf cacheLookup = conf("localhost:8995", true, false);
        FilesystemConf rustUfs = conf("localhost:8995", true, true);

        assertNotEquals(
                CurvineFileSystem.mountCacheKey(cacheLookup),
                CurvineFileSystem.mountCacheKey(rustUfs));
    }

    @Test
    public void proxyInstanceDoesNotShareMountWithPlainClient() throws Exception {
        // The proxy's Curvine instance disables the Rust UFS fallback; a plain cv:// client on
        // the same master must keep its own native mount with the fallback.
        FilesystemConf plain = conf("localhost:8995", true, false);
        FilesystemConf proxy = new FilesystemConf(
                CurvineFilesystemProvider.proxyConf(hadoopConf("localhost:8995", true, false)));

        assertTrue(proxy.disable_rust_fallback_read_ufs);
        assertFalse(plain.disable_rust_fallback_read_ufs);
        assertEquals("localhost:8995|unified=true|rust_ufs=false|rust_fallback=false",
                CurvineFileSystem.mountCacheKey(proxy));
        assertNotEquals(CurvineFileSystem.mountCacheKey(plain), CurvineFileSystem.mountCacheKey(proxy));
    }

    @Test
    public void defaultSingleClientKeepsStableKeyPerMaster() throws Exception {
        FilesystemConf first = conf("master-0:8995", true, false);
        FilesystemConf second = conf("master-0:8995", true, false);

        assertEquals(
                "master-0:8995|unified=true|rust_ufs=false|rust_fallback=true",
                CurvineFileSystem.mountCacheKey(first));
        assertEquals(
                CurvineFileSystem.mountCacheKey(first),
                CurvineFileSystem.mountCacheKey(second));
    }

    private static FilesystemConf conf(String masterAddrs, boolean unified, boolean rustUfs)
            throws Exception {
        return new FilesystemConf(hadoopConf(masterAddrs, unified, rustUfs));
    }

    private static Configuration hadoopConf(String masterAddrs, boolean unified, boolean rustUfs) {
        Configuration conf = new Configuration();
        conf.set("fs.cv.master_addrs", masterAddrs);
        conf.set("fs.cv.enable_unified_fs", Boolean.toString(unified));
        conf.set("fs.cv.enable_rust_read_ufs", Boolean.toString(rustUfs));
        return conf;
    }
}
