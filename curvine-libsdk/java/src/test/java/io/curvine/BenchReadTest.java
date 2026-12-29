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

import io.curvine.bench.BenchParams;
import io.curvine.bench.CurvineBenchV2;
import io.curvine.bench.NIOFileInputStream;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FSInputStream;
import org.junit.Test;

import java.io.DataInputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.junit.Assert.*;

public class BenchReadTest {
    private static class RecordingStream extends FSInputStream {
        final List<Long> offsets = new ArrayList<>();
        int pos;
        int closes;

        @Override public long getPos() { return pos; }
        @Override public void seek(long offset) { pos = Math.toIntExact(offset); }
        @Override public boolean seekToNewSource(long offset) { return false; }
        @Override public int read() { return pos++; }
        @Override public void close() { closes++; }

        @Override
        public int read(long offset, byte[] dst, int start, int length) throws IOException {
            offsets.add(offset);
            return super.read(offset, dst, start, length);
        }
    }

    private static CurvineBenchV2 benchmark(String action, int files, RecordingStream stream) {
        BenchParams params = new BenchParams();
        params.action = action;
        params.threads = 1;
        params.fileNum = files;
        params.bufferSize = 4;
        params.fileSize = 18;
        params.requests = 4;
        params.checksum = false;
        return new CurvineBenchV2(params) {
            @Override
            public DataInputStream createReader(int index) {
                if (index > 0) {
                    throw new IllegalStateException("second file failed to open");
                }
                return new FSDataInputStream(stream);
            }
        };
    }

    @Test
    public void readsUseExpectedOffsetsAndCursor() {
        checkRead("fs.read", 18, 18);
        checkRead("fs.pread", 18, 0, 0L, 4L, 8L, 12L, 16L);
        // First four aligned samples for seed 785, including a repeated offset.
        checkRead("fs.randomRead", 16, 0, 8L, 4L, 8L, 8L);
    }

    private static void checkRead(String action, long bytes, long position, Long... offsets) {
        RecordingStream stream = new RecordingStream();
        CurvineBenchV2 bench = benchmark(action, 1, stream);
        bench.run();
        assertEquals(action, Arrays.asList(offsets), stream.offsets);
        assertEquals(action, position, stream.getPos());
        assertEquals(action, bytes, bench.getTotalLen());
        assertEquals(action, 1, stream.closes);
    }

    @Test
    public void closesEarlierStreamsIfOpenFails() {
        RecordingStream stream = new RecordingStream();
        assertThrows(IllegalStateException.class, () -> benchmark("fs.read", 2, stream).run());
        assertEquals(1, stream.closes);
    }

    @Test
    public void nioReaderSignalsEndOfFile() throws IOException {
        Path file = Files.createTempFile("curvine-bench", ".bin");
        try (NIOFileInputStream in = new NIOFileInputStream(file.toFile(), 4)) {
            assertEquals(0, in.read(new byte[0]));
            assertEquals(-1, in.read(new byte[4]));
        } finally {
            Files.delete(file);
        }
    }
}
