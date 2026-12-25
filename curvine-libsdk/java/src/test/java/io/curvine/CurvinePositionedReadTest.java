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

import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.apache.hadoop.fs.FileSystem;
import org.junit.Test;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

public class CurvinePositionedReadTest {
    private static final byte[] DATA = new byte[1027];

    static {
        new Random(785).nextBytes(DATA);
    }

    // Only substitute the native boundary. Exercise the actual buffer and cursors.
    private static class ChunkStream extends CurvineInputStream {
        int cursor;
        int seeks;
        int chunks;
        int closes;
        boolean failSeek;
        boolean failRead;

        ChunkStream() {
            this(null);
        }

        ChunkStream(FileSystem.Statistics stats) {
            super(null, 0, DATA.length, stats);
        }

        @Override
        void seekNative(long position) throws IOException {
            if (position < 0 || position >= DATA.length) {
                throw new IOException("out-of-range native seek: " + position);
            }
            seeks++;
            cursor = (int) position;
            if (failSeek) {
                throw new IOException("seek failure");
            }
        }

        @Override
        void closeNative() {
            closes++;
        }

        @Override
        ByteBuffer readNativeChunk() throws IOException {
            chunks++;
            int start = cursor;
            cursor = Math.min(cursor + 13, DATA.length);
            if (failRead) {
                throw new IOException("read failure");
            }
            return ByteBuffer.wrap(DATA, start, cursor - start).slice();
        }
    }

    @Test
    public void adjacentRangesKeepChunkAndLeaveCallerPositionAlone() throws IOException {
        FileSystem.Statistics stats = new FileSystem.Statistics("cv");
        ChunkStream in = new ChunkStream(stats);
        byte[] dst = new byte[102];
        in.readFully(0, dst, 1, 35);
        in.readFully(35, dst, 36, 65);
        assertEquals(0, in.getPos());
        assertEquals(0, in.seeks);
        assertEquals(8, in.chunks);
        assertEquals(100, stats.getBytesRead());
        assertEquals(0, dst[0]);
        assertEquals(0, dst[101]);
        assertArrayEquals(Arrays.copyOf(DATA, 100), Arrays.copyOfRange(dst, 1, 101));
        assertEquals(DATA[0] & 255, in.read());
        assertEquals(1, in.seeks);
        assertEquals(101, stats.getBytesRead());
    }

    @Test
    public void interleaveSeekSkipAndShortReads() throws IOException {
        ChunkStream in = new ChunkStream();
        in.seek(17);
        byte[] buf = new byte[30];
        assertEquals(13, in.read(17, buf, 0, buf.length));
        assertEquals(17, in.getPos());
        in.readFully(22, buf, 2, 4);
        assertEquals(DATA[17] & 255, in.read());
        assertEquals(1, in.seeks);
        assertEquals(6, in.skip(6));
        assertEquals(DATA[24] & 255, in.read());
        in.readFully(369, buf);
        assertEquals(DATA.length - 25, in.available());
        in.seek(25);
        assertEquals(DATA[25] & 255, in.read());
        assertArrayEquals(Arrays.copyOfRange(DATA, 369, 399), buf);
    }

    @Test
    public void eofAndInvalidRangesPreserveCursor() throws IOException {
        ChunkStream in = new ChunkStream();
        in.seek(23);
        assertEquals(-1, in.read(DATA.length, new byte[1], 0, 1));
        in.readFully(DATA.length, new byte[0]);
        assertThrows(EOFException.class, () -> in.readFully(DATA.length, new byte[1]));
        assertThrows(EOFException.class, () -> in.readFully(-1, new byte[1]));
        assertThrows(IndexOutOfBoundsException.class, () -> in.readFully(0, new byte[3], 1, 3));
        assertThrows(IndexOutOfBoundsException.class, () -> in.readFully(0, new byte[3], -1, 2));
        assertThrows(IndexOutOfBoundsException.class, () -> in.readFully(0, new byte[3], -1, 0));
        assertEquals(1, in.seeks);
        assertThrows(EOFException.class, () -> in.readFully(DATA.length - 5, new byte[12]));
        assertEquals(23, in.getPos());
        assertEquals(DATA[23] & 255, in.read());
    }

    @Test
    public void brokenNativeOperationInvalidatesCursorAndBuffer() throws IOException {
        ChunkStream in = new ChunkStream();
        assertEquals(DATA[0] & 255, in.read());
        in.failSeek = true;
        assertThrows(IOException.class, () -> in.readFully(200, new byte[2]));
        in.failSeek = false;
        assertEquals(DATA[1] & 255, in.read());
        in.failRead = true;
        assertThrows(IOException.class, () -> in.readFully(100, new byte[20]));
        in.failRead = false;
        assertEquals(2, in.getPos());
        assertEquals(DATA[2] & 255, in.read());
        in.seek(600);
        in.failRead = true;
        assertThrows(IOException.class, () -> in.read());
        in.failRead = false;
        assertEquals(DATA[600] & 255, in.read());
    }

    @Test
    public void singleByteReadsResumeAfterPositionedReadsInTheSameChunk() throws IOException {
        FileSystem.Statistics stats = new FileSystem.Statistics("cv");
        ChunkStream in = new ChunkStream(stats);
        assertEquals(DATA[0] & 255, in.read());
        byte[] dst = new byte[4];
        in.readFully(8, dst);
        assertArrayEquals(Arrays.copyOfRange(DATA, 8, 12), dst);
        assertEquals(DATA[1] & 255, in.read());
        assertEquals(4, in.read(dst));
        assertArrayEquals(Arrays.copyOfRange(DATA, 2, 6), dst);
        assertEquals(6, in.getPos());
        assertEquals(10, stats.getBytesRead());
        assertEquals(1, in.chunks);
        assertEquals(0, in.seeks);
    }

    @Test
    public void positionIsVisibleDuringPositionedIO() throws Exception {
        ExecutorService pool = Executors.newSingleThreadExecutor();
        ChunkStream in = new ChunkStream() {
            @Override
            ByteBuffer readNativeChunk() throws IOException {
                // Query from another thread while this thread holds the reader lock.
                try {
                    pool.submit(() -> {
                        assertEquals(23, getPos());
                        assertEquals(DATA.length - 23, available());
                    }).get(5, TimeUnit.SECONDS);
                } catch (Exception e) {
                    throw new IOException(e);
                }
                return super.readNativeChunk();
            }
        };
        try {
            in.seek(23);
            in.readFully(100, new byte[30]);
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    public void skipCannotRewindPastEof() throws IOException {
        ChunkStream in = new ChunkStream();
        assertEquals(DATA[0] & 255, in.read());
        in.seek(DATA.length);
        assertEquals(0, in.seeks);
        assertEquals(-1, in.read());
        in.seek(DATA.length + 1);
        assertEquals(0, in.seeks);
        assertEquals(0, in.available());
        assertEquals(0, in.skip(1));
        assertEquals(DATA.length + 1, in.getPos());
        assertEquals(-1, in.read());
        // Buffered chunk before the EOF seek stays reusable without a native seek.
        in.seek(2);
        assertEquals(0, in.seeks);
        assertEquals(DATA[2] & 255, in.read());
    }

    @Test
    public void closedStreamRejectsZeroLengthAndNormalPositionedReads() throws IOException {
        ChunkStream in = new ChunkStream();
        assertEquals(DATA[0] & 255, in.read());
        in.close();
        in.close();
        assertEquals(1, in.closes);
        assertThrows(IOException.class, in::read);
        assertThrows(IOException.class, () -> in.read(new byte[0], 0, 0));
        assertThrows(IOException.class, () -> in.read(0, new byte[0], 0, 0));
        assertThrows(IOException.class, () -> in.readFully(0, new byte[0]));
        assertThrows(IOException.class, () -> in.readFully(0, new byte[4], 0, 0));
        assertThrows(IOException.class, () -> in.readFully(0, new byte[4]));
        assertThrows(IOException.class, () -> in.seek(0));
        assertThrows(IOException.class, () -> in.skip(0));
    }

    @Test(timeout = 15000)
    public void concurrentReadFullyHoldsStreamAcrossChunks() throws Exception {
        CountDownLatch firstChunk = new CountDownLatch(1);
        Thread[] contenderRef = new Thread[1];
        ChunkStream in = new ChunkStream() {
            @Override
            ByteBuffer readNativeChunk() throws IOException {
                ByteBuffer chunk = super.readNativeChunk();
                if (chunks == 1) {
                    firstChunk.countDown();
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                    while (contenderRef[0].getState() != Thread.State.BLOCKED
                            && System.nanoTime() < deadline) {
                        Thread.yield();
                    }
                }
                return chunk;
            }
        };
        byte[] first = new byte[65];
        byte[] second = new byte[65];
        Throwable[] contenderError = new Throwable[1];
        Thread contender = new Thread(() -> {
            try {
                firstChunk.await();
                in.readFully(500, second);
            } catch (Throwable t) {
                contenderError[0] = t;
            }
        });
        contenderRef[0] = contender;
        contender.start();
        in.readFully(0, first);
        contender.join(5000);
        if (contenderError[0] != null) {
            throw new AssertionError(contenderError[0]);
        }
        assertArrayEquals(Arrays.copyOfRange(DATA, 0, 65), first);
        assertArrayEquals(Arrays.copyOfRange(DATA, 500, 565), second);
        assertEquals(1, in.seeks);
    }

    @Test(timeout = 15000)
    public void concurrentPositionedReadsAndSequentialReader() throws Exception {
        ChunkStream in = new ChunkStream();
        CountDownLatch start = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(4);
        Future<?>[] readers = new Future<?>[3];
        try {
            for (int i = 0; i < readers.length; i++) {
                Random random = new Random(785 + i);
                readers[i] = pool.submit(() -> {
                    start.await();
                    for (int j = 0; j < 500; j++) {
                        int size = 1 + random.nextInt(127);
                        int pos = random.nextInt(DATA.length - size + 1);
                        byte[] buf = new byte[size];
                        in.readFully(pos, buf);
                        assertArrayEquals(Arrays.copyOfRange(DATA, pos, pos + size), buf);
                    }
                    return null;
                });
            }
            start.countDown();
            for (byte value : DATA) {
                assertEquals(value & 255, in.read());
            }
            for (Future<?> reader : readers) {
                reader.get();
            }
            assertEquals(DATA.length, in.getPos());
            assertEquals(-1, in.read());
        } finally {
            pool.shutdownNow();
        }
    }
}
