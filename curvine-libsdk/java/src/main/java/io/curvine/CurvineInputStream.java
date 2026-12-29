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

import org.apache.hadoop.fs.FSExceptionMessages;
import org.apache.hadoop.fs.FSInputStream;
import org.apache.hadoop.fs.FileSystem;

public class CurvineInputStream extends FSInputStream {
    private final CurvineFsMount libFs;
    private final long nativeHandle;
    private final long fileSize;
    private final FileSystem.Statistics statistics;
    private final long[] tmp = new long[2];

    // Only sequential reads and explicit seeks publish a new caller position.
    private volatile long pos;
    // Under the stream lock: end of the borrowed chunk, or -1 after a JNI failure.
    private long nativePos;
    private ByteBuffer buffer;
    private boolean closed;

    public CurvineInputStream(CurvineFsMount libFs, long nativeHandle, long fileSize, FileSystem.Statistics statistics) {
        this.libFs = libFs;
        this.nativeHandle = nativeHandle;
        this.fileSize = fileSize;
        this.statistics = statistics;
    }

    private void checkClosed() throws IOException {
        if (closed) {
            throw new IOException("Stream has been closed");
        }
    }

    @Override
    public synchronized int read() throws IOException {
        checkClosed();
        long current = pos;
        ByteBuffer chunk = chunkAt(current);
        if (chunk == null) {
            return -1;
        }
        int value = chunk.get() & 0xff;
        pos = current + 1;
        if (statistics != null) {
            statistics.incrementBytesRead(1);
        }
        return value;
    }

    @Override
    public synchronized int read(byte[] dst, int offset, int length) throws IOException {
        checkClosed();
        if (offset < 0 || length < 0 || offset > dst.length - length) {
            throw new IndexOutOfBoundsException("Invalid destination range");
        }
        long current = pos;
        int n = readAt(current, dst, offset, length);
        if (n > 0) {
            pos = current + n;
        }
        return n;
    }

    @Override
    public synchronized int read(long position, byte[] dst, int offset, int length) throws IOException {
        checkClosed();
        validatePositionedReadArgs(position, dst, offset, length);
        return readAt(position, dst, offset, length);
    }

    @Override
    public synchronized void readFully(long position, byte[] dst, int offset, int length)
            throws IOException {
        checkClosed();
        validatePositionedReadArgs(position, dst, offset, length);
        int read = 0;
        while (read < length) {
            int n = readAt(position + read, dst, offset + read, length - read);
            if (n < 0) {
                throw new EOFException(FSExceptionMessages.EOF_IN_READ_FULLY);
            }
            read += n;
        }
    }

    // Hadoop's check allows negative offsets when dst.length - offset >= length.
    @Override
    protected void validatePositionedReadArgs(long position, byte[] dst, int offset, int length)
            throws EOFException {
        if (offset < 0) {
            throw new IndexOutOfBoundsException("Negative destination offset: " + offset);
        }
        super.validatePositionedReadArgs(position, dst, offset, length);
    }

    private int readAt(long position, byte[] dst, int offset, int length) throws IOException {
        if (length == 0) {
            return 0;
        }
        ByteBuffer chunk = chunkAt(position);
        if (chunk == null) {
            return -1;
        }
        int n = Math.min(length, chunk.remaining());
        chunk.get(dst, offset, n);
        if (statistics != null) {
            statistics.incrementBytesRead(n);
        }
        return n;
    }

    // Position the borrowed chunk at the requested byte, fetching a new one only if needed.
    private ByteBuffer chunkAt(long position) throws IOException {
        if (position >= fileSize) {
            return null;
        }
        moveTo(position);
        if (buffer == null || !buffer.hasRemaining()) {
            invalidateChunk();
            ByteBuffer next = readNativeChunk();
            if (next == null || !next.hasRemaining()) {
                return null;
            }
            nativePos = position + next.remaining();
            buffer = next;
        }
        return buffer;
    }

    private void moveTo(long target) throws IOException {
        if (buffer != null) {
            long start = nativePos - buffer.limit();
            if (target >= start && target <= nativePos) {
                buffer.position((int) (target - start));
                return;
            }
        }
        if (target != nativePos) {
            invalidateChunk();
            seekNative(target);
            nativePos = target;
        }
    }

    // JNI can advance the cursor or release the previous chunk even on failure.
    private void invalidateChunk() {
        buffer = null;
        nativePos = -1;
    }

    ByteBuffer readNativeChunk() throws IOException {
        libFs.read(nativeHandle, tmp);
        return tmp[1] <= 0 ? null : CurvineNative.createBuffer(tmp);
    }

    void seekNative(long target) throws IOException {
        libFs.seek(nativeHandle, target);
    }

    void closeNative() throws IOException {
        libFs.closeReader(nativeHandle);
    }

    @Override
    public synchronized void close() throws IOException {
        if (!closed) {
            closed = true;
            invalidateChunk();
            closeNative();
        }
    }

    @Override
    public synchronized void seek(long target) throws IOException {
        checkClosed();
        if (target < 0) {
            throw new IOException("Cannot seek to negative offset");
        }
        if (target != pos) {
            if (target < fileSize) {
                moveTo(target);
            }
            pos = target;
        }
    }

    @Override
    public synchronized long skip(long n) throws IOException {
        checkClosed();
        long current = pos;
        long skipped = Math.max(0, Math.min(n, fileSize - current));
        if (skipped > 0) {
            seek(current + skipped);
        }
        return skipped;
    }

    @Override
    public long getPos() {
        return pos;
    }

    @Override
    public boolean seekToNewSource(long l) throws IOException {
        throw new IOException("This method seekToNewSource is not supported.");
    }

    @Override
    public int available() {
        return (int) Math.min(Integer.MAX_VALUE, Math.max(0, fileSize - pos));
    }
}
