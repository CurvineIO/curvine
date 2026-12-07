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
import java.io.UncheckedIOException;
import java.util.function.Supplier;
import org.apache.hadoop.fs.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class CurvineFallbackInputStream extends FSInputStream {
    public static final Logger LOGGER = LoggerFactory.getLogger(CurvineFallbackInputStream.class);

    private final FSInputStream cvInputStream;

    private FSDataInputStream ufsInputStream;

    private final Supplier<FSDataInputStream> ufsInputStreamSupplier;

    private final FallbackGuard fallbackGuard;

    private final byte[] oneByte = new byte[1];

    /** Whether Curvine has returned any bytes to the caller; see {@link #read(byte[], int, int)}. */
    private boolean curvineBytesDelivered;

    private boolean closed;

    /**
     * Decides, after a Curvine read failed once Curvine had already returned bytes, whether the
     * read may continue from the UFS. It runs only on that failure, so it may make an RPC.
     */
    @FunctionalInterface
    interface FallbackGuard {
        boolean allowFallback() throws IOException;
    }

    public CurvineFallbackInputStream(FSInputStream cvInputStream, Supplier<FSDataInputStream> ufsInputStreamSupplier) {
        this(cvInputStream, ufsInputStreamSupplier, () -> true);
    }

    CurvineFallbackInputStream(FSInputStream cvInputStream,
                               Supplier<FSDataInputStream> ufsInputStreamSupplier,
                               FallbackGuard fallbackGuard) {
        this.cvInputStream = cvInputStream;
        this.ufsInputStreamSupplier = ufsInputStreamSupplier;
        this.fallbackGuard = fallbackGuard;
    }

    private void checkClosed() throws IOException {
        if (closed) {
            throw new EOFException("stream has been closed!");
        }
    }

    @Override
    public int read() throws IOException {
        checkClosed();
        if (read(oneByte, 0, oneByte.length) == -1) {
            return -1;
        }
        return oneByte[0] & 0xff;
    }

    @Override
    public int read(byte[] buf) throws IOException {
        checkClosed();
        return read(buf, 0, buf.length);
    }

    @Override
    public int read(byte[] buf, int offset, int length) throws IOException {
        if (ufsInputStream != null) {
            return ufsInputStream.read(buf, offset, length);
        }
        try {
            int n = cvInputStream.read(buf, offset, length);
            if (n > 0) {
                curvineBytesDelivered = true;
            }
            return n;
        } catch (IOException e) {
            // Before Curvine has returned anything, reading the file from the UFS instead
            // cannot mix two versions, so the guard only applies after the first bytes.
            if (curvineBytesDelivered) {
                checkFallbackAllowed(e);
            }
            LOGGER.warn("An error occurred while reading data from Curvine." +
                    " Use ufs to continue reading data. pos = {}", cvInputStream.getPos(), e);
            ufsInputStream = openUfs(e);
            ufsInputStream.seek(cvInputStream.getPos());
            return ufsInputStream.read(buf, offset, length);
        }
    }

    /**
     * Rethrows {@code curvineError} when the guard refuses the fallback. A guard that cannot
     * decide (it threw, e.g. the Curvine master is unreachable) also refuses: bytes have
     * already been returned, and if the mount is in FsMode the UFS copy may be older or not
     * yet flushed, so continuing from it could splice two file versions into one read. A
     * reopen (e.g. a task retry) still falls back to the UFS at open time.
     */
    private void checkFallbackAllowed(IOException curvineError) throws IOException {
        boolean allowed;
        try {
            allowed = fallbackGuard.allowFallback();
        } catch (IOException | RuntimeException guardError) {
            curvineError.addSuppressed(guardError);
            LOGGER.warn("Curvine read failed and ufs fallback safety could not be checked", curvineError);
            throw curvineError;
        }
        if (!allowed) {
            LOGGER.warn("Curvine read failed and ufs fallback is not allowed for this mount", curvineError);
            throw curvineError;
        }
    }

    /**
     * Opens the UFS stream after a Curvine read failed. The supplier cannot throw a checked
     * exception, so openers wrap {@link IOException} in {@link UncheckedIOException}; unwrap it
     * here so callers see the native open failure as an {@link IOException}.
     */
    private FSDataInputStream openUfs(IOException curvineError) throws IOException {
        try {
            return ufsInputStreamSupplier.get();
        } catch (UncheckedIOException e) {
            IOException cause = e.getCause();
            cause.addSuppressed(curvineError);
            throw cause;
        }
    }

    @Override
    public void close() throws IOException {
        if (closed) {
            return;
        }

        try {
            if (cvInputStream != null) {
                try {
                    cvInputStream.close();
                } catch (IOException e) {
                    if (ufsInputStream == null) {
                        throw e;
                    }
                }
            }

            if (ufsInputStream != null) {
                ufsInputStream.close();
            }
        } finally {
            closed = true;
        }
    }

    @Override
    public void seek(long targetPos) throws IOException {
        checkClosed();
        if (ufsInputStream != null) {
            ufsInputStream.seek(targetPos);
        } else {
            cvInputStream.seek(targetPos);
        }
    }

    @Override
    public long skip(long n) throws IOException {
        checkClosed();
        if (ufsInputStream != null) {
            return ufsInputStream.skip(n);
        } else {
            return cvInputStream.skip(n);
        }
    }

    @Override
    public long getPos() throws IOException {
        checkClosed();
        if (ufsInputStream != null) {
            return ufsInputStream.getPos();
        } else {
            return cvInputStream.getPos();
        }
    }

    @Override
    public boolean seekToNewSource(long l) throws IOException {
        throw new IOException("This method seekToNewSource is not supported.");
    }

    @Override
    public int available() throws IOException {
        if (ufsInputStream != null) {
            return ufsInputStream.available();
        } else {
            return cvInputStream.available();
        }
    }
}
