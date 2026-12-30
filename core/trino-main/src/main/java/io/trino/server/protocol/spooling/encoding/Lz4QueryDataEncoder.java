/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.trino.server.protocol.spooling.encoding;

import io.airlift.compress.v3.lz4.Lz4Compressor;
import io.trino.server.protocol.spooling.QueryDataEncoder;

import java.io.IOException;
import java.io.OutputStream;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;

public class Lz4QueryDataEncoder
        extends CompressedQueryDataEncoder
{
    private static final int MAX_POOLED_COMPRESSORS = Math.max(16, Runtime.getRuntime().availableProcessors() * 2);
    // Bounded pool of stateless-between-calls Lz4Compressor instances to avoid per-segment
    // off-heap Arena.ofAuto() + Cleaner allocations in Lz4NativeCompressor.
    private static final BlockingQueue<Lz4Compressor> COMPRESSOR_POOL = new ArrayBlockingQueue<>(MAX_POOLED_COMPRESSORS);

    public Lz4QueryDataEncoder(QueryDataEncoder delegate, int compressionThreshold)
    {
        super(delegate, compressionThreshold);
    }

    @Override
    protected int compress(byte[] buffer, int uncompressedSize, OutputStream output)
            throws IOException
    {
        byte[] compressed;
        int compressedSize;
        Lz4Compressor compressor = borrowCompressor();
        try {
            compressed = new byte[compressor.maxCompressedLength(uncompressedSize)];
            compressedSize = compressor.compress(buffer, 0, uncompressedSize, compressed, 0, compressed.length);
        }
        finally {
            releaseCompressor(compressor);
        }
        output.write(compressed, 0, compressedSize);
        return compressedSize;
    }

    private static Lz4Compressor borrowCompressor()
    {
        Lz4Compressor compressor = COMPRESSOR_POOL.poll();
        if (compressor != null) {
            return compressor;
        }
        return Lz4Compressor.create();
    }

    private static void releaseCompressor(Lz4Compressor compressor)
    {
        COMPRESSOR_POOL.offer(compressor);
    }

    @Override
    public String encoding()
    {
        return delegate.encoding() + "+lz4";
    }
}
