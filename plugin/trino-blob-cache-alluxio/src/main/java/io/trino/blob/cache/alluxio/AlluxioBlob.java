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
package io.trino.blob.cache.alluxio;

import alluxio.client.file.URIStatus;
import alluxio.client.file.cache.CacheManager;
import alluxio.client.file.cache.store.PageStoreDir;
import alluxio.conf.AlluxioConfiguration;
import io.opentelemetry.api.trace.Tracer;
import io.trino.spi.cache.Blob;
import io.trino.spi.cache.BlobSource;

import java.io.EOFException;
import java.io.IOException;
import java.util.concurrent.atomic.AtomicLong;

import static java.util.Objects.checkFromIndexSize;
import static java.util.Objects.requireNonNull;

final class AlluxioBlob
        implements Blob
{
    private final BlobSource delegate;
    private final String description;
    private final long length;
    private final AlluxioCacheStats statistics;
    private final AlluxioInputHelper helper;
    private final AtomicLong cachedSize = new AtomicLong();
    private final AtomicLong loadedSize = new AtomicLong();

    AlluxioBlob(
            Tracer tracer,
            BlobSource delegate,
            String cacheKey,
            URIStatus status,
            CacheManager cacheManager,
            PageStoreDir cacheDirectory,
            AlluxioConfiguration configuration,
            AlluxioCacheStats statistics)
    {
        this.delegate = requireNonNull(delegate, "delegate is null");
        this.description = delegate.toString();
        this.length = requireNonNull(status, "status is null").getLength();
        this.statistics = requireNonNull(statistics, "statistics is null");
        this.helper = new AlluxioInputHelper(tracer, description, cacheKey, status, cacheManager, cacheDirectory, configuration, statistics);
    }

    @Override
    public long length()
    {
        return length;
    }

    @Override
    public void read(long position, byte[] buffer, int offset, int bufferLength)
            throws IOException
    {
        checkFromIndexSize(offset, bufferLength, buffer.length);
        if (position < 0) {
            throw new IOException("Negative seek offset");
        }
        if (bufferLength == 0) {
            return;
        }
        if (bufferLength > length - position) {
            throw new EOFException("Read past end of file %s: position %s, length %s, file length %s".formatted(description, position, bufferLength, length));
        }

        // Copy every cached page before loading the missing ones. Loading a page into a full cache
        // evicts another page, which could be one that this read still needs.
        AlluxioInputHelper.CacheRead read = helper.doCacheRead(position, buffer, offset, bufferLength);
        cachedSize.addAndGet(read.cachedLength());
        for (AlluxioInputHelper.MissingRange missing : read.missingRanges()) {
            doExternalRead(position + missing.offset(), buffer, offset + missing.offset(), missing.length());
        }
    }

    @Override
    public long cachedSize()
    {
        return cachedSize.get();
    }

    @Override
    public long loadedSize()
    {
        return loadedSize.get();
    }

    private void doExternalRead(long position, byte[] buffer, int offset, int bufferLength)
            throws IOException
    {
        AlluxioInputHelper.PageAlignedRead aligned = helper.alignRead(position, bufferLength);
        byte[] readBuffer = new byte[aligned.length()];
        delegate.readFully(aligned.pageStart(), readBuffer, 0, readBuffer.length);

        helper.putCache(aligned.pageStart(), aligned.pageEnd(), readBuffer, aligned.length());
        System.arraycopy(readBuffer, aligned.pageOffset(), buffer, offset, bufferLength);
        statistics.recordExternalRead(readBuffer.length);
        loadedSize.addAndGet(readBuffer.length);
    }

    @Override
    public String toString()
    {
        return description;
    }

    @Override
    public void close()
            throws IOException
    {
        delegate.close();
    }
}
