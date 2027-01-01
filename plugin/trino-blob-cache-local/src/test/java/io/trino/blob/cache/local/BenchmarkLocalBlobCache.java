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
package io.trino.blob.cache.local;

import com.google.common.collect.ImmutableList;
import com.google.common.io.MoreFiles;
import com.google.common.io.RecursiveDeleteOption;
import io.airlift.units.DataSize;
import io.trino.spi.cache.Blob;
import io.trino.spi.cache.BlobSource;
import io.trino.spi.cache.CacheKey;
import io.trino.spi.catalog.CatalogName;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Threads;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.runner.RunnerException;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Random;
import java.util.concurrent.ThreadLocalRandom;

import static com.google.common.base.Verify.verify;
import static io.airlift.tracing.Tracing.noopTracer;
import static io.trino.jmh.Benchmarks.benchmark;
import static java.util.concurrent.TimeUnit.SECONDS;

/**
 * Each thread reads the same cached blob through its own handle. Use JMH's -t to vary concurrency,
 * and -p pages=... to exceed the mapping limit or the available OS page cache. Each page needs
 * slightly more than 1 MiB of temporary disk space. ENCRYPTED always uses the channel path.
 */
@State(Scope.Thread)
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(SECONDS)
@Threads(8)
@Fork(1)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
public class BenchmarkLocalBlobCache
{
    private static final int PAGE_SIZE = 1024 * 1024;

    @Param({"4096", "65536", "1048576"})
    public int readSize;

    private Blob blob;
    private byte[] buffer;
    private long position;
    private long length;

    @Setup
    public void setup(CacheState state)
            throws IOException
    {
        blob = state.open();
        length = blob.length();
        buffer = new byte[readSize];
        position = (long) ThreadLocalRandom.current().nextInt(state.pages) * PAGE_SIZE;
    }

    @TearDown
    public void tearDown()
            throws IOException
    {
        blob.close();
        verify(blob.loadedSize() == 0, "Unexpected cache miss");
    }

    @Benchmark
    public byte[] randomRead()
            throws IOException
    {
        long offset = ThreadLocalRandom.current().nextLong(length / readSize) * readSize;
        blob.read(offset, buffer, 0, readSize);
        return buffer;
    }

    @Benchmark
    public byte[] sequentialRead()
            throws IOException
    {
        if (position + readSize > length) {
            position = 0;
        }
        blob.read(position, buffer, 0, readSize);
        position += readSize;
        return buffer;
    }

    @State(Scope.Benchmark)
    public static class CacheState
    {
        @Param("16")
        public int pages;

        @Param({"0", "4", "1024"})
        public int maxMappedPages;

        @Param("0")
        public int maxIdleFileChannels;

        @Param({"NONE", "CHECKSUM", "ENCRYPTED"})
        public PageProtectionMode protection;

        private final LocalBlobCacheStats stats = new LocalBlobCacheStats();
        private final byte[] data = new byte[PAGE_SIZE];
        private Path directory;
        private LocalBlobCache cache;
        private CatalogSalt salt;

        @Setup
        public void setup()
                throws IOException
        {
            directory = Files.createTempDirectory("benchmark-local-blob-cache");
            cache = new LocalBlobCache(noopTracer(), new LocalBlobCacheConfig()
                    .setCacheDirectories(ImmutableList.of(directory.toString()))
                    .setMaxCacheSizes(ImmutableList.of(DataSize.ofBytes(2L * pages * PAGE_SIZE)))
                    .setCachePageSize(DataSize.ofBytes(PAGE_SIZE))
                    .setMaxMappedPages(maxMappedPages)
                    .setMaxIdleFileChannels(maxIdleFileChannels)
                    .setPageProtection(protection));
            salt = cache.catalogSalt(new CatalogName("benchmark"));
            new Random(42).nextBytes(data);
            try (Blob blob = open()) {
                byte[] buffer = new byte[PAGE_SIZE];
                for (long offset = 0; offset < blob.length(); offset += PAGE_SIZE) {
                    blob.read(offset, buffer, 0, PAGE_SIZE);
                }
            }
            verify(cache.getDiskStats().getWrittenPages() == pages, "Failed to populate cache");
        }

        private Blob open()
                throws IOException
        {
            BlobSource source = new BlobSource()
            {
                @Override
                public long length()
                {
                    return (long) pages * PAGE_SIZE;
                }

                @Override
                public void readFully(long position, byte[] buffer, int offset, int length)
                {
                    verify(position % PAGE_SIZE == 0 && length == PAGE_SIZE, "Unexpected source read");
                    System.arraycopy(data, 0, buffer, offset, length);
                }
            };
            return cache.get(CacheKey.of("benchmark", "blob"), source, salt, stats).orElseThrow();
        }

        @TearDown
        public void tearDown()
                throws IOException
        {
            cache.shutdown();
            MoreFiles.deleteRecursively(directory, RecursiveDeleteOption.ALLOW_INSECURE);
        }
    }

    static void main()
            throws RunnerException
    {
        benchmark(BenchmarkLocalBlobCache.class).run();
    }
}
