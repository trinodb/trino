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
package io.trino.plugin.iceberg;

import com.google.common.io.MoreFiles;
import com.google.common.io.RecursiveDeleteOption;
import io.airlift.log.Logger;
import io.trino.Session;
import io.trino.blob.cache.local.TestingLocalBlobCachePlugin;
import io.trino.testing.DistributedQueryRunner;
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
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.runner.RunnerException;

import javax.management.ObjectName;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

import static com.google.common.base.Verify.verify;
import static io.airlift.testing.Closeables.closeAllSuppress;
import static io.trino.jmh.Benchmarks.benchmark;
import static java.lang.management.ManagementFactory.getPlatformMBeanServer;
import static java.util.concurrent.TimeUnit.MILLISECONDS;

/**
 * Time each query from submission through fetching the result on a single-node Trino server.
 * Use JMH sample time with multiple threads to measure concurrent queries sharing the cache.
 * At scale factor one, the default Parquet reader loads small files in full even for a narrow projection.
 * The range scan disables this optimization so it only reads the ranges needed for the keys.
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.SingleShotTime)
@OutputTimeUnit(MILLISECONDS)
@Fork(1)
@Warmup(iterations = 40)
@Measurement(iterations = 80)
public class BenchmarkIcebergLocalCache
{
    private static final Logger log = Logger.get(BenchmarkIcebergLocalCache.class);
    private static final String NARROW_SCAN = "SELECT sum(orderkey + custkey) FROM orders";
    private static final String WIDE_SCAN = "SELECT sum(orderkey + custkey + length(comment)) FROM orders";

    @Param({"0", "4", "1024"})
    public int maxMappedPages;

    @Param("0")
    public int maxIdleFileChannels;

    @Param("1")
    public int scaleFactor;

    private Path directory;
    private DistributedQueryRunner runner;
    private Session rangeSession;
    private Object narrowResult;
    private Object wideResult;
    private long writtenPages;
    private long mappedReads;
    private long pageMappings;
    private long reusedChannels;

    @Setup
    public void setup()
            throws Exception
    {
        directory = Files.createTempDirectory("benchmark-iceberg-local-cache");
        try {
            runner = IcebergQueryRunner.builder()
                    .setWorkerCount(0)
                    .setIcebergProperties(Map.of(
                            "fs.cache.enabled", "true",
                            "fs.hadoop.enabled", "true",
                            "iceberg.metadata-cache.enabled", "false",
                            "hive.metastore.catalog.dir", directory.resolve("metastore").toUri().toString()))
                    .withPlugin(new TestingLocalBlobCachePlugin())
                    .withBlobCache("local", Map.of(
                            "fs.cache.directories", directory.resolve("cache").toString(),
                            "fs.cache.max-sizes", "512MB",
                            "fs.cache.max-mapped-pages", Integer.toString(maxMappedPages),
                            "fs.cache.max-idle-file-channels", Integer.toString(maxIdleFileChannels)))
                    .build();
            runner.execute(
                    """
                    CREATE TABLE orders WITH (format = 'PARQUET', partitioning = ARRAY['part']) AS
                    SELECT orderkey, custkey, comment, custkey %% 32 AS part
                    FROM tpch.sf%d.orders
                    """.formatted(scaleFactor));
            rangeSession = Session.builder(runner.getDefaultSession())
                    .setCatalogSessionProperty("iceberg", "parquet_small_file_threshold", "0B")
                    .build();
            wideResult = runner.execute(WIDE_SCAN).getOnlyValue();
            narrowResult = runner.execute(NARROW_SCAN).getOnlyValue();
            writtenPages = cacheCounter("WrittenPages");
            mappedReads = cacheCounter("MappedReads");
            pageMappings = cacheCounter("PageMappings");
            reusedChannels = cacheCounter("ReusedFileChannels");
            verify(writtenPages > 0, "Cache was not populated");
        }
        catch (Throwable e) {
            closeAllSuppress(e, runner, () -> MoreFiles.deleteRecursively(directory, RecursiveDeleteOption.ALLOW_INSECURE));
            throw e;
        }
    }

    @Benchmark
    public void narrowScan()
    {
        verify(narrowResult.equals(runner.execute(NARROW_SCAN).getOnlyValue()), "Unexpected narrow scan result");
    }

    @Benchmark
    public void narrowRangeScan()
    {
        verify(narrowResult.equals(runner.execute(rangeSession, NARROW_SCAN).getOnlyValue()), "Unexpected narrow range scan result");
    }

    @Benchmark
    public void wideScan()
    {
        verify(wideResult.equals(runner.execute(WIDE_SCAN).getOnlyValue()), "Unexpected wide scan result");
    }

    private static long cacheCounter(String name)
            throws Exception
    {
        return (long) getPlatformMBeanServer().getAttribute(new ObjectName("io.trino.blob.cache.local:name=LocalBlobCache"), name);
    }

    @TearDown
    public void tearDown()
            throws Exception
    {
        try (DistributedQueryRunner _ = runner) {
            verify(cacheCounter("WrittenPages") == writtenPages, "Unexpected cache fill");
            long reads = cacheCounter("MappedReads") - mappedReads;
            verify((reads > 0) == (maxMappedPages > 0), "Unexpected mapping usage");
            log.info("Cached %s pages, served %s mapped reads, created %s additional mappings, reused %s file channels",
                    writtenPages,
                    reads,
                    cacheCounter("PageMappings") - pageMappings,
                    cacheCounter("ReusedFileChannels") - reusedChannels);
        }
        finally {
            MoreFiles.deleteRecursively(directory, RecursiveDeleteOption.ALLOW_INSECURE);
        }
    }

    static void main()
            throws RunnerException
    {
        benchmark(BenchmarkIcebergLocalCache.class).run();
    }
}
