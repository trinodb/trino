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
package io.trino.operator;

import com.google.common.collect.ImmutableList;
import io.airlift.slice.Slices;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.type.Type;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.profile.GCProfiler;
import org.openjdk.jmh.runner.RunnerException;

import java.util.List;
import java.util.concurrent.TimeUnit;

import static io.trino.SequencePageBuilder.createSequencePage;
import static io.trino.jmh.Benchmarks.benchmark;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;

@SuppressWarnings("MethodMayBeStatic")
@State(Scope.Thread)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Fork(1)
@Warmup(iterations = 3, time = 500, timeUnit = TimeUnit.MILLISECONDS)
@Measurement(iterations = 5, time = 500, timeUnit = TimeUnit.MILLISECONDS)
@BenchmarkMode(Mode.AverageTime)
public class BenchmarkSpoolingPagePartitioner
{
    private static final long TARGET_SIZE_16MB = 16L * 1024 * 1024;
    private static final long TARGET_SIZE_4MB = 4L * 1024 * 1024;

    @State(Scope.Thread)
    public static class SmallPagesData
    {
        @Param({"1000", "10000", "50000"})
        private int pageCount = 1000;

        private List<Page> pages;

        @Setup(Level.Trial)
        public void setup()
        {
            pages = createSmallPages(pageCount);
        }
    }

    @State(Scope.Thread)
    public static class MultiPartitionSmallPagesData
    {
        private List<Page> pages;

        @Setup(Level.Trial)
        public void setup()
        {
            // 10,000 pages x 1,080 bytes = 10.8 MB partitioned into 4 MB chunks
            pages = createSmallPages(10_000);
        }
    }

    private static List<Page> createSmallPages(int pageCount)
    {
        List<Type> types = ImmutableList.of(BIGINT, BIGINT, BIGINT);
        // 40 rows x 27 bytes = 1,080 bytes per page
        Page template = createSequencePage(types, 40, 0, 0, 0);
        // Pre-compute and cache page size before measurement
        template.getSizeInBytes();
        ImmutableList.Builder<Page> builder = ImmutableList.builderWithExpectedSize(pageCount);
        for (int i = 0; i < pageCount; i++) {
            builder.add(template);
        }
        return builder.build();
    }

    @State(Scope.Thread)
    public static class LargePagesData
    {
        private List<Page> page64Mb;
        private List<Page> page128Mb;
        private List<Page> rlePage64Mb;
        private List<Page> dictionaryPage64Mb;
        private List<Page> varcharPage64Mb;

        @Setup(Level.Trial)
        public void setup()
        {
            List<Type> types = ImmutableList.of(BIGINT, BIGINT, BIGINT);
            // 27 bytes per row
            int rows64Mb = (int) ((64L * 1024 * 1024) / 27);
            Page p64 = createSequencePage(types, rows64Mb, 0, 0, 0);
            // Pre-compute and cache page sizes before measurement
            p64.getSizeInBytes();
            page64Mb = ImmutableList.of(p64);

            int rows128Mb = (int) ((128L * 1024 * 1024) / 27);
            Page p128 = createSequencePage(types, rows128Mb, 0, 0, 0);
            p128.getSizeInBytes();
            page128Mb = ImmutableList.of(p128);

            // RLE page with ~64 MB logical size (64-byte varchar repeated 1M times)
            BlockBuilder singleVarchar = VARCHAR.createBlockBuilder(null, 1);
            VARCHAR.writeSlice(singleVarchar, Slices.utf8Slice("x".repeat(59)));
            Block rleBlock = RunLengthEncodedBlock.create(singleVarchar.build(), 1_048_576);
            Page rlePage = new Page(rleBlock);
            rlePage.getSizeInBytes();
            rlePage64Mb = ImmutableList.of(rlePage);

            // Dictionary page with ~64 MB logical size (1,024 distinct 59-byte strings, 1M positions)
            BlockBuilder dictBuilder = VARCHAR.createBlockBuilder(null, 1024);
            for (int i = 0; i < 1024; i++) {
                VARCHAR.writeSlice(dictBuilder, Slices.utf8Slice(("v" + i + "_").repeat(20).substring(0, 59)));
            }
            int[] ids = new int[1_048_576];
            for (int i = 0; i < ids.length; i++) {
                ids[i] = i & 1023;
            }
            Block dictBlock = DictionaryBlock.create(ids.length, dictBuilder.build(), ids);
            Page dictPage = new Page(dictBlock);
            dictPage.getSizeInBytes();
            dictionaryPage64Mb = ImmutableList.of(dictPage);

            // Variable-width VARCHAR page with ~64 MB size
            BlockBuilder varcharBuilder = VARCHAR.createBlockBuilder(null, 500_000);
            String shortValue = "a".repeat(32);
            String longValue = "b".repeat(220);
            for (int i = 0; i < 500_000; i++) {
                VARCHAR.writeSlice(varcharBuilder, Slices.utf8Slice((i & 1) == 0 ? shortValue : longValue));
            }
            Page varcharPage = new Page(varcharBuilder.build());
            varcharPage.getSizeInBytes();
            varcharPage64Mb = ImmutableList.of(varcharPage);
        }
    }

    @Benchmark
    public List<List<Page>> partitionSmallPages(SmallPagesData data)
    {
        return SpoolingPagePartitioner.partition(data.pages, TARGET_SIZE_16MB);
    }

    @Benchmark
    public List<List<Page>> partitionSmallPagesMultiPartition(MultiPartitionSmallPagesData data)
    {
        return SpoolingPagePartitioner.partition(data.pages, TARGET_SIZE_4MB);
    }

    @Benchmark
    public List<List<Page>> partitionLargePage64Mb(LargePagesData data)
    {
        return SpoolingPagePartitioner.partition(data.page64Mb, TARGET_SIZE_16MB);
    }

    @Benchmark
    public List<List<Page>> partitionLargePage128Mb(LargePagesData data)
    {
        return SpoolingPagePartitioner.partition(data.page128Mb, TARGET_SIZE_16MB);
    }

    @Benchmark
    public List<List<Page>> partitionRlePage64Mb(LargePagesData data)
    {
        return SpoolingPagePartitioner.partition(data.rlePage64Mb, TARGET_SIZE_16MB);
    }

    @Benchmark
    public List<List<Page>> partitionDictionaryPage64Mb(LargePagesData data)
    {
        return SpoolingPagePartitioner.partition(data.dictionaryPage64Mb, TARGET_SIZE_16MB);
    }

    @Benchmark
    public List<List<Page>> partitionVarcharPage64Mb(LargePagesData data)
    {
        return SpoolingPagePartitioner.partition(data.varcharPage64Mb, TARGET_SIZE_16MB);
    }

    static void main()
            throws RunnerException
    {
        benchmark(BenchmarkSpoolingPagePartitioner.class)
                .withOptions(optionsBuilder -> optionsBuilder
                        .addProfiler(GCProfiler.class)
                        .jvmArgs("-Xmx4g"))
                .run();
    }
}
