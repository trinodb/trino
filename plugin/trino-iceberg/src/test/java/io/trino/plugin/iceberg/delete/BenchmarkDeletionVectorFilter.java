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
package io.trino.plugin.iceberg.delete;

import com.google.common.collect.ImmutableList;
import io.trino.plugin.iceberg.IcebergColumnHandle;
import io.trino.plugin.iceberg.delete.DeleteManager.DeleteLoadContext;
import io.trino.plugin.iceberg.delete.DeleteManager.SerializedDeletionVector;
import io.trino.spi.Page;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.connector.SourcePage;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.Schema;
import org.apache.iceberg.types.Types;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OperationsPerInvocation;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;

import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Random;
import java.util.concurrent.TimeUnit;

import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.MoreFutures.getFutureValue;
import static io.trino.jmh.Benchmarks.benchmark;
import static io.trino.plugin.iceberg.IcebergTestUtils.BLOCKS_HASH_FACTORY;
import static io.trino.plugin.iceberg.IcebergUtil.getColumnHandle;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static org.apache.iceberg.FileContent.POSITION_DELETES;
import static org.apache.iceberg.MetadataColumns.ROW_POSITION;
import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Filters the pages of one split with a deletion vector, as the page source does for every page it reads. Each page
 * carries the file position of its rows. The positions are contiguous, or skip every other row, as they do when the
 * reader skips rows the query does not select. The deletion vector covers the whole data file, so a split that starts
 * deep in the file also sees the deletes of the rows before it.
 */
@State(Scope.Benchmark)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@BenchmarkMode(Mode.AverageTime)
@Fork(1)
@Warmup(iterations = 5, time = 1, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 10, time = 1, timeUnit = TimeUnit.SECONDS)
public class BenchmarkDeletionVectorFilter
{
    private static final int PAGE_SIZE = 8192;
    private static final int PAGE_COUNT = 128;
    private static final int ROW_COUNT = PAGE_COUNT * PAGE_SIZE;
    // one deleted row in every this many rows before the split, so that every bitmap container before it is populated
    private static final int ROWS_PER_DELETE_BEFORE_SPLIT = 1000;

    private static final Schema SCHEMA = new Schema(optional(1, "key", Types.LongType.get()));
    private static final IcebergColumnHandle ROW_POSITION_COLUMN = getColumnHandle(ROW_POSITION, TESTING_TYPE_MANAGER);
    private static final DeleteFile DELETION_VECTOR_FILE = new DeleteFile(
            POSITION_DELETES,
            "file:///deletion-vector.puffin",
            FileFormat.PUFFIN,
            0L,
            0L,
            ImmutableList.of(),
            OptionalLong.empty(),
            OptionalLong.empty(),
            1L,
            OptionalLong.of(0),
            Optional.of(1),
            Optional.empty());

    @Param
    public DeleteLayout deleteLayout;

    @Param
    public PositionLayout positionLayout;

    // the file position of the first row of the split
    @Param({"0", "500000000"})
    public long splitStart;

    private List<SourcePage> pages;
    private PageFilter pageFilter;

    @Setup
    public void setup()
    {
        long[] filePositions = new long[ROW_COUNT];
        for (int row = 0; row < ROW_COUNT; row++) {
            filePositions[row] = splitStart + (long) row * positionLayout.stride();
        }
        ImmutableList.Builder<SourcePage> pages = ImmutableList.builder();
        for (int page = 0; page < PAGE_COUNT; page++) {
            long[] pagePositions = new long[PAGE_SIZE];
            System.arraycopy(filePositions, page * PAGE_SIZE, pagePositions, 0, PAGE_SIZE);
            pages.add(SourcePage.create(new Page(new LongArrayBlock(PAGE_SIZE, Optional.empty(), pagePositions))));
        }
        this.pages = pages.build();

        DeletionVector.Builder deletionVectorBuilder = DeletionVector.builder();
        for (long filePosition = 0; filePosition < splitStart; filePosition += ROWS_PER_DELETE_BEFORE_SPLIT) {
            deletionVectorBuilder.add(filePosition);
        }
        long splitEnd = splitStart + (long) ROW_COUNT * positionLayout.stride();
        deleteLayout.addDeletes(deletionVectorBuilder, splitStart, splitEnd, (long) PAGE_SIZE * positionLayout.stride());
        DeletionVector deletionVector = deletionVectorBuilder.build().orElseThrow();
        DeleteManager deleteManager = new DeleteManager(TESTING_TYPE_MANAGER, BLOCKS_HASH_FACTORY, () -> {}, directExecutor());
        pageFilter = getFutureValue(deleteManager.createDeletePageFilter(
                "file:///data.parquet",
                OptionalLong.of(1),
                ImmutableList.of(DELETION_VECTOR_FILE),
                ImmutableList.of(ROW_POSITION_COLUMN),
                SCHEMA,
                OptionalLong.empty(),
                OptionalLong.empty(),
                new DeleteLoadContext(
                        _ -> new SerializedDeletionVector(deletionVector.serialize(), () -> {}),
                        (_, _, _) -> {
                            throw new UnsupportedOperationException();
                        },
                        (_, _, _) -> {
                            throw new UnsupportedOperationException();
                        },
                        directExecutor(),
                        MemoryContext.NO_LIMIT)))
                .orElseThrow();

        // verify that the filter retains as many rows as are not deleted
        long expectedRetained = 0;
        for (long filePosition : filePositions) {
            if (!deletionVector.isRowDeleted(filePosition)) {
                expectedRetained++;
            }
        }
        long retained = 0;
        for (SourcePage page : this.pages) {
            retained += pageFilter.filterPositions(page, Positions.range(page.getPositionCount())).size();
        }
        assertThat(retained).isEqualTo(expectedRetained);
    }

    @Benchmark
    @OperationsPerInvocation(ROW_COUNT)
    public void filterPositions(Blackhole blackhole)
    {
        for (SourcePage page : pages) {
            blackhole.consume(pageFilter.filterPositions(page, Positions.range(page.getPositionCount())));
        }
    }

    public enum DeleteLayout
    {
        // no row of the split is deleted; its one delete is just past the split's end
        NONE {
            @Override
            void addDeletes(DeletionVector.Builder builder, long splitStart, long splitEnd, long filePositionsPerPage)
            {
                builder.add(splitEnd + 1);
            }
        },
        SPARSE_0_1 {
            @Override
            void addDeletes(DeletionVector.Builder builder, long splitStart, long splitEnd, long filePositionsPerPage)
            {
                addRandom(builder, splitStart, splitEnd, 0.001);
            }
        },
        SPARSE_1 {
            @Override
            void addDeletes(DeletionVector.Builder builder, long splitStart, long splitEnd, long filePositionsPerPage)
            {
                addRandom(builder, splitStart, splitEnd, 0.01);
            }
        },
        DENSE_10 {
            @Override
            void addDeletes(DeletionVector.Builder builder, long splitStart, long splitEnd, long filePositionsPerPage)
            {
                addRandom(builder, splitStart, splitEnd, 0.1);
            }
        },
        // a few whole pages, and runs that cross a page boundary every 8 pages, about 5% of the rows
        CLUSTERED {
            @Override
            void addDeletes(DeletionVector.Builder builder, long splitStart, long splitEnd, long filePositionsPerPage)
            {
                for (int page : new int[] {10, 50, 90}) {
                    addRange(builder, splitStart + page * filePositionsPerPage, splitStart + (page + 1) * filePositionsPerPage);
                }
                long runHalfLength = filePositionsPerPage / 8;
                for (long boundary = splitStart + 4 * filePositionsPerPage; boundary < splitEnd; boundary += 8 * filePositionsPerPage) {
                    addRange(builder, boundary - runHalfLength, boundary + runHalfLength);
                }
            }
        },
        ALL {
            @Override
            void addDeletes(DeletionVector.Builder builder, long splitStart, long splitEnd, long filePositionsPerPage)
            {
                addRange(builder, splitStart, splitEnd);
            }
        };

        /**
         * Adds the deletes of the split, which covers the file positions [splitStart, splitEnd).
         */
        abstract void addDeletes(DeletionVector.Builder builder, long splitStart, long splitEnd, long filePositionsPerPage);

        private static void addRandom(DeletionVector.Builder builder, long start, long end, double deletedFraction)
        {
            Random random = new Random(42);
            for (long filePosition = start; filePosition < end; filePosition++) {
                if (random.nextDouble() < deletedFraction) {
                    builder.add(filePosition);
                }
            }
        }

        private static void addRange(DeletionVector.Builder builder, long start, long end)
        {
            for (long filePosition = start; filePosition < end; filePosition++) {
                builder.add(filePosition);
            }
        }
    }

    public enum PositionLayout
    {
        CONTIGUOUS(1),
        // every other file position, as when the reader skips the rows the query does not select
        GAPPED(2);

        private final int stride;

        PositionLayout(int stride)
        {
            this.stride = stride;
        }

        int stride()
        {
            return stride;
        }
    }

    static void main()
            throws Exception
    {
        benchmark(BenchmarkDeletionVectorFilter.class)
                .withOptions(optionsBuilder -> optionsBuilder.jvmArgsAppend("--add-modules=jdk.incubator.vector"))
                .run();
    }
}
