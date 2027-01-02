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
package io.trino.execution.v2.join;

import io.airlift.slice.Slices;
import io.trino.execution.buffer.CompressionCodec;
import io.trino.execution.v2.ExecutionContext;
import io.trino.execution.v2.join.JoinRowFormat.GatherScratch;
import io.trino.execution.v2.spill.LocalSpillStorage;
import io.trino.execution.v2.spill.SlabRunReader;
import io.trino.execution.v2.spill.SlabRunWriter;
import io.trino.execution.v2.spill.SpillRunHandle;
import io.trino.operator.DriverContext;
import io.trino.operator.FixedSizeRecords;
import io.trino.operator.FlatHashStrategyCompiler;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.spi.Page;
import io.trino.spi.block.ArrayBlockBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.MapBlockBuilder;
import io.trino.spi.block.RowBlockBuilder;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.SqlVarbinary;
import io.trino.spi.type.TrinoNumber;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.spiller.SpillerStats;
import io.trino.sql.planner.plan.PlanNodeId;
import it.unimi.dsi.fastutil.HashCommon;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigDecimal;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.SplittableRandom;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ScheduledExecutorService;
import java.util.function.Supplier;
import java.util.stream.IntStream;

import static com.google.common.util.concurrent.MoreExecutors.newDirectExecutorService;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.airlift.slice.SizeOf.sizeOfByteArray;
import static io.airlift.slice.SizeOf.sizeOfLongArray;
import static io.airlift.slice.SizeOf.sizeOfObjectArray;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.block.BlockAssertions.assertBlockEquals;
import static io.trino.execution.v2.V2DriverHarness.executionContext;
import static io.trino.execution.v2.V2DriverHarness.syncControl;
import static io.trino.execution.v2.V2DriverHarness.v2TaskContext;
import static io.trino.execution.v2.join.JoinVariableWidthData.MAX_PACKED_CHUNKS;
import static io.trino.execution.v2.join.UnchainedJoinTable.EMPTY_CHUNK_ARRAY_BYTES;
import static io.trino.execution.v2.join.UnchainedJoinTable.MAX_CHUNK_SIZE;
import static io.trino.execution.v2.join.UnchainedJoinTable.recordsBytes;
import static io.trino.execution.v2.join.UnchainedJoinTable.variableDataBytes;
import static io.trino.metadata.InternalBlockEncodingSerde.TESTING_BLOCK_ENCODING_SERDE;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.CharType.createCharType;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.HyperLogLogType.HYPER_LOG_LOG;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.NumberType.NUMBER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.RowType.anonymousRow;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.testing.assertions.Assert.assertEqualsIgnoreOrder;
import static io.trino.util.StructuralTestUtil.mapType;
import static it.unimi.dsi.fastutil.HashCommon.murmurHash3;
import static java.lang.Float.floatToRawIntBits;
import static java.lang.Math.min;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestUnchainedJoinTable
{
    @TempDir
    private Path spillPath;

    private static final int G1_HUMONGOUS_LIMIT = 512 * 1024;
    private static final TypeOperators TYPE_OPERATORS = new TypeOperators();
    private static final FlatHashStrategyCompiler STRATEGY_COMPILER =
            new FlatHashStrategyCompiler(TYPE_OPERATORS, new NullSafeHashCompiler(TYPE_OPERATORS));

    private static final RowType ROW_KEY_TYPE = anonymousRow(BIGINT, BIGINT);
    private static final ArrayType ARRAY_KEY_TYPE = new ArrayType(BIGINT);
    private static final MapType MAP_KEY_TYPE = mapType(BIGINT, VARCHAR);

    private enum JoinType
    {
        INNER(false, false),
        LEFT(true, false),
        RIGHT(false, true),
        FULL(true, true);

        final boolean probeOuter;
        final boolean buildOuter;

        JoinType(boolean probeOuter, boolean buildOuter)
        {
            this.probeOuter = probeOuter;
            this.buildOuter = buildOuter;
        }
    }

    private enum KeyShape
    {
        BIGINT_KEY(List.of(BIGINT), List.of(0)),
        VARCHAR_KEY(List.of(VARCHAR), List.of(0)),
        BIGINT_VARCHAR_KEY(List.of(BIGINT, VARCHAR), List.of(0, 1)),
        DUPLICATE_BIGINT_KEY(List.of(BIGINT), List.of(0, 0)),
        DOUBLE_KEY(List.of(DOUBLE), List.of(0)),
        REAL_KEY(List.of(REAL), List.of(0)),
        ROW_KEY(List.of(ROW_KEY_TYPE), List.of(0)),
        ARRAY_KEY(List.of(ARRAY_KEY_TYPE), List.of(0)),
        MAP_KEY(List.of(MAP_KEY_TYPE), List.of(0)),
        INTEGER_KEY(List.of(INTEGER), List.of(0)),
        DATE_KEY(List.of(DATE), List.of(0));

        final List<Type> keyTypes;
        final List<Integer> buildKeyChannels;

        KeyShape(List<Type> keyTypes, List<Integer> buildKeyChannels)
        {
            this.keyTypes = keyTypes;
            this.buildKeyChannels = buildKeyChannels;
        }
    }

    private enum SpillShape
    {
        // spill the staged rows, clear, reload and build
        STAGING_ONE,
        // three staged runs in one spill run, built by one Pass 2 that rebases each run's chunk index
        STAGING_MULTI,
        // STAGING_MULTI with a small maxPackedChunks, so the staged runs or only their combined chunks need wide pointers
        STAGING_MULTI_WIDE,
        // STAGING_MULTI_WIDE with enough rows that every run fills several slabs, the last one in part
        STAGING_MULTI_WIDE_SLABS,
        // spill the finalized table and reload it through fromRecords
        FINALIZED,
    }

    // how a staging shape's rows leave the builder
    private enum StagingMode
    {
        // detach, write the detached rows, and release them once the run is sealed
        DETACH,
        // detach, and build the detached rows without writing them
        DETACH_IN_MEMORY,
    }

    private enum PayloadShape
    {
        NARROW,
        WIDE_OVERFLOW,
        HLL_PROJECTED,
        ZERO_OUTPUT,
    }

    private record Dataset(
            List<Type> buildTypes,
            List<Integer> buildKeyChannels,
            List<Integer> filterChannels,
            List<Integer> outputChannels,
            int filterBuildChannel,
            List<Type> probeTypes,
            List<Integer> probeKeyChannels,
            int probeValueChannel,
            List<Page> buildPages,
            List<Page> probePages,
            int totalBuildRows,
            int nonNullBuildRows) {}

    @ParameterizedTest
    @CsvSource({
            "BIGINT_KEY,           NARROW,        0, false, false",
            "BIGINT_KEY,           WIDE_OVERFLOW, 0, true,  true",
            "VARCHAR_KEY,          NARROW,        4, false, true",
            "VARCHAR_KEY,          WIDE_OVERFLOW, 4, true,  false",
            "BIGINT_VARCHAR_KEY,   WIDE_OVERFLOW, 3, true,  true",
            "BIGINT_VARCHAR_KEY,   HLL_PROJECTED, 0, false, true",
            "BIGINT_VARCHAR_KEY,   ZERO_OUTPUT,   0, false, false",
            "DUPLICATE_BIGINT_KEY, WIDE_OVERFLOW, 2, true,  true",
            "DOUBLE_KEY,           NARROW,        0, false, true",
            "DOUBLE_KEY,           HLL_PROJECTED, 4, true,  true",
            "REAL_KEY,             WIDE_OVERFLOW, 0, false, false",
            "ROW_KEY,              HLL_PROJECTED, 3, true,  true",
            "ARRAY_KEY,            WIDE_OVERFLOW, 0, false, true",
            "MAP_KEY,              HLL_PROJECTED, 2, true,  true",
            "INTEGER_KEY,          WIDE_OVERFLOW, 3, true,  true",
            "DATE_KEY,             NARROW,        0, false, false",
    })
    void testDifferentialOracle(KeyShape keyShape, PayloadShape payloadShape, int routeBits, boolean partitionedScatter, boolean reloadFromRecords)
    {
        // Unique keys and duplicate keys (8x)
        for (int distinctDivisor : new int[] {1, 8}) {
            Dataset dataset = generateDataset(
                    keyShape,
                    payloadShape,
                    600,
                    Math.max(1, 600 / distinctDivisor),
                    500,
                    0.75,
                    0.08,
                    0.08,
                    113,
                    100L + keyShape.ordinal() * 31L + payloadShape.ordinal() * 7L + distinctDivisor);
            for (JoinType joinType : JoinType.values()) {
                for (boolean useFilter : new boolean[] {false, true}) {
                    verifyAgainstReference(dataset, joinType, useFilter, routeBits, partitionedScatter, reloadFromRecords, false);
                }
            }
        }
    }

    @Test
    void testEdgeCasesAndClear()
    {
        for (KeyShape keyShape : List.of(KeyShape.BIGINT_KEY, KeyShape.VARCHAR_KEY, KeyShape.ROW_KEY, KeyShape.DUPLICATE_BIGINT_KEY)) {
            // Empty build, empty probe, both empty
            Dataset emptyBuild = generateDataset(keyShape, PayloadShape.NARROW, 0, 0, 120, 0.5, 0.0, 0.1, 40, 1L);
            Dataset emptyProbe = generateDataset(keyShape, PayloadShape.WIDE_OVERFLOW, 120, 40, 0, 0.5, 0.1, 0.0, 40, 2L);
            Dataset bothEmpty = generateDataset(keyShape, PayloadShape.NARROW, 0, 0, 0, 0.5, 0.0, 0.0, 40, 3L);
            // All-NULL build keys (nonNullRowCount == 0, rowCount > 0: all rows must appear in unmatched scan)
            Dataset allNullBuild = generateDataset(keyShape, PayloadShape.WIDE_OVERFLOW, 90, 10, 80, 1.0, 1.0, 0.2, 30, 4L);
            // One key repeated on every build row (long duplicate chain)
            Dataset allSameKey = generateDataset(keyShape, PayloadShape.WIDE_OVERFLOW, 1_500, 1, 200, 0.8, 0.0, 0.0, 211, 5L);

            for (Dataset dataset : List.of(emptyBuild, emptyProbe, bothEmpty, allNullBuild, allSameKey)) {
                for (JoinType joinType : JoinType.values()) {
                    verifyAgainstReference(dataset, joinType, false, 0, false, true, false);
                }
            }
        }

        // Builder clear() releases all staged bytes cleanly and allows reuse
        Dataset dataset = generateDataset(KeyShape.BIGINT_VARCHAR_KEY, PayloadShape.WIDE_OVERFLOW, 200, 50, 100, 0.8, 0.1, 0.1, 64, 99L);
        UnchainedJoinTable.Builder builder = new UnchainedJoinTable.Builder(
                STRATEGY_COMPILER,
                dataset.buildTypes(),
                dataset.buildKeyChannels(),
                dataset.filterChannels(),
                dataset.outputChannels(),
                200,
                0,
                UnchainedJoinTable.WIDE_VAR_THRESHOLD);
        for (Page page : dataset.buildPages()) {
            builder.addPage(page);
        }
        assertThat(builder.rowCount()).isEqualTo(dataset.totalBuildRows());
        assertThat(builder.nonNullRowCount()).isEqualTo(dataset.nonNullBuildRows());
        assertThat(builder.retainedSizeInBytes()).isPositive();

        builder.clear();
        assertThat(builder.rowCount()).isZero();
        assertThat(builder.retainedSizeInBytes()).isZero();

        for (Page page : dataset.buildPages()) {
            builder.addPage(page);
        }
        UnchainedJoinTable table = builder.build(true);
        assertThat(table.rowCount()).isEqualTo(dataset.totalBuildRows());
        assertThat(table.nonNullRowCount()).isEqualTo(dataset.nonNullBuildRows());
        table.release();
        assertThat(table.retainedSizeInBytes()).isZero();

        // a page with too few hashes is rejected before the builder changes
        UnchainedJoinTable.Builder uniqueKeys = new UnchainedJoinTable.Builder(STRATEGY_COMPILER, List.of(BIGINT), List.of(0), 3, 0);
        Page threeKeys = new Page(bigintBlock(1, 2, 3));
        assertThatThrownBy(() -> uniqueKeys.addPage(threeKeys, new long[2], 0)).isInstanceOf(IndexOutOfBoundsException.class);
        assertThat(uniqueKeys.rowCount()).isZero();

        // a released table fails even where it holds no duplicate to follow
        uniqueKeys.addPage(threeKeys);
        UnchainedJoinTable uniqueTable = uniqueKeys.build();
        assertThat(uniqueTable.next(0)).isEqualTo(UnchainedJoinTable.NO_ROW);
        uniqueTable.release();
        assertThatThrownBy(() -> uniqueTable.next(0)).isInstanceOf(IllegalStateException.class).hasMessage("table already released");
    }

    @Test
    void testNanKeysEqualNothing()
    {
        // NaN keys share one hash, so one slot holds them all, yet none equals another or itself; grouping them must
        // take one pass over the slot, not one for each row
        int rows = 100_000;
        UnchainedJoinTable.Builder builder = new UnchainedJoinTable.Builder(STRATEGY_COMPILER, List.of(DOUBLE), List.of(0), rows, 0);
        BlockBuilder nan = DOUBLE.createBlockBuilder(null, 1);
        DOUBLE.writeDouble(nan, Double.NaN);
        Block nanBlock = nan.build();
        builder.addPage(new Page(RunLengthEncodedBlock.create(nanBlock, rows)));
        UnchainedJoinTable table = builder.build(true);
        assertThat(table.hasDuplicates()).isFalse();

        Block[] probe = {nanBlock};
        long[] hashes = new long[1];
        table.hashKeys(probe, 0, 1, hashes);
        long[] match = {UnchainedJoinTable.NO_ROW};
        table.probeBatch(probe, new int[] {0}, hashes, null, 0, 1, 0, match, new ProbeScratch());
        assertThat(match[0]).isEqualTo(UnchainedJoinTable.NO_ROW);
        assertThat(table.unmatched(0, new long[rows], rows)).isEqualTo(rows);
        table.release();
    }

    @ParameterizedTest
    @CsvSource({
            "BIGINT_KEY,         NARROW,        false, false",
            "BIGINT_KEY,         WIDE_OVERFLOW, true,  true",
            "BIGINT_VARCHAR_KEY, WIDE_OVERFLOW, true,  false",
            "ROW_KEY,            HLL_PROJECTED, false, true",
            "MAP_KEY,            WIDE_OVERFLOW, true,  true",
    })
    void testConcurrentProbeAndMatchTracking(KeyShape keyShape, PayloadShape payloadShape, boolean partitionedScatter, boolean reloadFromRecords)
    {
        // Hot probe keys over 10x duplicate build keys with 4 concurrent probe threads
        Dataset dataset = generateDataset(
                keyShape,
                payloadShape,
                2_000,
                200,
                3_000,
                0.85,
                0.05,
                0.05,
                250,
                700L + keyShape.ordinal() * 17L + payloadShape.ordinal());
        for (JoinType joinType : JoinType.values()) {
            for (boolean useFilter : new boolean[] {false, true}) {
                verifyAgainstReference(dataset, joinType, useFilter, 3, partitionedScatter, reloadFromRecords, true);
            }
        }
    }

    @ParameterizedTest
    @CsvSource({
            "BIGINT_KEY, WIDE_OVERFLOW, false",
            "BIGINT_KEY, WIDE_OVERFLOW, true",
            "ROW_KEY,    HLL_PROJECTED, false",
            "ROW_KEY,    HLL_PROJECTED, true",
    })
    void testWidePointerPromotionAndMismatchRejection(KeyShape keyShape, PayloadShape payloadShape, boolean partitionedScatter)
    {
        // Large VARCHAR / HLL rows with maxPackedChunks = 3 force Pass 1 promotion from 4B -> 8B pointers
        Dataset dataset = generateDataset(
                keyShape,
                payloadShape,
                900,
                150,
                400,
                0.8,
                0.05,
                0.05,
                40,
                901L + keyShape.ordinal() * 13L + (partitionedScatter ? 1 : 0),
                1_600);

        UnchainedJoinTable.Builder builder = new UnchainedJoinTable.Builder(
                STRATEGY_COMPILER,
                dataset.buildTypes(),
                dataset.buildKeyChannels(),
                dataset.filterChannels(),
                dataset.outputChannels(),
                dataset.totalBuildRows(),
                2,
                0,
                3,
                partitionedScatter ? 0 : UnchainedJoinTable.Builder.DEFAULT_DIRECT_SCATTER_BYTES);

        boolean sawCompact = false;
        boolean sawPromoted = false;
        for (Page page : dataset.buildPages()) {
            long before = builder.retainedSizeInBytes();
            long projected = builder.bytesToAdd(page);
            builder.addPage(page);
            assertThat(builder.retainedSizeInBytes()).isLessThanOrEqualTo(before + projected);
            if (!builder.format().widePointer()) {
                sawCompact = true;
            }
            else {
                sawPromoted = true;
            }
        }
        assertThat(sawCompact).isTrue();
        assertThat(sawPromoted).isTrue();

        long finalizePeak = builder.finalizePeakBytes(true);
        UnchainedJoinTable table = builder.build(true);
        assertThat(table.buildPeakBytes()).isLessThanOrEqualTo(finalizePeak);
        assertThat(table.format().widePointer()).isTrue();
        assertThat(table.variableData().chunkCount()).isGreaterThan(3);

        // Reloading with the matching wide format succeeds; compact format is rejected
        UnchainedJoinTable reloaded = reloadTable(table, true);
        assertTableMatchesReference(dataset, reloaded, JoinType.FULL, true, 5L << 40, false);

        JoinRowFormat compactFormat = table.format().withWidePointer(false);
        assertThat(compactFormat.widePointer()).isFalse();
        assertThatThrownBy(() -> UnchainedJoinTable.fromRecords(
                compactFormat,
                new FixedSizeRecords(compactFormat.recordSize(), 0),
                table.variableData(),
                table.indexCapacity(),
                table.routeBits(),
                false))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageStartingWith("compact pointer format cannot address");

        reloaded.release();
        table.release();
    }

    // runsWide: some staged run, spilled or detached, has wide pointers (else none); tableWide: the reloaded table has
    // wide pointers. The STAGING_MULTI_WIDE rows: each 1,600-byte run outgrows 3 packed chunks, so its builder switches
    // to wide pointers; each 40-byte run fits 5, but not all three. A FINALIZED row builds, so its mode is DETACH.
    @ParameterizedTest
    @CsvSource({
            "BIGINT_KEY,           WIDE_OVERFLOW, STAGING_ONE,        8192, 80,    false, false, false, NONE, false, false, DETACH",
            "VARCHAR_KEY,          NARROW,        STAGING_MULTI,      8192, 80,    false, false, true,  NONE, false, true,  DETACH",
            "BIGINT_VARCHAR_KEY,   WIDE_OVERFLOW, STAGING_MULTI_WIDE, 3,    1600,  true,  true,  false, LZ4,  true,  false, DETACH",
            "BIGINT_VARCHAR_KEY,   WIDE_OVERFLOW, STAGING_MULTI_WIDE, 3,    1600,  true,  true,  false, LZ4,  true,  true,  DETACH",
            "BIGINT_VARCHAR_KEY,   WIDE_OVERFLOW, STAGING_MULTI_WIDE, 3,    1600,  true,  true,  false, NONE, false, false, DETACH_IN_MEMORY",
            "BIGINT_VARCHAR_KEY,   WIDE_OVERFLOW, STAGING_MULTI_WIDE_SLABS, 3, 160, true, true,  false, NONE, false, false, DETACH",
            "ROW_KEY,              HLL_PROJECTED, STAGING_MULTI_WIDE, 5,    40,    false, true,  false, NONE, false, true,  DETACH",
            "ROW_KEY,              HLL_PROJECTED, STAGING_MULTI_WIDE, 5,    40,    false, true,  true,  NONE, false, false, DETACH_IN_MEMORY",
            "DUPLICATE_BIGINT_KEY, WIDE_OVERFLOW, FINALIZED,          8192, 80,    false, false, true,  LZ4,  true,  true,  DETACH",
            "MAP_KEY,              HLL_PROJECTED, FINALIZED,          8192, 80,    false, false, false, NONE, false, false, DETACH",
            "INTEGER_KEY,          WIDE_OVERFLOW, STAGING_MULTI,      8192, 80,    false, false, false, NONE, false, true,  DETACH",
    })
    void testSpillAndReload(
            KeyShape keyShape,
            PayloadShape payloadShape,
            SpillShape spillShape,
            int maxPackedChunks,
            int payloadBytes,
            boolean runsWide,
            boolean tableWide,
            boolean useFilter,
            CompressionCodec codec,
            boolean encryption,
            boolean partitionedScatter,
            StagingMode mode)
    {
        boolean manySlabs = spillShape == SpillShape.STAGING_MULTI_WIDE_SLABS;
        int buildRows = manySlabs ? 51_000 : 900;
        Dataset dataset = generateDataset(keyShape, payloadShape, buildRows, buildRows / 6, 400, 0.8, 0.05, 0.05, manySlabs ? 1_000 : 40, 1_300L + keyShape.ordinal() * 7L + spillShape.ordinal(), payloadBytes);
        long directScatterBytes = partitionedScatter ? 0 : UnchainedJoinTable.Builder.DEFAULT_DIRECT_SCATTER_BYTES;
        int runCount = spillShape == SpillShape.STAGING_ONE || spillShape == SpillShape.FINALIZED ? 1 : 3;
        int pagesPerRun = (dataset.buildPages().size() + runCount - 1) / runCount;
        Supplier<UnchainedJoinTable.Builder> newBuilder = () -> new UnchainedJoinTable.Builder(
                STRATEGY_COMPILER,
                dataset.buildTypes(),
                dataset.buildKeyChannels(),
                dataset.filterChannels(),
                dataset.outputChannels(),
                dataset.totalBuildRows(),
                2,
                UnchainedJoinTable.WIDE_VAR_THRESHOLD,
                maxPackedChunks,
                directScatterBytes);
        // every mode keeps the rows, and their arrival order, of an in-place build of the same pages
        UnchainedJoinTable.Builder inPlace = newBuilder.get();
        dataset.buildPages().forEach(inPlace::addPage);
        List<List<Object>> inPlaceRows = probedRows(dataset, inPlace.build(), useFilter);
        LocalSpillStorage storage = new LocalSpillStorage(newDirectExecutorService(), TESTING_BLOCK_ENCODING_SERDE, new SpillerStats(), List.of(spillPath), 1.0, codec, encryption);
        ScheduledExecutorService executor = newSingleThreadScheduledExecutor(daemonThreadsNamed("test-unchained-join-spill-%s"));
        try {
            DriverContext driver = v2TaskContext(executor, executor, TEST_SESSION).addPipelineContext(0, true, true, false).addDriverContext();
            ExecutionContext context = executionContext(driver, 0, new PlanNodeId("spill"), "spill", syncControl());
            for (JoinType joinType : List.of(JoinType.INNER, JoinType.FULL)) {
                boolean trackMatches = joinType.buildOuter;
                UnchainedJoinTable.Builder builder = newBuilder.get();
                SpillRunHandle run;
                UnchainedJoinTable spilledTable = null;
                List<JoinSlabRunCodec.Header> written = new ArrayList<>();
                List<UnchainedJoinTable.StagedRows> detached = new ArrayList<>();
                try (SlabRunWriter writer = SlabRunWriter.create(storage, 256 * 1024, context)) {
                    for (int first = 0; first < dataset.buildPages().size(); first += pagesPerRun) {
                        dataset.buildPages().subList(first, min(first + pagesPerRun, dataset.buildPages().size())).forEach(builder::addPage);
                        if (spillShape == SpillShape.FINALIZED) {
                            spilledTable = builder.build(trackMatches);
                            JoinSlabRunCodec.writeFinalized(writer, spilledTable);
                        }
                        else {
                            // a detach moves the rows and their bytes, leaving the builder empty in the same layout
                            long retained = builder.retainedSizeInBytes();
                            int layout = JoinSlabRunCodec.fingerprint(builder.format().withWidePointer(false));
                            UnchainedJoinTable.StagedRows rows = builder.detach();
                            assertThat(rows.retainedSizeInBytes() + builder.retainedSizeInBytes()).isEqualTo(retained);
                            assertThat(builder.rowCount()).isZero();
                            assertThat(JoinSlabRunCodec.fingerprint(builder.format())).isEqualTo(layout);
                            if (mode == StagingMode.DETACH) {
                                written.add(JoinSlabRunCodec.writeStaging(writer, rows));
                            }
                            detached.add(rows);
                        }
                    }
                    run = writer.seal();
                }
                // a detach leaves the builder its page hash scratch, and written rows go once their run is sealed
                builder.clear();
                if (mode == StagingMode.DETACH) {
                    detached.forEach(UnchainedJoinTable.StagedRows::release);
                    detached.clear();
                }
                JoinRowFormat format = builder.format();
                if (spilledTable != null) {
                    format = spilledTable.format();
                    spilledTable.release();
                }
                assertThat(builder.retainedSizeInBytes()).isZero();

                UnchainedJoinTable table;
                try (SlabRunReader reader = SlabRunReader.open(storage, run, 256 * 1024, context)) {
                    List<JoinSlabRunCodec.Header> headers = new ArrayList<>();
                    List<UnchainedJoinTable.StagedRows> staged = new ArrayList<>(detached);
                    if (spillShape == SpillShape.FINALIZED) {
                        JoinSlabRunCodec.Header header = JoinSlabRunCodec.readHeader(reader);
                        long additionalBytes = UnchainedJoinTable.fromRecordsAdditionalBytes(header, trackMatches, false);
                        headers.add(header);
                        assertThat(header.widePointer()).isEqualTo(runsWide);
                        table = JoinSlabRunCodec.readFinalized(reader, header, format, 2, trackMatches);
                        assertThat(table.retainedSizeInBytes() - header.allocatedBytes()).isLessThanOrEqualTo(additionalBytes);
                    }
                    else {
                        for (JoinSlabRunCodec.Header header = JoinSlabRunCodec.readHeader(reader); header != null; header = JoinSlabRunCodec.readHeader(reader)) {
                            UnchainedJoinTable.StagedRows reloaded = JoinSlabRunCodec.readStaging(reader, header, format);
                            // the header total is exactly what the reload retains
                            assertThat(reloaded.retainedSizeInBytes()).isEqualTo(header.allocatedBytes());
                            headers.add(header);
                            staged.add(reloaded);
                        }
                        // a write returns the header it wrote
                        assertThat(headers).isEqualTo(written);
                        if (manySlabs) {
                            assertThat(headers).allMatch(header -> header.slabCount() >= 3);
                        }
                        assertThat(staged).hasSize(runCount);
                        // every run has chunks, so each later run's pointers are rebased
                        assertThat(staged).allMatch(rows -> rows.segments().getFirst().variableData().chunkCount() > 0);
                        assertThat(staged.stream().flatMap(rows -> rows.segments().stream()).anyMatch(segment -> segment.format().widePointer())).isEqualTo(runsWide);
                        table = UnchainedJoinTable.Builder.build(staged, format, 2, maxPackedChunks, trackMatches, directScatterBytes);
                        if (mode != StagingMode.DETACH_IN_MEMORY) {
                            assertThat(table.buildPeakBytes()).isLessThanOrEqualTo(UnchainedJoinTable.Builder.finalizePeakBytes(headers, format, maxPackedChunks, trackMatches, directScatterBytes));
                        }
                    }
                    assertThat(reader.readSlab()).isNull();
                }
                assertThat(table.format().widePointer()).isEqualTo(tableWide);
                assertThat(probedRows(dataset, table, useFilter)).isEqualTo(inPlaceRows);
                assertTableMatchesReference(dataset, table, joinType, useFilter, 3L << 40, false);
                table.release();

                // a reload with other output columns, or with the filter column's BIGINT read as DOUBLE (same record
                // size), is rejected before any slab is read; rows built in memory wrote no run
                List<Type> otherTypes = new ArrayList<>(dataset.buildTypes());
                otherTypes.set(dataset.filterBuildChannel(), DOUBLE);
                List<JoinRowFormat> otherFormats = List.of(
                        new JoinRowFormat(STRATEGY_COMPILER, dataset.buildTypes(), dataset.buildKeyChannels(), dataset.filterChannels(), List.of(0), false, false),
                        new JoinRowFormat(STRATEGY_COMPILER, otherTypes, dataset.buildKeyChannels(), dataset.filterChannels(), dataset.outputChannels(), format.overflow(), false));
                assertThat(otherFormats.getLast().withWidePointer(format.widePointer()).recordSize()).isEqualTo(format.recordSize());
                for (JoinRowFormat otherFormat : mode == StagingMode.DETACH_IN_MEMORY ? List.<JoinRowFormat>of() : otherFormats) {
                    try (SlabRunReader reader = SlabRunReader.open(storage, run, 256 * 1024, context)) {
                        JoinSlabRunCodec.Header header = JoinSlabRunCodec.readHeader(reader);
                        assertThatThrownBy(() -> {
                            if (header.kind() == JoinSlabRunCodec.Kind.FINALIZED) {
                                JoinSlabRunCodec.readFinalized(reader, header, otherFormat, 2, false);
                            }
                            else {
                                JoinSlabRunCodec.readStaging(reader, header, otherFormat);
                            }
                        })
                                .isInstanceOf(IllegalArgumentException.class)
                                .hasMessageStartingWith("Join segment was written with a different row format");
                    }
                }

                // a run reloads only as the kind it was written as, and a finalized one only with the route bits that ordered it
                if (mode != StagingMode.DETACH_IN_MEMORY) {
                    JoinRowFormat runFormat = format;
                    try (SlabRunReader reader = SlabRunReader.open(storage, run, 256 * 1024, context)) {
                        JoinSlabRunCodec.Header header = JoinSlabRunCodec.readHeader(reader);
                        if (header.kind() == JoinSlabRunCodec.Kind.FINALIZED) {
                            assertThatThrownBy(() -> JoinSlabRunCodec.readStaging(reader, header, runFormat))
                                    .isInstanceOf(IllegalArgumentException.class)
                                    .hasMessage("Not a staging segment: FINALIZED");
                            assertThatThrownBy(() -> JoinSlabRunCodec.readFinalized(reader, header, runFormat, 0, false))
                                    .isInstanceOf(IllegalStateException.class)
                                    .hasMessage("records are not in slot order");
                        }
                        else {
                            assertThatThrownBy(() -> JoinSlabRunCodec.readFinalized(reader, header, runFormat, 2, false))
                                    .isInstanceOf(IllegalArgumentException.class)
                                    .hasMessage("Not a finalized segment: STAGING");
                        }
                    }
                }
                storage.deleteRun(run);
            }
        }
        finally {
            executor.shutdownNow();
        }
    }

    @ParameterizedTest
    @CsvSource({"false", "true"})
    void testSpilledRunsKeepArrivalOrder(boolean partitionedScatter)
    {
        // each key's duplicates span three spilled runs; one Pass 2 over the reloaded runs keeps their arrival order
        int duplicatesPerKey = 900;
        int runs = 3;
        long[] keys = {11, 12, 13};
        UnchainedJoinTable.Builder builder = new UnchainedJoinTable.Builder(
                STRATEGY_COMPILER,
                List.of(BIGINT, BIGINT),
                List.of(0),
                List.of(),
                List.of(1),
                duplicatesPerKey * keys.length,
                2,
                UnchainedJoinTable.NEVER_OVERFLOW,
                MAX_PACKED_CHUNKS,
                partitionedScatter ? 0 : UnchainedJoinTable.Builder.DEFAULT_DIRECT_SCATTER_BYTES);
        LocalSpillStorage storage = new LocalSpillStorage(newDirectExecutorService(), TESTING_BLOCK_ENCODING_SERDE, new SpillerStats(), List.of(spillPath), 1.0, CompressionCodec.NONE, false);
        ScheduledExecutorService executor = newSingleThreadScheduledExecutor(daemonThreadsNamed("test-unchained-join-spill-%s"));
        try {
            DriverContext driver = v2TaskContext(executor, executor, TEST_SESSION).addPipelineContext(0, true, true, false).addDriverContext();
            ExecutionContext context = executionContext(driver, 0, new PlanNodeId("spill"), "spill", syncControl());
            SpillRunHandle run;
            // a run's slabs are written in place, so the detached rows go once it is sealed
            List<UnchainedJoinTable.StagedRows> written = new ArrayList<>();
            try (SlabRunWriter writer = SlabRunWriter.create(storage, 256 * 1024, context)) {
                int perRun = duplicatesPerKey / runs;
                for (int baseSeq = 0; baseSeq < duplicatesPerKey; baseSeq += perRun) {
                    BlockBuilder keyBuilder = BIGINT.createBlockBuilder(null, perRun * keys.length);
                    BlockBuilder seqBuilder = BIGINT.createBlockBuilder(null, perRun * keys.length);
                    for (int seq = baseSeq; seq < baseSeq + perRun; seq++) {
                        for (long key : keys) {
                            BIGINT.writeLong(keyBuilder, key);
                            BIGINT.writeLong(seqBuilder, seq);
                        }
                    }
                    builder.addPage(new Page(perRun * keys.length, keyBuilder.build(), seqBuilder.build()));
                    UnchainedJoinTable.StagedRows rows = builder.detach();
                    JoinSlabRunCodec.writeStaging(writer, rows);
                    written.add(rows);
                    builder.clear();
                }
                run = writer.seal();
            }
            written.forEach(UnchainedJoinTable.StagedRows::release);
            List<UnchainedJoinTable.StagedRows> segments = new ArrayList<>();
            try (SlabRunReader reader = SlabRunReader.open(storage, run, 256 * 1024, context)) {
                for (JoinSlabRunCodec.Header header = JoinSlabRunCodec.readHeader(reader); header != null; header = JoinSlabRunCodec.readHeader(reader)) {
                    segments.add(JoinSlabRunCodec.readStaging(reader, header, builder.format()));
                }
            }
            assertThat(segments).hasSize(runs);
            UnchainedJoinTable table = UnchainedJoinTable.Builder.build(
                    segments,
                    builder.format(),
                    2,
                    MAX_PACKED_CHUNKS,
                    false,
                    partitionedScatter ? 0 : UnchainedJoinTable.Builder.DEFAULT_DIRECT_SCATTER_BYTES);
            assertKeyChainsInArrivalOrder(table, keys, duplicatesPerKey);
            table.release();
            storage.deleteRun(run);
        }
        finally {
            executor.shutdownNow();
        }
    }

    @ParameterizedTest
    @CsvSource({
            "false, false",
            "true,  false",
            "true,  true",
    })
    void testEmptyBuilderReservesOnePageOfValues(boolean useScratch, boolean suppliedHashes)
    {
        // an empty builder, fresh or emptied by a spill, has nothing left to spill, so its first page must cost about one
        // page: 1,024 rows of 86-byte VARCHAR values, written as 91-byte overflow entries, not a run of doubling chunks
        int rows = 1024;
        BlockBuilder keyBuilder = BIGINT.createBlockBuilder(null, rows);
        BlockBuilder valueBuilder = VARCHAR.createBlockBuilder(null, rows);
        for (int row = 0; row < rows; row++) {
            BIGINT.writeLong(keyBuilder, row);
            VARCHAR.writeSlice(valueBuilder, Slices.utf8Slice("%086d".formatted(row)));
        }
        Page page = new Page(keyBuilder.build(), valueBuilder.build());
        StagingScratch scratch = useScratch ? new StagingScratch() : null;
        UnchainedJoinTable.Builder builder = new UnchainedJoinTable.Builder(STRATEGY_COMPILER, List.of(BIGINT, VARCHAR), List.of(0), rows, 0);
        long[] hashes = suppliedHashes ? new long[rows] : null;
        if (hashes != null) {
            builder.format().hashKeys(new Block[] {page.getBlock(0)}, 0, rows, hashes);
        }
        LocalSpillStorage storage = new LocalSpillStorage(newDirectExecutorService(), TESTING_BLOCK_ENCODING_SERDE, new SpillerStats(), List.of(spillPath), 1.0, CompressionCodec.NONE, false);
        ScheduledExecutorService executor = newSingleThreadScheduledExecutor(daemonThreadsNamed("test-unchained-join-spill-%s"));
        try {
            DriverContext driver = v2TaskContext(executor, executor, TEST_SESSION).addPipelineContext(0, true, true, false).addDriverContext();
            ExecutionContext context = executionContext(driver, 0, new PlanNodeId("spill"), "spill", syncControl());
            for (int run = 0; run < 2; run++) {
                long before = builder.retainedSizeInBytes();
                long projected = suppliedHashes
                        ? builder.bytesToAdd(page, scratch, true)
                        : (useScratch ? builder.bytesToAdd(page, scratch) : builder.bytesToAdd(page));
                // 1,024 records of 14 B and their slab array, one 93,184 B chunk and its array, the empty chunk array the
                // join measure leaves out, and page hashes when not supplied
                assertThat(projected).isEqualTo(suppliedHashes ? 14_376 + 93_256 + 16 : 14_376 + 93_256 + 16 + 8_208);
                if (suppliedHashes) {
                    builder.addPage(page, hashes, 0, scratch);
                }
                else if (useScratch) {
                    builder.addPage(page, scratch);
                }
                else {
                    builder.addPage(page);
                }
                assertThat(builder.retainedSizeInBytes()).isLessThanOrEqualTo(before + projected);
                UnchainedJoinTable.StagedRows staged = builder.detach();
                try (SlabRunWriter writer = SlabRunWriter.create(storage, 256 * 1024, context)) {
                    JoinSlabRunCodec.writeStaging(writer, staged);
                    storage.deleteRun(writer.seal());
                }
                staged.release();
                builder.clear();
            }
        }
        finally {
            executor.shutdownNow();
        }
        if (scratch != null) {
            scratch.reset();
            assertThat(scratch.retainedSizeInBytes()).isZero();
        }
    }

    @Test
    void testNonHumongousDirectoryAndValidation()
    {
        assertThat(sizeOfLongArray((1 << UnchainedJoinTable.DIRECTORY_CHUNK_SHIFT) + 1)).isLessThan(G1_HUMONGOUS_LIMIT);

        Dataset dataset = generateDataset(KeyShape.BIGINT_VARCHAR_KEY, PayloadShape.WIDE_OVERFLOW, 400, 80, 100, 0.8, 0.05, 0.05, 80, 555L);
        UnchainedJoinTable.Builder builder = new UnchainedJoinTable.Builder(
                STRATEGY_COMPILER,
                dataset.buildTypes(),
                dataset.buildKeyChannels(),
                dataset.filterChannels(),
                dataset.outputChannels(),
                400,
                0,
                0);
        dataset.buildPages().forEach(builder::addPage);
        UnchainedJoinTable table = builder.build(true);

        // Rejects non-power-of-two indexCapacity
        assertThatThrownBy(() -> UnchainedJoinTable.fromRecords(
                table.format(),
                table.records(),
                table.variableData(),
                3,
                0,
                false))
                .isInstanceOf(IllegalArgumentException.class);

        table.release();

        // Detached rows build only with the route bits their buckets were counted for, and once each
        UnchainedJoinTable.Builder routed = new UnchainedJoinTable.Builder(STRATEGY_COMPILER, List.of(BIGINT), List.of(0), 3, 2);
        routed.addPage(new Page(bigintBlock(1, 2, 3)));
        UnchainedJoinTable.StagedRows staged = routed.detach();
        assertThatThrownBy(() -> UnchainedJoinTable.Builder.build(List.of(staged), routed.format(), 0, MAX_PACKED_CHUNKS, false))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("staged rows were partitioned with other route bits than 0");
        assertThatThrownBy(() -> UnchainedJoinTable.Builder.build(List.of(staged, staged), routed.format(), 2, MAX_PACKED_CHUNKS, false))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("the same staged rows are listed twice");
        staged.release();
    }

    @ParameterizedTest
    @CsvSource({
            // every column in the record; the output in the record and in overflow entries; the output only in overflow
            // entries, which a pointer captured by the probe reaches without the record
            "2147483647, true,  false",
            "0,          true,  false",
            "0,          false, true",
    })
    void testCrossPartitionGather(int overflowThreshold, boolean outputKey, boolean gathersFromPointer)
    {
        // columns: key, filter, two payloads with NULLs; two partitions chosen by the top hash bit
        int partitionShift = 40;
        List<Type> buildTypes = List.of(BIGINT, BIGINT, VARCHAR, INTEGER);
        List<Integer> outputChannels = outputKey ? List.of(2, 0, 3) : List.of(2, 3);
        UnchainedJoinTable.Builder[] builders = new UnchainedJoinTable.Builder[2];
        for (int partition = 0; partition < 2; partition++) {
            builders[partition] = new UnchainedJoinTable.Builder(STRATEGY_COMPILER, buildTypes, List.of(0), List.of(1), outputChannels, 300, 1, overflowThreshold);
        }
        for (long key = 0; key < 600; key++) {
            BlockBuilder payload = VARCHAR.createBlockBuilder(null, 1);
            BlockBuilder number = INTEGER.createBlockBuilder(null, 1);
            if (key % 7 == 0) {
                payload.appendNull();
                number.appendNull();
            }
            else {
                VARCHAR.writeSlice(payload, Slices.utf8Slice("payload-" + key));
                INTEGER.writeInt(number, (int) -key);
            }
            builders[(int) (murmurHash3(key) >>> 63)].addPage(new Page(bigintBlock(key), bigintBlock(key * 3), payload.build(), number.build()));
        }
        UnchainedJoinTable[] tables = {builders[0].build(), builders[1].build()};
        JoinRowFormat format = tables[0].format();
        assertThat(format.sameRecordLayout(tables[1].format())).isTrue();
        assertThat(format.canGatherFromCapturedPointer()).isEqualTo(gathersFromPointer);

        // the two partitions alternate at random with probe rows that match nothing, over more than one tile
        long[] keys = IntStream.range(0, 400).mapToLong(position -> position * 2L).toArray();
        long[] hashes = Arrays.stream(keys).map(HashCommon::murmurHash3).toArray();
        long[] rows = new long[keys.length];
        Arrays.fill(rows, UnchainedJoinTable.NO_ROW);
        int[] pointers = new int[keys.length];
        Arrays.fill(pointers, UnchainedJoinTable.NO_POINTER);
        for (int position = 0; position < keys.length; position++) {
            int partition = (int) (hashes[position] >>> 63);
            tables[partition].probeBatch(null, IntStream.range(0, keys.length).toArray(), hashes, keys, position, 1, (long) partition << partitionShift, rows, pointers, new ProbeScratch());
        }
        assertThat(rows).contains(UnchainedJoinTable.NO_ROW);

        BlockBuilder[] expected = createBuilders(buildTypes, outputChannels);
        for (long row : rows) {
            if (row == UnchainedJoinTable.NO_ROW) {
                Arrays.stream(expected).forEach(BlockBuilder::appendNull);
            }
            else {
                tables[(int) (row >>> partitionShift)].appendOutput(row, expected);
            }
        }
        GatherScratch scratch = new GatherScratch();
        for (int[] captured : new int[][] {null, pointers}) {
            BlockBuilder[] output = createBuilders(buildTypes, outputChannels);
            format.appendOutput(tables, partitionShift, rows, captured, 0, rows.length, output, scratch);
            for (int i = 0; i < output.length; i++) {
                assertBlockEquals(buildTypes.get(outputChannels.get(i)), output[i].build(), expected[i].build());
            }
        }

        long[] matched = Arrays.stream(rows).filter(row -> row != UnchainedJoinTable.NO_ROW).toArray();
        BlockBuilder[] expectedFilter = createBuilders(buildTypes, List.of(1));
        for (long row : matched) {
            tables[(int) (row >>> partitionShift)].appendFilter(row, expectedFilter);
        }
        BlockBuilder[] filter = createBuilders(buildTypes, List.of(1));
        format.appendFilter(tables, partitionShift, matched, 0, matched.length, filter, scratch);
        assertBlockEquals(BIGINT, filter[0].build(), expectedFilter[0].build());
    }

    @Test
    void testMultiChunkDirectory()
    {
        // 52,000 non-null BIGINT rows -> directoryBits = 16 -> indexCapacity = 65,536 (2 chunks of 32,768 slots)
        int boundarySlot = 1 << UnchainedJoinTable.DIRECTORY_CHUNK_SHIFT;
        long boundaryKey = findBigintKeyForSlot(boundarySlot, 16, 0, 1_000_000L);

        Dataset base = generateDataset(KeyShape.BIGINT_KEY, PayloadShape.NARROW, 52_000, 20_000, 1_500, 0.8, 0.01, 0.05, 1_024, 1234L);
        List<Page> buildPages = new ArrayList<>(base.buildPages());
        buildPages.add(new Page(1, bigintBlock(boundaryKey), bigintBlock(7L), bigintBlock(999_999L)));
        List<Page> probePages = new ArrayList<>(base.probePages());
        probePages.add(new Page(1, bigintBlock(boundaryKey), bigintBlock(50L)));
        Dataset dataset = new Dataset(
                base.buildTypes(),
                base.buildKeyChannels(),
                base.filterChannels(),
                base.outputChannels(),
                base.filterBuildChannel(),
                base.probeTypes(),
                base.probeKeyChannels(),
                base.probeValueChannel(),
                buildPages,
                probePages,
                base.totalBuildRows() + 1,
                base.nonNullBuildRows() + 1);

        UnchainedJoinTable.Builder builder = new UnchainedJoinTable.Builder(
                STRATEGY_COMPILER,
                dataset.buildTypes(),
                dataset.buildKeyChannels(),
                dataset.filterChannels(),
                dataset.outputChannels(),
                dataset.totalBuildRows(),
                0,
                UnchainedJoinTable.WIDE_VAR_THRESHOLD);
        dataset.buildPages().forEach(builder::addPage);
        UnchainedJoinTable built = builder.build(false);
        assertThat(built.indexCapacity()).isEqualTo(1 << (UnchainedJoinTable.DIRECTORY_CHUNK_SHIFT + 1));
        assertTableMatchesReference(dataset, built, JoinType.INNER, false, 1L << 40, false);

        UnchainedJoinTable reloaded = reloadTable(built, false);
        built.release();
        assertThat(reloaded.indexCapacity()).isEqualTo(1 << (UnchainedJoinTable.DIRECTORY_CHUNK_SHIFT + 1));
        assertTableMatchesReference(dataset, reloaded, JoinType.INNER, false, 2L << 40, false);

        reloaded.release();
    }

    @ParameterizedTest
    @CsvSource({
            "false, false",
            "false, true",
            "true,  false",
            "true,  true",
    })
    void testDuplicateArrivalOrderAcrossSlabsAndPartitions(boolean partitionedScatter, boolean reloadFromRecords)
    {
        // 40,000 rows -> directoryBits = 15 (32,768 slots); 41 B/row -> > 3 slabs (512 KiB each)
        int duplicatesPerKey = 8_000;
        int routeBits = 2;
        int directoryBits = 15;
        int slotPartition0 = 17;
        int slotPartition128 = (1 << 14) + 17;
        long keyA = findBigintKeyForSlot(slotPartition0, directoryBits, routeBits, 1L);
        long keyB = findBigintKeyForSlot(slotPartition0, directoryBits, routeBits, keyA + 1);
        long keyC = findBigintKeyForSlot(slotPartition0, directoryBits, routeBits, keyB + 1);
        long keyD = findBigintKeyForSlot(slotPartition128, directoryBits, routeBits, 1L);
        long keyE = findBigintKeyForSlot(slotPartition128, directoryBits, routeBits, keyD + 1);
        long[] keys = {keyA, keyB, keyC, keyD, keyE};

        List<Type> buildTypes = List.of(BIGINT, BIGINT, BIGINT, BIGINT, BIGINT);
        UnchainedJoinTable.Builder builder = new UnchainedJoinTable.Builder(
                STRATEGY_COMPILER,
                buildTypes,
                List.of(0),
                List.of(2, 3, 4),
                List.of(1),
                duplicatesPerKey * keys.length,
                routeBits,
                UnchainedJoinTable.NEVER_OVERFLOW,
                MAX_PACKED_CHUNKS,
                partitionedScatter ? 0 : UnchainedJoinTable.Builder.DEFAULT_DIRECT_SCATTER_BYTES);

        int pageGroups = 200;
        for (int baseSeq = 0; baseSeq < duplicatesPerKey; baseSeq += pageGroups) {
            int count = min(pageGroups, duplicatesPerKey - baseSeq);
            int rows = count * keys.length;
            BlockBuilder keyBuilder = BIGINT.createBlockBuilder(null, rows);
            BlockBuilder seqBuilder = BIGINT.createBlockBuilder(null, rows);
            for (int i = 0; i < count; i++) {
                long seq = baseSeq + i;
                for (long key : keys) {
                    BIGINT.writeLong(keyBuilder, key);
                    BIGINT.writeLong(seqBuilder, seq);
                }
            }
            Block seqBlock = seqBuilder.build();
            builder.addPage(new Page(rows, keyBuilder.build(), seqBlock, seqBlock, seqBlock, seqBlock));
        }

        UnchainedJoinTable built = builder.build(false);
        assertThat(built.records().slabCount()).isGreaterThanOrEqualTo(3);

        UnchainedJoinTable table = built;
        if (reloadFromRecords) {
            table = reloadTable(built, false);
            built.release();
        }

        assertKeyChainsInArrivalOrder(table, keys, duplicatesPerKey);

        table.release();
    }

    @Test
    @Timeout(15)
    void testInterleavedCollidingHotKeysOrderAndBound()
    {
        // Two colliding hot keys interleaved 100,000x each in one directory slot across multiple slabs:
        // verifies exact arrival order and O(k log k) bound (O(k^2) per-row rotate blows the 15s timeout).
        int duplicatesPerKey = 100_000;
        int totalRows = duplicatesPerKey * 2;
        int directoryBits = 63 - Long.numberOfLeadingZeros(totalRows * 4L / 3);
        long keyA = findBigintKeyForSlot(42, directoryBits, 0, 1L);
        long keyB = findBigintKeyForSlot(42, directoryBits, 0, keyA + 1);
        long[] keys = {keyA, keyB};

        UnchainedJoinTable.Builder builder = new UnchainedJoinTable.Builder(
                STRATEGY_COMPILER,
                List.of(BIGINT, BIGINT),
                List.of(0),
                List.of(),
                List.of(1),
                totalRows,
                0,
                UnchainedJoinTable.NEVER_OVERFLOW);

        int batchPairs = 2_000;
        for (int baseSeq = 0; baseSeq < duplicatesPerKey; baseSeq += batchPairs) {
            int count = min(batchPairs, duplicatesPerKey - baseSeq);
            BlockBuilder keyBuilder = BIGINT.createBlockBuilder(null, count * 2);
            BlockBuilder seqBuilder = BIGINT.createBlockBuilder(null, count * 2);
            for (int i = 0; i < count; i++) {
                long seq = baseSeq + i;
                BIGINT.writeLong(keyBuilder, keyA);
                BIGINT.writeLong(seqBuilder, seq);
                BIGINT.writeLong(keyBuilder, keyB);
                BIGINT.writeLong(seqBuilder, seq);
            }
            builder.addPage(new Page(count * 2, keyBuilder.build(), seqBuilder.build()));
        }

        UnchainedJoinTable table = builder.build(false);
        assertThat(table.records().slabCount()).isGreaterThan(1);
        assertKeyChainsInArrivalOrder(table, keys, duplicatesPerKey);

        table.release();
    }

    @ParameterizedTest
    @CsvSource({
            "false, false, false, false",
            "true,  false, true,  true",
            "false, true,  false, false",
            "true,  true,  true,  true",
    })
    void testMajorityKeyCompactionAndOverflowArrivalOrder(
            boolean overflowScratch,
            boolean varcharKey,
            boolean trackMatches,
            boolean reloadFromRecords)
    {
        // Majority hot key sharing one directory slot with colliding keys interleaved at start,
        // middle, and end. When overflowScratch is true, colliding rows exceed the 16 KiB scratch
        // budget so compactMajorityKey must flush back and finish via stablePartition + rotateRange
        // without clobbering the candidate copy or breaking arrival order within any key.
        int hotRows = overflowScratch ? 2_200 : 120;
        int collidingKeys = 4;
        int collidingDuplicates = overflowScratch ? 350 : 3;
        int totalRows = hotRows + collidingKeys * collidingDuplicates;
        int directoryBits = 63 - Long.numberOfLeadingZeros(totalRows * 4L / 3);
        int targetSlot = 7;

        Type keyType = varcharKey ? VARCHAR : BIGINT;
        UnchainedJoinTable.Builder builder = new UnchainedJoinTable.Builder(
                STRATEGY_COMPILER,
                List.of(keyType, BIGINT),
                List.of(0),
                List.of(),
                List.of(1),
                totalRows,
                0,
                UnchainedJoinTable.NEVER_OVERFLOW);

        List<Object> distinctKeys = new ArrayList<>(1 + collidingKeys);
        if (varcharKey) {
            JoinRowFormat format = builder.format();
            int candidateId = 0;
            while (distinctKeys.size() < 1 + collidingKeys) {
                String value = "long-colliding-varchar-key-" + candidateId++;
                Block single = varcharBlock(List.of(value));
                long hash = format.hash(new Block[] {single}, 0);
                if ((int) (hash >>> (64 - directoryBits)) == targetSlot) {
                    distinctKeys.add(value);
                }
            }
        }
        else {
            long nextKey = 1L;
            while (distinctKeys.size() < 1 + collidingKeys) {
                long found = findBigintKeyForSlot(targetSlot, directoryBits, 0, nextKey);
                distinctKeys.add(found);
                nextKey = found + 1;
            }
        }

        // Interleave colliding keys at the very start, throughout the hot span (both before and
        // after scratch overflow), and at the very end, recording each key's expected sequence.
        List<Object> rowKeys = new ArrayList<>(totalRows);
        long[] rowSeqs = new long[totalRows];
        int[] nextSeq = new int[1 + collidingKeys];
        for (int c = 1; c <= collidingKeys; c++) {
            rowKeys.add(distinctKeys.get(c));
            rowSeqs[rowKeys.size() - 1] = nextSeq[c]++;
        }
        int remainingHot = hotRows;
        int remainingCollidingPerKey = collidingDuplicates - 2;
        int burst = overflowScratch ? 2 : 15;
        while (remainingHot > 0 || remainingCollidingPerKey > 0) {
            int emitHot = min(burst, remainingHot);
            for (int i = 0; i < emitHot; i++) {
                rowKeys.add(distinctKeys.getFirst());
                rowSeqs[rowKeys.size() - 1] = nextSeq[0]++;
                remainingHot--;
            }
            if (remainingCollidingPerKey > 0) {
                for (int c = 1; c <= collidingKeys; c++) {
                    rowKeys.add(distinctKeys.get(c));
                    rowSeqs[rowKeys.size() - 1] = nextSeq[c]++;
                }
                remainingCollidingPerKey--;
            }
        }
        for (int c = 1; c <= collidingKeys; c++) {
            rowKeys.add(distinctKeys.get(c));
            rowSeqs[rowKeys.size() - 1] = nextSeq[c]++;
        }
        assertThat(rowKeys).hasSize(totalRows);

        Block keyBlock = varcharKey
                ? varcharBlock(rowKeys.stream().map(String.class::cast).toList())
                : bigintBlock(rowKeys.stream().mapToLong(Long.class::cast).toArray());
        builder.addPage(new Page(totalRows, keyBlock, bigintBlock(rowSeqs)));

        long finalizePeak = builder.finalizePeakBytes(trackMatches);
        UnchainedJoinTable built = builder.build(trackMatches);
        assertThat(built.buildPeakBytes()).isLessThanOrEqualTo(finalizePeak);

        UnchainedJoinTable table = built;
        if (reloadFromRecords) {
            table = reloadTable(built, trackMatches);
            built.release();
        }

        // Probe every colliding key and verify exact count and arrival order
        Block probeKeys = varcharKey
                ? varcharBlock(distinctKeys.stream().map(String.class::cast).toList())
                : bigintBlock(distinctKeys.stream().mapToLong(Long.class::cast).toArray());
        long[] bigintProbe = varcharKey ? null : distinctKeys.stream().mapToLong(Long.class::cast).toArray();
        int[] positions = IntStream.range(0, distinctKeys.size()).toArray();
        long[] hashes = new long[distinctKeys.size()];
        table.hashKeys(new Block[] {probeKeys}, 0, distinctKeys.size(), hashes);
        long[] firstMatches = new long[distinctKeys.size()];
        Arrays.fill(firstMatches, UnchainedJoinTable.NO_ROW);
        table.probeBatch(new Block[] {probeKeys}, positions, hashes, bigintProbe, 0, distinctKeys.size(), 5L << 40, firstMatches, new ProbeScratch());

        for (int k = 0; k < distinctKeys.size(); k++) {
            int expectedCount = nextSeq[k];
            long[] chain = new long[expectedCount];
            long row = firstMatches[k];
            assertThat(row).isNotEqualTo(UnchainedJoinTable.NO_ROW);
            int count = 0;
            while (row != UnchainedJoinTable.NO_ROW) {
                assertThat(count).isLessThan(expectedCount);
                chain[count++] = row;
                row = table.next(row);
            }
            assertThat(count).isEqualTo(expectedCount);
            BlockBuilder seqOut = BIGINT.createBlockBuilder(null, expectedCount);
            table.appendOutput(chain, 0, count, new BlockBuilder[] {seqOut}, new GatherScratch());
            Block actualSeq = seqOut.build();
            for (int expected = 0; expected < expectedCount; expected++) {
                assertThat(BIGINT.getLong(actualSeq, expected))
                        .as("key %s duplicate %s", k, expected)
                        .isEqualTo(expected);
            }
        }

        table.release();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testDominantBucketBypassesPartitionedScatter(boolean trackMatches)
    {
        // Total non-null records exceed directScatterBytes (4 KiB), while non-dominant rows fit
        // under it: Finalizer takes the skew-bypass buildDirect path both in memory and on staging
        // reload, staying within both finalizePeakBytes(trackMatches) and finalizePeakBytes(headers).
        long directScatterBytes = 4 * 1024;
        int hotRows = 500;
        int uniqueRows = 120;
        int totalRows = hotRows + uniqueRows;
        long[] keys = new long[totalRows];
        long[] seqs = new long[totalRows];
        int index = 0;
        for (int i = 0; i < hotRows; i++) {
            keys[index] = 777L;
            seqs[index] = i;
            index++;
        }
        for (int i = 0; i < uniqueRows; i++) {
            keys[index] = 10_000L + i;
            seqs[index] = i;
            index++;
        }
        Page page = new Page(totalRows, bigintBlock(keys), bigintBlock(seqs));

        UnchainedJoinTable.Builder builder = new UnchainedJoinTable.Builder(
                STRATEGY_COMPILER,
                List.of(BIGINT, BIGINT),
                List.of(0),
                List.of(),
                List.of(1),
                totalRows,
                0,
                UnchainedJoinTable.NEVER_OVERFLOW,
                MAX_PACKED_CHUNKS,
                directScatterBytes);
        builder.addPage(page);
        assertThat((long) totalRows * builder.format().recordSize()).isGreaterThan(directScatterBytes);
        assertThat((long) uniqueRows * builder.format().recordSize()).isLessThanOrEqualTo(directScatterBytes);

        long inMemoryPeak = builder.finalizePeakBytes(trackMatches);
        UnchainedJoinTable inMemory = builder.build(trackMatches);
        // Pin exact direct-scatter peak: buildPartitioned would hold intermediate + target + continuations (> inMemoryPeak)
        assertThat(inMemory.buildPeakBytes()).isEqualTo(inMemoryPeak);
        assertKeyChainsInArrivalOrder(inMemory, new long[] {777L}, hotRows);
        inMemory.release();

        LocalSpillStorage storage = new LocalSpillStorage(newDirectExecutorService(), TESTING_BLOCK_ENCODING_SERDE, new SpillerStats(), List.of(spillPath), 1.0, CompressionCodec.NONE, false);
        ScheduledExecutorService executor = newSingleThreadScheduledExecutor(daemonThreadsNamed("test-dominant-bucket-%s"));
        try {
            DriverContext driver = v2TaskContext(executor, executor, TEST_SESSION).addPipelineContext(0, true, true, false).addDriverContext();
            ExecutionContext context = executionContext(driver, 0, new PlanNodeId("spill"), "spill", syncControl());
            UnchainedJoinTable.Builder spillBuilder = new UnchainedJoinTable.Builder(
                    STRATEGY_COMPILER,
                    List.of(BIGINT, BIGINT),
                    List.of(0),
                    List.of(),
                    List.of(1),
                    totalRows,
                    0,
                    UnchainedJoinTable.NEVER_OVERFLOW,
                    MAX_PACKED_CHUNKS,
                    directScatterBytes);
            spillBuilder.addPage(page);
            SpillRunHandle run;
            UnchainedJoinTable.StagedRows staging = spillBuilder.detach();
            try (SlabRunWriter writer = SlabRunWriter.create(storage, 256 * 1024, context)) {
                JoinSlabRunCodec.writeStaging(writer, staging);
                run = writer.seal();
            }
            staging.release();
            spillBuilder.clear();
            try (SlabRunReader reader = SlabRunReader.open(storage, run, 256 * 1024, context)) {
                JoinSlabRunCodec.Header header = JoinSlabRunCodec.readHeader(reader);
                UnchainedJoinTable.StagedRows staged = JoinSlabRunCodec.readStaging(reader, header, spillBuilder.format());
                long headerPeak = UnchainedJoinTable.Builder.finalizePeakBytes(
                        List.of(header),
                        spillBuilder.format(),
                        MAX_PACKED_CHUNKS,
                        trackMatches,
                        directScatterBytes);
                assertThat(inMemoryPeak).isLessThan(headerPeak);
                UnchainedJoinTable reloaded = UnchainedJoinTable.Builder.build(
                        List.of(staged),
                        spillBuilder.format(),
                        0,
                        MAX_PACKED_CHUNKS,
                        trackMatches,
                        directScatterBytes);
                assertThat(reloaded.buildPeakBytes()).isEqualTo(inMemoryPeak);
                assertKeyChainsInArrivalOrder(reloaded, new long[] {777L}, hotRows);
                reloaded.release();
            }
            storage.deleteRun(run);
        }
        finally {
            executor.shutdownNow();
        }
    }

    @ParameterizedTest
    @CsvSource({
            "false",
            "true",
    })
    void testStagingScratchEpochInvalidationOnChunkShapeAba(boolean useDetach)
    {
        // An ABA hazard of planning a page without the builder's lock: the builder is cleared or detached and refilled
        // to the exact same (chunkCount, openChunkOffset) with a smaller open-chunk capacity. StagingScratch
        // must detect the stateEpoch mismatch, recompute planAppend, and promote to wide pointers.
        UnchainedJoinTable.Builder builder = new UnchainedJoinTable.Builder(
                STRATEGY_COMPILER,
                List.of(BIGINT, VARCHAR),
                List.of(0),
                List.of(),
                List.of(0, 1),
                16,
                0,
                0,
                1,
                UnchainedJoinTable.Builder.DEFAULT_DIRECT_SCATTER_BYTES);
        StagingScratch scratch = new StagingScratch();

        // Setup A: 1 row of 400-byte payload -> chunk[0] sized 405 * 32 = 12,960 B, openOffset = 405
        Page setupA = new Page(bigintBlock(1L), varcharBlock(List.of("a".repeat(400))));
        builder.addPage(setupA, scratch);
        int chunksBefore = builder.variableData().chunkCount();
        int offsetBefore = builder.variableData().openChunkOffset();
        int capacityBefore = builder.variableData().chunk(chunksBefore - 1).length;
        long epochBefore = builder.stateEpoch();
        assertThat(chunksBefore).isEqualTo(1);
        assertThat(capacityBefore).isGreaterThan(10_000);

        // Prepare scratch for targetPage (10 rows * 405 B = 4,050 B): fits in chunk[0] under Setup A
        long[] targetKeys = new long[10];
        List<String> targetValues = new ArrayList<>(10);
        for (int i = 0; i < 10; i++) {
            targetKeys[i] = 100L + i;
            targetValues.add("t" + i + "-" + "z".repeat(397));
        }
        Page targetPage = new Page(bigintBlock(targetKeys), varcharBlock(targetValues));
        long bytesUnderA = builder.bytesToAdd(targetPage, scratch);
        assertThat(bytesUnderA).isPositive();
        assertThat(scratch.matchesBuilder(targetPage, builder, epochBefore)).isTrue();
        assertThat(scratch.preparedFitsPacked()).isTrue();

        // Intervening clear/detach + refill to exact same (chunkCount, openChunkOffset), smaller chunk length:
        // 9 rows of 40-byte payload (9 * 45 B = 405 B == offsetBefore), chunk[0].length = 45 * 32 = 1,440 B
        if (useDetach) {
            builder.detach().release();
        }
        else {
            builder.clear();
        }
        // Assert epoch moved immediately on clear/detach, before any refilling addPage
        assertThat(builder.stateEpoch()).isNotEqualTo(epochBefore);
        assertThat(scratch.matchesBuilder(targetPage, builder, builder.stateEpoch())).isFalse();
        long[] setupBKeys = new long[9];
        List<String> setupBValues = new ArrayList<>(9);
        for (int i = 0; i < 9; i++) {
            setupBKeys[i] = 10L + i;
            setupBValues.add("b" + i + "-" + "y".repeat(37));
        }
        Page setupB = new Page(bigintBlock(setupBKeys), varcharBlock(setupBValues));
        builder.addPage(setupB);

        assertThat(builder.variableData().chunkCount()).isEqualTo(chunksBefore);
        assertThat(builder.variableData().openChunkOffset()).isEqualTo(offsetBefore);
        int capacityAfter = builder.variableData().chunk(chunksBefore - 1).length;
        assertThat(capacityAfter).isLessThan(capacityBefore);
        assertThat(builder.stateEpoch()).isNotEqualTo(epochBefore);
        assertThat(scratch.matchesBuilder(targetPage, builder, builder.stateEpoch())).isFalse();

        // Adding targetPage with the stale scratch must NOT trust preparedFitsPacked: it must
        // recompute against chunk[0].length = 1,440 B, exceed maxPackedChunks = 1, and promote wide
        builder.addPage(targetPage, scratch);
        assertThat(builder.format().widePointer()).isTrue();
        assertThat(builder.rowCount()).isEqualTo(19);
        // addPage always clears transient Page/Builder references from scratch
        assertThat(scratch.matchesBuilder(targetPage, builder, builder.stateEpoch())).isFalse();
        assertThat(scratch.retainedSizeInBytes()).isPositive();

        UnchainedJoinTable table = builder.build();
        assertThat(table.rowCount()).isEqualTo(19);
        ProbeScratch probeScratch = new ProbeScratch();
        for (int i = 0; i < 9; i++) {
            assertSingleMatchPayload(table, setupBKeys[i], setupBValues.get(i), probeScratch);
        }
        for (int i = 0; i < 10; i++) {
            assertSingleMatchPayload(table, targetKeys[i], targetValues.get(i), probeScratch);
        }

        scratch.reset();
        assertThat(scratch.retainedSizeInBytes()).isZero();
        table.release();
    }

    @Test
    void testSizeHelpersMatchAllocations()
    {
        // the finalize peak and its sampler count these arrays by their size helpers, so each must be the real retained size
        for (int size : new int[] {2, 1 << 15, 1 << 16, 1 << 17}) {
            assertThat(UnchainedJoinTable.directoryRequiredBytes(size)).as("directory %s", size)
                    .isEqualTo(retainedBytes(UnchainedJoinTable.allocateDirectory(size)));
        }
        for (int rows : new int[] {1, 63, 64, 65, (1 << 21) - 1, 1 << 21, (1 << 21) + 1}) {
            assertThat(UnchainedJoinTable.continuationsRequiredBytes(rows)).as("continuations %s", rows)
                    .isEqualTo(retainedBytes(UnchainedJoinTable.allocateContinuations(rows)));
        }
        for (int rows : new int[] {1, (1 << 16) - 1, 1 << 16, (1 << 16) + 1}) {
            assertThat(UnchainedJoinTable.groupEndsRequiredBytes(rows)).as("group ends %s", rows)
                    .isEqualTo(retainedBytes(UnchainedJoinTable.allocateGroupEnds(rows)));
        }
        for (int rows : new int[] {1, (1 << 14) - 1, 1 << 14, (1 << 14) + 1}) {
            assertThat(UnchainedJoinTable.Builder.hashHighsBytesForRows(rows)).as("hash bits %s", rows)
                    .isEqualTo(retainedBytes(UnchainedJoinTable.Builder.allocateHashHighs(rows)));
        }
    }

    private static long retainedBytes(long[][] chunks)
    {
        return sizeOfObjectArray(chunks.length) + Arrays.stream(chunks).mapToLong(chunk -> sizeOf(chunk)).sum();
    }

    private static long retainedBytes(int[][] chunks)
    {
        return sizeOfObjectArray(chunks.length) + Arrays.stream(chunks).mapToLong(chunk -> sizeOf(chunk)).sum();
    }

    @Test
    void testStagingScratchReuseAcrossOverflowSwitchAndClear()
    {
        UnchainedJoinTable.Builder builder = new UnchainedJoinTable.Builder(
                STRATEGY_COMPILER,
                List.of(BIGINT, VARCHAR),
                List.of(0),
                List.of(),
                List.of(0, 1),
                16,
                0,
                32);
        StagingScratch scratch = new StagingScratch();

        // First page exceeds overflowThreshold (32 B) -> switches to overflow on addPage
        Page page1 = new Page(bigintBlock(1L, 2L), varcharBlock(List.of("x".repeat(80), "y".repeat(80))));
        long before1 = builder.retainedSizeInBytes();
        long add1 = builder.bytesToAdd(page1, scratch);
        builder.addPage(page1, scratch);
        assertThat(builder.retainedSizeInBytes()).isLessThanOrEqualTo(before1 + add1);
        assertThat(builder.format().overflow()).isTrue();

        // Second page reuses scratch arrays with sound bytesToAdd
        Page page2 = new Page(bigintBlock(3L, 4L), varcharBlock(List.of("w".repeat(80), "z".repeat(80))));
        long before2 = builder.retainedSizeInBytes();
        long add2 = builder.bytesToAdd(page2, scratch);
        builder.addPage(page2, scratch);
        assertThat(builder.retainedSizeInBytes()).isLessThanOrEqualTo(before2 + add2);

        // Simulate spill: clear builder, retry bytesToAdd + addPage with same scratch
        builder.clear();
        long add3 = builder.bytesToAdd(page2, scratch);
        builder.addPage(page2, scratch);
        assertThat(builder.retainedSizeInBytes()).isLessThanOrEqualTo(add3);

        UnchainedJoinTable table = builder.build();
        assertThat(table.rowCount()).isEqualTo(2);
        ProbeScratch probeScratch = new ProbeScratch();
        assertSingleMatchPayload(table, 3L, "w".repeat(80), probeScratch);
        assertSingleMatchPayload(table, 4L, "z".repeat(80), probeScratch);

        scratch.reset();
        assertThat(scratch.retainedSizeInBytes()).isZero();
        table.release();
    }

    private static void assertSingleMatchPayload(UnchainedJoinTable table, long key, String expectedPayload, ProbeScratch probeScratch)
    {
        Block keyBlock = bigintBlock(key);
        long[] hashes = new long[1];
        table.hashKeys(new Block[] {keyBlock}, 0, 1, hashes);
        long[] matches = new long[] {UnchainedJoinTable.NO_ROW};
        table.probeBatch(new Block[] {keyBlock}, new int[] {0}, hashes, new long[] {key}, 0, 1, 0L, matches, probeScratch);
        assertThat(matches[0]).isNotEqualTo(UnchainedJoinTable.NO_ROW);
        assertThat(table.next(matches[0])).isEqualTo(UnchainedJoinTable.NO_ROW);
        BlockBuilder keyOut = BIGINT.createBlockBuilder(null, 1);
        BlockBuilder valOut = VARCHAR.createBlockBuilder(null, 1);
        table.appendOutput(matches, 0, 1, new BlockBuilder[] {keyOut, valOut}, new GatherScratch());
        assertThat(BIGINT.getLong(keyOut.build(), 0)).isEqualTo(key);
        assertThat(VARCHAR.getSlice(valOut.build(), 0).toStringUtf8()).isEqualTo(expectedPayload);
    }

    private static Block varcharBlock(List<String> values)
    {
        BlockBuilder builder = VARCHAR.createBlockBuilder(null, values.size());
        for (String value : values) {
            VARCHAR.writeSlice(builder, Slices.utf8Slice(value));
        }
        return builder.build();
    }

    private static void assertKeyChainsInArrivalOrder(UnchainedJoinTable table, long[] keys, int expectedDuplicatesPerKey)
    {
        Block keyBlock = bigintBlock(keys);
        int[] positions = IntStream.range(0, keys.length).toArray();
        long[] hashes = new long[keys.length];
        table.hashKeys(new Block[] {keyBlock}, 0, keys.length, hashes);
        long[] firstMatches = new long[keys.length];
        Arrays.fill(firstMatches, UnchainedJoinTable.NO_ROW);
        table.probeBatch(new Block[] {keyBlock}, positions, hashes, keys, 0, keys.length, 3L << 40, firstMatches, new ProbeScratch());

        long[] chain = new long[expectedDuplicatesPerKey];
        for (int k = 0; k < keys.length; k++) {
            long row = firstMatches[k];
            assertThat(row).isNotEqualTo(UnchainedJoinTable.NO_ROW);
            int count = 0;
            while (row != UnchainedJoinTable.NO_ROW) {
                assertThat(count).isLessThan(expectedDuplicatesPerKey);
                chain[count++] = row;
                row = table.next(row);
            }
            assertThat(count).isEqualTo(expectedDuplicatesPerKey);

            BlockBuilder seqOut = BIGINT.createBlockBuilder(null, expectedDuplicatesPerKey);
            table.appendOutput(chain, 0, count, new BlockBuilder[] {seqOut}, new GatherScratch());
            Block actualSeq = seqOut.build();
            for (int expected = 0; expected < expectedDuplicatesPerKey; expected++) {
                assertThat(BIGINT.getLong(actualSeq, expected))
                        .as("key index %s duplicate %s", k, expected)
                        .isEqualTo(expected);
            }
        }
    }

    private static long findBigintKeyForSlot(int targetSlot, int directoryBits, int routeBits, long startKey)
    {
        int directoryShift = 64 - directoryBits;
        for (long key = startKey; ; key++) {
            long hash = murmurHash3(key);
            if ((int) ((hash << routeBits) >>> directoryShift) == targetSlot) {
                return key;
            }
        }
    }

    private static Block bigintBlock(long... values)
    {
        return keyBlock(BIGINT, values);
    }

    private static void verifyAgainstReference(
            Dataset dataset,
            JoinType joinType,
            boolean useFilter,
            int routeBits,
            boolean partitionedScatter,
            boolean reloadFromRecords,
            boolean concurrent)
    {
        boolean trackMatches = joinType.buildOuter;
        UnchainedJoinTable.Builder builder = new UnchainedJoinTable.Builder(
                STRATEGY_COMPILER,
                dataset.buildTypes(),
                dataset.buildKeyChannels(),
                dataset.filterChannels(),
                dataset.outputChannels(),
                dataset.totalBuildRows(),
                routeBits,
                UnchainedJoinTable.WIDE_VAR_THRESHOLD,
                MAX_PACKED_CHUNKS,
                partitionedScatter ? 0 : UnchainedJoinTable.Builder.DEFAULT_DIRECT_SCATTER_BYTES);

        for (Page page : dataset.buildPages()) {
            long before = builder.retainedSizeInBytes();
            long projected = builder.bytesToAdd(page);
            builder.addPage(page);
            assertThat(builder.retainedSizeInBytes()).isLessThanOrEqualTo(before + projected);
        }

        long finalizePeak = builder.finalizePeakBytes(trackMatches);
        UnchainedJoinTable built = builder.build(trackMatches);
        assertThat(built.buildPeakBytes()).isLessThanOrEqualTo(finalizePeak);
        assertThat(built.rowCount()).isEqualTo(dataset.totalBuildRows());
        assertThat(built.nonNullRowCount()).isEqualTo(dataset.nonNullBuildRows());

        UnchainedJoinTable table = built;
        if (reloadFromRecords) {
            table = reloadTable(built, trackMatches);
            built.release();
        }

        long rowTag = ((long) (routeBits + 1)) << 40;
        long bytesBeforeProbe = table.retainedSizeInBytes();
        assertTableMatchesReference(dataset, table, joinType, useFilter, rowTag, concurrent);
        // Probing and the unmatched scan retain nothing more
        assertThat(table.retainedSizeInBytes()).isEqualTo(bytesBeforeProbe);

        table.release();
        assertThat(table.retainedSizeInBytes()).isZero();
    }

    private static UnchainedJoinTable reloadTable(UnchainedJoinTable source, boolean trackMatches)
    {
        FixedSizeRecords srcRecords = source.records();
        long slabBytes = srcRecords.slabCount() == 0 ? 0 : sizeOfObjectArray(srcRecords.slabCount());
        for (int i = 0; i < srcRecords.slabCount(); i++) {
            slabBytes += sizeOfByteArray(srcRecords.slabs()[i].length);
        }
        JoinVariableWidthData srcVar = source.variableData();
        long chunkBytes = srcVar.chunkCount() == 0 ? 0 : sizeOfObjectArray(srcVar.chunkCount());
        for (int i = 0; i < srcVar.chunkCount(); i++) {
            chunkBytes += sizeOfByteArray(srcVar.chunk(i).length);
        }
        byte[][] slabs = new byte[srcRecords.slabCount()][];
        for (int i = 0; i < slabs.length; i++) {
            slabs[i] = Arrays.copyOf(srcRecords.slabs()[i], srcRecords.slabs()[i].length);
        }
        FixedSizeRecords reloadedRecords = FixedSizeRecords.fromSlabs(srcRecords.recordSize(), slabs, srcRecords.rowCount());

        byte[][] chunks = new byte[srcVar.chunkCount()][];
        for (int i = 0; i < chunks.length; i++) {
            chunks[i] = Arrays.copyOf(srcVar.chunk(i), srcVar.chunk(i).length);
        }
        int lastUsed = srcVar.chunkCount() == 0 ? 0 : srcVar.usedBytes(srcVar.chunkCount() - 1);
        JoinVariableWidthData reloadedVar = JoinVariableWidthData.fromChunks(chunks, lastUsed, MAX_CHUNK_SIZE, srcVar.maxPackedChunks());

        // a reload retains exactly the slab and chunk bytes a run header counts
        long before = recordsBytes(reloadedRecords) + variableDataBytes(reloadedVar);
        assertThat(before).isEqualTo(slabBytes + chunkBytes);
        long additionalBound = UnchainedJoinTable.fromRecordsAdditionalBytes(
                source.rowCount(),
                source.indexCapacity(),
                trackMatches,
                false) + source.filterPagesRetainedSizeInBytes();
        UnchainedJoinTable reloaded = UnchainedJoinTable.fromRecords(
                source.format(),
                reloadedRecords,
                reloadedVar,
                source.indexCapacity(),
                source.routeBits(),
                trackMatches);
        // fromRecords frees nothing but the scratch for its filter pages, so what the table retains is otherwise its peak
        assertThat(reloaded.retainedSizeInBytes()).isLessThanOrEqualTo(before + additionalBound);
        return reloaded;
    }

    private static void assertTableMatchesReference(
            Dataset dataset,
            UnchainedJoinTable table,
            JoinType joinType,
            boolean useFilter,
            long rowTag,
            boolean concurrent)
    {
        Reference expected = referenceJoin(dataset, joinType, useFilter);
        List<Type> outputTypes = outputTypes(dataset);
        Map<List<Object>, Integer> actualRows = new HashMap<>();

        if (!concurrent) {
            List<Page> outPages = probeSlice(dataset, table, joinType, useFilter, rowTag, dataset.probePages());
            collectRows(outputTypes, outPages, actualRows);
        }
        else {
            int threads = 4;
            CyclicBarrier barrier = new CyclicBarrier(threads);
            List<List<Page>> threadOutputs = new ArrayList<>(threads);
            for (int t = 0; t < threads; t++) {
                threadOutputs.add(new ArrayList<>());
            }
            Throwable[] errors = new Throwable[threads];
            List<Thread> workers = new ArrayList<>(threads);
            for (int t = 0; t < threads; t++) {
                int tid = t;
                List<Page> slice = new ArrayList<>();
                for (int p = tid; p < dataset.probePages().size(); p += threads) {
                    slice.add(dataset.probePages().get(p));
                }
                workers.add(Thread.ofPlatform().start(() -> {
                    try {
                        barrier.await();
                        threadOutputs.get(tid).addAll(probeSlice(dataset, table, joinType, useFilter, rowTag, slice));
                    }
                    catch (Throwable e) {
                        errors[tid] = e;
                    }
                }));
            }
            for (Thread worker : workers) {
                try {
                    worker.join();
                }
                catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException(e);
                }
            }
            for (Throwable error : errors) {
                if (error != null) {
                    throw new AssertionError("Concurrent probe failed", error);
                }
            }
            for (List<Page> pages : threadOutputs) {
                collectRows(outputTypes, pages, actualRows);
            }
        }

        long actualUnmatched = 0;
        if (joinType.buildOuter) {
            assertThat(table.anyUnmatched()).isEqualTo(expected.unmatchedBuildRows() > 0);
            long[] out = new long[17];
            long fromRow = rowTag;
            List<Page> unmatchedPages = new ArrayList<>();
            while (true) {
                int written = table.unmatched(fromRow, out, out.length);
                if (written == 0) {
                    break;
                }
                actualUnmatched += written;
                unmatchedPages.add(materializeUnmatched(dataset, table, out, written));
                fromRow = out[written - 1] + 1;
            }
            assertThat(actualUnmatched).isEqualTo(expected.unmatchedBuildRows());
            collectRows(outputTypes, unmatchedPages, actualRows);
        }

        assertThat(actualRows).isEqualTo(expected.rows());
    }

    private static List<Page> probeSlice(
            Dataset dataset,
            UnchainedJoinTable table,
            JoinType joinType,
            boolean useFilter,
            long rowTag,
            List<Page> probePages)
    {
        List<Page> outPages = new ArrayList<>();
        ProbeScratch scratch = new ProbeScratch();
        boolean bigintKey = table.format().bigintKey();
        int filterIndexInProjection = dataset.filterChannels().indexOf(dataset.filterBuildChannel());

        for (Page page : probePages) {
            int posCount = page.getPositionCount();
            if (posCount == 0) {
                continue;
            }
            Block[] keyBlocks = dataset.probeKeyChannels().stream().map(page::getBlock).toArray(Block[]::new);
            // Put non-null positions starting at offset 2 to exercise non-zero start in probeBatch
            int startOffset = 2;
            int[] positions = new int[startOffset + posCount];
            long[] hashes = new long[startOffset + posCount];
            long[] bigintKeys = bigintKey ? new long[startOffset + posCount] : null;
            int live = 0;
            for (int pos = 0; pos < posCount; pos++) {
                if (!JoinRowFormat.anyNull(keyBlocks, pos)) {
                    positions[startOffset + live] = pos;
                    if (bigintKeys != null) {
                        bigintKeys[startOffset + live] = JoinRowFormat.bigintValue(keyBlocks[0], pos);
                    }
                    live++;
                }
            }
            if (live > 0) {
                long[] compactHashes = new long[posCount];
                table.hashKeys(keyBlocks, 0, posCount, compactHashes);
                for (int i = 0; i < live; i++) {
                    hashes[startOffset + i] = compactHashes[positions[startOffset + i]];
                }
            }

            long[] firstMatch = new long[posCount];
            Arrays.fill(firstMatch, UnchainedJoinTable.NO_ROW);
            table.probeBatch(keyBlocks, positions, hashes, bigintKeys, startOffset, live, rowTag, firstMatch, scratch);

            List<Integer> matchedProbePos = new ArrayList<>();
            List<Long> matchedBuildRows = new ArrayList<>();
            List<Integer> unmatchedProbePos = new ArrayList<>();

            for (int pos = 0; pos < posCount; pos++) {
                long row = firstMatch[pos];
                boolean probeMatched = false;
                if (row != UnchainedJoinTable.NO_ROW) {
                    if (!useFilter) {
                        while (row != UnchainedJoinTable.NO_ROW) {
                            matchedProbePos.add(pos);
                            matchedBuildRows.add(row);
                            probeMatched = true;
                            row = table.next(row);
                        }
                    }
                    else {
                        long probeVal = BIGINT.getLong(page.getBlock(dataset.probeValueChannel()), pos);
                        // Collect chain candidates, evaluate residual filter via appendFilter
                        long[] chain = new long[8];
                        int chainCount = 0;
                        while (row != UnchainedJoinTable.NO_ROW) {
                            if (chainCount == chain.length) {
                                chain = Arrays.copyOf(chain, chain.length * 2);
                            }
                            chain[chainCount++] = row;
                            row = table.next(row);
                        }
                        BlockBuilder[] filterBuilders = createBuilders(dataset.buildTypes(), dataset.filterChannels());
                        if (chainCount == 1) {
                            table.appendFilter(chain[0], filterBuilders);
                        }
                        else {
                            table.appendFilter(chain, 0, chainCount, filterBuilders, new GatherScratch());
                        }
                        Block filterBlock = filterBuilders[filterIndexInProjection].build();
                        for (int c = 0; c < chainCount; c++) {
                            if (!filterBlock.isNull(c) && BIGINT.getLong(filterBlock, c) < probeVal) {
                                matchedProbePos.add(pos);
                                matchedBuildRows.add(chain[c]);
                                probeMatched = true;
                            }
                        }
                    }
                }
                if (joinType.probeOuter && !probeMatched) {
                    unmatchedProbePos.add(pos);
                }
            }

            if (joinType.buildOuter && !matchedBuildRows.isEmpty()) {
                long[] rowsArr = matchedBuildRows.stream().mapToLong(Long::longValue).toArray();
                // Mix single markMatched and batch markMatched
                if (rowsArr.length <= 3) {
                    for (long r : rowsArr) {
                        table.markMatched(r);
                    }
                }
                else {
                    table.markMatched(rowsArr[0]);
                    table.markMatched(rowsArr, 1, rowsArr.length - 1);
                }
            }

            if (!matchedProbePos.isEmpty()) {
                outPages.add(materializeMatched(dataset, table, page, matchedProbePos, matchedBuildRows));
            }
            if (!unmatchedProbePos.isEmpty()) {
                outPages.add(materializeProbeOuter(dataset, page, unmatchedProbePos));
            }
        }
        return outPages;
    }

    private static Page materializeMatched(Dataset dataset, UnchainedJoinTable table, Page probePage, List<Integer> probePos, List<Long> buildRows)
    {
        int count = probePos.size();
        BlockBuilder probeValBuilder = BIGINT.createBlockBuilder(null, count);
        Block probeValBlock = probePage.getBlock(dataset.probeValueChannel());
        for (int pos : probePos) {
            BIGINT.writeLong(probeValBuilder, BIGINT.getLong(probeValBlock, pos));
        }

        BlockBuilder[] buildTargets = createBuilders(dataset.buildTypes(), dataset.outputChannels());
        long[] rowsArr = new long[count + 1];
        for (int i = 0; i < count; i++) {
            rowsArr[i + 1] = buildRows.get(i);
        }
        if (count == 1) {
            table.appendOutput(rowsArr[1], buildTargets);
        }
        else {
            table.appendOutput(rowsArr, 1, count, buildTargets, new GatherScratch());
        }

        Block[] blocks = new Block[1 + buildTargets.length];
        blocks[0] = probeValBuilder.build();
        for (int i = 0; i < buildTargets.length; i++) {
            blocks[1 + i] = buildTargets[i].build();
        }
        return new Page(count, blocks);
    }

    private static Page materializeProbeOuter(Dataset dataset, Page probePage, List<Integer> probePos)
    {
        int count = probePos.size();
        BlockBuilder probeValBuilder = BIGINT.createBlockBuilder(null, count);
        Block probeValBlock = probePage.getBlock(dataset.probeValueChannel());
        for (int pos : probePos) {
            BIGINT.writeLong(probeValBuilder, BIGINT.getLong(probeValBlock, pos));
        }
        Block[] blocks = new Block[1 + dataset.outputChannels().size()];
        blocks[0] = probeValBuilder.build();
        for (int i = 0; i < dataset.outputChannels().size(); i++) {
            BlockBuilder builder = dataset.buildTypes().get(dataset.outputChannels().get(i)).createBlockBuilder(null, count);
            for (int j = 0; j < count; j++) {
                builder.appendNull();
            }
            blocks[1 + i] = builder.build();
        }
        return new Page(count, blocks);
    }

    private static Page materializeUnmatched(Dataset dataset, UnchainedJoinTable table, long[] buildRows, int count)
    {
        BlockBuilder probeNull = BIGINT.createBlockBuilder(null, count);
        for (int i = 0; i < count; i++) {
            probeNull.appendNull();
        }
        BlockBuilder[] buildTargets = createBuilders(dataset.buildTypes(), dataset.outputChannels());
        table.appendOutput(buildRows, 0, count, buildTargets, new GatherScratch());
        Block[] blocks = new Block[1 + buildTargets.length];
        blocks[0] = probeNull.build();
        for (int i = 0; i < buildTargets.length; i++) {
            blocks[1 + i] = buildTargets[i].build();
        }
        return new Page(count, blocks);
    }

    private record Reference(Map<List<Object>, Integer> rows, long unmatchedBuildRows) {}

    private static Reference referenceJoin(Dataset dataset, JoinType joinType, boolean useFilter)
    {
        List<List<Object>> buildRows = new ArrayList<>();
        Map<List<Object>, List<Integer>> index = new HashMap<>();
        for (Page page : dataset.buildPages()) {
            for (int pos = 0; pos < page.getPositionCount(); pos++) {
                List<Object> row = readRow(dataset.buildTypes(), page, pos);
                List<Object> key = equalityKeyTuple(row, dataset.buildKeyChannels());
                if (key != null) {
                    index.computeIfAbsent(key, _ -> new ArrayList<>()).add(buildRows.size());
                }
                buildRows.add(row);
            }
        }
        boolean[] matched = new boolean[buildRows.size()];
        List<Object> nullBuildOut = Arrays.asList(new Object[dataset.outputChannels().size()]);
        Map<List<Object>, Integer> output = new HashMap<>();

        for (Page page : dataset.probePages()) {
            for (int pos = 0; pos < page.getPositionCount(); pos++) {
                List<Object> probeRow = readRow(dataset.probeTypes(), page, pos);
                Object probeVal = probeRow.get(dataset.probeValueChannel());
                List<Object> key = equalityKeyTuple(probeRow, dataset.probeKeyChannels());
                boolean probeMatched = false;
                if (key != null) {
                    for (int buildRow : index.getOrDefault(key, List.of())) {
                        List<Object> build = buildRows.get(buildRow);
                        if (useFilter) {
                            Object filterVal = build.get(dataset.filterBuildChannel());
                            if (filterVal == null || (long) filterVal >= (long) probeVal) {
                                continue;
                            }
                        }
                        probeMatched = true;
                        matched[buildRow] = true;
                        addProjectedOutput(output, probeVal, projectBuild(build, dataset.outputChannels()));
                    }
                }
                if (joinType.probeOuter && !probeMatched) {
                    addProjectedOutput(output, probeVal, nullBuildOut);
                }
            }
        }

        long unmatchedCount = 0;
        if (joinType.buildOuter) {
            for (int r = 0; r < buildRows.size(); r++) {
                if (!matched[r]) {
                    addProjectedOutput(output, null, projectBuild(buildRows.get(r), dataset.outputChannels()));
                    unmatchedCount++;
                }
            }
        }
        return new Reference(output, unmatchedCount);
    }

    private static List<Object> projectBuild(List<Object> buildRow, List<Integer> outputChannels)
    {
        List<Object> projected = new ArrayList<>(outputChannels.size());
        for (int ch : outputChannels) {
            projected.add(buildRow.get(ch));
        }
        return projected;
    }

    private static void addProjectedOutput(Map<List<Object>, Integer> output, Object probeVal, List<Object> buildOut)
    {
        List<Object> row = new ArrayList<>(1 + buildOut.size());
        row.add(probeVal);
        row.addAll(buildOut);
        output.merge(row, 1, Integer::sum);
    }

    private static List<Object> equalityKeyTuple(List<Object> row, List<Integer> keyChannels)
    {
        List<Object> tuple = new ArrayList<>(keyChannels.size());
        for (int ch : keyChannels) {
            Object val = equalityKey(row.get(ch));
            if (val == null) {
                return null;
            }
            tuple.add(val);
        }
        return tuple;
    }

    private static Object equalityKey(Object value)
    {
        return switch (value) {
            case null -> null;
            case Double d when d.isNaN() -> null;
            case Double d when d == 0.0 -> 0.0;
            case Float f when f.isNaN() -> null;
            case Float f when f == 0.0f -> 0.0f;
            case List<?> list -> {
                List<Object> elements = new ArrayList<>(list.size());
                for (Object elem : list) {
                    Object elemKey = equalityKey(elem);
                    if (elemKey == null) {
                        yield null;
                    }
                    elements.add(elemKey);
                }
                yield elements;
            }
            case Map<?, ?> map -> {
                Map<Object, Object> entries = new HashMap<>();
                for (Map.Entry<?, ?> entry : map.entrySet()) {
                    Object k = equalityKey(entry.getKey());
                    Object v = equalityKey(entry.getValue());
                    if (k == null || v == null) {
                        yield null;
                    }
                    entries.put(k, v);
                }
                yield entries;
            }
            default -> value;
        };
    }

    private static List<Type> outputTypes(Dataset dataset)
    {
        List<Type> types = new ArrayList<>(1 + dataset.outputChannels().size());
        types.add(BIGINT);
        for (int ch : dataset.outputChannels()) {
            types.add(dataset.buildTypes().get(ch));
        }
        return types;
    }

    private static BlockBuilder[] createBuilders(List<Type> buildTypes, List<Integer> channels)
    {
        BlockBuilder[] builders = new BlockBuilder[channels.size()];
        for (int i = 0; i < channels.size(); i++) {
            builders[i] = buildTypes.get(channels.get(i)).createBlockBuilder(null, 16);
        }
        return builders;
    }

    private static List<Object> readRow(List<Type> types, Page page, int position)
    {
        List<Object> row = new ArrayList<>(types.size());
        for (int ch = 0; ch < types.size(); ch++) {
            Block block = page.getBlock(ch);
            row.add(block.isNull(position) ? null : canonicalValue(types.get(ch).getObjectValue(block, position)));
        }
        return row;
    }

    private static Object canonicalValue(Object value)
    {
        // Canonicalize byte[] / Slice (e.g. HyperLogLog) so Map key equality compares bytes
        if (value instanceof byte[] bytes) {
            return Slices.wrappedBuffer(bytes);
        }
        if (value instanceof SqlVarbinary varbinary) {
            return Slices.wrappedBuffer(varbinary.getBytes());
        }
        return value;
    }

    private static void collectRows(List<Type> types, List<Page> pages, Map<List<Object>, Integer> target)
    {
        for (Page page : pages) {
            for (int pos = 0; pos < page.getPositionCount(); pos++) {
                target.merge(readRow(types, page, pos), 1, Integer::sum);
            }
        }
    }

    // The rows an INNER probe of every probe page returns, in order, so equal keys show the order of their build rows
    private static List<List<Object>> probedRows(Dataset dataset, UnchainedJoinTable table, boolean useFilter)
    {
        List<List<Object>> rows = new ArrayList<>();
        for (Page page : probeSlice(dataset, table, JoinType.INNER, useFilter, 3L << 40, dataset.probePages())) {
            for (int position = 0; position < page.getPositionCount(); position++) {
                rows.add(readRow(outputTypes(dataset), page, position));
            }
        }
        return rows;
    }

    private static Dataset generateDataset(
            KeyShape keyShape,
            PayloadShape payloadShape,
            int buildRows,
            int distinctKeys,
            int probeRows,
            double hitFraction,
            double buildNullRate,
            double probeNullRate,
            int pageRows,
            long seed)
    {
        return generateDataset(keyShape, payloadShape, buildRows, distinctKeys, probeRows, hitFraction, buildNullRate, probeNullRate, pageRows, seed, 80);
    }

    private static Dataset generateDataset(
            KeyShape keyShape,
            PayloadShape payloadShape,
            int buildRows,
            int distinctKeys,
            int probeRows,
            double hitFraction,
            double buildNullRate,
            double probeNullRate,
            int pageRows,
            long seed,
            int widePayloadBytes)
    {
        SplittableRandom random = new SplittableRandom(seed);
        int keyCols = keyShape.keyTypes.size();
        List<Type> buildTypes = new ArrayList<>(keyShape.keyTypes);
        int filterCol = keyCols;
        buildTypes.add(BIGINT); // filter column (always inline)
        List<Integer> filterChannels = List.of(filterCol);
        List<Integer> outputChannels;
        switch (payloadShape) {
            case NARROW -> {
                buildTypes.add(BIGINT);
                outputChannels = IntStream.range(0, buildTypes.size()).boxed().toList();
            }
            case WIDE_OVERFLOW -> {
                buildTypes.add(VARCHAR);
                buildTypes.add(BIGINT);
                buildTypes.add(DOUBLE);
                // Reordered output overlapping filter & key
                outputChannels = List.of(keyCols + 1, 0, keyCols + 2, keyCols + 3, filterCol);
            }
            case HLL_PROJECTED -> {
                buildTypes.add(HYPER_LOG_LOG);
                buildTypes.add(VARCHAR); // unreferenced column!
                buildTypes.add(VARCHAR);
                // Repeated HLL + key + varchar, skipping unreferenced column (keyCols + 2)
                outputChannels = List.of(keyCols + 1, 0, keyCols + 3, keyCols + 1);
            }
            case ZERO_OUTPUT -> {
                buildTypes.add(VARCHAR);
                outputChannels = List.of();
            }
            default -> throw new IllegalStateException();
        }

        // Probe layout: one block per join key slot (even for DUPLICATE_BIGINT_KEY, probe has 2 key blocks) + probeValueChannel
        List<Type> probeTypes = new ArrayList<>();
        List<Integer> probeKeyChannels = new ArrayList<>();
        for (int k = 0; k < keyShape.buildKeyChannels.size(); k++) {
            probeTypes.add(buildTypes.get(keyShape.buildKeyChannels.get(k)));
            probeKeyChannels.add(k);
        }
        int probeValueChannel = probeTypes.size();
        probeTypes.add(BIGINT);

        List<Page> buildPages = new ArrayList<>();
        int nonNullBuild = 0;
        int remaining = buildRows;
        while (remaining > 0) {
            int batch = min(pageRows, remaining);
            BlockBuilder[] builders = buildTypes.stream().map(t -> t.createBlockBuilder(null, batch)).toArray(BlockBuilder[]::new);
            for (int i = 0; i < batch; i++) {
                boolean isNullKey = random.nextDouble() < buildNullRate;
                int keyId = distinctKeys == 0 ? 0 : random.nextInt(distinctKeys);
                if (!isNullKey) {
                    nonNullBuild++;
                }
                writeKeyColumns(keyShape, builders, keyId, isNullKey, random, false);
                // Filter column (sometimes NULL)
                if (random.nextInt(15) == 0) {
                    builders[filterCol].appendNull();
                }
                else {
                    BIGINT.writeLong(builders[filterCol], random.nextInt(100));
                }
                writePayloadColumns(payloadShape, builders, keyCols + 1, widePayloadBytes, random);
            }
            buildPages.add(new Page(batch, Arrays.stream(builders).map(BlockBuilder::build).toArray(Block[]::new)));
            remaining -= batch;
        }

        List<Page> probePages = new ArrayList<>();
        int remainingProbe = probeRows;
        while (remainingProbe > 0) {
            int batch = min(pageRows, remainingProbe);
            BlockBuilder[] builders = probeTypes.stream().map(t -> t.createBlockBuilder(null, batch)).toArray(BlockBuilder[]::new);
            for (int i = 0; i < batch; i++) {
                boolean isNullKey = random.nextDouble() < probeNullRate;
                boolean hit = distinctKeys > 0 && random.nextDouble() < hitFraction;
                int keyId = hit ? random.nextInt(distinctKeys) : distinctKeys + 1 + random.nextInt(Math.max(10, distinctKeys));
                if (keyShape == KeyShape.DUPLICATE_BIGINT_KEY) {
                    if (isNullKey) {
                        builders[0].appendNull();
                        BIGINT.writeLong(builders[1], keyId);
                    }
                    else {
                        BIGINT.writeLong(builders[0], keyId);
                        // Half the time probe's second key equals the first (matches build [a, a]); half differs
                        BIGINT.writeLong(builders[1], random.nextBoolean() ? keyId : keyId + 1);
                    }
                }
                else {
                    writeKeyColumns(keyShape, builders, keyId, isNullKey, random, true);
                }
                BIGINT.writeLong(builders[probeValueChannel], random.nextInt(100));
            }
            probePages.add(new Page(batch, Arrays.stream(builders).map(BlockBuilder::build).toArray(Block[]::new)));
            remainingProbe -= batch;
        }

        return new Dataset(
                buildTypes,
                keyShape.buildKeyChannels,
                filterChannels,
                outputChannels,
                filterCol,
                probeTypes,
                probeKeyChannels,
                probeValueChannel,
                buildPages,
                probePages,
                buildRows,
                nonNullBuild);
    }

    private static void writeKeyColumns(KeyShape keyShape, BlockBuilder[] builders, int keyId, boolean isNullKey, SplittableRandom random, boolean probeSide)
    {
        if (isNullKey) {
            int nullCol = random.nextInt(keyShape.keyTypes.size());
            for (int c = 0; c < keyShape.keyTypes.size(); c++) {
                if (c == nullCol) {
                    builders[c].appendNull();
                }
                else {
                    writeSingleKeyValue(keyShape.keyTypes.get(c), builders[c], keyId, random, probeSide);
                }
            }
            return;
        }
        for (int c = 0; c < keyShape.keyTypes.size(); c++) {
            writeSingleKeyValue(keyShape.keyTypes.get(c), builders[c], keyId + c * 1_000_003, random, probeSide);
        }
    }

    private static void writeSingleKeyValue(Type type, BlockBuilder builder, int keyId, SplittableRandom random, boolean probeSide)
    {
        if (type.equals(BIGINT)) {
            BIGINT.writeLong(builder, keyId);
        }
        else if (type.equals(INTEGER) || type.equals(DATE)) {
            type.writeLong(builder, keyId % 2 == 0 ? keyId : -keyId);
        }
        else if (type.equals(VARCHAR)) {
            String value = switch (keyId % 5) {
                case 0 -> "";
                case 1 -> "k" + (keyId % 9);
                case 2 -> "ab" + (keyId % 9);
                default -> "key-value-" + keyId;
            };
            VARCHAR.writeSlice(builder, Slices.utf8Slice(value));
        }
        else if (type.equals(DOUBLE)) {
            double val = switch (keyId % 7) {
                case 0 -> Double.NaN;
                case 1 -> probeSide ? -0.0 : 0.0;
                case 2 -> random.nextBoolean() ? -0.0 : 0.0;
                default -> keyId * 1.25;
            };
            DOUBLE.writeDouble(builder, val);
        }
        else if (type.equals(REAL)) {
            float val = switch (keyId % 7) {
                case 0 -> Float.NaN;
                case 1 -> probeSide ? -0.0f : 0.0f;
                default -> keyId * 0.5f;
            };
            REAL.writeLong(builder, floatToRawIntBits(val));
        }
        else if (type.equals(ROW_KEY_TYPE)) {
            ((RowBlockBuilder) builder).buildEntry(fieldBuilders -> {
                BIGINT.writeLong(fieldBuilders.get(0), keyId);
                if (keyId % 6 == 0) {
                    fieldBuilders.get(1).appendNull();
                }
                else {
                    BIGINT.writeLong(fieldBuilders.get(1), keyId * 3L);
                }
            });
        }
        else if (type.equals(ARRAY_KEY_TYPE)) {
            ((ArrayBlockBuilder) builder).buildEntry(elementBuilder -> {
                BIGINT.writeLong(elementBuilder, keyId);
                if (keyId % 6 == 0) {
                    elementBuilder.appendNull();
                }
                else {
                    BIGINT.writeLong(elementBuilder, keyId + 1L);
                }
            });
        }
        else if (type.equals(MAP_KEY_TYPE)) {
            ((MapBlockBuilder) builder).buildEntry((keyBuilder, valueBuilder) -> {
                // Reverse insertion order on probe side to prove MAP equality ignores entry order
                if (probeSide) {
                    BIGINT.writeLong(keyBuilder, 2L);
                    if (keyId % 6 == 0) {
                        valueBuilder.appendNull();
                    }
                    else {
                        VARCHAR.writeSlice(valueBuilder, Slices.utf8Slice("v2-" + keyId));
                    }
                    BIGINT.writeLong(keyBuilder, 1L);
                    VARCHAR.writeSlice(valueBuilder, Slices.utf8Slice("v1-" + keyId));
                }
                else {
                    BIGINT.writeLong(keyBuilder, 1L);
                    VARCHAR.writeSlice(valueBuilder, Slices.utf8Slice("v1-" + keyId));
                    BIGINT.writeLong(keyBuilder, 2L);
                    if (keyId % 6 == 0) {
                        valueBuilder.appendNull();
                    }
                    else {
                        VARCHAR.writeSlice(valueBuilder, Slices.utf8Slice("v2-" + keyId));
                    }
                }
            });
        }
        else {
            throw new IllegalArgumentException("Unexpected key type: " + type);
        }
    }

    @ParameterizedTest
    @CsvSource({
            "bigint,  500",
            "bigint,  60000",
            "integer, 60000",
            "date,    500",
    })
    void testProbeBlockEncodingsAndDirectoryChunks(String keyTypeName, int buildRows)
    {
        Type keyType = switch (keyTypeName) {
            case "bigint" -> BIGINT;
            case "integer" -> INTEGER;
            case "date" -> DATE;
            default -> throw new IllegalArgumentException(keyTypeName);
        };
        // 500 rows -> single directory chunk (directory.length == 1); 60,000 rows -> multi-chunk (indexCapacity == 65,536)
        long[] buildKeys = new long[buildRows];
        for (int i = 0; i < buildRows; i++) {
            // Leave gaps, make some keys negative, and give each non-negative key to two rows
            buildKeys[i] = (i % 5 == 0) ? (i / 10) * 10L : -(i * 2L + 1);
        }
        UnchainedJoinTable table = buildKeyedTable(keyType, buildKeys);
        // An INTEGER or DATE key hashes as its value widened to BIGINT, so a BIGINT table of the same keys has the same rows
        UnchainedJoinTable bigintTable = keyType.equals(BIGINT) ? table : buildKeyedTable(BIGINT, buildKeys);
        try {
            if (buildRows == 500) {
                assertThat(table.indexCapacity()).isLessThanOrEqualTo(1 << UnchainedJoinTable.DIRECTORY_CHUNK_SHIFT);
            }
            else {
                assertThat(table.indexCapacity()).isGreaterThan(1 << UnchainedJoinTable.DIRECTORY_CHUNK_SHIFT);
            }

            // Build probe keys with hits, misses, and duplicates, prefixed by 7 unused values to exercise non-zero offsets
            int probeCount = 256;
            long[] paddedKeys = new long[probeCount + 11];
            Arrays.fill(paddedKeys, -999L);
            for (int i = 0; i < probeCount; i++) {
                paddedKeys[7 + i] = switch (i % 4) {
                    case 0 -> buildKeys[(i * 17) % buildRows];
                    case 1 -> buildKeys[(i * 31) % buildRows];
                    case 2 -> -1_000_000L - i; // miss
                    default -> (i % 10) * 10L; // hit on a key with two build rows
                };
            }
            long[] expectedKeys = Arrays.copyOfRange(paddedKeys, 7, 7 + probeCount);
            Block plainBlock = keyBlock(keyType, expectedKeys);
            Block slicedBlock = keyBlock(keyType, paddedKeys).getRegion(7, probeCount);

            // DictionaryBlock over a sliced value block with a sliced ids array
            int[] paddedIds = new int[probeCount + 5];
            for (int i = 0; i < probeCount; i++) {
                paddedIds[3 + i] = (i * 13) % probeCount;
            }
            long[] dictExpectedKeys = new long[probeCount];
            for (int i = 0; i < probeCount; i++) {
                dictExpectedKeys[i] = expectedKeys[paddedIds[3 + i]];
            }
            Block slicedDictBlock = DictionaryBlock.create(paddedIds.length, slicedBlock, paddedIds).getRegion(3, probeCount);
            Block rleBlock = RunLengthEncodedBlock.create(keyBlock(keyType, buildKeys[1]), probeCount);

            ProbeScratch scratch = new ProbeScratch();
            int[] positions = IntStream.range(0, probeCount).toArray();
            long tag = 3L << 32;

            // Ground truth via explicit bigintKeys (keyBlocks == null)
            long[] expectedPlain = probeWithExplicitKeys(bigintTable, expectedKeys, positions, tag, scratch);
            assertThat(probeWithBlock(table, plainBlock, positions, tag, scratch)).containsExactly(expectedPlain);
            assertThat(probeWithBlock(table, slicedBlock, positions, tag, scratch)).containsExactly(expectedPlain);

            long[] expectedDict = probeWithExplicitKeys(bigintTable, dictExpectedKeys, positions, tag, scratch);
            assertThat(probeWithBlock(table, slicedDictBlock, positions, tag, scratch)).containsExactly(expectedDict);

            long[] rleKeys = new long[probeCount];
            Arrays.fill(rleKeys, buildKeys[1]);
            long[] expectedRle = probeWithExplicitKeys(bigintTable, rleKeys, positions, tag, scratch);
            assertThat(probeWithBlock(table, rleBlock, positions, tag, scratch)).containsExactly(expectedRle);
        }
        finally {
            table.release();
            if (bigintTable != table) {
                bigintTable.release();
            }
        }
    }

    private static UnchainedJoinTable buildKeyedTable(Type keyType, long[] keys)
    {
        UnchainedJoinTable.Builder builder = new UnchainedJoinTable.Builder(STRATEGY_COMPILER, List.of(keyType, VARCHAR), List.of(0), 0, 0);
        builder.addPage(new Page(
                keyBlock(keyType, keys),
                varcharBlock(IntStream.range(0, keys.length).mapToObj(row -> "payload-" + row).toList())));
        return builder.build(false);
    }

    private static Block keyBlock(Type keyType, long... keys)
    {
        BlockBuilder builder = keyType.createBlockBuilder(null, keys.length);
        for (long key : keys) {
            keyType.writeLong(builder, key);
        }
        return builder.build();
    }

    private static long[] probeWithExplicitKeys(UnchainedJoinTable table, long[] keys, int[] positions, long tag, ProbeScratch scratch)
    {
        long[] hashes = new long[keys.length];
        for (int i = 0; i < keys.length; i++) {
            hashes[i] = murmurHash3(keys[i]);
        }
        long[] result = new long[keys.length];
        Arrays.fill(result, UnchainedJoinTable.NO_ROW);
        table.probeBatch(null, positions, hashes, keys, 0, keys.length, tag, result, scratch);
        return result;
    }

    private static long[] probeWithBlock(UnchainedJoinTable table, Block keyBlock, int[] positions, long tag, ProbeScratch scratch)
    {
        Block[] keyBlocks = new Block[] {keyBlock};
        long[] hashes = new long[positions.length];
        table.hashKeys(keyBlocks, 0, positions.length, hashes);
        long[] result = new long[positions.length];
        Arrays.fill(result, UnchainedJoinTable.NO_ROW);
        table.probeBatch(keyBlocks, positions, hashes, null, 0, positions.length, tag, result, scratch);

        // Capturing pointers finds the same rows, and each captured pointer is the one in the matched record;
        // a position without a match keeps NO_POINTER
        long[] capturedResult = new long[positions.length];
        Arrays.fill(capturedResult, UnchainedJoinTable.NO_ROW);
        int[] pointers = new int[positions.length];
        Arrays.fill(pointers, UnchainedJoinTable.NO_POINTER);
        table.probeBatch(keyBlocks, positions, hashes, null, 0, positions.length, tag, capturedResult, pointers, scratch);
        assertThat(capturedResult).containsExactly(result);
        for (int position : positions) {
            if (result[position] == UnchainedJoinTable.NO_ROW) {
                assertThat(pointers[position]).isEqualTo(UnchainedJoinTable.NO_POINTER);
                continue;
            }
            int row = (int) result[position];
            int pointerOffset = table.records().offset(row) + table.format().variableWidthPointerOffset();
            assertThat(pointers[position]).isEqualTo((int) JoinRowFormat.INT_HANDLE.get(table.records().slab(row), pointerOffset));
        }
        return result;
    }

    private static void writePayloadColumns(PayloadShape payloadShape, BlockBuilder[] builders, int startCol, int widePayloadBytes, SplittableRandom random)
    {
        switch (payloadShape) {
            case NARROW -> BIGINT.writeLong(builders[startCol], random.nextLong());
            case WIDE_OVERFLOW -> {
                if (random.nextInt(12) == 0) {
                    builders[startCol].appendNull();
                }
                else {
                    byte[] raw = new byte[widePayloadBytes];
                    Arrays.fill(raw, (byte) ('a' + random.nextInt(26)));
                    raw[0] = (byte) ('0' + random.nextInt(10));
                    VARCHAR.writeSlice(builders[startCol], Slices.wrappedBuffer(raw));
                }
                BIGINT.writeLong(builders[startCol + 1], random.nextLong());
                DOUBLE.writeDouble(builders[startCol + 2], random.nextDouble());
            }
            case HLL_PROJECTED -> {
                if (random.nextInt(10) == 0) {
                    builders[startCol].appendNull();
                }
                else {
                    byte[] hll = new byte[widePayloadBytes];
                    hll[0] = 1;
                    hll[1] = (byte) random.nextInt(127);
                    HYPER_LOG_LOG.writeSlice(builders[startCol], Slices.wrappedBuffer(hll));
                }
                VARCHAR.writeSlice(builders[startCol + 1], Slices.utf8Slice("unreferenced-payload"));
                VARCHAR.writeSlice(builders[startCol + 2], Slices.utf8Slice("out-" + random.nextInt(1_000)));
            }
            case ZERO_OUTPUT -> VARCHAR.writeSlice(builders[startCol], Slices.utf8Slice("ignored-" + random.nextInt(100)));
        }
    }

    private enum SortedColumnCase
    {
        BIGINT_SORT(BIGINT),
        INTEGER_SORT(INTEGER),
        DOUBLE_SORT(DOUBLE),
        VARCHAR_SORT(VARCHAR),
        DECIMAL_SORT(createDecimalType(18, 2)),
        REAL_SORT(REAL),
        CHAR_SORT(createCharType(4)),
        NUMBER_SORT(NUMBER);

        final Type type;

        SortedColumnCase(Type type)
        {
            this.type = type;
        }
    }

    @ParameterizedTest
    @EnumSource(SortedColumnCase.class)
    void testSortedLinks(SortedColumnCase sortCase)
            throws Exception
    {
        Type sortType = sortCase.type;
        assertThat(JoinRowFormat.isScalarOrderable(sortType)).isTrue();
        assertThat(JoinRowFormat.isScalarOrderable(ROW_KEY_TYPE)).isFalse();
        assertThat(JoinRowFormat.isScalarOrderable(ARRAY_KEY_TYPE)).isFalse();
        assertThat(JoinRowFormat.isScalarOrderable(MAP_KEY_TYPE)).isFalse();

        // Build rows covering every Finalizer grouping path:
        // key 0: majority key (24 rows, unsorted + dups + NULL + NaN) -> compactMajorityKey
        // key 1: size 2 (non-null + NULL), key 2: size 2 (2 unsorted non-nulls) -> size == 2
        // key 3: normal group (6 rows: unsorted + dup + NULL + NaN) -> groupRange
        // key 4: all-NULL/all-NaN (3 rows) -> empty range, still emitted unmatched
        // key 5: singleton non-null, key 6: singleton NULL, key NULL: NULL join key
        // Values are encoded as ordered ranks 0..7; -1 = NULL, -2 = NaN (DOUBLE/REAL) or NULL.
        List<Long> keys = new ArrayList<>();
        List<Integer> ranks = new ArrayList<>();
        List<Long> rowIds = new ArrayList<>();
        int[] majorityRanks = {5, 1, -1, 7, 0, 3, -2, 3, 6, 2, -1, 4, 0, 7, 1, -2, 5, 2, 4, 6, 3, 1, 0, -1};
        for (int r : majorityRanks) {
            addSortedRow(keys, ranks, rowIds, 0L, r);
        }
        addSortedRow(keys, ranks, rowIds, 1L, -1);
        addSortedRow(keys, ranks, rowIds, 1L, 4);
        addSortedRow(keys, ranks, rowIds, 2L, 6);
        addSortedRow(keys, ranks, rowIds, 2L, 2);
        for (int r : new int[] {5, -1, 2, -2, 5, 1}) {
            addSortedRow(keys, ranks, rowIds, 3L, r);
        }
        addSortedRow(keys, ranks, rowIds, 4L, -1);
        addSortedRow(keys, ranks, rowIds, 4L, -2);
        addSortedRow(keys, ranks, rowIds, 4L, -1);
        addSortedRow(keys, ranks, rowIds, 5L, 3);
        addSortedRow(keys, ranks, rowIds, 6L, -1);
        addSortedRow(keys, ranks, rowIds, null, 2);

        Page page = new Page(
                nullableBigintBlock(keys),
                sortedValuesBlock(sortCase, ranks),
                nullableBigintBlock(rowIds));
        List<Type> buildTypes = List.of(BIGINT, sortType, BIGINT);

        // An output-only sort channel would leave the record once a build overflowed, so no builder accepts one
        assertThatThrownBy(() -> new UnchainedJoinTable.Builder(
                STRATEGY_COMPILER,
                buildTypes,
                List.of(0),
                List.of(),
                List.of(1, 2),
                keys.size(),
                0,
                UnchainedJoinTable.WIDE_VAR_THRESHOLD,
                1,
                TYPE_OPERATORS))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("sortChannel 1 is not a key or filter channel");

        // 1. In-memory build + finalize peak check
        UnchainedJoinTable.Builder builder = new UnchainedJoinTable.Builder(
                STRATEGY_COMPILER,
                buildTypes,
                List.of(0),
                List.of(1),
                List.of(1, 2),
                keys.size(),
                0,
                UnchainedJoinTable.WIDE_VAR_THRESHOLD,
                1,
                TYPE_OPERATORS);
        long addPeak = builder.bytesToAdd(page);
        builder.addPage(page);
        // a first page that starts one variable-width chunk is projected with the empty chunk array the join measure leaves out
        long emptyChunkArray = builder.variableData().chunkCount() == 0 ? 0 : EMPTY_CHUNK_ARRAY_BYTES;
        assertThat(builder.retainedSizeInBytes() + emptyChunkArray).isEqualTo(addPeak);

        long finalizePeak = builder.finalizePeakBytes(true);
        UnchainedJoinTable inMemory = builder.build(true);
        assertThat(inMemory.buildPeakBytes()).isLessThanOrEqualTo(finalizePeak);
        assertSortedTable(inMemory, sortCase, keys, ranks, rowIds);

        // 2. Finalized spill + reload via JoinSlabRunCodec.readFinalized / fromRecords
        LocalSpillStorage storage = new LocalSpillStorage(newDirectExecutorService(), TESTING_BLOCK_ENCODING_SERDE, new SpillerStats(), List.of(spillPath), 1.0, CompressionCodec.NONE, false);
        ScheduledExecutorService executor = newSingleThreadScheduledExecutor(daemonThreadsNamed("sorted-spill-%s"));
        try {
            DriverContext driver = v2TaskContext(executor, executor, TEST_SESSION).addPipelineContext(0, true, true, false).addDriverContext();
            ExecutionContext context = executionContext(driver, 0, new PlanNodeId("sort"), "Sort", syncControl());
            SpillRunHandle finalizedRun;
            try (SlabRunWriter writer = SlabRunWriter.create(storage, 1024 * 1024, context)) {
                JoinSlabRunCodec.writeFinalized(writer, inMemory);
                finalizedRun = writer.seal();
            }
            UnchainedJoinTable reloaded;
            try (SlabRunReader reader = SlabRunReader.open(storage, finalizedRun, 64 * 1024, context)) {
                JoinSlabRunCodec.Header header = JoinSlabRunCodec.readHeader(reader);
                assertThat(header).isNotNull();
                // the rows were ordered and linked for one sort channel, so a reload with another, or none, is rejected
                assertThatThrownBy(() -> JoinSlabRunCodec.readFinalized(reader, header, inMemory.format(), 0, true))
                        .isInstanceOf(IllegalArgumentException.class)
                        .hasMessage("Join segment is sorted on channel 1, not -1");
                long bound = header.allocatedBytes() + UnchainedJoinTable.fromRecordsAdditionalBytes(header, true, true);
                reloaded = JoinSlabRunCodec.readFinalized(reader, header, inMemory.format(), 0, true, 1, TYPE_OPERATORS);
                // the reload goes through fromRecords, which frees nothing but the scratch for its filter pages, so what the
                // table retains is otherwise its peak
                assertThat(reloaded.retainedSizeInBytes()).isLessThanOrEqualTo(bound);
            }
            assertSortedTable(reloaded, sortCase, keys, ranks, rowIds);
            reloaded.release();

            // 3. Staging spill + reload via Builder.build(segments, ..., sortChannel, TYPE_OPERATORS)
            UnchainedJoinTable.Builder stageBuilder = new UnchainedJoinTable.Builder(
                    STRATEGY_COMPILER,
                    buildTypes,
                    List.of(0),
                    List.of(1),
                    List.of(1, 2),
                    keys.size(),
                    0,
                    UnchainedJoinTable.WIDE_VAR_THRESHOLD,
                    1,
                    TYPE_OPERATORS);
            stageBuilder.addPage(page);
            JoinRowFormat stageFormat = stageBuilder.format();
            UnchainedJoinTable.StagedRows detached = stageBuilder.detach();
            SpillRunHandle stageRun;
            JoinSlabRunCodec.Header stageHeader;
            try (SlabRunWriter writer = SlabRunWriter.create(storage, 1024 * 1024, context)) {
                stageHeader = JoinSlabRunCodec.writeStaging(writer, detached);
                stageRun = writer.seal();
            }
            finally {
                detached.release();
            }
            stageBuilder.clear();
            long stagePeakBound = UnchainedJoinTable.Builder.finalizePeakBytes(List.of(stageHeader), stageFormat, MAX_PACKED_CHUNKS, true, true);
            UnchainedJoinTable.StagedRows loadedSegment;
            try (SlabRunReader reader = SlabRunReader.open(storage, stageRun, 64 * 1024, context)) {
                loadedSegment = JoinSlabRunCodec.readStaging(reader, JoinSlabRunCodec.readHeader(reader), stageFormat);
            }
            UnchainedJoinTable fromStage = UnchainedJoinTable.Builder.build(
                    List.of(loadedSegment), stageFormat, 0, MAX_PACKED_CHUNKS, true, 1, TYPE_OPERATORS);
            assertThat(fromStage.buildPeakBytes()).isLessThanOrEqualTo(stagePeakBound);
            assertSortedTable(fromStage, sortCase, keys, ranks, rowIds);
            fromStage.release();
        }
        finally {
            inMemory.release();
            executor.shutdownNow();
        }
    }

    @Test
    void testSortedGroupEndsAcrossChunks()
    {
        // four rows of each key, sort values descending in arrival order, so half the groups end past the first 65,536 rows
        int keyCount = 32_768;
        int rows = 4 * keyCount;
        BlockBuilder keyBuilder = BIGINT.createBlockBuilder(null, rows);
        BlockBuilder sortBuilder = BIGINT.createBlockBuilder(null, rows);
        for (int row = 0; row < rows; row++) {
            BIGINT.writeLong(keyBuilder, row % keyCount);
            BIGINT.writeLong(sortBuilder, rows - row);
        }
        UnchainedJoinTable.Builder builder = new UnchainedJoinTable.Builder(
                STRATEGY_COMPILER,
                List.of(BIGINT, BIGINT),
                List.of(0),
                List.of(1),
                List.of(1),
                rows,
                0,
                UnchainedJoinTable.NEVER_OVERFLOW,
                1,
                TYPE_OPERATORS,
                MAX_PACKED_CHUNKS,
                0);
        builder.addPage(new Page(keyBuilder.build(), sortBuilder.build()));
        UnchainedJoinTable table = builder.build();

        long[] keys = IntStream.range(0, keyCount).asLongStream().toArray();
        long[] leaders = probeWithExplicitKeys(table, keys, IntStream.range(0, keyCount).toArray(), 0, new ProbeScratch());
        long[] expected = new long[rows];
        long[] actual = new long[rows];
        int[] groupSizes = new int[keyCount];
        BlockBuilder sortValues = BIGINT.createBlockBuilder(null, rows);
        for (int key = 0; key < keyCount; key++) {
            groupSizes[key] = table.sortedGroupEnd((int) leaders[key]) - (int) leaders[key];
            for (int duplicate = 0; duplicate < 4; duplicate++) {
                table.appendOutput(leaders[key] + duplicate, new BlockBuilder[] {sortValues});
                expected[4 * key + duplicate] = rows - (key + (3L - duplicate) * keyCount);
            }
        }
        assertThat(groupSizes).containsOnly(4);
        Block sorted = sortValues.build();
        Arrays.setAll(actual, position -> BIGINT.getLong(sorted, position));
        assertThat(actual).isEqualTo(expected);
        table.release();
    }

    private static void addSortedRow(List<Long> keys, List<Integer> ranks, List<Long> rowIds, Long key, int rank)
    {
        keys.add(key);
        ranks.add(rank);
        rowIds.add((long) rowIds.size());
    }

    private static Block nullableBigintBlock(List<Long> values)
    {
        BlockBuilder builder = BIGINT.createBlockBuilder(null, values.size());
        for (Long value : values) {
            if (value == null) {
                builder.appendNull();
            }
            else {
                BIGINT.writeLong(builder, value);
            }
        }
        return builder.build();
    }

    private static Block sortedValuesBlock(SortedColumnCase sortCase, List<Integer> ranks)
    {
        // Ordered distinct values for ranks 0..7, including -0.0/0.0, empty string, >12B string, UTF-8 >0x7F, trailing-space CHAR
        String[] varchars = {"", "a", "ab", "long-string-0123456", "long-string-0123457", "m", "z", "\u00e9"};
        String[] chars = {"", "a", "ab", "abc", "abcd", "b", "c", "z"};
        double[] doubles = {Double.NEGATIVE_INFINITY, -10.5, -0.0, 0.0, 1.25, 2.5, 100.0, Double.POSITIVE_INFINITY};
        float[] reals = {Float.NEGATIVE_INFINITY, -10.5f, -0.0f, 0.0f, 1.25f, 2.5f, 100.0f, Float.POSITIVE_INFINITY};
        TrinoNumber[] numbers = {
                TrinoNumber.from(new TrinoNumber.Infinity(true)),
                TrinoNumber.from(new BigDecimal("-10.5")),
                TrinoNumber.from(BigDecimal.ZERO),
                TrinoNumber.from(new BigDecimal("0.01")),
                TrinoNumber.from(new BigDecimal("1.25")),
                TrinoNumber.from(new BigDecimal("2.5")),
                TrinoNumber.from(new BigDecimal("100")),
                TrinoNumber.from(new TrinoNumber.Infinity(false)),
        };
        BlockBuilder builder = sortCase.type.createBlockBuilder(null, ranks.size());
        for (int rank : ranks) {
            if (rank == -1) {
                builder.appendNull();
            }
            else if (rank == -2) {
                switch (sortCase) {
                    case DOUBLE_SORT -> DOUBLE.writeDouble(builder, Double.NaN);
                    case REAL_SORT -> REAL.writeLong(builder, floatToRawIntBits(Float.NaN));
                    case NUMBER_SORT -> NUMBER.writeObject(builder, TrinoNumber.from(new TrinoNumber.NotANumber()));
                    default -> builder.appendNull();
                }
            }
            else {
                switch (sortCase) {
                    case BIGINT_SORT -> BIGINT.writeLong(builder, (rank - 3) * 100L);
                    case INTEGER_SORT -> INTEGER.writeLong(builder, (rank - 3) * 10L);
                    case DOUBLE_SORT -> DOUBLE.writeDouble(builder, doubles[rank]);
                    case VARCHAR_SORT -> VARCHAR.writeSlice(builder, Slices.utf8Slice(varchars[rank]));
                    case DECIMAL_SORT -> sortCase.type.writeLong(builder, (rank - 3) * 125L);
                    case REAL_SORT -> REAL.writeLong(builder, floatToRawIntBits(reals[rank]));
                    case CHAR_SORT -> sortCase.type.writeSlice(builder, Slices.utf8Slice(chars[rank]));
                    case NUMBER_SORT -> NUMBER.writeObject(builder, numbers[rank]);
                }
            }
        }
        return builder.build();
    }

    private static int canonicalRank(SortedColumnCase sortCase, int rank)
    {
        // -0.0 == 0.0 for DOUBLE and REAL (ranks 2 and 3 compare equal)
        if ((sortCase == SortedColumnCase.DOUBLE_SORT || sortCase == SortedColumnCase.REAL_SORT) && rank == 2) {
            return 3;
        }
        return rank;
    }

    private static void assertSortedTable(UnchainedJoinTable table, SortedColumnCase sortCase, List<Long> keys, List<Integer> ranks, List<Long> rowIds)
    {
        assertThat(table.isSorted()).isTrue();
        Block probeValues = sortedValuesBlock(sortCase, List.of(0, 1, 2, 3, 4, 5, 6, 7, -2));
        ProbeScratch scratch = new ProbeScratch();

        // Verify every key group 0..6
        for (long key = 0; key <= 6; key++) {
            long targetKey = key;
            long[] expectedValid = IntStream.range(0, keys.size())
                    .filter(i -> Long.valueOf(targetKey).equals(keys.get(i)) && ranks.get(i) >= 0)
                    .mapToLong(i -> canonicalRank(sortCase, ranks.get(i)))
                    .sorted()
                    .toArray();
            Block keyBlock = bigintBlock(key);
            long[] hashes = new long[1];
            table.hashKeys(new Block[] {keyBlock}, 0, 1, hashes);
            long[] matches = new long[] {UnchainedJoinTable.NO_ROW};
            table.probeBatch(new Block[] {keyBlock}, new int[] {0}, hashes, new long[] {key}, 0, 1, 0L, matches, scratch);
            assertThat(matches[0]).isNotEqualTo(UnchainedJoinTable.NO_ROW);

            int leader = (int) matches[0];
            int end = table.sortedGroupEnd(leader);
            assertThat(end - leader).as("key %s non-null count", key).isEqualTo(expectedValid.length);

            // Walk non-null chain via next() — must match [leader, end) and never enter NULL/NaN tail,
            // and pre-materialized filterPages must match the sorted final row order
            if (expectedValid.length > 0) {
                Page[] filterPages = table.filterPages();
                assertThat(filterPages).isNotNull();
                int count = 0;
                for (long row = leader; row != UnchainedJoinTable.NO_ROW; row = table.next(row)) {
                    int localRow = (int) row;
                    assertThat(localRow).isEqualTo(leader + count);
                    Page filterPage = filterPages[localRow >>> UnchainedJoinTable.FILTER_PAGE_SHIFT];
                    int pagePos = localRow & UnchainedJoinTable.FILTER_PAGE_MASK;
                    BlockBuilder rowSort = sortCase.type.createBlockBuilder(null, 1);
                    table.appendFilter(row, new BlockBuilder[] {rowSort});
                    assertThat(sortCase.type.getObjectValue(filterPage.getBlock(0), pagePos))
                            .isEqualTo(sortCase.type.getObjectValue(rowSort.build(), 0));
                    count++;
                }
                assertThat(count).isEqualTo(expectedValid.length);
            }

            // Check lowerBound / matchesLowerBound / matchesUpperBound for all probe ranks and NaN
            for (int probePos = 0; probePos < probeValues.getPositionCount(); probePos++) {
                if (probeValues.isNull(probePos)) {
                    continue;
                }
                boolean probeIsNaN = probePos == 8;
                int probeRank = probeIsNaN ? -2 : canonicalRank(sortCase, probePos);
                for (boolean inclusive : new boolean[] {false, true}) {
                    int expectedIdx = expectedValid.length;
                    if (!probeIsNaN) {
                        for (int i = 0; i < expectedValid.length; i++) {
                            if (inclusive ? probeRank <= expectedValid[i] : probeRank < expectedValid[i]) {
                                expectedIdx = i;
                                break;
                            }
                        }
                    }
                    assertThat(table.lowerBound(leader, end, probeValues, probePos, inclusive))
                            .as("lowerBound key=%s probePos=%s inc=%s", key, probePos, inclusive)
                            .isEqualTo(leader + expectedIdx);
                    for (int i = 0; i < expectedValid.length; i++) {
                        boolean expLow = !probeIsNaN && (inclusive ? probeRank <= expectedValid[i] : probeRank < expectedValid[i]);
                        boolean expHigh = !probeIsNaN && (inclusive ? expectedValid[i] <= probeRank : expectedValid[i] < probeRank);
                        assertThat(table.matchesLowerBound(leader + i, probeValues, probePos, inclusive)).isEqualTo(expLow);
                        assertThat(table.matchesUpperBound(leader + i, probeValues, probePos, inclusive)).isEqualTo(expHigh);
                    }
                }
            }
        }

        // Unmatched scan must return every build row (including all NULL/NaN sort rows and NULL-key row)
        long[] unmatchedRows = new long[keys.size()];
        int unmatchedCount = table.unmatched(0L, unmatchedRows, unmatchedRows.length);
        assertThat(unmatchedCount).isEqualTo(keys.size());
        BlockBuilder sortOut = sortCase.type.createBlockBuilder(null, unmatchedCount);
        BlockBuilder idOut = BIGINT.createBlockBuilder(null, unmatchedCount);
        table.appendOutput(unmatchedRows, 0, unmatchedCount, new BlockBuilder[] {sortOut, idOut}, new GatherScratch());
        Block ids = idOut.build();
        List<Long> actualIds = IntStream.range(0, unmatchedCount).mapToObj(i -> BIGINT.getLong(ids, i)).toList();
        assertEqualsIgnoreOrder(actualIds, rowIds);
    }

    private enum FilterBoundCase
    {
        NO_FILTER,
        FIXED_WIDTH_ONLY,
        SHORT_VARCHAR_WIDE_OUTPUT,
        ROW_EIGHT_VARCHARS,
        NON_PACKED_DECIMAL_LONG_VARCHAR,
        MULTI_PAGE_NULLS_PARTIAL_LAST,
    }

    @ParameterizedTest
    @EnumSource(FilterBoundCase.class)
    void testFilterPagesUpperBoundAndContents(FilterBoundCase boundCase)
            throws Exception
    {
        Type decimalType = createDecimalType(18, 2);
        RowType eightVarchars = anonymousRow(VARCHAR, VARCHAR, VARCHAR, VARCHAR, VARCHAR, VARCHAR, VARCHAR, VARCHAR);
        RowType twoVarchars = anonymousRow(VARCHAR, VARCHAR);
        List<Type> buildTypes;
        List<Integer> filterChannels;
        List<Integer> outputChannels;
        int rowCount;
        switch (boundCase) {
            case NO_FILTER -> {
                buildTypes = List.of(BIGINT, VARCHAR);
                filterChannels = List.of();
                outputChannels = List.of(1);
                rowCount = 512;
            }
            case FIXED_WIDTH_ONLY -> {
                buildTypes = List.of(BIGINT, DOUBLE, INTEGER, VARCHAR);
                filterChannels = List.of(1, 2);
                outputChannels = List.of(3);
                rowCount = 2_048;
            }
            case SHORT_VARCHAR_WIDE_OUTPUT -> {
                buildTypes = List.of(BIGINT, VARCHAR, VARCHAR);
                filterChannels = List.of(1);
                outputChannels = List.of(2);
                rowCount = 4_096;
            }
            case ROW_EIGHT_VARCHARS -> {
                buildTypes = List.of(BIGINT, eightVarchars);
                filterChannels = List.of(1);
                outputChannels = List.of(0);
                rowCount = 512;
            }
            case NON_PACKED_DECIMAL_LONG_VARCHAR -> {
                buildTypes = List.of(BIGINT, decimalType, VARCHAR);
                filterChannels = List.of(2);
                outputChannels = List.of(1);
                rowCount = 512;
            }
            case MULTI_PAGE_NULLS_PARTIAL_LAST -> {
                buildTypes = List.of(BIGINT, decimalType, VARCHAR, twoVarchars);
                filterChannels = List.of(2, 3);
                outputChannels = List.of(1);
                rowCount = (1 << UnchainedJoinTable.FILTER_PAGE_SHIFT) + 37;
            }
            default -> throw new AssertionError(boundCase);
        }

        String wideOutput = "w".repeat(1_024);
        String longFilter = "f".repeat(220);
        List<Page> pages = new ArrayList<>();
        Map<Long, String> expectedVarchar = new HashMap<>();
        Map<Long, List<Object>> expectedRow = new HashMap<>();
        for (int base = 0; base < rowCount; base += 1_024) {
            int count = min(1_024, rowCount - base);
            BlockBuilder[] builders = buildTypes.stream().map(type -> type.createBlockBuilder(null, count)).toArray(BlockBuilder[]::new);
            for (int i = 0; i < count; i++) {
                int row = base + i;
                BIGINT.writeLong(builders[0], row);
                switch (boundCase) {
                    case NO_FILTER -> VARCHAR.writeSlice(builders[1], Slices.utf8Slice(wideOutput));
                    case FIXED_WIDTH_ONLY -> {
                        DOUBLE.writeDouble(builders[1], row * 1.5);
                        INTEGER.writeLong(builders[2], row);
                        VARCHAR.writeSlice(builders[3], Slices.utf8Slice(wideOutput));
                    }
                    case SHORT_VARCHAR_WIDE_OUTPUT -> {
                        VARCHAR.writeSlice(builders[1], Slices.utf8Slice("v" + (row % 997)));
                        VARCHAR.writeSlice(builders[2], Slices.utf8Slice(wideOutput));
                    }
                    case ROW_EIGHT_VARCHARS -> ((RowBlockBuilder) builders[1]).buildEntry(fields -> {
                        for (int f = 0; f < 8; f++) {
                            VARCHAR.writeSlice(fields.get(f), Slices.utf8Slice("s" + f + (row % 10)));
                        }
                    });
                    case NON_PACKED_DECIMAL_LONG_VARCHAR -> {
                        decimalType.writeLong(builders[1], row);
                        String value = longFilter + row;
                        VARCHAR.writeSlice(builders[2], Slices.utf8Slice(value));
                        expectedVarchar.put((long) row, value);
                    }
                    case MULTI_PAGE_NULLS_PARTIAL_LAST -> {
                        decimalType.writeLong(builders[1], row);
                        if (row % 5 == 0) {
                            builders[2].appendNull();
                            expectedVarchar.put((long) row, null);
                        }
                        else {
                            String value = (row % 3 == 0 ? "ab" : "long-" + row);
                            VARCHAR.writeSlice(builders[2], Slices.utf8Slice(value));
                            expectedVarchar.put((long) row, value);
                        }
                        if (row % 7 == 0) {
                            builders[3].appendNull();
                            expectedRow.put((long) row, null);
                        }
                        else {
                            String f0 = row % 4 == 0 ? null : "a" + row;
                            String f1 = "b" + (row % 13);
                            ((RowBlockBuilder) builders[3]).buildEntry(fields -> {
                                if (f0 == null) {
                                    fields.get(0).appendNull();
                                }
                                else {
                                    VARCHAR.writeSlice(fields.get(0), Slices.utf8Slice(f0));
                                }
                                VARCHAR.writeSlice(fields.get(1), Slices.utf8Slice(f1));
                            });
                            expectedRow.put((long) row, Arrays.asList(f0, f1));
                        }
                    }
                }
            }
            pages.add(new Page(Arrays.stream(builders).map(BlockBuilder::build).toArray(Block[]::new)));
        }

        UnchainedJoinTable.Builder builder = new UnchainedJoinTable.Builder(
                STRATEGY_COMPILER,
                buildTypes,
                List.of(0),
                filterChannels,
                outputChannels,
                rowCount,
                0,
                UnchainedJoinTable.WIDE_VAR_THRESHOLD);
        for (Page page : pages) {
            builder.addPage(page);
        }
        long filterBound = builder.filterPagesUpperBoundBytes();
        long peakBound = builder.finalizePeakBytes(false);
        UnchainedJoinTable table = builder.build(false);
        try {
            long actualFilterBytes = table.filterPagesRetainedSizeInBytes();
            assertThat(table.buildPeakBytes()).isLessThanOrEqualTo(peakBound);
            if (boundCase == FilterBoundCase.NO_FILTER) {
                assertThat(filterBound).isZero();
                assertThat(actualFilterBytes).isZero();
                assertThat(table.filterPages()).isNull();
                return;
            }
            assertThat(filterBound).as("bound >= actual for %s", boundCase).isGreaterThanOrEqualTo(actualFilterBytes);
            assertThat(filterBound).as("bound stays tight for %s (bound=%s, actual=%s)", boundCase, filterBound, actualFilterBytes)
                    .isLessThanOrEqualTo(actualFilterBytes * 2 + 8_192);
            if (boundCase == FilterBoundCase.SHORT_VARCHAR_WIDE_OUTPUT) {
                // Wide output-only VARCHAR (~4 MiB) must not inflate filterPages bound (~60 KiB)
                assertThat(filterBound).isLessThan(actualFilterBytes * 3 / 2 + 4_096);
                // Staging and finalized codec headers carry per-filter-column bytes, not output payload
                LocalSpillStorage storage = new LocalSpillStorage(newDirectExecutorService(), TESTING_BLOCK_ENCODING_SERDE, new SpillerStats(), List.of(spillPath), 1.0, CompressionCodec.NONE, false);
                ScheduledExecutorService executor = newSingleThreadScheduledExecutor(daemonThreadsNamed("test-bound-%s"));
                try {
                    DriverContext driver = v2TaskContext(executor, executor, TEST_SESSION).addPipelineContext(0, true, true, false).addDriverContext();
                    ExecutionContext context = executionContext(driver, 0, new PlanNodeId("b"), "B", syncControl());
                    SpillRunHandle finalRun;
                    try (SlabRunWriter writer = SlabRunWriter.create(storage, 1024 * 1024, context)) {
                        JoinSlabRunCodec.writeFinalized(writer, table);
                        finalRun = writer.seal();
                    }
                    try (SlabRunReader reader = SlabRunReader.open(storage, finalRun, 64 * 1024, context)) {
                        JoinSlabRunCodec.Header header = JoinSlabRunCodec.readHeader(reader);
                        assertThat(header).isNotNull();
                        assertThat(header.filterBytes()).isEqualTo(actualFilterBytes);
                    }
                    UnchainedJoinTable.Builder stageBuilder = new UnchainedJoinTable.Builder(
                            STRATEGY_COMPILER, buildTypes, List.of(0), filterChannels, outputChannels, rowCount, 0, UnchainedJoinTable.WIDE_VAR_THRESHOLD);
                    pages.forEach(stageBuilder::addPage);
                    UnchainedJoinTable.StagedRows detached = stageBuilder.detach();
                    JoinSlabRunCodec.Header stageHeader;
                    try (SlabRunWriter writer = SlabRunWriter.create(storage, 1024 * 1024, context)) {
                        stageHeader = JoinSlabRunCodec.writeStaging(writer, detached);
                        writer.seal();
                    }
                    finally {
                        detached.release();
                    }
                    assertThat(stageHeader.filterBytes()).isLessThan(actualFilterBytes * 3 / 2);
                }
                finally {
                    executor.shutdownNow();
                }
            }
            if (boundCase == FilterBoundCase.NON_PACKED_DECIMAL_LONG_VARCHAR || boundCase == FilterBoundCase.MULTI_PAGE_NULLS_PARTIAL_LAST) {
                assertThat(table.format().packed()).isFalse();
                Page[] filterPages = table.filterPages();
                assertThat(filterPages).isNotNull();
                if (boundCase == FilterBoundCase.MULTI_PAGE_NULLS_PARTIAL_LAST) {
                    assertThat(filterPages).hasSize(2);
                    assertThat(filterPages[0].getPositionCount()).isEqualTo(1 << UnchainedJoinTable.FILTER_PAGE_SHIFT);
                    assertThat(filterPages[1].getPositionCount()).isEqualTo(37);
                }
                ProbeScratch scratch = new ProbeScratch();
                long[] hashes = new long[1];
                long[] matches = new long[1];
                for (int row = 0; row < rowCount; row++) {
                    Block keyBlock = new LongArrayBlock(1, Optional.empty(), new long[] {row});
                    table.hashKeys(new Block[] {keyBlock}, 0, 1, hashes);
                    matches[0] = UnchainedJoinTable.NO_ROW;
                    table.probeBatch(new Block[] {keyBlock}, new int[] {0}, hashes, new long[] {row}, 0, 1, 0L, matches, scratch);
                    int localRow = (int) matches[0];
                    Page filterPage = filterPages[localRow >>> UnchainedJoinTable.FILTER_PAGE_SHIFT];
                    int pagePos = localRow & UnchainedJoinTable.FILTER_PAGE_MASK;
                    assertThat(VARCHAR.getObjectValue(filterPage.getBlock(0), pagePos)).isEqualTo(expectedVarchar.get((long) row));
                    if (boundCase == FilterBoundCase.MULTI_PAGE_NULLS_PARTIAL_LAST) {
                        assertThat(twoVarchars.getObjectValue(filterPage.getBlock(1), pagePos)).isEqualTo(expectedRow.get((long) row));
                    }
                }
            }
        }
        finally {
            table.release();
        }
    }
}
