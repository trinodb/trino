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
import io.trino.execution.v2.join.JoinRowFormat.GatherScratch;
import io.trino.operator.FixedSizeRecords;
import io.trino.operator.FlatHashStrategyCompiler;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.IntStream;

import static com.google.common.base.Strings.padStart;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.airlift.slice.SizeOf.sizeOfLongArray;
import static io.trino.block.BlockAssertions.assertBlockEquals;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.execution.v2.join.JoinVariableWidthData.MAX_PACKED_CHUNKS;
import static io.trino.execution.v2.join.UnchainedJoinTable.EMPTY_CHUNK_ARRAY_BYTES;
import static io.trino.execution.v2.join.UnchainedJoinTable.MAX_CHUNK_SIZE;
import static io.trino.execution.v2.join.UnchainedJoinTable.variableDataBytes;
import static io.trino.execution.v2.join.UnchainedJoinTable.variableDataPeakBytes;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.HyperLogLogType.HYPER_LOG_LOG;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RowType.anonymousRow;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.util.StructuralTestUtil.arrayBlockOf;
import static io.trino.util.StructuralTestUtil.mapType;
import static java.util.Arrays.asList;
import static java.util.Collections.singletonMap;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestJoinRowFormat
{
    private static final int G1_HUMONGOUS_LIMIT = 512 * 1024;
    private static final TypeOperators TYPE_OPERATORS = new TypeOperators();
    private static final FlatHashStrategyCompiler STRATEGY_COMPILER =
            new FlatHashStrategyCompiler(TYPE_OPERATORS, new NullSafeHashCompiler(TYPE_OPERATORS));

    // one chunk, and two chunks with a partial last
    @ParameterizedTest
    @ValueSource(ints = {4_099, (1 << MatchedRows.ROWS_PER_CHUNK_SHIFT) + 4_099})
    void testMatchedRowsPreallocateConcurrentMarkAndUnmarkedScan(int rowCount)
            throws Exception
    {
        assertThat(sizeOfLongArray(MatchedRows.WORDS_PER_CHUNK)).isLessThan(G1_HUMONGOUS_LIMIT);

        long expectedBytes = MatchedRows.requiredBytes(rowCount);
        MatchedRows matched = MatchedRows.preallocate(rowCount);
        assertThat(matched.retainedSizeInBytes()).isEqualTo(expectedBytes);
        assertThat(matched.anyMarked()).isFalse();
        assertThat(matched.anyUnmarked()).isTrue();

        // 4 threads concurrently mark all rows except multiples of 17, mixing single and tagged batch marks
        long rowTag = 7L << 40;
        CountDownLatch start = new CountDownLatch(1);
        try (ExecutorService executor = Executors.newFixedThreadPool(4)) {
            List<Future<?>> futures = new ArrayList<>();
            for (int t = 0; t < 4; t++) {
                int threadId = t;
                futures.add(executor.submit(() -> {
                    try {
                        start.await();
                    }
                    catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new RuntimeException(e);
                    }
                    long[] batch = new long[32];
                    int count = 0;
                    for (int row = threadId; row < rowCount; row += 4) {
                        if (row % 17 == 0) {
                            continue;
                        }
                        if ((row & 1) == 0) {
                            matched.mark(row);
                        }
                        else {
                            batch[count++] = rowTag | row;
                            if (count == batch.length) {
                                matched.mark(batch, 0, count);
                                count = 0;
                            }
                        }
                    }
                    if (count > 0) {
                        matched.mark(batch, 0, count);
                    }
                }));
            }
            start.countDown();
            for (Future<?> future : futures) {
                future.get();
            }
        }
        // Zero allocations during concurrent marking
        assertThat(matched.retainedSizeInBytes()).isEqualTo(expectedBytes);
        assertThat(matched.anyMarked()).isTrue();
        assertThat(matched.anyUnmarked()).isTrue();

        // Batch unmarked scan with inclusive fromRow and preserved rowTag
        List<Long> unmarked = new ArrayList<>();
        long[] out = new long[11];
        int fromRow = 0;
        while (true) {
            int written = matched.unmarked(fromRow, rowTag, out, out.length);
            if (written == 0) {
                break;
            }
            for (int i = 0; i < written; i++) {
                unmarked.add(out[i]);
            }
            fromRow = (int) out[written - 1] + 1;
        }
        List<Long> expectedUnmarked = new ArrayList<>();
        for (int r = 0; r < rowCount; r += 17) {
            expectedUnmarked.add(rowTag | r);
        }
        assertThat(unmarked).isEqualTo(expectedUnmarked);

        // Mark remaining rows and verify anyUnmarked becomes false
        long[] remaining = unmarked.stream().mapToLong(Long::longValue).toArray();
        matched.mark(remaining, 0, remaining.length);
        assertThat(matched.anyUnmarked()).isFalse();
        assertThat(matched.nextUnmarked(-1)).isEqualTo(-1);

        // Reject rowTag with low 32 bits set
        assertThatThrownBy(() -> matched.unmarked(0, 1L, out, out.length))
                .isInstanceOf(IllegalArgumentException.class);

        // Post-release operations reject use after release cleanly
        matched.release();
        assertThat(matched.retainedSizeInBytes()).isZero();
        assertThatThrownBy(matched::anyUnmarked).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> matched.nextUnmarked(-1)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> matched.unmarked(0, rowTag, out, out.length)).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void testProbeScratchAccounting()
    {
        ProbeScratch scratch = new ProbeScratch();
        assertThat(ProbeScratch.retainedSizeInBytes()).isEqualTo(instanceSize(ProbeScratch.class) +
                sizeOf(scratch.directoryEntries) + sizeOf(scratch.keys) + sizeOf(scratch.firstKeys) +
                sizeOf(scratch.firstPointers) + sizeOf(scratch.candidates) + sizeOf(scratch.slotStarts));
    }

    @ParameterizedTest
    @ValueSource(strings = {"flat bigint", "dictionary bigint", "bigint and varchar", "row and double"})
    void testHashKeysAtOffset(String keys)
    {
        // the first positions differ from the ones hashed, so an ignored offset gives other hashes
        Block bigints = createLongsBlock(1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L);
        Type rowType = anonymousRow(BIGINT, VARCHAR);
        List<Type> keyTypes = switch (keys) {
            case "flat bigint", "dictionary bigint" -> List.of(BIGINT);
            case "bigint and varchar" -> List.of(BIGINT, VARCHAR);
            case "row and double" -> List.of(rowType, DOUBLE);
            default -> throw new IllegalArgumentException(keys);
        };
        Block[] keyBlocks = switch (keys) {
            case "flat bigint" -> new Block[] {bigints};
            case "dictionary bigint" -> new Block[] {DictionaryBlock.create(8, bigints, new int[] {7, 6, 5, 4, 3, 2, 1, 0})};
            case "bigint and varchar" -> new Block[] {bigints, createStringsBlock("a", "b", "c", "", "long-varchar-key", "f", "g", "h")};
            case "row and double" -> new Block[] {
                    arrayBlockOf(rowType, IntStream.range(0, 8).mapToObj(i -> List.of((long) i, "r" + i)).toArray()),
                    arrayBlockOf(DOUBLE, 0.0, 1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0),
            };
            default -> throw new IllegalArgumentException(keys);
        };
        JoinKeyHasher hasher = new JoinKeyHasher(STRATEGY_COMPILER, keyTypes);
        long[] hashes = new long[4];
        hasher.hashKeys(keyBlocks, 3, 4, hashes);
        assertThat(hashes).isEqualTo(IntStream.range(3, 7).mapToLong(position -> hasher.hash(keyBlocks, position)).toArray());

        // a range past the positions or the output is rejected before any hash is written
        long[] untouched = new long[8];
        assertThatThrownBy(() -> hasher.hashKeys(keyBlocks, 3, 6, untouched)).isInstanceOf(IndexOutOfBoundsException.class);
        assertThat(untouched).containsOnly(0);
        assertThatThrownBy(() -> hasher.hashKeys(keyBlocks, 0, 5, hashes)).isInstanceOf(IndexOutOfBoundsException.class);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testPackedNullBitmapSpansBytes(boolean overflow)
    {
        // 10 packed payload columns need a two-byte null bitmap; the NULLs of columns 7 to 9 are on both sides of the boundary
        List<Type> buildTypes = new ArrayList<>(List.of(BIGINT));
        List<Block> blocks = new ArrayList<>(List.of(createLongsBlock(0L, 1L, 2L, 3L, 4L, 5L)));
        for (int column = 0; column < 10; column++) {
            int nullRow = column >= 7 ? column - 7 : -1;
            boolean varchar = column % 2 == 1;
            buildTypes.add(varchar ? VARCHAR : BIGINT);
            blocks.add(arrayBlockOf(varchar ? VARCHAR : BIGINT, IntStream.range(0, 6)
                    .mapToObj(row -> row % 3 == nullRow ? null : (varchar ? (Object) ("value-" + row) : (Object) (row * 10L)))
                    .toArray()));
        }
        List<Integer> channels = IntStream.range(0, buildTypes.size()).boxed().toList();
        JoinRowFormat format = new JoinRowFormat(STRATEGY_COMPILER, buildTypes, List.of(0), List.of(), channels, overflow);
        assertThat(format.packed()).isTrue();
        assertThat(format.overflow()).isEqualTo(overflow);

        Page page = new Page(blocks.toArray(Block[]::new));
        FixedSizeRecords records = new FixedSizeRecords(format.recordSize(), 6);
        JoinVariableWidthData variableData = new JoinVariableWidthData(MAX_CHUNK_SIZE, MAX_PACKED_CHUNKS);
        records.appendRows(6);
        format.writeRows(format.columnBlocks(page), 6, records, 0, variableData);
        assertOutputEquals(buildTypes, format, records, variableData, page, channels, new long[] {0, 1, 2, 3, 4, 5}, 0, 6);
    }

    @ParameterizedTest
    @CsvSource({
            "true,  false, false, pair",
            "true,  true,  false, pair",
            "true,  true,  true,  pair",
            "true,  true,  false, dup_bigint",
            "true,  true,  false, dup_varchar",
            "false, false, false, pair",
            "false, true,  false, pair",
            "false, true,  true,  pair",
            "false, true,  true,  dup_bigint",
    })
    void testJoinRowFormatRolesOverflowWideAndConversion(boolean packed, boolean overflow, boolean widePointer, String keyMode)
    {
        // Build layout:
        // ch0: BIGINT key (in pair / dup_bigint)
        // ch1: VARCHAR key (in pair / dup_varchar; omitted from outputChannels to exercise var-offset skip)
        // ch2: BIGINT filter-only (must stay inline even when overflow == true!)
        // ch3: VARCHAR filter + output (inline Region 1, projected in both filter and output)
        // ch4: BIGINT or ROW(BIGINT, VARCHAR) output-only (Region 2, overflows!)
        // ch5: VARCHAR or HYPER_LOG_LOG output-only (Region 2, overflows!)
        // ch6: VARCHAR unreferenced (must NOT be stored!)
        Type ch4Type = packed ? BIGINT : anonymousRow(BIGINT, VARCHAR);
        Type ch5Type = packed ? VARCHAR : HYPER_LOG_LOG;
        List<Type> buildTypes = List.of(BIGINT, VARCHAR, BIGINT, VARCHAR, ch4Type, ch5Type, VARCHAR);
        List<Integer> keyChannels = switch (keyMode) {
            case "pair" -> List.of(0, 1);
            case "dup_bigint" -> List.of(0, 0);
            case "dup_varchar" -> List.of(1, 1);
            default -> throw new IllegalArgumentException(keyMode);
        };
        List<Integer> filterChannels = List.of(2, 3, 0, 2);
        List<Integer> outputChannels = keyMode.equals("dup_varchar") ? List.of(5, 1, 3, 5, 4) : List.of(5, 0, 3, 5, 4);

        assertThat(JoinRowFormat.supports(buildTypes, keyChannels)).isTrue();
        assertThat(JoinRowFormat.supports(buildTypes, List.of(5))).isEqualTo(packed);

        JoinRowFormat format = new JoinRowFormat(STRATEGY_COMPILER, buildTypes, keyChannels, filterChannels, outputChannels, overflow, widePointer);
        assertThat(format.overflow()).isEqualTo(overflow);
        assertThat(format.widePointer()).isEqualTo(widePointer && format.variableWidth());
        assertThat(format.isChannelStored(6)).isFalse();
        assertThat(format.isChannelInline(2)).isTrue();
        assertThat(format.isChannelInline(3)).isTrue();
        assertThat(format.isChannelInline(4)).isEqualTo(!overflow);
        assertThat(format.isChannelInline(5)).isEqualTo(!overflow);

        // 10 rows exercising NULLs, empty strings, 1-3B short strings, long strings, dictionary/RLE blocks
        int rowCount = 10;
        Block ch0 = createLongsBlock(10L, 20L, null, 40L, 50L, 60L, 70L, 80L, 90L, 100L);
        Block ch1 = DictionaryBlock.create(
                rowCount,
                createStringsBlock("", "a", "abc", "longer-key-string", null),
                new int[] {0, 1, 2, 3, 4, 3, 2, 1, 0, 3});
        Block ch2 = createLongsBlock(101L, null, 103L, 104L, 105L, 106L, 107L, 108L, null, 110L);
        Block ch3 = RunLengthEncodedBlock.create(createStringsBlock("filter-payload-str"), rowCount);
        Block ch4 = packed
                ? createLongsBlock(200L, 201L, 202L, null, 204L, 205L, 206L, 207L, 208L, 209L)
                : arrayBlockOf(
                ch4Type,
                List.of(1L, "x"),
                null,
                asList(3L, null),
                List.of(4L, "long-nested-value"),
                List.of(5L, ""),
                List.of(6L, "ab"),
                List.of(7L, "cde"),
                List.of(8L, "fghi"),
                asList(null, "j"),
                List.of(10L, "k"));
        Block ch5 = packed
                ? createStringsBlock("", "x", "xyz", "overflow-long-value-0", null, "overflow-long-value-1", "a", "", "overflow-long-value-2", "z")
                : buildHllBlock(rowCount);
        Block ch6 = createStringsBlock("unused0", "unused1", "unused2", "unused3", "unused4", "unused5", "unused6", "unused7", "unused8", "unused9");
        Page page = new Page(ch0, ch1, ch2, ch3, ch4, ch5, ch6);

        FixedSizeRecords records = new FixedSizeRecords(format.recordSize(), rowCount);
        JoinVariableWidthData variableData = new JoinVariableWidthData(MAX_CHUNK_SIZE, MAX_PACKED_CHUNKS);
        Block[] columnBlocks = format.columnBlocks(page);

        JoinVariableWidthData.AppendPlan plan = variableData.planAppend(format.measureVariableSizes(columnBlocks, rowCount, null), format.variableEntryBaseSize(), rowCount);
        long varProjected = variableDataPeakBytes(variableData, plan);
        assertThat(plan.fitsPacked()).isTrue();
        assertThat(variableDataBytes(variableData)).isZero();
        int firstRow = records.appendRows(rowCount);
        format.writeRows(columnBlocks, rowCount, records, firstRow, variableData);
        assertThat(variableData.chunkCount()).isOne();
        assertThat(variableDataBytes(variableData) + EMPTY_CHUNK_ARRAY_BYTES).isEqualTo(varProjected);

        assertThat(format.estimateRowWidth(page)).isGreaterThanOrEqualTo(format.recordSize());

        // Verify output gathering: single-row, short batch (< 4, non-zero offset + rowTag), and tiled batch (>= 4)
        long rowTag = 3L << 40;
        long[] allRows = new long[rowCount + 2];
        for (int i = 0; i < rowCount; i++) {
            allRows[i + 2] = rowTag | i;
        }
        assertOutputEquals(buildTypes, format, records, variableData, page, outputChannels, allRows, 2, 3);
        assertOutputEquals(buildTypes, format, records, variableData, page, outputChannels, allRows, 2, rowCount);

        BlockBuilder[] singleOut = createBuilders(buildTypes, outputChannels);
        for (int r = 0; r < rowCount; r++) {
            format.appendOutputRow(records, rowTag | r, singleOut, variableData);
        }
        assertProjectedBlocksEqual(buildTypes, outputChannels, page, singleOut, rowCount);

        // Verify filter gathering (batch + single-row)
        BlockBuilder[] filterBatch = createBuilders(buildTypes, filterChannels);
        format.appendFilter(records, allRows, 2, rowCount, filterBatch, variableData, new GatherScratch());
        assertProjectedBlocksEqual(buildTypes, filterChannels, page, filterBatch, rowCount);

        BlockBuilder[] filterSingle = createBuilders(buildTypes, filterChannels);
        for (int r = 0; r < rowCount; r++) {
            format.appendFilterRow(records, rowTag | r, filterSingle, variableData);
        }
        assertProjectedBlocksEqual(buildTypes, filterChannels, page, filterSingle, rowCount);

        // Verify hash/keyEquals consistency on non-null key rows, and standalone JoinKeyHasher parity across layouts
        Block[] keyBlocks = format.keyBlocks(page);
        long[] hashes = new long[rowCount];
        format.hashKeys(keyBlocks, 0, rowCount, hashes);
        JoinKeyHasher standaloneHasher = new JoinKeyHasher(STRATEGY_COMPILER, keyChannels.stream().map(buildTypes::get).toList());
        long[] standaloneHashes = new long[rowCount];
        standaloneHasher.hashKeys(keyBlocks, 0, rowCount, standaloneHashes);
        for (int r = 0; r < rowCount; r++) {
            boolean isNullKey = JoinRowFormat.anyNull(keyBlocks, r);
            assertThat(format.isNullKeyRecord(records.slab(r), records.offset(r))).isEqualTo(isNullKey);
            if (!isNullKey) {
                assertThat(hashes[r]).isEqualTo(format.hash(keyBlocks, r));
                assertThat(standaloneHashes[r]).isEqualTo(hashes[r]);
                assertThat(standaloneHasher.hash(keyBlocks, r)).isEqualTo(hashes[r]);
                assertThat(format.hashRecord(records.slab(r), records.offset(r), variableData)).isEqualTo(hashes[r]);
                assertThat(format.keyEquals(records.slab(r), records.offset(r), variableData, keyBlocks, r)).isTrue();
            }
        }

        // Verify 4-byte -> 8-byte record conversion via withWidePointer(true) + copyRecord
        if (format.variableWidth() && !format.widePointer()) {
            JoinRowFormat wideFormat = format.withWidePointer(true);
            assertThat(wideFormat.widePointer()).isTrue();
            assertThat(wideFormat.recordSize()).isEqualTo(format.recordSize() + 4);
            assertThat(wideFormat.withWidePointer(false).recordSize()).isEqualTo(format.recordSize());
            FixedSizeRecords wideRecords = new FixedSizeRecords(wideFormat.recordSize(), rowCount);
            wideRecords.appendRows(rowCount);
            for (int r = 0; r < rowCount; r++) {
                JoinRowFormat.INT_HANDLE.set(records.slab(r), records.offset(r), 0x1234_0000 + r);
                wideFormat.copyRecord(format, records.slab(r), records.offset(r), wideRecords.slab(r), wideRecords.offset(r), 0);
                assertThat((int) JoinRowFormat.INT_HANDLE.get(wideRecords.slab(r), wideRecords.offset(r))).isEqualTo(0x1234_0000 + r);
            }
            assertOutputEquals(buildTypes, wideFormat, wideRecords, variableData, page, outputChannels, allRows, 2, rowCount);
            wideRecords.release();
        }

        records.release();
        variableData.release();
    }

    @ParameterizedTest
    @CsvSource({
            "false, false",
            "false, true",
            "true,  true",
    })
    void testCopyRecordRebasesAndWidensPointer(boolean sourceWide, boolean targetWide)
    {
        List<Type> buildTypes = List.of(BIGINT, VARCHAR);
        JoinRowFormat packed = new JoinRowFormat(STRATEGY_COMPILER, buildTypes, List.of(0));
        JoinRowFormat source = packed.withWidePointer(sourceWide);
        JoinRowFormat target = packed.withWidePointer(targetWide);
        Page page = new Page(createLongsBlock(1L, 2L, 3L), createStringsBlock("", "first-long-value", "second-long-value"));
        FixedSizeRecords sourceRecords = new FixedSizeRecords(source.recordSize(), 3);
        JoinVariableWidthData sourceData = new JoinVariableWidthData(MAX_CHUNK_SIZE, MAX_PACKED_CHUNKS);
        sourceRecords.appendRows(3);
        source.writeRows(source.columnBlocks(page), 3, sourceRecords, 0, sourceData);

        // the target's chunks are three other chunks followed by the source's
        int chunkBase = 3;
        byte[][] chunks = new byte[chunkBase + sourceData.chunkCount()][];
        for (int i = 0; i < chunkBase; i++) {
            chunks[i] = new byte[16];
        }
        System.arraycopy(sourceData.chunks(), 0, chunks, chunkBase, sourceData.chunkCount());
        JoinVariableWidthData targetData = JoinVariableWidthData.fromChunks(chunks, sourceData.usedBytes(sourceData.chunkCount() - 1), MAX_CHUNK_SIZE, MAX_PACKED_CHUNKS);
        FixedSizeRecords targetRecords = new FixedSizeRecords(target.recordSize(), 3);
        targetRecords.appendRows(3);
        for (int row = 0; row < 3; row++) {
            target.copyRecord(source, sourceRecords.slab(row), sourceRecords.offset(row), targetRecords.slab(row), targetRecords.offset(row), chunkBase);
        }
        // the empty value's pointer (chunk 0, offset 0) is rebased like any other and still reads as empty
        assertOutputEquals(buildTypes, target, targetRecords, targetData, page, List.of(0, 1), new long[] {0, 1, 2}, 0, 3);

        assertThatThrownBy(() -> source.copyRecord(new JoinRowFormat(STRATEGY_COMPILER, buildTypes, List.of(1)), sourceRecords.slab(0), 0, new byte[64], 0, 0))
                .hasMessage("source format has a different record layout");
        if (sourceWide) {
            assertThatThrownBy(() -> packed.copyRecord(source, sourceRecords.slab(0), 0, new byte[64], 0, 0))
                    .hasMessage("cannot narrow a wide pointer");
        }
    }

    @Test
    void testZeroOutputChannelsAndSqlEqualitySemantics()
    {
        // Zero output channels with a fixed-width filter channel: filter works with variableData == null
        List<Type> zeroOutTypes = List.of(BIGINT, DATE, INTEGER);
        JoinRowFormat zeroOut = new JoinRowFormat(STRATEGY_COMPILER, zeroOutTypes, List.of(0), List.of(1), List.of(), true, false);
        assertThat(zeroOut.outputChannelCount()).isZero();
        assertThat(zeroOut.hasOverflowableColumns()).isFalse();
        assertThat(zeroOut.overflow()).isFalse();
        assertThat(zeroOut.isChannelStored(2)).isFalse();

        FixedSizeRecords records = new FixedSizeRecords(zeroOut.recordSize(), 4);
        Page page = new Page(createLongsBlock(1L, 2L), arrayBlockOf(DATE, 10, 20), arrayBlockOf(INTEGER, 100, 200));
        records.appendRows(2);
        zeroOut.writeRows(zeroOut.columnBlocks(page), 2, records, 0, null);
        // Zero output targets is a clean no-op
        zeroOut.appendOutput(records, new long[] {0, 1}, 0, 2, new BlockBuilder[0], null, new GatherScratch());
        zeroOut.appendOutputRow(records, 0, new BlockBuilder[0], null);
        BlockBuilder[] filterTargets = new BlockBuilder[] {DATE.createBlockBuilder(null, 2)};
        zeroOut.appendFilter(records, new long[] {0, 1}, 0, 2, filterTargets, null, new GatherScratch());
        assertBlockEquals(DATE, filterTargets[0].build(), page.getBlock(1));

        // SQL = semantics: NaN != NaN, -0.0 == +0.0, nested NULL != nested NULL, MAP order-insensitive
        assertSqlEqual(DOUBLE, Double.NaN, Double.NaN, false);
        assertSqlEqual(DOUBLE, -0.0, 0.0, true);
        assertSqlEqual(INTEGER, -7, -7, true);
        assertSqlEqual(DATE, -7, -7, true);
        assertSqlEqual(anonymousRow(BIGINT, BIGINT), asList(1L, null), asList(1L, null), false);
        assertSqlEqual(new ArrayType(BIGINT), asList(1L, null), asList(1L, null), false);
        assertSqlEqual(mapType(BIGINT, VARCHAR), Map.of(1L, "a", 2L, "b"), Map.of(2L, "b", 1L, "a"), true);
        assertSqlEqual(mapType(BIGINT, BIGINT), singletonMap(1L, null), singletonMap(1L, null), false);
    }

    @ParameterizedTest
    @CsvSource({
            "false",
            "true",
    })
    void testOverflowTiledWritesAcrossChunksAndJumboEntries(boolean widePointer)
    {
        // > 2 tiles (TILE_ROWS = 128) with inline VARCHAR filter, mixed overflow types, dictionary
        // blocks, NULLs, chunk boundaries mid-tile, and a jumbo entry (> MAX_CHUNK_SIZE). Every tile of the first
        // overflow VARCHAR, which is output twice, is too large to stage. The second one, read after it, has a
        // mixed tile, one with exactly as many bytes as can be staged, and one of only NULLs.
        int rowCount = 300;
        List<Type> buildTypes = List.of(BIGINT, VARCHAR, BIGINT, INTEGER, DOUBLE, VARCHAR, VARCHAR);
        List<Integer> keyChannels = List.of(0);
        List<Integer> filterChannels = List.of(1);
        List<Integer> outputChannels = List.of(0, 1, 2, 3, 4, 5, 6, 5);

        JoinRowFormat format = new JoinRowFormat(STRATEGY_COMPILER, buildTypes, keyChannels, filterChannels, outputChannels, true, widePointer);
        assertThat(format.overflow()).isTrue();
        assertThat(format.widePointer()).isEqualTo(widePointer);

        BlockBuilder keyBuilder = BIGINT.createBlockBuilder(null, rowCount);
        BlockBuilder filterBuilder = VARCHAR.createBlockBuilder(null, rowCount);
        BlockBuilder outBigintBuilder = BIGINT.createBlockBuilder(null, rowCount);
        BlockBuilder outIntBuilder = INTEGER.createBlockBuilder(null, rowCount);
        BlockBuilder outDoubleBuilder = DOUBLE.createBlockBuilder(null, rowCount);
        BlockBuilder outDictValues = VARCHAR.createBlockBuilder(null, 8);
        String mediumPayload = "m".repeat(4_000);
        String jumboPayload = "J".repeat(MAX_CHUNK_SIZE + 256);
        VARCHAR.writeSlice(outDictValues, Slices.utf8Slice(""));
        VARCHAR.writeSlice(outDictValues, Slices.utf8Slice("short"));
        VARCHAR.writeSlice(outDictValues, Slices.utf8Slice(mediumPayload));
        VARCHAR.writeSlice(outDictValues, Slices.utf8Slice(jumboPayload));
        outDictValues.appendNull();
        int[] dictIds = new int[rowCount];
        List<String> outStrings = new ArrayList<>();

        for (int r = 0; r < rowCount; r++) {
            BIGINT.writeLong(keyBuilder, r * 3L);
            if (r % 17 == 0) {
                filterBuilder.appendNull();
            }
            else if (r % 5 == 0) {
                VARCHAR.writeSlice(filterBuilder, Slices.utf8Slice("f" + r));
            }
            else {
                VARCHAR.writeSlice(filterBuilder, Slices.utf8Slice("inline-filter-" + r + "-" + "x".repeat(40)));
            }
            if (r % 11 == 0) {
                outBigintBuilder.appendNull();
                outIntBuilder.appendNull();
                outDoubleBuilder.appendNull();
            }
            else {
                BIGINT.writeLong(outBigintBuilder, r * 100L);
                INTEGER.writeInt(outIntBuilder, r - 150);
                DOUBLE.writeDouble(outDoubleBuilder, r * 0.5);
            }
            if (r == 135) {
                dictIds[r] = 3; // jumbo entry inside tile 2
            }
            else if (r % 13 == 0) {
                dictIds[r] = 4; // null
            }
            else if (r % 7 == 0) {
                dictIds[r] = 0; // empty string
            }
            else if (r % 3 == 0) {
                dictIds[r] = 1;
            }
            else {
                dictIds[r] = 2; // medium payload forcing chunk splits mid-tile
            }
            if (r >= 2 * JoinRowFormat.TILE_ROWS || (r < JoinRowFormat.TILE_ROWS && r % 5 == 0)) {
                outStrings.add(null);
            }
            else if (r >= JoinRowFormat.TILE_ROWS) {
                outStrings.add(padStart("" + r, JoinRowFormat.MAX_STAGED_BYTES / JoinRowFormat.TILE_ROWS, '0'));
            }
            else {
                outStrings.add(r % 7 == 0 ? "" : "payload-" + r);
            }
        }
        Block outVarcharBlock = DictionaryBlock.create(rowCount, outDictValues.build(), dictIds);
        Page page = new Page(keyBuilder.build(), filterBuilder.build(), outBigintBuilder.build(), outIntBuilder.build(), outDoubleBuilder.build(), outVarcharBlock, createStringsBlock(outStrings));

        StagingScratch scratch = new StagingScratch();
        FixedSizeRecords records = new FixedSizeRecords(format.recordSize(), rowCount);
        JoinVariableWidthData variableData = new JoinVariableWidthData(MAX_CHUNK_SIZE, MAX_PACKED_CHUNKS);

        Block[] columnBlocks = format.columnBlocks(page);
        int[] sizes = format.measureVariableSizes(columnBlocks, rowCount, scratch);
        JoinVariableWidthData.AppendPlan plan = variableData.planAppend(sizes, format.variableEntryBaseSize(), rowCount);
        long varProjected = variableDataPeakBytes(variableData, plan);
        assertThat(varProjected).isEqualTo(plan.peakAdditionalBytes() + EMPTY_CHUNK_ARRAY_BYTES);
        assertThat(plan.fitsPacked()).isTrue();
        assertThat(plan.firstChunkSize()).isPositive();

        records.appendRows(rowCount);
        format.writeRows(columnBlocks, rowCount, records, 0, variableData, sizes, plan.firstChunkSize(), scratch);

        assertThat(variableDataBytes(variableData)).isEqualTo(varProjected);
        assertThat(variableData.chunkCount()).isGreaterThan(2);
        // Verify jumbo entry got its own exact-size chunk
        boolean foundJumboChunk = false;
        for (int c = 0; c < variableData.chunkCount(); c++) {
            if (variableData.chunk(c).length > MAX_CHUNK_SIZE) {
                foundJumboChunk = true;
            }
        }
        assertThat(foundJumboChunk).isTrue();
        assertThat(scratch.retainedSizeInBytes()).isPositive();

        long[] allRows = new long[rowCount];
        for (int r = 0; r < rowCount; r++) {
            allRows[r] = r;
        }
        assertOutputEquals(buildTypes, format, records, variableData, page, outputChannels, allRows, 0, rowCount);

        BlockBuilder[] filterTargets = new BlockBuilder[] {VARCHAR.createBlockBuilder(null, rowCount)};
        format.appendFilter(records, allRows, 0, rowCount, filterTargets, variableData, new GatherScratch());
        assertBlockEquals(VARCHAR, filterTargets[0].build(), page.getBlock(1));

        scratch.reset();
        assertThat(scratch.retainedSizeInBytes()).isZero();
        records.release();
        variableData.release();
    }

    @ParameterizedTest
    @CsvSource({
            "join,        direct,   false",
            "join,        region,   false",
            "join,        shared,   true",
            "join,        separate, false",
            "null_key,    shared,   false",
            "skew,        direct,   true",
            "skew,        shared,   false",
            "skew,        separate, true",
            "mixed,       direct,   false",
            "mixed,       shared,   true",
            "single,      shared,   false",
            "multi_key,   direct,   true",
            "multi_key,   shared,   false",
            "filter,      shared,   true",
            "filter,      separate, false",
            "varchar_key, shared,   false",
    })
    void testFusedOverflowWritesMatchColumnarWrites(String schema, String encoding, boolean widePointer)
    {
        // Staged multi-partition builds add Page.getPositions sub-pages, whose columns are dictionaries sharing one ids
        // array. Those, and direct blocks, take the fused overflow writer when inline columns have no variable-width
        // bytes and at most three non-null outputs fit; VARCHAR keys, more outputs, or separate dictionaries take the
        // columnar path. Both must write the same bytes across record slabs, chunks, empty strings, and jumbo entries.
        List<Type> buildTypes = switch (schema) {
            case "join", "null_key" -> List.of(BIGINT, VARCHAR, VARCHAR);
            case "skew", "filter" -> List.of(BIGINT, BIGINT, VARCHAR, VARCHAR);
            case "mixed" -> List.of(BIGINT, INTEGER, DOUBLE, VARCHAR);
            case "single" -> List.of(BIGINT, VARCHAR);
            case "multi_key" -> List.of(BIGINT, INTEGER, VARCHAR, BIGINT);
            case "varchar_key" -> List.of(VARCHAR, BIGINT, INTEGER, DOUBLE, VARCHAR);
            default -> throw new IllegalArgumentException(schema);
        };
        List<Integer> keyChannels = schema.equals("multi_key") ? List.of(0, 1) : List.of(0);
        List<Integer> filterChannels = schema.equals("filter") ? List.of(1) : List.of();
        List<Integer> outputChannels = IntStream.range(0, buildTypes.size()).boxed().toList();
        JoinRowFormat format = new JoinRowFormat(STRATEGY_COMPILER, buildTypes, keyChannels, filterChannels, outputChannels, true, widePointer);
        assertThat(format.overflow()).isTrue();

        // rows in reverse order of a base page, starting at offset 2 of the positions array
        int rowCount = 3 * FixedSizeRecords.MAX_SLAB_BYTES / format.recordSize();
        int baseCount = rowCount + 2;
        int[] positions = IntStream.range(0, baseCount).map(position -> baseCount - 1 - position).toArray();
        Block[] base = new Block[buildTypes.size()];
        Block[] candidate = new Block[buildTypes.size()];
        Block[] reference = new Block[buildTypes.size()];
        for (int channel = 0; channel < buildTypes.size(); channel++) {
            boolean nullKeys = schema.equals("null_key") && channel == 0;
            base[channel] = fusedTestColumn(buildTypes.get(channel), channel, baseCount, nullKeys, false);
            // a dictionary over values that may hold a NULL, though no row selects it, takes the columnar path
            reference[channel] = DictionaryBlock.create(rowCount, fusedTestColumn(buildTypes.get(channel), channel, baseCount, nullKeys, true), Arrays.copyOfRange(positions, 2, baseCount));
        }
        Page shared = new Page(base).getPositions(positions, 2, rowCount);
        for (int channel = 0; channel < buildTypes.size(); channel++) {
            candidate[channel] = switch (encoding) {
                case "direct" -> base[channel].copyPositions(positions, 2, rowCount);
                case "region" -> base[channel].copyPositions(positions, 0, baseCount).getRegion(2, rowCount);
                case "shared" -> shared.getBlock(channel);
                case "separate" -> DictionaryBlock.create(rowCount, base[channel], Arrays.copyOfRange(positions, 2, baseCount));
                default -> throw new IllegalArgumentException(encoding);
            };
        }

        Page page = new Page(candidate);
        WrittenRows written = writePlanned(format, page);
        WrittenRows columnar = writePlanned(format, new Page(reference));
        // the fused writer never takes the per-tile offset arrays
        boolean expectsColumnar = encoding.equals("separate") || schema.equals("varchar_key");
        assertThat(written.scratch().entryOffsets).hasSize(expectsColumnar ? JoinRowFormat.TILE_ROWS : 0);
        assertThat(columnar.scratch().entryOffsets).hasSize(JoinRowFormat.TILE_ROWS);

        FixedSizeRecords records = written.records();
        JoinVariableWidthData variableData = written.variableData();
        assertThat(records.slabCount()).isGreaterThan(2).isEqualTo(columnar.records().slabCount());
        for (int slab = 0; slab < records.slabCount(); slab++) {
            assertThat(records.slabs()[slab]).isEqualTo(columnar.records().slabs()[slab]);
        }
        assertThat(variableData.chunkCount()).isGreaterThan(3).isEqualTo(columnar.variableData().chunkCount());
        boolean jumboChunk = false;
        for (int chunk = 0; chunk < variableData.chunkCount(); chunk++) {
            assertThat(variableData.chunk(chunk)).isEqualTo(columnar.variableData().chunk(chunk));
            assertThat(variableData.usedBytes(chunk)).isEqualTo(columnar.variableData().usedBytes(chunk));
            jumboChunk |= variableData.chunk(chunk).length > MAX_CHUNK_SIZE;
        }
        assertThat(jumboChunk).isTrue();

        long[] rows = IntStream.range(0, rowCount).asLongStream().toArray();
        assertOutputEquals(buildTypes, format, records, variableData, page, outputChannels, rows, 0, rowCount);
        if (!filterChannels.isEmpty()) {
            BlockBuilder[] filterTargets = createBuilders(buildTypes, filterChannels);
            format.appendFilter(records, rows, 0, rowCount, filterTargets, variableData, new GatherScratch());
            assertProjectedBlocksEqual(buildTypes, filterChannels, page, filterTargets, rowCount);
        }

        for (WrittenRows rowsWritten : List.of(written, columnar)) {
            rowsWritten.records().release();
            rowsWritten.variableData().release();
        }
    }

    private record WrittenRows(FixedSizeRecords records, JoinVariableWidthData variableData, StagingScratch scratch) {}

    // writes the page as a planned staging step does, checking that what the write retains is within the projected peak
    private static WrittenRows writePlanned(JoinRowFormat format, Page page)
    {
        int rowCount = page.getPositionCount();
        StagingScratch scratch = new StagingScratch();
        FixedSizeRecords records = new FixedSizeRecords(format.recordSize(), rowCount);
        JoinVariableWidthData variableData = new JoinVariableWidthData(MAX_CHUNK_SIZE, MAX_PACKED_CHUNKS);
        Block[] columnBlocks = format.columnBlocks(page);
        int[] sizes = format.measureVariableSizes(columnBlocks, rowCount, scratch);
        JoinVariableWidthData.AppendPlan plan = variableData.planAppend(sizes, format.variableEntryBaseSize(), rowCount);
        assertThat(plan.fitsPacked()).isTrue();
        records.appendRows(rowCount);
        long variableProjected = variableDataPeakBytes(variableData, plan);
        format.writeRows(columnBlocks, rowCount, records, 0, variableData, sizes, plan.firstChunkSize(), scratch);
        // the projection is a peak, which holds the old chunk array too when the last chunk makes the array grow
        assertThat(variableDataBytes(variableData)).isLessThanOrEqualTo(variableProjected);
        return new WrittenRows(records, variableData, scratch);
    }

    // values of build channel {@code channel}; each VARCHAR channel holds one jumbo value and empty strings
    private static Block fusedTestColumn(Type type, int channel, int count, boolean nullKeys, boolean trailingNull)
    {
        BlockBuilder builder = type.createBlockBuilder(null, count + 1);
        for (int position = 0; position < count; position++) {
            if (nullKeys && position % 37 == 0) {
                builder.appendNull();
            }
            else if (type.equals(VARCHAR)) {
                String value = "c%s-%s-%s".formatted(channel, position, "x".repeat(position % 50));
                if (position == 1_000 * channel + 7) {
                    value = "J".repeat(MAX_CHUNK_SIZE + 64);
                }
                else if (position % 5 == 0) {
                    value = "";
                }
                VARCHAR.writeSlice(builder, Slices.utf8Slice(value));
            }
            else if (type.equals(DOUBLE)) {
                DOUBLE.writeDouble(builder, position * 0.25);
            }
            else {
                type.writeLong(builder, position * 31L - 500 + channel);
            }
        }
        if (trailingNull) {
            builder.appendNull();
        }
        return builder.build();
    }

    private static void assertSqlEqual(Type keyType, Object left, Object right, boolean expectedEqual)
    {
        JoinRowFormat format = new JoinRowFormat(STRATEGY_COMPILER, List.of(keyType), List.of(0));
        FixedSizeRecords records = new FixedSizeRecords(format.recordSize(), 2);
        JoinVariableWidthData variableData = new JoinVariableWidthData(MAX_CHUNK_SIZE, MAX_PACKED_CHUNKS);
        Block leftBlock = arrayBlockOf(keyType, left);
        Block rightBlock = arrayBlockOf(keyType, right);
        records.appendRows(2);
        format.writeRows(new Block[] {leftBlock}, 1, records, 0, variableData);
        format.writeRows(new Block[] {rightBlock}, 1, records, 1, variableData);
        assertThat(format.keyEquals(records.slab(0), records.offset(0), variableData, new Block[] {rightBlock}, 0)).isEqualTo(expectedEqual);
        assertThat(format.recordKeysEqual(records.slab(0), records.offset(0), records.slab(1), records.offset(1), variableData)).isEqualTo(expectedEqual);
        if (expectedEqual) {
            long expectedHash = format.hash(new Block[] {rightBlock}, 0);
            assertThat(format.hashRecord(records.slab(0), records.offset(0), variableData)).isEqualTo(expectedHash);
            long[] hashes = new long[1];
            format.hashKeys(new Block[] {rightBlock}, 0, 1, hashes);
            assertThat(hashes[0]).isEqualTo(expectedHash);
        }
    }

    private static void assertOutputEquals(
            List<Type> buildTypes,
            JoinRowFormat format,
            FixedSizeRecords records,
            JoinVariableWidthData variableData,
            Page page,
            List<Integer> outputChannels,
            long[] rows,
            int offset,
            int count)
    {
        BlockBuilder[] targets = createBuilders(buildTypes, outputChannels);
        format.appendOutput(records, rows, offset, count, targets, variableData, new GatherScratch());
        assertProjectedBlocksEqual(buildTypes, outputChannels, page, targets, count);
    }

    private static BlockBuilder[] createBuilders(List<Type> buildTypes, List<Integer> channels)
    {
        BlockBuilder[] builders = new BlockBuilder[channels.size()];
        for (int i = 0; i < channels.size(); i++) {
            builders[i] = buildTypes.get(channels.get(i)).createBlockBuilder(null, 16);
        }
        return builders;
    }

    private static void assertProjectedBlocksEqual(List<Type> buildTypes, List<Integer> channels, Page page, BlockBuilder[] targets, int count)
    {
        for (int i = 0; i < channels.size(); i++) {
            int buildChannel = channels.get(i);
            Type type = buildTypes.get(buildChannel);
            assertBlockEquals(type, targets[i].build(), page.getBlock(buildChannel).getRegion(0, count));
        }
    }

    private static Block buildHllBlock(int rowCount)
    {
        BlockBuilder builder = HYPER_LOG_LOG.createBlockBuilder(null, rowCount);
        for (int i = 0; i < rowCount; i++) {
            if (i == 4) {
                builder.appendNull();
            }
            else {
                HYPER_LOG_LOG.writeSlice(builder, Slices.wrappedBuffer(new byte[] {1, 2, (byte) i, (byte) (i * 3)}));
            }
        }
        return builder.build();
    }
}
