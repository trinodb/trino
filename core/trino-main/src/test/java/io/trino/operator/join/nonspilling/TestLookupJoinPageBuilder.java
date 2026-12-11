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
package io.trino.operator.join.nonspilling;

import com.google.common.collect.ImmutableList;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.operator.join.JoinOutputGatherer;
import io.trino.operator.join.LookupSource;
import io.trino.operator.join.nonspilling.JoinProbe.JoinProbeFactory;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.type.Int128;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import jakarta.annotation.Nullable;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.function.IntUnaryOperator;

import static io.trino.operator.InterpretedHashGenerator.createPagePrefixHashGenerator;
import static io.trino.spi.block.PageBuilderStatus.DEFAULT_MAX_PAGE_SIZE_IN_BYTES;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.util.Collections.nCopies;
import static org.assertj.core.api.Assertions.assertThat;

public class TestLookupJoinPageBuilder
{
    private static final NullSafeHashCompiler HASH_COMPILER = new NullSafeHashCompiler(new TypeOperators());

    @Test
    public void testPageBuilder()
    {
        int entries = 10_000;
        BlockBuilder blockBuilder = BIGINT.createFixedSizeBlockBuilder(entries);
        for (int i = 0; i < entries; i++) {
            BIGINT.writeLong(blockBuilder, i);
        }
        Block block = blockBuilder.build();
        Page page = new Page(block, block);

        List<Type> types = ImmutableList.of(BIGINT, BIGINT);
        JoinProbeFactory joinProbeFactory = new JoinProbeFactory(ImmutableList.of(0, 1), ImmutableList.of(0, 1), false, createPagePrefixHashGenerator(types, HASH_COMPILER));
        LookupSource lookupSource = new TestLookupSource(types, page);
        JoinProbe probe = joinProbeFactory.createJoinProbe(page, lookupSource);
        LookupJoinPageBuilder lookupJoinPageBuilder = new LookupJoinPageBuilder(types);

        int joinPosition = 0;
        while (!lookupJoinPageBuilder.isFull() && probe.advanceNextPosition()) {
            lookupJoinPageBuilder.appendRow(probe, lookupSource, joinPosition++);
            lookupJoinPageBuilder.appendNullForBuild(probe);
        }
        assertThat(lookupJoinPageBuilder.isEmpty()).isFalse();

        Page output = lookupJoinPageBuilder.build(probe);
        assertThat(output.getChannelCount()).isEqualTo(4);
        assertThat(output.getBlock(0)).isInstanceOf(DictionaryBlock.class);
        assertThat(output.getBlock(1)).isInstanceOf(DictionaryBlock.class);
        for (int i = 0; i < output.getPositionCount(); i++) {
            assertThat(output.getBlock(0).isNull(i)).isFalse();
            assertThat(output.getBlock(1).isNull(i)).isFalse();
            assertThat(BIGINT.getLong(output.getBlock(0), i)).isEqualTo(i / 2);
            assertThat(BIGINT.getLong(output.getBlock(1), i)).isEqualTo(i / 2);
            if (i % 2 == 0) {
                assertThat(output.getBlock(2).isNull(i)).isFalse();
                assertThat(output.getBlock(3).isNull(i)).isFalse();
                assertThat(BIGINT.getLong(output.getBlock(2), i)).isEqualTo(i / 2);
                assertThat(BIGINT.getLong(output.getBlock(3), i)).isEqualTo(i / 2);
            }
            else {
                assertThat(output.getBlock(2).isNull(i)).isTrue();
                assertThat(output.getBlock(3).isNull(i)).isTrue();
            }
        }
        assertThat(lookupJoinPageBuilder.toString()).contains("positionCount=" + output.getPositionCount());

        lookupJoinPageBuilder.reset();
        assertThat(lookupJoinPageBuilder.isEmpty()).isTrue();
    }

    @Test
    public void testDifferentPositions()
    {
        int entries = 100;
        BlockBuilder blockBuilder = BIGINT.createFixedSizeBlockBuilder(entries);
        for (int i = 0; i < entries; i++) {
            BIGINT.writeLong(blockBuilder, i);
        }
        Block block = blockBuilder.build();
        Page page = new Page(block);
        List<Type> types = ImmutableList.of(BIGINT);
        JoinProbeFactory joinProbeFactory = new JoinProbeFactory(ImmutableList.of(0), ImmutableList.of(0), false, createPagePrefixHashGenerator(types, HASH_COMPILER));
        LookupSource lookupSource = new TestLookupSource(types, page);
        LookupJoinPageBuilder lookupJoinPageBuilder = new LookupJoinPageBuilder(types);

        // empty
        JoinProbe probe = joinProbeFactory.createJoinProbe(page, lookupSource);
        Page output = lookupJoinPageBuilder.build(probe);
        assertThat(output.getChannelCount()).isEqualTo(2);
        assertThat(output.getBlock(0)).isInstanceOf(LongArrayBlock.class);
        assertThat(output.getPositionCount()).isEqualTo(0);
        lookupJoinPageBuilder.reset();

        // the probe covers non-sequential positions
        probe = joinProbeFactory.createJoinProbe(page, lookupSource);
        for (int joinPosition = 0; probe.advanceNextPosition(); joinPosition++) {
            if (joinPosition % 2 == 1) {
                continue;
            }
            lookupJoinPageBuilder.appendRow(probe, lookupSource, joinPosition);
        }
        output = lookupJoinPageBuilder.build(probe);
        assertThat(output.getChannelCount()).isEqualTo(2);
        assertThat(output.getBlock(0)).isInstanceOf(DictionaryBlock.class);
        assertThat(output.getPositionCount()).isEqualTo(entries / 2);
        for (int i = 0; i < entries / 2; i++) {
            assertThat(BIGINT.getLong(output.getBlock(0), i)).isEqualTo(i * 2L);
            assertThat(BIGINT.getLong(output.getBlock(1), i)).isEqualTo(i * 2L);
        }
        lookupJoinPageBuilder.reset();

        // the probe covers everything
        probe = joinProbeFactory.createJoinProbe(page, lookupSource);
        for (int joinPosition = 0; probe.advanceNextPosition(); joinPosition++) {
            lookupJoinPageBuilder.appendRow(probe, lookupSource, joinPosition);
        }
        output = lookupJoinPageBuilder.build(probe);
        assertThat(output.getChannelCount()).isEqualTo(2);
        assertThat(output.getBlock(0)).isNotInstanceOf(DictionaryBlock.class);
        assertThat(output.getPositionCount()).isEqualTo(entries);
        for (int i = 0; i < entries; i++) {
            assertThat(BIGINT.getLong(output.getBlock(0), i)).isEqualTo(i);
            assertThat(BIGINT.getLong(output.getBlock(1), i)).isEqualTo(i);
        }
        lookupJoinPageBuilder.reset();

        // the probe covers some sequential positions
        probe = joinProbeFactory.createJoinProbe(page, lookupSource);
        for (int joinPosition = 0; probe.advanceNextPosition(); joinPosition++) {
            if (joinPosition < 10 || joinPosition >= 50) {
                continue;
            }
            lookupJoinPageBuilder.appendRow(probe, lookupSource, joinPosition);
        }
        output = lookupJoinPageBuilder.build(probe);
        assertThat(output.getChannelCount()).isEqualTo(2);
        assertThat(output.getBlock(0)).isNotInstanceOf(DictionaryBlock.class);
        assertThat(output.getPositionCount()).isEqualTo(40);
        for (int i = 10; i < 50; i++) {
            assertThat(BIGINT.getLong(output.getBlock(0), i - 10)).isEqualTo(i);
            assertThat(BIGINT.getLong(output.getBlock(1), i - 10)).isEqualTo(i);
        }
    }

    @Test
    public void testCrossJoinWithEmptyBuild()
    {
        BlockBuilder blockBuilder = BIGINT.createFixedSizeBlockBuilder(1);
        BIGINT.writeLong(blockBuilder, 0);
        Page page = new Page(blockBuilder.build());

        // nothing on the build side so we don't append anything
        LookupSource lookupSource = new TestLookupSource(ImmutableList.of(), page);
        List<Type> types = ImmutableList.of(BIGINT);
        JoinProbe probe = new JoinProbeFactory(ImmutableList.of(0), ImmutableList.of(0), false, createPagePrefixHashGenerator(types, HASH_COMPILER)).createJoinProbe(page, lookupSource);
        LookupJoinPageBuilder lookupJoinPageBuilder = new LookupJoinPageBuilder(types);

        // append the same row many times should also flush in the end
        probe.advanceNextPosition();
        for (int i = 0; i < 300_000; i++) {
            lookupJoinPageBuilder.appendRow(probe, lookupSource, 0);
        }
        assertThat(lookupJoinPageBuilder.isFull()).isTrue();
    }

    @Test
    public void testBatchedSizingSmallBuildAndWideRleBuild()
    {
        // 1-row build with large reported hash-table memory overhead joined against 8,000 probe rows
        // should still fit into a single output page (measuring actual built bytes, not average memory).
        int probeCount = 8_000;
        BlockBuilder probeBuilder = BIGINT.createFixedSizeBlockBuilder(probeCount);
        for (int i = 0; i < probeCount; i++) {
            BIGINT.writeLong(probeBuilder, 42);
        }
        Page probePage = new Page(probeBuilder.build());

        BlockBuilder singleBuildBuilder = BIGINT.createFixedSizeBlockBuilder(1);
        BIGINT.writeLong(singleBuildBuilder, 42);
        Block singleBuildBlock = singleBuildBuilder.build();

        List<Type> bigintTypes = ImmutableList.of(BIGINT);
        JoinProbeFactory bigintProbeFactory = new JoinProbeFactory(ImmutableList.of(0), ImmutableList.of(0), false, createPagePrefixHashGenerator(bigintTypes, HASH_COMPILER));
        LookupSource smallBuildSource = new BatchedTestLookupSource(List.of(singleBuildBlock), 1_000_000);
        JoinProbe probe = bigintProbeFactory.createJoinProbe(probePage, smallBuildSource);
        LookupJoinPageBuilder pageBuilder = new LookupJoinPageBuilder(bigintTypes);
        pageBuilder.setLookupSource(smallBuildSource);

        int nextPosition = pageBuilder.appendBatchedMatches(probe, probe.getJoinPositionCache(), 0, probeCount);
        assertThat(nextPosition).isEqualTo(probeCount);
        Page output = pageBuilder.build(probe);
        assertThat(output.getPositionCount()).isEqualTo(probeCount);

        // Wide RLE build column (16 KiB string repeated) must stop near DEFAULT_MAX_PAGE_SIZE_IN_BYTES
        // rather than growing unchecked based on tiny compressed build size.
        BlockBuilder wideValueBuilder = VARCHAR.createBlockBuilder(null, 1);
        VARCHAR.writeString(wideValueBuilder, "x".repeat(16_384));
        Block wideRleBlock = RunLengthEncodedBlock.create(wideValueBuilder.build(), probeCount);

        LookupSource wideBuildSource = new BatchedTestLookupSource(List.of(wideRleBlock), 16_384);
        JoinProbe wideProbe = bigintProbeFactory.createJoinProbe(probePage, wideBuildSource);
        LookupJoinPageBuilder widePageBuilder = new LookupJoinPageBuilder(ImmutableList.of(VARCHAR));
        widePageBuilder.setLookupSource(wideBuildSource);

        int firstPageEnd = widePageBuilder.appendBatchedMatches(wideProbe, wideProbe.getJoinPositionCache(), 0, probeCount);
        assertThat(firstPageEnd).isLessThan(probeCount);
        Page firstWidePage = widePageBuilder.build(wideProbe);
        assertThat(firstWidePage.getBlock(1).getSizeInBytes()).isLessThan(2L * DEFAULT_MAX_PAGE_SIZE_IN_BYTES);

        widePageBuilder.reset();
        int secondPageEnd = widePageBuilder.appendBatchedMatches(wideProbe, wideProbe.getJoinPositionCache(), firstPageEnd, probeCount);
        assertThat(secondPageEnd).isGreaterThan(firstPageEnd);
        Page secondWidePage = widePageBuilder.build(wideProbe);
        assertThat(secondWidePage.getBlock(1).getSizeInBytes()).isLessThan(2L * DEFAULT_MAX_PAGE_SIZE_IN_BYTES);
    }

    @Test
    public void testBatchedSizingTwoWidthBuild()
    {
        // Build has key 0 -> 10-byte VARCHAR, key 1 -> 32 KiB VARCHAR.
        // Probe has 64 narrow rows followed by 1,024 wide rows.
        // Every emitted page must stay within DEFAULT_MAX_PAGE_SIZE_IN_BYTES plus one wide row.
        String narrowValue = "a".repeat(10);
        String wideValue = "b".repeat(32_768);
        BlockBuilder buildBuilder = VARCHAR.createBlockBuilder(null, 2);
        VARCHAR.writeString(buildBuilder, narrowValue);
        VARCHAR.writeString(buildBuilder, wideValue);
        Block buildBlock = buildBuilder.build();

        int narrowProbeCount = 64;
        int wideProbeCount = 1_024;
        int totalProbeCount = narrowProbeCount + wideProbeCount;
        BlockBuilder probeBuilder = BIGINT.createFixedSizeBlockBuilder(totalProbeCount);
        for (int i = 0; i < narrowProbeCount; i++) {
            BIGINT.writeLong(probeBuilder, 0);
        }
        for (int i = 0; i < wideProbeCount; i++) {
            BIGINT.writeLong(probeBuilder, 1);
        }
        Page probePage = new Page(probeBuilder.build());

        List<Type> probeTypes = ImmutableList.of(BIGINT);
        JoinProbeFactory probeFactory = new JoinProbeFactory(ImmutableList.of(0), ImmutableList.of(0), false, createPagePrefixHashGenerator(probeTypes, HASH_COMPILER));
        LookupSource lookupSource = new BatchedTestLookupSource(List.of(buildBlock), 65_536);
        JoinProbe probe = probeFactory.createJoinProbe(probePage, lookupSource);
        LookupJoinPageBuilder pageBuilder = new LookupJoinPageBuilder(ImmutableList.of(VARCHAR));
        pageBuilder.setLookupSource(lookupSource);

        long maxAllowedPageBytes = DEFAULT_MAX_PAGE_SIZE_IN_BYTES + wideValue.length() + 64L;
        int position = 0;
        int totalOutputRows = 0;
        int pageCount = 0;
        while (position < totalProbeCount) {
            int nextPosition = pageBuilder.appendBatchedMatches(probe, probe.getJoinPositionCache(), position, totalProbeCount);
            assertThat(nextPosition).isGreaterThan(position);
            Page page = pageBuilder.build(probe);
            pageCount++;
            assertThat(page.getSizeInBytes()).isLessThanOrEqualTo(maxAllowedPageBytes);
            for (int row = 0; row < page.getPositionCount(); row++) {
                long key = BIGINT.getLong(page.getBlock(0), row);
                String expected = key == 0 ? narrowValue : wideValue;
                assertThat(VARCHAR.getSlice(page.getBlock(1), row).toStringUtf8()).isEqualTo(expected);
            }
            totalOutputRows += page.getPositionCount();
            pageBuilder.reset();
            position = nextPosition;
        }
        assertThat(totalOutputRows).isEqualTo(totalProbeCount);
        assertThat(pageCount).isGreaterThan(30);
    }

    @Test
    public void testBatchedSizingWithWideProbe()
    {
        // build values get wider partway through the probe page, and the probe output is as wide as the widest of them
        BlockBuilder buildBuilder = VARCHAR.createBlockBuilder(null, 2);
        VARCHAR.writeString(buildBuilder, "a".repeat(10));
        VARCHAR.writeString(buildBuilder, "b".repeat(1_000));
        LookupSource lookupSource = new BatchedTestLookupSource(List.of(buildBuilder.build()), 65_536);

        int narrowCount = 64;
        int totalCount = 4_096;
        Page probePage = createWideProbePage(totalCount, position -> position < narrowCount ? 0 : 1);
        JoinProbe probe = createWideProbe(probePage, lookupSource);
        LookupJoinPageBuilder pageBuilder = new LookupJoinPageBuilder(ImmutableList.of(VARCHAR));
        pageBuilder.setLookupSource(lookupSource);

        int position = 0;
        while (position < totalCount) {
            int nextPosition = pageBuilder.appendBatchedMatches(probe, probe.getJoinPositionCache(), position, totalCount);
            assertThat(nextPosition).isGreaterThan(position);
            Page page = pageBuilder.build(probe);
            assertThat(page.getPositionCount()).isEqualTo(nextPosition - position);
            // at most one row over the limit
            assertThat(page.getSizeInBytes()).isLessThan(DEFAULT_MAX_PAGE_SIZE_IN_BYTES + 3_000L);
            pageBuilder.reset();
            position = nextPosition;
        }
    }

    @Test
    public void testBufferedRowSizingWithWideProbe()
    {
        // build rows of about 1,000 bytes are buffered, while the probe adds about as much for every row
        Type decimal = createDecimalType(38);
        int channelCount = 60;
        BlockBuilder buildBuilder = decimal.createBlockBuilder(null, 1);
        decimal.writeObject(buildBuilder, Int128.ONE);
        LookupSource lookupSource = new BatchedTestLookupSource(nCopies(channelCount, buildBuilder.build()), 65_536);

        Page probePage = createWideProbePage(4_096, _ -> 0);
        JoinProbe probe = createWideProbe(probePage, lookupSource);
        LookupJoinPageBuilder pageBuilder = new LookupJoinPageBuilder(nCopies(channelCount, decimal));
        pageBuilder.setLookupSource(lookupSource);

        while (!pageBuilder.isFull() && probe.advanceNextPosition()) {
            pageBuilder.appendRow(probe, lookupSource, 0);
        }
        assertThat(pageBuilder.isFull()).isTrue();
        assertThat(pageBuilder.build(probe).getSizeInBytes()).isLessThan(DEFAULT_MAX_PAGE_SIZE_IN_BYTES + 3_000L);
    }

    private static Page createWideProbePage(int positionCount, IntUnaryOperator key)
    {
        BlockBuilder keys = BIGINT.createFixedSizeBlockBuilder(positionCount);
        BlockBuilder values = VARCHAR.createBlockBuilder(null, positionCount);
        for (int position = 0; position < positionCount; position++) {
            BIGINT.writeLong(keys, key.applyAsInt(position));
            VARCHAR.writeString(values, "p".repeat(1_000));
        }
        return new Page(keys.build(), values.build());
    }

    private static JoinProbe createWideProbe(Page probePage, LookupSource lookupSource)
    {
        return new JoinProbeFactory(ImmutableList.of(0, 1), ImmutableList.of(0), false, createPagePrefixHashGenerator(ImmutableList.of(BIGINT), HASH_COMPILER))
                .createJoinProbe(probePage, lookupSource);
    }

    private static final class BatchedTestLookupSource
            implements LookupSource
    {
        private final JoinOutputGatherer gatherer;
        private final long reportedMemoryBytes;

        @SuppressWarnings("unchecked")
        private BatchedTestLookupSource(List<Block> buildBlocks, long reportedMemoryBytes)
        {
            List<Block>[] channels = (List<Block>[]) new List<?>[buildBlocks.size()];
            for (int i = 0; i < buildBlocks.size(); i++) {
                channels[i] = List.of(buildBlocks.get(i));
            }
            this.gatherer = JoinOutputGatherer.create(channels);
            this.reportedMemoryBytes = reportedMemoryBytes;
        }

        @Override
        public boolean isEmpty()
        {
            return false;
        }

        @Override
        public long getJoinPositionCount()
        {
            return 1;
        }

        @Override
        public long joinPositionWithinPartition(long joinPosition)
        {
            return joinPosition;
        }

        @Override
        public long getInMemorySizeInBytes()
        {
            return reportedMemoryBytes;
        }

        @Override
        public boolean requiresExternalHash()
        {
            return false;
        }

        @Override
        public void getJoinPositionRange(int positionCount, Page hashChannelsPage, Page allChannelsPage, @Nullable long[] rawHashes, long[] result)
        {
            Block keyBlock = hashChannelsPage.getBlock(0);
            for (int i = 0; i < positionCount; i++) {
                long key = BIGINT.getLong(keyBlock, i);
                result[i] = key < 2 ? key : 0L;
            }
        }

        @Override
        public long getJoinPosition(int position, Page hashChannelsPage, Page allChannelsPage, long rawHash)
        {
            return 0;
        }

        @Override
        public long getJoinPosition(int position, Page hashChannelsPage, Page allChannelsPage)
        {
            return 0;
        }

        @Override
        public long getNextJoinPosition(long currentJoinPosition, int probePosition, Page allProbeChannelsPage)
        {
            return -1;
        }

        @Override
        public boolean isJoinPositionEligible(long currentJoinPosition, int probePosition, Page allProbeChannelsPage)
        {
            return true;
        }

        @Override
        public void appendTo(long position, PageBuilder pageBuilder, int outputChannelOffset)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public BatchedOutput batchedOutput()
        {
            return (joinPositions, offset, positionCount, hasNulls, scratchBlockIndices, scratchBlockPositions, pageBuilder, probeRowSizeInBytes, maxSizeInBytes) -> {
                for (int i = 0; i < positionCount; i++) {
                    long joinPosition = joinPositions[offset + i];
                    if (joinPosition < 0) {
                        scratchBlockIndices[i] = -1;
                        scratchBlockPositions[i] = 0;
                    }
                    else {
                        scratchBlockIndices[i] = 0;
                        scratchBlockPositions[i] = (int) joinPosition;
                    }
                }
                return gatherer.appendTo(scratchBlockIndices, scratchBlockPositions, positionCount, hasNulls, pageBuilder, probeRowSizeInBytes, maxSizeInBytes);
            };
        }

        @Override
        public void close() {}
    }

    private static final class TestLookupSource
            implements LookupSource
    {
        private final List<Type> types;
        private final Page page;

        public TestLookupSource(List<Type> types, Page page)
        {
            this.types = types;
            this.page = page;
        }

        @Override
        public boolean isEmpty()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public long getJoinPositionCount()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public long joinPositionWithinPartition(long joinPosition)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public long getInMemorySizeInBytes()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public long getJoinPosition(int position, Page page, Page allChannelsPage, long rawHash)
        {
            return -1;
        }

        @Override
        public long getJoinPosition(int position, Page hashChannelsPage, Page allChannelsPage)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public long getNextJoinPosition(long currentJoinPosition, int probePosition, Page allProbeChannelsPage)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean isJoinPositionEligible(long currentJoinPosition, int probePosition, Page allProbeChannelsPage)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void appendTo(long position, PageBuilder pageBuilder, int outputChannelOffset)
        {
            for (int i = 0; i < types.size(); i++) {
                Block block = page.getBlock(i);
                pageBuilder.getBlockBuilder(i).append(block.getUnderlyingValueBlock(), block.getUnderlyingValuePosition((int) position));
            }
        }

        @Override
        public void close() {}
    }
}
