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
package io.trino.operator.unnest;

import io.trino.operator.output.PositionsAppenderFactory;
import io.trino.operator.output.UnnestingPositionsAppender;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RowBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.type.RowType;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;

import static io.trino.block.BlockAssertions.assertBlockEquals;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static org.assertj.core.api.Assertions.assertThat;

public class TestReplicatedBlockBuilder
{
    @Test
    public void testSingleRowBatchAfterEmptyBatch()
    {
        Block source = createLongsBlock(10L, 20L, 30L);
        ReplicatedBlockBuilder builder = new ReplicatedBlockBuilder();
        builder.resetInputBlock(source);

        int[] entries = {0, 0, 1000};

        Block empty = builder.buildOutputBlock(entries, 0, 2, 0);
        assertThat(empty.getPositionCount()).isEqualTo(0);

        Block single = builder.buildOutputBlock(entries, 2, 1, 1000);
        assertThat(single).isInstanceOf(RunLengthEncodedBlock.class);
        assertThat(single.getPositionCount()).isEqualTo(1000);
        assertThat(BIGINT.getLong(single, 0)).isEqualTo(30L);
        assertThat(BIGINT.getLong(single, 999)).isEqualTo(30L);
    }

    @Test
    public void testDictionarySource()
    {
        Block dictionary = createStringsBlock("alpha", null, "gamma");
        Block source = DictionaryBlock.create(4, dictionary, new int[] {1, 2, 0, 2});
        assertThat(source).isInstanceOf(DictionaryBlock.class);

        ReplicatedBlockBuilder builder = new ReplicatedBlockBuilder();
        builder.resetInputBlock(source);

        int[] entries = {1000, 1000, 2, 3};

        Block nullBatch = builder.buildOutputBlock(entries, 0, 1, 1000);
        assertThat(nullBatch).isInstanceOf(RunLengthEncodedBlock.class);
        assertThat(nullBatch.getPositionCount()).isEqualTo(1000);
        assertThat(nullBatch.isNull(0)).isTrue();
        assertThat(nullBatch.isNull(999)).isTrue();

        Block nonNullBatch = builder.buildOutputBlock(entries, 1, 1, 1000);
        assertThat(nonNullBatch).isInstanceOf(RunLengthEncodedBlock.class);
        assertThat(nonNullBatch.getPositionCount()).isEqualTo(1000);
        assertThat(VARCHAR.getSlice(nonNullBatch, 0).toStringUtf8()).isEqualTo("gamma");
        assertThat(VARCHAR.getSlice(nonNullBatch, 999).toStringUtf8()).isEqualTo("gamma");

        Block multiRowBatch = builder.buildOutputBlock(entries, 2, 2, 5);
        assertThat(multiRowBatch).isInstanceOf(DictionaryBlock.class);
        assertThat(((DictionaryBlock) multiRowBatch).getDictionary()).isSameAs(dictionary);
        assertBlockEquals(VARCHAR, multiRowBatch, createStringsBlock("alpha", "alpha", "gamma", "gamma", "gamma"));
    }

    @Test
    public void testSingleRowBatchRowSourceKeepsSharedDictionaryForPartitionedOutput()
    {
        RowType rowType = RowType.anonymous(List.of(BIGINT, VARCHAR));
        Block rowBlock = RowBlock.fromFieldBlocks(2, new Block[] {
                createLongsBlock(1L, 2L),
                createStringsBlock("a".repeat(200), "b".repeat(200)),
        });
        Block dictionaryOverRow = DictionaryBlock.create(2, rowBlock, new int[] {1, 0});
        assertThat(dictionaryOverRow).isInstanceOf(DictionaryBlock.class);

        int[] entries = {1000, 1000};
        for (Block source : List.of(rowBlock, dictionaryOverRow)) {
            ReplicatedBlockBuilder builder = new ReplicatedBlockBuilder();
            builder.resetInputBlock(source);

            Block firstBatch = builder.buildOutputBlock(entries, 0, 1, 1000);
            Block secondBatch = builder.buildOutputBlock(entries, 1, 1, 1000);
            assertThat(firstBatch).isInstanceOf(DictionaryBlock.class);
            assertThat(secondBatch).isInstanceOf(DictionaryBlock.class);
            assertThat(((DictionaryBlock) firstBatch).getDictionary()).isSameAs(rowBlock);
            assertThat(((DictionaryBlock) secondBatch).getDictionary()).isSameAs(rowBlock);
            int firstRowIndex = source == dictionaryOverRow ? 1 : 0;
            int secondRowIndex = source == dictionaryOverRow ? 0 : 1;
            assertBlockEquals(rowType, firstBatch, RunLengthEncodedBlock.create(rowBlock.getSingleValueBlock(firstRowIndex), 1000));
            assertBlockEquals(rowType, secondBatch, RunLengthEncodedBlock.create(rowBlock.getSingleValueBlock(secondRowIndex), 1000));

            // Partitioned output has no local dictionary for ROW; sharing the source RowBlock keeps both batches dictionary-encoded.
            UnnestingPositionsAppender appender = new PositionsAppenderFactory().create(rowType, 10, 1_000_000);
            appender.appendRange(firstBatch, 0, firstBatch.getPositionCount());
            appender.appendRange(secondBatch, 0, secondBatch.getPositionCount());
            Block partitioned = appender.build();
            assertThat(partitioned).isInstanceOf(DictionaryBlock.class);
            assertThat(((DictionaryBlock) partitioned).getDictionary()).isSameAs(rowBlock);
            int[] expectedIds = new int[2000];
            Arrays.fill(expectedIds, 0, 1000, firstRowIndex);
            Arrays.fill(expectedIds, 1000, 2000, secondRowIndex);
            assertBlockEquals(rowType, partitioned, DictionaryBlock.create(2000, rowBlock, expectedIds));
        }

        // An RLE ROW source still produces RLE directly.
        Block rleRow = RunLengthEncodedBlock.create(rowBlock.getSingleValueBlock(0), 2);
        ReplicatedBlockBuilder rleBuilder = new ReplicatedBlockBuilder();
        rleBuilder.resetInputBlock(rleRow);
        assertThat(rleBuilder.buildOutputBlock(entries, 0, 1, 1000)).isInstanceOf(RunLengthEncodedBlock.class);
    }
}
