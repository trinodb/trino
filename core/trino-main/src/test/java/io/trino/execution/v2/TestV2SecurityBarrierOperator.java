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
package io.trino.execution.v2;

import com.google.common.collect.ImmutableList;
import io.trino.operator.project.SelectedPositions;
import io.trino.spi.Page;
import io.trino.spi.block.ArrayBlock;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RowBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.sql.planner.plan.PlanNodeId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static io.trino.block.BlockAssertions.assertBlockEquals;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.execution.v2.SecurityBarrierOperator.withoutOtherValues;
import static io.trino.operator.PageAssertions.assertPageEquals;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

@Timeout(30)
final class TestV2SecurityBarrierOperator
{
    private static final List<Type> TYPES = ImmutableList.of(BIGINT, VARCHAR);
    private static final ValueBlock VALUES = createStringsBlock("first", "hidden", "second", null);
    private static final Block SELECTED = DictionaryBlock.create(3, VALUES, new int[] {2, 0, 2});

    @Test
    void testDroppedRowsAreOutOfReach()
            throws Exception
    {
        Block text = DictionaryBlock.create(4, createStringsBlock("a", "hidden", "b"), new int[] {2, 1, 0, 2});
        Page page = new Page(createLongsBlock(1, 42, 2, 3), text);
        List<Page> results = new ArrayList<>();
        try (V2DriverHarness harness = V2DriverHarness.create()) {
            harness.submit(
                            V2DriverHarness.source(_ -> output -> output.emit(Batch.stable(page).select(SelectedPositions.positionsList(new int[] {0, 2, 3}, 0, 3)))),
                            ImmutableList.of(SecurityBarrierOperator.createOperatorFactory(1, new PlanNodeId("barrier"))),
                            V2DriverHarness.sink(2, _ -> batch -> {
                                for (int channel = 0; channel < batch.channelCount(); channel++) {
                                    // Would read the rows from the blocks of the reader, which has all rows
                                    assertThat(batch.unselectedPositions(ImmutableList.of(channel))).isNull();
                                }
                                DictionaryBlock visible = (DictionaryBlock) batch.block(1);
                                assertThat(visible.getDictionary().getPositionCount()).isEqualTo(2);
                                // The next operator drops a row as well
                                results.add(TestingBatches.copy(batch.select(SelectedPositions.positionsRange(1, 2))));
                                return true;
                            }))
                    .awaitSuccess();
            assertThat(harness.task().getMemoryReservation().toBytes()).isZero();
        }
        assertThat(results).singleElement()
                .satisfies(result -> assertPageEquals(TYPES, result, new Page(createLongsBlock(2, 3), createStringsBlock("a", "b"))));
    }

    @Test
    void testBlocksHoldNoOtherValues()
    {
        ArrayType array = new ArrayType(VARCHAR);
        RowType row = RowType.anonymousRow(BIGINT, VARCHAR);
        ValueBlock arrays = ArrayBlock.fromElementBlock(3, Optional.empty(), new int[] {0, 1, 2, 4}, VALUES);
        ValueBlock rows = RowBlock.fromFieldBlocks(3, new Block[] {createLongsBlock(1, 2, 3), SELECTED});

        assertNothingHidden(VARCHAR, VALUES.getRegion(2, 2));
        assertNothingHidden(VARCHAR, SELECTED);
        assertNothingHidden(VARCHAR, SELECTED.getRegion(1, 1));
        assertNothingHidden(VARCHAR, RunLengthEncodedBlock.create(VALUES.getRegion(0, 1), 5));
        // Arrays and rows whose own blocks are views
        assertNothingHidden(array, DictionaryBlock.create(2, arrays, new int[] {2, 0}));
        assertNothingHidden(array, arrays.getRegion(2, 1));
        assertNothingHidden(array, ArrayBlock.fromElementBlock(2, Optional.empty(), new int[] {0, 1, 3}, SELECTED));
        assertNothingHidden(row, rows);
        assertNothingHidden(row, DictionaryBlock.create(2, rows, new int[] {2, 0}));
        assertNothingHidden(row, RunLengthEncodedBlock.create(rows.getRegion(1, 1), 4));
    }

    private static void assertNothingHidden(Type type, Block block)
    {
        assertThat(holdsHiddenValue(block)).isTrue();
        Block actual = withoutOtherValues(block);
        assertBlockEquals(type, actual, block);
        assertThat(holdsHiddenValue(actual)).isFalse();
    }

    private static boolean holdsHiddenValue(Block block)
    {
        return switch (block) {
            case DictionaryBlock dictionary -> holdsHiddenValue(dictionary.getDictionary());
            case RunLengthEncodedBlock run -> holdsHiddenValue(run.getValue());
            case VariableWidthBlock strings -> strings.getRawSlice().toString(UTF_8).contains("hidden");
            case ArrayBlock arrays -> holdsHiddenValue(arrays.getRawElementBlock());
            case RowBlock rows -> rows.getFieldBlocks().stream().anyMatch(TestV2SecurityBarrierOperator::holdsHiddenValue);
            default -> false;
        };
    }
}
