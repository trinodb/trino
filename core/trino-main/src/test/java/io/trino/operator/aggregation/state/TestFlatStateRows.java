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
package io.trino.operator.aggregation.state;

import io.trino.operator.FixedSizeRecords;
import org.junit.jupiter.api.Test;

import java.util.Arrays;

import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.trino.operator.aggregation.state.FlatStateRows.setBoolean;
import static io.trino.operator.aggregation.state.FlatStateRows.setDouble;
import static io.trino.operator.aggregation.state.FlatStateRows.setLong;
import static org.assertj.core.api.Assertions.assertThat;

public class TestFlatStateRows
{
    private static final int ROW_SIZE = 24;

    @Test
    public void testNewRowsStartFromInitialRow()
    {
        assertNewRowsStartFrom(initialRow());
        // an all-zero initial row skips filling the rows, which the records already zero
        assertNewRowsStartFrom(new byte[ROW_SIZE]);
    }

    private static void assertNewRowsStartFrom(byte[] initialRow)
    {
        FlatStateRows rows = new FlatStateRows(initialRow);
        int rowsPerSlab = rows.records().mask() + 1;

        // grow the first slab in steps, including a step that leaves zeroed rows past the groups in
        // the grown slab, then cross slab boundaries; each group is written as it appears
        int[] groupCounts = {1, 65, 70, rowsPerSlab - 1, rowsPerSlab + 1, 3 * rowsPerSlab + 1};
        int written = 0;
        for (int groupCount : groupCounts) {
            rows.ensureCapacity(groupCount);
            assertThat(rows.rowCount()).isEqualTo(groupCount);
            for (; written < groupCount; written++) {
                assertRow(rows, written, initialRow);
                writeRow(rows, written, written, written * 0.5, written % 3 == 0);
            }
        }
        assertThat(rows.records().slabs().length).isGreaterThanOrEqualTo(4);

        // rows already written keep their values as the first slab grows and slabs are added
        for (int groupId = 0; groupId < written; groupId++) {
            assertRow(rows, groupId, row(groupId, groupId * 0.5, groupId % 3 == 0));
        }
    }

    @Test
    public void testRetainedSize()
    {
        byte[] initialRow = initialRow();
        FlatStateRows rows = new FlatStateRows(initialRow);
        // the rows count themselves and their template row as well as the records
        assertThat(rows.retainedSizeInBytes()).isEqualTo(instanceSize(FlatStateRows.class) + instanceSize(FixedSizeRecords.class) + sizeOf(initialRow));

        rows.ensureCapacity(10);
        long retainedSize = rows.retainedSizeInBytes();
        assertThat(retainedSize).isPositive();

        // ensuring capacity already held does not add rows or allocate
        rows.ensureCapacity(5);
        assertThat(rows.rowCount()).isEqualTo(10);
        assertThat(rows.retainedSizeInBytes()).isEqualTo(retainedSize);

        rows.ensureCapacity(2 * (rows.records().mask() + 1) + 1);
        assertThat(rows.retainedSizeInBytes()).isGreaterThan(retainedSize);
    }

    private static byte[] initialRow()
    {
        return row(42, -1.5, true);
    }

    // a long, a double, and a boolean, then unused bytes that stay zero
    private static byte[] row(long longValue, double doubleValue, boolean booleanValue)
    {
        byte[] row = new byte[ROW_SIZE];
        setLong(row, 0, longValue);
        setDouble(row, 8, doubleValue);
        setBoolean(row, 16, booleanValue);
        return row;
    }

    private static void writeRow(FlatStateRows rows, int groupId, long longValue, double doubleValue, boolean booleanValue)
    {
        FixedSizeRecords records = rows.records();
        byte[] slab = records.slab(groupId);
        int offset = records.offset(groupId);
        setLong(slab, offset, longValue);
        setDouble(slab, offset + 8, doubleValue);
        setBoolean(slab, offset + 16, booleanValue);
    }

    private static void assertRow(FlatStateRows rows, int groupId, byte[] expectedRow)
    {
        FixedSizeRecords records = rows.records();
        byte[] slab = records.slab(groupId);
        int offset = records.offset(groupId);
        assertThat(Arrays.equals(slab, offset, offset + ROW_SIZE, expectedRow, 0, expectedRow.length))
                .as("row of group %s", groupId)
                .isTrue();
    }
}
