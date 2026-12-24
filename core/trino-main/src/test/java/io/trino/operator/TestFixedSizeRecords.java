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

import org.junit.jupiter.api.Test;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.Arrays;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Set;

import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOfByteArray;
import static io.airlift.slice.SizeOf.sizeOfObjectArray;
import static io.trino.operator.FixedSizeRecords.MAX_SLAB_BYTES;
import static java.nio.ByteOrder.LITTLE_ENDIAN;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestFixedSizeRecords
{
    private static final int G1_HUMONGOUS_LIMIT = 512 * 1024;
    private static final int INSTANCE_SIZE = instanceSize(FixedSizeRecords.class);
    private static final VarHandle INT_HANDLE = MethodHandles.byteArrayViewVarHandle(int[].class, LITTLE_ENDIAN);

    @Test
    public void testFixedSizeRecords()
    {
        assertThat(sizeOfByteArray(MAX_SLAB_BYTES)).isLessThan(G1_HUMONGOUS_LIMIT);

        FixedSizeRecords records = new FixedSizeRecords(24);
        assertThat(records.retainedSizeInBytes()).isEqualTo(INSTANCE_SIZE);

        // slab 0 starts at 64 rows and grows by 1.5x, or to the rows needed, up to a full slab of 16,384 rows of 24
        // bytes; then full slabs follow
        int rowCount = 0;
        int[][] batches = {{10, 64}, {60, 96}, {40, 144}, {300, 410}, {40_000, 16_384}};
        for (int[] batch : batches) {
            int firstRow = records.appendRows(batch[0]);
            assertThat(firstRow).isEqualTo(rowCount);
            rowCount += batch[0];
            assertThat(records.slabs()[0].length).isEqualTo(batch[1] * 24);
            for (int row = firstRow; row < rowCount; row++) {
                INT_HANDLE.set(records.slab(row), records.offset(row), row);
            }
        }
        long slabBytes = 0;
        for (byte[] slab : records.slabs()) {
            if (slab != null) {
                assertThat(sizeOfByteArray(slab.length)).isLessThan(G1_HUMONGOUS_LIMIT);
                slabBytes += sizeOfByteArray(slab.length);
            }
        }
        assertThat(records.retainedSizeInBytes()).isEqualTo(INSTANCE_SIZE + slabBytes + sizeOfObjectArray(records.slabs().length));
        // rows copied when slab 0 grew kept their values
        for (int row = 0; row < rowCount; row++) {
            assertThat((int) INT_HANDLE.get(records.slab(row), records.offset(row))).isEqualTo(row);
        }

        records.release();
        assertThat(records.retainedSizeInBytes()).isEqualTo(INSTANCE_SIZE);
        assertThat(records.appendRows(1)).isZero();
        // slab 0 starts small again
        assertThat(records.slabs()[0].length).isEqualTo(64 * 24);
    }

    @Test
    public void testAppendRowCopyAndReleaseSlab()
    {
        // three slabs, of 16,384 rows each
        int rowCount = 40_000;
        FixedSizeRecords records = new FixedSizeRecords(24);
        for (int row = 0; row < rowCount; row++) {
            assertThat(records.appendRow()).isEqualTo(row);
            assertThat((int) INT_HANDLE.get(records.slab(row), records.offset(row))).isZero();
            INT_HANDLE.set(records.slab(row), records.offset(row), row);
        }

        FixedSizeRecords copy = records.copy();
        long retainedSize = records.retainedSizeInBytes();
        assertThat(copy.retainedSizeInBytes()).isEqualTo(retainedSize);
        assertThat(copy.appendRow()).isEqualTo(rowCount);
        assertThat(records.appendRow()).isEqualTo(rowCount);
        INT_HANDLE.set(copy.slab(rowCount), copy.offset(rowCount), -1);
        assertThat((int) INT_HANDLE.get(records.slab(rowCount), records.offset(rowCount))).isZero();

        records.releaseSlab(0);
        assertThat(records.slab(0)).isNull();
        assertThat(records.retainedSizeInBytes()).isEqualTo(retainedSize - sizeOfByteArray(16_384 * 24));
        assertThatThrownBy(() -> records.releaseSlab(0))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("slab already released: 0");
        // the array of slabs has room for a fourth one
        assertThat(records.slabs().length).isEqualTo(4);
        assertThatThrownBy(() -> records.releaseSlab(3))
                .isInstanceOf(IndexOutOfBoundsException.class);
        for (int row = 0; row < rowCount; row++) {
            if (row >= 16_384) {
                assertThat((int) INT_HANDLE.get(records.slab(row), records.offset(row))).isEqualTo(row);
            }
            assertThat((int) INT_HANDLE.get(copy.slab(row), copy.offset(row))).isEqualTo(row);
        }
    }

    @Test
    public void testBytesRequiredToAppend()
    {
        // record size, expected rows, then batches: slab 0 starts at the expected rows, at least 64, and then grows
        // by 1.5x into full slabs; one record larger than a slab gets a slab per row
        int[][] cases = {
                {24, 0, 10, 500, 40_000, 3},
                {24, 1000, 10, 2000, 16_384 * 3},
                {100, 100_000, 1, 1},
                {MAX_SLAB_BYTES + 8, 0, 1, 2, 3},
        };
        for (int[] testCase : cases) {
            int recordSize = testCase[0];
            int expectedRows = testCase[1];
            FixedSizeRecords records = new FixedSizeRecords(recordSize, expectedRows);
            for (int batch = 2; batch < testCase.length; batch++) {
                int count = testCase[batch];
                byte[][] slabsBefore = records.slabs();
                Set<byte[]> arraysBefore = Collections.newSetFromMap(new IdentityHashMap<>());
                arraysBefore.addAll(Arrays.asList(slabsBefore));
                long required = records.bytesRequiredToAppend(count);
                int firstRow = records.appendRows(count);
                assertThat(records.rowCount()).isEqualTo(firstRow + count);
                // exactly the arrays the append allocated
                long allocated = records.slabs() == slabsBefore ? 0 : sizeOfObjectArray(records.slabs().length);
                for (int slabIndex = 0; slabIndex < records.slabCount(); slabIndex++) {
                    byte[] slab = records.slabs()[slabIndex];
                    if (!arraysBefore.contains(slab)) {
                        allocated += sizeOfByteArray(slab.length);
                    }
                    if (recordSize <= MAX_SLAB_BYTES) {
                        assertThat(sizeOfByteArray(slab.length)).isLessThan(G1_HUMONGOUS_LIMIT);
                    }
                }
                assertThat(required).isEqualTo(allocated);
                if (batch == 2) {
                    assertThat(records.slabs()[0].length).isEqualTo(recordSize * Math.min(records.rowsPerSlab(), Math.max(64, Math.max(expectedRows, count))));
                }
            }
            assertThat(records.bytesRequiredToAppend(0)).isZero();
        }
    }

    @Test
    public void testFromSlabsAndUsedBytes()
    {
        FixedSizeRecords records = new FixedSizeRecords(24);
        int rowCount = 16_384 + 100;
        records.appendRows(rowCount);
        for (int row = 0; row < rowCount; row++) {
            INT_HANDLE.set(records.slab(row), records.offset(row), row);
        }
        assertThat(records.slabCount()).isEqualTo(2);
        assertThat(records.usedBytes(0)).isEqualTo(16_384 * 24);
        assertThat(records.usedBytes(1)).isEqualTo(100 * 24);
        assertThatThrownBy(() -> records.usedBytes(2)).isInstanceOf(IndexOutOfBoundsException.class);

        // the slabs written out raw and adopted again, at their lengths
        byte[][] copies = new byte[records.slabCount()][];
        long copiedBytes = sizeOfObjectArray(copies.length);
        for (int slabIndex = 0; slabIndex < copies.length; slabIndex++) {
            copies[slabIndex] = records.slabs()[slabIndex].clone();
            copiedBytes += sizeOfByteArray(copies[slabIndex].length);
        }
        FixedSizeRecords reloaded = FixedSizeRecords.fromSlabs(24, copies, rowCount);
        assertThat(reloaded.slabs()).isSameAs(copies);
        assertThat(reloaded.rowCount()).isEqualTo(rowCount);
        assertThat(reloaded.retainedSizeInBytes()).isEqualTo(INSTANCE_SIZE + copiedBytes);
        for (int row = 0; row < rowCount; row++) {
            assertThat((int) INT_HANDLE.get(reloaded.slab(row), reloaded.offset(row))).isEqualTo(row);
        }

        // appending goes on after the adopted rows, in the last slab and then in a new one
        assertThat(reloaded.appendRows(20_000)).isEqualTo(rowCount);
        assertThat(reloaded.slabCount()).isEqualTo(3);
        long retainedBytes = INSTANCE_SIZE + copiedBytes - sizeOfObjectArray(2) + sizeOfObjectArray(4) + sizeOfByteArray(16_384 * 24);
        assertThat(reloaded.retainedSizeInBytes()).isEqualTo(retainedBytes);
        for (int row = 0; row < rowCount; row++) {
            assertThat((int) INT_HANDLE.get(reloaded.slab(row), reloaded.offset(row))).isEqualTo(row);
        }

        // a single slab may hold just the rows, but every slab of several is full size
        FixedSizeRecords partial = FixedSizeRecords.fromSlabs(24, new byte[][] {new byte[3 * 24]}, 3);
        assertThat(partial.usedBytes(0)).isEqualTo(3 * 24);
        INT_HANDLE.set(partial.slab(2), partial.offset(2), 42);
        assertThat(partial.appendRows(10)).isEqualTo(3);
        assertThat((int) INT_HANDLE.get(partial.slab(2), partial.offset(2))).isEqualTo(42);
        assertThat(partial.retainedSizeInBytes()).isEqualTo(INSTANCE_SIZE + sizeOfObjectArray(1) + sizeOfByteArray(64 * 24));
        assertThat(FixedSizeRecords.fromSlabs(24, new byte[0][], 0).retainedSizeInBytes()).isEqualTo(INSTANCE_SIZE);
        assertThatThrownBy(() -> FixedSizeRecords.fromSlabs(24, new byte[][] {new byte[3 * 24]}, 4))
                .hasMessage("slab holds 3 rows, not 4");
        assertThatThrownBy(() -> FixedSizeRecords.fromSlabs(24, new byte[][] {new byte[24]}, 16_385))
                .hasMessage("1 slabs for 16385 rows, expected 2");
        assertThatThrownBy(() -> FixedSizeRecords.fromSlabs(24, new byte[][] {new byte[24], new byte[16_384 * 24]}, 16_385))
                .hasMessage("slab 0 is not full size");
    }
}
