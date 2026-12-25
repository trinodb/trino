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
}
