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

import java.util.Arrays;
import java.util.List;

import static io.airlift.slice.SizeOf.sizeOfByteArray;
import static io.airlift.slice.SizeOf.sizeOfObjectArray;
import static io.trino.operator.AppendOnlyVariableWidthData.MAX_CHUNK_SIZE;
import static io.trino.operator.AppendOnlyVariableWidthData.MAX_PACKED_CHUNKS;
import static io.trino.operator.AppendOnlyVariableWidthData.PACKED_OFFSET_BITS;
import static io.trino.operator.AppendOnlyVariableWidthData.POINTER_SIZE;
import static io.trino.operator.AppendOnlyVariableWidthData.getChunkIndex;
import static io.trino.operator.AppendOnlyVariableWidthData.getChunkOffset;
import static io.trino.operator.AppendOnlyVariableWidthData.packedChunkIndex;
import static io.trino.operator.AppendOnlyVariableWidthData.packedOffset;
import static io.trino.operator.FixedSizeRecords.MAX_SLAB_BYTES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestAppendOnlyVariableWidthData
{
    @Test
    public void testAllocateAll()
    {
        // empty, small, chunk-filling and jumbo regions, so the regions open several chunks
        int[] sizes = {0, 5, 3000, 0, 70_000, 10 * 1024 * 1024, 1, 0, 600_000, 17};
        AppendOnlyVariableWidthData data = new AppendOnlyVariableWidthData();
        AppendOnlyVariableWidthData oneAtATime = new AppendOnlyVariableWidthData();
        byte[] pointer = new byte[POINTER_SIZE];
        // the output arrays are reused across calls, as the sort buffer reuses them across pages
        int[] chunkIndexes = new int[sizes.length];
        int[] chunkOffsets = new int[sizes.length];
        for (int round = 0; round < 3; round++) {
            Arrays.fill(chunkIndexes, -1);
            Arrays.fill(chunkOffsets, -1);
            data.allocateAll(sizes, sizes.length, chunkIndexes, chunkOffsets);
            for (int i = 0; i < sizes.length; i++) {
                // the regions are those that allocating one at a time gives
                byte[] chunk = oneAtATime.allocate(pointer, 0, sizes[i]);
                assertThat(chunkOffsets[i]).isEqualTo(getChunkOffset(pointer, 0));
                if (sizes[i] == 0) {
                    assertThat(chunkIndexes[i]).isZero();
                    assertThat(chunkOffsets[i]).isZero();
                }
                else {
                    assertThat(data.chunk(chunkIndexes[i]).length).isEqualTo(chunk.length);
                    assertThat(oneAtATime.chunk(chunkIndexes[i])).isSameAs(chunk);
                    // a region never straddles chunks
                    assertThat(chunkOffsets[i] + sizes[i]).isLessThanOrEqualTo(data.chunk(chunkIndexes[i]).length);
                }
            }
            assertThat(data.getRetainedSizeBytes()).isEqualTo(oneAtATime.getRetainedSizeBytes());
            assertThat(data.getFreeBytes()).isEqualTo(oneAtATime.getFreeBytes());
        }
    }

    @Test
    public void testRelease()
    {
        long emptyRetainedSize = new AppendOnlyVariableWidthData().getRetainedSizeBytes();
        AppendOnlyVariableWidthData data = new AppendOnlyVariableWidthData();
        byte[] pointer = new byte[POINTER_SIZE];
        for (int i = 0; i < 100; i++) {
            data.allocate(pointer, 0, 10_000);
        }
        assertThat(data.getRetainedSizeBytes()).isGreaterThan(100 * 10_000);

        data.release();
        assertThat(data.getRetainedSizeBytes()).isEqualTo(emptyRetainedSize);
        assertThat(data.getFreeBytes()).isZero();
        // allocation starts again at the first chunk
        byte[] chunk = data.allocate(pointer, 0, 10);
        assertThat(data.getChunk(pointer, 0)).isSameAs(chunk);
        assertThat(getChunkOffset(pointer, 0)).isZero();
        assertThat(data.getRetainedSizeBytes()).isGreaterThan(emptyRetainedSize);
        assertThat(data.getFreeBytes()).isZero();
    }

    @Test
    public void testMaxChunkSize()
    {
        // the default chunks grow to 8 MiB; a smaller max chunk caps them below the G1 humongous threshold, and a
        // value larger than the max gets an exact-size chunk of its own at offset 0
        for (AppendOnlyVariableWidthData data : List.of(new AppendOnlyVariableWidthData(), new AppendOnlyVariableWidthData(MAX_SLAB_BYTES, MAX_PACKED_CHUNKS))) {
            int maxChunkSize = data.maxPackedChunks() == 0 ? MAX_CHUNK_SIZE : MAX_SLAB_BYTES;
            byte[] pointer = new byte[POINTER_SIZE];
            for (int i = 0; i < 400; i++) {
                data.allocate(pointer, 0, 100_000);
            }
            int largest = 0;
            for (int chunkIndex = 0; chunkIndex < data.chunkCount(); chunkIndex++) {
                largest = Math.max(largest, data.chunk(chunkIndex).length);
            }
            assertThat(largest).isEqualTo(maxChunkSize);

            byte[] jumbo = data.allocate(pointer, 0, maxChunkSize + 1);
            assertThat(jumbo.length).isEqualTo(maxChunkSize + 1);
            assertThat(getChunkOffset(pointer, 0)).isZero();
            assertThat(data.chunk(getChunkIndex(pointer, 0))).isSameAs(jumbo);
            assertThat(data.allocate(pointer, 0, 10).length).isEqualTo(maxChunkSize);
        }
        assertThat(sizeOfByteArray(MAX_SLAB_BYTES)).isLessThan(512 * 1024);
        assertThat(1 << PACKED_OFFSET_BITS).isGreaterThanOrEqualTo(MAX_SLAB_BYTES);
        assertThatThrownBy(() -> new AppendOnlyVariableWidthData(MAX_CHUNK_SIZE, MAX_PACKED_CHUNKS))
                .hasMessageContaining("maxChunkSize (8388608) out of range");
    }

    @Test
    public void testPlanAppend()
    {
        // base size, value sizes: small values in a first chunk sized for the batch, values that need several chunks
        // and grow the chunk array, a first chunk that stops before a value that cannot share it, and jumbo values
        int[][] cases = {
                {0, 10, 20, 30},
                {8, 10_000, 10_000, 10_000},
                {0, 100, MAX_SLAB_BYTES},
                {0, 100, 600_000},
                {4, 0, 0},
                {0, 300_000, 300_000, 300_000, 300_000, 300_000, 300_000, 300_000, 300_000, 300_000, 300_000, 300_000, 300_000},
        };
        for (int[] testCase : cases) {
            int baseSize = testCase[0];
            int[] sizes = Arrays.copyOfRange(testCase, 1, testCase.length);
            AppendOnlyVariableWidthData data = new AppendOnlyVariableWidthData(MAX_SLAB_BYTES, MAX_PACKED_CHUNKS);
            for (int round = 0; round < 2; round++) {
                AppendOnlyVariableWidthData.AppendPlan plan = data.planAppend(sizes, baseSize, sizes.length);
                assertThat(plan.fitsPacked()).isTrue();
                long startSize = data.getRetainedSizeBytes();
                int startChunks = data.chunkCount();
                byte[][] chunksBefore = data.chunks();
                data.startFirstChunk(plan.firstChunkSize());
                // a replaced chunk array is still counted while the new one is allocated
                long peak = data.getRetainedSizeBytes() - startSize + replacedBytes(chunksBefore, data);
                for (int size : sizes) {
                    chunksBefore = data.chunks();
                    int pointer = data.allocatePacked(baseSize + size);
                    if (baseSize + size > 0) {
                        assertThat(packedOffset(pointer) + baseSize + size).isLessThanOrEqualTo(data.chunk(packedChunkIndex(pointer)).length);
                    }
                    peak = Math.max(peak, data.getRetainedSizeBytes() - startSize + replacedBytes(chunksBefore, data));
                }
                assertThat(plan.peakAdditionalBytes()).isEqualTo(peak);
                if (startChunks > 0 || sizes[0] + baseSize == 0) {
                    assertThat(plan.firstChunkSize()).isZero();
                }
            }
        }

        // the first chunk is what the small value alone starts, not a nearly empty max size chunk
        AppendOnlyVariableWidthData data = new AppendOnlyVariableWidthData(MAX_SLAB_BYTES, MAX_PACKED_CHUNKS);
        assertThat(data.planAppend(new int[] {100, MAX_SLAB_BYTES}, 0, 2).firstChunkSize()).isEqualTo(3_200);
        assertThat(data.planAppend(new int[] {100, 200}, 0, 2).firstChunkSize()).isEqualTo(3_200);
        assertThat(data.planAppend(new int[] {100_000, 100_000, 100_000}, 0, 3).firstChunkSize()).isEqualTo(MAX_SLAB_BYTES);
    }

    private static long replacedBytes(byte[][] chunksBefore, AppendOnlyVariableWidthData data)
    {
        return data.chunks() == chunksBefore ? 0 : sizeOfObjectArray(chunksBefore.length);
    }

    @Test
    public void testPackedPointerLimit()
    {
        int maxChunkSize = MAX_SLAB_BYTES;
        int jumboSize = maxChunkSize + 1024;
        AppendOnlyVariableWidthData data = new AppendOnlyVariableWidthData(maxChunkSize, 3);
        int[] pointers = {data.allocatePacked(10_000), data.allocatePacked(0), data.allocatePacked(jumboSize), data.allocatePacked(jumboSize)};
        assertThat(pointers).containsExactly(0, 0, 1 << PACKED_OFFSET_BITS, 2 << PACKED_OFFSET_BITS);
        assertThat(data.chunk(2).length).isEqualTo(jumboSize);
        assertThat(data.fitsPackedPointer()).isTrue();
        assertThat(data.planAppend(new int[] {1}, 0, 1).fitsPacked()).isFalse();

        // a packed allocation past the limit fails before allocating; wide pointers go on past it
        assertThatThrownBy(() -> data.allocatePacked(1))
                .hasMessage("packed variable width data exceeds 3 chunks");
        assertThatThrownBy(() -> data.ensureSpace(1, true))
                .hasMessage("packed variable width data exceeds 3 chunks");
        assertThat(data.chunkCount()).isEqualTo(3);
        byte[] pointer = new byte[POINTER_SIZE];
        data.allocate(pointer, 0, 1);
        assertThat(getChunkIndex(pointer, 0)).isEqualTo(3);
        assertThat(data.fitsPackedPointer()).isFalse();
        assertThat(data.planAppend(new int[] {1}, 0, 1).fitsPacked()).isFalse();
        assertThatThrownBy(() -> data.allocatePacked(1))
                .hasMessage("packed variable width data exceeds 3 chunks");

        // a writer that fills the open chunk itself commits the bytes it wrote
        byte[] chunk = data.ensureSpace(100, false);
        assertThat(chunk).isSameAs(data.chunk(3));
        data.advanceOpenChunk(data.openChunkOffset() + 100);
        assertThat(data.usedBytes(3)).isEqualTo(101);

        // the default instance hands out no packed pointers
        assertThatThrownBy(() -> new AppendOnlyVariableWidthData().allocatePacked(1))
                .hasMessage("packed variable width data exceeds 0 chunks");
    }

    @Test
    public void testFromChunks()
    {
        AppendOnlyVariableWidthData data = new AppendOnlyVariableWidthData(MAX_SLAB_BYTES, MAX_PACKED_CHUNKS);
        int[] pointers = new int[50];
        for (int i = 0; i < pointers.length; i++) {
            pointers[i] = data.allocatePacked(20_000);
            data.chunk(packedChunkIndex(pointers[i]))[packedOffset(pointers[i])] = (byte) i;
        }
        int chunkCount = data.chunkCount();
        int openChunkOffset = data.openChunkOffset();
        assertThat(data.usedBytes(chunkCount - 1)).isEqualTo(openChunkOffset);
        assertThat(data.usedBytes(0)).isEqualTo(data.chunk(0).length);

        // the chunks move to the adopter without a copy, and the pointers still read the same bytes
        byte[][] chunks = Arrays.copyOf(data.chunks(), chunkCount);
        data.release();
        assertThat(data.getRetainedSizeBytes()).isEqualTo(new AppendOnlyVariableWidthData().getRetainedSizeBytes());
        long chunkBytes = sizeOfObjectArray(chunkCount);
        for (byte[] chunk : chunks) {
            chunkBytes += sizeOfByteArray(chunk.length);
        }
        AppendOnlyVariableWidthData adopted = AppendOnlyVariableWidthData.fromChunks(chunks, openChunkOffset, MAX_SLAB_BYTES, MAX_PACKED_CHUNKS);
        assertThat(adopted.chunks()).isSameAs(chunks);
        assertThat(adopted.getRetainedSizeBytes()).isEqualTo(data.getRetainedSizeBytes() - sizeOfObjectArray(0) + chunkBytes);
        for (int i = 0; i < pointers.length; i++) {
            assertThat(adopted.chunk(packedChunkIndex(pointers[i]))[packedOffset(pointers[i])]).isEqualTo((byte) i);
        }
        // appending goes on in the open chunk
        int next = adopted.allocatePacked(10);
        assertThat(packedChunkIndex(next)).isEqualTo(chunkCount - 1);
        assertThat(packedOffset(next)).isEqualTo(openChunkOffset);
        // a caller writing into the open chunk cannot move the offset back or past the chunk
        assertThatThrownBy(() -> adopted.advanceOpenChunk(openChunkOffset))
                .hasMessage("newOffset %s out of range [%s, %s]", openChunkOffset, openChunkOffset + 10, chunks[chunkCount - 1].length);
        assertThatThrownBy(() -> adopted.advanceOpenChunk(chunks[chunkCount - 1].length + 1))
                .hasMessage("newOffset %s out of range [%s, %s]", chunks[chunkCount - 1].length + 1, openChunkOffset + 10, chunks[chunkCount - 1].length);

        assertThat(AppendOnlyVariableWidthData.fromChunks(new byte[0][], 0, MAX_SLAB_BYTES, MAX_PACKED_CHUNKS).getRetainedSizeBytes())
                .isEqualTo(new AppendOnlyVariableWidthData().getRetainedSizeBytes());
        assertThatThrownBy(() -> AppendOnlyVariableWidthData.fromChunks(new byte[][] {new byte[10]}, 11, MAX_SLAB_BYTES, MAX_PACKED_CHUNKS))
                .hasMessage("openChunkOffset 11 exceeds the last chunk length 10");
    }
}
