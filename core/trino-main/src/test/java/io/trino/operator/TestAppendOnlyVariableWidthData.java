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

import com.google.common.base.VerifyException;
import org.junit.jupiter.api.Test;

import java.util.Arrays;

import static io.airlift.slice.SizeOf.sizeOfByteArray;
import static io.trino.operator.AppendOnlyVariableWidthData.MAX_CHUNK_SIZE;
import static io.trino.operator.AppendOnlyVariableWidthData.POINTER_SIZE;
import static io.trino.operator.AppendOnlyVariableWidthData.getChunkOffset;
import static java.lang.Math.max;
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
    public void testFreeChunksBefore()
    {
        AppendOnlyVariableWidthData data = new AppendOnlyVariableWidthData();
        long emptyRetainedSize = data.getRetainedSizeBytes();
        assertThat(data.openChunkIndex()).isZero();
        data.freeChunksBefore(0);
        assertThat(data.getRetainedSizeBytes()).isEqualTo(emptyRetainedSize);
        assertThatThrownBy(() -> data.freeChunksBefore(1)).isInstanceOf(VerifyException.class);

        // each region is as large as a chunk can be, and so has its own
        byte[] pointer = new byte[POINTER_SIZE];
        for (int chunkIndex = 0; chunkIndex < 4; chunkIndex++) {
            data.allocate(pointer, 0, MAX_CHUNK_SIZE);
            assertThat(data.openChunkIndex()).isEqualTo(chunkIndex);
        }
        long retainedSize = data.getRetainedSizeBytes();
        assertThatThrownBy(() -> data.freeChunksBefore(-1)).isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> data.freeChunksBefore(4)).isInstanceOf(IndexOutOfBoundsException.class);
        assertThat(data.getRetainedSizeBytes()).isEqualTo(retainedSize);

        // the open chunk is always kept, and chunks that are free already are not counted again
        int freedChunks = 0;
        for (int chunkIndex : new int[] {0, 2, 2, 1, 3, 3}) {
            data.freeChunksBefore(chunkIndex);
            freedChunks = max(freedChunks, chunkIndex);
            assertThat(data.getRetainedSizeBytes()).isEqualTo(retainedSize - freedChunks * sizeOfByteArray(MAX_CHUNK_SIZE));
        }
        assertThat(data.openChunkIndex()).isEqualTo(3);
        assertThat(data.getChunk(pointer, 0)).hasSize(MAX_CHUNK_SIZE);
    }
}
