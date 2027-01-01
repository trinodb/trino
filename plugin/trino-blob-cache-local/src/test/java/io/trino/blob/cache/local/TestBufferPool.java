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
package io.trino.blob.cache.local;

import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

final class TestBufferPool
{
    @Test
    void testDirectMemoryIsLimited()
    {
        BufferPool pool = new BufferPool(100);
        Set<ByteBuffer> allDirectBuffers = Collections.newSetFromMap(new IdentityHashMap<>());
        for (int round = 0; round < 3; round++) {
            List<ByteBuffer> taken = new ArrayList<>();
            for (int i = 0; i < 300; i++) {
                taken.add(pool.take(10));
            }
            Set<ByteBuffer> distinct = Collections.newSetFromMap(new IdentityHashMap<>());
            distinct.addAll(taken);
            assertThat(distinct).hasSize(300);

            taken.stream().filter(ByteBuffer::isDirect).forEach(allDirectBuffers::add);
            assertThat(taken).filteredOn(ByteBuffer::isDirect)
                    .hasSize(256)
                    .allMatch(buffer -> buffer.capacity() == 100);
            assertThat(taken).filteredOn(buffer -> !buffer.isDirect())
                    .allMatch(buffer -> buffer.capacity() == 10);

            // All direct buffers are checked out, so even a large transfer must use a heap buffer.
            ByteBuffer fallback = pool.take(Long.MAX_VALUE);
            assertThat(fallback.isDirect()).isFalse();
            assertThat(fallback.capacity()).isEqualTo(100);
            taken.forEach(pool::release);
        }
        // All of them were used again
        assertThat(allDirectBuffers).hasSize(256);
    }
}
