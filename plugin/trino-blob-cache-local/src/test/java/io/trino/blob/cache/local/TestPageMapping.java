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
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.lang.foreign.MemorySegment;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;

final class TestPageMapping
{
    @Test
    void testUnavailableMapping(@TempDir Path directory)
            throws IOException
    {
        PageMapping mapping = new PageMapping(new DiskStats(), AccessSketch.load(directory.resolve("sketch"), 16));
        PageId page = new PageId(0, 0, 0);
        Path path = directory.resolve("page");
        assertThat(mapping.tryAcquire(page, () -> path, 2)).isFalse();
        assertThat(mapping.tryAcquire(page, () -> path, 2)).isFalse();
        Files.write(path, new byte[] {1});
        assertThat(mapping.tryAcquire(page, () -> path, 2)).isFalse();
        assertThat(mapping.tryAcquire(page, () -> path, 2)).isFalse();
        assertThat(Files.size(path)).isOne();

        Files.write(path, new byte[] {1, 2});
        assertThat(mapping.tryAcquire(page, () -> path, 2)).isFalse();
        assertThat(mapping.tryAcquire(page, () -> path, 2)).isTrue();
        MemorySegment view = MemorySegment.ofBuffer(mapping.buffer());
        mapping.release();
        assertThat(view.scope().isAlive()).isTrue();
        mapping.close();
        assertThat(view.scope().isAlive()).isFalse();
    }

    @Test
    void testPinnedMapping(@TempDir Path directory)
            throws IOException
    {
        Path first = Files.write(directory.resolve("first"), new byte[] {1});
        Path second = Files.write(directory.resolve("second"), new byte[] {2});
        PageId firstPage = new PageId(0, 0, 0);
        PageId secondPage = firstPage.withIndex(1);
        PageMapping mapping = new PageMapping(new DiskStats(), AccessSketch.load(directory.resolve("sketch"), 16));
        assertThat(mapping.tryAcquire(firstPage, () -> first, 1)).isFalse();
        assertThat(mapping.tryAcquire(firstPage, () -> first, 1)).isTrue();
        assertThat(mapping.tryAcquire(firstPage, () -> first, 1)).isTrue();
        MemorySegment firstView = MemorySegment.ofBuffer(mapping.buffer());
        assertThat(firstView.isReadOnly()).isTrue();

        mapping.invalidate(firstPage);
        assertThat(mapping.tryAcquire(firstPage, () -> first, 1)).isFalse();
        mapping.release();
        // Another page cannot replace the invalidated mapping while its last reader is active.
        assertThat(mapping.tryAcquire(secondPage, () -> second, 1)).isFalse();
        assertThat(mapping.tryAcquire(secondPage, () -> second, 1)).isFalse();
        assertThat(mapping.buffer().get(0)).isEqualTo((byte) 1);
        mapping.release();
        assertThat(firstView.scope().isAlive()).isFalse();

        assertThat(mapping.tryAcquire(secondPage, () -> second, 1)).isTrue();
        MemorySegment secondView = MemorySegment.ofBuffer(mapping.buffer());
        mapping.close();
        assertThat(mapping.tryAcquire(secondPage, () -> second, 1)).isFalse();
        assertThat(mapping.buffer().get(0)).isEqualTo((byte) 2);
        mapping.release();
        assertThat(secondView.scope().isAlive()).isFalse();
    }
}
