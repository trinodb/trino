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
import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;

final class TestAccessSketch
{
    private static final long CAPACITY = 100_000;

    @TempDir
    private Path directory;

    @Test
    void testPopularPagesStandOut()
            throws IOException
    {
        AccessSketch sketch = load(CAPACITY);
        for (int page = 0; page < CAPACITY / 10; page++) {
            for (int i = 0; i < 20; i++) {
                sketch.recordAccess(hash(page));
            }
        }
        for (int page = 0; page < CAPACITY / 10; page++) {
            // Saturates rather than overflowing into the neighboring counters
            assertThat(sketch.accesses(hash(page))).isEqualTo(15);
        }
        int falselyPopular = 0;
        for (long page = CAPACITY; page < 2 * CAPACITY; page++) {
            if (sketch.accesses(hash(page)) > 0) {
                falselyPopular++;
            }
        }
        assertThat(falselyPopular).isLessThan((int) (CAPACITY / 50));
    }

    @Test
    void testAging()
            throws IOException
    {
        AccessSketch sketch = load(CAPACITY);
        long abandonedPage = hash(1);
        for (int i = 0; i < 15; i++) {
            sketch.recordAccess(abandonedPage);
        }
        sketch.ageIfNeeded();
        assertThat(sketch.accesses(abandonedPage)).isEqualTo(15);

        long popularPage = hash(2);
        for (int expected : new int[] {7, 3, 1, 0}) {
            // More than enough accesses for any sketch of this capacity to age
            for (int i = 0; i < 10 * CAPACITY; i++) {
                sketch.recordAccess(popularPage);
            }
            sketch.ageIfNeeded();
            assertThat(sketch.accesses(abandonedPage)).isEqualTo(expected);
        }
    }

    @Test
    void testPersistence()
            throws IOException
    {
        AccessSketch sketch = load(CAPACITY);
        sketch.recordAccess(hash(1));
        sketch.save(directory.resolve("tmp"), file());
        assertThat(load(CAPACITY).accesses(hash(1))).isEqualTo(1);

        // The counts are meaningless for another capacity
        assertThat(load(CAPACITY * 10).accesses(hash(1))).isEqualTo(0);

        byte[] content = Files.readAllBytes(file());
        content[content.length / 2] ^= 1;
        Files.write(file(), content);
        assertThat(load(CAPACITY).accesses(hash(1))).isEqualTo(0);

        Files.write(file(), new byte[10]);
        assertThat(load(CAPACITY).accesses(hash(1))).isEqualTo(0);
    }

    private AccessSketch load(long capacity)
            throws IOException
    {
        return AccessSketch.load(file(), capacity);
    }

    private Path file()
    {
        return directory.resolve("sketch");
    }

    private static long hash(long page)
    {
        return new PageId(1, 2, page).hash();
    }
}
