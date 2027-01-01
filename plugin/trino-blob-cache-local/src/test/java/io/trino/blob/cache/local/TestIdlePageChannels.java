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
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;

final class TestIdlePageChannels
{
    @Test
    void testExclusiveReuseAndEviction(@TempDir Path directory)
            throws IOException
    {
        IdlePageChannels channels = new IdlePageChannels(2, new DiskStats());
        PageId first = new PageId(0, 0, 0);
        PageId second = first.withIndex(1);
        PageId third = first.withIndex(2);
        Path path = Files.createFile(directory.resolve("page"));
        try (FileChannel a = FileChannel.open(path);
                FileChannel b = FileChannel.open(path);
                FileChannel c = FileChannel.open(path);
                FileChannel duplicate = FileChannel.open(path)) {
            long generation = channels.generation();
            channels.release(first, a, generation);
            channels.release(second, b, generation);
            assertThat(channels.take(first)).isSameAs(a);
            assertThat(channels.take(first)).isNull();
            channels.release(first, a, generation);
            channels.release(first, duplicate, generation);
            assertThat(duplicate.isOpen()).isFalse();
            channels.release(third, c, generation);
            assertThat(b.isOpen()).isFalse();
            assertThat(channels.take(second)).isNull();
            channels.invalidate(first);
            assertThat(a.isOpen()).isFalse();
            assertThat(c.isOpen()).isTrue();
            channels.close();
            assertThat(c.isOpen()).isFalse();
        }
    }

    @Test
    void testLateReturns(@TempDir Path directory)
            throws IOException
    {
        IdlePageChannels channels = new IdlePageChannels(1, new DiskStats());
        PageId page = new PageId(0, 0, 0);
        Path path = Files.createFile(directory.resolve("page"));
        try (FileChannel first = FileChannel.open(path);
                FileChannel second = FileChannel.open(path)) {
            long generation = channels.generation();
            channels.release(page, first, generation);
            assertThat(channels.take(page)).isSameAs(first);
            channels.invalidate(page);
            assertThat(first.isOpen()).isTrue();
            channels.release(page, first, generation);
            assertThat(first.isOpen()).isFalse();
            assertThat(channels.take(page)).isNull();

            channels.close();
            channels.release(page, second, channels.generation());
            assertThat(second.isOpen()).isFalse();
        }
    }
}
