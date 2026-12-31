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
package io.trino.plugin.deltalake.cache;

import io.trino.filesystem.Location;
import io.trino.filesystem.memory.MemoryFileSystem;
import io.trino.plugin.deltalake.DeltaLakeConfig;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class TestDeltaLakeCacheKeyProvider
{
    private final DeltaLakeCacheKeyProvider provider = new DeltaLakeCacheKeyProvider(new DeltaLakeConfig());

    @Test
    void testTransactionLogLengthNotRemembered()
    {
        assertThat(canRememberLength("memory:///schema/table/_delta_log/00000000000000000000.json")).isFalse();
        // A table at the root of the file system, like one at the root of a bucket
        assertThat(canRememberLength("memory:///_delta_log/00000000000000000000.json")).isFalse();
        // A file in a directory nested under the log
        assertThat(canRememberLength("memory:///schema/table/_delta_log/_sidecars/x.parquet")).isFalse();

        assertThat(canRememberLength("memory:///schema/table/part-00000.parquet")).isTrue();
        assertThat(canRememberLength("memory:///part-00000.parquet")).isTrue();
        // A directory whose name only ends like the log's
        assertThat(canRememberLength("memory:///schema/table/my_delta_log/x.parquet")).isTrue();
    }

    private boolean canRememberLength(String location)
    {
        return provider.canRememberLength(new MemoryFileSystem().newInputFile(Location.of(location)));
    }
}
