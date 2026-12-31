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
package io.trino.plugin.hive;

import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.LongArrayBlock;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static io.trino.spi.block.RowBlock.fromFieldBlocks;
import static org.assertj.core.api.Assertions.assertThat;

final class TestHiveUpdateBucketFunction
{
    @Test
    void testIgnoreStatementId()
    {
        HiveUpdateBucketFunction function = new HiveUpdateBucketFunction(4);
        Page page = new Page(fromFieldBlocks(3, new Block[] {
                new LongArrayBlock(3, Optional.empty(), new long[] {7, 7, 7}),
                new IntArrayBlock(3, Optional.empty(), new int[] {0x20010000, 0x20010003, 0x20020003}),
                new LongArrayBlock(3, Optional.empty(), new long[] {10, 11, 12}),
        }));
        assertThat(function.getBucket(page, 0)).isEqualTo(1);
        assertThat(function.getBucket(page, 1)).isEqualTo(1);
        assertThat(function.getBucket(page, 2)).isEqualTo(2);
    }
}
