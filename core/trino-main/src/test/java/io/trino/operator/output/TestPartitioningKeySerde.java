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
package io.trino.operator.output;

import com.google.common.collect.ImmutableList;
import io.airlift.slice.Slice;
import io.trino.spi.Page;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.type.Type;
import org.junit.jupiter.api.Test;

import java.util.List;

import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.metadata.InternalBlockEncodingSerde.TESTING_BLOCK_ENCODING_SERDE;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static org.assertj.core.api.Assertions.assertThat;

final class TestPartitioningKeySerde
{
    private static final List<Type> TYPES = ImmutableList.of(VARCHAR, BIGINT);
    private static final PartitioningKeySerde SERDE = new PartitioningKeySerde(TYPES, TESTING_BLOCK_ENCODING_SERDE);

    @Test
    void testSameBytesForEveryLayout()
    {
        Slice key = SERDE.encode(new Page(createStringsBlock("other", "hot", "more"), createLongsBlock(1L, null, 3L)), 1);
        Slice encodedKey = SERDE.encode(
                new Page(
                        DictionaryBlock.create(4, createStringsBlock("a", "b", "hot"), new int[] {0, 1, 0, 2}),
                        RunLengthEncodedBlock.create(createLongsBlock((Long) null), 4)),
                3);
        assertThat(encodedKey).isEqualTo(key);

        Page decoded = SERDE.decode(key);
        assertThat(decoded.getPositionCount()).isEqualTo(1);
        assertThat(VARCHAR.getObjectValue(decoded.getBlock(0), 0)).isEqualTo("hot");
        assertThat(decoded.getBlock(1).isNull(0)).isTrue();
    }
}
