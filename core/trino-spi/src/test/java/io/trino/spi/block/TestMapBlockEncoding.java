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
package io.trino.spi.block;

import com.google.common.collect.ImmutableMap;
import io.trino.spi.type.MapType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;

import java.util.Map;
import java.util.Random;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;

final class TestMapBlockEncoding
        extends BaseBlockEncodingTest<Map<String, Long>>
{
    private static final MapType MAP_TYPE = new MapType(VARCHAR, BIGINT, new TypeOperators());

    @Override
    protected Type getType()
    {
        return MAP_TYPE;
    }

    @Override
    protected void write(BlockBuilder blockBuilder, Map<String, Long> value)
    {
        ((MapBlockBuilder) blockBuilder).buildEntry((keyBuilder, valueBuilder) -> {
            for (Map.Entry<String, Long> entry : value.entrySet()) {
                VARCHAR.writeString(keyBuilder, entry.getKey());
                BIGINT.writeLong(valueBuilder, entry.getValue());
            }
        });
    }

    @Override
    protected Map<String, Long> randomValue(Random random)
    {
        ImmutableMap.Builder<String, Long> value = ImmutableMap.builder();
        int size = random.nextInt(5);
        for (int i = 0; i < size; i++) {
            value.put("key" + i, random.nextLong());
        }
        return value.buildOrThrow();
    }
}
