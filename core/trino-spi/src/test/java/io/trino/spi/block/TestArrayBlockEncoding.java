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

import com.google.common.collect.ImmutableList;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.Type;

import java.util.List;
import java.util.Random;

import static io.trino.spi.type.BigintType.BIGINT;

final class TestArrayBlockEncoding
        extends BaseBlockEncodingTest<List<Long>>
{
    private static final ArrayType ARRAY_TYPE = new ArrayType(BIGINT);

    @Override
    protected Type getType()
    {
        return ARRAY_TYPE;
    }

    @Override
    protected void write(BlockBuilder blockBuilder, List<Long> value)
    {
        ((ArrayBlockBuilder) blockBuilder).buildEntry(elementBuilder -> {
            for (long element : value) {
                BIGINT.writeLong(elementBuilder, element);
            }
        });
    }

    @Override
    protected List<Long> randomValue(Random random)
    {
        ImmutableList.Builder<Long> value = ImmutableList.builder();
        int size = random.nextInt(5);
        for (int i = 0; i < size; i++) {
            value.add(random.nextLong());
        }
        return value.build();
    }
}
