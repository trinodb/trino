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
package io.trino.operator.scalar;

import com.google.common.collect.ImmutableList;
import io.trino.spi.block.ArrayBlock;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.type.ArrayType;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;

import static io.trino.block.BlockAssertions.assertBlockEquals;
import static io.trino.block.BlockAssertions.createArrayBigintBlock;
import static io.trino.spi.function.SelectedPositions.positionsList;
import static io.trino.spi.function.SelectedPositions.positionsRange;
import static io.trino.spi.type.BigintType.BIGINT;
import static org.assertj.core.api.Assertions.assertThat;

public class TestArrayReverseFunction
{
    private static final ArrayType ARRAY_TYPE = new ArrayType(BIGINT);

    @Test
    public void testColumnarProjection()
    {
        ArrayBlock input = arrays(ImmutableList.of(1L, 2L, 3L), null, ImmutableList.of(), ImmutableList.of(4L, 5L));
        Block result = ArrayReverseFunction.reverseColumnar(positionsRange(0, 4), input);

        assertBlockEquals(ARRAY_TYPE, result, arrays(ImmutableList.of(3L, 2L, 1L), null, ImmutableList.of(), ImmutableList.of(5L, 4L)));
        assertThat(result).isInstanceOf(ArrayBlock.class);
        ArrayBlock resultArray = (ArrayBlock) result;
        assertThat(resultArray.getElementsBlock()).isInstanceOf(DictionaryBlock.class);
        assertThat(resultArray.getRawOffsets()).isSameAs(input.getRawOffsets());
        assertThat(resultArray.getRawValueIsValid()).isSameAs(input.getRawValueIsValid());
    }

    @Test
    public void testColumnarProjectionSelectedPositions()
    {
        ArrayBlock input = arrays(ImmutableList.of(1L, 2L, 3L), null, ImmutableList.of(6L), ImmutableList.of(4L, 5L));
        Block result = ArrayReverseFunction.reverseColumnar(positionsList(new int[] {3, 1, 0}, 0, 3), input);

        assertBlockEquals(ARRAY_TYPE, result, arrays(ImmutableList.of(5L, 4L), null, ImmutableList.of(3L, 2L, 1L)));
        // the unselected array is not reversed
        assertThat(((ArrayBlock) result).getElementsBlock().getPositionCount()).isEqualTo(5);

        // encoded inputs are resolved only for the selected positions
        Block dictionary = DictionaryBlock.create(4, input, new int[] {3, 2, 1, 0});
        Block dictionaryResult = ArrayReverseFunction.reverseColumnar(positionsList(new int[] {0, 2}, 0, 2), dictionary);
        assertBlockEquals(ARRAY_TYPE, dictionaryResult, arrays(ImmutableList.of(5L, 4L), null));

        Block rle = RunLengthEncodedBlock.create(input.getSingleValueBlock(0), 3);
        Block rleResult = ArrayReverseFunction.reverseColumnar(positionsRange(0, 3), rle);
        assertBlockEquals(ARRAY_TYPE, rleResult, arrays(ImmutableList.of(3L, 2L, 1L), ImmutableList.of(3L, 2L, 1L), ImmutableList.of(3L, 2L, 1L)));
    }

    @SafeVarargs
    private static ArrayBlock arrays(List<Long>... values)
    {
        return (ArrayBlock) createArrayBigintBlock(Arrays.asList(values));
    }
}
