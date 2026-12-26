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

import io.trino.spi.Page;
import io.trino.spi.type.Type;
import io.trino.type.BlockTypeOperators;
import io.trino.type.BlockTypeOperators.BlockPositionHashCode;
import io.trino.type.BlockTypeOperators.BlockPositionIsIdentical;

import java.util.List;

/**
 * Hashes and compares the partitioning arguments of a row as one key, in which a null is a value like any other.
 */
final class PartitioningKeyOperators
{
    private final BlockPositionHashCode[] hashCodeOperators;
    private final BlockPositionIsIdentical[] identicalOperators;

    PartitioningKeyOperators(List<Type> types, BlockTypeOperators blockTypeOperators)
    {
        hashCodeOperators = types.stream()
                .map(blockTypeOperators::getHashCodeOperator)
                .toArray(BlockPositionHashCode[]::new);
        identicalOperators = types.stream()
                .map(blockTypeOperators::getIdenticalOperator)
                .toArray(BlockPositionIsIdentical[]::new);
    }

    long hashCode(Page arguments, int position)
    {
        long result = 0;
        for (int channel = 0; channel < hashCodeOperators.length; channel++) {
            result = 31 * result + hashCodeOperators[channel].hashCodeNullSafe(arguments.getBlock(channel), position);
        }
        return result;
    }

    boolean isIdentical(Page left, int leftPosition, Page right, int rightPosition)
    {
        for (int channel = 0; channel < identicalOperators.length; channel++) {
            if (!identicalOperators[channel].isIdentical(left.getBlock(channel), leftPosition, right.getBlock(channel), rightPosition)) {
                return false;
            }
        }
        return true;
    }
}
