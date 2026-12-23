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
package io.trino.operator;

import com.google.common.primitives.Ints;
import io.trino.spi.Page;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.connector.SortOrder;
import io.trino.spi.function.InvocationConvention;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import jakarta.annotation.Nullable;

import java.lang.invoke.MethodHandle;
import java.util.List;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Throwables.throwIfUnchecked;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.BLOCK_POSITION;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.BLOCK_POSITION_NOT_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.InvocationConvention.simpleConvention;
import static java.util.Objects.requireNonNull;

public class SimplePageWithPositionComparator
        implements PageWithPositionComparator
{
    private static final InvocationConvention INVOCATION_CONVENTION = simpleConvention(FAIL_ON_NULL, BLOCK_POSITION, BLOCK_POSITION);
    private static final InvocationConvention PREFIX_INVOCATION_CONVENTION = simpleConvention(FAIL_ON_NULL, BLOCK_POSITION_NOT_NULL);

    private final int[] sortChannels;
    private final MethodHandle[] orderingOperators;
    // null when the first sort channel does not support sort key prefixes
    @Nullable
    private final MethodHandle prefixOperator;
    private final long nullPrefix;
    private final long prefixXorMask;

    public SimplePageWithPositionComparator(List<Type> sortTypes, List<Integer> sortChannels, List<SortOrder> sortOrders, TypeOperators typeOperators)
    {
        requireNonNull(sortChannels, "sortChannels is null");
        requireNonNull(sortTypes, "sortTypes is null");
        requireNonNull(sortOrders, "sortOrders is null");
        checkArgument(sortTypes.size() == sortChannels.size(), "sortTypes and sortChannels must be the same size");
        checkArgument(sortTypes.size() == sortOrders.size(), "sortTypes and sortOrders must be the same size");
        this.sortChannels = Ints.toArray(sortChannels);
        this.orderingOperators = new MethodHandle[this.sortChannels.length];
        for (int index = 0; index < this.sortChannels.length; index++) {
            Type type = sortTypes.get(index);
            SortOrder sortOrder = sortOrders.get(index);
            orderingOperators[index] = typeOperators.getOrderingOperator(type, sortOrder, INVOCATION_CONVENTION);
        }
        if (!sortTypes.isEmpty() && typeOperators.isSortKeyPrefixSupported(sortTypes.getFirst())) {
            SortOrder sortOrder = sortOrders.getFirst();
            this.prefixOperator = typeOperators.getSortKeyPrefixOperator(sortTypes.getFirst(), sortOrder, PREFIX_INVOCATION_CONVENTION);
            this.nullPrefix = nullSortKeyPrefix(sortOrder);
            this.prefixXorMask = sortKeyPrefixXorMask(sortOrder);
        }
        else {
            this.prefixOperator = null;
            this.nullPrefix = 0;
            this.prefixXorMask = 0;
        }
    }

    public static long nullSortKeyPrefix(SortOrder sortOrder)
    {
        return sortOrder.isNullsFirst() ? Long.MIN_VALUE : Long.MAX_VALUE;
    }

    /**
     * Returns the XOR mask that converts an unsigned ascending sort key prefix into a signed
     * {@code long} ordered by {@code sortOrder}: ascending flips the sign bit
     * ({@code ^ Long.MIN_VALUE}), while descending also inverts all bits
     * ({@code (~prefix) ^ Long.MIN_VALUE == prefix ^ Long.MAX_VALUE}).
     */
    public static long sortKeyPrefixXorMask(SortOrder sortOrder)
    {
        return sortOrder.isAscending() ? Long.MIN_VALUE : Long.MAX_VALUE;
    }

    @Override
    public long sortKeyPrefix(Page page, int position)
    {
        if (prefixOperator == null) {
            return 0;
        }

        Block block = page.getBlock(sortChannels[0]);
        if (block.isNull(position)) {
            return nullPrefix;
        }
        try {
            long prefix = (long) prefixOperator.invokeExact(block, position);
            return prefix ^ prefixXorMask;
        }
        catch (Throwable throwable) {
            throwIfUnchecked(throwable);
            throw new TrinoException(GENERIC_INTERNAL_ERROR, throwable);
        }
    }

    @Override
    public int compareTo(Page left, int leftPosition, Page right, int rightPosition)
    {
        try {
            for (int i = 0; i < sortChannels.length; i++) {
                int sortChannel = sortChannels[i];
                Block leftBlock = left.getBlock(sortChannel);
                Block rightBlock = right.getBlock(sortChannel);

                MethodHandle orderingOperator = orderingOperators[i];
                int compare = (int) orderingOperator.invokeExact(leftBlock, leftPosition, rightBlock, rightPosition);
                if (compare != 0) {
                    return compare;
                }
            }
            return 0;
        }
        catch (Throwable throwable) {
            throwIfUnchecked(throwable);
            throw new TrinoException(GENERIC_INTERNAL_ERROR, throwable);
        }
    }
}
