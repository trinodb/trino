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

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.errorprone.annotations.ThreadSafe;
import io.trino.spi.block.Block;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.SortOrder;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import jakarta.annotation.Nullable;

import java.lang.invoke.MethodHandle;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Throwables.throwIfUnchecked;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.BLOCK_POSITION;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.InvocationConvention.simpleConvention;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.NumberType.NUMBER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.TypeUtils.readNativeValue;
import static java.util.Objects.requireNonNull;

/**
 * Dynamic filter derived from the rows retained by the TopN operators of a task.
 * <p>
 * Once a TopN operator retains N rows, a row which ranks lower than the lowest ranked of these rows
 * cannot be part of the result. The first sort key of that row, the boundary, therefore limits the
 * values the table scan below the operator needs to produce: {@code key <= boundary} for ascending
 * and {@code key >= boundary} for descending order. The limit is inclusive, because rows with the
 * same first sort key can still rank higher on the following sort keys.
 * <p>
 * The operators of a TopN plan node within a task share one filter, and each of them only narrows
 * it. The boundary of any operator holds for the whole task, because that operator retains rows that
 * rank at least as high as the boundary and outputs them. A predicate read earlier is wider but still
 * correct, so consumers may read the current predicate at any time, e.g. when a split is opened.
 * <p>
 * The filter is never awaitable, because its producer consumes the output of the filtered table scan.
 */
@ThreadSafe
public final class TopNDynamicFilter
        implements DynamicFilter
{
    // Larger values are not used as a boundary, so that neither the filter nor the connectors copy them
    private static final long MAX_BOUNDARY_SIZE_IN_BYTES = 64 * 1024;

    private final ColumnHandle column;
    private final Type type;
    private final SortOrder sortOrder;
    private final MethodHandle ordering;

    @Nullable
    private volatile Boundary boundary;

    public TopNDynamicFilter(ColumnHandle column, Type type, SortOrder sortOrder, TypeOperators typeOperators)
    {
        this.column = requireNonNull(column, "column is null");
        this.type = requireNonNull(type, "type is null");
        this.sortOrder = requireNonNull(sortOrder, "sortOrder is null");
        checkArgument(isSupportedType(type), "Unsupported type: %s", type);
        this.ordering = typeOperators.getOrderingOperator(type, sortOrder, simpleConvention(FAIL_ON_NULL, BLOCK_POSITION, BLOCK_POSITION));
    }

    /**
     * Returns whether the ordering used by TopN and the comparison used by {@link Range} are the same for all
     * values of the type, including the order of nulls within a value, regardless of the null ordering of TopN.
     */
    public static boolean isSupportedType(Type type)
    {
        // REAL, DOUBLE and NUMBER are skipped to avoid dealing with NaN values, the same as in range dynamic filters of joins.
        // ARRAY and ROW are skipped as nulls nested in their values are ordered according to the null ordering of TopN.
        return type.isOrderable() &&
                type != REAL &&
                type != DOUBLE &&
                type != NUMBER &&
                !(type instanceof ArrayType) &&
                !(type instanceof RowType);
    }

    /**
     * Narrows the filter with the first sort key of the lowest ranked row retained by a TopN operator,
     * which already retains N rows. Does nothing if another operator already narrowed the filter more.
     */
    public void update(Block block, int position)
    {
        if (!ranksHigherThanBoundary(block, position) || block.getEstimatedDataSizeForStats(position) > MAX_BOUNDARY_SIZE_IN_BYTES) {
            return;
        }
        synchronized (this) {
            if (ranksHigherThanBoundary(block, position)) {
                Block value = block.getSingleValueBlock(position);
                boundary = new Boundary(value, TupleDomain.withColumnDomains(ImmutableMap.of(column, createDomain(value))));
            }
        }
    }

    /**
     * Returns a dynamic filter, which predicate is the intersection of the predicates of this and the other filter.
     * The returned filter can be awaited as long as the other filter can be awaited.
     */
    public DynamicFilter intersect(DynamicFilter other)
    {
        requireNonNull(other, "other is null");
        if (other == EMPTY) {
            return this;
        }
        return new IntersectedDynamicFilter(this, other);
    }

    @Override
    public Set<ColumnHandle> getColumnsCovered()
    {
        return ImmutableSet.of(column);
    }

    @Override
    public CompletableFuture<?> isBlocked()
    {
        return NOT_BLOCKED;
    }

    @Override
    public boolean isComplete()
    {
        // The filter narrows until all TopN operators are finished
        return false;
    }

    @Override
    public boolean isAwaitable()
    {
        return false;
    }

    @Override
    public TupleDomain<ColumnHandle> getCurrentPredicate()
    {
        Boundary currentBoundary = boundary;
        if (currentBoundary == null) {
            return TupleDomain.all();
        }
        return currentBoundary.predicate();
    }

    private boolean ranksHigherThanBoundary(Block block, int position)
    {
        Boundary currentBoundary = boundary;
        if (currentBoundary == null) {
            return true;
        }
        try {
            return (int) ordering.invokeExact(block, position, currentBoundary.value(), 0) < 0;
        }
        catch (Throwable throwable) {
            throwIfUnchecked(throwable);
            throw new RuntimeException(throwable);
        }
    }

    private Domain createDomain(Block value)
    {
        if (value.isNull(0)) {
            // Only rows with a null sort key rank at least as high as a null boundary placed first
            if (sortOrder.isNullsFirst()) {
                return Domain.onlyNull(type);
            }
            return Domain.all(type);
        }
        Object nativeValue = readNativeValue(type, value, 0);
        Range range;
        if (sortOrder.isAscending()) {
            range = Range.lessThanOrEqual(type, nativeValue);
        }
        else {
            range = Range.greaterThanOrEqual(type, nativeValue);
        }
        return Domain.create(ValueSet.ofRanges(range), sortOrder.isNullsFirst());
    }

    @Override
    public String toString()
    {
        return toStringHelper(this)
                .add("column", column)
                .add("sortOrder", sortOrder)
                .add("currentPredicate", getCurrentPredicate())
                .toString();
    }

    private record IntersectedDynamicFilter(TopNDynamicFilter topNDynamicFilter, DynamicFilter other)
            implements DynamicFilter
    {
        private IntersectedDynamicFilter
        {
            requireNonNull(topNDynamicFilter, "topNDynamicFilter is null");
            requireNonNull(other, "other is null");
        }

        @Override
        public Set<ColumnHandle> getColumnsCovered()
        {
            return ImmutableSet.<ColumnHandle>builder()
                    .addAll(other.getColumnsCovered())
                    .add(topNDynamicFilter.column)
                    .build();
        }

        @Override
        public CompletableFuture<?> isBlocked()
        {
            return other.isBlocked();
        }

        @Override
        public boolean isComplete()
        {
            return false;
        }

        @Override
        public boolean isAwaitable()
        {
            return other.isAwaitable();
        }

        @Override
        public TupleDomain<ColumnHandle> getCurrentPredicate()
        {
            return other.getCurrentPredicate().intersect(topNDynamicFilter.getCurrentPredicate());
        }
    }

    private record Boundary(Block value, TupleDomain<ColumnHandle> predicate)
    {
        private Boundary
        {
            requireNonNull(value, "value is null");
            requireNonNull(predicate, "predicate is null");
        }
    }
}
