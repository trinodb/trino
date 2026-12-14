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

import com.google.common.base.Ticker;
import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.trino.spi.block.Block;
import io.trino.spi.connector.SortOrder;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.planner.runtimeconstraint.RuntimeBoundPayload;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintPayload;
import jakarta.annotation.Nullable;

import java.lang.invoke.MethodHandle;
import java.util.function.Consumer;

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
import static java.util.concurrent.TimeUnit.MILLISECONDS;

/**
 * The bound on the first sort key that the TopN operators of a plan node within a task publish as an
 * {@code ORDERING_BOUND} runtime constraint.
 * <p>
 * Once a TopN operator retains N rows, a row which ranks lower than the lowest ranked of these rows
 * cannot be part of the result. The first sort key of that row, the boundary, therefore limits the
 * values the input of the operator needs to produce: {@code key <= boundary} for ascending and
 * {@code key >= boundary} for descending order. The bound is inclusive, because rows with the same
 * first sort key can still rank higher on the following sort keys.
 * <p>
 * The operators of a plan node within a task share one bound, and each of them only tightens it.
 * The boundary of any operator holds for the whole query, because that operator retains rows that
 * rank at least as high as the boundary and outputs them. Every published bound is therefore sound
 * on its own, and the runtime constraint framework combines the bounds of all tasks.
 * <p>
 * The boundary changes often while the operators fill their heaps, so a tighter bound is published
 * at most once per {@code minPublishInterval}. The latest one is published when an operator finishes.
 */
@ThreadSafe
public final class TopNRuntimeBound
{
    static final long DEFAULT_MIN_PUBLISH_INTERVAL_NANOS = MILLISECONDS.toNanos(50);

    // Larger values are not used as a boundary, so that neither the constraint nor the connectors copy them
    private static final long MAX_BOUNDARY_SIZE_IN_BYTES = 64 * 1024;

    private final Type type;
    private final SortOrder sortOrder;
    private final MethodHandle ordering;
    private final Consumer<RuntimeConstraintPayload> publisher;
    private final long minPublishIntervalNanos;
    private final Ticker ticker;

    @Nullable
    private volatile Block boundary;

    @GuardedBy("this")
    private boolean published;
    @GuardedBy("this")
    private boolean pending;
    @GuardedBy("this")
    private long lastPublishNanos;

    public TopNRuntimeBound(Type type, SortOrder sortOrder, TypeOperators typeOperators, Consumer<RuntimeConstraintPayload> publisher)
    {
        this(type, sortOrder, typeOperators, publisher, DEFAULT_MIN_PUBLISH_INTERVAL_NANOS, Ticker.systemTicker());
    }

    TopNRuntimeBound(Type type, SortOrder sortOrder, TypeOperators typeOperators, Consumer<RuntimeConstraintPayload> publisher, long minPublishIntervalNanos, Ticker ticker)
    {
        this.type = requireNonNull(type, "type is null");
        this.sortOrder = requireNonNull(sortOrder, "sortOrder is null");
        checkArgument(isSupportedType(type), "Unsupported type: %s", type);
        this.ordering = typeOperators.getOrderingOperator(type, sortOrder, simpleConvention(FAIL_ON_NULL, BLOCK_POSITION, BLOCK_POSITION));
        this.publisher = requireNonNull(publisher, "publisher is null");
        checkArgument(minPublishIntervalNanos >= 0, "minPublishIntervalNanos is negative");
        this.minPublishIntervalNanos = minPublishIntervalNanos;
        this.ticker = requireNonNull(ticker, "ticker is null");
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
     * Tightens the bound with the first sort key of the lowest ranked row retained by a TopN operator,
     * which already retains N rows. Does nothing if another operator already tightened the bound more.
     */
    public void update(Block block, int position)
    {
        if (!ranksHigherThanBoundary(block, position) || block.getEstimatedDataSizeForStats(position) > MAX_BOUNDARY_SIZE_IN_BYTES) {
            return;
        }
        synchronized (this) {
            if (ranksHigherThanBoundary(block, position)) {
                boundary = block.getSingleValueBlock(position);
                pending = true;
                publishIfDue();
            }
        }
    }

    /**
     * Publishes a tighter bound that was held back by the publish interval, once the interval passed.
     */
    public synchronized void publishIfDue()
    {
        if (pending && (!published || ticker.read() - lastPublishNanos >= minPublishIntervalNanos)) {
            publish();
        }
    }

    /**
     * Publishes the latest bound. A task that finishes without any contribution would stop the bound of the whole
     * query from narrowing, so an unrestricted bound is published if the operators never retained N rows.
     */
    public synchronized void finish()
    {
        if (pending || !published) {
            publish();
        }
    }

    @GuardedBy("this")
    private void publish()
    {
        publisher.accept(new RuntimeBoundPayload(currentDomain()));
        published = true;
        pending = false;
        lastPublishNanos = ticker.read();
    }

    public Domain currentDomain()
    {
        Block currentBoundary = boundary;
        if (currentBoundary == null) {
            return Domain.all(type);
        }
        return createDomain(currentBoundary);
    }

    private boolean ranksHigherThanBoundary(Block block, int position)
    {
        Block currentBoundary = boundary;
        if (currentBoundary == null) {
            return true;
        }
        try {
            return (int) ordering.invokeExact(block, position, currentBoundary, 0) < 0;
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
                .add("type", type)
                .add("sortOrder", sortOrder)
                .add("currentDomain", currentDomain())
                .toString();
    }
}
