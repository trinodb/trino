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

import io.airlift.testing.TestingTicker;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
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
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.spi.connector.SortOrder.ASC_NULLS_FIRST;
import static io.trino.spi.connector.SortOrder.ASC_NULLS_LAST;
import static io.trino.spi.connector.SortOrder.DESC_NULLS_FIRST;
import static io.trino.spi.connector.SortOrder.DESC_NULLS_LAST;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.HyperLogLogType.HYPER_LOG_LOG;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.NumberType.NUMBER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.TimestampType.TIMESTAMP_MICROS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MICROS;
import static io.trino.spi.type.TypeUtils.writeNativeValue;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VarcharType.createVarcharType;
import static java.util.Collections.nCopies;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestTopNRuntimeBound
{
    private static final TypeOperators TYPE_OPERATORS = new TypeOperators();

    @Test
    void testAscendingNullsLast()
    {
        TopNRuntimeBound bound = createBound(BIGINT, ASC_NULLS_LAST);
        assertThat(bound.currentDomain().isAll()).isTrue();

        bound.update(bigintBlock(10L), 0);
        assertDomain(bound, Domain.create(ValueSet.ofRanges(Range.lessThanOrEqual(BIGINT, 10L)), false));

        // boundaries of other operators which rank lower do not widen the bound
        bound.update(bigintBlock(20L), 0);
        bound.update(bigintBlock(null), 0);
        assertDomain(bound, Domain.create(ValueSet.ofRanges(Range.lessThanOrEqual(BIGINT, 10L)), false));

        bound.update(bigintBlock(5L), 0);
        assertDomain(bound, Domain.create(ValueSet.ofRanges(Range.lessThanOrEqual(BIGINT, 5L)), false));
    }

    @Test
    void testAscendingNullsFirst()
    {
        TopNRuntimeBound bound = createBound(BIGINT, ASC_NULLS_FIRST);

        bound.update(bigintBlock(10L), 0);
        assertDomain(bound, Domain.create(ValueSet.ofRanges(Range.lessThanOrEqual(BIGINT, 10L)), true));

        bound.update(bigintBlock(null), 0);
        assertDomain(bound, Domain.onlyNull(BIGINT));

        // a non-null boundary ranks lower than a null boundary
        bound.update(bigintBlock(1L), 0);
        assertDomain(bound, Domain.onlyNull(BIGINT));
    }

    @Test
    void testDescendingNullsLast()
    {
        TopNRuntimeBound bound = createBound(BIGINT, DESC_NULLS_LAST);

        // a null boundary ranks lowest, so it does not restrict anything
        bound.update(bigintBlock(null), 0);
        assertThat(bound.currentDomain().isAll()).isTrue();

        bound.update(bigintBlock(10L), 0);
        assertDomain(bound, Domain.create(ValueSet.ofRanges(Range.greaterThanOrEqual(BIGINT, 10L)), false));

        bound.update(bigintBlock(5L), 0);
        assertDomain(bound, Domain.create(ValueSet.ofRanges(Range.greaterThanOrEqual(BIGINT, 10L)), false));

        bound.update(bigintBlock(20L), 0);
        assertDomain(bound, Domain.create(ValueSet.ofRanges(Range.greaterThanOrEqual(BIGINT, 20L)), false));
    }

    @Test
    void testDescendingNullsFirst()
    {
        TopNRuntimeBound bound = createBound(BIGINT, DESC_NULLS_FIRST);

        bound.update(bigintBlock(10L), 0);
        assertDomain(bound, Domain.create(ValueSet.ofRanges(Range.greaterThanOrEqual(BIGINT, 10L)), true));

        bound.update(bigintBlock(null), 0);
        assertDomain(bound, Domain.onlyNull(BIGINT));
    }

    @Test
    void testVarchar()
    {
        TopNRuntimeBound bound = createBound(VARCHAR, ASC_NULLS_LAST);
        Block block = varcharBlock("b", "a", "c");

        bound.update(block, 0);
        assertDomain(bound, Domain.create(ValueSet.ofRanges(Range.lessThanOrEqual(VARCHAR, utf8Slice("b"))), false));

        bound.update(block, 2);
        assertDomain(bound, Domain.create(ValueSet.ofRanges(Range.lessThanOrEqual(VARCHAR, utf8Slice("b"))), false));

        bound.update(block, 1);
        assertDomain(bound, Domain.create(ValueSet.ofRanges(Range.lessThanOrEqual(VARCHAR, utf8Slice("a"))), false));
    }

    @Test
    void testLargeBoundaryIsIgnored()
    {
        TopNRuntimeBound bound = createBound(VARCHAR, ASC_NULLS_LAST);
        String largeValue = String.join("", nCopies(100_000, "a"));

        bound.update(varcharBlock(largeValue), 0);
        assertThat(bound.currentDomain().isAll()).isTrue();

        bound.update(varcharBlock("b"), 0);
        assertDomain(bound, Domain.create(ValueSet.ofRanges(Range.lessThanOrEqual(VARCHAR, utf8Slice("b"))), false));
    }

    @Test
    void testSupportedTypes()
    {
        assertThat(TopNRuntimeBound.isSupportedType(BIGINT)).isTrue();
        assertThat(TopNRuntimeBound.isSupportedType(INTEGER)).isTrue();
        assertThat(TopNRuntimeBound.isSupportedType(createDecimalType(20, 2))).isTrue();
        assertThat(TopNRuntimeBound.isSupportedType(DATE)).isTrue();
        assertThat(TopNRuntimeBound.isSupportedType(TIMESTAMP_MICROS)).isTrue();
        assertThat(TopNRuntimeBound.isSupportedType(TIMESTAMP_TZ_MICROS)).isTrue();
        assertThat(TopNRuntimeBound.isSupportedType(VARCHAR)).isTrue();
        assertThat(TopNRuntimeBound.isSupportedType(createVarcharType(10))).isTrue();

        // NaN
        assertThat(TopNRuntimeBound.isSupportedType(REAL)).isFalse();
        assertThat(TopNRuntimeBound.isSupportedType(DOUBLE)).isFalse();
        assertThat(TopNRuntimeBound.isSupportedType(NUMBER)).isFalse();
        // nulls nested in values
        assertThat(TopNRuntimeBound.isSupportedType(new ArrayType(BIGINT))).isFalse();
        assertThat(TopNRuntimeBound.isSupportedType(RowType.anonymousRow(BIGINT, VARCHAR))).isFalse();
        // not orderable
        assertThat(TopNRuntimeBound.isSupportedType(HYPER_LOG_LOG)).isFalse();

        assertThatThrownBy(() -> createBound(DOUBLE, ASC_NULLS_LAST))
                .hasMessage("Unsupported type: double");
    }

    @Test
    void testPublishesEachTighterBound()
    {
        List<RuntimeConstraintPayload> published = new ArrayList<>();
        TopNRuntimeBound bound = new TopNRuntimeBound(BIGINT, ASC_NULLS_LAST, TYPE_OPERATORS, published::add, 0, new TestingTicker());

        bound.update(bigintBlock(10L), 0);
        bound.update(bigintBlock(20L), 0);
        bound.update(bigintBlock(5L), 0);
        bound.publishIfDue();
        assertThat(published).containsExactly(lessThanOrEqual(10L), lessThanOrEqual(5L));

        // the latest bound is already published
        bound.finish();
        assertThat(published).containsExactly(lessThanOrEqual(10L), lessThanOrEqual(5L));
    }

    @Test
    void testPublishInterval()
    {
        List<RuntimeConstraintPayload> published = new ArrayList<>();
        TestingTicker ticker = new TestingTicker();
        TopNRuntimeBound bound = new TopNRuntimeBound(BIGINT, ASC_NULLS_LAST, TYPE_OPERATORS, published::add, 100, ticker);

        // the first bound is published right away
        bound.update(bigintBlock(10L), 0);
        assertThat(published).containsExactly(lessThanOrEqual(10L));

        // tighter bounds wait for the interval
        bound.update(bigintBlock(8L), 0);
        bound.update(bigintBlock(6L), 0);
        bound.publishIfDue();
        assertThat(published).containsExactly(lessThanOrEqual(10L));

        ticker.increment(100, NANOSECONDS);
        bound.publishIfDue();
        assertThat(published).containsExactly(lessThanOrEqual(10L), lessThanOrEqual(6L));

        // the bound held back when the operator finishes is published
        bound.update(bigintBlock(4L), 0);
        bound.finish();
        assertThat(published).containsExactly(lessThanOrEqual(10L), lessThanOrEqual(6L), lessThanOrEqual(4L));
    }

    @Test
    void testFinishWithoutBound()
    {
        // an operator that never retains N rows publishes an unrestricted bound, so that its task contributes
        List<RuntimeConstraintPayload> published = new ArrayList<>();
        TopNRuntimeBound bound = new TopNRuntimeBound(BIGINT, ASC_NULLS_LAST, TYPE_OPERATORS, published::add, 0, new TestingTicker());
        bound.finish();
        assertThat(published).containsExactly(new RuntimeBoundPayload(Domain.all(BIGINT)));
    }

    private static RuntimeBoundPayload lessThanOrEqual(long value)
    {
        return new RuntimeBoundPayload(Domain.create(ValueSet.ofRanges(Range.lessThanOrEqual(BIGINT, value)), false));
    }

    private static TopNRuntimeBound createBound(Type type, SortOrder sortOrder)
    {
        return new TopNRuntimeBound(type, sortOrder, TYPE_OPERATORS, _ -> {});
    }

    private static void assertDomain(TopNRuntimeBound bound, Domain expected)
    {
        assertThat(bound.currentDomain()).isEqualTo(expected);
    }

    private static Block bigintBlock(Long value)
    {
        return createBlock(BIGINT, value);
    }

    private static Block varcharBlock(String... values)
    {
        Object[] slices = new Object[values.length];
        for (int i = 0; i < values.length; i++) {
            slices[i] = utf8Slice(values[i]);
        }
        return createBlock(VARCHAR, slices);
    }

    private static Block createBlock(Type type, Object... values)
    {
        BlockBuilder blockBuilder = type.createBlockBuilder(null, values.length);
        for (Object value : values) {
            writeNativeValue(type, blockBuilder, value);
        }
        return blockBuilder.build();
    }
}
