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
import io.trino.connector.TestingColumnHandle;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.util.DynamicFiltersTestUtil.TestingDynamicFilter;
import org.junit.jupiter.api.Test;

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
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestTopNDynamicFilter
{
    private static final TypeOperators TYPE_OPERATORS = new TypeOperators();
    private static final ColumnHandle COLUMN = new TestingColumnHandle("column");
    private static final ColumnHandle OTHER_COLUMN = new TestingColumnHandle("other_column");

    @Test
    void testAscendingNullsLast()
    {
        TopNDynamicFilter filter = new TopNDynamicFilter(COLUMN, BIGINT, ASC_NULLS_LAST, TYPE_OPERATORS);
        assertThat(filter.getCurrentPredicate().isAll()).isTrue();

        filter.update(bigintBlock(10L), 0);
        assertDomain(filter, Domain.create(ValueSet.ofRanges(Range.lessThanOrEqual(BIGINT, 10L)), false));

        // boundaries of other operators which rank lower do not widen the filter
        filter.update(bigintBlock(20L), 0);
        filter.update(bigintBlock(null), 0);
        assertDomain(filter, Domain.create(ValueSet.ofRanges(Range.lessThanOrEqual(BIGINT, 10L)), false));

        filter.update(bigintBlock(5L), 0);
        assertDomain(filter, Domain.create(ValueSet.ofRanges(Range.lessThanOrEqual(BIGINT, 5L)), false));
    }

    @Test
    void testAscendingNullsFirst()
    {
        TopNDynamicFilter filter = new TopNDynamicFilter(COLUMN, BIGINT, ASC_NULLS_FIRST, TYPE_OPERATORS);

        filter.update(bigintBlock(10L), 0);
        assertDomain(filter, Domain.create(ValueSet.ofRanges(Range.lessThanOrEqual(BIGINT, 10L)), true));

        filter.update(bigintBlock(null), 0);
        assertDomain(filter, Domain.onlyNull(BIGINT));

        // a non-null boundary ranks lower than a null boundary
        filter.update(bigintBlock(1L), 0);
        assertDomain(filter, Domain.onlyNull(BIGINT));
    }

    @Test
    void testDescendingNullsLast()
    {
        TopNDynamicFilter filter = new TopNDynamicFilter(COLUMN, BIGINT, DESC_NULLS_LAST, TYPE_OPERATORS);

        // a null boundary ranks lowest, so it does not filter anything
        filter.update(bigintBlock(null), 0);
        assertThat(filter.getCurrentPredicate().isAll()).isTrue();

        filter.update(bigintBlock(10L), 0);
        assertDomain(filter, Domain.create(ValueSet.ofRanges(Range.greaterThanOrEqual(BIGINT, 10L)), false));

        filter.update(bigintBlock(5L), 0);
        assertDomain(filter, Domain.create(ValueSet.ofRanges(Range.greaterThanOrEqual(BIGINT, 10L)), false));

        filter.update(bigintBlock(20L), 0);
        assertDomain(filter, Domain.create(ValueSet.ofRanges(Range.greaterThanOrEqual(BIGINT, 20L)), false));
    }

    @Test
    void testDescendingNullsFirst()
    {
        TopNDynamicFilter filter = new TopNDynamicFilter(COLUMN, BIGINT, DESC_NULLS_FIRST, TYPE_OPERATORS);

        filter.update(bigintBlock(10L), 0);
        assertDomain(filter, Domain.create(ValueSet.ofRanges(Range.greaterThanOrEqual(BIGINT, 10L)), true));

        filter.update(bigintBlock(null), 0);
        assertDomain(filter, Domain.onlyNull(BIGINT));
    }

    @Test
    void testVarchar()
    {
        TopNDynamicFilter filter = new TopNDynamicFilter(COLUMN, VARCHAR, ASC_NULLS_LAST, TYPE_OPERATORS);
        Block block = varcharBlock("b", "a", "c");

        filter.update(block, 0);
        assertDomain(filter, Domain.create(ValueSet.ofRanges(Range.lessThanOrEqual(VARCHAR, utf8Slice("b"))), false));

        filter.update(block, 2);
        assertDomain(filter, Domain.create(ValueSet.ofRanges(Range.lessThanOrEqual(VARCHAR, utf8Slice("b"))), false));

        filter.update(block, 1);
        assertDomain(filter, Domain.create(ValueSet.ofRanges(Range.lessThanOrEqual(VARCHAR, utf8Slice("a"))), false));
    }

    @Test
    void testLargeBoundaryIsIgnored()
    {
        TopNDynamicFilter filter = new TopNDynamicFilter(COLUMN, VARCHAR, ASC_NULLS_LAST, TYPE_OPERATORS);
        String largeValue = String.join("", nCopies(100_000, "a"));

        filter.update(varcharBlock(largeValue), 0);
        assertThat(filter.getCurrentPredicate().isAll()).isTrue();

        filter.update(varcharBlock("b"), 0);
        assertDomain(filter, Domain.create(ValueSet.ofRanges(Range.lessThanOrEqual(VARCHAR, utf8Slice("b"))), false));
    }

    @Test
    void testSupportedTypes()
    {
        assertThat(TopNDynamicFilter.isSupportedType(BIGINT)).isTrue();
        assertThat(TopNDynamicFilter.isSupportedType(INTEGER)).isTrue();
        assertThat(TopNDynamicFilter.isSupportedType(createDecimalType(20, 2))).isTrue();
        assertThat(TopNDynamicFilter.isSupportedType(DATE)).isTrue();
        assertThat(TopNDynamicFilter.isSupportedType(TIMESTAMP_MICROS)).isTrue();
        assertThat(TopNDynamicFilter.isSupportedType(TIMESTAMP_TZ_MICROS)).isTrue();
        assertThat(TopNDynamicFilter.isSupportedType(VARCHAR)).isTrue();
        assertThat(TopNDynamicFilter.isSupportedType(createVarcharType(10))).isTrue();

        // NaN
        assertThat(TopNDynamicFilter.isSupportedType(REAL)).isFalse();
        assertThat(TopNDynamicFilter.isSupportedType(DOUBLE)).isFalse();
        assertThat(TopNDynamicFilter.isSupportedType(NUMBER)).isFalse();
        // nulls nested in values
        assertThat(TopNDynamicFilter.isSupportedType(new ArrayType(BIGINT))).isFalse();
        assertThat(TopNDynamicFilter.isSupportedType(RowType.anonymousRow(BIGINT, VARCHAR))).isFalse();
        // not orderable
        assertThat(TopNDynamicFilter.isSupportedType(HYPER_LOG_LOG)).isFalse();

        assertThatThrownBy(() -> new TopNDynamicFilter(COLUMN, DOUBLE, ASC_NULLS_LAST, TYPE_OPERATORS))
                .hasMessage("Unsupported type: double");
    }

    @Test
    void testNeverAwaitable()
    {
        TopNDynamicFilter filter = new TopNDynamicFilter(COLUMN, BIGINT, ASC_NULLS_LAST, TYPE_OPERATORS);
        assertThat(filter.getColumnsCovered()).containsExactly(COLUMN);

        for (long value = 10; value > 0; value--) {
            filter.update(bigintBlock(value), 0);
            assertThat(filter.isAwaitable()).isFalse();
            assertThat(filter.isComplete()).isFalse();
            assertThat(filter.isBlocked()).isDone();
        }
    }

    @Test
    void testIntersect()
    {
        TopNDynamicFilter filter = new TopNDynamicFilter(COLUMN, BIGINT, ASC_NULLS_LAST, TYPE_OPERATORS);
        assertThat(filter.intersect(DynamicFilter.EMPTY)).isSameAs(filter);

        TestingDynamicFilter other = new TestingDynamicFilter(1);
        DynamicFilter intersection = filter.intersect(other);
        assertThat(intersection.isAwaitable()).isTrue();
        assertThat(intersection.isComplete()).isFalse();
        assertThat(intersection.isBlocked()).isNotDone();
        assertThat(intersection.getCurrentPredicate().isAll()).isTrue();

        filter.update(bigintBlock(10L), 0);
        assertThat(intersection.getCurrentPredicate()).isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(
                COLUMN, Domain.create(ValueSet.ofRanges(Range.lessThanOrEqual(BIGINT, 10L)), false))));

        // completing the other filter unblocks the intersection, which can still be narrowed
        other.update(TupleDomain.withColumnDomains(ImmutableMap.of(OTHER_COLUMN, Domain.singleValue(BIGINT, 1L))));
        assertThat(intersection.isAwaitable()).isFalse();
        assertThat(intersection.isComplete()).isFalse();
        assertThat(intersection.isBlocked()).isDone();
        assertThat(intersection.getColumnsCovered()).containsExactlyInAnyOrder(COLUMN, OTHER_COLUMN);
        assertThat(intersection.getCurrentPredicate()).isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(
                COLUMN, Domain.create(ValueSet.ofRanges(Range.lessThanOrEqual(BIGINT, 10L)), false),
                OTHER_COLUMN, Domain.singleValue(BIGINT, 1L))));

        filter.update(bigintBlock(5L), 0);
        assertThat(intersection.getCurrentPredicate()).isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(
                COLUMN, Domain.create(ValueSet.ofRanges(Range.lessThanOrEqual(BIGINT, 5L)), false),
                OTHER_COLUMN, Domain.singleValue(BIGINT, 1L))));
    }

    private static void assertDomain(TopNDynamicFilter filter, Domain expected)
    {
        assertThat(filter.getCurrentPredicate()).isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(COLUMN, expected)));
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
