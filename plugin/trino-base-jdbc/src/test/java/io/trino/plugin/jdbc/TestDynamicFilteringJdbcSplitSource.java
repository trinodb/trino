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
package io.trino.plugin.jdbc;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorSplit;
import io.trino.spi.connector.ConnectorSplitManager;
import io.trino.spi.connector.ConnectorSplitSource;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.DynamicFilterSnapshot;
import io.trino.spi.connector.FixedSplitSource;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.session.PropertyMetadata;
import io.trino.testing.TestingConnectorSession;
import io.trino.testing.TestingTransactionHandle;
import org.junit.jupiter.api.Test;

import java.sql.Types;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.plugin.jdbc.DynamicFilteringJdbcSplitSource.pushableDynamicFilter;
import static io.trino.plugin.jdbc.JdbcMetadataSessionProperties.DOMAIN_COMPACTION_THRESHOLD;
import static io.trino.plugin.jdbc.PredicatePushdownController.DISABLE_PUSHDOWN;
import static io.trino.plugin.jdbc.StandardColumnMappings.bigintColumnMapping;
import static io.trino.plugin.jdbc.StandardColumnMappings.doubleColumnMapping;
import static io.trino.spi.connector.Constraint.alwaysTrue;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static org.assertj.core.api.Assertions.assertThat;

class TestDynamicFilteringJdbcSplitSource
{
    private static final ConnectorSession SESSION = TestingConnectorSession.builder()
            .setPropertyMetadata(new JdbcMetadataSessionProperties(new JdbcMetadataConfig(), Optional.empty()).getSessionProperties())
            .build();

    private static final ConnectorSession DYNAMIC_FILTERING_SESSION = TestingConnectorSession.builder()
            .setPropertyMetadata(ImmutableList.<PropertyMetadata<?>>builder()
                    .addAll(new JdbcMetadataSessionProperties(new JdbcMetadataConfig(), Optional.empty()).getSessionProperties())
                    .addAll(new JdbcDynamicFilteringSessionProperties(new JdbcDynamicFilteringConfig()).getSessionProperties())
                    .build())
            .setPropertyValues(ImmutableMap.of(DOMAIN_COMPACTION_THRESHOLD, 3))
            .build();
    private static final JdbcTableHandle TABLE = new JdbcTableHandle(
            new SchemaTableName("schema", "table"),
            new RemoteTableName(Optional.empty(), Optional.empty(), "table"),
            Optional.empty());

    private static final JdbcTypeHandle DOUBLE_HANDLE = new JdbcTypeHandle(Types.DOUBLE, Optional.of("double"), Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty());
    private static final JdbcTypeHandle BIGINT_HANDLE = new JdbcTypeHandle(Types.BIGINT, Optional.of("bigint"), Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty());
    private static final JdbcColumnHandle DOUBLE_COLUMN = new JdbcColumnHandle("d", DOUBLE_HANDLE, DOUBLE);
    private static final JdbcColumnHandle BIGINT_COLUMN = new JdbcColumnHandle("b", BIGINT_HANDLE, BIGINT);

    @Test
    void testFloatingPointDomainRequiringNaNIsNotPushed()
    {
        TupleDomain<ColumnHandle> dynamicFilter = TupleDomain.withColumnDomains(ImmutableMap.of(
                DOUBLE_COLUMN, Domain.create(ValueSet.of(DOUBLE, 1.0, Double.NaN), false)));

        // only the null check is pushed
        assertThat(pushableDynamicFilter(SESSION, jdbcClient(TestDynamicFilteringJdbcSplitSource::fullPushdownMappings), dynamicFilter))
                .isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.<ColumnHandle, Domain>of(DOUBLE_COLUMN, Domain.notNull(DOUBLE))));
    }

    @Test
    void testFiniteFloatingPointDomainIsPushed()
    {
        TupleDomain<ColumnHandle> dynamicFilter = TupleDomain.withColumnDomains(ImmutableMap.of(
                DOUBLE_COLUMN, Domain.create(ValueSet.ofRanges(Range.range(DOUBLE, 1.0, true, 5.0, true)), false)));

        assertThat(pushableDynamicFilter(SESSION, jdbcClient(TestDynamicFilteringJdbcSplitSource::fullPushdownMappings), dynamicFilter))
                .isEqualTo(dynamicFilter);
    }

    @Test
    void testColumnControllerIsApplied()
    {
        Domain doubleDomain = Domain.create(ValueSet.ofRanges(Range.range(DOUBLE, 1.0, true, 5.0, true)), false);
        Domain bigintDomain = Domain.singleValue(BIGINT, 7L);
        TupleDomain<ColumnHandle> dynamicFilter = TupleDomain.withColumnDomains(ImmutableMap.of(
                DOUBLE_COLUMN, doubleDomain,
                BIGINT_COLUMN, bigintDomain));

        // the double column's mapping disables pushdown, the bigint column's mapping does not
        assertThat(pushableDynamicFilter(
                SESSION,
                jdbcClient(typeHandles -> typeHandles.stream()
                        .map(typeHandle -> typeHandle.equals(DOUBLE_HANDLE) ? doubleColumnMapping(DISABLE_PUSHDOWN) : bigintColumnMapping())
                        .collect(toImmutableList())),
                dynamicFilter))
                .isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.<ColumnHandle, Domain>of(BIGINT_COLUMN, bigintDomain)));
    }

    @Test
    void testDelegateSeesCompactedDynamicFilter()
            throws Exception
    {
        AtomicReference<ConnectorTableHandle> delegateTable = new AtomicReference<>();
        ConnectorSplitSource splitSource = splitSource(TABLE, delegateTable);
        // five discrete values, over the domain compaction threshold
        TupleDomain<ColumnHandle> dynamicFilter = TupleDomain.withColumnDomains(ImmutableMap.of(
                BIGINT_COLUMN, Domain.create(ValueSet.of(BIGINT, 1L, 3L, 5L, 7L, 9L), false)));

        List<ConnectorSplit> splits = splitSource.getNextBatch(100, new DynamicFilterSnapshot(dynamicFilter, true)).get();

        assertThat(((JdbcTableHandle) delegateTable.get()).getConstraint())
                .isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.<ColumnHandle, Domain>of(
                        BIGINT_COLUMN, Domain.create(ValueSet.ofRanges(Range.range(BIGINT, 1L, true, 9L, true)), false))));
        // the splits keep the exact dynamic filter
        assertThat(((JdbcSplit) getOnlyElement(splits)).getDynamicFilter())
                .isEqualTo(dynamicFilter.transformKeys(JdbcColumnHandle.class::cast));
        splitSource.close();
    }

    @Test
    void testEmptyIntersectionIsDecidedByExactDynamicFilter()
            throws Exception
    {
        AtomicReference<ConnectorTableHandle> delegateTable = new AtomicReference<>();
        JdbcTableHandle constrainedTable = TABLE.intersectedWithConstraint(TupleDomain.withColumnDomains(ImmutableMap.of(
                BIGINT_COLUMN, Domain.singleValue(BIGINT, 5L))));
        ConnectorSplitSource splitSource = splitSource(constrainedTable, delegateTable);
        // 5 is not in the exact filter, but it is in the compacted range [1, 9]
        TupleDomain<ColumnHandle> dynamicFilter = TupleDomain.withColumnDomains(ImmutableMap.of(
                BIGINT_COLUMN, Domain.create(ValueSet.of(BIGINT, 1L, 3L, 7L, 9L), false)));

        assertThat(splitSource.getNextBatch(100, new DynamicFilterSnapshot(dynamicFilter, true)).get()).isEmpty();
        assertThat(delegateTable.get()).isNull();
        splitSource.close();
    }

    @Test
    void testAllAndNoneAreReturnedAsIs()
    {
        JdbcClient clientWithoutMappings = jdbcClient(_ -> {
            throw new AssertionError("no mapping expected");
        });
        assertThat(pushableDynamicFilter(SESSION, clientWithoutMappings, TupleDomain.all())).isEqualTo(TupleDomain.all());
        assertThat(pushableDynamicFilter(SESSION, clientWithoutMappings, TupleDomain.none())).isEqualTo(TupleDomain.none());
    }

    @Test
    void testDelegateNotRenderingConstraintSeesExactDynamicFilter()
            throws Exception
    {
        AtomicReference<ConnectorTableHandle> delegateTable = new AtomicReference<>();
        ConnectorSplitManager delegate = (_, _, delegateTableHandle, _, _) -> {
            delegateTable.set(delegateTableHandle);
            return new FixedSplitSource(ImmutableList.of(new JdbcSplit(Optional.empty())));
        };
        ConnectorSplitSource splitSource = splitSource(
                delegate,
                jdbcClient(_ -> {
                    throw new AssertionError("no mapping expected");
                }),
                TABLE);
        TupleDomain<ColumnHandle> dynamicFilter = TupleDomain.withColumnDomains(ImmutableMap.of(
                BIGINT_COLUMN, Domain.create(ValueSet.of(BIGINT, 1L, 3L, 5L, 7L, 9L), false)));

        splitSource.getNextBatch(100, new DynamicFilterSnapshot(dynamicFilter, true)).get();

        assertThat(((JdbcTableHandle) delegateTable.get()).getConstraint()).isEqualTo(dynamicFilter);
        splitSource.close();
    }

    private static ConnectorSplitSource splitSource(JdbcTableHandle table, AtomicReference<ConnectorTableHandle> delegateTable)
    {
        ConstraintRenderingSplitManager delegate = (_, _, delegateTableHandle, _, _) -> {
            delegateTable.set(delegateTableHandle);
            return new FixedSplitSource(ImmutableList.of(new JdbcSplit(Optional.empty())));
        };
        return splitSource(delegate, jdbcClient(TestDynamicFilteringJdbcSplitSource::fullPushdownMappings), table);
    }

    private static ConnectorSplitSource splitSource(ConnectorSplitManager delegate, JdbcClient jdbcClient, JdbcTableHandle table)
    {
        return new JdbcDynamicFilteringSplitManager(delegate, jdbcClient)
                .getSplits(TestingTransactionHandle.create(), DYNAMIC_FILTERING_SESSION, table, ImmutableSet.of(BIGINT_COLUMN), alwaysTrue());
    }

    private static JdbcClient jdbcClient(Function<List<JdbcTypeHandle>, List<ColumnMapping>> columnMappings)
    {
        return new ForwardingJdbcClient()
        {
            @Override
            protected JdbcClient delegate()
            {
                throw new UnsupportedOperationException();
            }

            @Override
            public List<ColumnMapping> toColumnMappings(ConnectorSession session, List<JdbcTypeHandle> typeHandles)
            {
                return columnMappings.apply(typeHandles);
            }
        };
    }

    private static ImmutableList<ColumnMapping> fullPushdownMappings(List<JdbcTypeHandle> typeHandles)
    {
        return typeHandles.stream()
                .map(typeHandle -> typeHandle.equals(DOUBLE_HANDLE) ? doubleColumnMapping() : bigintColumnMapping())
                .collect(toImmutableList());
    }
}
