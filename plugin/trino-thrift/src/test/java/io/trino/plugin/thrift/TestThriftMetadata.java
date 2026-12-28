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
package io.trino.plugin.thrift;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.util.concurrent.ListenableFuture;
import io.trino.plugin.thrift.api.TrinoThriftColumnMetadata;
import io.trino.plugin.thrift.api.TrinoThriftId;
import io.trino.plugin.thrift.api.TrinoThriftNullableColumnSet;
import io.trino.plugin.thrift.api.TrinoThriftNullableSchemaName;
import io.trino.plugin.thrift.api.TrinoThriftNullableTableMetadata;
import io.trino.plugin.thrift.api.TrinoThriftNullableToken;
import io.trino.plugin.thrift.api.TrinoThriftPageResult;
import io.trino.plugin.thrift.api.TrinoThriftSchemaTableName;
import io.trino.plugin.thrift.api.TrinoThriftService;
import io.trino.plugin.thrift.api.TrinoThriftSplitBatch;
import io.trino.plugin.thrift.api.TrinoThriftTableMetadata;
import io.trino.plugin.thrift.api.TrinoThriftTupleDomain;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.Constraint;
import io.trino.spi.connector.RelationColumnsMetadata;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.predicate.ValueSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.UnaryOperator;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.plugin.thrift.util.TupleDomainConversion.tupleDomainToThriftTupleDomain;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.testing.TestingConnectorSession.SESSION;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static org.assertj.core.api.Assertions.assertThat;

public class TestThriftMetadata
{
    @Test
    public void testNaNFilterRetainsResidualAndIndexIsDeclined()
    {
        ThriftMetadata metadata = new ThriftMetadata(
                (_, _) -> { throw new AssertionError("Unexpected remote call"); },
                _ -> Map.of(),
                TESTING_TYPE_MANAGER,
                Runnable::run);
        ThriftColumnHandle column = new ThriftColumnHandle("x", DOUBLE, Optional.empty(), false);
        ThriftTableHandle table = new ThriftTableHandle("schema", "table", TupleDomain.all(), Optional.empty());
        TupleDomain<ColumnHandle> constraint = TupleDomain.withColumnDomains(Map.of(column, Domain.create(ValueSet.of(DOUBLE, 1.0, Double.NaN), false)));
        var result = metadata.applyFilter(SESSION, table, new Constraint(constraint)).orElseThrow();
        assertThat(result.getRemainingFilter()).isEqualTo(constraint);
        ThriftTableHandle filtered = (ThriftTableHandle) result.getHandle();
        assertThat(filtered.constraint()).isEqualTo(TupleDomain.withColumnDomains(Map.of(column, Domain.notNull(DOUBLE))));
        assertThat(tupleDomainToThriftTupleDomain(filtered.constraint())).isNotNull();
        assertThat(metadata.resolveIndex(SESSION, table, Set.of(column), Set.of(column), constraint)).isEmpty();
    }

    @Test
    public void testStreamRelationColumnsAppliesRelationFilterBeforeMetadataRpc()
    {
        List<SchemaTableName> tables = IntStream.range(0, 20)
                .mapToObj(i -> new SchemaTableName("schema", "table_" + i))
                .collect(toImmutableList());
        CountingThriftService service = CountingThriftService.withTables(tables);
        ThriftMetadata metadata = createMetadata(service);

        SchemaTableName selectedTable = new SchemaTableName("schema", "table_7");
        List<RelationColumnsMetadata> columns = ImmutableList.copyOf(metadata.streamRelationColumns(
                SESSION,
                Optional.of("schema"),
                candidates -> {
                    assertThat(candidates).containsExactlyElementsOf(tables);
                    return ImmutableSet.of(selectedTable);
                }));

        assertThat(columns).containsExactly(RelationColumnsMetadata.forTable(
                selectedTable,
                ImmutableList.of(ColumnMetadata.builder().setName("col_table_7").setType(BIGINT).build())));
        assertThat(service.getListTablesCalls()).isEqualTo(1);
        assertThat(service.getTableMetadataCalls()).isEqualTo(1);
        assertThat(service.getRequestedMetadataTables()).containsExactly(selectedTable);
    }

    @Test
    public void testStreamRelationColumnsEmptyFilterSkipsAllMetadataRpcs()
    {
        List<SchemaTableName> tables = IntStream.range(0, 20)
                .mapToObj(i -> new SchemaTableName("schema", "table_" + i))
                .collect(toImmutableList());
        CountingThriftService service = CountingThriftService.withTables(tables);
        ThriftMetadata metadata = createMetadata(service);

        AtomicBoolean filterInvoked = new AtomicBoolean();
        List<RelationColumnsMetadata> columns = ImmutableList.copyOf(metadata.streamRelationColumns(
                SESSION,
                Optional.of("schema"),
                candidates -> {
                    filterInvoked.set(true);
                    assertThat(candidates).containsExactlyElementsOf(tables);
                    return ImmutableSet.of();
                }));

        assertThat(filterInvoked).isTrue();
        assertThat(columns).isEmpty();
        assertThat(service.getListTablesCalls()).isEqualTo(1);
        assertThat(service.getTableMetadataCalls()).isEqualTo(0);
    }

    @Test
    public void testStreamRelationColumnsFetchesMetadataLazily()
    {
        List<SchemaTableName> tables = IntStream.range(0, 20)
                .mapToObj(i -> new SchemaTableName("schema", "table_" + i))
                .collect(toImmutableList());
        CountingThriftService service = CountingThriftService.withTables(tables);
        ThriftMetadata metadata = createMetadata(service);

        Iterator<RelationColumnsMetadata> iterator = metadata.streamRelationColumns(
                SESSION,
                Optional.of("schema"),
                UnaryOperator.identity());

        assertThat(service.getListTablesCalls()).isEqualTo(1);
        assertThat(service.getTableMetadataCalls()).isEqualTo(0);

        assertThat(iterator.hasNext()).isTrue();
        RelationColumnsMetadata first = iterator.next();
        assertThat(first).isEqualTo(RelationColumnsMetadata.forTable(
                tables.getFirst(),
                ImmutableList.of(ColumnMetadata.builder().setName("col_table_0").setType(BIGINT).build())));
        assertThat(service.getTableMetadataCalls()).isEqualTo(1);
        assertThat(service.getRequestedMetadataTables()).containsExactly(tables.getFirst());
    }

    @Test
    public void testStreamRelationColumnsSkipsConcurrentlyDroppedTable()
    {
        SchemaTableName first = new SchemaTableName("schema", "table_0");
        SchemaTableName dropped = new SchemaTableName("schema", "dropped_table");
        SchemaTableName second = new SchemaTableName("schema", "table_1");

        CountingThriftService service = new CountingThriftService(
                ImmutableList.of(first, dropped, second),
                ImmutableMap.of(
                        first, createThriftTableMetadata(first),
                        second, createThriftTableMetadata(second)));
        ThriftMetadata metadata = createMetadata(service);

        List<RelationColumnsMetadata> columns = ImmutableList.copyOf(metadata.streamRelationColumns(
                SESSION,
                Optional.of("schema"),
                UnaryOperator.identity()));

        assertThat(columns).containsExactly(
                RelationColumnsMetadata.forTable(
                        first,
                        ImmutableList.of(ColumnMetadata.builder().setName("col_table_0").setType(BIGINT).build())),
                RelationColumnsMetadata.forTable(
                        second,
                        ImmutableList.of(ColumnMetadata.builder().setName("col_table_1").setType(BIGINT).build())));
        assertThat(service.getListTablesCalls()).isEqualTo(1);
        assertThat(service.getTableMetadataCalls()).isEqualTo(3);
    }

    private static ThriftMetadata createMetadata(CountingThriftService service)
    {
        return new ThriftMetadata(
                (_, _) -> service,
                _ -> Map.of(),
                TESTING_TYPE_MANAGER,
                Runnable::run);
    }

    private static TrinoThriftTableMetadata createThriftTableMetadata(SchemaTableName tableName)
    {
        return new TrinoThriftTableMetadata(
                new TrinoThriftSchemaTableName(tableName),
                ImmutableList.of(new TrinoThriftColumnMetadata("col_" + tableName.getTableName(), "bigint", null, false)),
                null,
                null);
    }

    private static final class CountingThriftService
            implements TrinoThriftService
    {
        private final List<SchemaTableName> listedTables;
        private final Map<SchemaTableName, TrinoThriftTableMetadata> tableMetadata;
        private final AtomicInteger listTablesCalls = new AtomicInteger();
        private final AtomicInteger getTableMetadataCalls = new AtomicInteger();
        private final List<SchemaTableName> requestedMetadataTables = new ArrayList<>();

        public static CountingThriftService withTables(List<SchemaTableName> tables)
        {
            ImmutableMap.Builder<SchemaTableName, TrinoThriftTableMetadata> metadata = ImmutableMap.builder();
            for (SchemaTableName table : tables) {
                metadata.put(table, createThriftTableMetadata(table));
            }
            return new CountingThriftService(tables, metadata.buildOrThrow());
        }

        public CountingThriftService(List<SchemaTableName> listedTables, Map<SchemaTableName, TrinoThriftTableMetadata> tableMetadata)
        {
            this.listedTables = ImmutableList.copyOf(listedTables);
            this.tableMetadata = ImmutableMap.copyOf(tableMetadata);
        }

        public int getListTablesCalls()
        {
            return listTablesCalls.get();
        }

        public int getTableMetadataCalls()
        {
            return getTableMetadataCalls.get();
        }

        public List<SchemaTableName> getRequestedMetadataTables()
        {
            return ImmutableList.copyOf(requestedMetadataTables);
        }

        @Override
        public List<String> listSchemaNames()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public List<TrinoThriftSchemaTableName> listTables(TrinoThriftNullableSchemaName schemaNameOrNull)
        {
            listTablesCalls.incrementAndGet();
            String schemaName = schemaNameOrNull.getSchemaName();
            return listedTables.stream()
                    .filter(table -> schemaName == null || table.getSchemaName().equals(schemaName))
                    .map(TrinoThriftSchemaTableName::new)
                    .collect(toImmutableList());
        }

        @Override
        public TrinoThriftNullableTableMetadata getTableMetadata(TrinoThriftSchemaTableName schemaTableName)
        {
            getTableMetadataCalls.incrementAndGet();
            SchemaTableName name = schemaTableName.toSchemaTableName();
            requestedMetadataTables.add(name);
            return new TrinoThriftNullableTableMetadata(tableMetadata.get(name));
        }

        @Override
        public ListenableFuture<TrinoThriftSplitBatch> getSplits(
                TrinoThriftSchemaTableName schemaTableName,
                TrinoThriftNullableColumnSet desiredColumns,
                TrinoThriftTupleDomain outputConstraint,
                int maxSplitCount,
                TrinoThriftNullableToken nextToken)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public ListenableFuture<TrinoThriftSplitBatch> getIndexSplits(
                TrinoThriftSchemaTableName schemaTableName,
                List<String> indexColumnNames,
                List<String> outputColumnNames,
                TrinoThriftPageResult keys,
                TrinoThriftTupleDomain outputConstraint,
                int maxSplitCount,
                TrinoThriftNullableToken nextToken)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public ListenableFuture<TrinoThriftPageResult> getRows(
                TrinoThriftId splitId,
                List<String> columns,
                long maxBytes,
                TrinoThriftNullableToken nextToken)
        {
            throw new UnsupportedOperationException();
        }
    }
}
