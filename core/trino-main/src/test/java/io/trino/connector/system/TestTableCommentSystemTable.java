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
package io.trino.connector.system;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.FullConnectorSession;
import io.trino.Session;
import io.trino.connector.CatalogHandle;
import io.trino.metadata.AbstractMockMetadata;
import io.trino.metadata.CatalogInfo;
import io.trino.metadata.CatalogStatus;
import io.trino.security.AllowAllAccessControl;
import io.trino.security.SecurityContext;
import io.trino.spi.Plugin;
import io.trino.spi.catalog.CatalogName;
import io.trino.spi.connector.CatalogSchemaTableName;
import io.trino.spi.connector.CatalogVersion;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.Connector;
import io.trino.spi.connector.ConnectorContext;
import io.trino.spi.connector.ConnectorFactory;
import io.trino.spi.connector.ConnectorMetadata;
import io.trino.spi.connector.ConnectorName;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.ConnectorTableMetadata;
import io.trino.spi.connector.ConnectorTableVersion;
import io.trino.spi.connector.ConnectorTransactionHandle;
import io.trino.spi.connector.RecordCursor;
import io.trino.spi.connector.RelationCommentMetadata;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.transaction.IsolationLevel;
import io.trino.testing.MaterializedResult;
import io.trino.testing.StandaloneQueryRunner;
import io.trino.testing.TestingTransactionHandle;
import io.trino.testing.services.junit.SequentialMethods;
import io.trino.transaction.TransactionId;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.UnaryOperator;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.connector.CatalogHandle.createRootCatalogHandle;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

@TestInstance(PER_CLASS)
@SequentialMethods // Tests share mutable call counters and access control state
public class TestTableCommentSystemTable
{
    private static final String TEST_CATALOG = "test_catalog";
    private static final String REDIRECT_CATALOG = "redirect_catalog";

    private StandaloneQueryRunner queryRunner;
    private CountingTableMetadata tableMetadata;
    private CountingRedirectMetadata redirectMetadata;

    @BeforeAll
    public void setUp()
    {
        tableMetadata = new CountingTableMetadata();
        redirectMetadata = new CountingRedirectMetadata();

        queryRunner = new StandaloneQueryRunner(TEST_SESSION);
        queryRunner.installPlugin(new Plugin()
        {
            @Override
            public Iterable<ConnectorFactory> getConnectorFactories()
            {
                return ImmutableList.of(
                        connectorFactory("counting_tables", tableMetadata),
                        connectorFactory("counting_redirects", redirectMetadata));
            }
        });
        queryRunner.createCatalog(TEST_CATALOG, "counting_tables", Map.of());
        queryRunner.createCatalog(REDIRECT_CATALOG, "counting_redirects", Map.of());
    }

    @AfterAll
    public void tearDown()
    {
        if (queryRunner != null) {
            queryRunner.close();
            queryRunner = null;
        }
    }

    @BeforeEach
    public void resetState()
    {
        tableMetadata.resetCounts();
        redirectMetadata.resetCounts();
        queryRunner.getAccessControl().reset();
    }

    @Test
    public void testUnfilteredCatalog()
    {
        MaterializedResult result = queryRunner.execute(
                "SELECT schema_name, table_name, comment FROM system.metadata.table_comments " +
                        "WHERE catalog_name = 'test_catalog' AND schema_name != 'information_schema'");

        assertThat(result.getRowCount()).isEqualTo(20);
        assertThat(tableMetadata.getTableHandleCalls.get()).isEqualTo(20);
        assertThat(tableMetadata.getTableMetadataCalls.get()).isEqualTo(20);
    }

    @Test
    public void testTableNameEqualityWithoutSchema()
    {
        MaterializedResult result = queryRunner.execute(
                "SELECT catalog_name, schema_name, table_name, comment FROM system.metadata.table_comments " +
                        "WHERE catalog_name = 'test_catalog' AND table_name = 't1'");

        assertThat(result.getMaterializedRows())
                .extracting(row -> row.getFields())
                .containsExactly(ImmutableList.of(TEST_CATALOG, "s1", "t1", "comment for s1.t1"));
        assertThat(tableMetadata.getTableHandleCalls.get()).isEqualTo(1);
        assertThat(tableMetadata.getTableMetadataCalls.get()).isEqualTo(1);
    }

    @Test
    public void testSchemaAndTableInList()
    {
        MaterializedResult result = queryRunner.execute(
                "SELECT schema_name, table_name, comment FROM system.metadata.table_comments " +
                        "WHERE catalog_name = 'test_catalog' AND schema_name = 's1' AND table_name IN ('t1', 't2')");

        assertThat(result.getMaterializedRows())
                .extracting(row -> row.getFields())
                .containsExactlyInAnyOrder(
                        ImmutableList.of("s1", "t1", "comment for s1.t1"),
                        ImmutableList.of("s1", "t2", "comment for s1.t2"));
        assertThat(tableMetadata.getTableHandleCalls.get()).isEqualTo(2);
        assertThat(tableMetadata.getTableMetadataCalls.get()).isEqualTo(2);
    }

    @Test
    public void testTableNameLikeRangeDomain()
    {
        MaterializedResult result = queryRunner.execute(
                "SELECT schema_name, table_name, comment FROM system.metadata.table_comments " +
                        "WHERE catalog_name = 'test_catalog' AND table_name LIKE 't1%'");

        assertThat(result.getMaterializedRows())
                .extracting(row -> row.getFields())
                .containsExactlyInAnyOrder(
                        ImmutableList.of("s1", "t1", "comment for s1.t1"),
                        ImmutableList.of("s1", "t10", "comment for s1.t10"));
        assertThat(tableMetadata.getTableHandleCalls.get()).isEqualTo(2);
        assertThat(tableMetadata.getTableMetadataCalls.get()).isEqualTo(2);
    }

    @Test
    public void testSchemaNameLikeRangeDomain()
    {
        MaterializedResult result = queryRunner.execute(
                "SELECT schema_name, table_name FROM system.metadata.table_comments " +
                        "WHERE catalog_name = 'test_catalog' AND schema_name LIKE 's1%'");

        assertThat(result.getRowCount()).isEqualTo(10);
        assertThat(tableMetadata.getTableHandleCalls.get()).isEqualTo(10);
        assertThat(tableMetadata.getTableMetadataCalls.get()).isEqualTo(10);
    }

    @Test
    public void testNoMatchingTableSkipsMetadataLookups()
    {
        MaterializedResult result = queryRunner.execute(
                "SELECT schema_name, table_name, comment FROM system.metadata.table_comments " +
                        "WHERE catalog_name = 'test_catalog' AND table_name = 'nonexistent'");

        assertThat(result.getRowCount()).isEqualTo(0);
        assertThat(tableMetadata.getTableHandleCalls.get()).isEqualTo(0);
        assertThat(tableMetadata.getTableMetadataCalls.get()).isEqualTo(0);
    }

    @Test
    public void testPointLookupPreserved()
    {
        MaterializedResult result = queryRunner.execute(
                "SELECT schema_name, table_name, comment FROM system.metadata.table_comments " +
                        "WHERE catalog_name = 'test_catalog' AND schema_name = 's1' AND table_name = 't1'");

        assertThat(result.getMaterializedRows())
                .extracting(row -> row.getFields())
                .containsExactly(ImmutableList.of("s1", "t1", "comment for s1.t1"));
        assertThat(tableMetadata.listTablesCalls.get()).isEqualTo(0);
        assertThat(tableMetadata.getTableHandleCalls.get()).isEqualTo(1);
        assertThat(tableMetadata.getTableMetadataCalls.get()).isEqualTo(1);
    }

    @Test
    public void testRedirectedTablesFilteredBeforeRedirection()
    {
        MaterializedResult singleResult = queryRunner.execute(
                "SELECT schema_name, table_name, comment FROM system.metadata.table_comments " +
                        "WHERE catalog_name = 'redirect_catalog' AND table_name = 'r1'");

        assertThat(singleResult.getMaterializedRows())
                .extracting(row -> row.getFields())
                .containsExactly(ImmutableList.of("s1", "r1", "comment for s1.t1"));
        // 1 call in streamRelationComments + 1 call in getTableCommentRedirectionAware
        assertThat(redirectMetadata.redirectTableCalls.get()).isEqualTo(2);
        assertThat(tableMetadata.getTableHandleCalls.get()).isEqualTo(1);
        assertThat(tableMetadata.getTableMetadataCalls.get()).isEqualTo(1);

        resetState();

        MaterializedResult inResult = queryRunner.execute(
                "SELECT schema_name, table_name, comment FROM system.metadata.table_comments " +
                        "WHERE catalog_name = 'redirect_catalog' AND schema_name = 's1' AND table_name IN ('r1', 'r2')");

        assertThat(inResult.getMaterializedRows())
                .extracting(row -> row.getFields())
                .containsExactlyInAnyOrder(
                        ImmutableList.of("s1", "r1", "comment for s1.t1"),
                        ImmutableList.of("s1", "r2", "comment for s1.t2"));
        assertThat(redirectMetadata.redirectTableCalls.get()).isEqualTo(4);
        assertThat(tableMetadata.getTableHandleCalls.get()).isEqualTo(2);
        assertThat(tableMetadata.getTableMetadataCalls.get()).isEqualTo(2);
    }

    @Test
    public void testDeniedTableHidden()
    {
        queryRunner.getAccessControl().denyTables(table -> !table.equals(new SchemaTableName("s1", "t2")));

        MaterializedResult result = queryRunner.execute(
                "SELECT schema_name, table_name, comment FROM system.metadata.table_comments " +
                        "WHERE catalog_name = 'test_catalog' AND schema_name = 's1' AND table_name IN ('t1', 't2')");

        assertThat(result.getMaterializedRows())
                .extracting(row -> row.getFields())
                .containsExactly(ImmutableList.of("s1", "t1", "comment for s1.t1"));
        assertThat(tableMetadata.getTableHandleCalls.get()).isEqualTo(1);
        assertThat(tableMetadata.getTableMetadataCalls.get()).isEqualTo(1);
    }

    @Test
    public void testEmptyDomainMatchSkipsAccessControl()
    {
        AtomicInteger filterTablesCalls = new AtomicInteger();
        AllowAllAccessControl countingAccessControl = new AllowAllAccessControl()
        {
            @Override
            public Set<SchemaTableName> filterTables(SecurityContext context, String catalogName, Set<SchemaTableName> tableNames)
            {
                filterTablesCalls.incrementAndGet();
                return super.filterTables(context, catalogName, tableNames);
            }
        };

        CatalogHandle catalogHandle = createRootCatalogHandle(new CatalogName(TEST_CATALOG), new CatalogVersion("test"));
        AbstractMockMetadata stubMetadata = new AbstractMockMetadata()
        {
            @Override
            public List<CatalogInfo> listCatalogs(Session session)
            {
                return ImmutableList.of(new CatalogInfo(TEST_CATALOG, catalogHandle, new ConnectorName("counting_tables"), CatalogStatus.OPERATIONAL));
            }

            @Override
            public List<RelationCommentMetadata> listRelationComments(
                    Session session,
                    String catalogName,
                    Optional<String> schemaName,
                    UnaryOperator<Set<SchemaTableName>> relationFilter)
            {
                Set<SchemaTableName> filtered = relationFilter.apply(Set.of(
                        new SchemaTableName("s1", "t1"),
                        new SchemaTableName("s2", "t20")));
                return filtered.stream()
                        .map(name -> RelationCommentMetadata.forRelation(name, Optional.of("comment")))
                        .collect(toImmutableList());
            }
        };

        Session session = testSessionBuilder()
                .setTransactionId(TransactionId.create())
                .build();
        TableCommentSystemTable systemTable = new TableCommentSystemTable(stubMetadata, countingAccessControl);
        TupleDomain<Integer> constraint = TupleDomain.withColumnDomains(ImmutableMap.of(
                0, Domain.singleValue(VARCHAR, utf8Slice(TEST_CATALOG)),
                2, Domain.singleValue(VARCHAR, utf8Slice("nonexistent"))));

        try (RecordCursor cursor = systemTable.cursor(
                TestingTransactionHandle.create(),
                new FullConnectorSession(session, session.getIdentity().toConnectorIdentity()),
                constraint)) {
            assertThat(cursor.advanceNextPosition()).isFalse();
        }
        assertThat(filterTablesCalls.get()).isEqualTo(0);
    }

    private static ConnectorFactory connectorFactory(String name, ConnectorMetadata metadata)
    {
        return new ConnectorFactory()
        {
            @Override
            public String getName()
            {
                return name;
            }

            @Override
            public Connector create(String catalogName, Map<String, String> config, ConnectorContext context)
            {
                return new Connector()
                {
                    @Override
                    public ConnectorTransactionHandle beginTransaction(IsolationLevel isolationLevel, boolean readOnly, boolean autoCommit)
                    {
                        return TestingTransactionHandle.create();
                    }

                    @Override
                    public ConnectorMetadata getMetadata(ConnectorSession session, ConnectorTransactionHandle transactionHandle)
                    {
                        return metadata;
                    }

                    @Override
                    public void shutdown() {}
                };
            }
        };
    }

    private record StubTableHandle(SchemaTableName tableName)
            implements ConnectorTableHandle {}

    private static final class CountingTableMetadata
            implements ConnectorMetadata
    {
        private final List<SchemaTableName> tables = ImmutableList.<SchemaTableName>builder()
                .addAll(IntStream.rangeClosed(1, 10)
                        .mapToObj(i -> new SchemaTableName("s1", "t" + i))
                        .toList())
                .addAll(IntStream.rangeClosed(20, 29)
                        .mapToObj(i -> new SchemaTableName("s2", "t" + i))
                        .toList())
                .build();

        private final AtomicInteger listTablesCalls = new AtomicInteger();
        private final AtomicInteger getTableHandleCalls = new AtomicInteger();
        private final AtomicInteger getTableMetadataCalls = new AtomicInteger();

        public void resetCounts()
        {
            listTablesCalls.set(0);
            getTableHandleCalls.set(0);
            getTableMetadataCalls.set(0);
        }

        @Override
        public List<String> listSchemaNames(ConnectorSession session)
        {
            return ImmutableList.of("s1", "s2");
        }

        @Override
        public List<SchemaTableName> listTables(ConnectorSession session, Optional<String> schemaName)
        {
            listTablesCalls.incrementAndGet();
            return tables.stream()
                    .filter(table -> schemaName.isEmpty() || table.getSchemaName().equals(schemaName.get()))
                    .collect(toImmutableList());
        }

        @Override
        public ConnectorTableHandle getTableHandle(
                ConnectorSession session,
                SchemaTableName tableName,
                Optional<ConnectorTableVersion> startVersion,
                Optional<ConnectorTableVersion> endVersion)
        {
            getTableHandleCalls.incrementAndGet();
            if (!tables.contains(tableName)) {
                return null;
            }
            return new StubTableHandle(tableName);
        }

        @Override
        public ConnectorTableMetadata getTableMetadata(ConnectorSession session, ConnectorTableHandle table)
        {
            getTableMetadataCalls.incrementAndGet();
            SchemaTableName tableName = ((StubTableHandle) table).tableName();
            return new ConnectorTableMetadata(
                    tableName,
                    ImmutableList.of(new ColumnMetadata("col", INTEGER)),
                    ImmutableMap.of(),
                    Optional.of("comment for " + tableName));
        }
    }

    private static final class CountingRedirectMetadata
            implements ConnectorMetadata
    {
        private final List<SchemaTableName> tables = ImmutableList.<SchemaTableName>builder()
                .addAll(IntStream.rangeClosed(1, 10)
                        .mapToObj(i -> new SchemaTableName("s1", "r" + i))
                        .toList())
                .addAll(IntStream.rangeClosed(20, 29)
                        .mapToObj(i -> new SchemaTableName("s2", "r" + i))
                        .toList())
                .build();

        private final AtomicInteger redirectTableCalls = new AtomicInteger();

        public void resetCounts()
        {
            redirectTableCalls.set(0);
        }

        @Override
        public List<String> listSchemaNames(ConnectorSession session)
        {
            return ImmutableList.of("s1", "s2");
        }

        @Override
        public List<SchemaTableName> listTables(ConnectorSession session, Optional<String> schemaName)
        {
            return tables.stream()
                    .filter(table -> schemaName.isEmpty() || table.getSchemaName().equals(schemaName.get()))
                    .collect(toImmutableList());
        }

        @Override
        public Optional<CatalogSchemaTableName> redirectTable(ConnectorSession session, SchemaTableName tableName)
        {
            redirectTableCalls.incrementAndGet();
            if (!tables.contains(tableName)) {
                return Optional.empty();
            }
            String targetTable = "t" + tableName.getTableName().substring(1);
            return Optional.of(new CatalogSchemaTableName(TEST_CATALOG, tableName.getSchemaName(), targetTable));
        }
    }
}
