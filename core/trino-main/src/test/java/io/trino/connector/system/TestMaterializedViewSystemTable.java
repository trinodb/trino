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
import io.trino.spi.Plugin;
import io.trino.spi.connector.CatalogSchemaTableName;
import io.trino.spi.connector.Connector;
import io.trino.spi.connector.ConnectorContext;
import io.trino.spi.connector.ConnectorFactory;
import io.trino.spi.connector.ConnectorMaterializedViewDefinition;
import io.trino.spi.connector.ConnectorMetadata;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorTransactionHandle;
import io.trino.spi.connector.MaterializedViewFreshness;
import io.trino.spi.connector.MaterializedViewNotFoundException;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.transaction.IsolationLevel;
import io.trino.testing.MaterializedResult;
import io.trino.testing.StandaloneQueryRunner;
import io.trino.testing.TestingTransactionHandle;
import io.trino.testing.services.junit.SequentialMethods;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.spi.connector.MaterializedViewFreshness.Freshness.FRESH;
import static io.trino.spi.type.IntegerType.INTEGER;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

@TestInstance(PER_CLASS)
@SequentialMethods // Tests share mutable call counters and access control state
public class TestMaterializedViewSystemTable
{
    private static final String MV_CATALOG = "mv_catalog";

    private StandaloneQueryRunner queryRunner;
    private CountingMaterializedViewMetadata mvMetadata;

    @BeforeAll
    public void setUp()
    {
        mvMetadata = new CountingMaterializedViewMetadata();

        queryRunner = new StandaloneQueryRunner(TEST_SESSION);
        queryRunner.installPlugin(new Plugin()
        {
            @Override
            public Iterable<ConnectorFactory> getConnectorFactories()
            {
                return ImmutableList.of(new ConnectorFactory()
                {
                    @Override
                    public String getName()
                    {
                        return "counting_mvs";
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
                                return mvMetadata;
                            }

                            @Override
                            public void shutdown() {}
                        };
                    }
                });
            }
        });
        queryRunner.createCatalog(MV_CATALOG, "counting_mvs", Map.of());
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
        mvMetadata.resetCounts();
        queryRunner.getAccessControl().reset();
    }

    @Test
    public void testUnfilteredCatalog()
    {
        MaterializedResult result = queryRunner.execute(
                "SELECT schema_name, name, freshness, comment FROM system.metadata.materialized_views " +
                        "WHERE catalog_name = 'mv_catalog'");

        assertThat(result.getRowCount()).isEqualTo(20);
        assertThat(mvMetadata.freshnessCalls.get()).isEqualTo(20);
    }

    @Test
    public void testNameEqualityWithoutSchema()
    {
        MaterializedResult result = queryRunner.execute(
                "SELECT catalog_name, schema_name, name, freshness, comment FROM system.metadata.materialized_views " +
                        "WHERE catalog_name = 'mv_catalog' AND name = 'mv1'");

        assertThat(result.getMaterializedRows())
                .extracting(row -> row.getFields())
                .containsExactly(ImmutableList.of(MV_CATALOG, "s1", "mv1", "FRESH", "comment for s1.mv1"));
        assertThat(mvMetadata.freshnessCalls.get()).isEqualTo(1);
    }

    @Test
    public void testSchemaAndNameInList()
    {
        MaterializedResult result = queryRunner.execute(
                "SELECT schema_name, name, freshness, comment FROM system.metadata.materialized_views " +
                        "WHERE catalog_name = 'mv_catalog' AND schema_name = 's1' AND name IN ('mv1', 'mv2')");

        assertThat(result.getMaterializedRows())
                .extracting(row -> row.getFields())
                .containsExactlyInAnyOrder(
                        ImmutableList.of("s1", "mv1", "FRESH", "comment for s1.mv1"),
                        ImmutableList.of("s1", "mv2", "FRESH", "comment for s1.mv2"));
        assertThat(mvMetadata.freshnessCalls.get()).isEqualTo(2);
    }

    @Test
    public void testNameLikeRangeDomain()
    {
        MaterializedResult result = queryRunner.execute(
                "SELECT schema_name, name, freshness, comment FROM system.metadata.materialized_views " +
                        "WHERE catalog_name = 'mv_catalog' AND name LIKE 'mv1%'");

        assertThat(result.getMaterializedRows())
                .extracting(row -> row.getFields())
                .containsExactlyInAnyOrder(
                        ImmutableList.of("s1", "mv1", "FRESH", "comment for s1.mv1"),
                        ImmutableList.of("s1", "mv10", "FRESH", "comment for s1.mv10"));
        assertThat(mvMetadata.freshnessCalls.get()).isEqualTo(2);
    }

    @Test
    public void testSchemaNameLikeRangeDomain()
    {
        MaterializedResult result = queryRunner.execute(
                "SELECT schema_name, name, freshness FROM system.metadata.materialized_views " +
                        "WHERE catalog_name = 'mv_catalog' AND schema_name LIKE 's1%'");

        assertThat(result.getRowCount()).isEqualTo(10);
        assertThat(mvMetadata.freshnessCalls.get()).isEqualTo(10);
    }

    @Test
    public void testNoMatchingMaterializedViewSkipsFreshness()
    {
        MaterializedResult result = queryRunner.execute(
                "SELECT schema_name, name, freshness FROM system.metadata.materialized_views " +
                        "WHERE catalog_name = 'mv_catalog' AND name = 'nonexistent'");

        assertThat(result.getRowCount()).isEqualTo(0);
        assertThat(mvMetadata.freshnessCalls.get()).isEqualTo(0);
    }

    @Test
    public void testNameOnlyProjectionSkipsFreshness()
    {
        MaterializedResult result = queryRunner.execute(
                "SELECT schema_name, name FROM system.metadata.materialized_views " +
                        "WHERE catalog_name = 'mv_catalog' AND name = 'mv1'");

        assertThat(result.getMaterializedRows())
                .extracting(row -> row.getFields())
                .containsExactly(ImmutableList.of("s1", "mv1"));
        assertThat(mvMetadata.freshnessCalls.get()).isEqualTo(0);
    }

    @Test
    public void testDeniedMaterializedViewHidden()
    {
        queryRunner.getAccessControl().denyTables(table -> !table.equals(new SchemaTableName("s1", "mv2")));

        MaterializedResult result = queryRunner.execute(
                "SELECT schema_name, name, freshness, comment FROM system.metadata.materialized_views " +
                        "WHERE catalog_name = 'mv_catalog' AND schema_name = 's1' AND name IN ('mv1', 'mv2')");

        assertThat(result.getMaterializedRows())
                .extracting(row -> row.getFields())
                .containsExactly(ImmutableList.of("s1", "mv1", "FRESH", "comment for s1.mv1"));
        assertThat(mvMetadata.freshnessCalls.get()).isEqualTo(1);
    }

    private static final class CountingMaterializedViewMetadata
            implements ConnectorMetadata
    {
        private static final Instant FRESH_TIME = Instant.parse("2026-01-01T00:00:00Z");

        private final Map<SchemaTableName, ConnectorMaterializedViewDefinition> materializedViews;
        private final AtomicInteger freshnessCalls = new AtomicInteger();

        private CountingMaterializedViewMetadata()
        {
            ImmutableMap.Builder<SchemaTableName, ConnectorMaterializedViewDefinition> builder = ImmutableMap.builder();
            IntStream.rangeClosed(1, 10)
                    .mapToObj(i -> new SchemaTableName("s1", "mv" + i))
                    .forEach(name -> builder.put(name, createDefinition(name)));
            IntStream.rangeClosed(20, 29)
                    .mapToObj(i -> new SchemaTableName("s2", "mv" + i))
                    .forEach(name -> builder.put(name, createDefinition(name)));
            this.materializedViews = builder.buildOrThrow();
        }

        private static ConnectorMaterializedViewDefinition createDefinition(SchemaTableName name)
        {
            return new ConnectorMaterializedViewDefinition(
                    "SELECT 1",
                    Optional.of(new CatalogSchemaTableName(MV_CATALOG, name.getSchemaName(), name.getTableName() + "_storage")),
                    Optional.of(MV_CATALOG),
                    Optional.of(name.getSchemaName()),
                    ImmutableList.of(new ConnectorMaterializedViewDefinition.Column("col", INTEGER.getTypeId(), Optional.empty())),
                    Optional.empty(),
                    Optional.empty(),
                    Optional.of("comment for " + name),
                    Optional.of("owner"),
                    ImmutableList.of());
        }

        public void resetCounts()
        {
            freshnessCalls.set(0);
        }

        @Override
        public List<String> listSchemaNames(ConnectorSession session)
        {
            return ImmutableList.of("s1", "s2");
        }

        @Override
        public List<SchemaTableName> listMaterializedViews(ConnectorSession session, Optional<String> schemaName)
        {
            return materializedViews.keySet().stream()
                    .filter(name -> schemaName.isEmpty() || name.getSchemaName().equals(schemaName.get()))
                    .collect(toImmutableList());
        }

        @Override
        public Map<SchemaTableName, ConnectorMaterializedViewDefinition> getMaterializedViews(ConnectorSession session, Optional<String> schemaName)
        {
            return materializedViews.entrySet().stream()
                    .filter(entry -> schemaName.isEmpty() || entry.getKey().getSchemaName().equals(schemaName.get()))
                    .collect(toImmutableMap(Map.Entry::getKey, Map.Entry::getValue));
        }

        @Override
        public Optional<ConnectorMaterializedViewDefinition> getMaterializedView(ConnectorSession session, SchemaTableName viewName)
        {
            return Optional.ofNullable(materializedViews.get(viewName));
        }

        @Override
        public MaterializedViewFreshness getMaterializedViewFreshness(ConnectorSession session, SchemaTableName name, boolean considerGracePeriod)
        {
            freshnessCalls.incrementAndGet();
            if (!materializedViews.containsKey(name)) {
                throw new MaterializedViewNotFoundException(name);
            }
            return new MaterializedViewFreshness(FRESH, Optional.of(FRESH_TIME));
        }
    }
}
