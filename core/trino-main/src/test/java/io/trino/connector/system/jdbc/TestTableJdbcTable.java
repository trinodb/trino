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
package io.trino.connector.system.jdbc;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.spi.Plugin;
import io.trino.spi.connector.Connector;
import io.trino.spi.connector.ConnectorContext;
import io.trino.spi.connector.ConnectorFactory;
import io.trino.spi.connector.ConnectorMetadata;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorTransactionHandle;
import io.trino.spi.connector.RelationType;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.transaction.IsolationLevel;
import io.trino.testing.MaterializedResult;
import io.trino.testing.QueryRunner;
import io.trino.testing.StandaloneQueryRunner;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

@TestInstance(PER_CLASS)
public class TestTableJdbcTable
{
    private static final String BIG_CATALOG = "big";
    private static final String HUGE_CATALOG = "huge";

    private final Map<String, CountingConnectorMetadata> catalogMetadata = new ConcurrentHashMap<>();
    private QueryRunner queryRunner;

    @BeforeAll
    public void setUp()
    {
        Map<String, List<String>> schemasByCatalog = ImmutableMap.<String, List<String>>builder()
                .put(BIG_CATALOG, buildBigCatalogSchemas())
                .put(HUGE_CATALOG, IntStream.range(0, 110).mapToObj(i -> "huge_" + i).collect(toImmutableList()))
                .put("multi1", ImmutableList.of("target_s1", "shared_a1", "shared_a2", "m1_0", "m1_1", "m1_2", "m1_3", "m1_4", "m1_5", "m1_6"))
                .put("multi2", ImmutableList.of("shared_b1", "shared_b2", "m2_0", "m2_1", "m2_2", "m2_3", "m2_4", "m2_5", "m2_6", "m2_7"))
                .put("multi3", IntStream.range(0, 10).mapToObj(i -> "m3_" + i).collect(toImmutableList()))
                .put("multi4", IntStream.range(0, 10).mapToObj(i -> "m4_" + i).collect(toImmutableList()))
                .put("multi5", IntStream.range(0, 10).mapToObj(i -> "m5_" + i).collect(toImmutableList()))
                .buildOrThrow();

        queryRunner = new StandaloneQueryRunner(TEST_SESSION);
        queryRunner.installPlugin(new CountingConnectorPlugin(schemasByCatalog, catalogMetadata));
        schemasByCatalog.keySet().forEach(catalog -> queryRunner.createCatalog(catalog, "counting", ImmutableMap.of()));
    }

    private static List<String> buildBigCatalogSchemas()
    {
        ImmutableList.Builder<String> schemas = ImmutableList.builder();
        schemas.add("prod_analytics");
        for (int i = 0; i < 49; i++) {
            schemas.add("s" + i);
        }
        return schemas.build();
    }

    @BeforeEach
    public void resetCounters()
    {
        catalogMetadata.values().forEach(CountingConnectorMetadata::reset);
    }

    @AfterAll
    public void tearDown()
    {
        if (queryRunner != null) {
            queryRunner.close();
            queryRunner = null;
        }
    }

    @Test
    public void testSchemaLikeWithUnderscorePushdown()
    {
        MaterializedResult result = queryRunner.execute(
                "SELECT table_cat, table_schem, table_name, table_type " +
                        "FROM system.jdbc.tables " +
                        "WHERE table_cat = 'big' AND table_schem LIKE 'prod_analytics' ESCAPE '\\'");

        assertThat(result.getMaterializedRows())
                .extracting(row -> ImmutableList.of(row.getField(0), row.getField(1), row.getField(2), row.getField(3)))
                .containsExactlyInAnyOrder(
                        ImmutableList.of("big", "prod_analytics", "t_prod_analytics", "TABLE"),
                        ImmutableList.of("big", "prod_analytics", "v_prod_analytics", "VIEW"));

        CountingConnectorMetadata big = catalogMetadata.get(BIG_CATALOG);
        // Exactly 1 listSchemaNames call (no second call on optimizer re-entry)
        assertThat(big.getListSchemaNamesCalls()).isEqualTo(1);
        // Only 1 schema enumerated out of 50 (-98%)
        assertThat(big.getSchemaTableLookups()).containsExactly("prod_analytics");
        assertThat(big.getCatalogWideRelationTypeCalls()).isEqualTo(0);
    }

    @Test
    public void testSchemaLikeMultipleMatchesNoDoubleListSchemas()
    {
        MaterializedResult result = queryRunner.execute(
                "SELECT table_schem, table_name " +
                        "FROM system.jdbc.tables " +
                        "WHERE table_cat = 'big' AND table_schem LIKE 's1%'");

        // s1 and s10..s19 = 11 schemas * 2 relations = 22 rows
        assertThat(result.getMaterializedRows()).hasSize(22);

        CountingConnectorMetadata big = catalogMetadata.get(BIG_CATALOG);
        // Optimizer re-entry evaluates the narrowed discrete set in-memory with 0 extra listSchemaNames calls
        assertThat(big.getListSchemaNamesCalls()).isEqualTo(1);
        assertThat(big.getSchemaTableLookups()).containsExactlyInAnyOrder(
                "s1", "s10", "s11", "s12", "s13", "s14", "s15", "s16", "s17", "s18", "s19");
        assertThat(big.getCatalogWideRelationTypeCalls()).isEqualTo(0);
    }

    @Test
    public void testSchemaInDiscreteSetPushdown()
    {
        MaterializedResult result = queryRunner.execute(
                "SELECT table_cat, table_schem, table_name, table_type " +
                        "FROM system.jdbc.tables " +
                        "WHERE table_cat = 'big' AND table_schem IN ('s1', 's2')");

        assertThat(result.getMaterializedRows())
                .extracting(row -> ImmutableList.of(row.getField(0), row.getField(1), row.getField(2), row.getField(3)))
                .containsExactlyInAnyOrder(
                        ImmutableList.of("big", "s1", "t_s1", "TABLE"),
                        ImmutableList.of("big", "s1", "v_s1", "VIEW"),
                        ImmutableList.of("big", "s2", "t_s2", "TABLE"),
                        ImmutableList.of("big", "s2", "v_s2", "VIEW"));

        CountingConnectorMetadata big = catalogMetadata.get(BIG_CATALOG);
        // Discrete schema set on a single catalog skips listSchemaNames completely
        assertThat(big.getListSchemaNamesCalls()).isEqualTo(0);
        // Only 2 schemas enumerated out of 50 (-96%)
        assertThat(big.getSchemaTableLookups()).containsExactlyInAnyOrder("s1", "s2");
        assertThat(big.getCatalogWideRelationTypeCalls()).isEqualTo(0);
    }

    @Test
    public void testSchemaInCombinedWithLikeEvaluatedInMemory()
    {
        MaterializedResult result = queryRunner.execute(
                "SELECT table_schem, table_name " +
                        "FROM system.jdbc.tables " +
                        "WHERE table_cat = 'big' AND table_schem IN ('s1', 's2', 's3') AND table_schem LIKE 's1%'");

        assertThat(result.getMaterializedRows())
                .extracting(row -> ImmutableList.of(row.getField(0), row.getField(1)))
                .containsExactlyInAnyOrder(
                        ImmutableList.of("s1", "t_s1"),
                        ImmutableList.of("s1", "v_s1"));

        CountingConnectorMetadata big = catalogMetadata.get(BIG_CATALOG);
        assertThat(big.getListSchemaNamesCalls()).isEqualTo(0);
        assertThat(big.getSchemaTableLookups()).containsExactly("s1");
    }

    @Test
    public void testMultiCatalogSchemaLikePrunesNonMatchingCatalogs()
    {
        MaterializedResult result = queryRunner.execute(
                "SELECT table_cat, table_schem, table_name " +
                        "FROM system.jdbc.tables " +
                        "WHERE table_schem LIKE 'target_s1%'");

        assertThat(result.getMaterializedRows())
                .extracting(row -> ImmutableList.of(row.getField(0), row.getField(1), row.getField(2)))
                .containsExactlyInAnyOrder(
                        ImmutableList.of("multi1", "target_s1", "t_target_s1"),
                        ImmutableList.of("multi1", "target_s1", "v_target_s1"));

        // Each catalog has listSchemaNames called once in applyFilter (no re-entry double call)
        for (CountingConnectorMetadata metadata : catalogMetadata.values()) {
            assertThat(metadata.getListSchemaNamesCalls()).isEqualTo(1);
        }

        // Only multi1 has schema target_s1; all other catalogs are pruned in applyFilter with 0 table lookups
        assertThat(catalogMetadata.get("multi1").getSchemaTableLookups()).containsExactly("target_s1");
        for (String catalog : ImmutableList.of(BIG_CATALOG, HUGE_CATALOG, "multi2", "multi3", "multi4", "multi5")) {
            assertThat(catalogMetadata.get(catalog).getSchemaTableLookups()).isEmpty();
        }
    }

    @Test
    public void testCatalogLikePushdown()
    {
        MaterializedResult result = queryRunner.execute(
                "SELECT count(*) " +
                        "FROM system.jdbc.tables " +
                        "WHERE table_cat LIKE 'multi1%'");

        // 10 schemas * 2 relations + 8 information_schema tables = 28
        assertThat(result.getOnlyValue()).isEqualTo(28L);

        // Catalogs excluded by table_cat LIKE 'multi1%' are never touched at all
        for (String catalog : ImmutableList.of(BIG_CATALOG, HUGE_CATALOG, "multi2", "multi3", "multi4", "multi5")) {
            assertThat(catalogMetadata.get(catalog).getListSchemaNamesCalls()).isEqualTo(0);
            assertThat(catalogMetadata.get(catalog).getSchemaTableLookups()).isEmpty();
        }
        assertThat(catalogMetadata.get("multi1").getCatalogWideRelationTypeCalls()).isEqualTo(1);
    }

    @Test
    public void testMultiCatalogSchemaLikeAvoidsCrossProductProbing()
    {
        MaterializedResult result = queryRunner.execute(
                "SELECT table_cat, table_schem, table_name " +
                        "FROM system.jdbc.tables " +
                        "WHERE table_cat LIKE 'multi%' AND table_schem LIKE 'shared\\_%' ESCAPE '\\'");

        assertThat(result.getMaterializedRows())
                .extracting(row -> ImmutableList.of(row.getField(0), row.getField(1), row.getField(2)))
                .containsExactlyInAnyOrder(
                        ImmutableList.of("multi1", "shared_a1", "t_shared_a1"),
                        ImmutableList.of("multi1", "shared_a1", "v_shared_a1"),
                        ImmutableList.of("multi1", "shared_a2", "t_shared_a2"),
                        ImmutableList.of("multi1", "shared_a2", "v_shared_a2"),
                        ImmutableList.of("multi2", "shared_b1", "t_shared_b1"),
                        ImmutableList.of("multi2", "shared_b1", "v_shared_b1"),
                        ImmutableList.of("multi2", "shared_b2", "t_shared_b2"),
                        ImmutableList.of("multi2", "shared_b2", "v_shared_b2"));

        // multi1 only queries its own schemas (never probes shared_b1 / shared_b2)
        assertThat(catalogMetadata.get("multi1").getSchemaTableLookups())
                .containsExactlyInAnyOrder("shared_a1", "shared_a2");
        // multi2 only queries its own schemas (never probes shared_a1 / shared_a2)
        assertThat(catalogMetadata.get("multi2").getSchemaTableLookups())
                .containsExactlyInAnyOrder("shared_b1", "shared_b2");
        // Non-matching catalogs multi3..multi5 have 0 table lookups
        for (String catalog : ImmutableList.of("multi3", "multi4", "multi5")) {
            assertThat(catalogMetadata.get(catalog).getSchemaTableLookups()).isEmpty();
        }
    }

    @Test
    public void testUnsoundOrPredicateNotOverPruned()
    {
        MaterializedResult result = queryRunner.execute(
                "SELECT table_schem, table_name " +
                        "FROM system.jdbc.tables " +
                        "WHERE table_cat = 'big' AND (table_schem = 's1' OR table_name = 't_s48')");

        assertThat(result.getMaterializedRows())
                .extracting(row -> ImmutableList.of(row.getField(0), row.getField(1)))
                .containsExactlyInAnyOrder(
                        ImmutableList.of("s1", "t_s1"),
                        ImmutableList.of("s1", "v_s1"),
                        ImmutableList.of("s48", "t_s48"));

        CountingConnectorMetadata big = catalogMetadata.get(BIG_CATALOG);
        // applyFilter does not over-prune; cursor falls back to catalog-wide scan
        assertThat(big.getCatalogWideRelationTypeCalls()).isEqualTo(1);
        assertThat(big.getSchemaTableLookups()).hasSize(50);
    }

    @Test
    public void testImpossibleSchemaNamesInDiscreteSet()
    {
        MaterializedResult result = queryRunner.execute(
                "SELECT table_schem, table_name " +
                        "FROM system.jdbc.tables " +
                        "WHERE table_cat = 'big' AND table_schem IN ('s1', 'UPPERCASE', '')");

        assertThat(result.getMaterializedRows())
                .extracting(row -> ImmutableList.of(row.getField(0), row.getField(1)))
                .containsExactlyInAnyOrder(
                        ImmutableList.of("s1", "t_s1"),
                        ImmutableList.of("s1", "v_s1"));

        CountingConnectorMetadata big = catalogMetadata.get(BIG_CATALOG);
        assertThat(big.getListSchemaNamesCalls()).isEqualTo(0);
        assertThat(big.getSchemaTableLookups()).containsExactly("s1");

        resetCounters();
        MaterializedResult empty = queryRunner.execute(
                "SELECT table_schem, table_name " +
                        "FROM system.jdbc.tables " +
                        "WHERE table_cat = 'big' AND table_schem IN ('UPPERCASE', '')");
        assertThat(empty.getMaterializedRows()).isEmpty();
        assertThat(big.getListSchemaNamesCalls()).isEqualTo(0);
        assertThat(big.getSchemaTableLookups()).isEmpty();
    }

    @Test
    public void testExceedingMaxDomainSizeDoesNotDoubleListSchemas()
    {
        // Leading wildcard keeps summary = ALL, so returning tupleDomain unchanged (instead of simplifying
        // to a range) prevents optimizer re-entry from calling listSchemaNames a second time in applyFilter.
        MaterializedResult result = queryRunner.execute(
                "SELECT count(*) " +
                        "FROM system.jdbc.tables " +
                        "WHERE table_schem LIKE '%huge_%'");

        // 110 schemas * 2 relations (TABLE + VIEW) = 220
        assertThat(result.getOnlyValue()).isEqualTo(220L);

        CountingConnectorMetadata huge = catalogMetadata.get(HUGE_CATALOG);
        // 1 listSchemaNames call in PruneEmptyPlansAfterScanPushdown + 1 in AddExchanges
        // (no iterative re-entry because tupleDomain is returned unchanged instead of simplified to a range)
        // + 1 in catalog-wide getRelationTypes = 3 total (would be 4 if simplified to a range)
        assertThat(huge.getListSchemaNamesCalls()).isEqualTo(3);
        assertThat(huge.getCatalogWideRelationTypeCalls()).isEqualTo(1);
    }

    @Test
    public void testNonMatchingTableTypeShortCircuits()
    {
        MaterializedResult result = queryRunner.execute(
                "SELECT * FROM system.jdbc.tables WHERE table_cat = 'big' AND table_type = 'SYSTEM TABLE'");

        assertThat(result.getMaterializedRows()).isEmpty();
        CountingConnectorMetadata big = catalogMetadata.get(BIG_CATALOG);
        assertThat(big.getListSchemaNamesCalls()).isEqualTo(0);
        assertThat(big.getSchemaTableLookups()).isEmpty();
    }

    @Test
    public void testNonMatchingSchemaLikeShortCircuits()
    {
        MaterializedResult result = queryRunner.execute(
                "SELECT * FROM system.jdbc.tables WHERE table_cat = 'big' AND table_schem LIKE 'does_not_exist%'");

        assertThat(result.getMaterializedRows()).isEmpty();
        CountingConnectorMetadata big = catalogMetadata.get(BIG_CATALOG);
        assertThat(big.getListSchemaNamesCalls()).isEqualTo(1);
        assertThat(big.getSchemaTableLookups()).isEmpty();
    }

    private static class CountingConnectorPlugin
            implements Plugin
    {
        private final Map<String, List<String>> schemasByCatalog;
        private final Map<String, CountingConnectorMetadata> catalogMetadata;

        CountingConnectorPlugin(Map<String, List<String>> schemasByCatalog, Map<String, CountingConnectorMetadata> catalogMetadata)
        {
            this.schemasByCatalog = requireNonNull(schemasByCatalog, "schemasByCatalog is null");
            this.catalogMetadata = requireNonNull(catalogMetadata, "catalogMetadata is null");
        }

        @Override
        public Iterable<ConnectorFactory> getConnectorFactories()
        {
            return ImmutableList.of(new ConnectorFactory()
            {
                @Override
                public String getName()
                {
                    return "counting";
                }

                @Override
                public Connector create(String catalogName, Map<String, String> config, ConnectorContext context)
                {
                    List<String> schemas = requireNonNull(schemasByCatalog.get(catalogName), "Missing schemas for " + catalogName);
                    CountingConnectorMetadata metadata = new CountingConnectorMetadata(schemas);
                    catalogMetadata.put(catalogName, metadata);
                    return new Connector()
                    {
                        @Override
                        public ConnectorTransactionHandle beginTransaction(IsolationLevel isolationLevel, boolean readOnly, boolean autoCommit)
                        {
                            return new ConnectorTransactionHandle() {};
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
            });
        }
    }

    private static class CountingConnectorMetadata
            implements ConnectorMetadata
    {
        private final List<String> schemas;
        private final Map<String, Map<SchemaTableName, RelationType>> relationsBySchema;
        private final AtomicInteger listSchemaNamesCalls = new AtomicInteger();
        private final AtomicInteger catalogWideRelationTypeCalls = new AtomicInteger();
        private final List<String> schemaTableLookups = new CopyOnWriteArrayList<>();

        CountingConnectorMetadata(List<String> schemas)
        {
            this.schemas = ImmutableList.copyOf(schemas);
            ImmutableMap.Builder<String, Map<SchemaTableName, RelationType>> builder = ImmutableMap.builder();
            for (String schema : schemas) {
                builder.put(schema, ImmutableMap.of(
                        new SchemaTableName(schema, "t_" + schema), RelationType.TABLE,
                        new SchemaTableName(schema, "v_" + schema), RelationType.VIEW));
            }
            this.relationsBySchema = builder.buildOrThrow();
        }

        public void reset()
        {
            listSchemaNamesCalls.set(0);
            catalogWideRelationTypeCalls.set(0);
            schemaTableLookups.clear();
        }

        public int getListSchemaNamesCalls()
        {
            return listSchemaNamesCalls.get();
        }

        public int getCatalogWideRelationTypeCalls()
        {
            return catalogWideRelationTypeCalls.get();
        }

        public List<String> getSchemaTableLookups()
        {
            return ImmutableList.copyOf(schemaTableLookups);
        }

        @Override
        public List<String> listSchemaNames(ConnectorSession session)
        {
            listSchemaNamesCalls.incrementAndGet();
            return schemas;
        }

        @Override
        public Map<SchemaTableName, RelationType> getRelationTypes(ConnectorSession session, Optional<String> schemaName)
        {
            if (schemaName.isPresent()) {
                schemaTableLookups.add(schemaName.get());
                return relationsBySchema.getOrDefault(schemaName.get(), ImmutableMap.of());
            }
            catalogWideRelationTypeCalls.incrementAndGet();
            ImmutableMap.Builder<SchemaTableName, RelationType> result = ImmutableMap.builder();
            for (String schema : listSchemaNames(session)) {
                schemaTableLookups.add(schema);
                result.putAll(relationsBySchema.getOrDefault(schema, ImmutableMap.of()));
            }
            return result.buildOrThrow();
        }
    }
}
