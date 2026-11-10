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
package io.trino.plugin.iceberg;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import io.trino.Session;
import io.trino.connector.MockConnectorFactory;
import io.trino.connector.MockConnectorPlugin;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.operator.OperatorStats;
import io.trino.spi.Page;
import io.trino.spi.QueryId;
import io.trino.spi.SplitWeight;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.connector.ConnectorAccessControl;
import io.trino.spi.connector.ConnectorMaterializedViewDefinition.WhenStaleBehavior;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorSplit;
import io.trino.spi.connector.ConnectorTableCredentials;
import io.trino.spi.connector.ConnectorTransactionHandle;
import io.trino.spi.connector.FixedSplitSource;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.function.FunctionProvider;
import io.trino.spi.function.table.AbstractConnectorTableFunction;
import io.trino.spi.function.table.Argument;
import io.trino.spi.function.table.ConnectorTableFunctionHandle;
import io.trino.spi.function.table.Descriptor;
import io.trino.spi.function.table.TableFunctionAnalysis;
import io.trino.spi.function.table.TableFunctionProcessorProvider;
import io.trino.spi.function.table.TableFunctionProcessorState;
import io.trino.spi.function.table.TableFunctionSplitProcessor;
import io.trino.spi.security.ConnectorIdentity;
import io.trino.spi.security.Identity;
import io.trino.sql.tree.ExplainType;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.MaterializedRow;
import io.trino.testing.QueryRunner;
import io.trino.testing.sql.TestTable;
import io.trino.testing.sql.TestView;
import org.apache.iceberg.DataOperations;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.TableProperties;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Instant;
import java.time.ZonedDateTime;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.collect.MoreCollectors.onlyElement;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.trino.plugin.iceberg.IcebergTableName.tableNameWithType;
import static io.trino.plugin.iceberg.IcebergTestUtils.FILE_IO_FACTORY;
import static io.trino.plugin.iceberg.IcebergTestUtils.getFileSystemFactory;
import static io.trino.server.testing.TestingTrinoServer.SESSION_START_TIME_PROPERTY;
import static io.trino.spi.function.table.ReturnTypeSpecification.GenericTable.GENERIC_TABLE;
import static io.trino.spi.function.table.TableFunctionProcessorState.Finished.FINISHED;
import static io.trino.spi.function.table.TableFunctionProcessorState.Processed.produced;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.testing.MaterializedResult.DEFAULT_PRECISION;
import static io.trino.testing.TestingAccessControlManager.TestingPrivilegeType.DROP_MATERIALIZED_VIEW;
import static io.trino.testing.TestingAccessControlManager.TestingPrivilegeType.EXECUTE_TABLE_PROCEDURE;
import static io.trino.testing.TestingAccessControlManager.TestingPrivilegeType.REFRESH_MATERIALIZED_VIEW;
import static io.trino.testing.TestingAccessControlManager.TestingPrivilegeType.RENAME_MATERIALIZED_VIEW;
import static io.trino.testing.TestingAccessControlManager.TestingPrivilegeType.SELECT_COLUMN;
import static io.trino.testing.TestingAccessControlManager.privilege;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static java.lang.String.format;
import static java.util.Locale.ENGLISH;
import static java.util.Map.entry;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public abstract class BaseIcebergMaterializedViewTest
        extends AbstractTestQueryFramework
{
    protected abstract String getSchemaDirectory();

    protected abstract String getStorageMetadataLocation(String materializedViewName);

    protected static MockConnectorPlugin createMockConnectorPlugin()
    {
        return new MockConnectorPlugin(MockConnectorFactory.builder()
                .withTableFunctions(ImmutableSet.of(new SequenceTableFunction()))
                .withFunctionProvider(Optional.of(new FunctionProvider()
                {
                    @Override
                    public TableFunctionProcessorProvider getTableFunctionProcessorProvider(ConnectorTableFunctionHandle functionHandle)
                    {
                        if (functionHandle instanceof SequenceTableFunctionHandle) {
                            return new SequenceTableFunctionProcessorProvider();
                        }
                        throw new IllegalArgumentException("This ConnectorTableFunctionHandle is not supported");
                    }
                }))
                .withTableFunctionSplitSources(functionHandle -> {
                    if (functionHandle instanceof SequenceTableFunctionHandle) {
                        return new FixedSplitSource(ImmutableList.of(new SequenceConnectorSplit()));
                    }
                    throw new IllegalArgumentException("This ConnectorTableFunctionHandle is not supported");
                })
                .build());
    }

    @BeforeAll
    public void setUp()
    {
        assertUpdate("CREATE TABLE base_table1(_bigint BIGINT, _date DATE) WITH (partitioning = ARRAY['_date'])");
        assertUpdate("INSERT INTO base_table1 VALUES (0, DATE '2019-09-08'), (1, DATE '2019-09-09'), (2, DATE '2019-09-09')", 3);
        assertUpdate("INSERT INTO base_table1 VALUES (3, DATE '2019-09-09'), (4, DATE '2019-09-10'), (5, DATE '2019-09-10')", 3);

        assertUpdate("CREATE TABLE base_table2 (_varchar VARCHAR, _bigint BIGINT, _date DATE) WITH (partitioning = ARRAY['_bigint', '_date'])");
        assertUpdate("INSERT INTO base_table2 VALUES ('a', 0, DATE '2019-09-08'), ('a', 1, DATE '2019-09-08'), ('a', 0, DATE '2019-09-09')", 3);
    }

    @Test
    public void testShowTables()
    {
        assertUpdate("CREATE MATERIALIZED VIEW materialized_view_show_tables_test AS SELECT * FROM base_table1");
        Set<String> expectedTables = ImmutableSet.of("base_table1", "base_table2", "materialized_view_show_tables_test");
        Set<String> actualTables = computeActual("SHOW TABLES").getOnlyColumnAsSet().stream()
                .map(String.class::cast)
                .collect(toImmutableSet());
        // containsAll rather than isEqualTo as the test is not singleThreaded
        assertThat(actualTables).containsAll(expectedTables);

        assertUpdate("DROP MATERIALIZED VIEW materialized_view_show_tables_test");
    }

    @Test
    public void testCommentColumnMaterializedView()
    {
        String viewColumnName = "_bigint";
        String materializedViewName = "test_materialized_view_" + randomNameSuffix();
        assertUpdate(format("CREATE MATERIALIZED VIEW %s AS SELECT * FROM base_table1", materializedViewName));
        assertUpdate(format("COMMENT ON COLUMN %s.%s IS 'new comment'", materializedViewName, viewColumnName));
        assertThat(getColumnComment(materializedViewName, viewColumnName)).isEqualTo("new comment");
        assertQuery(format("SELECT count(*) FROM %s", materializedViewName), "VALUES 6");
        assertUpdate(format("DROP MATERIALIZED VIEW %s", materializedViewName));
    }

    @Test
    public void testMaterializedViewsMetadata()
    {
        String materializedViewName = "test_materialized_view_" + randomNameSuffix();

        computeActual("CREATE TABLE small_region AS SELECT * FROM tpch.tiny.region LIMIT 1");
        computeActual(format("CREATE MATERIALIZED VIEW %s AS SELECT * FROM small_region LIMIT 1", materializedViewName));

        // test freshness update
        assertQuery(
                // TODO (https://github.com/trinodb/trino/issues/9039) remove redundant schema_name filter
                format("SELECT freshness FROM system.metadata.materialized_views WHERE catalog_name = CURRENT_CATALOG AND schema_name = CURRENT_SCHEMA AND name = '%s'", materializedViewName),
                "VALUES 'STALE'");

        computeActual(format("REFRESH MATERIALIZED VIEW %s", materializedViewName));

        assertQuery(
                // TODO (https://github.com/trinodb/trino/issues/9039) remove redundant schema_name filter
                format("SELECT freshness FROM system.metadata.materialized_views WHERE catalog_name = CURRENT_CATALOG AND schema_name = CURRENT_SCHEMA AND name = '%s'", materializedViewName),
                "VALUES 'FRESH'");

        assertUpdate("DROP TABLE small_region");
        assertUpdate("DROP MATERIALIZED VIEW " + materializedViewName);
    }

    @Test
    public void testCreateWithInvalidPropertyFails()
    {
        assertThatThrownBy(() -> computeActual("CREATE MATERIALIZED VIEW materialized_view_with_property " +
                "WITH (invalid_property = ARRAY['_date']) AS " +
                "SELECT _bigint, _date FROM base_table1"))
                .hasMessage("line 1:64: Catalog 'iceberg' materialized view property 'invalid_property' does not exist");
    }

    @Test
    public void testCreateWithDuplicateSourceTableSucceeds()
    {
        assertUpdate("" +
                "CREATE MATERIALIZED VIEW materialized_view_with_duplicate_source AS " +
                "SELECT _bigint, _date FROM base_table1 " +
                "UNION ALL " +
                "SELECT _bigint, _date FROM base_table1 ");

        assertUpdate("REFRESH MATERIALIZED VIEW materialized_view_with_duplicate_source", 12);

        assertQuery("SELECT count(*) FROM materialized_view_with_duplicate_source", "VALUES 12");
        assertUpdate("DROP MATERIALIZED VIEW materialized_view_with_duplicate_source");
    }

    @Test
    public void testShowCreate()
    {
        String schema = getSession().getSchema().orElseThrow();

        assertUpdate(
                """
                CREATE MATERIALIZED VIEW test_mv_show_create
                WITH (
                   partitioning = ARRAY['_date'],
                   format = 'ORC',
                   orc_bloom_filter_columns = ARRAY['_date'],
                   orc_bloom_filter_fpp = 0.1) AS
                SELECT _bigint, _date FROM base_table1
                """);
        assertQuery("SELECT COUNT(*) FROM test_mv_show_create", "VALUES 6");

        assertThat((String) computeScalar("SHOW CREATE MATERIALIZED VIEW test_mv_show_create"))
                .matches(
                        "\\QCREATE MATERIALIZED VIEW iceberg." + schema + ".test_mv_show_create\n" +
                                "WHEN STALE INLINE\n" +
                                "WITH (\n" +
                                "   format = 'ORC',\n" +
                                "   format_version = 2,\n" +
                                "   location = '" + getSchemaDirectory() + "/test_mv_show_create-\\E[0-9a-f]+\\Q',\n" +
                                "   orc_bloom_filter_columns = ARRAY['_date'],\n" +
                                "   orc_bloom_filter_fpp = 1E-1,\n" +
                                "   partitioning = ARRAY['_date'],\n" +
                                "   storage_schema = '" + schema + "'\n" +
                                ") AS\n" +
                                "SELECT\n" +
                                "  _bigint\n" +
                                ", _date\n" +
                                "FROM\n" +
                                "  base_table1");
        assertUpdate("DROP MATERIALIZED VIEW test_mv_show_create");
    }

    @Test
    public void testSystemMaterializedViewProperties()
    {
        assertThat(computeActual("SELECT * FROM system.metadata.materialized_view_properties WHERE catalog_name = 'iceberg'"))
                .contains(new MaterializedRow(DEFAULT_PRECISION, "iceberg", "partitioning", "[]", "array(varchar)", "Partition transforms"));
    }

    @Test
    public void testSessionCatalogSchema()
    {
        String schema = getSession().getSchema().orElseThrow();
        Session session = Session.builder(getSession())
                .setCatalog("tpch")
                .setSchema("tiny")
                .build();
        String qualifiedMaterializedViewName = "iceberg." + schema + ".materialized_view_session_test";
        assertUpdate(session, "CREATE MATERIALIZED VIEW " + qualifiedMaterializedViewName + " AS SELECT * FROM nation");
        assertQuery(session, "SELECT COUNT(*) FROM " + qualifiedMaterializedViewName, "VALUES 25");
        assertUpdate(session, "DROP MATERIALIZED VIEW " + qualifiedMaterializedViewName);

        session = Session.builder(getSession())
                .setCatalog(Optional.empty())
                .setSchema(Optional.empty())
                .build();
        assertUpdate(session, "CREATE MATERIALIZED VIEW " + qualifiedMaterializedViewName + " AS SELECT * FROM iceberg." + schema + ".base_table1");
        assertQuery(session, "SELECT COUNT(*) FROM " + qualifiedMaterializedViewName, "VALUES 6");
        assertUpdate(session, "DROP MATERIALIZED VIEW " + qualifiedMaterializedViewName);
    }

    @Test
    public void testDropIfExists()
    {
        String schema = getSession().getSchema().orElseThrow();
        assertQueryFails(
                "DROP MATERIALIZED VIEW non_existing_materialized_view",
                "line 1:1: Materialized view 'iceberg." + schema + ".non_existing_materialized_view' does not exist");
        assertUpdate("DROP MATERIALIZED VIEW IF EXISTS non_existing_materialized_view");
    }

    @Test
    public void testDropDenyPermission()
    {
        assertUpdate("CREATE MATERIALIZED VIEW materialized_view_drop_deny AS SELECT * FROM base_table1");
        assertAccessDenied(
                "DROP MATERIALIZED VIEW materialized_view_drop_deny",
                "Cannot drop materialized view .*.materialized_view_drop_deny.*",
                privilege("materialized_view_drop_deny", DROP_MATERIALIZED_VIEW));
        assertUpdate("DROP MATERIALIZED VIEW materialized_view_drop_deny");
    }

    @Test
    public void testRenameDenyPermission()
    {
        assertUpdate("CREATE MATERIALIZED VIEW materialized_view_rename_deny AS SELECT * FROM base_table1");
        assertAccessDenied(
                "ALTER MATERIALIZED VIEW materialized_view_rename_deny RENAME TO materialized_view_rename_deny_new",
                "Cannot rename materialized view .*.materialized_view_rename_deny.*",
                privilege("materialized_view_rename_deny", RENAME_MATERIALIZED_VIEW));
        assertUpdate("DROP MATERIALIZED VIEW materialized_view_rename_deny");
    }

    @Test
    public void testRefreshDenyPermission()
    {
        assertUpdate("CREATE MATERIALIZED VIEW materialized_view_refresh_deny AS SELECT * FROM base_table1");
        assertAccessDenied(
                "REFRESH MATERIALIZED VIEW materialized_view_refresh_deny",
                "Cannot refresh materialized view .*.materialized_view_refresh_deny.*",
                privilege("materialized_view_refresh_deny", REFRESH_MATERIALIZED_VIEW));

        assertUpdate("DROP MATERIALIZED VIEW materialized_view_refresh_deny");
    }

    @Test
    public void testCreateRefreshSelect()
    {
        Session session = getSession();

        // A very simple non-partitioned materialized view
        assertUpdate("CREATE MATERIALIZED VIEW materialized_view_no_part as select * from base_table1");
        // A non-partitioned materialized view with grouping and aggregation
        assertUpdate("CREATE MATERIALIZED VIEW materialized_view_agg as select _date, count(_date) as num_dates from base_table1 group by 1");
        // A partitioned materialized view with grouping and aggregation
        assertUpdate("CREATE MATERIALIZED VIEW materialized_view_part WITH (partitioning = ARRAY['_date']) as select _date, count(_date) as num_dates from base_table1 group by 1");
        // A non-partitioned join materialized view
        assertUpdate("CREATE MATERIALIZED VIEW materialized_view_join as " +
                "select t2._bigint, _varchar, t1._date from base_table1 t1, base_table2 t2 where t1._date = t2._date");
        // A partitioned join materialized view
        assertUpdate("CREATE MATERIALIZED VIEW materialized_view_join_part WITH (partitioning = ARRAY['_date', '_bigint']) as " +
                "select t1._bigint, _varchar, t2._date, sum(1) as my_sum from base_table1 t1, base_table2 t2 where t1._date = t2._date group by 1, 2, 3 order by 1, 2");

        // The tests here follow the pattern:
        // 1. Select the data from unrefreshed materialized view, verify the number of rows in the result
        // 2. Ensure that plan uses base tables and not the storage table
        // 3. Refresh the materialized view
        // 4. Select the data from refreshed materialized view, verify the number of rows in the result
        // 5. Ensure that the plan uses the storage table
        // 6. In some cases validate the result data
        assertThat(computeActual("SELECT * FROM materialized_view_no_part").getRowCount()).isEqualTo(6);
        assertThat(getExplainPlan("SELECT * FROM materialized_view_no_part", ExplainType.Type.IO))
                .contains("base_table1");
        assertUpdate("REFRESH MATERIALIZED VIEW materialized_view_no_part", 6);
        assertThat(computeActual("SELECT * FROM materialized_view_no_part").getRowCount()).isEqualTo(6);
        assertThat(getExplainPlan("SELECT * FROM materialized_view_no_part", ExplainType.Type.IO)).doesNotContain("base_table1");

        assertThat(computeActual("SELECT * FROM materialized_view_agg").getRowCount()).isEqualTo(3);
        assertThat(getExplainPlan("SELECT * FROM materialized_view_agg", ExplainType.Type.IO))
                .contains("base_table1");
        assertUpdate("REFRESH MATERIALIZED VIEW materialized_view_agg", 3);
        assertThat(computeActual("SELECT * FROM materialized_view_agg").getRowCount()).isEqualTo(3);
        assertThat(getExplainPlan("SELECT * FROM materialized_view_agg", ExplainType.Type.IO))
                .doesNotContain("base_table1");
        assertQuery(session, "SELECT * FROM materialized_view_agg", "VALUES (DATE '2019-09-10', 2)," +
                "(DATE '2019-09-08', 1), (DATE '2019-09-09', 3)");

        assertThat(computeActual("SELECT * FROM materialized_view_part").getRowCount()).isEqualTo(3);
        assertThat(getExplainPlan("SELECT * FROM materialized_view_part", ExplainType.Type.IO))
                .contains("base_table1");
        assertUpdate("REFRESH MATERIALIZED VIEW materialized_view_part", 3);
        assertThat(computeActual("SELECT * FROM materialized_view_part").getRowCount()).isEqualTo(3);
        assertThat(getExplainPlan("SELECT * FROM materialized_view_part", ExplainType.Type.IO)).doesNotContain("base_table1");

        assertThat(computeActual("SELECT * FROM materialized_view_join").getRowCount()).isEqualTo(5);
        assertThat(getExplainPlan("SELECT * FROM materialized_view_join", ExplainType.Type.IO)).contains("base_table1", "base_table2");
        assertUpdate("REFRESH MATERIALIZED VIEW materialized_view_join", 5);
        assertThat(computeActual("SELECT * FROM materialized_view_join").getRowCount()).isEqualTo(5);
        assertThat(getExplainPlan("SELECT * FROM materialized_view_join", ExplainType.Type.IO)).doesNotContain("base_table1", "base_table2");

        assertThat(computeActual("SELECT * FROM materialized_view_join_part").getRowCount()).isEqualTo(4);
        assertThat(getExplainPlan("SELECT * FROM materialized_view_join_part", ExplainType.Type.IO)).contains("base_table1", "base_table2");
        assertUpdate("REFRESH MATERIALIZED VIEW materialized_view_join_part", 4);
        assertThat(computeActual("SELECT * FROM materialized_view_join_part").getRowCount()).isEqualTo(4);
        assertThat(getExplainPlan("SELECT * FROM materialized_view_join_part", ExplainType.Type.IO)).doesNotContain("base_table1", "base_table2");
        assertQuery(session, "SELECT * FROM materialized_view_join_part", "VALUES (2, 'a', DATE '2019-09-09', 1), " +
                "(0, 'a', DATE '2019-09-08', 2), (3, 'a', DATE '2019-09-09', 1), (1, 'a', DATE '2019-09-09', 1)");

        assertUpdate("DROP MATERIALIZED VIEW materialized_view_no_part");
        assertUpdate("DROP MATERIALIZED VIEW materialized_view_agg");
        assertUpdate("DROP MATERIALIZED VIEW materialized_view_part");
        assertUpdate("DROP MATERIALIZED VIEW materialized_view_join");
        assertUpdate("DROP MATERIALIZED VIEW materialized_view_join_part");
    }

    @Test
    public void testTimeTravelOnMaterializedView()
    {
        String tableName = "test_time_travel_base_" + randomNameSuffix();
        String materializedViewName = "test_time_travel_mv_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " AS SELECT * FROM (VALUES 1, 2) t(x)", 2);
        assertUpdate("CREATE MATERIALIZED VIEW " + materializedViewName + " AS SELECT x FROM " + tableName);

        assertUpdate("REFRESH MATERIALIZED VIEW " + materializedViewName, 2);
        long firstSnapshotId = getStorageTableMetadata(materializedViewName).currentSnapshot().snapshotId();

        assertUpdate("INSERT INTO " + tableName + " VALUES 3", 1);
        assertUpdate("REFRESH MATERIALIZED VIEW " + materializedViewName, 1);
        long secondSnapshotId = getStorageTableMetadata(materializedViewName).currentSnapshot().snapshotId();
        assertThat(secondSnapshotId).isNotEqualTo(firstSnapshotId);

        assertThat(query("SELECT x FROM " + materializedViewName)).matches("VALUES 1, 2, 3");
        assertThat(query("SELECT x FROM " + materializedViewName + " FOR VERSION AS OF " + firstSnapshotId)).matches("VALUES 1, 2");
        assertThat(query("SELECT x FROM " + materializedViewName + " FOR VERSION AS OF " + secondSnapshotId)).matches("VALUES 1, 2, 3");

        long incorrectSnapshotId = secondSnapshotId + 1;
        assertThat(query("SELECT x FROM " + materializedViewName + " FOR VERSION AS OF " + incorrectSnapshotId))
                .failure()
                .hasMessageContaining("Iceberg snapshot ID does not exists: " + incorrectSnapshotId);

        assertUpdate("DROP MATERIALIZED VIEW " + materializedViewName);
        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testTimeTravelOnStaleMaterializedView()
    {
        for (WhenStaleBehavior whenStale : WhenStaleBehavior.values()) {
            testTimeTravelOnStaleMaterializedView(whenStale);
        }
    }

    private void testTimeTravelOnStaleMaterializedView(WhenStaleBehavior whenStale)
    {
        String tableName = "test_time_travel_stale_base_" + randomNameSuffix();
        String materializedViewName = "test_time_travel_stale_mv_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " AS SELECT * FROM (VALUES 1, 2) t(x)", 2);
        assertUpdate("CREATE MATERIALIZED VIEW " + materializedViewName + " GRACE PERIOD INTERVAL '0' SECOND WHEN STALE " + whenStale.name() + " AS SELECT x FROM " + tableName);
        assertUpdate("REFRESH MATERIALIZED VIEW " + materializedViewName, 2);
        long snapshotId = getStorageTableMetadata(materializedViewName).currentSnapshot().snapshotId();

        assertUpdate("INSERT INTO " + tableName + " VALUES 3", 1);
        assertQuery(
                "SELECT freshness FROM system.metadata.materialized_views WHERE catalog_name = CURRENT_CATALOG AND schema_name = CURRENT_SCHEMA AND name = '" + materializedViewName + "'",
                "VALUES 'STALE'");

        switch (whenStale) {
            case INLINE -> assertThat(query("SELECT x FROM " + materializedViewName)).matches("VALUES 1, 2, 3");
            case FAIL -> assertThat(query("SELECT x FROM " + materializedViewName)).failure().hasMessageContaining("is stale");
        }
        // Versioned reads use the storage table snapshot regardless of freshness
        assertThat(query("SELECT x FROM " + materializedViewName + " FOR VERSION AS OF " + snapshotId)).matches("VALUES 1, 2");

        assertUpdate("DROP MATERIALIZED VIEW " + materializedViewName);
        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testTimeTravelOnReplacedMaterializedViewWithDifferentSchema()
    {
        String tableName = "test_time_travel_replace_base_" + randomNameSuffix();
        String materializedViewName = "test_time_travel_replace_mv_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " AS SELECT * FROM (VALUES (1, 'a'), (2, 'b')) t(x, y)", 2);
        assertUpdate("CREATE MATERIALIZED VIEW " + materializedViewName + " AS SELECT x FROM " + tableName);
        assertUpdate("REFRESH MATERIALIZED VIEW " + materializedViewName, 2);
        long originalSnapshotId = getStorageTableMetadata(materializedViewName).currentSnapshot().snapshotId();

        assertUpdate("CREATE OR REPLACE MATERIALIZED VIEW " + materializedViewName + " AS SELECT x, y FROM " + tableName);
        assertUpdate("REFRESH MATERIALIZED VIEW " + materializedViewName, 2);
        long replacedSnapshotId = getStorageTableMetadata(materializedViewName).currentSnapshot().snapshotId();
        assertThat(replacedSnapshotId).isNotEqualTo(originalSnapshotId);

        assertThat(query("SELECT * FROM " + materializedViewName)).matches("VALUES (1, VARCHAR 'a'), (2, VARCHAR 'b')");
        assertThat(query("SELECT * FROM " + materializedViewName + " FOR VERSION AS OF " + replacedSnapshotId))
                .matches("VALUES (1, VARCHAR 'a'), (2, VARCHAR 'b')");
        // The snapshot predates the replace, so its schema no longer matches the current materialized view definition
        assertThat(query("SELECT * FROM " + materializedViewName + " FOR VERSION AS OF " + originalSnapshotId))
                .failure()
                .hasMessageContaining("storage table column count (1) does not match column count derived from the materialized view query analysis (2)");

        assertUpdate("DROP MATERIALIZED VIEW " + materializedViewName);
        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testDetectStaleness()
    {
        // Base tables and materialized views for staleness check
        assertUpdate("CREATE TABLE base_table3(_bigint BIGINT, _date DATE) WITH (partitioning = ARRAY['_date'])");
        assertUpdate("INSERT INTO base_table3 VALUES (0, DATE '2019-09-08'), (1, DATE '2019-09-09'), (2, DATE '2019-09-09')", 3);

        assertUpdate("CREATE TABLE base_table4 (_varchar VARCHAR, _bigint BIGINT, _date DATE) WITH (partitioning = ARRAY['_bigint', '_date'])");
        assertUpdate("INSERT INTO base_table4 VALUES ('a', 0, DATE '2019-09-08'), ('a', 1, DATE '2019-09-08'), ('a', 0, DATE '2019-09-09')", 3);

        // A partitioned materialized view with grouping and aggregation
        assertUpdate("CREATE MATERIALIZED VIEW materialized_view_part_stale WITH (partitioning = ARRAY['_date']) AS SELECT _date, count(_date) AS num_dates FROM base_table3 GROUP BY 1");
        // A non-partitioned join materialized view
        assertUpdate("CREATE MATERIALIZED VIEW materialized_view_join_stale as " +
                "SELECT t2._bigint, _varchar, t1._date FROM base_table3 t1, base_table4 t2 WHERE t1._date = t2._date");
        // A partitioned join materialized view
        assertUpdate("CREATE MATERIALIZED VIEW materialized_view_join_part_stale WITH (partitioning = ARRAY['_date', '_bigint']) as " +
                "SELECT t1._bigint, _varchar, t2._date, sum(1) AS my_sum FROM base_table3 t1, base_table4 t2 WHERE t1._date = t2._date GROUP BY 1, 2, 3 ORDER BY 1, 2");

        // Ensure that when data is inserted into base table, materialized view is rendered stale. Note that, currently updates and deletes to/from iceberg tables is not supported.
        assertUpdate("REFRESH MATERIALIZED VIEW materialized_view_part_stale", 2);
        assertUpdate("REFRESH MATERIALIZED VIEW materialized_view_join_stale", 4);
        assertUpdate("REFRESH MATERIALIZED VIEW materialized_view_join_part_stale", 3);

        assertUpdate("INSERT INTO base_table3 VALUES (3, DATE '2019-09-09'), (4, DATE '2019-09-10'), (5, DATE '2019-09-10')", 3);
        assertThat(getExplainPlan("SELECT * FROM materialized_view_part_stale", ExplainType.Type.IO))
                .doesNotContain("base_table");

        assertThat(getExplainPlan("SELECT * FROM materialized_view_join_stale", ExplainType.Type.IO))
                .doesNotContain("base_table");

        assertThat(getExplainPlan("SELECT * FROM materialized_view_join_part_stale", ExplainType.Type.IO))
                .doesNotContain("base_table");

        assertUpdate("REFRESH MATERIALIZED VIEW materialized_view_part_stale", 3);
        assertUpdate("REFRESH MATERIALIZED VIEW materialized_view_join_stale", 5);
        assertUpdate("REFRESH MATERIALIZED VIEW materialized_view_join_part_stale", 4);

        assertThat(getExplainPlan("SELECT * FROM materialized_view_part_stale", ExplainType.Type.IO))
                .doesNotContain("base_table3");

        assertThat(getExplainPlan("SELECT * FROM materialized_view_join_stale", ExplainType.Type.IO))
                .doesNotContain("base_table3", "base_table4");

        assertThat(getExplainPlan("SELECT * FROM materialized_view_join_part_stale", ExplainType.Type.IO))
                .doesNotContain("base_table3", "base_table4");

        assertUpdate("DROP TABLE base_table3");
        assertUpdate("DROP TABLE base_table4");
        assertUpdate("DROP MATERIALIZED VIEW materialized_view_part_stale");
        assertUpdate("DROP MATERIALIZED VIEW materialized_view_join_stale");
        assertUpdate("DROP MATERIALIZED VIEW materialized_view_join_part_stale");
    }

    @Test
    public void testMaterializedViewOnExpiredTable()
    {
        Session sessionWithShortRetentionUnlocked = Session.builder(getSession())
                .setCatalogSessionProperty("iceberg", "expire_snapshots_min_retention", "0s")
                .build();

        assertUpdate("CREATE TABLE mv_on_expired_base_table AS SELECT 10 a", 1);
        assertUpdate(
                """
                CREATE MATERIALIZED VIEW mv_on_expired_the_mv
                GRACE PERIOD INTERVAL '0' SECOND
                AS SELECT sum(a) s FROM mv_on_expired_base_table""");

        assertUpdate("REFRESH MATERIALIZED VIEW mv_on_expired_the_mv", 1);
        // View is fresh
        assertThat(query("TABLE mv_on_expired_the_mv"))
                .matches("VALUES BIGINT '10'");

        // Create two new snapshots
        assertUpdate("INSERT INTO mv_on_expired_base_table VALUES 7", 1);
        assertUpdate("INSERT INTO mv_on_expired_base_table VALUES 5", 1);

        // Expire snapshots, so that the original one is not live and not parent of any live
        computeActual(sessionWithShortRetentionUnlocked, "ALTER TABLE mv_on_expired_base_table EXECUTE EXPIRE_SNAPSHOTS (retention_threshold => '0s')");

        // View still can be queried
        assertThat(query("TABLE mv_on_expired_the_mv"))
                .matches("VALUES BIGINT '22'");

        // View can also be refreshed
        assertUpdate("REFRESH MATERIALIZED VIEW mv_on_expired_the_mv", 1);
        assertThat(query("TABLE mv_on_expired_the_mv"))
                .matches("VALUES BIGINT '22'");

        assertUpdate("DROP TABLE mv_on_expired_base_table");
        assertUpdate("DROP MATERIALIZED VIEW mv_on_expired_the_mv");
    }

    @Test
    public void testMaterializedViewOnTableRolledBack()
    {
        assertUpdate("CREATE TABLE mv_on_rolled_back_base_table(a integer)");
        assertUpdate(
                """
                CREATE MATERIALIZED VIEW mv_on_rolled_back_the_mv
                GRACE PERIOD INTERVAL '0' SECOND
                AS SELECT sum(a) s FROM mv_on_rolled_back_base_table""");

        // Create some snapshots
        assertUpdate("INSERT INTO mv_on_rolled_back_base_table VALUES 4", 1);
        long firstSnapshot = getLatestSnapshotId("mv_on_rolled_back_base_table");
        assertUpdate("INSERT INTO mv_on_rolled_back_base_table VALUES 8", 1);

        // Base MV on a snapshot "in the future"
        assertUpdate("REFRESH MATERIALIZED VIEW mv_on_rolled_back_the_mv", 1);
        assertUpdate(format("ALTER TABLE mv_on_rolled_back_base_table EXECUTE rollback_to_snapshot(%s)", firstSnapshot));

        // View still can be queried
        assertThat(query("TABLE mv_on_rolled_back_the_mv"))
                .matches("VALUES BIGINT '4'");

        // View can also be refreshed
        assertUpdate("REFRESH MATERIALIZED VIEW mv_on_rolled_back_the_mv", 1);
        assertThat(query("TABLE mv_on_rolled_back_the_mv"))
                .matches("VALUES BIGINT '4'");

        assertUpdate("DROP TABLE mv_on_rolled_back_base_table");
        assertUpdate("DROP MATERIALIZED VIEW mv_on_rolled_back_the_mv");
    }

    @Test
    public void testSqlFeatures()
    {
        String schema = getSession().getSchema().orElseThrow();

        // Materialized views to test SQL features
        assertUpdate("CREATE MATERIALIZED VIEW materialized_view_window WITH (partitioning = ARRAY['_date']) AS SELECT _date, " +
                "sum(_bigint) OVER (PARTITION BY _date ORDER BY _date) as sum_ints from base_table1");
        assertUpdate("REFRESH MATERIALIZED VIEW materialized_view_window", 6);
        assertUpdate("CREATE MATERIALIZED VIEW materialized_view_union WITH (partitioning = ARRAY['_date']) AS " +
                "select _date, count(_date) as num_dates from base_table1 group by 1 UNION " +
                "select _date, count(_date) as num_dates from base_table2 group by 1");
        assertUpdate("REFRESH MATERIALIZED VIEW materialized_view_union", 5);
        assertUpdate("CREATE MATERIALIZED VIEW materialized_view_subquery WITH (partitioning = ARRAY['_date']) AS " +
                "SELECT _date, count(_date) AS num_dates FROM base_table1 WHERE _date = (select max(_date) FROM base_table2) GROUP BY 1");
        assertUpdate("REFRESH MATERIALIZED VIEW materialized_view_subquery", 1);

        // This set of tests intend to test various SQL features in the context of materialized views. It also tests commands pertaining to materialized views.
        assertThat(getExplainPlan("SELECT * FROM materialized_view_window", ExplainType.Type.IO))
                .doesNotContain("base_table1");
        assertThat(getExplainPlan("SELECT * FROM materialized_view_union", ExplainType.Type.IO))
                .doesNotContain("base_table1");
        assertThat(getExplainPlan("SELECT * FROM materialized_view_subquery", ExplainType.Type.IO))
                .doesNotContain("base_table1");

        String qualifiedMaterializedViewName = "iceberg." + schema + ".materialized_view_window";
        assertQueryFails(
                "SHOW CREATE VIEW materialized_view_window",
                "line 1:1: Relation '" + qualifiedMaterializedViewName + "' is a materialized view, not a view");

        assertThat((String) computeScalar("SHOW CREATE MATERIALIZED VIEW materialized_view_window"))
                .matches("\\QCREATE MATERIALIZED VIEW " + qualifiedMaterializedViewName + "\n" +
                        "WHEN STALE INLINE\n" +
                        "WITH (\n" +
                        "   format = 'PARQUET',\n" +
                        "   format_version = 2,\n" +
                        "   location = '" + getSchemaDirectory() + "/materialized_view_window-\\E[0-9a-f]+\\Q',\n" +
                        "   partitioning = ARRAY['_date'],\n" +
                        "   storage_schema = '" + schema + "'\n" +
                        ") AS\n" +
                        "SELECT\n" +
                        "  _date\n" +
                        ", sum(_bigint) OVER (PARTITION BY _date ORDER BY _date ASC) sum_ints\n" +
                        "FROM\n" +
                        "  base_table1");

        assertQueryFails(
                "INSERT INTO materialized_view_window VALUES (0, '2019-09-08'), (1, DATE '2019-09-09'), (2, DATE '2019-09-09')",
                "line 1:1: Inserting into materialized views is not supported");

        computeScalar("EXPLAIN (TYPE LOGICAL) REFRESH MATERIALIZED VIEW materialized_view_window");
        computeScalar("EXPLAIN (TYPE DISTRIBUTED) REFRESH MATERIALIZED VIEW materialized_view_window");
        computeScalar("EXPLAIN (TYPE VALIDATE) REFRESH MATERIALIZED VIEW materialized_view_window");
        computeScalar("EXPLAIN (TYPE IO) REFRESH MATERIALIZED VIEW materialized_view_window");
        computeScalar("EXPLAIN ANALYZE REFRESH MATERIALIZED VIEW materialized_view_window");

        assertUpdate("DROP MATERIALIZED VIEW materialized_view_window");
        assertUpdate("DROP MATERIALIZED VIEW materialized_view_union");
        assertUpdate("DROP MATERIALIZED VIEW materialized_view_subquery");
    }

    @Test
    public void testReplace()
    {
        // Materialized view to test 'replace' feature
        assertUpdate("CREATE MATERIALIZED VIEW materialized_view_replace WITH (partitioning = ARRAY['_date']) AS SELECT _date, count(_date) AS num_dates FROM base_table1 GROUP BY 1");

        assertUpdate("REFRESH MATERIALIZED VIEW materialized_view_replace", 3);
        TableMetadata storageMetadata = getStorageTableMetadata("materialized_view_replace");
        List<Snapshot> storageSnapshots = storageMetadata.snapshots();
        String storageTableUuid = storageMetadata.uuid();
        String storageTableLocation = storageMetadata.location();
        assertThat(storageSnapshots).hasSize(2);

        assertUpdate("CREATE OR REPLACE MATERIALIZED VIEW materialized_view_replace WITH (format='AVRO') AS SELECT sum(1) AS num_rows FROM base_table2");
        storageMetadata = getStorageTableMetadata("materialized_view_replace");
        assertThat(storageMetadata.uuid()).isEqualTo(storageTableUuid);
        assertThat(storageMetadata.properties()).contains(entry(TableProperties.DEFAULT_FILE_FORMAT, "AVRO"));
        assertThat(storageMetadata.snapshots()).hasSize(3).containsAll(storageSnapshots);
        storageSnapshots = storageMetadata.snapshots();

        assertThat(getExplainPlan("SELECT * FROM materialized_view_replace", ExplainType.Type.IO))
                .contains("base_table2");

        assertUpdate("REFRESH MATERIALIZED VIEW materialized_view_replace", 1);
        storageMetadata = getStorageTableMetadata("materialized_view_replace");
        assertThat(storageMetadata.snapshots()).hasSize(5).containsAll(storageSnapshots);

        computeScalar("SELECT * FROM materialized_view_replace");
        assertThat(query("SELECT * FROM materialized_view_replace"))
                .matches("VALUES BIGINT '3'");

        assertUpdate("CREATE OR REPLACE MATERIALIZED VIEW materialized_view_replace WITH (format='PARQUET', location ='" + storageTableLocation + "') AS SELECT * FROM base_table1");
        assertThat(getExplainPlan("SELECT * FROM materialized_view_replace", ExplainType.Type.IO))
                .contains("base_table1");
        storageMetadata = getStorageTableMetadata("materialized_view_replace");
        assertThat(storageMetadata.uuid()).isEqualTo(storageTableUuid);
        assertThat(storageMetadata.properties()).contains(entry(TableProperties.DEFAULT_FILE_FORMAT, "PARQUET"));
        assertThat(storageMetadata.snapshots()).hasSize(6).containsAll(storageSnapshots);

        assertUpdate("DROP MATERIALIZED VIEW materialized_view_replace");
    }

    @Test
    public void testRefreshOnPinnedSourceDoesNotRewriteStorage()
    {
        String viewName = "pinned_source_mv" + randomNameSuffix();
        try (TestTable source = newTrinoTable("pinned_source", "AS SELECT 1 AS value")) {
            long pinnedSnapshotId = (long) computeScalar("SELECT snapshot_id FROM \"" + source.getName() + "$snapshots\"");
            assertUpdate("CREATE MATERIALIZED VIEW " + viewName + " GRACE PERIOD INTERVAL '1' DAY " +
                    "AS SELECT value FROM " + source.getName() + " FOR VERSION AS OF " + pinnedSnapshotId);

            assertUpdate("REFRESH MATERIALIZED VIEW " + viewName, 1);
            List<Snapshot> storageSnapshotsAfterFirstRefresh = getStorageTableMetadata(viewName).snapshots();
            assertThat(query("SELECT * FROM " + viewName)).matches("VALUES 1");

            // Advance the source past the pinned snapshot. The view still reads the pinned snapshot.
            assertUpdate("INSERT INTO " + source.getName() + " VALUES 2", 1);
            assertThat(query("SELECT * FROM " + viewName)).matches("VALUES 1");

            // The pinned snapshot is unchanged, so the incremental interval is empty and the refreshes write no rows.
            assertUpdate("REFRESH MATERIALIZED VIEW " + viewName, 0);
            assertUpdate("REFRESH MATERIALIZED VIEW " + viewName, 0);

            List<Snapshot> storageSnapshots = getStorageTableMetadata(viewName).snapshots();
            assertThat(storageSnapshots).startsWith(storageSnapshotsAfterFirstRefresh.toArray(Snapshot[]::new));
            List<Snapshot> refreshSnapshots = storageSnapshots.subList(storageSnapshotsAfterFirstRefresh.size(), storageSnapshots.size());
            assertThat(refreshSnapshots).hasSize(2);
            assertThat(refreshSnapshots).allSatisfy(snapshot -> {
                assertThat(snapshot.operation()).isEqualTo(DataOperations.APPEND);
                assertThat(snapshot.summary().getOrDefault("added-data-files", "0")).isEqualTo("0");
                assertThat(snapshot.summary().get("total-data-files"))
                        .isEqualTo(storageSnapshotsAfterFirstRefresh.getLast().summary().get("total-data-files"));
            });
            assertThat(query("SELECT * FROM " + viewName)).matches("VALUES 1");
        }
        finally {
            assertUpdate("DROP MATERIALIZED VIEW IF EXISTS " + viewName);
        }
    }

    @Test
    public void testCommentDoesNotAffectStorageTable()
    {
        String materializedViewName = "test_comment_materialized_view" + randomNameSuffix();
        assertUpdate("CREATE MATERIALIZED VIEW " + materializedViewName + " AS SELECT _date, count(_date) AS num_dates FROM base_table1 GROUP BY 1");
        assertUpdate("REFRESH MATERIALIZED VIEW " + materializedViewName, 3);

        TableMetadata storageMetadataBefore = getStorageTableMetadata(materializedViewName);
        String storageTableUuid = storageMetadataBefore.uuid();
        List<Snapshot> storageSnapshotsBefore = storageMetadataBefore.snapshots();

        assertUpdate("COMMENT ON MATERIALIZED VIEW " + materializedViewName + " IS 'new comment'");
        assertThat((String) computeScalar("SHOW CREATE MATERIALIZED VIEW " + materializedViewName)).contains("COMMENT 'new comment'");

        TableMetadata storageMetadataAfter = getStorageTableMetadata(materializedViewName);
        assertThat(storageMetadataAfter.uuid()).isEqualTo(storageTableUuid);
        assertThat(storageMetadataAfter.snapshots()).isEqualTo(storageSnapshotsBefore);

        assertUpdate("DROP MATERIALIZED VIEW " + materializedViewName);
    }

    @Test
    public void testReplaceWithLegacyMetastoreStorage()
    {
        String schemaName = getSession().getSchema().orElseThrow();
        String materializedViewName = "test_materialized_view_replace_legacy" + randomNameSuffix();
        // Materialized view to test 'replace' feature
        assertUpdate(format("CREATE MATERIALIZED VIEW iceberg_legacy_mv.%1$s.%2$s WITH (partitioning = ARRAY['_date']) AS SELECT _date, count(_date) AS num_dates FROM iceberg.%1$s.base_table1 GROUP BY 1", schemaName, materializedViewName));
        String storageTableName = (String) computeScalar("SELECT storage_table FROM system.metadata.materialized_views WHERE catalog_name = CURRENT_CATALOG AND schema_name = CURRENT_SCHEMA AND name = '" + materializedViewName + "'");

        assertUpdate(format("REFRESH MATERIALIZED VIEW iceberg_legacy_mv.%s.%s", schemaName, materializedViewName), 3);
        TableMetadata storageMetadata = getStorageTableMetadata(storageTableName);
        String storageTableUuid = storageMetadata.uuid();
        List<Snapshot> storageSnapshots = storageMetadata.snapshots();
        assertThat(storageSnapshots).hasSize(3);

        assertUpdate(format("CREATE OR REPLACE MATERIALIZED VIEW iceberg_legacy_mv.%1$s.%2$s WITH (format='AVRO') AS SELECT sum(1) AS num_rows FROM iceberg.%1$s.base_table2", schemaName, materializedViewName));
        storageMetadata = getStorageTableMetadata(storageTableName);
        assertThat(storageMetadata.uuid()).isEqualTo(storageTableUuid);
        assertThat(storageMetadata.properties()).contains(entry(TableProperties.DEFAULT_FILE_FORMAT, "AVRO"));
        assertThat(storageMetadata.snapshots()).hasSize(4).containsAll(storageSnapshots);
        storageSnapshots = storageMetadata.snapshots();

        assertThat(getExplainPlan(format("SELECT * FROM iceberg_legacy_mv.%s.%s", schemaName, materializedViewName), ExplainType.Type.IO))
                .contains("base_table2");

        assertUpdate(format("REFRESH MATERIALIZED VIEW iceberg_legacy_mv.%s.%s", schemaName, materializedViewName), 1);
        storageMetadata = getStorageTableMetadata(storageTableName);
        // REFRESH performs "delete" and new data "append"
        assertThat(storageMetadata.snapshots()).hasSize(6).containsAll(storageSnapshots);

        computeScalar(format("SELECT * FROM iceberg_legacy_mv.%s.%s", schemaName, materializedViewName));
        assertThat(query(format("SELECT * FROM iceberg_legacy_mv.%s.%s", schemaName, materializedViewName)))
                .matches("VALUES BIGINT '3'");

        // CREATE OR REPLACE without specifying location
        assertUpdate(format("CREATE OR REPLACE MATERIALIZED VIEW iceberg_legacy_mv.%s.%s WITH (format='PARQUET') AS SELECT * FROM base_table1", schemaName, materializedViewName));
        assertThat(getExplainPlan(format("SELECT * FROM iceberg_legacy_mv.%s.%s", schemaName, materializedViewName), ExplainType.Type.IO))
                .contains("base_table1");
        storageMetadata = getStorageTableMetadata(storageTableName);
        assertThat(storageMetadata.uuid()).isEqualTo(storageTableUuid);
        assertThat(storageMetadata.properties()).contains(entry(TableProperties.DEFAULT_FILE_FORMAT, "PARQUET"));
        assertThat(storageMetadata.snapshots()).hasSize(7).containsAll(storageSnapshots);

        assertUpdate(format("DROP MATERIALIZED VIEW iceberg_legacy_mv.%s.%s", schemaName, materializedViewName));
    }

    @Test
    public void testReplaceWithLocation()
    {
        // Avoid location conflicts with the file metastore
        String materializedViewLocation = getSchemaDirectory() + "/materialized_view_replace_location" + randomNameSuffix();
        // Materialized view to test 'replace' feature
        assertUpdate("CREATE MATERIALIZED VIEW materialized_view_replace_location WITH (location='" + materializedViewLocation + "', partitioning = ARRAY['_date']) AS SELECT _date, count(_date) AS num_dates FROM base_table1 GROUP BY 1");

        assertUpdate("REFRESH MATERIALIZED VIEW materialized_view_replace_location", 3);
        TableMetadata storageMetadata = getStorageTableMetadata("materialized_view_replace_location");
        String storageTableUuid = storageMetadata.uuid();
        List<Snapshot> storageSnapshots = storageMetadata.snapshots();
        assertThat(storageSnapshots).hasSize(2);

        assertUpdate("CREATE OR REPLACE MATERIALIZED VIEW materialized_view_replace_location WITH (location='" + materializedViewLocation + "', format='AVRO') AS SELECT sum(1) AS num_rows FROM base_table2");
        storageMetadata = getStorageTableMetadata("materialized_view_replace_location");
        assertThat(storageMetadata.uuid()).isEqualTo(storageTableUuid);
        assertThat(storageMetadata.properties()).contains(entry(TableProperties.DEFAULT_FILE_FORMAT, "AVRO"));
        assertThat(storageMetadata.snapshots()).hasSize(3).containsAll(storageSnapshots);
        storageSnapshots = storageMetadata.snapshots();

        assertThat(getExplainPlan("SELECT * FROM materialized_view_replace_location", ExplainType.Type.IO))
                .contains("base_table2");

        assertUpdate("REFRESH MATERIALIZED VIEW materialized_view_replace_location", 1);
        storageMetadata = getStorageTableMetadata("materialized_view_replace_location");
        // REFRESH performs "delete" and new data "append"
        assertThat(storageMetadata.snapshots()).hasSize(5).containsAll(storageSnapshots);

        computeScalar("SELECT * FROM materialized_view_replace_location");
        assertThat(query("SELECT * FROM materialized_view_replace_location"))
                .matches("VALUES BIGINT '3'");

        assertUpdate("CREATE OR REPLACE MATERIALIZED VIEW materialized_view_replace_location WITH (format = 'PARQUET') AS SELECT * FROM base_table1");
        assertThat(getExplainPlan("SELECT * FROM materialized_view_replace_location", ExplainType.Type.IO))
                .contains("base_table1");
        storageMetadata = getStorageTableMetadata("materialized_view_replace_location");
        assertThat(storageMetadata.uuid()).isEqualTo(storageTableUuid);
        assertThat(storageMetadata.properties()).contains(entry(TableProperties.DEFAULT_FILE_FORMAT, "PARQUET"));
        assertThat(storageMetadata.snapshots()).hasSize(6).containsAll(storageSnapshots);

        String newMaterializedViewLocation = getSchemaDirectory() + "/new_materialized_view_replace_location" + randomNameSuffix();
        assertThatThrownBy(() -> computeActual("CREATE OR REPLACE MATERIALIZED VIEW materialized_view_replace_location WITH (location='" + newMaterializedViewLocation + "') as select 1 as data"))
                .hasMessage("The provided location '%s' does not match the existing storage table location '%s'".formatted(newMaterializedViewLocation, materializedViewLocation));
        assertUpdate("DROP MATERIALIZED VIEW materialized_view_replace_location");
    }

    @Test
    public void testReplaceWithLegacyMetastoreStorageWithLocation()
    {
        String schemaName = getSession().getSchema().orElseThrow();
        String materializedViewName = "test_materialized_view_replace_legacy" + randomNameSuffix();
        // Avoid location conflicts with the file metastore
        String storageTableLocation = getSchemaDirectory() + "/" + materializedViewName + "location";

        // Materialized view to test 'replace' feature
        assertUpdate(format("CREATE MATERIALIZED VIEW iceberg_legacy_mv.%1$s.%2$s WITH (partitioning = ARRAY['_date'], location='%3$s') AS SELECT _date, count(_date) AS num_dates FROM iceberg.%1$s.base_table1 GROUP BY 1", schemaName, materializedViewName, storageTableLocation));
        String storageTableName = (String) computeScalar("SELECT storage_table FROM system.metadata.materialized_views WHERE catalog_name = CURRENT_CATALOG AND schema_name = CURRENT_SCHEMA AND name = '" + materializedViewName + "'");

        assertUpdate(format("REFRESH MATERIALIZED VIEW iceberg_legacy_mv.%s.%s", schemaName, materializedViewName), 3);
        TableMetadata storageMetadata = getStorageTableMetadata(storageTableName);
        String storageTableUuid = storageMetadata.uuid();
        List<Snapshot> storageSnapshots = storageMetadata.snapshots();
        assertThat(storageSnapshots).hasSize(3);

        assertUpdate(format("CREATE OR REPLACE MATERIALIZED VIEW iceberg_legacy_mv.%1$s.%2$s WITH (location='%3$s', format='AVRO') AS SELECT sum(1) AS num_rows FROM iceberg.%1$s.base_table2", schemaName, materializedViewName, storageTableLocation));
        storageMetadata = getStorageTableMetadata(storageTableName);
        assertThat(storageMetadata.uuid()).isEqualTo(storageTableUuid);
        assertThat(storageMetadata.properties()).contains(entry(TableProperties.DEFAULT_FILE_FORMAT, "AVRO"));
        assertThat(storageMetadata.snapshots()).hasSize(4).containsAll(storageSnapshots);
        storageSnapshots = storageMetadata.snapshots();

        assertThat(getExplainPlan(format("SELECT * FROM iceberg_legacy_mv.%s.%s", schemaName, materializedViewName), ExplainType.Type.IO))
                .contains("base_table2");

        assertUpdate(format("REFRESH MATERIALIZED VIEW iceberg_legacy_mv.%s.%s", schemaName, materializedViewName), 1);
        storageMetadata = getStorageTableMetadata(storageTableName);
        // REFRESH performs "delete" and new data "append"
        assertThat(storageMetadata.snapshots()).hasSize(6).containsAll(storageSnapshots);

        computeScalar(format("SELECT * FROM iceberg_legacy_mv.%s.%s", schemaName, materializedViewName));
        assertThat(query(format("SELECT * FROM iceberg_legacy_mv.%s.%s", schemaName, materializedViewName)))
                .matches("VALUES BIGINT '3'");

        // CREATE OR REPLACE without specifying location
        assertUpdate(format("CREATE OR REPLACE MATERIALIZED VIEW iceberg_legacy_mv.%s.%s WITH (format='PARQUET') AS SELECT * FROM base_table1", schemaName, materializedViewName));
        assertThat(getExplainPlan(format("SELECT * FROM iceberg_legacy_mv.%s.%s", schemaName, materializedViewName), ExplainType.Type.IO))
                .contains("base_table1");
        storageMetadata = getStorageTableMetadata(storageTableName);
        assertThat(storageMetadata.uuid()).isEqualTo(storageTableUuid);
        assertThat(storageMetadata.properties()).contains(entry(TableProperties.DEFAULT_FILE_FORMAT, "PARQUET"));
        assertThat(storageMetadata.snapshots()).hasSize(7).containsAll(storageSnapshots);

        String newStorageTableLocation = getSchemaDirectory() + "/" + materializedViewName + "newlocation";
        assertThatThrownBy(() -> computeActual(format("CREATE OR REPLACE MATERIALIZED VIEW iceberg_legacy_mv.%s.%s WITH (location='%s') AS SELECT 1 AS data", schemaName, materializedViewName, newStorageTableLocation)))
                .hasMessage("The provided location '%s' does not match the existing storage table location '%s'".formatted(newStorageTableLocation, storageTableLocation));

        assertUpdate(format("DROP MATERIALIZED VIEW iceberg_legacy_mv.%s.%s", schemaName, materializedViewName));
    }

    @Test
    public void testCreateMaterializedViewWhenTableExists()
    {
        String schema = getSession().getSchema().orElseThrow();
        assertUpdate("CREATE TABLE test_create_materialized_view_when_table_exists (a INT, b INT)");
        assertThat(query("CREATE OR REPLACE MATERIALIZED VIEW test_create_materialized_view_when_table_exists AS SELECT sum(1) AS num_rows FROM base_table2"))
                .failure().hasMessage("Existing table is not a Materialized View: " + schema + ".test_create_materialized_view_when_table_exists");
        assertThat(query("CREATE MATERIALIZED VIEW IF NOT EXISTS test_create_materialized_view_when_table_exists AS SELECT sum(1) AS num_rows FROM base_table2"))
                .failure().hasMessage("Existing table is not a Materialized View: " + schema + ".test_create_materialized_view_when_table_exists");
        assertUpdate("DROP TABLE test_create_materialized_view_when_table_exists");
    }

    @Test
    public void testDropMaterializedViewCannotDropTable()
    {
        String schema = getSession().getSchema().orElseThrow();
        assertUpdate("CREATE TABLE test_drop_materialized_view_cannot_drop_table (a INT, b INT)");
        assertThat(query("DROP MATERIALIZED VIEW test_drop_materialized_view_cannot_drop_table"))
                .failure().hasMessageContaining("Materialized view 'iceberg." + schema + ".test_drop_materialized_view_cannot_drop_table' does not exist, but a table with that name exists");
        assertUpdate("DROP TABLE test_drop_materialized_view_cannot_drop_table");
    }

    @Test
    public void testRenameMaterializedViewCannotRenameTable()
    {
        String schema = getSession().getSchema().orElseThrow();
        assertUpdate("CREATE TABLE test_rename_materialized_view_cannot_rename_table (a INT, b INT)");
        assertThat(query("ALTER MATERIALIZED VIEW test_rename_materialized_view_cannot_rename_table RENAME TO new_materialized_view_name"))
                .failure().hasMessageContaining("Materialized View 'iceberg." + schema + ".test_rename_materialized_view_cannot_rename_table' does not exist, but a table with that name exists");
        assertUpdate("DROP TABLE test_rename_materialized_view_cannot_rename_table");
    }

    @Test
    public void testNestedMaterializedViews()
    {
        // Base table and materialized views for nested materialized view testing
        assertUpdate("CREATE TABLE base_table5(_bigint BIGINT, _date DATE) WITH (partitioning = ARRAY['_date'])");
        assertUpdate("INSERT INTO base_table5 VALUES (0, DATE '2019-09-08'), (1, DATE '2019-09-09'), (2, DATE '2019-09-09')", 3);
        assertUpdate("CREATE MATERIALIZED VIEW materialized_view_level1 WITH (partitioning = ARRAY['_date']) as select _date, count(_date) as num_dates from base_table5 group by 1");
        assertUpdate("CREATE MATERIALIZED VIEW materialized_view_level2 WITH (partitioning = ARRAY['_date']) as select _date, num_dates from materialized_view_level1");

        // Unrefreshed 2nd level materialized view .. resolves to base table
        assertThat(getExplainPlan("SELECT * FROM materialized_view_level2", ExplainType.Type.IO))
                .contains("base_table5");
        assertUpdate("REFRESH MATERIALIZED VIEW materialized_view_level2", 2);

        // Refreshed 2nd level materialized view .. resolves to storage table
        assertThat(getExplainPlan("SELECT * FROM materialized_view_level2", ExplainType.Type.IO))
                .doesNotContain("base_table5");

        // Re-refreshing 2nd level materialized view is a no-op
        assertUpdate("REFRESH MATERIALIZED VIEW materialized_view_level2", 0);

        // Insert into the base table
        assertUpdate("INSERT INTO base_table5 VALUES (3, DATE '2019-09-09'), (4, DATE '2019-09-10'), (5, DATE '2019-09-10')", 3);
        assertUpdate("REFRESH MATERIALIZED VIEW materialized_view_level2", 3);

        // Refreshing the 2nd level (outer-most) materialized view does not refresh the 1st level (inner) materialized view.
        assertThat(getExplainPlan("SELECT * FROM materialized_view_level1", ExplainType.Type.IO))
                .contains("base_table5");

        assertUpdate("DROP TABLE base_table5");
        assertUpdate("DROP MATERIALIZED VIEW materialized_view_level1");
        assertUpdate("DROP MATERIALIZED VIEW materialized_view_level2");
    }

    @Test
    public void testBucketPartitioning()
    {
        testBucketPartitioning("integer", "20050909");
        testBucketPartitioning("bigint", "200509091331001234");
        testBucketPartitioning("decimal(8,5)", "DECIMAL '876.54321'");
        testBucketPartitioning("decimal(28,21)", "DECIMAL '1234567.890123456789012345678'");
        testBucketPartitioning("date", "DATE '2005-09-09'");
        testBucketPartitioning("time(6)", "TIME '13:31:00.123456'");
        testBucketPartitioning("timestamp(6)", "TIMESTAMP '2005-09-10 13:31:00.123456'");
        testBucketPartitioning("timestamp(6) with time zone", "TIMESTAMP '2005-09-10 13:00:00.123456 Europe/Warsaw'");
        testBucketPartitioning("varchar", "VARCHAR 'Greetings from Warsaw!'");
        testBucketPartitioning("uuid", "UUID '406caec7-68b9-4778-81b2-a12ece70c8b1'");
        testBucketPartitioning("varbinary", "X'66696E6465706920726F636B7321'");
    }

    private void testBucketPartitioning(String dataType, String exampleValue)
    {
        // validate the example value type
        assertThat(query("SELECT " + exampleValue))
                .matches("SELECT CAST(%s AS %S)".formatted(exampleValue, dataType));

        assertUpdate("CREATE MATERIALIZED VIEW test_bucket_partitioning WITH (partitioning=ARRAY['bucket(col, 4)']) AS SELECT * FROM (VALUES CAST(NULL AS %s), %s) t(col)"
                .formatted(dataType, exampleValue));
        try {
            TableMetadata storageMetadata = getStorageTableMetadata("test_bucket_partitioning");
            assertThat(storageMetadata.spec().fields()).hasSize(1);
            PartitionField bucketPartitionField = getOnlyElement(storageMetadata.spec().fields());
            assertThat(bucketPartitionField.name()).isEqualTo("col_bucket");
            assertThat(bucketPartitionField.transform().toString()).isEqualTo("bucket[4]");

            assertThat(query("SELECT * FROM test_bucket_partitioning WHERE col = " + exampleValue))
                    .matches("SELECT " + exampleValue);
        }
        finally {
            assertUpdate("DROP MATERIALIZED VIEW test_bucket_partitioning");
        }
    }

    @Test
    public void testTruncatePartitioning()
    {
        testTruncatePartitioning("integer", "20050909");
        testTruncatePartitioning("bigint", "200509091331001234");
        testTruncatePartitioning("decimal(8,5)", "DECIMAL '876.54321'");
        testTruncatePartitioning("decimal(28,21)", "DECIMAL '1234567.890123456789012345678'");
        testTruncatePartitioning("varchar", "VARCHAR 'Greetings from Warsaw!'");
    }

    private void testTruncatePartitioning(String dataType, String exampleValue)
    {
        // validate the example value type
        assertThat(query("SELECT " + exampleValue))
                .matches("SELECT CAST(%s AS %S)".formatted(exampleValue, dataType));

        assertUpdate("CREATE MATERIALIZED VIEW test_truncate_partitioning WITH (partitioning=ARRAY['truncate(col, 4)']) AS SELECT * FROM (VALUES CAST(NULL AS %s), %s) t(col)"
                .formatted(dataType, exampleValue));
        try {
            TableMetadata storageMetadata = getStorageTableMetadata("test_truncate_partitioning");
            assertThat(storageMetadata.spec().fields()).hasSize(1);
            PartitionField bucketPartitionField = getOnlyElement(storageMetadata.spec().fields());
            assertThat(bucketPartitionField.name()).isEqualTo("col_trunc");
            assertThat(bucketPartitionField.transform().toString()).isEqualTo("truncate[4]");

            assertThat(query("SELECT * FROM test_truncate_partitioning WHERE col = " + exampleValue))
                    .matches("SELECT " + exampleValue);
        }
        finally {
            assertUpdate("DROP MATERIALIZED VIEW test_truncate_partitioning");
        }
    }

    @Test
    public void testTemporalPartitioning()
    {
        testTemporalPartitioning("year", "date", "DATE '2005-09-09'");
        testTemporalPartitioning("year", "timestamp(6)", "TIMESTAMP '2005-09-10 13:31:00.123456'");
        testTemporalPartitioning("year", "timestamp(6) with time zone", "TIMESTAMP '2005-09-10 13:00:00.123456 Europe/Warsaw'");
        testTemporalPartitioning("month", "date", "DATE '2005-09-09'");
        testTemporalPartitioning("month", "timestamp(6)", "TIMESTAMP '2005-09-10 13:31:00.123456'");
        testTemporalPartitioning("month", "timestamp(6) with time zone", "TIMESTAMP '2005-09-10 13:00:00.123456 Europe/Warsaw'");
        testTemporalPartitioning("day", "date", "DATE '2005-09-09'");
        testTemporalPartitioning("day", "timestamp(6)", "TIMESTAMP '2005-09-10 13:31:00.123456'");
        testTemporalPartitioning("day", "timestamp(6) with time zone", "TIMESTAMP '2005-09-10 13:00:00.123456 Europe/Warsaw'");
        testTemporalPartitioning("hour", "timestamp(6)", "TIMESTAMP '2005-09-10 13:31:00.123456'");
        testTemporalPartitioning("hour", "timestamp(6) with time zone", "TIMESTAMP '2005-09-10 13:00:00.123456 Europe/Warsaw'");
    }

    private void testTemporalPartitioning(String partitioning, String dataType, String exampleValue)
    {
        // validate the example value type
        assertThat(query("SELECT " + exampleValue))
                .matches("SELECT CAST(%s AS %S)".formatted(exampleValue, dataType));

        assertUpdate("CREATE MATERIALIZED VIEW test_temporal_partitioning WITH (partitioning=ARRAY['%s(col)']) AS SELECT * FROM (VALUES CAST(NULL AS %s), %s) t(col)"
                .formatted(partitioning, dataType, exampleValue));
        try {
            TableMetadata storageMetadata = getStorageTableMetadata("test_temporal_partitioning");
            assertThat(storageMetadata.spec().fields()).hasSize(1);
            PartitionField bucketPartitionField = getOnlyElement(storageMetadata.spec().fields());
            assertThat(bucketPartitionField.name()).isEqualTo("col_" + partitioning);
            assertThat(bucketPartitionField.transform().toString()).isEqualTo(partitioning);

            assertThat(query("SELECT * FROM test_temporal_partitioning WHERE col = " + exampleValue))
                    .matches("SELECT " + exampleValue);
        }
        finally {
            assertUpdate("DROP MATERIALIZED VIEW test_temporal_partitioning");
        }
    }

    @Test
    public void testMaterializedViewSnapshotSummariesHaveTrinoQueryId()
    {
        String materializedViewName = "test_materialized_view_snapshot_query_ids" + randomNameSuffix();
        String sourceTableName = "test_source_table_for_mat_view" + randomNameSuffix();
        assertUpdate(format("CREATE TABLE %s (a bigint, b bigint)", sourceTableName));
        assertUpdate(format("CREATE MATERIALIZED VIEW %s WITH (partitioning = ARRAY['a']) AS SELECT * FROM %s", materializedViewName, sourceTableName));

        try {
            assertUpdate(format("INSERT INTO %s VALUES (1, 1), (1, 4), (2, 2)", sourceTableName), 3);

            QueryId refreshQueryId = getDistributedQueryRunner()
                    .executeWithPlan(getSession(), format("REFRESH MATERIALIZED VIEW %s", materializedViewName))
                    .queryId();
            String savedQueryId = getStorageTableMetadata(materializedViewName).currentSnapshot().summary().get("trino_query_id");
            assertThat(savedQueryId).isEqualTo(refreshQueryId.id());
        }
        finally {
            assertUpdate("DROP TABLE " + sourceTableName);
            assertUpdate("DROP MATERIALIZED VIEW " + materializedViewName);
        }
    }

    @Test
    public void testMaterializedViewStorageTypeCoercions()
    {
        String materializedViewName = "test_materialized_view_storage_type_coercion" + randomNameSuffix();
        String sourceTableName = "test_materialized_view_storage" + randomNameSuffix();

        assertUpdate(format(
                """
                CREATE TABLE %s (
                    t_3 time(3),
                    t_9 time(9),
                    ts_3 timestamp(3),
                    ts_9 timestamp(9),
                    tswtz_3 timestamp(3) with time zone,
                    tswtz_9 timestamp(9) with time zone
                )
                """,
                sourceTableName));
        assertUpdate(format("INSERT INTO %s VALUES (localtime, localtime, localtimestamp, localtimestamp, current_timestamp, current_timestamp)", sourceTableName), 1);

        assertUpdate(format("CREATE MATERIALIZED VIEW %s AS SELECT * FROM %s", materializedViewName, sourceTableName));

        assertThat(query(format("SELECT * FROM %s WHERE t_3 < localtime", materializedViewName))).succeeds();
        assertThat(query(format("SELECT * FROM %s WHERE t_9 < localtime", materializedViewName))).succeeds();
        assertThat(query(format("SELECT * FROM %s WHERE ts_3 < localtimestamp", materializedViewName))).succeeds();
        assertThat(query(format("SELECT * FROM %s WHERE ts_9 < localtimestamp", materializedViewName))).succeeds();
        assertThat(query(format("SELECT * FROM %s WHERE tswtz_3 < current_timestamp", materializedViewName))).succeeds();
        assertThat(query(format("SELECT * FROM %s WHERE tswtz_9 < current_timestamp", materializedViewName))).succeeds();

        assertUpdate(format("REFRESH MATERIALIZED VIEW %s", materializedViewName), 1);

        assertThat(query(format("SELECT * FROM %s WHERE t_3 < localtime", materializedViewName))).succeeds();
        assertThat(query(format("SELECT * FROM %s WHERE t_9 < localtime", materializedViewName))).succeeds();
        assertThat(query(format("SELECT * FROM %s WHERE ts_3 < localtimestamp", materializedViewName))).succeeds();
        assertThat(query(format("SELECT * FROM %s WHERE ts_9 < localtimestamp", materializedViewName))).succeeds();
        assertThat(query(format("SELECT * FROM %s WHERE tswtz_3 < current_timestamp", materializedViewName))).succeeds();
        assertThat(query(format("SELECT * FROM %s WHERE tswtz_9 < current_timestamp", materializedViewName))).succeeds();
    }

    @Test
    public void testDropLegacyMaterializedView()
    {
        String schemaName = getSession().getSchema().orElseThrow();
        String materializedViewName = "test_drop_legacy_materialized_view" + randomNameSuffix();
        String sourceTableName = "test_source_table_for_mat_view" + randomNameSuffix();
        assertUpdate(format("CREATE TABLE %s (a bigint, b bigint)", sourceTableName));
        assertUpdate(format("CREATE MATERIALIZED VIEW iceberg_legacy_mv.%s.%s AS SELECT * FROM %s", schemaName, materializedViewName, sourceTableName));

        try {
            // Refresh with legacy enabled
            assertUpdate(format("INSERT INTO %s VALUES (1, 1), (1, 4), (2, 2)", sourceTableName), 3);
            assertUpdate(format("REFRESH MATERIALIZED VIEW iceberg_legacy_mv.%s.%s", schemaName, materializedViewName), 3);

            // Refresh with legacy disabled
            assertUpdate(format("INSERT INTO %s VALUES (10, 10), (10, 40), (20, 20)", sourceTableName), 3);
            assertUpdate("REFRESH MATERIALIZED VIEW " + materializedViewName, 6);

            String storageTableName = (String) computeScalar("SELECT storage_table FROM system.metadata.materialized_views WHERE catalog_name = CURRENT_CATALOG AND schema_name = CURRENT_SCHEMA AND name = '" + materializedViewName + "'");
            assertThat(storageTableName)
                    .isEqualTo(computeScalar("SELECT storage_table FROM system.metadata.materialized_views WHERE catalog_name = 'iceberg_legacy_mv' AND schema_name = CURRENT_SCHEMA AND name = '" + materializedViewName + "'"))
                    .startsWith("st_");

            assertThat(query("TABLE " + materializedViewName)).matches("TABLE " + sourceTableName);
            assertThat(query("TABLE " + storageTableName)).matches("TABLE " + sourceTableName);
            assertUpdate("DROP MATERIALIZED VIEW " + materializedViewName);
            assertThat(query("TABLE " + materializedViewName)).failure().hasMessageMatching(".* does not exist");
            assertThat(query("TABLE " + storageTableName)).failure().hasMessageMatching(".* does not exist");
        }
        finally {
            assertUpdate("DROP TABLE " + sourceTableName);
            assertUpdate(format("DROP MATERIALIZED VIEW IF EXISTS iceberg_legacy_mv.%s.%s", schemaName, materializedViewName));
        }
    }

    @Test
    public void testMaterializedViewMetadataTables()
    {
        assertUpdate("CREATE TABLE base_table1_mv_copy AS SELECT * FROM base_table1", 6L);
        String mvName = "test_mv_metadata_tables_" + randomNameSuffix();
        assertUpdate("CREATE MATERIALIZED VIEW " + mvName + " WITH (partitioning = ARRAY['_date']) AS SELECT * FROM base_table1_mv_copy");
        assertUpdate("REFRESH MATERIALIZED VIEW " + mvName, 6);

        // Metadata tables resolve against the materialized view's storage table via the MV name,
        // mirroring the behavior for regular tables.
        assertThat((long) computeScalar("SELECT count(*) FROM \"" + mvName + "$files\"")).isEqualTo(3L);
        assertThat((long) computeScalar("SELECT count(*) FROM \"" + mvName + "$snapshots\"")).isEqualTo(2L);
        assertThat((long) computeScalar("SELECT count(*) FROM \"" + mvName + "$history\"")).isEqualTo(1L);
        assertThat((long) computeScalar("SELECT count(*) FROM \"" + mvName + "$partitions\"")).isEqualTo(3L);
        assertThat(query("SELECT file_path, record_count FROM \"" + mvName + "$files\"")).succeeds();
        assertThat(query("SELECT * FROM \"" + mvName + "$manifests\"")).succeeds();
        assertThat(query("SELECT * FROM \"" + mvName + "$refs\"")).succeeds();
        assertThat(query("SELECT * FROM \"" + mvName + "$properties\"")).succeeds();

        // A second refresh adds a snapshot, visible through the MV's $snapshots table.
        long snapshotsBefore = (long) computeScalar("SELECT count(*) FROM \"" + mvName + "$snapshots\"");
        assertUpdate("INSERT INTO base_table1_mv_copy VALUES (6, DATE '2019-09-11')", 1);
        // implicit RefreshType.INCREMENTAL, only new row is added
        assertUpdate("REFRESH MATERIALIZED VIEW " + mvName, 1);
        assertThat(computeScalar("SELECT count(*) FROM " + mvName)).isEqualTo(7L);
        assertThat((long) computeScalar("SELECT count(*) FROM \"" + mvName + "$snapshots\"")).isGreaterThan(snapshotsBefore);

        // A metadata-table suffix on a non-existent materialized view still reports the table as missing.
        assertThat(query("SELECT * FROM \"nonexistent_mv_" + randomNameSuffix() + "$partitions\""))
                .failure().hasMessageMatching(".* does not exist");

        // Access control is keyed on the suffixed name, exactly as for base-table metadata tables.
        assertAccessDenied(
                "SELECT * FROM \"" + mvName + "$partitions\"",
                "Cannot select from columns .*",
                privilege(mvName + "$partitions", SELECT_COLUMN));

        assertUpdate("DROP MATERIALIZED VIEW " + mvName);
        assertUpdate("DROP TABLE base_table1_mv_copy");
    }

    @Test
    public void testMetadataTablesForNonExistentMaterializedView()
    {
        String mvName = "nonexistent_mv_" + randomNameSuffix();
        for (TableType tableType : TableType.values()) {
            if (tableType == TableType.DATA || tableType == TableType.MATERIALIZED_VIEW_STORAGE) {
                continue;
            }
            String metadataTable = tableNameWithType(mvName, tableType);
            assertThat(query("SELECT * FROM \"" + metadataTable + "\""))
                    .describedAs(tableType.name())
                    .failure().hasMessageMatching(".* Table '.*.\"" + mvName + "\\$" + tableType.name().toLowerCase(ENGLISH) + "\"' does not exist");
        }
    }

    @Test
    public void testMaterializedViewMaintenanceAuthorizedByExecuteTableProcedurePrivilege()
    {
        String catalog = getSession().getCatalog().orElseThrow();
        String schema = getSession().getSchema().orElseThrow();
        String mvName = "test_optimize_ac_mv_" + randomNameSuffix();
        assertUpdate("CREATE MATERIALIZED VIEW " + mvName + " AS SELECT * FROM base_table1");
        assertUpdate("REFRESH MATERIALIZED VIEW " + mvName, 6);

        // Maintenance is authorized as execute-table-procedure on the materialized view itself.
        assertAccessDenied(
                "ALTER MATERIALIZED VIEW " + mvName + " EXECUTE OPTIMIZE",
                "Cannot execute table procedure OPTIMIZE on " + catalog + "\\." + schema + "\\." + mvName,
                privilege(format("%s.%s.%s.OPTIMIZE", catalog, schema, mvName), EXECUTE_TABLE_PROCEDURE));

        // It is NOT gated by the refresh privilege: a maintenance runner should not need the ability
        // to fully recompute and overwrite the view's contents.
        assertAccessAllowed(
                "ALTER MATERIALIZED VIEW " + mvName + " EXECUTE OPTIMIZE",
                privilege(mvName, REFRESH_MATERIALIZED_VIEW));

        // SELECT is checked against the materialized view's own name, matching the privilege required to read
        // it, not against its (possibly hidden) storage table.
        assertAccessDenied(
                "ALTER MATERIALIZED VIEW " + mvName + " EXECUTE OPTIMIZE",
                "Cannot select from columns .*",
                privilege(mvName, SELECT_COLUMN));

        // A grant or deny on the storage table's own synthetic name is irrelevant to this statement.
        assertAccessAllowed(
                "ALTER MATERIALIZED VIEW " + mvName + " EXECUTE OPTIMIZE",
                privilege(mvName + "$materialized_view_storage", SELECT_COLUMN));

        assertUpdate("DROP MATERIALIZED VIEW " + mvName);
    }

    @Test
    public void testUnsafeProcedureRejectedOnMaterializedView()
    {
        testUnsafeProcedureRejectedOnMaterializedView(getSession());
    }

    @Test
    public void testUnsafeProcedureRejectedOnMaterializedViewWithVisibleStorageTable()
    {
        // With iceberg.materialized-views.hide-storage-table disabled, the storage table is a plain
        // "st_<uuid>"-named table rather than "<mv>$materialized_view_storage", so the connector cannot
        // recognize it as materialized view storage by name alone; the engine must still signal that the
        // procedure was reached through ALTER MATERIALIZED VIEW EXECUTE. iceberg_legacy_mv is set up (sharing
        // the same underlying storage as the default catalog) exactly for this case.
        testUnsafeProcedureRejectedOnMaterializedView(Session.builder(getSession())
                .setCatalog("iceberg_legacy_mv")
                .build());
    }

    private void testUnsafeProcedureRejectedOnMaterializedView(Session session)
    {
        String mvName = "test_unsafe_procedure_mv_" + randomNameSuffix();
        assertUpdate(session, "CREATE MATERIALIZED VIEW " + mvName + " AS SELECT * FROM base_table1");
        assertUpdate(session, "REFRESH MATERIALIZED VIEW " + mvName, 6);

        // Procedures that would change the storage table's logical contents or desync it from the materialized view
        // are rejected; only physical maintenance is allowed.
        long snapshotId = (long) computeScalar(session, "SELECT snapshot_id FROM \"" + mvName + "$snapshots\" ORDER BY committed_at LIMIT 1");
        assertQueryFails(
                session,
                "ALTER MATERIALIZED VIEW " + mvName + " EXECUTE ROLLBACK_TO_SNAPSHOT(" + snapshotId + ")",
                "Table procedure ROLLBACK_TO_SNAPSHOT is not supported on a materialized view storage table");

        assertQueryFails(
                session,
                "ALTER MATERIALIZED VIEW " + mvName + " EXECUTE ADD_FILES_FROM_TABLE(schema_name => CURRENT_SCHEMA, table_name => 'base_table1')",
                "Table procedure ADD_FILES_FROM_TABLE is not supported on a materialized view storage table");

        assertQueryFails(
                session,
                "ALTER MATERIALIZED VIEW " + mvName + " EXECUTE ADD_FILES('/does/not/exist', 'PARQUET')",
                "Table procedure ADD_FILES is not supported on a materialized view storage table");

        assertUpdate(session, "DROP MATERIALIZED VIEW " + mvName);
    }

    @Test
    public void testUnallowedProcedureRejectedOnHiddenStorageTableByName()
    {
        String mvName = "test_unsafe_procedure_storage_" + randomNameSuffix();
        assertUpdate("CREATE MATERIALIZED VIEW " + mvName + " AS SELECT * FROM base_table1");
        assertUpdate("REFRESH MATERIALIZED VIEW " + mvName, 6);

        long snapshotId = (long) computeScalar("SELECT snapshot_id FROM \"" + mvName + "$snapshots\" ORDER BY committed_at LIMIT 1");
        assertQueryFails(
                "ALTER TABLE \"" + mvName + "$materialized_view_storage\" EXECUTE ROLLBACK_TO_SNAPSHOT(" + snapshotId + ")",
                "Table procedure ROLLBACK_TO_SNAPSHOT is not supported on a materialized view storage table");

        assertUpdate("DROP MATERIALIZED VIEW " + mvName);
    }

    @Test
    public void testDropExtendedStatsAllowedOnMaterializedView()
    {
        // DROP_EXTENDED_STATS is allowed both through the materialized view and through the storage table name.
        String mvName = "test_drop_extended_stats_mv_" + randomNameSuffix();
        assertUpdate("CREATE MATERIALIZED VIEW " + mvName + " AS SELECT * FROM base_table1");
        assertUpdate("REFRESH MATERIALIZED VIEW " + mvName, 6);
        assertUpdate("ANALYZE \"" + mvName + "$materialized_view_storage\"");

        assertThat(query("ALTER MATERIALIZED VIEW " + mvName + " EXECUTE DROP_EXTENDED_STATS"))
                .matches("VALUES (VARCHAR 'removed_statistics_count', BIGINT '1')");

        assertUpdate("ANALYZE \"" + mvName + "$materialized_view_storage\"");
        assertThat(query("ALTER TABLE \"" + mvName + "$materialized_view_storage\" EXECUTE DROP_EXTENDED_STATS"))
                .matches("VALUES (VARCHAR 'removed_statistics_count', BIGINT '1')");

        assertUpdate("DROP MATERIALIZED VIEW " + mvName);
    }

    @Test
    public void testMaterializedViewOptimizePreservesDependencyMetadata()
    {
        String sourceTable = "test_optimize_preserve_src_" + randomNameSuffix();
        String mvName = "test_optimize_preserve_mv_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + sourceTable + " (id BIGINT)");
        assertUpdate("INSERT INTO " + sourceTable + " VALUES 1, 2, 3", 3);
        assertUpdate("CREATE MATERIALIZED VIEW " + mvName + " AS SELECT * FROM " + sourceTable);
        assertUpdate("REFRESH MATERIALIZED VIEW " + mvName, 3);

        // Baseline: a refresh after a single-row insert is incremental (only the delta is written).
        assertUpdate("INSERT INTO " + sourceTable + " VALUES 4", 1);
        assertUpdate("REFRESH MATERIALIZED VIEW " + mvName, 1);

        // OPTIMIZE the storage table between refreshes.
        assertUpdate("ALTER MATERIALIZED VIEW " + mvName + " EXECUTE OPTIMIZE");

        // The dependency metadata survives the optimize snapshot.
        assertThat((String) computeScalar(
                "SELECT element_at(summary, 'dependsOnTables') FROM \"" + mvName + "$snapshots\" ORDER BY committed_at DESC LIMIT 1"))
                .isNotNull()
                .contains(sourceTable);

        // OPTIMIZE with no source change must not make the MV stale.
        assertFreshness(mvName, "FRESH");

        // The next refresh stays incremental: only the new delta row is written, not a full re-scan.
        assertUpdate("INSERT INTO " + sourceTable + " VALUES 5", 1);
        assertUpdate("REFRESH MATERIALIZED VIEW " + mvName, 1);
        assertThat(computeScalar("SELECT count(*) FROM " + mvName)).isEqualTo(5L);

        assertUpdate("DROP MATERIALIZED VIEW " + mvName);
        assertUpdate("DROP TABLE " + sourceTable);
    }

    @Test
    public void testMaterializedViewOptimizePreservesTableFunctionFreshnessAndLastFreshTime()
    {
        String sourceTable = "test_optimize_preserve_ptf_freshness_src_" + randomNameSuffix();
        String viewName = "test_optimize_preserve_ptf_freshness_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + sourceTable + " (x BIGINT)");
        assertUpdate("INSERT INTO " + sourceTable + " SELECT * FROM UNNEST(sequence(1, 2000))", 2000);
        // A tiny target_max_file_size makes the refresh write several data files, so OPTIMIZE has something to
        // compact and commits a real rewrite snapshot. With a single data file OPTIMIZE commits nothing at all and
        // would not exercise the carry-forward at all.
        assertUpdate("CREATE MATERIALIZED VIEW " + viewName + " WITH (target_max_file_size = '1kB') AS " +
                "SELECT * FROM TABLE(mock.system.sequence_function()) CROSS JOIN " + sourceTable);
        assertUpdate("REFRESH MATERIALIZED VIEW " + viewName, 2000);
        assertThat((long) computeScalar("SELECT count(*) FROM \"" + viewName + "$files\"")).isGreaterThan(1);
        assertFreshness(viewName, "UNKNOWN");
        ZonedDateTime lastFreshTimeBeforeOptimize = getLastFreshTime(viewName);
        assertThat(lastFreshTimeBeforeOptimize).isNotNull();

        assertUpdate("ALTER MATERIALIZED VIEW " + viewName + " EXECUTE OPTIMIZE");

        // The rewrite really happened, and it carried the dependency summary forward.
        assertThat((String) computeScalar("SELECT operation FROM \"" + viewName + "$snapshots\" ORDER BY committed_at DESC LIMIT 1"))
                .isEqualTo("replace");
        assertThat((long) computeScalar("SELECT count(*) FROM " + viewName)).isEqualTo(2000L);
        assertFreshness(viewName, "UNKNOWN");
        assertThat(getLastFreshTime(viewName)).isEqualTo(lastFreshTimeBeforeOptimize);

        assertUpdate("DROP MATERIALIZED VIEW " + viewName);
        assertUpdate("DROP TABLE " + sourceTable);
    }

    @Test
    public void testMaterializedViewOptimizePreservesNonDeterministicFunctionFreshness()
    {
        String sourceTable = "test_optimize_preserve_nondet_src_" + randomNameSuffix();
        String viewName = "test_optimize_preserve_nondet_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + sourceTable + " (x BIGINT)");
        assertUpdate("INSERT INTO " + sourceTable + " SELECT * FROM UNNEST(sequence(1, 2000))", 2000);
        // Same as in testMaterializedViewOptimizePreservesTableFunctionFreshnessAndLastFreshTime
        assertUpdate("CREATE MATERIALIZED VIEW " + viewName + " WITH (target_max_file_size = '1kB') AS " +
                "SELECT x, current_timestamp AS ts FROM " + sourceTable);
        assertUpdate("REFRESH MATERIALIZED VIEW " + viewName, 2000);
        assertThat((long) computeScalar("SELECT count(*) FROM \"" + viewName + "$files\"")).isGreaterThan(1);
        assertFreshness(viewName, "UNKNOWN");

        assertUpdate("ALTER MATERIALIZED VIEW " + viewName + " EXECUTE OPTIMIZE");

        assertThat((String) computeScalar("SELECT operation FROM \"" + viewName + "$snapshots\" ORDER BY committed_at DESC LIMIT 1"))
                .isEqualTo("replace");
        assertThat((long) computeScalar("SELECT count(*) FROM " + viewName)).isEqualTo(2000L);
        assertFreshness(viewName, "UNKNOWN");

        assertUpdate("DROP MATERIALIZED VIEW " + viewName);
        assertUpdate("DROP TABLE " + sourceTable);
    }

    @Test
    public void testOptimizeMaterializedViewWithVisibleStorageTable()
    {
        // With iceberg.materialized-views.hide-storage-table disabled the storage table is a plain "st_<uuid>" table
        // rather than "<mv>$materialized_view_storage". OPTIMIZE must still compact it through ALTER MATERIALIZED VIEW
        // EXECUTE; format version 3 additionally exercises the row-lineage columns the storage-table scan must expose.
        Session session = Session.builder(getSession())
                .setCatalog("iceberg_legacy_mv")
                .setSystemProperty("task_min_writer_count", "1")
                .build();
        String sourceTable = "test_optimize_legacy_src_" + randomNameSuffix();
        String mvName = "test_optimize_legacy_mv_" + randomNameSuffix();
        assertUpdate(session, "CREATE TABLE " + sourceTable + " (key integer, value varchar) WITH (format_version = 3)");
        assertUpdate(session, "CREATE MATERIALIZED VIEW " + mvName + " WITH (format_version = 3) AS SELECT * FROM " + sourceTable);

        // Populate across several refreshes so the storage table ends up with multiple data files.
        assertUpdate(session, "INSERT INTO " + sourceTable + " VALUES (1, 'a')", 1);
        assertUpdate(session, "REFRESH MATERIALIZED VIEW " + mvName, 1);
        assertUpdate(session, "INSERT INTO " + sourceTable + " VALUES (2, 'b')", 1);
        assertUpdate(session, "REFRESH MATERIALIZED VIEW " + mvName, 1);
        assertUpdate(session, "INSERT INTO " + sourceTable + " VALUES (3, 'c')", 1);
        assertUpdate(session, "REFRESH MATERIALIZED VIEW " + mvName, 1);
        assertThat((long) computeScalar(session, "SELECT count(*) FROM \"" + mvName + "$files\"")).isGreaterThan(1L);

        assertQuerySucceeds(session, "ALTER MATERIALIZED VIEW " + mvName + " EXECUTE OPTIMIZE");

        // The storage table is compacted to a single file and its contents are preserved.
        assertThat((long) computeScalar(session, "SELECT count(*) FROM \"" + mvName + "$files\"")).isEqualTo(1L);
        assertThat(query(session, "SELECT * FROM " + mvName))
                .matches("VALUES (1, CAST('a' AS varchar)), (2, CAST('b' AS varchar)), (3, CAST('c' AS varchar))");

        assertUpdate(session, "DROP MATERIALIZED VIEW " + mvName);
        assertUpdate(session, "DROP TABLE " + sourceTable);
    }

    @Test
    public void testExecuteOnMissingMaterializedView()
    {
        String mvName = "non_existent_mv_" + randomNameSuffix();
        assertQueryFails(
                "ALTER MATERIALIZED VIEW " + mvName + " EXECUTE OPTIMIZE",
                "line 1:7: Materialized view '.*\\." + mvName + "' does not exist");
    }

    @Test
    public void testExecuteOnTable()
    {
        String tableName = "test_execute_on_table_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " (id BIGINT)");

        // ALTER MATERIALIZED VIEW EXECUTE resolves its target purely as a materialized view; a plain table
        // named the same way is reported as a missing materialized view, exactly like a nonexistent name.
        assertQueryFails(
                "ALTER MATERIALIZED VIEW " + tableName + " EXECUTE OPTIMIZE",
                "line 1:7: Materialized view '.*\\." + tableName + "' does not exist");

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testExecuteOnView()
    {
        String viewName = "test_execute_on_view_" + randomNameSuffix();
        assertUpdate("CREATE VIEW " + viewName + " AS SELECT * FROM base_table1");

        assertQueryFails(
                "ALTER MATERIALIZED VIEW " + viewName + " EXECUTE OPTIMIZE",
                "line 1:7: Materialized view '.*\\." + viewName + "' does not exist");

        assertUpdate("DROP VIEW " + viewName);
    }

    @Test
    public void testMaterializedViewExecuteOptimizeWithWhere()
    {
        String sourceTable = "test_optimize_where_src_" + randomNameSuffix();
        String mvName = "test_optimize_where_mv_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + sourceTable + " (id BIGINT, part BIGINT)");
        assertUpdate("INSERT INTO " + sourceTable + " VALUES (1, 1)", 1);
        assertUpdate("INSERT INTO " + sourceTable + " VALUES (2, 2)", 1);
        assertUpdate("CREATE MATERIALIZED VIEW " + mvName + " WITH (partitioning = ARRAY['part']) AS SELECT * FROM " + sourceTable);
        assertUpdate("REFRESH MATERIALIZED VIEW " + mvName, 2);

        // A second incremental refresh appends a second file to both partitions.
        assertUpdate("INSERT INTO " + sourceTable + " VALUES (3, 1)", 1);
        assertUpdate("INSERT INTO " + sourceTable + " VALUES (4, 2)", 1);
        assertUpdate("REFRESH MATERIALIZED VIEW " + mvName, 2);

        String storageTable = "\"" + mvName + "$materialized_view_storage\"";
        assertThat((long) computeScalar("SELECT count(DISTINCT \"$path\") FROM " + storageTable + " WHERE part = 1"))
                .isGreaterThanOrEqualTo(2);
        long filesInPart2Before = (long) computeScalar("SELECT count(DISTINCT \"$path\") FROM " + storageTable + " WHERE part = 2");
        assertThat(filesInPart2Before).isEqualTo(2L);

        assertUpdate("ALTER MATERIALIZED VIEW " + mvName + " EXECUTE optimize WHERE part = 1");

        // Only the matching partition is coalesced into a single file; the other partition is untouched.
        assertThat((long) computeScalar("SELECT count(DISTINCT \"$path\") FROM " + storageTable + " WHERE part = 1"))
                .isEqualTo(1);
        assertThat((long) computeScalar("SELECT count(DISTINCT \"$path\") FROM " + storageTable + " WHERE part = 2"))
                .isEqualTo(filesInPart2Before);

        assertThat((long) computeScalar("SELECT count(*) FROM " + mvName)).isEqualTo(4L);

        assertUpdate("DROP MATERIALIZED VIEW " + mvName);
        assertUpdate("DROP TABLE " + sourceTable);
    }

    @Test
    public void testMaterializedViewExpireSnapshotsPreservesDependencyMetadata()
    {
        String sourceTable = "test_expire_preserve_src_" + randomNameSuffix();
        String mvName = "test_expire_preserve_mv_" + randomNameSuffix();
        Session shortRetentionSession = Session.builder(getSession())
                .setCatalogSessionProperty("iceberg", "expire_snapshots_min_retention", "0s")
                .build();
        assertUpdate("CREATE TABLE " + sourceTable + " (id BIGINT)");
        assertUpdate("INSERT INTO " + sourceTable + " VALUES 1, 2, 3", 3);
        assertUpdate("CREATE MATERIALIZED VIEW " + mvName + " AS SELECT * FROM " + sourceTable);
        assertUpdate("REFRESH MATERIALIZED VIEW " + mvName, 3);

        assertUpdate("INSERT INTO " + sourceTable + " VALUES 4", 1);
        assertUpdate("REFRESH MATERIALIZED VIEW " + mvName, 1);

        assertUpdate(shortRetentionSession, "ALTER MATERIALIZED VIEW " + mvName + " EXECUTE EXPIRE_SNAPSHOTS (retention_threshold => '0s')");

        // EXPIRE_SNAPSHOTS commits no new snapshot; the dependency metadata stays on the retained current snapshot.
        String dependencyMetadataAfterExpire = (String) computeScalar(
                "SELECT element_at(summary, 'dependsOnTables') FROM \"" + mvName + "$snapshots\" ORDER BY committed_at DESC LIMIT 1");
        assertThat(dependencyMetadataAfterExpire)
                .isNotNull()
                .contains(sourceTable);

        assertFreshness(mvName, "FRESH");

        assertUpdate("INSERT INTO " + sourceTable + " VALUES 5", 1);
        assertUpdate("REFRESH MATERIALIZED VIEW " + mvName, 1);
        assertThat(computeScalar("SELECT count(*) FROM " + mvName)).isEqualTo(5L);

        assertUpdate("DROP MATERIALIZED VIEW " + mvName);
        assertUpdate("DROP TABLE " + sourceTable);
    }

    @Test
    public void testMaterializedViewRemoveOrphanFilesPreservesDependencyMetadata()
    {
        String sourceTable = "test_remove_orphan_preserve_src_" + randomNameSuffix();
        String mvName = "test_remove_orphan_preserve_mv_" + randomNameSuffix();
        Session shortRetentionSession = Session.builder(getSession())
                .setCatalogSessionProperty("iceberg", "remove_orphan_files_min_retention", "0s")
                .build();
        assertUpdate("CREATE TABLE " + sourceTable + " (id BIGINT)");
        assertUpdate("INSERT INTO " + sourceTable + " VALUES 1, 2, 3", 3);
        assertUpdate("CREATE MATERIALIZED VIEW " + mvName + " AS SELECT * FROM " + sourceTable);
        assertUpdate("REFRESH MATERIALIZED VIEW " + mvName, 3);

        assertUpdate("INSERT INTO " + sourceTable + " VALUES 4", 1);
        assertUpdate("REFRESH MATERIALIZED VIEW " + mvName, 1);

        assertUpdate(shortRetentionSession, "ALTER MATERIALIZED VIEW " + mvName + " EXECUTE REMOVE_ORPHAN_FILES (retention_threshold => '0s')");

        // REMOVE_ORPHAN_FILES only deletes unreferenced files; the dependency metadata stays on the untouched current snapshot.
        String dependencyMetadataAfterRemoveOrphans = (String) computeScalar(
                "SELECT element_at(summary, 'dependsOnTables') FROM \"" + mvName + "$snapshots\" ORDER BY committed_at DESC LIMIT 1");
        assertThat(dependencyMetadataAfterRemoveOrphans)
                .isNotNull()
                .contains(sourceTable);

        assertFreshness(mvName, "FRESH");

        assertUpdate("INSERT INTO " + sourceTable + " VALUES 5", 1);
        assertUpdate("REFRESH MATERIALIZED VIEW " + mvName, 1);
        assertThat(computeScalar("SELECT count(*) FROM " + mvName)).isEqualTo(5L);

        assertUpdate("DROP MATERIALIZED VIEW " + mvName);
        assertUpdate("DROP TABLE " + sourceTable);
    }

    @Test
    public void testMaterializedViewCreatedFromTableFunction()
    {
        String viewName = "materialized_view_for_ptf_" + randomNameSuffix();
        assertUpdate("CREATE MATERIALIZED VIEW " + viewName + " AS SELECT * FROM TABLE(mock.system.sequence_function())");

        assertFreshness(viewName, "STALE");
        assertThat(computeActual("SELECT last_fresh_time FROM system.metadata.materialized_views WHERE catalog_name = CURRENT_CATALOG AND schema_name = CURRENT_SCHEMA AND name = '" + viewName + "'").getOnlyValue()).isNull();
        int result1 = (int) computeActual("SELECT * FROM " + viewName).getOnlyValue();

        int result2 = (int) computeActual("SELECT * FROM " + viewName).getOnlyValue();
        assertThat(result2).isNotEqualTo(result1); // differs because PTF sequence_function is called directly as mv is considered stale
        assertFreshness(viewName, "STALE");
        assertThat(computeActual("SELECT last_fresh_time FROM system.metadata.materialized_views WHERE catalog_name = CURRENT_CATALOG AND schema_name = CURRENT_SCHEMA AND name = '" + viewName + "'").getOnlyValue()).isNull();

        assertUpdate("REFRESH MATERIALIZED VIEW " + viewName, 1);
        assertFreshness(viewName, "UNKNOWN");
        ZonedDateTime lastFreshTime = (ZonedDateTime) computeActual("SELECT last_fresh_time FROM system.metadata.materialized_views WHERE catalog_name = CURRENT_CATALOG AND schema_name = CURRENT_SCHEMA AND name = '" + viewName + "'").getOnlyValue();
        assertThat(lastFreshTime).isNotNull();
        int result3 = (int) computeActual("SELECT * FROM " + viewName).getOnlyValue();
        assertThat(result3).isNotEqualTo(result2);  // mv is not stale anymore so all selects until next refresh returns same result
        int result4 = (int) computeActual("SELECT * FROM " + viewName).getOnlyValue();
        int result5 = (int) computeActual("SELECT * FROM " + viewName).getOnlyValue();
        assertThat(result4).isEqualTo(result3);
        assertThat(result4).isEqualTo(result5);

        assertUpdate("REFRESH MATERIALIZED VIEW " + viewName, 1);
        assertThat((ZonedDateTime) computeActual("SELECT last_fresh_time FROM system.metadata.materialized_views WHERE catalog_name = CURRENT_CATALOG AND schema_name = CURRENT_SCHEMA AND name = '" + viewName + "'").getOnlyValue()).isAfter(lastFreshTime);
        assertFreshness(viewName, "UNKNOWN");
        int result6 = (int) computeActual("SELECT * FROM " + viewName).getOnlyValue();
        assertThat(result6).isNotEqualTo(result5);
    }

    @Test
    public void testMaterializedViewCreatedFromTableFunctionAndTable()
    {
        String sourceTableName = "source_table_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + sourceTableName + " (VALUE INTEGER)");
        assertUpdate("INSERT INTO " + sourceTableName + " VALUES 2", 1);
        String viewName = "materialized_view_for_ptf_adn_table_" + randomNameSuffix();
        assertUpdate("CREATE MATERIALIZED VIEW " + viewName + " AS SELECT * FROM TABLE(mock.system.sequence_function()) CROSS JOIN " + sourceTableName);

        List<MaterializedRow> materializedRows = computeActual("SELECT * FROM " + viewName).getMaterializedRows();
        assertThat(materializedRows).hasSize(1);
        assertThat(materializedRows.get(0).getField(1)).isEqualTo(2);
        int valueFromPtf1 = (int) materializedRows.get(0).getField(0);
        assertFreshness(viewName, "STALE");
        assertThat(computeActual("SELECT last_fresh_time FROM system.metadata.materialized_views WHERE catalog_name = CURRENT_CATALOG AND schema_name = CURRENT_SCHEMA AND name = '" + viewName + "'").getOnlyValue()).isNull();

        materializedRows = computeActual("SELECT * FROM " + viewName).getMaterializedRows();
        assertThat(materializedRows).hasSize(1);
        assertThat(materializedRows.get(0).getField(1)).isEqualTo(2);
        int valueFromPtf2 = (int) materializedRows.get(0).getField(0);
        assertThat(valueFromPtf2).isNotEqualTo(valueFromPtf1); // differs because PTF sequence_function is called directly as mv is considered stale
        assertFreshness(viewName, "STALE");
        assertThat(computeActual("SELECT last_fresh_time FROM system.metadata.materialized_views WHERE catalog_name = CURRENT_CATALOG AND schema_name = CURRENT_SCHEMA AND name = '" + viewName + "'").getOnlyValue()).isNull();

        assertUpdate("REFRESH MATERIALIZED VIEW " + viewName, 1);
        assertFreshness(viewName, "UNKNOWN");
        ZonedDateTime lastFreshTime = (ZonedDateTime) computeActual("SELECT last_fresh_time FROM system.metadata.materialized_views WHERE catalog_name = CURRENT_CATALOG AND schema_name = CURRENT_SCHEMA AND name = '" + viewName + "'").getOnlyValue();
        assertThat(lastFreshTime).isNotNull();
        materializedRows = computeActual("SELECT * FROM " + viewName).getMaterializedRows();
        assertThat(materializedRows).hasSize(1);
        assertThat(materializedRows.get(0).getField(1)).isEqualTo(2);
        int valueFromPtf3 = (int) materializedRows.get(0).getField(0);
        assertThat(valueFromPtf3).isNotEqualTo(valueFromPtf1);
        assertThat(valueFromPtf3).isNotEqualTo(valueFromPtf2);

        materializedRows = computeActual("SELECT * FROM " + viewName).getMaterializedRows();
        assertThat(materializedRows).hasSize(1);
        assertThat(materializedRows.get(0).getField(1)).isEqualTo(2);
        int valueFromPtf4 = (int) materializedRows.get(0).getField(0);
        assertThat(valueFromPtf4).isNotEqualTo(valueFromPtf1);
        assertThat(valueFromPtf4).isNotEqualTo(valueFromPtf2);
        assertThat(valueFromPtf4).isEqualTo(valueFromPtf3); // mv is not stale anymore so all selects until next refresh returns same result
    }

    @Test
    public void testMaterializedViewCreatedFromTableFunctionWithGracePeriod()
            throws InterruptedException
    {
        String viewName = "materialized_view_for_ptf_with_grace_period_" + randomNameSuffix();
        assertUpdate("CREATE MATERIALIZED VIEW " + viewName + " GRACE PERIOD INTERVAL '1' SECOND AS SELECT * FROM TABLE(mock.system.sequence_function())");

        int result1 = (int) computeActual("SELECT * FROM " + viewName).getOnlyValue();
        int result2 = (int) computeActual("SELECT * FROM " + viewName).getOnlyValue();
        assertThat(result2).isNotEqualTo(result1);

        assertUpdate("REFRESH MATERIALIZED VIEW " + viewName, 1);
        int result3 = (int) computeActual("SELECT * FROM " + viewName).getOnlyValue();
        assertThat(result3).isNotEqualTo(result2);
        Thread.sleep(1001);
        int result4 = (int) computeActual("SELECT * FROM " + viewName).getOnlyValue();
        assertThat(result4).isNotEqualTo(result3);
    }

    @Test
    public void testMaterializedViewWithNonDeterministicFunction()
    {
        String sourceTableName = "source_table_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + sourceTableName + " (value INTEGER)");
        assertUpdate("INSERT INTO " + sourceTableName + " VALUES 1", 1);

        // Test with current_timestamp in SELECT list
        String mvName = "mv_with_current_timestamp_" + randomNameSuffix();
        assertUpdate("CREATE MATERIALIZED VIEW " + mvName + " AS SELECT *, current_timestamp AS ts FROM " + sourceTableName);

        assertFreshness(mvName, "STALE");
        assertThat(getLastFreshTime(mvName)).isNull();
        assertUpdate("REFRESH MATERIALIZED VIEW " + mvName, 1);
        // After refresh, MV should be UNKNOWN (not FRESH) because it uses current_timestamp
        assertFreshness(mvName, "UNKNOWN");
        assertThat(getLastFreshTime(mvName)).isNotNull();
        // With no grace period clause (unlimited), UNKNOWN freshness still serves cached data
        ZonedDateTime cachedTs1 = (ZonedDateTime) computeActual("SELECT ts FROM " + mvName).getOnlyValue();
        ZonedDateTime cachedTs2 = (ZonedDateTime) computeActual("SELECT ts FROM " + mvName).getOnlyValue();
        assertThat(cachedTs2).isEqualTo(cachedTs1);

        // Test with current_timestamp in WHERE clause
        String mvName2 = "mv_with_timestamp_in_where_" + randomNameSuffix();
        assertUpdate("CREATE MATERIALIZED VIEW " + mvName2 + " AS SELECT * FROM " + sourceTableName
                + " WHERE current_timestamp > TIMESTAMP '2000-01-01 00:00:00.000 UTC'");

        assertFreshness(mvName2, "STALE");
        assertUpdate("REFRESH MATERIALIZED VIEW " + mvName2, 1);
        assertFreshness(mvName2, "UNKNOWN");

        // Test with random() to verify detection via analysis.getResolvedFunctions() rather than AST node
        String mvName3 = "mv_with_random_" + randomNameSuffix();
        assertUpdate("CREATE MATERIALIZED VIEW " + mvName3 + " AS SELECT *, random() AS rand_val FROM " + sourceTableName);

        assertFreshness(mvName3, "STALE");
        assertUpdate("REFRESH MATERIALIZED VIEW " + mvName3, 1);
        assertFreshness(mvName3, "UNKNOWN");

        // Verify that a deterministic MV is still FRESH after refresh (backward compatibility)
        String mvName4 = "mv_deterministic_" + randomNameSuffix();
        assertUpdate("CREATE MATERIALIZED VIEW " + mvName4 + " AS SELECT * FROM " + sourceTableName);

        assertFreshness(mvName4, "STALE");
        assertUpdate("REFRESH MATERIALIZED VIEW " + mvName4, 1);
        assertFreshness(mvName4, "FRESH");

        assertUpdate("DROP MATERIALIZED VIEW " + mvName);
        assertUpdate("DROP MATERIALIZED VIEW " + mvName2);
        assertUpdate("DROP MATERIALIZED VIEW " + mvName3);
        assertUpdate("DROP MATERIALIZED VIEW " + mvName4);
        assertUpdate("DROP TABLE " + sourceTableName);
    }

    @Test
    public void testMaterializedViewWithSessionScopedExpressions()
    {
        String sourceTableName = "source_table_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + sourceTableName + " (value INTEGER)");
        assertUpdate("INSERT INTO " + sourceTableName + " VALUES 1", 1);

        // Session-scoped expressions (current_user, current_catalog, current_schema, current_path)
        // are constants for materialized views (fixed at creation time), so the MV should be FRESH after refresh
        String mvName = "mv_session_scoped_" + randomNameSuffix();
        assertUpdate("CREATE MATERIALIZED VIEW " + mvName + " AS SELECT *, current_user AS created_by FROM " + sourceTableName);

        assertFreshness(mvName, "STALE");
        assertUpdate("REFRESH MATERIALIZED VIEW " + mvName, 1);
        assertFreshness(mvName, "FRESH");
        assertQuery("SELECT created_by FROM " + mvName, "VALUES 'user'");

        // A different user querying the MV still sees the original creator's name
        // because the MV is FRESH and returns cached data
        Session otherUserSession = Session.builder(getSession())
                .setIdentity(Identity.ofUser("other_user"))
                .build();
        assertQuery(otherUserSession, "SELECT created_by FROM " + mvName, "VALUES 'user'");

        assertUpdate("INSERT INTO " + sourceTableName + " VALUES 2", 1);
        assertFreshness(mvName, "STALE");
        // Stale MV still serves cached data from storage
        assertQuery(otherUserSession, "SELECT created_by FROM " + mvName, "VALUES 'user'");
        // Refresh by a different user picks up the new row
        assertUpdate(otherUserSession, "REFRESH MATERIALIZED VIEW " + mvName, 1);
        assertFreshness(mvName, "FRESH");
        // TODO https://github.com/trinodb/trino/issues/28738 session-scoped expressions should resolve using
        // the MV owner's identity during refresh (like the stale inline path does via analyzeView), but currently
        // the refresh path resolves them from the refreshing user's session.
        // When fixed, this should be: VALUES ('user'), ('user')
        assertQuery("SELECT created_by FROM " + mvName, "VALUES ('user'), ('other_user')");

        assertUpdate("DROP MATERIALIZED VIEW " + mvName);
        assertUpdate("DROP TABLE " + sourceTableName);
    }

    @Test
    public void testMaterializedViewWithNonDeterministicFunctionAndGracePeriod()
    {
        String sourceTableName = "source_table_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + sourceTableName + " (value INTEGER)");
        assertUpdate("INSERT INTO " + sourceTableName + " VALUES 1", 1);

        String mvName = "mv_nondet_grace_" + randomNameSuffix();
        assertUpdate("CREATE MATERIALIZED VIEW " + mvName + " GRACE PERIOD INTERVAL '1' HOUR" +
                " AS SELECT CURRENT_TIMESTAMP AS ts FROM " + sourceTableName);

        assertFreshness(mvName, "STALE");
        assertThat(getLastFreshTime(mvName)).isNull();
        ZonedDateTime ts1 = (ZonedDateTime) computeActual("SELECT * FROM " + mvName).getOnlyValue();
        ZonedDateTime ts2 = (ZonedDateTime) computeActual("SELECT * FROM " + mvName).getOnlyValue();
        // Each SELECT re-executes query since MV is STALE, so timestamps differ
        assertThat(ts2).isNotEqualTo(ts1);

        assertUpdate("REFRESH MATERIALIZED VIEW " + mvName, 1);
        assertFreshness(mvName, "UNKNOWN");
        ZonedDateTime lastFreshTime = getLastFreshTime(mvName);
        assertThat(lastFreshTime).isNotNull();

        // SELECT within grace period returns cached data
        ZonedDateTime cachedTs = (ZonedDateTime) computeActual("SELECT * FROM " + mvName).getOnlyValue();
        ZonedDateTime cachedTs2 = (ZonedDateTime) computeActual("SELECT * FROM " + mvName).getOnlyValue();
        assertThat(cachedTs2).isEqualTo(cachedTs);

        // SELECT with session start beyond grace period re-executes base query, gets fresh timestamp
        Session afterGracePeriod = Session.builder(getSession())
                .setSystemProperty(SESSION_START_TIME_PROPERTY, Instant.now().plus(1, ChronoUnit.DAYS).toString())
                .build();
        ZonedDateTime freshTs = (ZonedDateTime) computeActual(afterGracePeriod, "SELECT * FROM " + mvName).getOnlyValue();
        assertThat(freshTs).isNotEqualTo(cachedTs);

        // Refresh again and verify new cached data is served, with updated last_fresh_time
        assertUpdate("REFRESH MATERIALIZED VIEW " + mvName, 1);
        assertThat(getLastFreshTime(mvName)).isAfter(lastFreshTime);
        ZonedDateTime newCachedTs = (ZonedDateTime) computeActual("SELECT * FROM " + mvName).getOnlyValue();
        assertThat(newCachedTs).isNotEqualTo(cachedTs);

        assertUpdate("DROP MATERIALIZED VIEW " + mvName);
        assertUpdate("DROP TABLE " + sourceTableName);
    }

    @Test
    public void testIncrementalRefresh()
    {
        String sourceTableName = "source_table" + randomNameSuffix();
        String materializedViewName = "test_materialized_view_" + randomNameSuffix();

        Session defaultSession = getSession();
        Session incrementalRefreshDisabled = Session.builder(getSession())
                .setCatalogSessionProperty("iceberg", "incremental_refresh_enabled", "false")
                .build();

        String matViewDef = "SELECT a, b FROM %s WHERE a < 3 OR a > 5".formatted(sourceTableName);

        // create source table and two identical MVs
        assertUpdate("CREATE TABLE %s (a int, b varchar)".formatted(sourceTableName));
        assertUpdate("INSERT INTO %s VALUES (1, 'abc'), (2, 'def')".formatted(sourceTableName), 2);
        assertUpdate("CREATE MATERIALIZED VIEW %s_1 AS %s".formatted(materializedViewName, matViewDef));
        assertUpdate("CREATE MATERIALIZED VIEW %s_2 AS %s".formatted(materializedViewName, matViewDef));

        // execute first refresh: afterwards both MVs will contain: (1, 'abc'), (2, 'def')
        assertUpdate("REFRESH MATERIALIZED VIEW %s_1".formatted(materializedViewName), 2);
        assertUpdate("REFRESH MATERIALIZED VIEW %s_2".formatted(materializedViewName), 2);

        // add some new rows to source
        assertUpdate("INSERT INTO %s VALUES (3, 'ghi'), (4, 'jkl'), (5, 'mno'), (6, 'pqr')".formatted(sourceTableName), 4);

        // will do incremental refresh, and only add: (6, 'pqr')
        assertUpdate(defaultSession, "REFRESH MATERIALIZED VIEW %s_1".formatted(materializedViewName), 1);
        // will do full refresh, and (re)add: (1, 'abc'), (2, 'def'), (6, 'pqr')
        assertUpdate(incrementalRefreshDisabled, "REFRESH MATERIALIZED VIEW %s_2".formatted(materializedViewName), 3);

        // verify that view contents are the same
        assertThat(query("TABLE %s_1".formatted(materializedViewName))).matches("VALUES (1, VARCHAR 'abc'), (2, VARCHAR 'def'), (6, VARCHAR 'pqr')");
        assertThat(query("TABLE %s_2".formatted(materializedViewName))).matches("VALUES (1, VARCHAR 'abc'), (2, VARCHAR 'def'), (6, VARCHAR 'pqr')");

        // cleanup
        assertUpdate("DROP MATERIALIZED VIEW %s_1".formatted(materializedViewName));
        assertUpdate("DROP MATERIALIZED VIEW %s_2".formatted(materializedViewName));
        assertUpdate("DROP TABLE %s".formatted(sourceTableName));
    }

    @Test
    public void testRefreshWithHistoricalSnapshot()
    {
        try (TestTable source = newTrinoTable("test_historical_refresh", "AS SELECT 1 AS value")) {
            long snapshotId = getLatestSnapshotId(source.getName());
            String materializedViewName = "test_materialized_view_" + randomNameSuffix();
            // Keep queries on the storage table after newer source snapshots appear.
            assertUpdate("CREATE MATERIALIZED VIEW %s GRACE PERIOD INTERVAL '1' DAY AS SELECT value FROM %s FOR VERSION AS OF %s"
                    .formatted(materializedViewName, source.getName(), snapshotId));
            try {
                assertUpdate("REFRESH MATERIALIZED VIEW " + materializedViewName, 1);
                assertThat(query("TABLE " + materializedViewName)).matches("VALUES 1");

                assertUpdate("INSERT INTO " + source.getName() + " VALUES 2", 1);
                assertThat(query("SELECT value FROM %s FOR VERSION AS OF %s".formatted(source.getName(), snapshotId))).matches("VALUES 1");

                // The pinned snapshot is unchanged, so the refreshes have nothing to write
                assertUpdate("REFRESH MATERIALIZED VIEW " + materializedViewName, 0);
                assertThat(query("TABLE " + materializedViewName)).matches("VALUES 1");
                assertUpdate("REFRESH MATERIALIZED VIEW " + materializedViewName, 0);
                assertThat(query("TABLE " + materializedViewName)).matches("VALUES 1");
            }
            finally {
                assertUpdate("DROP MATERIALIZED VIEW " + materializedViewName);
            }
        }
    }

    @Test
    public void testIncrementalRefreshWithHistoricalSnapshot()
    {
        try (TestTable source = newTrinoTable("test_historical_refresh", "AS SELECT 1 AS value")) {
            long firstSnapshotId = getLatestSnapshotId(source.getName());
            try (TestView sourceView = new TestView(
                    getQueryRunner()::execute,
                    "test_historical_source",
                    "SELECT value FROM %s FOR VERSION AS OF %s".formatted(source.getName(), firstSnapshotId))) {
                String materializedViewName = "test_materialized_view_" + randomNameSuffix();
                assertUpdate("CREATE MATERIALIZED VIEW %s GRACE PERIOD INTERVAL '1' DAY AS SELECT value FROM %s"
                        .formatted(materializedViewName, sourceView.getName()));
                try {
                    assertUpdate("REFRESH MATERIALIZED VIEW " + materializedViewName, 1);
                    assertUpdate("INSERT INTO " + source.getName() + " VALUES 2", 1);
                    long secondSnapshotId = getLatestSnapshotId(source.getName());
                    assertUpdate("INSERT INTO " + source.getName() + " VALUES 3", 1);

                    assertUpdate("CREATE OR REPLACE VIEW %s AS SELECT value FROM %s FOR VERSION AS OF %s"
                            .formatted(sourceView.getName(), source.getName(), secondSnapshotId));
                    assertThat(query("TABLE " + sourceView.getName())).matches("VALUES 1, 2");
                    assertUpdate("REFRESH MATERIALIZED VIEW " + materializedViewName, 1);
                    assertThat(query("TABLE " + materializedViewName)).matches("VALUES 1, 2");

                    assertUpdate("CREATE OR REPLACE VIEW %s AS SELECT value FROM %s FOR VERSION AS OF %s"
                            .formatted(sourceView.getName(), source.getName(), firstSnapshotId));
                    assertThat(query("TABLE " + sourceView.getName())).matches("VALUES 1");
                    assertUpdate("REFRESH MATERIALIZED VIEW " + materializedViewName, 1);
                    assertThat(query("TABLE " + materializedViewName)).matches("VALUES 1");
                }
                finally {
                    assertUpdate("DROP MATERIALIZED VIEW " + materializedViewName);
                }
            }
        }
    }

    @Test
    public void testIncrementalRefreshAfterAdvancingNestedViewPin()
    {
        try (TestTable source = newTrinoTable("test_view_pin_refresh", "AS SELECT 1 AS value")) {
            long firstSnapshotId = getLatestSnapshotId(source.getName());
            try (TestView inner = new TestView(getQueryRunner()::execute, "test_inner", "SELECT value FROM %s FOR VERSION AS OF %s".formatted(source.getName(), firstSnapshotId));
                    TestView outer = new TestView(getQueryRunner()::execute, "test_outer", "SELECT value FROM " + inner.getName())) {
                String name = "test_materialized_view_" + randomNameSuffix();
                assertUpdate("CREATE MATERIALIZED VIEW " + name + " GRACE PERIOD INTERVAL '1' DAY AS SELECT value FROM " + outer.getName());
                try {
                    assertUpdate("REFRESH MATERIALIZED VIEW " + name, 1);
                    assertUpdate("INSERT INTO " + source.getName() + " VALUES 2", 1);
                    assertUpdate("INSERT INTO " + source.getName() + " VALUES 3", 1);

                    assertUpdate("CREATE OR REPLACE VIEW %s AS SELECT value FROM %s FOR VERSION AS OF %s"
                            .formatted(inner.getName(), source.getName(), getLatestSnapshotId(source.getName())));
                    // Only the rows added after the old pin are written; a full refresh would write 3 rows
                    assertUpdate("REFRESH MATERIALIZED VIEW " + name, 2);
                    assertThat(query("TABLE " + name)).matches("VALUES 1, 2, 3");
                    assertFreshness(name, "FRESH");
                    assertUpdate("REFRESH MATERIALIZED VIEW " + name, 0);
                }
                finally {
                    assertUpdate("DROP MATERIALIZED VIEW " + name);
                }
            }
        }
    }

    @Test
    public void testRefreshAfterReplacingViewWithSameSnapshot()
    {
        try (TestTable source = newTrinoTable("test_same_snapshot_view_refresh", "AS SELECT 1 AS value")) {
            long snapshotId = getLatestSnapshotId(source.getName());
            try (TestView sourceView = new TestView(
                    getQueryRunner()::execute,
                    "test_same_snapshot_source_" + randomNameSuffix(),
                    "SELECT value FROM %s FOR VERSION AS OF %s".formatted(source.getName(), snapshotId))) {
                String materializedViewName = "test_materialized_view_" + randomNameSuffix();
                assertUpdate("CREATE MATERIALIZED VIEW %s GRACE PERIOD INTERVAL '1' DAY AS SELECT value FROM %s"
                        .formatted(materializedViewName, sourceView.getName()));
                try {
                    assertUpdate("REFRESH MATERIALIZED VIEW " + materializedViewName, 1);
                    assertThat(query("TABLE " + materializedViewName)).matches("VALUES 1");

                    assertUpdate("INSERT INTO " + source.getName() + " VALUES 2", 1);
                    assertUpdate("CREATE OR REPLACE VIEW %s AS SELECT value + 10 AS value FROM %s FOR VERSION AS OF %s"
                            .formatted(sourceView.getName(), source.getName(), snapshotId));
                    assertThat(query("TABLE " + sourceView.getName())).matches("VALUES 11");

                    assertUpdate("REFRESH MATERIALIZED VIEW " + materializedViewName, 1);
                    assertThat(query("TABLE " + materializedViewName)).matches("VALUES 11");
                }
                finally {
                    assertUpdate("DROP MATERIALIZED VIEW " + materializedViewName);
                }
            }
        }
    }

    @Test
    public void testRefreshAfterReplacingNestedViewWithoutTableChanges()
    {
        try (TestTable source = newTrinoTable("test_view_refresh", "AS SELECT 1 AS value")) {
            String pinnedSource = "%s FOR VERSION AS OF %s".formatted(source.getName(), getLatestSnapshotId(source.getName()));
            try (TestView inner = new TestView(getQueryRunner()::execute, "test_inner", "SELECT value FROM " + pinnedSource);
                    TestView outer = new TestView(getQueryRunner()::execute, "test_outer", "SELECT value FROM " + inner.getName())) {
                String name = "test_materialized_view_" + randomNameSuffix();
                assertUpdate("CREATE MATERIALIZED VIEW " + name + " GRACE PERIOD INTERVAL '1' DAY AS SELECT value FROM " + outer.getName());
                try {
                    assertUpdate("REFRESH MATERIALIZED VIEW " + name, 1);
                    assertFreshness(name, "FRESH");
                    assertUpdate("CREATE OR REPLACE VIEW " + inner.getName() + " AS SELECT value + 10 AS value FROM " + pinnedSource);
                    assertFreshness(name, "STALE");
                    assertUpdate("REFRESH MATERIALIZED VIEW " + name, 1);
                    assertThat(query("TABLE " + name)).matches("VALUES 11");
                    assertFreshness(name, "FRESH");
                    assertUpdate("REFRESH MATERIALIZED VIEW " + name, 0);

                    // Advancing main does not change the pinned input or the view definitions.
                    assertUpdate("INSERT INTO " + source.getName() + " VALUES 2", 1);
                    assertUpdate("REFRESH MATERIALIZED VIEW " + name, 0);
                    assertThat(getStorageTableMetadata(name).currentSnapshot().summary().getOrDefault("added-data-files", "0")).isEqualTo("0");
                    assertThat(query("TABLE " + name)).matches("VALUES 11");

                    // A different projection cannot be applied only to the rows added after the old pin.
                    assertUpdate("CREATE OR REPLACE VIEW %s AS SELECT value + 20 AS value FROM %s FOR VERSION AS OF %s"
                            .formatted(inner.getName(), source.getName(), getLatestSnapshotId(source.getName())));
                    assertUpdate("REFRESH MATERIALIZED VIEW " + name, 2);
                    assertThat(query("TABLE " + name)).matches("VALUES 21, 22");
                }
                finally {
                    assertUpdate("DROP MATERIALIZED VIEW " + name);
                }
            }
        }
    }

    @Test
    public void testRefreshAfterReplacingViewWithNewData()
    {
        try (TestTable source = newTrinoTable("test_view_refresh", "AS SELECT 1 AS value");
                TestView view = new TestView(getQueryRunner()::execute, "test_source_view", "SELECT value FROM " + source.getName())) {
            String name = "test_materialized_view_" + randomNameSuffix();
            assertUpdate("CREATE MATERIALIZED VIEW " + name + " GRACE PERIOD INTERVAL '0' SECOND AS SELECT value FROM " + view.getName());
            try {
                assertUpdate("REFRESH MATERIALIZED VIEW " + name, 1);
                assertUpdate("INSERT INTO " + source.getName() + " VALUES 2", 1);
                assertUpdate("REFRESH MATERIALIZED VIEW " + name, 1);
                assertUpdate("ALTER MATERIALIZED VIEW " + name + " EXECUTE OPTIMIZE");
                assertFreshness(name, "FRESH");

                assertUpdate("CREATE OR REPLACE VIEW " + view.getName() + " AS SELECT value + 10 AS value FROM " + source.getName());
                assertFreshness(name, "STALE");
                assertThat(query("TABLE " + name)).matches("VALUES 11, 12");
                assertUpdate("INSERT INTO " + source.getName() + " VALUES 3", 1);
                assertUpdate("REFRESH MATERIALIZED VIEW " + name, 3);
                assertThat(query("TABLE " + name)).matches("VALUES 11, 12, 13");
            }
            finally {
                assertUpdate("DROP MATERIALIZED VIEW " + name);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"current_timestamp(6)", "(SELECT current_timestamp(6))"})
    public void testRefreshRecomputesCurrentTimeFunctionInSourceView(String expression)
    {
        try (TestTable source = newTrinoTable("test_current_time_view", "AS SELECT 1 AS value");
                TestView view = new TestView(getQueryRunner()::execute, "test_current_time_view", "SELECT value, %s AS ts FROM %s".formatted(expression, source.getName()))) {
            String name = "test_materialized_view_" + randomNameSuffix();
            assertUpdate("CREATE MATERIALIZED VIEW " + name + " AS SELECT value, ts FROM " + view.getName());
            try {
                assertUpdate("REFRESH MATERIALIZED VIEW " + name, 1);
                assertFreshness(name, "UNKNOWN");
                Object firstTimestamp = computeScalar("SELECT ts FROM " + name);

                assertUpdate("REFRESH MATERIALIZED VIEW " + name, 1);
                assertThat(computeScalar("SELECT ts FROM " + name)).isNotEqualTo(firstTimestamp);
            }
            finally {
                assertUpdate("DROP MATERIALIZED VIEW " + name);
            }
        }
    }

    @Test
    public void testIncrementalRefreshAfterExpiringFromSnapshot()
    {
        Session sessionWithShortRetentionUnlocked = Session.builder(getSession())
                .setCatalogSessionProperty("iceberg", "expire_snapshots_min_retention", "0s")
                .build();
        try (TestTable source = newTrinoTable("test_expired_from_snapshot", "AS SELECT 1 AS value")) {
            String materializedViewName = "test_materialized_view_" + randomNameSuffix();
            assertUpdate("CREATE MATERIALIZED VIEW %s GRACE PERIOD INTERVAL '1' DAY AS SELECT value FROM %s"
                    .formatted(materializedViewName, source.getName()));
            try {
                assertUpdate("REFRESH MATERIALIZED VIEW " + materializedViewName, 1);
                assertUpdate("INSERT INTO " + source.getName() + " VALUES 2", 1);
                assertUpdate("INSERT INTO " + source.getName() + " VALUES 3", 1);
                computeActual(sessionWithShortRetentionUnlocked, "ALTER TABLE " + source.getName() + " EXECUTE EXPIRE_SNAPSHOTS (retention_threshold => '0s', retain_last => 2)");
                assertThat(query("SELECT count(*) FROM \"" + source.getName() + "$snapshots\"")).matches("VALUES BIGINT '2'");

                assertUpdate("REFRESH MATERIALIZED VIEW " + materializedViewName, 2);
                assertThat(query("TABLE " + materializedViewName)).matches("VALUES 1, 2, 3");
            }
            finally {
                assertUpdate("DROP MATERIALIZED VIEW " + materializedViewName);
            }
        }
    }

    @Test
    public void testFullRefreshForNonDeterministicFunction()
    {
        String sourceTableName = "source_table" + randomNameSuffix();
        String materializedViewName = "test_materialized_view_" + randomNameSuffix();

        assertUpdate("CREATE TABLE %s (a int, b varchar)".formatted(sourceTableName));
        assertUpdate("INSERT INTO %s VALUES (1, 'abc'), (2, 'def')".formatted(sourceTableName), 2);

        // non-deterministic function in SELECT
        String mvInSelect = materializedViewName + "_select";
        assertUpdate("CREATE MATERIALIZED VIEW %s AS SELECT a, b, current_timestamp AS ts FROM %s WHERE a < 3 OR a > 5".formatted(mvInSelect, sourceTableName));

        // non-deterministic function in WHERE
        String mvInWhere = materializedViewName + "_where";
        assertUpdate("CREATE MATERIALIZED VIEW %s AS SELECT a, b FROM %s WHERE (a < 3 OR a > 5) AND current_timestamp > timestamp '2000-01-01'".formatted(mvInWhere, sourceTableName));

        // first refresh is always full, should contain 2 rows
        assertUpdate("REFRESH MATERIALIZED VIEW %s".formatted(mvInSelect), 2);
        assertUpdate("REFRESH MATERIALIZED VIEW %s".formatted(mvInWhere), 2);

        // add new rows to source
        assertUpdate("INSERT INTO %s VALUES (3, 'ghi'), (4, 'jkl'), (5, 'mno'), (6, 'pqr')".formatted(sourceTableName), 4);

        // second refresh should be full too because of non-deterministic function
        // full refresh should return rows matching filter: (1, 'abc'), (2, 'def'), (6, 'pqr') = 3 rows
        // incremental would only return the new matching row: (6, 'pqr') = 1 row
        assertUpdate("REFRESH MATERIALIZED VIEW %s".formatted(mvInSelect), 3);
        assertUpdate("REFRESH MATERIALIZED VIEW %s".formatted(mvInWhere), 3);
        assertThat(query("SELECT a, b FROM %s".formatted(mvInSelect))).matches("VALUES (1, VARCHAR 'abc'), (2, VARCHAR 'def'), (6, VARCHAR 'pqr')");
        assertThat(query("SELECT a, b FROM %s".formatted(mvInWhere))).matches("VALUES (1, VARCHAR 'abc'), (2, VARCHAR 'def'), (6, VARCHAR 'pqr')");

        // cleanup
        assertUpdate("DROP MATERIALIZED VIEW %s".formatted(mvInSelect));
        assertUpdate("DROP MATERIALIZED VIEW %s".formatted(mvInWhere));
        assertUpdate("DROP TABLE %s".formatted(sourceTableName));
    }

    @Test
    public void testFullRefreshForUnion()
    {
        String sourceTableName = "source_table" + randomNameSuffix();
        String materializedViewName = "test_materialized_view_" + randomNameSuffix();

        Session defaultSession = getSession();

        String matViewDef =
                """
                        SELECT a, b FROM %s a WHERE a.a < 3 UNION ALL
                        SELECT * FROM %s b WHERE b.a > 5""".formatted(sourceTableName, sourceTableName);

        // create source table and two identical MVs
        assertUpdate("CREATE TABLE %s (a int, b varchar)".formatted(sourceTableName));
        assertUpdate("INSERT INTO %s VALUES (1, 'abc'), (2, 'def')".formatted(sourceTableName), 2);
        assertUpdate("CREATE MATERIALIZED VIEW %s AS %s".formatted(materializedViewName, matViewDef));

        // execute first refresh: afterwards both MVs will contain: (1, 'abc'), (2, 'def')
        assertUpdate("REFRESH MATERIALIZED VIEW %s".formatted(materializedViewName), 2);

        // add some new rows to source
        assertUpdate("INSERT INTO %s VALUES (3, 'ghi'), (4, 'jkl'), (5, 'mno'), (6, 'pqr')".formatted(sourceTableName), 4);

        // will do a full refresh
        assertUpdate(defaultSession, "REFRESH MATERIALIZED VIEW %s".formatted(materializedViewName), 3);

        // verify that view contents are the same
        assertThat(query("TABLE %s".formatted(materializedViewName))).matches("VALUES (1, VARCHAR 'abc'), (2, VARCHAR 'def'), (6, VARCHAR 'pqr')");

        // cleanup
        assertUpdate("DROP MATERIALIZED VIEW %s".formatted(materializedViewName));
        assertUpdate("DROP TABLE %s".formatted(sourceTableName));
    }

    @Test
    public void testFullRefreshForUpdates()
    {
        String sourceTableName = "source_table" + randomNameSuffix();
        String materializedViewName = "test_materialized_view_" + randomNameSuffix();

        Session defaultSession = getSession();

        String matViewDef = "SELECT a, b FROM %s WHERE a < 3 OR a > 5".formatted(sourceTableName);

        // create source table and an MV
        assertUpdate("CREATE TABLE %s (a int, b varchar)".formatted(sourceTableName));
        assertUpdate("INSERT INTO %s VALUES (1, 'abc'), (2, 'def')".formatted(sourceTableName), 2);
        assertUpdate("CREATE MATERIALIZED VIEW %s AS %s".formatted(materializedViewName, matViewDef));

        // execute first refresh: afterwards both MVs will contain: (1, 'abc'), (2, 'def')
        assertUpdate("REFRESH MATERIALIZED VIEW %s".formatted(materializedViewName), 2);

        // add some new rows to source
        assertUpdate("INSERT INTO %s VALUES (3, 'ghi'), (4, 'jkl'), (5, 'mno'), (6, 'pqr')".formatted(sourceTableName), 4);

        // will do incremental refresh, and only add: (6, 'pqr')
        assertUpdate(defaultSession, "REFRESH MATERIALIZED VIEW %s".formatted(materializedViewName), 1);

        // update one row and append one
        assertUpdate("UPDATE %s SET b = 'updated' WHERE a = 1".formatted(sourceTableName), 1);
        assertUpdate("INSERT INTO %s VALUES (7, 'stv')".formatted(sourceTableName), 1);

        // will do full refresh due to the above update command
        assertUpdate(defaultSession, "REFRESH MATERIALIZED VIEW %s".formatted(materializedViewName), 4);
        // verify view contents
        assertThat(query("TABLE %s".formatted(materializedViewName))).matches("VALUES (1, VARCHAR 'updated'), (2, VARCHAR 'def'), (6, VARCHAR 'pqr'), (7, VARCHAR 'stv')");

        // add some new row to source
        assertUpdate("INSERT INTO %s VALUES (8, 'wxy')".formatted(sourceTableName), 1);
        // will do incremental refresh now since refresh window now does not contain the delete anymore, and only add: (8, 'wxy')
        assertUpdate(defaultSession, "REFRESH MATERIALIZED VIEW %s".formatted(materializedViewName), 1);
        // verify view contents
        assertThat(query("TABLE %s".formatted(materializedViewName))).matches("VALUES (1, VARCHAR 'updated'), (2, VARCHAR 'def'), (6, VARCHAR 'pqr'), (7, VARCHAR 'stv'), (8, VARCHAR 'wxy')");

        // cleanup
        assertUpdate("DROP MATERIALIZED VIEW %s".formatted(materializedViewName));
        assertUpdate("DROP TABLE %s".formatted(sourceTableName));
    }

    @Test
    public void testRefreshWithCompaction()
    {
        String sourceTableName = "source_table" + randomNameSuffix();
        String materializedViewName = "test_materialized_view_" + randomNameSuffix();

        Session defaultSession = getSession();

        String matViewDef = "SELECT a, b FROM %s WHERE a < 3 OR a > 5".formatted(sourceTableName);

        // create source table and an MV
        assertUpdate("CREATE TABLE %s (a int, b varchar)".formatted(sourceTableName));
        assertUpdate("INSERT INTO %s VALUES (1, 'abc'), (2, 'def')".formatted(sourceTableName), 2);
        assertUpdate("CREATE MATERIALIZED VIEW %s AS %s".formatted(materializedViewName, matViewDef));

        // execute first refresh: afterwards both MVs will contain: (1, 'abc'), (2, 'def')
        assertUpdate("REFRESH MATERIALIZED VIEW %s".formatted(materializedViewName), 2);

        // add some new rows to source
        assertUpdate("INSERT INTO %s VALUES (3, 'ghi'), (4, 'jkl'), (5, 'mno'), (6, 'pqr')".formatted(sourceTableName), 4);

        // will do incremental refresh, and only add: (6, 'pqr')
        assertUpdate(defaultSession, "REFRESH MATERIALIZED VIEW %s".formatted(materializedViewName), 1);
        // verify view contents
        assertThat(query("TABLE %s".formatted(materializedViewName))).matches("VALUES (1, VARCHAR 'abc'), (2, VARCHAR 'def'), (6, VARCHAR 'pqr')");

        // run compaction - after that, refresh will update 0 rows
        assertUpdate(defaultSession, "ALTER TABLE %s EXECUTE OPTIMIZE".formatted(sourceTableName));
        assertUpdate(defaultSession, "REFRESH MATERIALIZED VIEW %s".formatted(materializedViewName), 0);
        // verify view contents
        assertThat(query("TABLE %s".formatted(materializedViewName))).matches("VALUES (1, VARCHAR 'abc'), (2, VARCHAR 'def'), (6, VARCHAR 'pqr')");

        // add some new rows to source
        assertUpdate("INSERT INTO %s VALUES (7, 'stv'), (8, 'wxy')".formatted(sourceTableName), 2);
        // will do incremental refresh, and only add: (7, 'stv'), (8, 'wxy')
        assertUpdate(defaultSession, "REFRESH MATERIALIZED VIEW %s".formatted(materializedViewName), 2);
        // verify view contents
        assertThat(query("TABLE %s".formatted(materializedViewName))).matches("VALUES (1, VARCHAR 'abc'), (2, VARCHAR 'def'), (6, VARCHAR 'pqr'), (7, VARCHAR 'stv'), (8, VARCHAR 'wxy')");

        // cleanup
        assertUpdate("DROP MATERIALIZED VIEW %s".formatted(materializedViewName));
        assertUpdate("DROP TABLE %s".formatted(sourceTableName));
    }

    @Test
    public void testSplitOffsetsOnStorageTable()
    {
        String materializedViewName = "test_split_offsets_" + randomNameSuffix();
        computeActual(format("CREATE MATERIALIZED VIEW %s WITH (parquet_writer_row_group_size = '1kB') AS SELECT * FROM tpch.tiny.nation", materializedViewName));
        assertUpdate("REFRESH MATERIALIZED VIEW " + materializedViewName, 25);

        assertQueryStats(
                getSession(),
                "SELECT * FROM " + materializedViewName,
                stats -> {
                    OperatorStats scanStats = stats.getOperatorSummaries()
                            .stream()
                            .filter(summary -> summary.getOperatorType().startsWith("ScanFilter"))
                            .collect(onlyElement());
                    assertThat(scanStats.getTotalDrivers()).isGreaterThan(1);
                },
                result -> assertThat(result.getRowCount()).isEqualTo(25));
    }

    protected String getColumnComment(String tableName, String columnName)
    {
        return (String) computeScalar("SELECT comment FROM information_schema.columns WHERE table_schema = '" + getSession().getSchema().orElseThrow() + "' AND table_name = '" + tableName + "' AND column_name = '" + columnName + "'");
    }

    private TableMetadata getStorageTableMetadata(String materializedViewName)
    {
        QueryRunner queryRunner = getQueryRunner();
        TrinoFileSystem fileSystemFactory = getFileSystemFactory(queryRunner).create(ConnectorIdentity.ofUser("test"));
        Location metadataLocation = Location.of(getStorageMetadataLocation(materializedViewName));
        return TableMetadataParser.read(FILE_IO_FACTORY.create(fileSystemFactory), metadataLocation.toString());
    }

    private long getLatestSnapshotId(String tableName)
    {
        return (long) computeScalar(format("SELECT snapshot_id FROM \"%s$snapshots\" ORDER BY committed_at DESC FETCH FIRST 1 ROW WITH TIES", tableName));
    }

    private void assertFreshness(String viewName, String expected)
    {
        assertThat((String) computeScalar("SELECT freshness FROM system.metadata.materialized_views WHERE catalog_name = CURRENT_CATALOG AND schema_name = CURRENT_SCHEMA AND name = '" + viewName + "'")).isEqualTo(expected);
    }

    private ZonedDateTime getLastFreshTime(String viewName)
    {
        return (ZonedDateTime) computeActual("SELECT last_fresh_time FROM system.metadata.materialized_views WHERE catalog_name = CURRENT_CATALOG AND schema_name = CURRENT_SCHEMA AND name = '" + viewName + "'").getOnlyValue();
    }

    public static class SequenceTableFunction
            extends AbstractConnectorTableFunction
    {
        public SequenceTableFunction()
        {
            super("system", "sequence_function", List.of(), GENERIC_TABLE, "");
        }

        @Override
        public TableFunctionAnalysis analyze(ConnectorSession session, ConnectorTransactionHandle transaction, Map<String, Argument> arguments, ConnectorAccessControl accessControl)
        {
            return TableFunctionAnalysis.builder()
                    .handle(new SequenceTableFunctionHandle())
                    .returnedType(new Descriptor(ImmutableList.of(new Descriptor.Field("next_value", Optional.of(INTEGER)))))
                    .build();
        }
    }

    public record SequenceTableFunctionHandle()
            implements ConnectorTableFunctionHandle {}

    public static class SequenceTableFunctionProcessorProvider
            implements TableFunctionProcessorProvider
    {
        private final SequenceFunctionProcessor sequenceFunctionProcessor = new SequenceFunctionProcessor();

        @Override
        public TableFunctionSplitProcessor getSplitProcessor(
                ConnectorSession session,
                ConnectorTableFunctionHandle handle,
                Optional<ConnectorTableCredentials> tableCredentials,
                ConnectorSplit split,
                MemoryContext memoryContext)
        {
            sequenceFunctionProcessor.reset();
            return sequenceFunctionProcessor;
        }
    }

    public static class SequenceFunctionProcessor
            implements TableFunctionSplitProcessor
    {
        private static final AtomicInteger generator = new AtomicInteger(10);
        private final AtomicBoolean finished = new AtomicBoolean(false);

        @Override
        public TableFunctionProcessorState process()
        {
            if (finished.get()) {
                return FINISHED;
            }
            BlockBuilder builder = INTEGER.createFixedSizeBlockBuilder(1);
            INTEGER.writeInt(builder, generator.getAndIncrement());
            finished.set(true);
            return produced(new Page(builder.build()));
        }

        public void reset()
        {
            finished.set(false);
        }
    }

    public record SequenceConnectorSplit()
            implements ConnectorSplit
    {
        private static final int INSTANCE_SIZE = instanceSize(SequenceConnectorSplit.class);

        @JsonIgnore
        @Override
        public SplitWeight getSplitWeight()
        {
            return SplitWeight.standard();
        }

        @Override
        public long getRetainedSizeInBytes()
        {
            return INSTANCE_SIZE;
        }
    }
}
