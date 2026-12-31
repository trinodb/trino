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
package io.trino.plugin.bigquery;

import com.google.cloud.bigquery.FieldValue;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableMultiset;
import com.google.common.collect.Multiset;
import dev.failsafe.Failsafe;
import dev.failsafe.RetryPolicy;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.trino.Session;
import io.trino.plugin.bigquery.BigQueryQueryRunner.BigQuerySqlExecutor;
import io.trino.spi.QueryId;
import io.trino.spi.predicate.TupleDomain;
import io.trino.sql.planner.assertions.PlanMatchPattern;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.LimitNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.testing.BaseConnectorTest;
import io.trino.testing.MaterializedResult;
import io.trino.testing.QueryRunner;
import io.trino.testing.QueryRunner.MaterializedResultWithPlan;
import io.trino.testing.TestingConnectorBehavior;
import io.trino.testing.sql.TestTable;
import io.trino.testing.sql.TestView;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.function.Consumer;
import java.util.function.Function;

import static com.google.common.base.Strings.nullToEmpty;
import static com.google.common.base.Throwables.getCausalChain;
import static com.google.common.collect.ImmutableMultiset.toImmutableMultiset;
import static com.google.common.collect.MoreCollectors.onlyElement;
import static io.trino.plugin.bigquery.BigQueryQueryRunner.TEST_SCHEMA;
import static io.trino.spi.connector.ConnectorMetadata.MODIFYING_ROWS_MESSAGE;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.planner.assertions.PlanMatchPattern.anyNot;
import static io.trino.sql.planner.assertions.PlanMatchPattern.anyTree;
import static io.trino.sql.planner.assertions.PlanMatchPattern.node;
import static io.trino.sql.planner.assertions.PlanMatchPattern.tableScan;
import static io.trino.testing.MaterializedResult.resultBuilder;
import static io.trino.testing.MultisetAssertions.assertMultisetsEqual;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.testing.TestingProperties.requiredNonEmptySystemProperty;
import static io.trino.testing.assertions.Assert.assertConsistently;
import static io.trino.testing.assertions.Assert.assertEventually;
import static java.lang.String.format;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assumptions.abort;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public abstract class BaseBigQueryConnectorTest
        extends BaseConnectorTest
{
    private static final RetryPolicy<Object> BIGQUERY_TRANSIENT_FAILURE_RETRY_POLICY = RetryPolicy.builder()
            .handleIf(BaseBigQueryConnectorTest::isTransientBigQueryFailure)
            .withDelay(java.time.Duration.ofSeconds(10))
            .withMaxAttempts(3)
            .build();

    protected BigQuerySqlExecutor bigQuerySqlExecutor;
    private String gcpStorageBucket;
    private String bigQueryConnectionId;

    @BeforeAll
    public void initBigQueryExecutor()
    {
        this.bigQuerySqlExecutor = new BigQuerySqlExecutor();
        // Prerequisite: upload region.csv in resources directory to gs://{testing.gcp-storage-bucket}/tpch/tiny/region.csv
        this.gcpStorageBucket = requiredNonEmptySystemProperty("testing.gcp-storage-bucket");
        this.bigQueryConnectionId = requiredNonEmptySystemProperty("testing.bigquery-connection-id");
    }

    @Override
    protected boolean hasBehavior(TestingConnectorBehavior connectorBehavior)
    {
        return switch (connectorBehavior) {
            case SUPPORTS_TRUNCATE -> true;
            case SUPPORTS_ADD_COLUMN,
                 SUPPORTS_CREATE_MATERIALIZED_VIEW,
                 SUPPORTS_CREATE_VIEW,
                 SUPPORTS_DEFAULT_COLUMN_VALUE,
                 SUPPORTS_LIMIT_PUSHDOWN,
                 SUPPORTS_MAP_TYPE,
                 SUPPORTS_MERGE,
                 SUPPORTS_NEGATIVE_DATE,
                 SUPPORTS_NOT_NULL_CONSTRAINT,
                 SUPPORTS_RENAME_COLUMN,
                 SUPPORTS_RENAME_SCHEMA,
                 SUPPORTS_RENAME_TABLE,
                 SUPPORTS_SET_COLUMN_TYPE,
                 SUPPORTS_TOPN_PUSHDOWN,
                 SUPPORTS_UPDATE -> false;
            default -> super.hasBehavior(connectorBehavior);
        };
    }

    @Test
    @Override // BigQuery connector exposes location property
    public void testShowCreateSchema()
    {
        String schemaName = getSession().getSchema().orElseThrow();
        assertThat((String) computeScalar("SHOW CREATE SCHEMA " + schemaName))
                .isEqualTo(
                        """
                        CREATE SCHEMA %s.%s
                        WITH (
                           location = 'US'
                        )""".formatted(getSession().getCatalog().orElseThrow(), schemaName));
    }

    @Test
    public void testCreateSchemaWithLocation()
    {
        String schemaName = "test_schema_with_location_" + randomNameSuffix();
        try {
            assertUpdate("CREATE SCHEMA " + schemaName + " WITH (location = 'us-east1')");
            assertThat((String) computeScalar("SHOW CREATE SCHEMA " + schemaName))
                    .contains("location = 'us-east1'");
        }
        finally {
            assertUpdate("DROP SCHEMA IF EXISTS " + schemaName);
        }
    }

    @Test
    public void testCreateSchemaWithInvalidLocation()
    {
        String schemaName = "test_schema_with_invalid_location_" + randomNameSuffix();
        try {
            assertQueryFails("CREATE SCHEMA " + schemaName + " WITH (location = 'invalid-location')", "Failed to create schema.*");
        }
        finally {
            assertUpdate("DROP SCHEMA IF EXISTS " + schemaName);
        }
    }

    @Test
    @Disabled // Disable this test because this test is slow and BigQuery connector doesn't support sample pushdown
    @Override
    public void testTableSampleBernoulli() {}

    @Override
    @Test
    public void testShowColumns()
    {
        assertThat(query("SHOW COLUMNS FROM orders")).result().matches(getDescribeOrdersResult());
    }

    @Override
    protected MaterializedResult getDescribeOrdersResult()
    {
        // shippriority column is bigint (not integer) in BigQuery connector
        return resultBuilder(VARCHAR, VARCHAR, VARCHAR, VARCHAR)
                .row("orderkey", "bigint", "", "")
                .row("custkey", "bigint", "", "")
                .row("orderstatus", "varchar", "", "")
                .row("totalprice", "double", "", "")
                .row("orderdate", "date", "", "")
                .row("orderpriority", "varchar", "", "")
                .row("clerk", "varchar", "", "")
                .row("shippriority", "bigint", "", "")
                .row("comment", "varchar", "", "")
                .build();
    }

    @Test
    @Override
    public void testDeleteWithVarcharPredicate()
    {
        // there is a brief delay before newly written data becomes visible in the BigQuery connector
        // https://github.com/trinodb/trino/issues/20894
        Failsafe.with(RetryPolicy.builder().withMaxAttempts(3).build())
                .run(super::testDeleteWithVarcharPredicate);
    }

    @Test
    @Override
    public void testDelete()
    {
        // there is a brief delay before newly written data becomes visible in the BigQuery connector
        // https://github.com/trinodb/trino/issues/20894
        Failsafe.with(RetryPolicy.builder().withMaxAttempts(3).build())
                .run(super::testDelete);
    }

    @Test
    @Override
    public void testRowLevelDelete()
    {
        // there is a brief delay before newly written data becomes visible in the BigQuery connector
        // https://github.com/trinodb/trino/issues/20894
        Failsafe.with(RetryPolicy.builder().withMaxAttempts(3).build())
                .run(super::testRowLevelDelete);
    }

    @Test
    public void testPredicatePushdown()
    {
        testPredicatePushdown("true", "true", true);
        testPredicatePushdown("CAST(1 AS INT64)", "1", true);
        testPredicatePushdown("CAST(0.1 AS FLOAT64)", "0.1", true);
        testPredicatePushdown("NUMERIC '123'", "123", true);
        testPredicatePushdown("'string'", "'string'", true);
        testPredicatePushdown("b''", "x''", true);
        testPredicatePushdown("DATE '2017-01-01'", "DATE '2017-01-01'", true);
        testPredicatePushdown("TIME '12:34:56'", "TIME '12:34:56'", true);
        testPredicatePushdown("TIMESTAMP '2018-04-01 02:13:55.123456 UTC'", "TIMESTAMP '2018-04-01 02:13:55.123456 UTC'", true);
        testPredicatePushdown("DATETIME '2018-04-01 02:13:55.123'", "TIMESTAMP '2018-04-01 02:13:55.123'", true);

        testPredicatePushdown("ST_GeogPoint(0, 0)", "'POINT(0 0)'", false);
        testPredicatePushdown("JSON '{\"age\": 30}'", "JSON '{\"age\": 30}'", false);
        testPredicatePushdown("[true]", "ARRAY[true]", false);
        testPredicatePushdown("STRUCT('nested' AS x)", "ROW('nested')", false);
    }

    private void testPredicatePushdown(@Language("SQL") String inputLiteral, @Language("SQL") String predicateLiteral, boolean isPushdownSupported)
    {
        try (TestTable table = new TestTable(bigQuerySqlExecutor, "test.test_predicate_pushdown", "AS SELECT %s col".formatted(inputLiteral))) {
            String query = "SELECT * FROM " + table.getName() + " WHERE col = " + predicateLiteral;
            if (isPushdownSupported) {
                assertThat(query(query)).isFullyPushedDown();
            }
            else {
                assertThat(query(query)).isNotFullyPushedDown(FilterNode.class);
            }
        }
    }

    @Test
    public void testCreateTableUnsupportedType()
    {
        testCreateTableUnsupportedType("json");
        testCreateTableUnsupportedType("uuid");
        testCreateTableUnsupportedType("ipaddress");
    }

    private void testCreateTableUnsupportedType(String createType)
    {
        String tableName = format("test_create_table_unsupported_type_%s_%s", createType.replaceAll("[^a-zA-Z0-9]", ""), randomNameSuffix());
        assertQueryFails(format("CREATE TABLE %s (col1 %s)", tableName, createType), "Unsupported column type: " + createType);
        assertUpdate("DROP TABLE IF EXISTS " + tableName);
    }

    @Test
    public void testCreateTableWithRowTypeWithoutField()
    {
        String tableName = "test_row_type_table_" + randomNameSuffix();
        assertQueryFails(
                "CREATE TABLE " + tableName + "(col1 row(int))",
                "\\QROW type does not have field names declared: row(integer)\\E");
    }

    @Test
    public void testCreateTableAlreadyExists()
    {
        try (TestTable table = newTrinoTable("test_create_table_already_exists", "(col1 int)")) {
            assertQueryFails(
                    "CREATE TABLE " + table.getName() + "(col1 int)",
                    "\\Qline 1:1: Table 'bigquery.tpch." + table.getName() + "' already exists\\E");
        }
    }

    @Test
    @Override
    public void testDeleteWithComplexPredicate()
    {
        assertThatThrownBy(super::testDeleteWithComplexPredicate)
                .hasStackTraceContaining("TrinoException: " + MODIFYING_ROWS_MESSAGE);
    }

    @Test
    @Override
    public void testDeleteWithLike()
    {
        assertThatThrownBy(super::testDeleteWithLike)
                .hasStackTraceContaining("TrinoException: " + MODIFYING_ROWS_MESSAGE);
    }

    @Test
    @Override
    public void testDeleteWithSemiJoin()
    {
        assertThatThrownBy(super::testDeleteWithSemiJoin)
                .hasStackTraceContaining("TrinoException: " + MODIFYING_ROWS_MESSAGE);
    }

    @Test
    @Override
    public void testDeleteWithSubquery()
    {
        assertThatThrownBy(super::testDeleteWithSubquery)
                .hasStackTraceContaining("TrinoException: " + MODIFYING_ROWS_MESSAGE);
    }

    @Test
    @Override
    public void testExplainAnalyzeWithDeleteWithSubquery()
    {
        assertThatThrownBy(super::testExplainAnalyzeWithDeleteWithSubquery)
                .hasStackTraceContaining("TrinoException: " + MODIFYING_ROWS_MESSAGE);
    }

    @Test
    @Override
    public void testCharPushdownCorrectness()
    {
        assertThatThrownBy(super::testCharPushdownCorrectness)
                .hasMessage("Unsupported column type: char(10)");
    }

    @Test
    @Override
    public void testDeleteWithCharPushdownCorrectness()
    {
        assertThatThrownBy(super::testDeleteWithCharPushdownCorrectness)
                .hasMessage("Unsupported column type: char(10)");
    }

    @Test
    @Override
    public void testCharToVarcharCastCoercionAcrossPushdown()
    {
        assertThatThrownBy(super::testCharToVarcharCastCoercionAcrossPushdown)
                .hasMessage("Unsupported column type: char(5)")
                .hasStackTraceContaining("SQL: CREATE TABLE test_char_to_varchar_cast");
    }

    @Test
    public void testEmptyProjectionTable()
    {
        testEmptyProjection(
                tableName -> onBigQuery("CREATE TABLE " + tableName + " AS SELECT * FROM tpch.region"),
                tableName -> onBigQuery("DROP TABLE " + tableName));
    }

    @Test
    public void testEmptyProjectionView()
    {
        testEmptyProjection(
                viewName -> onBigQuery("CREATE VIEW " + viewName + " AS SELECT * FROM tpch.region"),
                viewName -> onBigQuery("DROP VIEW " + viewName));
    }

    @Test
    public void testEmptyProjectionMaterializedView()
    {
        testEmptyProjection(
                materializedViewName -> onBigQuery("CREATE MATERIALIZED VIEW " + materializedViewName + " AS SELECT * FROM tpch.region"),
                materializedViewName -> onBigQuery("DROP MATERIALIZED VIEW " + materializedViewName));
    }

    @Test
    public void testEmptyProjectionExternalTable()
    {
        testEmptyProjection(
                externalTableName -> onBigQuery("CREATE EXTERNAL TABLE " + externalTableName + " OPTIONS (format = 'CSV', uris = ['gs://" + gcpStorageBucket + "/tpch/tiny/region.csv'])"),
                externalTableName -> onBigQuery("DROP EXTERNAL TABLE " + externalTableName));
    }

    @Test
    public void testEmptyProjectionSnapshotTable()
    {
        // BigQuery has limits on how many snapshots/clones a single table can have and seems to miscount leading to failure when creating too many snapshots from single table
        // For snapshot table test we use a different source table everytime
        String regionCopy = TEST_SCHEMA + ".region_" + randomNameSuffix();
        onBigQuery("CREATE TABLE " + regionCopy + " AS SELECT * FROM tpch.region");
        try {
            testEmptyProjection(
                    snapshotTableName -> onBigQuery("CREATE SNAPSHOT TABLE " + snapshotTableName + " CLONE " + regionCopy),
                    snapshotTableName -> onBigQuery("DROP SNAPSHOT TABLE " + snapshotTableName));
        }
        finally {
            onBigQuery("DROP TABLE " + regionCopy);
        }
    }

    private void testEmptyProjection(Consumer<String> createTable, Consumer<String> dropTable)
    {
        // Regression test for https://github.com/trinodb/trino/issues/14981, https://github.com/trinodb/trino/issues/5635 and https://github.com/trinodb/trino/issues/6696
        String name = TEST_SCHEMA + ".test_empty_projection_" + randomNameSuffix();
        createTable.accept(name);
        try {
            assertQuery("SELECT count(*) FROM " + name, "VALUES 5");
            assertQuery("SELECT count(*) FROM " + name, "VALUES 5"); // repeated query to cover https://github.com/trinodb/trino/issues/6696
            assertQuery("SELECT count(*) FROM " + name + " WHERE regionkey = 1", "VALUES 1");
            assertQuery("SELECT count(name) FROM " + name + " WHERE regionkey = 1", "VALUES 1");
        }
        finally {
            dropTable.accept(name);
        }
    }

    @Override
    protected Optional<DataMappingTestSetup> filterDataMappingSmokeTestData(DataMappingTestSetup dataMappingTestSetup)
    {
        return switch (dataMappingTestSetup.getTrinoTypeName()) {
            case "real",
                 "char(3)",
                 "time",
                 "time(3)",
                 "time(6)",
                 "timestamp",
                 "timestamp(3)",
                 "timestamp(3) with time zone" -> Optional.of(dataMappingTestSetup.asUnsupported());
            default -> Optional.of(dataMappingTestSetup);
        };
    }

    @Override
    protected Optional<DataMappingTestSetup> filterCaseSensitiveDataMappingTestData(DataMappingTestSetup dataMappingTestSetup)
    {
        String typeName = dataMappingTestSetup.getTrinoTypeName();
        if (typeName.equals("char(1)")) {
            return Optional.of(dataMappingTestSetup.asUnsupported());
        }
        return Optional.of(dataMappingTestSetup);
    }

    @Test
    @Disabled // Type mapping is tested by BaseBigQueryTypeMapping. Disable this test to avoid the API rate limit.
    @Override
    public void testDataMappingSmokeTest() {}

    @Override
    protected boolean isColumnNameRejected(Exception exception, String columnName, boolean delimited)
    {
        return nullToEmpty(exception.getMessage()).matches(".*Invalid field name \"%s\". Fields must contain the allowed characters, and be at most 300 characters long..*".formatted(columnName.replace("\\", "\\\\")));
    }

    @Override
    protected boolean isRowFieldNameRejected(Exception exception, String fieldName)
    {
        return nullToEmpty(exception.getMessage()).matches(".*Invalid field name \"%s\". Fields must contain .*".formatted(fieldName.replace("\\", "\\\\")));
    }

    @Test // TODO: Move this test to BaseConnectorTest
    public void testStreamCommentTableSpecialCharacter()
    {
        String schemaName = "test_comment" + randomNameSuffix();
        try {
            assertUpdate("CREATE SCHEMA " + schemaName);
            assertUpdate("CREATE TABLE " + schemaName + ".test_comment_semicolon (a integer) COMMENT " + varcharLiteral("a;semicolon"));
            assertUpdate("CREATE TABLE " + schemaName + ".test_comment_at (a integer) COMMENT " + varcharLiteral("an@at"));
            assertUpdate("CREATE TABLE " + schemaName + ".test_comment_quote (a integer) COMMENT " + varcharLiteral("a\"quote"));
            assertUpdate("CREATE TABLE " + schemaName + ".test_comment_apostrophe (a integer) COMMENT " + varcharLiteral("an'apostrophe"));
            assertUpdate("CREATE TABLE " + schemaName + ".test_comment_backtick (a integer) COMMENT " + varcharLiteral("a`backtick`"));
            assertUpdate("CREATE TABLE " + schemaName + ".test_comment_slash (a integer) COMMENT " + varcharLiteral("a/slash"));
            assertUpdate("CREATE TABLE " + schemaName + ".test_comment_backslash (a integer) COMMENT " + varcharLiteral("a\\backslash"));
            assertUpdate("CREATE TABLE " + schemaName + ".test_comment_question (a integer) COMMENT " + varcharLiteral("a?question"));
            assertUpdate("CREATE TABLE " + schemaName + ".test_comment_bracket (a integer) COMMENT " + varcharLiteral("[square bracket]"));

            assertQuery(
                    "SELECT table_name, comment FROM system.metadata.table_comments WHERE catalog_name = 'bigquery' AND schema_name = '" + schemaName + "'",
                    "VALUES " +
                            "('test_comment_semicolon', " + varcharLiteral("a;semicolon") + ")," +
                            "('test_comment_at', " + varcharLiteral("an@at") + ")," +
                            "('test_comment_quote', " + varcharLiteral("a\"quote") + ")," +
                            "('test_comment_apostrophe', " + varcharLiteral("an'apostrophe") + ")," +
                            "('test_comment_backtick', " + varcharLiteral("a`backtick`") + ")," +
                            "('test_comment_slash', " + varcharLiteral("a/slash") + ")," +
                            "('test_comment_backslash', " + varcharLiteral("a\\backslash") + ")," +
                            "('test_comment_question', " + varcharLiteral("a?question") + ")," +
                            "('test_comment_bracket', " + varcharLiteral("[square bracket]") + ")");
        }
        finally {
            assertUpdate("DROP SCHEMA IF EXISTS " + schemaName + " CASCADE");
        }
    }

    @Test
    @Override // Override because the base test exceeds rate limits per a table
    public void testCommentColumn()
    {
        try (TestTable table = newTrinoTable("test_comment_column_", "(a integer)")) {
            // comment set
            assertUpdate("COMMENT ON COLUMN " + table.getName() + ".a IS 'new comment'");
            assertThat((String) computeScalar("SHOW CREATE TABLE " + table.getName())).contains("COMMENT 'new comment'");
            assertThat(getColumnComment(table.getName(), "a")).isEqualTo("new comment");

            // comment set to empty or deleted
            assertUpdate("COMMENT ON COLUMN " + table.getName() + ".a IS NULL");
            assertThat(getColumnComment(table.getName(), "a")).isEqualTo(null);
        }

        try (TestTable table = newTrinoTable("test_comment_column_", "(a integer COMMENT 'test comment')")) {
            assertThat(getColumnComment(table.getName(), "a")).isEqualTo("test comment");
            // comment set new value
            assertUpdate("COMMENT ON COLUMN " + table.getName() + ".a IS 'updated comment'");
            assertThat(getColumnComment(table.getName(), "a")).isEqualTo("updated comment");

            // comment set empty
            assertUpdate("COMMENT ON COLUMN " + table.getName() + ".a IS ''");
            assertThat(getColumnComment(table.getName(), "a")).isEqualTo("");
        }
    }

    @Test
    public void testPartitionDateColumn()
    {
        try (TestTable table = new TestTable(bigQuerySqlExecutor, "test.partition_date_column", "(value INT64) PARTITION BY _PARTITIONDATE")) {
            // BigQuery doesn't allow omitting column list for ingestion-time partitioned table
            // Using _PARTITIONTIME special column because _PARTITIONDATE is unsupported in INSERT statement
            onBigQuery(format("INSERT INTO %s (_PARTITIONTIME, value) VALUES ('1960-01-01', 1)", table.getName()));
            onBigQuery(format("INSERT INTO %s (_PARTITIONTIME, value) VALUES ('2159-12-31', 2)", table.getName()));

            assertThat(query("SELECT value, \"$partition_date\" FROM " + table.getName()))
                    .matches("VALUES (BIGINT '1', DATE '1960-01-01'), (BIGINT '2', DATE '2159-12-31')");

            assertQuery(format("SELECT value FROM %s WHERE \"$partition_date\" = DATE '1960-01-01'", table.getName()), "VALUES 1");
            assertQuery(format("SELECT value FROM %s WHERE \"$partition_date\" = DATE '2159-12-31'", table.getName()), "VALUES 2");

            // Verify DESCRIBE result doesn't have hidden columns
            assertThat(query("DESCRIBE " + table.getName())).result().projected("Column").skippingTypesCheck().matches("VALUES 'value'");
        }
    }

    @Test
    public void testPartitionTimeColumn()
    {
        try (TestTable table = new TestTable(bigQuerySqlExecutor, "test.partition_time_column", "(value INT64) PARTITION BY DATE_TRUNC(_PARTITIONTIME, HOUR)")) {
            // BigQuery doesn't allow omitting column list for ingestion-time partitioned table
            onBigQuery(format("INSERT INTO %s (_PARTITIONTIME, value) VALUES ('1960-01-01 00:00:00', 1)", table.getName()));
            onBigQuery(format("INSERT INTO %s (_PARTITIONTIME, value) VALUES ('2159-12-31 23:00:00', 2)", table.getName())); // Hour and minute must be zero

            assertThat(query("SELECT value, \"$partition_time\" FROM " + table.getName()))
                    .matches("VALUES (BIGINT '1', CAST('1960-01-01 00:00:00 UTC' AS TIMESTAMP(6) WITH TIME ZONE)), (BIGINT '2', CAST('2159-12-31 23:00:00 UTC' AS TIMESTAMP(6) WITH TIME ZONE))");

            assertQuery(format("SELECT value FROM %s WHERE \"$partition_time\" = CAST('1960-01-01 00:00:00 UTC' AS TIMESTAMP(6) WITH TIME ZONE)", table.getName()), "VALUES 1");
            assertQuery(format("SELECT value FROM %s WHERE \"$partition_time\" = CAST('2159-12-31 23:00:00 UTC' AS TIMESTAMP(6) WITH TIME ZONE)", table.getName()), "VALUES 2");

            // Verify DESCRIBE result doesn't have hidden columns
            assertThat(query("DESCRIBE " + table.getName())).result().projected("Column").skippingTypesCheck().matches("VALUES 'value'");
        }
    }

    @Test
    public void testIngestionTimePartitionedTableInvalidValue()
    {
        try (TestTable table = new TestTable(bigQuerySqlExecutor, "test.invalid_ingestion_time", "(value INT64) PARTITION BY _PARTITIONDATE")) {
            assertThatThrownBy(() -> onBigQuery(format("INSERT INTO %s (_PARTITIONTIME, value) VALUES ('0001-01-01', 1)", table.getName())))
                    .hasMessageMatching("Cannot set pseudo column for automatic partitioned table.* Supported values are in the range \\[1960-01-01, 2159-12-31]");

            assertThatThrownBy(() -> onBigQuery(format("INSERT INTO %s (_PARTITIONTIME, value) VALUES ('1959-12-31', 1)", table.getName())))
                    .hasMessageMatching("Cannot set pseudo column for automatic partitioned table.* Supported values are in the range \\[1960-01-01, 2159-12-31]");

            assertThatThrownBy(() -> onBigQuery(format("INSERT INTO %s (_PARTITIONTIME, value) VALUES ('2160-01-01', 1)", table.getName())))
                    .hasMessageMatching("Cannot set pseudo column for automatic partitioned table.* Supported values are in the range \\[1960-01-01, 2159-12-31]");

            assertThatThrownBy(() -> onBigQuery(format("INSERT INTO %s (_PARTITIONTIME, value) VALUES ('9999-12-31', 1)", table.getName())))
                    .hasMessageMatching("Cannot set pseudo column for automatic partitioned table.* Supported values are in the range \\[1960-01-01, 2159-12-31]");

            assertThatThrownBy(() -> onBigQuery(format("INSERT INTO %s (_PARTITIONTIME, value) VALUES (NULL, 1)", table.getName())))
                    .hasMessageContaining("Cannot set timestamp pseudo column for automatic partitioned table to NULL");
        }
    }

    @Test
    public void testPseudoColumnNotExist()
    {
        // Normal table without partitions
        try (TestTable table = new TestTable(bigQuerySqlExecutor, "test.non_partitioned_table", "(value INT64, ts TIMESTAMP)")) {
            assertQueryFails("SELECT \"$partition_date\" FROM " + table.getName(), ".* Column '\\$partition_date' cannot be resolved");
            assertQueryFails("SELECT \"$partition_time\" FROM " + table.getName(), ".* Column '\\$partition_time' cannot be resolved");
        }

        // Time-unit partitioned table
        try (TestTable table = new TestTable(bigQuerySqlExecutor, "test.time_unit_partition", "(value INT64, dt DATE) PARTITION BY dt")) {
            assertQueryFails("SELECT \"$partition_date\" FROM " + table.getName(), ".* Column '\\$partition_date' cannot be resolved");
            assertQueryFails("SELECT \"$partition_time\" FROM " + table.getName(), ".* Column '\\$partition_time' cannot be resolved");
        }

        // Integer-range partitioned table
        try (TestTable table = new TestTable(bigQuerySqlExecutor, "test.integer_range_partition", "(value INT64, dt DATE) PARTITION BY RANGE_BUCKET(value, GENERATE_ARRAY(0, 100, 10))")) {
            assertQueryFails("SELECT \"$partition_date\" FROM " + table.getName(), ".* Column '\\$partition_date' cannot be resolved");
            assertQueryFails("SELECT \"$partition_time\" FROM " + table.getName(), ".* Column '\\$partition_time' cannot be resolved");
        }
    }

    @Test
    public void testSelectFromHourlyPartitionedTable()
    {
        try (TestTable table = new TestTable(
                bigQuerySqlExecutor,
                "test.hourly_partitioned",
                "(value INT64, ts TIMESTAMP) PARTITION BY TIMESTAMP_TRUNC(ts, HOUR)",
                List.of("1000, '2018-01-01 10:00:00'"))) {
            assertQuery("SELECT COUNT(1) FROM " + table.getName(), "VALUES 1");
        }
    }

    @Test
    public void testSelectFromYearlyPartitionedTable()
    {
        try (TestTable table = new TestTable(
                bigQuerySqlExecutor,
                "test.yearly_partitioned",
                "(value INT64, ts TIMESTAMP) PARTITION BY TIMESTAMP_TRUNC(ts, YEAR)",
                List.of("1000, '2018-01-01 10:00:00'"))) {
            assertQuery("SELECT COUNT(1) FROM " + table.getName(), "VALUES 1");
        }
    }

    @Test // regression test for https://github.com/trinodb/trino/issues/7784"
    public void testSelectWithSingleQuoteInWhereClause()
    {
        try (TestTable table = new TestTable(
                bigQuerySqlExecutor,
                "test.select_with_single_quote",
                "(col INT64, val STRING)",
                List.of("1, 'escape\\'single quote'"))) {
            assertQuery("SELECT val FROM " + table.getName() + " WHERE val = 'escape''single quote'", "VALUES 'escape''single quote'");
        }
    }

    @Test // "regression test for https://github.com/trinodb/trino/issues/5618"
    public void testPredicatePushdownPrunnedColumns()
    {
        try (TestTable table = new TestTable(
                bigQuerySqlExecutor,
                "test.predicate_pushdown_prunned_columns",
                "(a INT64, b INT64, c INT64)",
                List.of("1, 2, 3"))) {
            assertQuery(
                    "SELECT 1 FROM " + table.getName() + " WHERE " +
                            "    ((NULL IS NULL) OR a = 100) AND " +
                            "    b = 2",
                    "VALUES (1)");
        }
    }

    /**
     * https://github.com/trinodb/trino/issues/8183
     */
    @Test
    public void testColumnPositionMismatch()
    {
        try (TestTable table = newTrinoTable("test.test_column_position_mismatch", "(c_varchar VARCHAR, c_int INT, c_date DATE)")) {
            onBigQuery("INSERT INTO " + table.getName() + " VALUES ('a', 1, '2021-01-01')");
            // Adding a CAST makes BigQuery return columns in a different order
            assertQuery("SELECT c_varchar, CAST(c_int AS SMALLINT), c_date FROM " + table.getName(), "VALUES ('a', 1, '2021-01-01')");
        }
    }

    @Test
    public void testSelectTableWithRowAccessPolicyFilterAll()
    {
        String policyName = "test_policy" + randomNameSuffix();
        try (TestTable table = new TestTable(this::onBigQuery, "test.test_row_access_policy", "AS SELECT 1 col")) {
            assertQuery("SELECT * FROM " + table.getName(), "VALUES 1");

            // Use assertEventually because there's delay until new row access policies become effective
            onBigQuery("CREATE ROW ACCESS POLICY " + policyName + " ON " + table.getName() + " FILTER USING (true)");
            assertEventually(new Duration(1, MINUTES), () -> assertQueryReturnsEmptyResult("SELECT * FROM " + table.getName()));

            onBigQuery("DROP ALL ROW ACCESS POLICIES ON " + table.getName());
            assertEventually(new Duration(1, MINUTES), () -> assertQuery("SELECT * FROM " + table.getName(), "VALUES 1"));
        }
    }

    @Test
    public void testSelectTableWithRowAccessPolicyFilterPartialRow()
    {
        String policyName = "test_policy" + randomNameSuffix();
        try (TestTable table = new TestTable(this::onBigQuery, "test.test_row_access_policy", "AS (SELECT 1 col UNION ALL SELECT 2 col)")) {
            assertQuery("SELECT * FROM " + table.getName(), "VALUES (1), (2)");

            // Use assertEventually because there's delay until new row access policies become effective
            onBigQuery("CREATE ROW ACCESS POLICY " + policyName + " ON " + table.getName() + " GRANT TO (\"allAuthenticatedUsers\") FILTER USING (col = 1)");
            assertEventually(new Duration(1, MINUTES), () -> assertQuery("SELECT * FROM " + table.getName(), "VALUES 1"));

            onBigQuery("DROP ALL ROW ACCESS POLICIES ON " + table.getName());
            assertEventually(new Duration(1, MINUTES), () -> assertQuery("SELECT * FROM " + table.getName(), "VALUES (1), (2)"));
        }
    }

    @Test
    public void testViewDefinitionSystemTable()
    {
        String schemaName = "test";
        String tableName = "views_system_table_base_" + randomNameSuffix();
        String viewName = "views_system_table_view_" + randomNameSuffix();

        onBigQuery(format("CREATE TABLE %s.%s (a INT64, b INT64, c INT64)", schemaName, tableName));
        onBigQuery(format("CREATE VIEW %s.%s AS SELECT * FROM %s.%s", schemaName, viewName, schemaName, tableName));

        assertThat(computeScalar(format("SELECT * FROM %s.\"%s$view_definition\"", schemaName, viewName))).isEqualTo(format("SELECT * FROM %s.%s", schemaName, tableName));

        assertQueryFails(
                format("SELECT * FROM %s.\"%s$view_definition\"", schemaName, tableName),
                format("Table '%s.%s\\$view_definition' not found", schemaName, tableName));

        onBigQuery(format("DROP TABLE %s.%s", schemaName, tableName));
        onBigQuery(format("DROP VIEW %s.%s", schemaName, viewName));
    }

    @Test // regression test for https://github.com/trinodb/trino/issues/20627
    public void testPredicatePushdownOnView()
    {
        String tableName = "test_predeicate_pushdown_table_" + randomNameSuffix();
        String viewName = "test_predeicate_pushdown_view_" + randomNameSuffix();

        onBigQuery("CREATE TABLE test." + tableName + " AS SELECT 1 a, 10 b");
        onBigQuery("CREATE VIEW test." + viewName + " AS SELECT * FROM test." + tableName);
        try {
            assertQuery("SELECT * FROM test." + viewName + " WHERE a = 1", "VALUES (1, 10)");
            assertQuery("SELECT a FROM test." + viewName + " WHERE a = 1", "VALUES 1");
            assertQuery("SELECT a FROM test." + viewName + " WHERE b = 10", "VALUES 1");
            assertQuery("SELECT b FROM test." + viewName + " WHERE a = 1", "VALUES 10");
        }
        finally {
            onBigQuery("DROP TABLE test." + tableName);
            onBigQuery("DROP VIEW test." + viewName);
        }
    }

    @Test
    @Override
    public void testShowCreateTable()
    {
        assertThat((String) computeActual("SHOW CREATE TABLE orders").getOnlyValue())
                .isEqualTo(
                        """
                        CREATE TABLE bigquery.tpch.orders (
                           orderkey bigint NOT NULL,
                           custkey bigint NOT NULL,
                           orderstatus varchar NOT NULL,
                           totalprice double NOT NULL,
                           orderdate date NOT NULL,
                           orderpriority varchar NOT NULL,
                           clerk varchar NOT NULL,
                           shippriority bigint NOT NULL,
                           comment varchar NOT NULL
                        )""");
    }

    @Test
    public void testSkipUnsupportedType()
    {
        try (TestTable table = new TestTable(
                bigQuerySqlExecutor,
                "test.test_skip_unsupported_type",
                "(a INT64, unsupported BIGNUMERIC, b INT64)",
                List.of("1, 999, 2"))) {
            assertQuery("SELECT * FROM " + table.getName(), "VALUES (1, 2)");
            assertThat((String) computeActual("SHOW CREATE TABLE " + table.getName()).getOnlyValue())
                    .isEqualTo("CREATE TABLE bigquery." + table.getName() + " (\n" +
                            "   a bigint,\n" +
                            "   b bigint\n" +
                            ")");
        }
    }

    @Test
    public void testSkipUnsupportedTimestampType()
    {
        Session skipViewMaterialization = Session.builder(getSession())
                .setCatalogSessionProperty("bigquery", "skip_view_materialization", "true")
                .build();

        try (TestView view = new TestView(
                bigQuerySqlExecutor,
                "test.test_skip_unsupported_type",
                "SELECT 1 a, TIMESTAMP '1970-01-01 00:00:00 UTC' unsupported, 2 b")) {
            assertQuery(skipViewMaterialization, "SELECT * FROM " + view.getName(), "VALUES (1, 2)");
            assertThat((String) computeActual(skipViewMaterialization, "SHOW CREATE TABLE " + view.getName()).getOnlyValue())
                    .isEqualTo("CREATE TABLE bigquery." + view.getName() + " (\n" +
                            "   a bigint,\n" +
                            "   b bigint\n" +
                            ")");
        }
    }

    @Test
    @Override
    public void testDateYearOfEraPredicate()
    {
        // Override because the connector throws an exception instead of an empty result when the value is out of supported range
        assertQuery("SELECT orderdate FROM orders WHERE orderdate = DATE '1997-09-14'", "VALUES DATE '1997-09-14'");
        assertThat(query("SELECT * FROM orders WHERE orderdate = DATE '-1996-09-14'"))
                .failure().hasMessageMatching(".*Could not cast literal \"-1996-09-14\" to type DATE.*");
    }

    @Test
    public void testBigQueryMaterializedView()
    {
        Session skipViewMaterialization = Session.builder(getSession())
                .setCatalogSessionProperty("bigquery", "skip_view_materialization", "true")
                .build();

        String materializedView = "test_materialized_view" + randomNameSuffix();
        try {
            onBigQuery("CREATE MATERIALIZED VIEW test." + materializedView + " AS SELECT count(1) AS cnt FROM tpch.region");
            assertQuery("SELECT table_type FROM information_schema.tables WHERE table_schema = 'test' AND table_name = '" + materializedView + "'", "VALUES 'BASE TABLE'");

            assertQuery("DESCRIBE test." + materializedView, "VALUES ('cnt', 'bigint', '', '')");
            assertQuery("SELECT * FROM test." + materializedView, "VALUES 5");

            executeExclusively(() -> {
                assertStorageApiInvocations(getQueryRunner(), getSession(), "SELECT * FROM test." + materializedView, ImmutableMultiset.<String>builder()
                        .add("BigQueryRead/CreateReadSession")
                        .add("BigQueryRead/ReadRows")
                        .build());
                assertStorageApiInvocations(getQueryRunner(), skipViewMaterialization, "SELECT * FROM test." + materializedView, ImmutableMultiset.of());
            });

            assertUpdate("DROP TABLE test." + materializedView);
            assertQueryReturnsEmptyResult("SELECT * FROM information_schema.tables WHERE table_schema = 'test' AND table_name = '" + materializedView + "'");
        }
        finally {
            onBigQuery("DROP MATERIALIZED VIEW IF EXISTS test." + materializedView);
        }
    }

    private static void assertStorageApiInvocations(
            QueryRunner queryRunner,
            Session session,
            @Language("SQL") String query,
            Multiset<String> expectedInvocations)
    {
        String storageApiPrefix = "google.cloud.bigquery.storage.v1.";
        queryRunner.execute(session, query);

        Multiset<String> invocations = queryRunner.getSpans().stream()
                .map(SpanData::getName)
                .filter(name -> name.startsWith(storageApiPrefix))
                .map(name -> name.substring(storageApiPrefix.length()))
                .collect(toImmutableMultiset());

        assertMultisetsEqual(invocations, expectedInvocations);
    }

    @Test
    public void testBigQuerySnapshotTable()
    {
        // BigQuery has limits on how many snapshots/clones a single table can have and seems to miscount leading to failure when creating too many snapshots from single table
        // For snapshot table test we use a different source table everytime
        String regionCopy = "region_" + randomNameSuffix();
        String snapshotTable = "test_snapshot" + randomNameSuffix();
        try {
            onBigQuery("CREATE TABLE test." + regionCopy + " AS SELECT * FROM tpch.region");
            onBigQuery("CREATE SNAPSHOT TABLE test." + snapshotTable + " CLONE test." + regionCopy);
            assertQuery("SELECT table_type FROM information_schema.tables WHERE table_schema = 'test' AND table_name = '" + snapshotTable + "'", "VALUES 'BASE TABLE'");

            assertThat(query("DESCRIBE test." + snapshotTable)).matches("DESCRIBE tpch.region");
            assertThat(query("SELECT * FROM test." + snapshotTable)).matches("SELECT * FROM tpch.region");

            assertUpdate("DROP TABLE test." + snapshotTable);
            assertQueryReturnsEmptyResult("SELECT * FROM information_schema.tables WHERE table_schema = 'test' AND table_name = '" + snapshotTable + "'");
        }
        finally {
            onBigQuery("DROP SNAPSHOT TABLE IF EXISTS test." + snapshotTable);
            onBigQuery("DROP TABLE test." + regionCopy);
        }
    }

    @Test
    public void testBigQueryExternalTable()
    {
        String externalTable = "test_external" + randomNameSuffix();
        try {
            onBigQuery("CREATE EXTERNAL TABLE test." + externalTable + " OPTIONS (format = 'CSV', uris = ['gs://" + gcpStorageBucket + "/tpch/tiny/region.csv'])");
            assertQuery("SELECT table_type FROM information_schema.tables WHERE table_schema = 'test' AND table_name = '" + externalTable + "'", "VALUES 'BASE TABLE'");

            assertThat(query("DESCRIBE test." + externalTable)).matches("DESCRIBE tpch.region");
            assertThat(query("SELECT * FROM test." + externalTable)).matches("SELECT * FROM tpch.region");

            assertUpdate("DROP TABLE test." + externalTable);
            assertQueryReturnsEmptyResult("SELECT * FROM information_schema.tables WHERE table_schema = 'test' AND table_name = '" + externalTable + "'");

            assertThat(getTableReferenceCountInJob(externalTable)).isEqualTo(1);
        }
        finally {
            onBigQuery("DROP EXTERNAL TABLE IF EXISTS test." + externalTable);
        }
    }

    @Test
    public void testBigLakeExternalTable()
    {
        String biglakeExternalTable = "test_biglake_external" + randomNameSuffix();
        try {
            onBigQuery("CREATE EXTERNAL TABLE test." + biglakeExternalTable +
                    " WITH CONNECTION `" + bigQueryConnectionId + "`" +
                    " OPTIONS (format = 'CSV', uris = ['gs://" + gcpStorageBucket + "/tpch/tiny/region.csv'])");

            assertThat(query("DESCRIBE test." + biglakeExternalTable)).matches("DESCRIBE tpch.region");
            assertThat(query("SELECT * FROM test." + biglakeExternalTable)).matches("SELECT * FROM tpch.region");

            assertUpdate("DROP TABLE test." + biglakeExternalTable);
            assertQueryReturnsEmptyResult("SELECT * FROM information_schema.tables WHERE table_schema = 'test' AND table_name = '" + biglakeExternalTable + "'");

            // BigLake tables should not run queries, since they are read directly using the storage read API.
            assertConsistently(
                    new Duration(3, SECONDS),
                    new Duration(500, MILLISECONDS),
                    () -> assertThat(getTableReferenceCountInJob(biglakeExternalTable)).isEqualTo(0));
        }
        finally {
            onBigQuery("DROP EXTERNAL TABLE IF EXISTS test." + biglakeExternalTable);
        }
    }

    @Test
    public void testExternalObjectTable()
    {
        String objectExternalTable = "test_object_external" + randomNameSuffix();

        try {
            onBigQuery("CREATE EXTERNAL TABLE test." + objectExternalTable +
                    " WITH CONNECTION `" + bigQueryConnectionId + "`" +
                    " OPTIONS (object_metadata = 'SIMPLE', uris = ['gs://" + gcpStorageBucket + "/tpch/tiny/region.csv'])");
            assertQuery("SELECT table_type FROM information_schema.tables WHERE table_schema = 'test' AND table_name = '" + objectExternalTable + "'", "VALUES 'BASE TABLE'");

            assertThat(query("SELECT uri FROM test." + objectExternalTable)).succeeds();

            assertUpdate("DROP TABLE test." + objectExternalTable);
            assertQueryReturnsEmptyResult("SELECT * FROM information_schema.tables WHERE table_schema = 'test' AND table_name LIKE '%" + objectExternalTable + "%'");

            assertThat(getTableReferenceCountInJob(objectExternalTable)).isEqualTo(1);
        }
        finally {
            onBigQuery("DROP EXTERNAL TABLE IF EXISTS test." + objectExternalTable);
        }
    }

    private long getTableReferenceCountInJob(String tableName)
    {
        return bigQuerySqlExecutor.executeQuery(
                        """
                        SELECT count(*) FROM region-us.INFORMATION_SCHEMA.JOBS WHERE EXISTS(
                            SELECT * FROM UNNEST(referenced_tables) AS referenced_table
                                WHERE referenced_table.table_id = '%s')
                        """.formatted(tableName)).streamValues()
                .map(List::getFirst)
                .map(FieldValue::getLongValue)
                .collect(onlyElement());
    }

    @Test
    public void testQueryLabeling()
    {
        Function<String, Session> sessionWithToken = token -> Session.builder(getSession())
                .setTraceToken(Optional.of(token))
                .setCatalogSessionProperty("bigquery", "skip_view_materialization", "true")
                .build();

        String materializedView = "test_query_label" + randomNameSuffix();
        try {
            onBigQuery("CREATE MATERIALIZED VIEW test." + materializedView + " AS SELECT count(1) AS cnt FROM tpch.region");

            @Language("SQL")
            String query = "SELECT * FROM test." + materializedView;

            MaterializedResultWithPlan result = getDistributedQueryRunner().executeWithPlan(sessionWithToken.apply("first_token"), query);
            assertLabelForTable(materializedView, result.queryId(), "first_token");

            MaterializedResultWithPlan result2 = getDistributedQueryRunner().executeWithPlan(sessionWithToken.apply("second_token"), query);
            assertLabelForTable(materializedView, result2.queryId(), "second_token");

            assertThatThrownBy(() -> getDistributedQueryRunner().executeWithPlan(sessionWithToken.apply("InvalidToken"), query))
                    .hasMessageContaining("BigQuery label value can contain only lowercase letters, numeric characters, underscores, and dashes");
        }
        finally {
            onBigQuery("DROP MATERIALIZED VIEW IF EXISTS test." + materializedView);
        }
    }

    private void assertLabelForTable(String expectedView, QueryId queryId, String traceToken)
    {
        String expectedLabel = "q_" + queryId.id() + "__t_" + traceToken;

        @Language("SQL")
        String checkForLabelQuery =
                """
                SELECT * FROM region-us.INFORMATION_SCHEMA.JOBS_BY_USER WHERE EXISTS(
                    SELECT * FROM UNNEST(labels) AS label WHERE label.key = 'trino_query' AND label.value = '%s'
                )\
                """.formatted(expectedLabel);

        assertEventually(new Duration(3, MINUTES), new Duration(2, SECONDS), () -> assertThat(bigQuerySqlExecutor.executeQuery(checkForLabelQuery).getValues())
                .extracting(values -> values.get("query").getStringValue())
                .singleElement()
                .matches(statement -> statement.contains(expectedView)));
    }

    @Test
    public void testQueryCache()
    {
        Session queryResultsCacheSession = Session.builder(getSession())
                .setCatalogSessionProperty("bigquery", "query_results_cache_enabled", "true")
                .setCatalogSessionProperty("bigquery", "skip_view_materialization", "true")
                .build();
        Session createNeverDisposition = Session.builder(getSession())
                .setCatalogSessionProperty("bigquery", "query_results_cache_enabled", "true")
                .setCatalogSessionProperty("bigquery", "skip_view_materialization", "true")
                .setCatalogSessionProperty("bigquery", "create_disposition_type", "create_never")
                .build();

        String materializedView = "test_materialized_view" + randomNameSuffix();
        try {
            onBigQuery("CREATE MATERIALIZED VIEW test." + materializedView + " AS SELECT count(1) AS cnt FROM tpch.region");

            // Verify query cache is empty
            assertThat(query(createNeverDisposition, "SELECT * FROM test." + materializedView))
                    .failure().hasMessageMatching("Failed to run the query: Not found: Table .*");
            // Populate cache and verify it
            assertQuery(queryResultsCacheSession, "SELECT * FROM test." + materializedView, "VALUES 5");
            assertQuery(createNeverDisposition, "SELECT * FROM test." + materializedView, "VALUES 5");

            assertUpdate("DROP TABLE test." + materializedView);
        }
        finally {
            onBigQuery("DROP MATERIALIZED VIEW IF EXISTS test." + materializedView);
        }
    }

    @Test
    public void testWildcardTable()
    {
        String suffix = randomNameSuffix();
        String firstTable = format("test_wildcard_%s_1", suffix);
        String secondTable = format("test_wildcard_%s_2", suffix);
        String wildcardTable = format("test_wildcard_%s_*", suffix);
        try {
            onBigQuery("CREATE TABLE test." + firstTable + " AS SELECT 1 AS value");
            onBigQuery("CREATE TABLE test." + secondTable + " AS SELECT 2 AS value");

            assertQuery("DESCRIBE test.\"" + wildcardTable + "\"", "VALUES ('value', 'bigint', '', '')");
            assertQuery("SELECT * FROM test.\"" + wildcardTable + "\"", "VALUES (1), (2)");

            // Unsupported operations
            assertQueryFails("DROP TABLE test.\"" + wildcardTable + "\"", "This connector does not support dropping wildcard tables");
            assertQueryFails("INSERT INTO test.\"" + wildcardTable + "\" VALUES (1)", "This connector does not support inserting into wildcard tables");
            assertQueryFails("ALTER TABLE test.\"" + wildcardTable + "\" ADD COLUMN new_column INT", "This connector does not support adding columns");
            assertQueryFails("ALTER TABLE test.\"" + wildcardTable + "\" RENAME TO test.new_wildcard_table", "This connector does not support renaming tables");
        }
        finally {
            onBigQuery("DROP TABLE IF EXISTS test." + firstTable);
            onBigQuery("DROP TABLE IF EXISTS test." + secondTable);
        }
    }

    @Test
    public void testWildcardTableWithDifferentColumnDefinition()
    {
        String suffix = randomNameSuffix();
        String firstTable = format("test_invalid_wildcard_%s_1", suffix);
        String secondTable = format("test_invalid_wildcard_%s_2", suffix);
        String wildcardTable = format("test_invalid_wildcard_%s_*", suffix);
        try {
            onBigQuery("CREATE TABLE test." + firstTable + " AS SELECT 1 AS value");
            onBigQuery("CREATE TABLE test." + secondTable + " AS SELECT 'string' AS value");

            assertQuery("DESCRIBE test.\"" + wildcardTable + "\"", "VALUES ('value', 'varchar', '', '')");

            assertThat(query("SELECT * FROM test.\"" + wildcardTable + "\""))
                    .failure().hasMessageContaining("Cannot read field of type INT64 as STRING");
        }
        finally {
            onBigQuery("DROP TABLE IF EXISTS test." + firstTable);
            onBigQuery("DROP TABLE IF EXISTS test." + secondTable);
        }
    }

    @Test
    public void testMissingWildcardTable()
    {
        assertThat(query("SELECT * FROM test.\"test_missing_wildcard_table_*\""))
                .failure().hasMessageMatching(".* Table .* does not exist");
    }

    @Override
    protected OptionalInt maxSchemaNameLength()
    {
        return OptionalInt.of(1024);
    }

    @Override
    @Test
    public void testCreateSchemaWithLongName()
    {
        abort("Dropping schema with long name causes BigQuery to return code 500");
    }

    @Override
    protected void verifySchemaNameLengthFailurePermissible(Throwable e)
    {
        assertThat(e).hasMessageContaining("Invalid dataset ID");
    }

    @Override
    protected OptionalInt maxTableNameLength()
    {
        return OptionalInt.of(1024);
    }

    @Override
    protected void verifyTableNameLengthFailurePermissible(Throwable e)
    {
        assertThat(e).hasMessageContaining("Invalid table ID");
    }

    // test polymorphic table function

    @Test
    public void testNativeQuerySimple()
    {
        assertQuery(
                "SELECT * FROM TABLE(bigquery.system.query(query => 'SELECT 1'))",
                "VALUES 1");
    }

    @Test
    public void testNativeQuerySimpleWithProjectedColumns()
    {
        assertQuery(
                "SELECT z, y, x FROM (SELECT y, z, x FROM TABLE(bigquery.system.query(query => 'SELECT 1 x, 2 y, 3 z')))",
                "VALUES (3, 2, 1)");

        assertQuery(
                "SELECT z FROM (SELECT x, y, z FROM TABLE(bigquery.system.query(query => 'SELECT 1 x, 2 y, 3 z')))",
                "VALUES 3");
    }

    @Test
    public void testNativeQuerySelectForCaseSensitiveColumnNames()
    {
        assertThat(computeActual("SELECT * FROM TABLE(bigquery.system.query(query => 'SELECT 1 AS lower, 2 AS UPPER, 3 AS miXED'))").getColumnNames())
                .containsExactly("lower", "UPPER", "miXED");

        assertThat(computeActual("SELECT * FROM TABLE(bigquery.system.query(query => 'SELECT 1 AS duplicated, 2 AS duplicated'))").getColumnNames())
                .containsExactly("duplicated", "duplicated_1");

        String tableName = "test.test_non_lowercase" + randomNameSuffix();
        onBigQuery("CREATE TABLE " + tableName + " AS SELECT 1 AS lower, 2 AS UPPER, 3 AS miXED");
        try {
            assertQuery(
                    "SELECT * FROM TABLE(bigquery.system.query(query => 'SELECT * FROM " + tableName + "'))",
                    "VALUES (1, 2, 3)");
            assertQuery(
                    "SELECT \"lower\", \"UPPER\", \"miXED\" FROM TABLE(bigquery.system.query(query => 'SELECT * FROM " + tableName + "'))",
                    "VALUES (1, 2, 3)");
            assertQuery(
                    "SELECT * FROM TABLE(bigquery.system.query(query => 'SELECT * FROM " + tableName + "')) WHERE \"UPPER\" = 2",
                    "VALUES (1, 2, 3)");
            assertQueryReturnsEmptyResult("SELECT * FROM TABLE(bigquery.system.query(query => 'SELECT * FROM " + tableName + "')) WHERE \"UPPER\" = 100");
            assertQueryReturnsEmptyResult("SELECT * FROM TABLE(bigquery.system.query(query => 'SELECT * FROM " + tableName + "')) WHERE upper = 100");
        }
        finally {
            onBigQuery("DROP TABLE " + tableName);
        }
    }

    @Test
    public void testNativeQuerySelectFromNation()
    {
        assertQuery(
                "SELECT * FROM TABLE(bigquery.system.query(query => 'SELECT name FROM tpch.nation WHERE nationkey = 0'))",
                "VALUES 'ALGERIA'");
        assertQuery(
                "SELECT name FROM TABLE(bigquery.system.query(query => 'SELECT * FROM tpch.nation')) WHERE nationkey = 0",
                "VALUES 'ALGERIA'");
    }

    @Test
    public void testNativeQueryColumnAlias()
    {
        assertThat(query("SELECT region_name FROM TABLE(system.query(query => 'SELECT name AS region_name FROM tpch.region WHERE regionkey = 0'))"))
                .matches("VALUES CAST('AFRICA' AS VARCHAR)");
    }

    @Test
    public void testNativeQueryWithCount()
    {
        assertThat(query("SELECT COUNT(*) FROM TABLE(bigquery.system.query(query => 'SELECT 1'))"))
                .matches("VALUES BIGINT '1'");

        assertThat(query("SELECT COUNT(*) FROM TABLE(bigquery.system.query(query => 'SELECT * FROM tpch.nation'))"))
                .matches("VALUES BIGINT '25'");
    }

    @Test
    public void testNativeQueryColumnAliasNotFound()
    {
        assertQueryFails(
                "SELECT name FROM TABLE(system.query(query => 'SELECT name AS region_name FROM tpch.region'))",
                ".* Column 'name' cannot be resolved");
        assertQueryFails(
                "SELECT column_not_found FROM TABLE(system.query(query => 'SELECT name AS region_name FROM tpch.region'))",
                ".* Column 'column_not_found' cannot be resolved");
    }

    @Test
    public void testNativeQuerySelectFromTestTable()
    {
        String tableName = "test.test_select" + randomNameSuffix();
        try {
            onBigQuery("CREATE TABLE " + tableName + "(col BIGINT)");
            onBigQuery("INSERT INTO " + tableName + " VALUES (1), (2)");
            assertQuery(
                    "SELECT * FROM TABLE(bigquery.system.query(query => 'SELECT * FROM " + tableName + "'))",
                    "VALUES 1, 2");
        }
        finally {
            onBigQuery("DROP TABLE IF EXISTS " + tableName);
        }
    }

    @Test // regression test for https://github.com/trinodb/trino/issues/27573
    public void testNativeQueryWhenResultReused()
    {
        assertThat(query("WITH t AS (SELECT * FROM TABLE(system.query('SELECT regionkey FROM tpch.region WHERE regionkey = 0'))) SELECT * FROM t, t"))
                .matches("VALUES (BIGINT '0', BIGINT '0')");
    }

    @Test
    public void testNativeQuerySelectUnsupportedType()
    {
        String tableName = "test_unsupported" + randomNameSuffix();
        try {
            onBigQuery("CREATE TABLE test." + tableName + "(one BIGINT, two BIGNUMERIC(40,2), three STRING)");
            // Check that column 'two' is not supported.
            assertQuery("SELECT column_name FROM information_schema.columns WHERE table_schema = 'test' AND table_name = '" + tableName + "'", "VALUES 'one', 'three'");
            assertThat(query("SELECT * FROM TABLE(bigquery.system.query(query => 'SELECT * FROM test." + tableName + "'))"))
                    .failure().hasMessageContaining("Unsupported type");
        }
        finally {
            onBigQuery("DROP TABLE IF EXISTS test." + tableName);
        }
    }

    @Test
    public void testNativeQueryCreateStatement()
    {
        String tableName = "test_create" + randomNameSuffix();
        assertThat(getQueryRunner().tableExists(getSession(), tableName)).isFalse();
        assertThat(query("SELECT * FROM TABLE(bigquery.system.query(query => 'CREATE TABLE test." + tableName + "(n INTEGER)'))"))
                .failure().hasMessage("Unsupported statement type: CREATE_TABLE");
        assertThat(getQueryRunner().tableExists(getSession(), tableName)).isFalse();
    }

    @Test
    public void testNativeQueryInsertStatementTableDoesNotExist()
    {
        String tableName = "test_insert" + randomNameSuffix();
        assertThat(getQueryRunner().tableExists(getSession(), tableName)).isFalse();
        assertThat(query("SELECT * FROM TABLE(bigquery.system.query(query => 'INSERT INTO test." + tableName + " VALUES (1)'))"))
                .failure()
                .hasMessageContaining("Failed to get destination table for query")
                .hasStackTraceContaining("%s was not found", tableName);
    }

    @Test
    public void testNativeQueryInsertStatementTableExists()
    {
        String tableName = "test_insert" + randomNameSuffix();
        try {
            onBigQuery("CREATE TABLE test." + tableName + "(col BIGINT)");
            assertThat(query("SELECT * FROM TABLE(bigquery.system.query(query => 'INSERT INTO test." + tableName + " VALUES (3)'))"))
                    .failure().hasMessage("Unsupported statement type: INSERT");
        }
        finally {
            onBigQuery("DROP TABLE IF EXISTS test." + tableName);
        }
    }

    @Test
    public void testNativeQueryIncorrectSyntax()
    {
        assertThat(query("SELECT * FROM TABLE(system.query(query => 'some wrong syntax'))"))
                .failure().hasMessageContaining("Failed to get destination table for query");
    }

    @Test
    public void testExecuteProcedure()
    {
        String tableName = "test_execute" + randomNameSuffix();
        String schemaTableName = getSession().getSchema().orElseThrow() + "." + tableName;

        assertUpdate("CREATE TABLE " + schemaTableName + "(a int)");
        try {
            assertThat(query("CALL system.execute('INSERT INTO " + schemaTableName + " VALUES (1)')"))
                    .matches("VALUES (VARCHAR 'row_count', BIGINT '1')");
            assertQuery("SELECT * FROM " + schemaTableName, "VALUES 1");

            assertThat(query("CALL system.execute('UPDATE " + schemaTableName + " SET a = 2 WHERE true')"))
                    .matches("VALUES (VARCHAR 'row_count', BIGINT '1')");
            assertQuery("SELECT * FROM " + schemaTableName, "VALUES 2");

            assertThat(query("CALL system.execute('DELETE FROM " + schemaTableName + " WHERE true')"))
                    .matches("VALUES (VARCHAR 'row_count', BIGINT '1')");
            assertQueryReturnsEmptyResult("SELECT * FROM " + schemaTableName);

            assertThat(query("CALL system.execute('DROP TABLE " + schemaTableName + "')"))
                    .matches("VALUES (VARCHAR 'row_count', BIGINT '0')");
            assertThat(getQueryRunner().tableExists(getSession(), tableName)).isFalse();
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS " + schemaTableName);
        }
    }

    @Test
    public void testExecuteProcedureWithNamedArgument()
    {
        String tableName = "test_execute" + randomNameSuffix();
        String schemaTableName = getSession().getSchema().orElseThrow() + "." + tableName;

        assertUpdate("CREATE TABLE " + schemaTableName + "(a int)");
        try {
            assertThat(getQueryRunner().tableExists(getSession(), tableName)).isTrue();
            assertUpdate("CALL system.execute(query => 'DROP TABLE " + schemaTableName + "')");
            assertThat(getQueryRunner().tableExists(getSession(), tableName)).isFalse();
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS " + schemaTableName);
        }
    }

    @Test
    public void testExecuteProcedureWithInvalidQuery()
    {
        // BigQuery.query method allows SELECT statements
        assertQuerySucceeds("CALL system.execute('SELECT 1')");

        assertQueryFails("CALL system.execute('invalid')", ".*Syntax error: Unexpected identifier.*");
    }

    @Test
    public void testLimitPushdownWithExternalTable()
    {
        String externalTableName = TEST_SCHEMA + ".region_external_table_" + randomNameSuffix();
        onBigQuery("CREATE EXTERNAL TABLE " + externalTableName + " OPTIONS (format = 'CSV', uris = ['gs://" + gcpStorageBucket + "/tpch/tiny/region.csv'])");
        try {
            assertLimitPushdownOnRegionTable(getSession(), externalTableName, true);
        }
        finally {
            onBigQuery("DROP EXTERNAL TABLE " + externalTableName);
        }
    }

    @Test
    public void testLimitPushdownWithView()
    {
        try (TestView testView = new TestView(bigQuerySqlExecutor::executeQuery, TEST_SCHEMA + ".region_view_", "SELECT * FROM tpch.region")) {
            // view with materialization uses storage api, with storage api limit pushdown is not supported
            assertThat(query("SELECT * FROM " + testView.getName() + " LIMIT 3"))
                    .skipResultsCorrectnessCheckForPushdown()
                    .isNotFullyPushedDown(node(LimitNode.class, anyTree(node(TableScanNode.class))));

            Session sessionWithSkipViewMaterialization = Session.builder(getSession())
                    .setCatalogSessionProperty("bigquery", "skip_view_materialization", "true")
                    .build();
            assertLimitPushdownOnRegionTable(sessionWithSkipViewMaterialization, testView.getName(), false);
        }
    }

    @Test
    public void testLimitPushdownWithMaterializedView()
    {
        String mvName = TEST_SCHEMA + ".region_mv_" + randomNameSuffix();
        onBigQuery("CREATE MATERIALIZED VIEW " + mvName + " AS SELECT * FROM tpch.region");
        try {
            // materialized view with materialization uses storage api, with storage api limit pushdown is not supported
            assertThat(query("SELECT * FROM " + mvName + " LIMIT 3"))
                    .skipResultsCorrectnessCheckForPushdown()
                    .isNotFullyPushedDown(node(LimitNode.class, anyTree(node(TableScanNode.class))));

            Session sessionWithSkipViewMaterialization = Session.builder(getSession())
                    .setCatalogSessionProperty("bigquery", "skip_view_materialization", "true")
                    .build();
            assertLimitPushdownOnRegionTable(sessionWithSkipViewMaterialization, mvName, false);
        }
        finally {
            onBigQuery("DROP MATERIALIZED VIEW " + mvName);
        }
    }

    @Test
    public void testLimitPushdownWithNativeQuery()
    {
        assertNativeQueryWithLimitPushdown(getSession(), "tpch.region", true);
    }

    @Test
    public void testLimitPushdownWithNativeQuerySkippingMaterialization()
    {
        Session sessionWithSkipViewMaterialization = Session.builder(getSession())
                .setCatalogSessionProperty("bigquery", "skip_view_materialization", "true")
                .build();
        assertNativeQueryWithLimitPushdown(sessionWithSkipViewMaterialization, "tpch.region", false);
    }

    @Test
    public void testLimitPushdownWithManagedTable()
    {
        // managed table uses storage api, with storage api limit pushdown is not supported
        assertThat(query("SELECT * FROM tpch.region LIMIT 3"))
                .skipResultsCorrectnessCheckForPushdown()
                .isNotFullyPushedDown(node(LimitNode.class, anyTree(node(TableScanNode.class))));
    }

    @Test
    public void testLimitPushdownWithSnapshotTable()
    {
        String regionCopy = TEST_SCHEMA + ".region_" + randomNameSuffix();
        String snapshotTableName = TEST_SCHEMA + ".region_snapshot_" + randomNameSuffix();
        onBigQuery("CREATE TABLE " + regionCopy + " AS SELECT * FROM tpch.region");
        try {
            onBigQuery("CREATE SNAPSHOT TABLE " + snapshotTableName + " CLONE " + regionCopy);

            // snapshot table uses storage api, with storage api limit pushdown is not supported
            assertThat(query("SELECT * FROM " + snapshotTableName + " LIMIT 3"))
                    .skipResultsCorrectnessCheckForPushdown()
                    .isNotFullyPushedDown(node(LimitNode.class, anyTree(node(TableScanNode.class))));
        }
        finally {
            onBigQuery("DROP SNAPSHOT TABLE IF EXISTS " + snapshotTableName);
            onBigQuery("DROP TABLE " + regionCopy);
        }
    }

    private void assertLimitPushdownOnRegionTable(Session session, String tableName, boolean includeDetailedChecks)
    {
        // Simple limit pushdown
        assertThat(query(session, "SELECT * FROM %s LIMIT 0".formatted(tableName)))
                .returnsEmptyResult();
        assertThat(query(session, "SELECT * FROM %s LIMIT 3".formatted(tableName)))
                .skipResultsCorrectnessCheckForPushdown()
                .isFullyPushedDown();
        assertThat(query(session, "SELECT * FROM %s LIMIT 10".formatted(tableName)))
                .isFullyPushedDown();

        // With Filter
        assertThat(query(session, "SELECT * FROM %s WHERE regionkey < 3 LIMIT 2".formatted(tableName)))
                .skipResultsCorrectnessCheckForPushdown()
                .isFullyPushedDown();
        if (includeDetailedChecks) {
            assertThat(query(session, "SELECT * FROM (SELECT * FROM %s WHERE regionkey < 3 LIMIT 2)".formatted(tableName)))
                    .skipResultsCorrectnessCheckForPushdown()
                    .isFullyPushedDown();
            assertThat(query(session, "SELECT * FROM (SELECT * FROM %s) WHERE regionkey < 3 LIMIT 2".formatted(tableName)))
                    .skipResultsCorrectnessCheckForPushdown()
                    .isFullyPushedDown();
            assertThat(query(session, "SELECT * FROM (SELECT * FROM %s WHERE regionkey < 3) LIMIT 2".formatted(tableName)))
                    .skipResultsCorrectnessCheckForPushdown()
                    .isFullyPushedDown();
        }

        // With Empty projection
        assertEmptyProjectionWithLimitPushdown(session, tableName, includeDetailedChecks);
        // Check for processed data size
        assertLimitPushdownReadsLessData(session, tableName);
    }

    private void assertNativeQueryWithLimitPushdown(Session session, String tableName, boolean includeDetailedChecks)
    {
        assertThat(query(session, "SELECT * FROM TABLE(bigquery.system.query(query => 'SELECT * FROM %s')) LIMIT 3".formatted(tableName)))
                .skipResultsCorrectnessCheckForPushdown()
                .isFullyPushedDown();
        assertThat(query(session, "SELECT * FROM TABLE(bigquery.system.query(query => 'SELECT * FROM %s')) WHERE regionkey < 3 LIMIT 2".formatted(tableName)))
                .skipResultsCorrectnessCheckForPushdown()
                .isFullyPushedDown();
        assertThat(query(session, "SELECT COUNT(*) FROM TABLE(bigquery.system.query(query => 'SELECT * FROM %s')) LIMIT 1".formatted(tableName)))
                .matches("VALUES BIGINT '5'")
                .hasPlan(tableScanWithLimit(OptionalLong.empty()));
        assertThat(query(session, "SELECT COUNT(*) FROM (SELECT * FROM TABLE(bigquery.system.query(query => 'SELECT * FROM %s')) WHERE regionkey < 3 LIMIT 2)".formatted(tableName)))
                .matches("VALUES BIGINT '2'")
                .hasPlan(tableScanWithLimit(OptionalLong.of(2)));

        if (includeDetailedChecks) {
            assertThat(query(session, "SELECT * FROM TABLE(bigquery.system.query(query => 'SELECT * FROM %s')) LIMIT 0".formatted(tableName)))
                    .returnsEmptyResult();
            assertThat(query(session, "SELECT * FROM TABLE(bigquery.system.query(query => 'SELECT * FROM %s')) LIMIT 10".formatted(tableName)))
                    .isFullyPushedDown();
            assertThat(query(session, "SELECT * FROM TABLE(bigquery.system.query(query => 'SELECT * FROM %s')) WHERE regionkey > 5 LIMIT 2".formatted(tableName)))
                    .returnsEmptyResult();

            assertThat(query(session, "SELECT COUNT(*) FROM TABLE(bigquery.system.query(query => 'SELECT * FROM %s')) LIMIT 0".formatted(tableName)))
                    .returnsEmptyResult();
            assertThat(query(session, "SELECT COUNT(*) FROM TABLE(bigquery.system.query(query => 'SELECT * FROM %s')) LIMIT 10".formatted(tableName)))
                    .matches("VALUES BIGINT '5'")
                    .hasPlan(tableScanWithLimit(OptionalLong.empty()));

            assertThat(query(session, "SELECT COUNT(*) FROM TABLE(bigquery.system.query(query => 'SELECT * FROM %s LIMIT 0'))".formatted(tableName)))
                    .matches("VALUES BIGINT '0'")
                    .hasPlan(tableScanWithLimit(OptionalLong.empty()));
            assertThat(query(session, "SELECT COUNT(*) FROM TABLE(bigquery.system.query(query => 'SELECT * FROM %s LIMIT 1'))".formatted(tableName)))
                    .matches("VALUES BIGINT '1'")
                    .hasPlan(tableScanWithLimit(OptionalLong.empty()));
            assertThat(query(session, "SELECT COUNT(*) FROM TABLE(bigquery.system.query(query => 'SELECT * FROM %s LIMIT 10'))".formatted(tableName)))
                    .matches("VALUES BIGINT '5'")
                    .hasPlan(tableScanWithLimit(OptionalLong.empty()));

            assertThat(query(session, "SELECT COUNT(*) FROM (SELECT * FROM TABLE(bigquery.system.query(query => 'SELECT * FROM %s')) WHERE regionkey > 3 LIMIT 2)".formatted(tableName)))
                    .matches("VALUES BIGINT '1'")
                    .hasPlan(tableScanWithLimit(OptionalLong.of(2)));
            assertThat(query(session, "SELECT COUNT(*) FROM (SELECT * FROM TABLE(bigquery.system.query(query => 'SELECT * FROM %s')) WHERE regionkey > 5 LIMIT 2)".formatted(tableName)))
                    .matches("VALUES BIGINT '0'")
                    .hasPlan(tableScanWithLimit(OptionalLong.of(2)));
        }
    }

    private void assertEmptyProjectionWithLimitPushdown(Session session, String tableName, boolean includeDetailedChecks)
    {
        assertThat(query(session, "SELECT COUNT(*) FROM %s LIMIT 1".formatted(tableName)))
                .matches("VALUES BIGINT '5'")
                .hasPlan(tableScanWithLimit(OptionalLong.empty()));
        assertThat(query(session, "SELECT COUNT(*) FROM (SELECT * FROM %s LIMIT 3)".formatted(tableName)))
                .matches("VALUES BIGINT '3'")
                .hasPlan(tableScanWithLimit(OptionalLong.of(3)));

        if (includeDetailedChecks) {
            assertThat(query(session, "SELECT COUNT(*) FROM %s LIMIT 0".formatted(tableName)))
                    .returnsEmptyResult();
            assertThat(query(session, "SELECT COUNT(*) FROM %s LIMIT 10".formatted(tableName)))
                    .matches("VALUES BIGINT '5'")
                    .hasPlan(tableScanWithLimit(OptionalLong.empty()));
            assertThat(query(session, "SELECT COUNT(*) FROM (SELECT * FROM %s LIMIT 0)".formatted(tableName)))
                    .matches("VALUES BIGINT '0'");
            assertThat(query(session, "SELECT COUNT(*) FROM (SELECT * FROM %s LIMIT 10)".formatted(tableName)))
                    .matches("VALUES BIGINT '5'")
                    .hasPlan(tableScanWithLimit(OptionalLong.of(10)));
        }
    }

    private PlanMatchPattern tableScanWithLimit(OptionalLong limit)
    {
        // Make sure the LimitNode is not present in the plan when limit is pushed down
        return anyNot(
                LimitNode.class,
                node(
                        AggregationNode.class,
                        anyTree(node(
                                AggregationNode.class,
                                tableScan(
                                        table -> {
                                            BigQueryTableHandle actualTableHandle = (BigQueryTableHandle) table;
                                            return actualTableHandle.limit().equals(limit);
                                        },
                                        TupleDomain.all(),
                                        ImmutableMap.of())))));
    }

    private void assertLimitPushdownReadsLessData(Session session, String tableName)
    {
        String selectQuery = "SELECT * FROM " + tableName + " LIMIT 2";
        Session sessionWithoutPushdown = Session.builder(session)
                .setSystemProperty("allow_pushdown_into_connectors", "false")
                .build();

        assertQueryStats(
                session,
                selectQuery,
                statsWithPushdown -> {
                    DataSize processedDataSizeWithPushdown = statsWithPushdown.getProcessedInputDataSize();
                    long processedInputPositionWithPushdown = statsWithPushdown.getProcessedInputPositions();
                    assertQueryStats(
                            sessionWithoutPushdown,
                            selectQuery,
                            statsWithoutPushdown -> {
                                assertThat(statsWithoutPushdown.getProcessedInputDataSize()).isGreaterThan(processedDataSizeWithPushdown);
                                assertThat(statsWithoutPushdown.getProcessedInputPositions())
                                        .isEqualTo(5);
                                assertThat(processedInputPositionWithPushdown)
                                        .isEqualTo(2);
                                assertThat(statsWithoutPushdown.getProcessedInputPositions()).isGreaterThan(processedInputPositionWithPushdown);
                            },
                            results -> assertThat(results.getRowCount()).isEqualTo(2));
                },
                results -> assertThat(results.getRowCount()).isEqualTo(2));
    }

    @Test
    @Override
    public void testInsertArray()
    {
        // Override because the connector disallows writing a NULL in ARRAY
        try (TestTable table = newTrinoTable("test_insert_array_", "(a ARRAY<DOUBLE>, b ARRAY<BIGINT>)")) {
            assertUpdate("INSERT INTO " + table.getName() + " (a, b) VALUES (ARRAY[1.23E1], ARRAY[1.23E1])", 1);
            assertQuery("SELECT a[1], b[1] FROM " + table.getName(), "VALUES (12.3, 12)");
        }
    }

    @Test
    @Override
    public void testInsertRowConcurrently()
    {
        // TODO https://github.com/trinodb/trino/issues/15158 Enable this test after switching to storage write API
        abort("Test fails with a timeout sometimes and is flaky");
    }

    @Override
    protected String errorMessageForCreateTableAsSelectNegativeDate(String date)
    {
        return "BigQuery supports dates between 0001-01-01 and 9999-12-31 but got " + date;
    }

    @Override
    protected String errorMessageForInsertNegativeDate(String date)
    {
        return "BigQuery supports dates between 0001-01-01 and 9999-12-31 but got " + date;
    }

    @Override
    protected TestTable createTableWithDefaultColumns()
    {
        return new TestTable(
                this::onBigQuery,
                "test.test_table",
                "(col_required INT64 NOT NULL," +
                        "col_nullable INT64," +
                        "col_default INT64 DEFAULT 43," +
                        "col_nonnull_default INT64 DEFAULT 42 NOT NULL," +
                        "col_required2 INT64 NOT NULL)");
    }

    @Test
    @Override
    public void testCharVarcharComparison()
    {
        assertThatThrownBy(super::testCharVarcharComparison)
                .hasMessage("Unsupported column type: char(3)");
    }

    @Test
    @Disabled
    @Override
    public void testSelectInformationSchemaColumns()
    {
        // TODO https://github.com/trinodb/trino/issues/20178 Enable this test after fixing the timeout issue
    }

    @Override
    protected OptionalInt maxColumnNameLength()
    {
        return OptionalInt.of(300);
    }

    @Override
    protected void verifyColumnNameLengthFailurePermissible(Throwable e)
    {
        assertThat(e)
                .hasMessageContaining("Fields must contain only letters, numbers, and underscores, start with a letter or underscore, and be at most 300 characters long.");
    }

    private void onBigQuery(@Language("SQL") String sql)
    {
        Failsafe.with(BIGQUERY_TRANSIENT_FAILURE_RETRY_POLICY)
                .run(() -> bigQuerySqlExecutor.execute(sql));
    }

    private static boolean isTransientBigQueryFailure(Throwable throwable)
    {
        return getCausalChain(throwable).stream().anyMatch(cause ->
                nullToEmpty(cause.getMessage()).contains("Visibility check was unavailable"));
    }
}
