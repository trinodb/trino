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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.trino.Session;
import io.trino.connector.MockConnectorFactory;
import io.trino.connector.MockConnectorPlugin;
import io.trino.execution.QueryStats;
import io.trino.execution.StageId;
import io.trino.execution.StageInfo;
import io.trino.execution.StagesInfo;
import io.trino.filesystem.FileIterator;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoInputStream;
import io.trino.metadata.Metadata;
import io.trino.metadata.QualifiedObjectName;
import io.trino.metadata.TableHandle;
import io.trino.operator.OperatorStats;
import io.trino.operator.TableFinishInfo;
import io.trino.plugin.base.metrics.IntList;
import io.trino.plugin.hive.HiveCompressionCodec;
import io.trino.server.DynamicFilterService;
import io.trino.spi.QueryId;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.Constraint;
import io.trino.spi.connector.ConstraintApplicationResult;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.connector.TableNotFoundException;
import io.trino.spi.metrics.Metrics;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.statistics.TableStatistics;
import io.trino.sql.planner.Plan;
import io.trino.sql.planner.optimizations.PlanNodeSearcher;
import io.trino.sql.planner.plan.AssignUniqueId;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.OutputNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.TableWriterNode;
import io.trino.sql.planner.plan.ValuesNode;
import io.trino.testing.BaseConnectorTest;
import io.trino.testing.MaterializedResult;
import io.trino.testing.MaterializedRow;
import io.trino.testing.QueryFailedException;
import io.trino.testing.QueryRunner;
import io.trino.testing.QueryRunner.MaterializedResultWithPlan;
import io.trino.testing.TestingConnectorBehavior;
import io.trino.testing.TestingSession;
import io.trino.testing.sql.TestTable;
import org.apache.avro.Schema;
import org.apache.avro.file.DataFileReader;
import org.apache.avro.file.DataFileWriter;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.io.FileIO;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import tools.jackson.core.json.JsonFactory;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.math.BigDecimal;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Verify.verify;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.Iterables.concat;
import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.collect.MoreCollectors.onlyElement;
import static com.google.common.util.concurrent.Uninterruptibles.sleepUninterruptibly;
import static io.trino.SystemSessionProperties.DETERMINE_PARTITION_COUNT_FOR_WRITE_ENABLED;
import static io.trino.SystemSessionProperties.ENABLE_DYNAMIC_FILTERING;
import static io.trino.SystemSessionProperties.IGNORE_STATS_CALCULATOR_FAILURES;
import static io.trino.SystemSessionProperties.ITERATIVE_OPTIMIZER_TIMEOUT;
import static io.trino.SystemSessionProperties.JOIN_DISTRIBUTION_TYPE;
import static io.trino.SystemSessionProperties.MAX_HASH_PARTITION_COUNT;
import static io.trino.SystemSessionProperties.MAX_WRITER_TASK_COUNT;
import static io.trino.SystemSessionProperties.SCALE_WRITERS;
import static io.trino.SystemSessionProperties.TASK_MAX_WRITER_COUNT;
import static io.trino.SystemSessionProperties.TASK_MIN_WRITER_COUNT;
import static io.trino.SystemSessionProperties.TASK_SCALE_WRITERS_ENABLED;
import static io.trino.SystemSessionProperties.USE_PREFERRED_WRITE_PARTITIONING;
import static io.trino.plugin.base.util.JsonUtils.jsonFactoryBuilder;
import static io.trino.plugin.iceberg.IcebergErrorCode.ICEBERG_GC_DISABLED;
import static io.trino.plugin.iceberg.IcebergErrorCode.ICEBERG_INVALID_METADATA;
import static io.trino.plugin.iceberg.IcebergFileFormat.AVRO;
import static io.trino.plugin.iceberg.IcebergFileFormat.ORC;
import static io.trino.plugin.iceberg.IcebergFileFormat.PARQUET;
import static io.trino.plugin.iceberg.IcebergMetadata.toCompressionCodecTableProperty;
import static io.trino.plugin.iceberg.IcebergQueryRunner.ICEBERG_CATALOG;
import static io.trino.plugin.iceberg.IcebergSessionProperties.BUCKET_EXECUTION_ENABLED;
import static io.trino.plugin.iceberg.IcebergSessionProperties.COLLECT_EXTENDED_STATISTICS_ON_WRITE;
import static io.trino.plugin.iceberg.IcebergSessionProperties.DYNAMIC_FILTERING_WAIT_TIMEOUT;
import static io.trino.plugin.iceberg.IcebergTableProperties.isCompressionCodecSupportedForFormat;
import static io.trino.plugin.iceberg.IcebergTestUtils.FILE_IO_FACTORY;
import static io.trino.plugin.iceberg.IcebergTestUtils.getFileSystemFactory;
import static io.trino.plugin.iceberg.IcebergTestUtils.withSmallRowGroups;
import static io.trino.plugin.iceberg.IcebergUtil.TRINO_QUERY_ID_NAME;
import static io.trino.plugin.iceberg.IcebergUtil.TRINO_USER_NAME;
import static io.trino.plugin.iceberg.IcebergUtil.getCompressionPropertyName;
import static io.trino.plugin.iceberg.IcebergUtil.getLatestMetadataLocation;
import static io.trino.spi.predicate.Domain.multipleValues;
import static io.trino.spi.predicate.Domain.singleValue;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.TimeZoneKey.UTC_KEY;
import static io.trino.spi.type.TimeZoneKey.getTimeZoneKey;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.planner.assertions.PlanMatchPattern.node;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.sql.planner.plan.ExchangeNode.Scope.REMOTE;
import static io.trino.testing.MaterializedResult.resultBuilder;
import static io.trino.testing.QueryAssertions.assertEqualsIgnoreOrder;
import static io.trino.testing.TestingConnectorSession.SESSION;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.testing.TransactionBuilder.transaction;
import static io.trino.testing.assertions.Assert.assertEventually;
import static java.lang.Math.toIntExact;
import static java.lang.String.format;
import static java.lang.String.join;
import static java.math.RoundingMode.HALF_UP;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.time.ZoneOffset.UTC;
import static java.time.format.DateTimeFormatter.ISO_OFFSET_DATE_TIME;
import static java.util.Collections.nCopies;
import static java.util.Locale.ENGLISH;
import static java.util.Map.entry;
import static java.util.Objects.requireNonNull;
import static java.util.UUID.randomUUID;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.SECONDS;
import static java.util.stream.Collectors.joining;
import static java.util.stream.Collectors.toList;
import static java.util.stream.IntStream.range;
import static org.apache.iceberg.TableMetadata.newTableMetadata;
import static org.apache.iceberg.TableProperties.AVRO_COMPRESSION;
import static org.apache.iceberg.TableProperties.DEFAULT_FILE_FORMAT;
import static org.apache.iceberg.TableProperties.PARQUET_COMPRESSION;
import static org.apache.iceberg.TableProperties.PARQUET_ROW_GROUP_SIZE_BYTES;
import static org.apache.iceberg.TableProperties.WRITE_TARGET_FILE_SIZE_BYTES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.offset;
import static org.assertj.core.api.Fail.fail;
import static org.assertj.core.api.SoftAssertions.assertSoftly;
import static tools.jackson.core.TokenStreamFactory.Feature.FAIL_ON_SYMBOL_HASH_OVERFLOW;
import static tools.jackson.core.TokenStreamFactory.Feature.INTERN_PROPERTY_NAMES;

public abstract class BaseIcebergConnectorTest
        extends BaseConnectorTest
{
    private static final DateTimeFormatter SQL_TIMESTAMP_FORMATTER = DateTimeFormatter.ofPattern("uuuu-MM-dd HH:mm:ss");
    private static final String ICEBERG_TIMESTAMP_PRECISION_FAILURE = "Timestamp precision \\(3\\) not supported for Iceberg. Use \"timestamp\\(6\\)\"(?: or \"timestamp\\(9\\)\")? instead";
    private static final Pattern WITH_CLAUSE_EXTRACTOR = Pattern.compile(".*(WITH\\s*\\([^)]*\\))\\s*$", Pattern.DOTALL);

    private static final JsonFactory JSON_FACTORY = jsonFactoryBuilder()
            .configure(INTERN_PROPERTY_NAMES, false)
            .configure(FAIL_ON_SYMBOL_HASH_OVERFLOW, false)
            .build();

    protected final IcebergFileFormat format;
    protected final int formatVersion;

    protected TrinoFileSystem fileSystem;
    protected TimeUnit storageTimePrecision;

    protected BaseIcebergConnectorTest(IcebergFileFormat format, int formatVersion)
    {
        this.format = requireNonNull(format, "format is null");
        this.formatVersion = formatVersion;
    }

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        return createQueryRunnerBuilder()
                .build();
    }

    protected IcebergQueryRunner.Builder createQueryRunnerBuilder()
    {
        return IcebergQueryRunner.builder()
                .setIcebergProperties(ImmutableMap.<String, String>builder()
                        .put("iceberg.file-format", format.name())
                        .put("iceberg.format-version", String.valueOf(formatVersion))
                        // Only allow some extra properties. Add "sorted_by" so that we can test that the property is disallowed by the connector explicitly.
                        .put("iceberg.allowed-extra-properties", "extra.property.one,extra.property.two,extra.property.three,sorted_by")
                        // Allows testing the sorting writer flushing to the file system with smaller tables
                        .put("iceberg.writer-sort-buffer-size", "1MB")
                        // Some tests rely on the caching being disabled
                        .put("iceberg.metadata-cache.enabled", "false")
                        .buildOrThrow())
                .addIcebergProperty("fs.hadoop.enabled", "true")
                .setInitialTables(REQUIRED_TPCH_TABLES);
    }

    @BeforeAll
    public void initMockMetricsCatalog()
    {
        QueryRunner queryRunner = getQueryRunner();
        String mockConnector = "mock_metrics";
        queryRunner.installPlugin(new MockConnectorPlugin(MockConnectorFactory.builder()
                .withName(mockConnector)
                .withListSchemaNames(_ -> ImmutableList.of("default"))
                .withGetTableStatistics(_ -> {
                    try {
                        Thread.sleep(110);
                    }
                    catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new RuntimeException(e);
                    }
                    return TableStatistics.empty();
                })
                .build()));

        queryRunner.createCatalog("mock_metrics", mockConnector);
    }

    @BeforeAll
    public void initFileSystem()
    {
        fileSystem = getFileSystemFactory(getDistributedQueryRunner()).create(SESSION);
    }

    @BeforeAll
    public void initStorageTimePrecision()
    {
        try (TestTable table = newTrinoTable("inspect_storage_precision", "(i int)")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (1)", 1);
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (2)", 1);
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (3)", 1);

            long countWithSecondFraction = (Long) computeScalar("SELECT count(*) FILTER (WHERE \"$file_modified_time\" != date_trunc('second', \"$file_modified_time\")) FROM " + table.getName());
            // In the unlikely case where all files just happen to end up having no second fraction while storage actually supports millisecond precision,
            // we will run the test with reduced precision.
            storageTimePrecision = countWithSecondFraction == 0 ? SECONDS : MILLISECONDS;
        }
    }

    @Override
    protected boolean hasBehavior(TestingConnectorBehavior connectorBehavior)
    {
        return switch (connectorBehavior) {
            case SUPPORTS_CREATE_OR_REPLACE_TABLE,
                 SUPPORTS_REPORTING_WRITTEN_BYTES -> true;
            case SUPPORTS_ADD_COLUMN_NOT_NULL_CONSTRAINT,
                 SUPPORTS_LIMIT_PUSHDOWN,
                 SUPPORTS_RENAME_MATERIALIZED_VIEW_ACROSS_SCHEMAS,
                 SUPPORTS_TOPN_PUSHDOWN -> false;
            case SUPPORTS_DEFAULT_COLUMN_VALUE -> formatVersion >= 3;
            default -> super.hasBehavior(connectorBehavior);
        };
    }

    @Test
    @Override
    public void testCreateTableWithDefaultColumn()
    {
        if (formatVersion < 3) {
            String tableName = "test_default_value_" + randomNameSuffix();
            assertQueryFails("CREATE TABLE " + tableName + " (x int DEFAULT 1)", "Default column values are not supported for Iceberg table format version < 3");
            return;
        }

        super.testCreateTableWithDefaultColumn();
    }

    @Test
    public void testAddRowFieldCaseInsensitivity()
    {
        try (TestTable table = newTrinoTable(
                "test_add_row_field_case_insensitivity_",
                "AS SELECT CAST(row(row(2)) AS row(\"CHILD\" row(grandchild_1 integer))) AS col")) {
            assertThat(getColumnType(table.getName(), "col")).isEqualTo("row(\"CHILD\" row(\"grandchild_1\" integer))");

            assertUpdate("ALTER TABLE " + table.getName() + " ADD COLUMN col.child.grandchild_2 integer");
            assertThat(getColumnType(table.getName(), "col")).isEqualTo("row(\"CHILD\" row(\"grandchild_1\" integer, \"grandchild_2\" integer))");

            assertUpdate("ALTER TABLE " + table.getName() + " ADD COLUMN col.CHILD.grandchild_3 integer");
            assertThat(getColumnType(table.getName(), "col")).isEqualTo("row(\"CHILD\" row(\"grandchild_1\" integer, \"grandchild_2\" integer, \"grandchild_3\" integer))");
        }
    }

    @Override
    protected void verifyVersionedQueryFailurePermissible(Exception e)
    {
        assertThat(e)
                .hasMessageMatching("Version pointer type is not supported: .*|" +
                        "Unsupported type for temporal table version: .*|" +
                        "Unsupported type for table version: .*|" +
                        "No version history table tpch.nation at or before .*|" +
                        "Iceberg snapshot ID does not exists: .*|" +
                        "Cannot find snapshot with reference name: .*");
    }

    @Override
    protected void verifyConcurrentUpdateFailurePermissible(Exception e)
    {
        assertThat(e).hasMessageMatching("Failed to commit the transaction during write.*|" +
                "Failed to commit during write.*");
    }

    @Override
    protected void verifyConcurrentAddColumnFailurePermissible(Exception e)
    {
        assertThat(e)
                .hasMessageStartingWith("Failed to add column: Failed to replace table due to concurrent updates")
                .rootCause()
                .hasMessageContaining("Cannot update Iceberg table: supplied previous location does not match current location");
    }

    @Override
    protected boolean isRowFieldNameRejected(Exception exception, String fieldName)
    {
        // TODO Fail with a clear message. The column types written to the metastore are Hive type strings, which cannot contain these field names.
        return exception.getMessage().matches("Error: .* expected at the position \\d+ of 'struct<%s:string>' but .* is found\\.".formatted(Pattern.quote(fieldName)));
    }

    @Test
    public void testDeleteOnV1Table()
    {
        try (TestTable table = newTrinoTable("test_delete_", "WITH (format_version = 1) AS SELECT * FROM orders")) {
            assertQueryFails("DELETE FROM " + table.getName() + " WHERE custkey <= 100", "Iceberg table updates require at least format version 2");
        }
    }

    @Test
    public void testDeleteOnV1TableWhenManifestFileIsNotExist()
    {
        try (TestTable table = newTrinoTable("test_delete_", "(a bigint, dt date) WITH (format_version = 1, partitioning = ARRAY['dt'])")) {
            assertQuerySucceeds("DELETE FROM " + table.getName() + " WHERE dt = date '2025-02-17'");
            assertQueryReturnsEmptyResult("SELECT * FROM " + table.getName());
        }
    }

    @Test
    @Override
    public void testCharVarcharComparison()
    {
        try (TestTable table = newTrinoTable(
                "test_char_varchar",
                "(k, v) AS VALUES" +
                        "   (-1, CAST(NULL AS CHAR(3))), " +
                        "   (3, CAST('   ' AS CHAR(3)))," +
                        "   (6, CAST('x  ' AS CHAR(3)))")) {
            assertQuery("SELECT k, v FROM " + table.getName() + " WHERE v = CAST('' AS varchar(2))", "VALUES (3, '')");

            assertQuery("SELECT k, v FROM " + table.getName() + " WHERE v = CAST('x' AS varchar(2))", "VALUES (6, 'x')");

            assertThat(query("SELECT k, v FROM " + table.getName() + " WHERE v = CAST('   ' AS varchar(3))")).returnsEmptyResult();
            assertThat(query("SELECT k, v FROM " + table.getName() + " WHERE v = CAST('x ' AS varchar(2))")).returnsEmptyResult();
        }
    }

    @Test
    @Override
    public void testShowCreateSchema()
    {
        assertThat(computeActual("SHOW CREATE SCHEMA tpch").getOnlyValue().toString())
                .matches(
                        """
                        CREATE SCHEMA iceberg.tpch
                        AUTHORIZATION USER user
                        WITH \\(
                        \\s+location = '.*/tpch'
                        \\)\
                        """);
    }

    @Override
    protected MaterializedResult getDescribeOrdersResult()
    {
        return resultBuilder(VARCHAR, VARCHAR, VARCHAR, VARCHAR)
                .row("orderkey", "bigint", "", "")
                .row("custkey", "bigint", "", "")
                .row("orderstatus", "varchar", "", "")
                .row("totalprice", "double", "", "")
                .row("orderdate", "date", "", "")
                .row("orderpriority", "varchar", "", "")
                .row("clerk", "varchar", "", "")
                .row("shippriority", "integer", "", "")
                .row("comment", "varchar", "", "")
                .build();
    }

    @Override
    @Test
    public void testShowCreateTable()
    {
        assertThat((String) computeActual("SHOW CREATE TABLE orders").getOnlyValue())
                .matches("\\QCREATE TABLE iceberg.tpch.orders (\n" +
                        "   orderkey bigint,\n" +
                        "   custkey bigint,\n" +
                        "   orderstatus varchar,\n" +
                        "   totalprice double,\n" +
                        "   orderdate date,\n" +
                        "   orderpriority varchar,\n" +
                        "   clerk varchar,\n" +
                        "   shippriority integer,\n" +
                        "   comment varchar\n" +
                        ")\n" +
                        "WITH (\n" +
                        "   format = '" + format.name() + "',\n" +
                        "   format_version = " + formatVersion + ",\n" +
                        "   location = '\\E.*/tpch/orders-.*\\Q'\n" +
                        ")\\E");
    }

    @Test
    public void testPartitionedByRealWithNaN()
    {
        String tableName = "test_partitioned_by_real" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " WITH(partitioning = ARRAY['part']) AS SELECT 1 AS id, real 'NaN' AS part", 1);

        assertQuery("SELECT part FROM " + tableName, "VALUES cast('NaN' as real)");
        assertQuery("SELECT id FROM " + tableName + " WHERE is_nan(part)", "VALUES 1");

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testPartitionedByDoubleWithNaN()
    {
        String tableName = "test_partitioned_by_double" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " WITH(partitioning = ARRAY['part']) AS SELECT 1 AS id, double 'NaN' AS part", 1);

        assertQuery("SELECT part FROM " + tableName, "VALUES cast('NaN' as double)");
        assertQuery("SELECT id FROM " + tableName + " WHERE is_nan(part)", "VALUES 1");

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testPartitionedByNegativeZero()
    {
        String tableName = "test_partitioned_by_negative_zero" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " WITH(partitioning = ARRAY['real_part', 'double_part']) AS SELECT 1 AS id, real '-0.0' AS real_part, double '-0.0' AS double_part", 1);

        // Dividing by negative zero, unlike positive zero, gives negative infinity
        assertThat(query("SELECT 1 / real_part, 1 / double_part FROM " + tableName))
                .matches("VALUES (real '-Infinity', double '-Infinity')");
        assertQuery("SELECT id FROM " + tableName + " WHERE real_part = 0 AND double_part = 0", "VALUES 1");

        assertUpdate("INSERT INTO " + tableName + " VALUES (2, real '-0.0', double '-0.0')", 1);
        assertUpdate("DELETE FROM " + tableName + " WHERE id = 1", 1);
        assertQuery("SELECT id FROM " + tableName, "VALUES 2");

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testDecimal()
    {
        testDecimalWithPrecisionAndScale(1, 0);
        testDecimalWithPrecisionAndScale(8, 6);
        testDecimalWithPrecisionAndScale(9, 8);
        testDecimalWithPrecisionAndScale(10, 8);

        testDecimalWithPrecisionAndScale(18, 1);
        testDecimalWithPrecisionAndScale(18, 8);
        testDecimalWithPrecisionAndScale(18, 17);

        testDecimalWithPrecisionAndScale(17, 16);
        testDecimalWithPrecisionAndScale(18, 17);
        testDecimalWithPrecisionAndScale(24, 10);
        testDecimalWithPrecisionAndScale(30, 10);
        testDecimalWithPrecisionAndScale(37, 26);
        testDecimalWithPrecisionAndScale(38, 37);

        testDecimalWithPrecisionAndScale(38, 17);
        testDecimalWithPrecisionAndScale(38, 37);
    }

    private void testDecimalWithPrecisionAndScale(int precision, int scale)
    {
        checkArgument(precision >= 1 && precision <= 38, "Decimal precision (%s) must be between 1 and 38 inclusive", precision);
        checkArgument(scale < precision && scale >= 0, "Decimal scale (%s) must be less than the precision (%s) and non-negative", scale, precision);

        String decimalType = format("DECIMAL(%d,%d)", precision, scale);
        String beforeTheDecimalPoint = "12345678901234567890123456789012345678".substring(0, precision - scale);
        String afterTheDecimalPoint = "09876543210987654321098765432109876543".substring(0, scale);
        String decimalValue = format("%s.%s", beforeTheDecimalPoint, afterTheDecimalPoint);

        assertUpdate(format("CREATE TABLE test_iceberg_decimal (x %s)", decimalType));
        assertUpdate(format("INSERT INTO test_iceberg_decimal (x) VALUES (CAST('%s' AS %s))", decimalValue, decimalType), 1);
        assertQuery("SELECT * FROM test_iceberg_decimal", format("SELECT CAST('%s' AS %s)", decimalValue, decimalType));
        assertUpdate("DROP TABLE test_iceberg_decimal");
    }

    @Test
    public void testTime()
    {
        testSelectOrPartitionedByTime(false);
    }

    @Test
    public void testPartitionedByTime()
    {
        testSelectOrPartitionedByTime(true);
    }

    private void testSelectOrPartitionedByTime(boolean partitioned)
    {
        String tableName = format("test_%s_by_time", partitioned ? "partitioned" : "selected");
        String partitioning = partitioned ? "WITH(partitioning = ARRAY['x'])" : "";
        assertUpdate(format("CREATE TABLE %s (x TIME(6), y BIGINT) %s", tableName, partitioning));
        assertUpdate(format("INSERT INTO %s VALUES (TIME '10:12:34', 12345)", tableName), 1);
        assertQuery(format("SELECT COUNT(*) FROM %s", tableName), "SELECT 1");
        assertQuery(format("SELECT x FROM %s", tableName), "SELECT CAST('10:12:34' AS TIME)");
        assertUpdate(format("INSERT INTO %s VALUES (TIME '9:00:00', 67890)", tableName), 1);
        assertQuery(format("SELECT COUNT(*) FROM %s", tableName), "SELECT 2");
        assertQuery(format("SELECT x FROM %s WHERE x = TIME '10:12:34'", tableName), "SELECT CAST('10:12:34' AS TIME)");
        assertQuery(format("SELECT x FROM %s WHERE x = TIME '9:00:00'", tableName), "SELECT CAST('9:00:00' AS TIME)");
        assertQuery(format("SELECT x FROM %s WHERE y = 12345", tableName), "SELECT CAST('10:12:34' AS TIME)");
        assertQuery(format("SELECT x FROM %s WHERE y = 67890", tableName), "SELECT CAST('9:00:00' AS TIME)");
        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testPartitionByTimestamp()
    {
        testSelectOrPartitionedByTimestamp(true);
    }

    @Test
    public void testSelectByTimestamp()
    {
        testSelectOrPartitionedByTimestamp(false);
    }

    private void testSelectOrPartitionedByTimestamp(boolean partitioned)
    {
        String tableName = format("test_%s_by_timestamp", partitioned ? "partitioned" : "selected");
        assertUpdate(format(
                "CREATE TABLE %s (_timestamp timestamp(6)) %s",
                tableName,
                partitioned ? "WITH (partitioning = ARRAY['_timestamp'])" : ""));
        @Language("SQL") String select1 = "SELECT TIMESTAMP '2017-05-01 10:12:34' _timestamp";
        @Language("SQL") String select2 = "SELECT TIMESTAMP '2017-10-01 10:12:34' _timestamp";
        @Language("SQL") String select3 = "SELECT TIMESTAMP '2018-05-01 10:12:34' _timestamp";
        assertUpdate(format("INSERT INTO %s %s", tableName, select1), 1);
        assertUpdate(format("INSERT INTO %s %s", tableName, select2), 1);
        assertUpdate(format("INSERT INTO %s %s", tableName, select3), 1);
        assertQuery(format("SELECT COUNT(*) from %s", tableName), "SELECT 3");

        assertQuery(format("SELECT * from %s WHERE _timestamp = TIMESTAMP '2017-05-01 10:12:34'", tableName), select1);
        assertQuery(format("SELECT * from %s WHERE _timestamp < TIMESTAMP '2017-06-01 10:12:34'", tableName), select1);
        assertQuery(format("SELECT * from %s WHERE _timestamp = TIMESTAMP '2017-10-01 10:12:34'", tableName), select2);
        assertQuery(format("SELECT * from %s WHERE _timestamp > TIMESTAMP '2017-06-01 10:12:34' AND _timestamp < TIMESTAMP '2018-05-01 10:12:34'", tableName), select2);
        assertQuery(format("SELECT * from %s WHERE _timestamp = TIMESTAMP '2018-05-01 10:12:34'", tableName), select3);
        assertQuery(format("SELECT * from %s WHERE _timestamp > TIMESTAMP '2018-01-01 10:12:34'", tableName), select3);
        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testPartitionByTimestampWithTimeZone()
    {
        testSelectOrPartitionedByTimestampWithTimeZone(true);
    }

    @Test
    public void testSelectByTimestampWithTimeZone()
    {
        testSelectOrPartitionedByTimestampWithTimeZone(false);
    }

    private void testSelectOrPartitionedByTimestampWithTimeZone(boolean partitioned)
    {
        String tableName = format("test_%s_by_timestamptz", partitioned ? "partitioned" : "selected");
        assertUpdate(format(
                "CREATE TABLE %s (_timestamptz timestamp(6) with time zone) %s",
                tableName,
                partitioned ? "WITH (partitioning = ARRAY['_timestamptz'])" : ""));

        String instant1Utc = "TIMESTAMP '2021-10-31 00:30:00.005000 UTC'";
        String instant1La = "TIMESTAMP '2021-10-30 17:30:00.005000 America/Los_Angeles'";
        String instant2Utc = "TIMESTAMP '2021-10-31 00:30:00.006000 UTC'";
        String instant2La = "TIMESTAMP '2021-10-30 17:30:00.006000 America/Los_Angeles'";
        String instant3Utc = "TIMESTAMP '2021-10-31 00:30:00.007000 UTC'";
        String instant3La = "TIMESTAMP '2021-10-30 17:30:00.007000 America/Los_Angeles'";
        // regression test value for https://github.com/trinodb/trino/issues/12852
        String instant4Utc = "TIMESTAMP '1969-12-01 05:06:07.234567 UTC'";

        assertUpdate(format("INSERT INTO %s VALUES %s", tableName, instant1Utc), 1);
        assertUpdate(format("INSERT INTO %s VALUES %s", tableName, instant2La /* non-UTC for this one */), 1);
        assertUpdate(format("INSERT INTO %s VALUES %s", tableName, instant3Utc), 1);
        assertUpdate(format("INSERT INTO %s VALUES %s", tableName, instant4Utc), 1);
        assertQuery(format("SELECT COUNT(*) from %s", tableName), "SELECT 4");

        // =
        assertThat(query(format("SELECT * from %s WHERE _timestamptz = %s", tableName, instant1Utc)))
                .matches("VALUES " + instant1Utc);
        assertThat(query(format("SELECT * from %s WHERE _timestamptz = %s", tableName, instant1La)))
                .matches("VALUES " + instant1Utc);
        assertThat(query(format("SELECT * from %s WHERE _timestamptz = %s", tableName, instant2Utc)))
                .matches("VALUES " + instant2Utc);
        assertThat(query(format("SELECT * from %s WHERE _timestamptz = %s", tableName, instant2La)))
                .matches("VALUES " + instant2Utc);
        assertThat(query(format("SELECT * from %s WHERE _timestamptz = %s", tableName, instant3Utc)))
                .matches("VALUES " + instant3Utc);
        assertThat(query(format("SELECT * from %s WHERE _timestamptz = %s", tableName, instant3La)))
                .matches("VALUES " + instant3Utc);
        assertThat(query(format("SELECT * from %s WHERE _timestamptz = %s", tableName, instant4Utc)))
                .matches("VALUES " + instant4Utc);

        // <
        assertThat(query(format("SELECT * from %s WHERE _timestamptz < %s", tableName, instant2Utc)))
                .matches(format("VALUES %s, %s", instant1Utc, instant4Utc));
        assertThat(query(format("SELECT * from %s WHERE _timestamptz < %s", tableName, instant2La)))
                .matches(format("VALUES %s, %s", instant1Utc, instant4Utc));
        assertThat(query(format("SELECT * from %s WHERE _timestamptz < %s", tableName, instant3Utc)))
                .matches(format("VALUES %s, %s, %s", instant1Utc, instant2Utc, instant4Utc));
        assertThat(query(format("SELECT * from %s WHERE _timestamptz < %s", tableName, instant3La)))
                .matches(format("VALUES %s, %s, %s", instant1Utc, instant2Utc, instant4Utc));

        // <=
        assertThat(query(format("SELECT * from %s WHERE _timestamptz <= %s", tableName, instant2Utc)))
                .matches(format("VALUES %s, %s, %s", instant1Utc, instant2Utc, instant4Utc));
        assertThat(query(format("SELECT * from %s WHERE _timestamptz <= %s", tableName, instant2La)))
                .matches(format("VALUES %s, %s, %s", instant1Utc, instant2Utc, instant4Utc));

        // >
        assertThat(query(format("SELECT * from %s WHERE _timestamptz > %s", tableName, instant2Utc)))
                .matches("VALUES " + instant3Utc);
        assertThat(query(format("SELECT * from %s WHERE _timestamptz > %s", tableName, instant2La)))
                .matches("VALUES " + instant3Utc);
        assertThat(query(format("SELECT * from %s WHERE _timestamptz > %s", tableName, instant1Utc)))
                .matches(format("VALUES %s, %s", instant2Utc, instant3Utc));
        assertThat(query(format("SELECT * from %s WHERE _timestamptz > %s", tableName, instant1La)))
                .matches(format("VALUES %s, %s", instant2Utc, instant3Utc));

        // >=
        assertThat(query(format("SELECT * from %s WHERE _timestamptz >= %s", tableName, instant2Utc)))
                .matches(format("VALUES %s, %s", instant2Utc, instant3Utc));
        assertThat(query(format("SELECT * from %s WHERE _timestamptz >= %s", tableName, instant2La)))
                .matches(format("VALUES %s, %s", instant2Utc, instant3Utc));

        // open range
        assertThat(query(format("SELECT * from %s WHERE _timestamptz > %s AND _timestamptz < %s", tableName, instant1Utc, instant3Utc)))
                .matches("VALUES " + instant2Utc);
        assertThat(query(format("SELECT * from %s WHERE _timestamptz > %s AND _timestamptz < %s", tableName, instant1La, instant3La)))
                .matches("VALUES " + instant2Utc);

        // closed range
        assertThat(query(format("SELECT * from %s WHERE _timestamptz BETWEEN %s AND %s", tableName, instant1Utc, instant2Utc)))
                .matches(format("VALUES %s, %s", instant1Utc, instant2Utc));
        assertThat(query(format("SELECT * from %s WHERE _timestamptz BETWEEN %s AND %s", tableName, instant1La, instant2La)))
                .matches(format("VALUES %s, %s", instant1Utc, instant2Utc));

        // !=
        assertThat(query(format("SELECT * from %s WHERE _timestamptz != %s", tableName, instant1Utc)))
                .matches(format("VALUES %s, %s, %s", instant2Utc, instant3Utc, instant4Utc));
        assertThat(query(format("SELECT * from %s WHERE _timestamptz != %s", tableName, instant1La)))
                .matches(format("VALUES %s, %s, %s", instant2Utc, instant3Utc, instant4Utc));
        assertThat(query(format("SELECT * from %s WHERE _timestamptz != %s", tableName, instant2Utc)))
                .matches(format("VALUES %s, %s, %s", instant1Utc, instant3Utc, instant4Utc));
        assertThat(query(format("SELECT * from %s WHERE _timestamptz != %s", tableName, instant2La)))
                .matches(format("VALUES %s, %s, %s", instant1Utc, instant3Utc, instant4Utc));
        assertThat(query(format("SELECT * from %s WHERE _timestamptz != %s", tableName, instant4Utc)))
                .matches(format("VALUES %s, %s, %s", instant1Utc, instant2Utc, instant3Utc));

        // IS DISTINCT FROM
        assertThat(query(format("SELECT * from %s WHERE _timestamptz IS DISTINCT FROM %s", tableName, instant1Utc)))
                .matches(format("VALUES %s, %s, %s", instant2Utc, instant3Utc, instant4Utc));
        assertThat(query(format("SELECT * from %s WHERE _timestamptz IS DISTINCT FROM %s", tableName, instant1La)))
                .matches(format("VALUES %s, %s, %s", instant2Utc, instant3Utc, instant4Utc));
        assertThat(query(format("SELECT * from %s WHERE _timestamptz IS DISTINCT FROM %s", tableName, instant2Utc)))
                .matches(format("VALUES %s, %s, %s", instant1Utc, instant3Utc, instant4Utc));
        assertThat(query(format("SELECT * from %s WHERE _timestamptz IS DISTINCT FROM %s", tableName, instant2La)))
                .matches(format("VALUES %s, %s, %s", instant1Utc, instant3Utc, instant4Utc));
        assertThat(query(format("SELECT * from %s WHERE _timestamptz IS DISTINCT FROM %s", tableName, instant4Utc)))
                .matches(format("VALUES %s, %s, %s", instant1Utc, instant2Utc, instant3Utc));

        // IS NOT DISTINCT FROM
        assertThat(query(format("SELECT * from %s WHERE _timestamptz IS NOT DISTINCT FROM %s", tableName, instant1Utc)))
                .matches("VALUES " + instant1Utc);
        assertThat(query(format("SELECT * from %s WHERE _timestamptz IS NOT DISTINCT FROM %s", tableName, instant1La)))
                .matches("VALUES " + instant1Utc);
        assertThat(query(format("SELECT * from %s WHERE _timestamptz IS NOT DISTINCT FROM %s", tableName, instant2Utc)))
                .matches("VALUES " + instant2Utc);
        assertThat(query(format("SELECT * from %s WHERE _timestamptz IS NOT DISTINCT FROM %s", tableName, instant2La)))
                .matches("VALUES " + instant2Utc);
        assertThat(query(format("SELECT * from %s WHERE _timestamptz IS NOT DISTINCT FROM %s", tableName, instant3Utc)))
                .matches("VALUES " + instant3Utc);
        assertThat(query(format("SELECT * from %s WHERE _timestamptz IS NOT DISTINCT FROM %s", tableName, instant3La)))
                .matches("VALUES " + instant3Utc);
        assertThat(query(format("SELECT * from %s WHERE _timestamptz IS NOT DISTINCT FROM %s", tableName, instant4Utc)))
                .matches("VALUES " + instant4Utc);

        if (partitioned) {
            assertThat(query(format("SELECT record_count, file_count, partition._timestamptz FROM \"%s$partitions\"", tableName)))
                    .matches(format(
                            "VALUES (BIGINT '1', BIGINT '1', %s), (BIGINT '1', BIGINT '1', %s), (BIGINT '1', BIGINT '1', %s), (BIGINT '1', BIGINT '1', %s)",
                            instant1Utc,
                            instant2Utc,
                            instant3Utc,
                            instant4Utc));
        }
        else {
            if (format != AVRO) {
                assertThat(query(format("SELECT record_count, file_count, data._timestamptz FROM \"%s$partitions\"", tableName)))
                        .matches(format(
                                "VALUES (BIGINT '4', BIGINT '4', CAST(ROW(%s, %s, 0, NULL) AS row(min timestamp(6) with time zone, max timestamp(6) with time zone, null_count bigint, nan_count bigint)))",
                                format == ORC ? "TIMESTAMP '1969-12-01 05:06:07.234000 UTC'" : instant4Utc,
                                format == ORC ? "TIMESTAMP '2021-10-31 00:30:00.007999 UTC'" : instant3Utc));
            }
            else {
                assertThat(query(format("SELECT record_count, file_count, data._timestamptz FROM \"%s$partitions\"", tableName)))
                        .skippingTypesCheck()
                        .matches("VALUES (BIGINT '4', BIGINT '4', CAST(NULL AS row(min timestamp(6) with time zone, max timestamp(6) with time zone, null_count bigint, nan_count bigint)))");
            }
        }

        if (partitioned) {
            // show stats
            assertThat(query("SHOW STATS FOR " + tableName))
                    .skippingTypesCheck()
                    .matches("VALUES " +
                            "('_timestamptz', NULL, 4e0, 0e0, NULL, '1969-12-01 05:06:07.234 UTC', '2021-10-31 00:30:00.007 UTC'), " +
                            "(NULL, NULL, NULL, NULL, 4e0, NULL, NULL)");
        }
        else {
            // show stats
            if (format != AVRO) {
                assertThat(query("SHOW STATS FOR " + tableName))
                        .skippingTypesCheck()
                        .matches("VALUES " +
                                "('_timestamptz', NULL, 4e0, 0e0, NULL, '1969-12-01 05:06:07.234 UTC', '2021-10-31 00:30:00.007 UTC'), " +
                                "(NULL, NULL, NULL, NULL, 4e0, NULL, NULL)");
            }
            else {
                assertThat(query("SHOW STATS FOR " + tableName))
                        .skippingTypesCheck()
                        .matches("VALUES " +
                                "('_timestamptz', NULL, 4e0, 0e0, NULL, NULL, NULL), " +
                                "(NULL, NULL, NULL, NULL, 4e0, NULL, NULL)");
            }
        }

        if (partitioned) {
            // show stats with predicate
            assertThat(query("SHOW STATS FOR (SELECT * FROM " + tableName + " WHERE _timestamptz = " + instant1La + ")"))
                    .skippingTypesCheck()
                    .matches("VALUES " +
                            // TODO (https://github.com/trinodb/trino/issues/9716) the min/max values are off by 1 millisecond
                            "('_timestamptz', NULL, 1e0, 0e0, NULL, '2021-10-31 00:30:00.005 UTC', '2021-10-31 00:30:00.005 UTC'), " +
                            "(NULL, NULL, NULL, NULL, 1e0, NULL, NULL)");
        }
        else {
            // show stats with predicate
            assertThat(query("SHOW STATS FOR (SELECT * FROM " + tableName + " WHERE _timestamptz = " + instant1La + ")"))
                    .skippingTypesCheck()
                    .matches("VALUES " +
                            "('_timestamptz', null, 1e0, 0e0, NULL, '2021-10-31 00:30:00.005 UTC', '2021-10-31 00:30:00.005 UTC'), " +
                            "(NULL, NULL, NULL, NULL, 1e0, NULL, NULL)");
        }

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testUuid()
    {
        testSelectOrPartitionedByUuid(false);
    }

    @Test
    public void testPartitionedByUuid()
    {
        testSelectOrPartitionedByUuid(true);
    }

    private void testSelectOrPartitionedByUuid(boolean partitioned)
    {
        String tableName = format("test_%s_by_uuid", partitioned ? "partitioned" : "selected");
        String partitioning = partitioned ? "WITH (partitioning = ARRAY['x'])" : "";
        assertUpdate(format("DROP TABLE IF EXISTS %s", tableName));
        assertUpdate(format("CREATE TABLE %s (x uuid, y bigint) %s", tableName, partitioning));

        assertUpdate(format("INSERT INTO %s VALUES (UUID '406caec7-68b9-4778-81b2-a12ece70c8b1', 12345)", tableName), 1);
        assertQuery(format("SELECT count(*) FROM %s", tableName), "SELECT 1");
        assertQuery(format("SELECT x FROM %s", tableName), "SELECT CAST('406caec7-68b9-4778-81b2-a12ece70c8b1' AS UUID)");

        assertUpdate(format("INSERT INTO %s VALUES (UUID 'f79c3e09-677c-4bbd-a479-3f349cb785e7', 67890)", tableName), 1);
        assertUpdate(format("INSERT INTO %s VALUES (NULL, 7531)", tableName), 1);
        assertQuery(format("SELECT count(*) FROM %s", tableName), "SELECT 3");
        assertQuery(format("SELECT * FROM %s WHERE x = UUID '406caec7-68b9-4778-81b2-a12ece70c8b1'", tableName), "SELECT CAST('406caec7-68b9-4778-81b2-a12ece70c8b1' AS UUID), 12345");
        assertQuery(format("SELECT * FROM %s WHERE x = UUID 'f79c3e09-677c-4bbd-a479-3f349cb785e7'", tableName), "SELECT CAST('f79c3e09-677c-4bbd-a479-3f349cb785e7' AS UUID), 67890");
        assertQuery(
                format("SELECT * FROM %s WHERE x >= UUID '406caec7-68b9-4778-81b2-a12ece70c8b1'", tableName),
                "VALUES (CAST('f79c3e09-677c-4bbd-a479-3f349cb785e7' AS UUID), 67890), (CAST('406caec7-68b9-4778-81b2-a12ece70c8b1' AS UUID), 12345)");
        assertQuery(
                format("SELECT * FROM %s WHERE x >= UUID 'f79c3e09-677c-4bbd-a479-3f349cb785e7'", tableName),
                "SELECT CAST('f79c3e09-677c-4bbd-a479-3f349cb785e7' AS UUID), 67890");
        assertQuery(format("SELECT * FROM %s WHERE x IS NULL", tableName), "SELECT NULL, 7531");
        assertQuery(format("SELECT x FROM %s WHERE y = 12345", tableName), "SELECT CAST('406caec7-68b9-4778-81b2-a12ece70c8b1' AS UUID)");
        assertQuery(format("SELECT x FROM %s WHERE y = 67890", tableName), "SELECT CAST('f79c3e09-677c-4bbd-a479-3f349cb785e7' AS UUID)");
        assertQuery(format("SELECT x FROM %s WHERE y = 7531", tableName), "SELECT NULL");

        assertUpdate(format("INSERT INTO %s VALUES (UUID '206caec7-68b9-4778-81b2-a12ece70c8b1', 313), (UUID '906caec7-68b9-4778-81b2-a12ece70c8b1', 314)", tableName), 2);
        assertThat(query("SELECT y FROM " + tableName + " WHERE x >= UUID '206caec7-68b9-4778-81b2-a12ece70c8b1'"))
                .matches("VALUES BIGINT '12345', 67890, 313, 314");

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testNestedUuid()
    {
        assertUpdate("CREATE TABLE test_nested_uuid (int_t int, row_t row(uuid_t uuid, int_t int), map_t map(int, uuid), array_t array(uuid))");

        String uuid = "UUID '406caec7-68b9-4778-81b2-a12ece70c8b1'";
        String value = format("VALUES (2, row(%1$s, 1), map(array[1], array[%1$s]), array[%1$s, %1$s])", uuid);
        assertUpdate("INSERT INTO test_nested_uuid " + value, 1);

        assertThat(query("SELECT row_t.int_t, row_t.uuid_t FROM test_nested_uuid"))
                .matches("VALUES (1, UUID '406caec7-68b9-4778-81b2-a12ece70c8b1')");
        assertThat(query("SELECT map_t[1] FROM test_nested_uuid"))
                .matches("VALUES UUID '406caec7-68b9-4778-81b2-a12ece70c8b1'");
        assertThat(query("SELECT array_t FROM test_nested_uuid"))
                .matches("VALUES ARRAY[UUID '406caec7-68b9-4778-81b2-a12ece70c8b1', UUID '406caec7-68b9-4778-81b2-a12ece70c8b1']");

        assertQuery("SELECT row_t.int_t FROM test_nested_uuid WHERE row_t.uuid_t = UUID '406caec7-68b9-4778-81b2-a12ece70c8b1'", "VALUES 1");
        assertQuery("SELECT int_t FROM test_nested_uuid WHERE row_t.uuid_t = UUID '406caec7-68b9-4778-81b2-a12ece70c8b1'", "VALUES 2");
    }

    @Test
    public void testCreatePartitionedTable()
    {
        assertUpdate("" +
                "CREATE TABLE test_partitioned_table (" +
                "  a_boolean boolean, " +
                "  an_integer integer, " +
                "  a_bigint bigint, " +
                "  a_real real, " +
                "  a_double double, " +
                "  a_short_decimal decimal(5,2), " +
                "  a_long_decimal decimal(38,20), " +
                "  a_varchar varchar, " +
                "  a_varbinary varbinary, " +
                "  a_date date, " +
                "  a_time time(6), " +
                "  a_timestamp timestamp(6), " +
                "  a_timestamptz timestamp(6) with time zone, " +
                "  a_uuid uuid, " +
                "  a_row row(id integer, vc varchar), " +
                "  an_array array(varchar), " +
                "  a_map map(integer, varchar), " +
                "  \"a quoted, field\" varchar" +
                ") " +
                "WITH (" +
                "partitioning = ARRAY[" +
                "  'a_boolean', " +
                "  'an_integer', " +
                "  'a_bigint', " +
                "  'a_real', " +
                "  'a_double', " +
                "  'a_short_decimal', " +
                "  'a_long_decimal', " +
                "  'a_varchar', " +
                "  'a_varbinary', " +
                "  'a_date', " +
                "  'a_time', " +
                "  'a_timestamp', " +
                "  'a_timestamptz', " +
                "  'a_uuid', " +
                "  '\"a quoted, field\"' " +
                // Note: partitioning on non-primitive columns is not allowed in Iceberg
                "  ]" +
                ")");

        assertQueryReturnsEmptyResult("SELECT * FROM test_partitioned_table");

        String values = "VALUES (" +
                "true, " +
                "1, " +
                "BIGINT '1', " +
                "REAL '1.0', " +
                "DOUBLE '1.0', " +
                "CAST(1.0 AS decimal(5,2)), " +
                "CAST(11.0 AS decimal(38,20)), " +
                "VARCHAR 'onefsadfdsf', " +
                "X'000102f0feff', " +
                "DATE '2021-07-24'," +
                "TIME '02:43:57.987654', " +
                "TIMESTAMP '2021-07-24 03:43:57.987654'," +
                "TIMESTAMP '2021-07-24 04:43:57.987654 UTC', " +
                "UUID '20050910-1330-11e9-ffff-2a86e4085a59', " +
                "CAST(ROW(42, 'this is a random value') AS ROW(id int, vc varchar)), " +
                "ARRAY[VARCHAR 'uno', 'dos', 'tres'], " +
                "map(ARRAY[1,2], ARRAY['ek', VARCHAR 'one']), " +
                "VARCHAR 'tralala')";

        String nullValues = nCopies(18, "NULL").stream()
                .collect(joining(", ", "VALUES (", ")"));

        assertUpdate("INSERT INTO test_partitioned_table " + values, 1);
        assertUpdate("INSERT INTO test_partitioned_table " + nullValues, 1);

        // SELECT
        assertThat(query("SELECT * FROM test_partitioned_table"))
                .matches(values + " UNION ALL " + nullValues);

        // SELECT with predicates
        assertThat(query("SELECT * FROM test_partitioned_table WHERE " +
                "    a_boolean = true " +
                "AND an_integer = 1 " +
                "AND a_bigint = BIGINT '1' " +
                "AND a_real = REAL '1.0' " +
                "AND a_double = DOUBLE '1.0' " +
                "AND a_short_decimal = CAST(1.0 AS decimal(5,2)) " +
                "AND a_long_decimal = CAST(11.0 AS decimal(38,20)) " +
                "AND a_varchar = VARCHAR 'onefsadfdsf' " +
                "AND a_varbinary = X'000102f0feff' " +
                "AND a_date = DATE '2021-07-24' " +
                "AND a_time = TIME '02:43:57.987654' " +
                "AND a_timestamp = TIMESTAMP '2021-07-24 03:43:57.987654' " +
                "AND a_timestamptz = TIMESTAMP '2021-07-24 04:43:57.987654 UTC' " +
                "AND a_uuid = UUID '20050910-1330-11e9-ffff-2a86e4085a59' " +
                "AND a_row = CAST(ROW(42, 'this is a random value') AS ROW(id int, vc varchar)) " +
                "AND an_array = ARRAY[VARCHAR 'uno', 'dos', 'tres'] " +
                "AND a_map = map(ARRAY[1,2], ARRAY['ek', VARCHAR 'one']) " +
                "AND \"a quoted, field\" = VARCHAR 'tralala' " +
                ""))
                .matches(values);

        assertThat(query("SELECT * FROM test_partitioned_table WHERE " +
                "    a_boolean IS NULL " +
                "AND an_integer IS NULL " +
                "AND a_bigint IS NULL " +
                "AND a_real IS NULL " +
                "AND a_double IS NULL " +
                "AND a_short_decimal IS NULL " +
                "AND a_long_decimal IS NULL " +
                "AND a_varchar IS NULL " +
                "AND a_varbinary IS NULL " +
                "AND a_date IS NULL " +
                "AND a_time IS NULL " +
                "AND a_timestamp IS NULL " +
                "AND a_timestamptz IS NULL " +
                "AND a_uuid IS NULL " +
                "AND a_row IS NULL " +
                "AND an_array IS NULL " +
                "AND a_map IS NULL " +
                "AND \"a quoted, field\" IS NULL " +
                ""))
                .skippingTypesCheck()
                .matches(nullValues);

        // SHOW STATS
        switch (format) {
            case ORC -> {
                assertQuery("SHOW STATS FOR test_partitioned_table",
                        "VALUES " +
                                "  ('a_boolean', NULL, 1e0, 0.5, NULL, 'true', 'true'), " +
                                "  ('an_integer', NULL, 1e0, 0.5, NULL, '1', '1'), " +
                                "  ('a_bigint', NULL, 1e0, 0.5, NULL, '1', '1'), " +
                                "  ('a_real', NULL, 1e0, 0.5, NULL, '1.0', '1.0'), " +
                                "  ('a_double', NULL, 1e0, 0.5, NULL, '1.0', '1.0'), " +
                                "  ('a_short_decimal', NULL, 1e0, 0.5, NULL, '1.0', '1.0'), " +
                                "  ('a_long_decimal', NULL, 1e0, 0.5, NULL, '11.0', '11.0'), " +
                                "  ('a_varchar', NULL, 1e0, 0.5, NULL, NULL, NULL), " +
                                "  ('a_varbinary', NULL, 1e0, 0.5, NULL, NULL, NULL), " +
                                "  ('a_date', NULL, 1e0, 0.5, NULL, '2021-07-24', '2021-07-24'), " +
                                "  ('a_time', NULL, 1e0, 0.5, NULL, NULL, NULL), " +
                                "  ('a_timestamp', NULL, 1e0, 0.5, NULL, '2021-07-24 03:43:57.987654', '2021-07-24 03:43:57.987654'), " +
                                "  ('a_timestamptz', NULL, 1e0, 0.5, NULL, '2021-07-24 04:43:57.987 UTC', '2021-07-24 04:43:57.987 UTC'), " +
                                "  ('a_uuid', NULL, 1e0, 0.5, NULL, NULL, NULL), " +
                                "  ('a_row', NULL, NULL, 0.5, NULL, NULL, NULL), " +
                                "  ('an_array', NULL, NULL, 0.5, NULL, NULL, NULL), " +
                                "  ('a_map', NULL, NULL, 0.5, NULL, NULL, NULL), " +
                                "  ('a quoted, field', NULL, 1e0, 0.5, NULL, NULL, NULL), " +
                                "  (NULL, NULL, NULL, NULL, 2e0, NULL, NULL)");
            }
            case PARQUET -> {
                assertThat(query("SHOW STATS FOR test_partitioned_table"))
                        .skippingTypesCheck()
                        .matches("VALUES " +
                                "  ('a_boolean', NULL, 1e0, 0.5e0, NULL, 'true', 'true'), " +
                                "  ('an_integer', NULL, 1e0, 0.5e0, NULL, '1', '1'), " +
                                "  ('a_bigint', NULL, 1e0, 0.5e0, NULL, '1', '1'), " +
                                "  ('a_real', NULL, 1e0, 0.5e0, NULL, '1.0', '1.0'), " +
                                "  ('a_double', NULL, 1e0, 0.5e0, NULL, '1.0', '1.0'), " +
                                "  ('a_short_decimal', NULL, 1e0, 0.5e0, NULL, '1.0', '1.0'), " +
                                "  ('a_long_decimal', NULL, 1e0, 0.5e0, NULL, '11.0', '11.0'), " +
                                "  ('a_varchar', 229e0, 1e0, 0.5e0, NULL, NULL, NULL), " +
                                "  ('a_varbinary', 112e0, 1e0, 0.5e0, NULL, NULL, NULL), " +
                                "  ('a_date', NULL, 1e0, 0.5e0, NULL, '2021-07-24', '2021-07-24'), " +
                                "  ('a_time', NULL, 1e0, 0.5e0, NULL, NULL, NULL), " +
                                "  ('a_timestamp', NULL, 1e0, 0.5e0, NULL, '2021-07-24 03:43:57.987654', '2021-07-24 03:43:57.987654'), " +
                                "  ('a_timestamptz', NULL, 1e0, 0.5e0, NULL, '2021-07-24 04:43:57.987 UTC', '2021-07-24 04:43:57.987 UTC'), " +
                                "  ('a_uuid', NULL, 1e0, 0.5e0, NULL, NULL, NULL), " +
                                "  ('a_row', NULL, NULL, NULL, NULL, NULL, NULL), " +
                                "  ('an_array', NULL, NULL, NULL, NULL, NULL, NULL), " +
                                "  ('a_map', NULL, NULL, NULL, NULL, NULL, NULL), " +
                                "  ('a quoted, field', 218e0, 1e0, 0.5e0, NULL, NULL, NULL), " +
                                "  (NULL, NULL, NULL, NULL, 2e0, NULL, NULL)");
            }
            case AVRO -> {
                assertThat(query("SHOW STATS FOR test_partitioned_table"))
                        .skippingTypesCheck()
                        .matches("VALUES " +
                                "  ('a_boolean', NULL, 1e0, 0.5e0, NULL, 'true', 'true'), " +
                                "  ('an_integer', NULL, 1e0, 0.5e0, NULL, '1', '1'), " +
                                "  ('a_bigint', NULL, 1e0, 0.5e0, NULL, '1', '1'), " +
                                "  ('a_real', NULL, 1e0, 0.5e0, NULL, '1.0', '1.0'), " +
                                "  ('a_double', NULL, 1e0, 0.5e0, NULL, '1.0', '1.0'), " +
                                "  ('a_short_decimal', NULL, 1e0, 0.5e0, NULL, '1.0', '1.0'), " +
                                "  ('a_long_decimal', NULL, 1e0, 0.5e0, NULL, '11.0', '11.0'), " +
                                "  ('a_varchar', NULL, 1e0, 0.5e0, NULL, NULL, NULL), " +
                                "  ('a_varbinary', NULL, 1e0, 0.5e0, NULL, NULL, NULL), " +
                                "  ('a_date', NULL, 1e0, 0.5e0, NULL, '2021-07-24', '2021-07-24'), " +
                                "  ('a_time', NULL, 1e0, 0.5e0, NULL, NULL, NULL), " +
                                "  ('a_timestamp', NULL, 1e0, 0.5e0, NULL, '2021-07-24 03:43:57.987654', '2021-07-24 03:43:57.987654'), " +
                                "  ('a_timestamptz', NULL, 1e0, 0.5e0, NULL, '2021-07-24 04:43:57.987 UTC', '2021-07-24 04:43:57.987 UTC'), " +
                                "  ('a_uuid', NULL, 1e0, 0.5e0, NULL, NULL, NULL), " +
                                "  ('a_row', NULL, NULL, NULL, NULL, NULL, NULL), " +
                                "  ('an_array', NULL, NULL, NULL, NULL, NULL, NULL), " +
                                "  ('a_map', NULL, NULL, NULL, NULL, NULL, NULL), " +
                                "  ('a quoted, field', NULL, 1e0, 0.5e0, NULL, NULL, NULL), " +
                                "  (NULL, NULL, NULL, NULL, 2e0, NULL, NULL)");
            }
        }

        // $partitions
        String schema = getSession().getSchema().orElseThrow();
        assertThat(query("SELECT column_name FROM information_schema.columns WHERE table_schema = '" + schema + "' AND table_name = 'test_partitioned_table$partitions' "))
                .skippingTypesCheck()
                .matches("VALUES 'partition', 'record_count', 'file_count', 'total_size'");
        assertThat(query("SELECT " +
                "  record_count," +
                "  file_count, " +
                "  partition.a_boolean, " +
                "  partition.an_integer, " +
                "  partition.a_bigint, " +
                "  partition.a_real, " +
                "  partition.a_double, " +
                "  partition.a_short_decimal, " +
                "  partition.a_long_decimal, " +
                "  partition.a_varchar, " +
                "  partition.a_varbinary, " +
                "  partition.a_date, " +
                "  partition.a_time, " +
                "  partition.a_timestamp, " +
                "  partition.a_timestamptz, " +
                "  partition.a_uuid, " +
                "  partition.\"a quoted, field\" " +
                // Note: partitioning on non-primitive columns is not allowed in Iceberg
                " FROM \"test_partitioned_table$partitions\" "))
                .matches("" +
                        "VALUES (" +
                        "  BIGINT '1', " +
                        "  BIGINT '1', " +
                        "  true, " +
                        "  1, " +
                        "  BIGINT '1', " +
                        "  REAL '1.0', " +
                        "  DOUBLE '1.0', " +
                        "  CAST(1.0 AS decimal(5,2)), " +
                        "  CAST(11.0 AS decimal(38,20)), " +
                        "  VARCHAR 'onefsadfdsf', " +
                        "  X'000102f0feff', " +
                        "  DATE '2021-07-24'," +
                        "  TIME '02:43:57.987654', " +
                        "  TIMESTAMP '2021-07-24 03:43:57.987654'," +
                        "  TIMESTAMP '2021-07-24 04:43:57.987654 UTC', " +
                        "  UUID '20050910-1330-11e9-ffff-2a86e4085a59', " +
                        "  VARCHAR 'tralala' " +
                        ")" +
                        "UNION ALL " +
                        "VALUES (" +
                        "  BIGINT '1', " +
                        "  BIGINT '1', " +
                        "  NULL, " +
                        "  NULL, " +
                        "  NULL, " +
                        "  NULL, " +
                        "  NULL, " +
                        "  NULL, " +
                        "  NULL, " +
                        "  NULL, " +
                        "  NULL, " +
                        "  NULL, " +
                        "  NULL, " +
                        "  NULL, " +
                        "  NULL, " +
                        "  NULL, " +
                        "  NULL  " +
                        ")");

        assertUpdate("DROP TABLE test_partitioned_table");
    }

    @Test
    public void testCreatePartitionedTableWithNestedTypes()
    {
        assertUpdate("" +
                "CREATE TABLE test_partitioned_table_nested_type (" +
                "  _string VARCHAR" +
                ", _struct ROW(_field1 INT, _field2 VARCHAR)" +
                ", _date DATE" +
                ") " +
                "WITH (" +
                "  partitioning = ARRAY['_date']" +
                ")");

        assertUpdate("DROP TABLE test_partitioned_table_nested_type");
    }

    @Test
    public void testCreateTableWithUnsupportedNestedFieldPartitioning()
    {
        assertQueryFails(
                "CREATE TABLE test_partitioned_table_nested_field_3 (grandparent ROW(parent ROW(child VARCHAR))) WITH (partitioning = ARRAY['\"grandparent.parent\"'])",
                "\\QUnable to parse partitioning value: Cannot partition by non-primitive source field: struct<3: child: optional string>");
        assertQueryFails(
                "CREATE TABLE test_partitioned_table_nested_field_inside_array (parent ARRAY(ROW(child VARCHAR))) WITH (partitioning = ARRAY['\"parent.child\"'])",
                "\\QUnable to parse partitioning value: Invalid partition field parent: list<struct<3: child: optional string>>");
        assertQueryFails(
                "CREATE TABLE test_partitioned_table_nested_field_inside_map (parent MAP(ROW(child INTEGER), ARRAY(VARCHAR))) WITH (partitioning = ARRAY['\"parent.key.child\"'])",
                "\\QUnable to parse partitioning value: Invalid partition field parent: map<struct<4: child: optional int>, list<string>>");
        assertQueryFails(
                "CREATE TABLE test_partitioned_table_nested_field_year_transform_in_string (parent ROW(child VARCHAR)) WITH (partitioning = ARRAY['year(\"parent.child\")'])",
                "\\QUnable to parse partitioning value: Invalid source type string for transform: year");
    }

    @Test
    public void testNestedFieldPartitionedTable()
    {
        String tableName = "test_nested_field_partitioned_table_" + randomNameSuffix();
        assertQuerySucceeds("CREATE TABLE " + tableName + "(id INTEGER, name VARCHAR, parent ROW(child VARCHAR, child2 VARCHAR))" +
                " WITH (partitioning = ARRAY['id', '\"parent.child\"', '\"parent.child2\"'])");
        assertUpdate("INSERT INTO " + tableName + " VALUES (1, 'presto', ROW('a', 'b'))", 1);

        assertThat(query("SELECT id, name, parent.child, parent.child2 FROM " + tableName))
                .skippingTypesCheck()
                .matches("VALUES (1, 'presto', 'a', 'b')");

        assertUpdate("UPDATE " + tableName + " SET name = 'trino' WHERE parent.child = 'a'", 1);
        assertQuerySucceeds("DELETE FROM " + tableName);
        assertThat(query("SELECT * FROM " + tableName))
                .returnsEmptyResult();
        assertUpdate("INSERT INTO " + tableName + " VALUES (1, 'trino', ROW('a', 'b'))", 1);

        assertThat(query("SELECT id, name, parent.child, parent.child2 FROM " + tableName))
                .skippingTypesCheck()
                .matches("VALUES (1, 'trino', 'a', 'b')");

        String newTableName = "test_nested_field_partitioned_table_" + randomNameSuffix();
        assertQuerySucceeds("ALTER TABLE " + tableName + " RENAME TO " + newTableName);

        assertQuerySucceeds(withSingleWriterPerTask(getSession()), "ALTER TABLE " + newTableName + " EXECUTE OPTIMIZE");
        assertQuerySucceeds(prepareCleanUpSession(), "ALTER TABLE " + newTableName + " EXECUTE expire_snapshots(retention_threshold => '0s')");

        assertThat(query("SELECT id, name, parent.child, parent.child2 FROM " + newTableName))
                .skippingTypesCheck()
                .matches("VALUES (1, 'trino', 'a', 'b')");

        assertUpdate("DROP TABLE " + newTableName);
    }

    @Test
    public void testMultipleLevelNestedFieldPartitionedTable()
    {
        String tableName = "test_multiple_level_nested_field_partitioned_table_" + randomNameSuffix();
        assertQuerySucceeds("CREATE TABLE " + tableName + "(id INTEGER, gradparent ROW(parent ROW(child VARCHAR)))" +
                " WITH (partitioning = ARRAY['\"gradparent.parent.child\"'])");
        assertUpdate("INSERT INTO " + tableName + " VALUES (1, ROW(ROW('trino')))", 1);

        assertThat(query("SELECT id, gradparent.parent.child FROM " + tableName))
                .skippingTypesCheck()
                .matches("VALUES (1, 'trino')");

        assertUpdate("UPDATE " + tableName + " SET id = 2 WHERE gradparent.parent.child = 'trino'", 1);
        assertQuerySucceeds("DELETE FROM " + tableName);
        assertThat(query("SELECT * FROM " + tableName))
                .returnsEmptyResult();
        assertUpdate("INSERT INTO " + tableName + " VALUES (3, ROW(ROW('trino')))", 1);

        assertThat(query("SELECT id, gradparent.parent.child FROM " + tableName))
                .skippingTypesCheck()
                .matches("VALUES (3, 'trino')");

        String newTableName = "test_multiple_level_nested_field_partitioned_table_" + randomNameSuffix();
        assertQuerySucceeds("ALTER TABLE " + tableName + " RENAME TO " + newTableName);

        assertQuerySucceeds(withSingleWriterPerTask(getSession()), "ALTER TABLE " + newTableName + " EXECUTE OPTIMIZE");
        assertQuerySucceeds(prepareCleanUpSession(), "ALTER TABLE " + newTableName + " EXECUTE expire_snapshots(retention_threshold => '0s')");

        assertThat(query("SELECT id, gradparent.parent.child FROM " + newTableName))
                .skippingTypesCheck()
                .matches("VALUES (3, 'trino')");

        assertUpdate("DROP TABLE " + newTableName);
    }

    @Test
    public void testNestedFieldPartitionedTableHavingSameChildName()
    {
        String tableName = "test_nested_field_partitioned_table_having_same_child_name_" + randomNameSuffix();
        assertQuerySucceeds("CREATE TABLE " + tableName + "(id INTEGER, gradparent ROW(parent ROW(child VARCHAR)), parent ROW(child VARCHAR))" +
                " WITH (partitioning = ARRAY['\"gradparent.parent.child\"'])");
        assertUpdate("INSERT INTO " + tableName + " VALUES (1, ROW(ROW('trino')), ROW('trinodb'))", 1);

        assertThat(query("SELECT id, gradparent.parent.child, parent.child FROM " + tableName))
                .skippingTypesCheck()
                .matches("VALUES (1, 'trino', 'trinodb')");

        assertUpdate("UPDATE " + tableName + " SET id = 2 WHERE gradparent.parent.child = 'trino'", 1);
        assertQuerySucceeds("DELETE FROM " + tableName);
        assertThat(query("SELECT * FROM " + tableName))
                .returnsEmptyResult();
        assertUpdate("INSERT INTO " + tableName + " VALUES (3, ROW(ROW('trino')), ROW('trinodb'))", 1);

        assertThat(query("SELECT id, gradparent.parent.child, parent.child FROM " + tableName))
                .skippingTypesCheck()
                .matches("VALUES (3, 'trino', 'trinodb')");

        String newTableName = "test_nested_field_partitioned_table_having_same_child_name_" + randomNameSuffix();
        assertQuerySucceeds("ALTER TABLE " + tableName + " RENAME TO " + newTableName);

        assertQuerySucceeds(withSingleWriterPerTask(getSession()), "ALTER TABLE " + newTableName + " EXECUTE OPTIMIZE");
        assertQuerySucceeds(prepareCleanUpSession(), "ALTER TABLE " + newTableName + " EXECUTE expire_snapshots(retention_threshold => '0s')");

        assertThat(query("SELECT id, gradparent.parent.child, parent.child FROM " + newTableName))
                .skippingTypesCheck()
                .matches("VALUES (3, 'trino', 'trinodb')");

        assertUpdate("DROP TABLE " + newTableName);
    }

    @Test
    public void testMergeWithNestedFieldPartitionedTable()
    {
        String sourceTable = "test_merge_with_nested_field_partitioned_table_source_" + randomNameSuffix();
        String targetTable = "test_merge_with_nested_field_partitioned_table_target_" + randomNameSuffix();

        assertUpdate("CREATE TABLE " + sourceTable + " (customer VARCHAR, purchases INT, address ROW (city VARCHAR))" +
                " WITH (partitioning = ARRAY['\"address.city\"'])");
        assertUpdate(
                "INSERT INTO " + sourceTable + " (customer, purchases, address)" +
                        " VALUES ('Aaron', 6, ROW('Arches')), ('Ed', 7, ROW('Etherville')), ('Carol', 9, ROW('Centreville')), ('Dave', 11, ROW('Darbyshire'))",
                4);

        assertUpdate("CREATE TABLE " + targetTable + " (customer VARCHAR, purchases INT, address ROW (city VARCHAR))" +
                " WITH (partitioning = ARRAY['\"address.city\"'])");
        assertUpdate(
                "INSERT INTO " + targetTable + " (customer, purchases, address) " +
                        " VALUES ('Aaron', 5, ROW('Antioch')), ('Bill', 7, ROW('Buena')), ('Carol', 3, ROW('Cambridge')), ('Dave', 11, ROW('Devon'))",
                4);

        String sql = "MERGE INTO " + targetTable + " t USING " + sourceTable + " s ON (t.customer = s.customer)" +
                "    WHEN MATCHED AND s.address.city = 'Centreville' THEN DELETE" +
                "    WHEN MATCHED THEN UPDATE SET purchases = s.purchases + t.purchases" +
                "    WHEN NOT MATCHED THEN INSERT (customer, purchases, address) VALUES (s.customer, s.purchases, s.address)";

        assertUpdate(sql, 4);

        assertQuery(
                "SELECT customer, purchases, address.city FROM " + targetTable,
                "VALUES ('Aaron', 11, 'Antioch'), ('Ed', 7, 'Etherville'), ('Bill', 7, 'Buena'), ('Dave', 22, 'Devon')");

        assertUpdate("DROP TABLE " + sourceTable);
        assertUpdate("DROP TABLE " + targetTable);
    }

    @Test // regression test for https://github.com/trinodb/trino/issues/30639
    public void testMergeWithPartitionedJoinAndUnmodifiedRows()
    {
        // The join with a bucket-partitioned target is colocated with the table partitioning, so
        // the target and source AssignUniqueId nodes execute in the same stage and must not
        // assign the same id to different rows
        try (TestTable target = newTrinoTable(
                "test_merge_unique_id_target_",
                "WITH (partitioning = ARRAY['bucket(k1, 16)', 'bucket(k2, 8)']) AS " +
                        "SELECT 'a-' || CAST(i AS varchar) AS k1, 'b-' || CAST(i AS varchar) AS k2, " +
                        "'UPDATED' AS value, TIMESTAMP '2026-01-01 00:00:00.000000' AS updated_at " +
                        "FROM UNNEST(sequence(1, 20)) t(i)");
                // Every fifth source row matches a target row, so matched and unmatched rows are
                // interleaved and each AssignUniqueId driver assigns its first ids to both kinds
                TestTable source = newTrinoTable(
                        "test_merge_unique_id_source_",
                        "AS SELECT " +
                                "IF(i % 5 = 0, 'a-' || CAST(i / 5 AS varchar), 'x-' || CAST(i AS varchar)) AS k1, " +
                                "IF(i % 5 = 0, 'b-' || CAST(i / 5 AS varchar), 'y-' || CAST(i AS varchar)) AS k2, " +
                                "'DELETED' AS value, TIMESTAMP '2026-01-01 00:00:00.000000' AS updated_at " +
                                "FROM UNNEST(sequence(1, 100)) t(i)")) {
            Session session = Session.builder(getSession())
                    .setSystemProperty(JOIN_DISTRIBUTION_TYPE, "PARTITIONED")
                    .setCatalogSessionProperty(ICEBERG_CATALOG, BUCKET_EXECUTION_ENABLED, "true")
                    .build();

            // Every row is excluded by a WHEN condition, so the merge must change nothing
            // instead of failing with MERGE_TARGET_ROW_MULTIPLE_MATCHES
            assertUpdate(
                    session,
                    "MERGE INTO %s t USING %s s ".formatted(target.getName(), source.getName()) +
                            "ON t.k1 = s.k1 AND t.k2 = s.k2 " +
                            "WHEN MATCHED AND s.updated_at > t.updated_at THEN UPDATE SET value = s.value, updated_at = s.updated_at " +
                            "WHEN NOT MATCHED AND s.value <> 'DELETED' THEN INSERT (k1, k2, value, updated_at) VALUES (s.k1, s.k2, s.value, s.updated_at)",
                    0,
                    // Both AssignUniqueId nodes must be reachable from the join without crossing a
                    // remote exchange, otherwise the test no longer exercises a shared task
                    plan -> {
                        JoinNode join = (JoinNode) searchFrom(plan.getRoot()).where(JoinNode.class::isInstance).findOnlyElement();
                        assertThat(searchFrom(join)
                                .recurseOnlyWhen(planNode -> !(planNode instanceof ExchangeNode exchange && exchange.getScope() == REMOTE))
                                .where(AssignUniqueId.class::isInstance)
                                .count())
                                .isEqualTo(2);
                    });
            assertQuery("SELECT count(*) FROM " + target.getName(), "VALUES 20");
        }
    }

    @Test
    public void testSchemaEvolutionWithNestedFieldPartitioning()
    {
        String tableName = "test_schema_evolution_with_nested_field_partitioning_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " (c1 bigint, parent1 ROW(child VARCHAR), parent2 ROW(child VARCHAR)) WITH (partitioning = ARRAY['\"parent1.child\"'])");
        assertUpdate("INSERT INTO " + tableName + " VALUES (1, ROW('BLR'), ROW('BLR'))", 1);
        assertQuery("SELECT c1, parent1.child, parent2.child from " + tableName, "VALUES (1, 'BLR', 'BLR')");

        // Drop end column
        assertUpdate("ALTER TABLE " + tableName + " DROP COLUMN parent2");
        assertQuery("SELECT c1, parent1.child FROM " + tableName, "VALUES (1, 'BLR')");

        assertUpdate("ALTER TABLE " + tableName + " ADD COLUMN parent3 ROW(child VARCHAR)");
        assertUpdate("ALTER TABLE " + tableName + " ADD COLUMN parent4 ROW(child VARCHAR)");
        assertUpdate("INSERT INTO " + tableName + " VALUES (2, ROW('DEL'), ROW('DL'), ROW('IN'))", 1);
        assertQuery("SELECT c1, parent1.child, parent3.child, parent4.child FROM " + tableName, "VALUES (1, 'BLR', NULL, NULL), (2, 'DEL', 'DL', 'IN')");

        // Drop a column (parent3) from middle of table
        assertUpdate("ALTER TABLE " + tableName + " DROP COLUMN parent3");
        assertQuery("SELECT c1, parent1.child, parent4.child FROM " + tableName, "VALUES (1, 'BLR', NULL), (2, 'DEL', 'IN')");

        // Rename nested column
        assertUpdate("ALTER TABLE " + tableName + " RENAME COLUMN parent4 TO renamed_parent");

        // Rename nested partitioned column
        assertUpdate("ALTER TABLE " + tableName + " RENAME COLUMN parent1 TO renamed_partitioned_parent");

        assertQuery("SHOW COLUMNS FROM " + tableName, "VALUES " +
                "('c1', 'bigint', '', ''), " +
                "('renamed_partitioned_parent', 'row(\"child\" varchar)', '', ''), " +
                "('renamed_parent', 'row(\"child\" varchar)', '', '')");
        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testCreatePartitionedTableAs()
    {
        File tempDir = getDistributedQueryRunner().getCoordinator().getBaseDataDir().toFile();
        String tempDirPath = tempDir.toURI().toASCIIString() + randomNameSuffix();
        assertUpdate(
                "CREATE TABLE test_create_partitioned_table_as " +
                        "WITH (" +
                        "format_version = 2," +
                        "location = '" + tempDirPath + "', " +
                        "partitioning = ARRAY['ORDER_STATUS', 'Ship_Priority', 'Bucket(\"order key\",9)']" +
                        ") " +
                        "AS " +
                        "SELECT orderkey AS \"order key\", shippriority AS ship_priority, orderstatus AS order_status " +
                        "FROM tpch.tiny.orders",
                "SELECT count(*) from orders");

        assertThat(computeScalar("SHOW CREATE TABLE test_create_partitioned_table_as")).isEqualTo(format(
                """
                CREATE TABLE %s.%s.%s (
                   "order key" bigint,
                   ship_priority integer,
                   order_status varchar
                )
                WITH (
                   format = '%s',
                   format_version = 2,
                   location = '%s',
                   partitioning = ARRAY['order_status','ship_priority','bucket("order key", 9)']
                )\
                """,
                getSession().getCatalog().orElseThrow(),
                getSession().getSchema().orElseThrow(),
                "test_create_partitioned_table_as",
                format,
                tempDirPath));

        assertQuery("SELECT * from test_create_partitioned_table_as", "SELECT orderkey, shippriority, orderstatus FROM orders");

        assertUpdate("DROP TABLE test_create_partitioned_table_as");
    }

    @Test
    public void testCreatePartitionedTableWithQuotedIdentifierCasing()
    {
        testCreatePartitionedTableWithQuotedIdentifierCasing("x", "x", true);
        testCreatePartitionedTableWithQuotedIdentifierCasing("X", "x", true);
        testCreatePartitionedTableWithQuotedIdentifierCasing("\"x\"", "x", true);
        testCreatePartitionedTableWithQuotedIdentifierCasing("\"X\"", "x", true);
        testCreatePartitionedTableWithQuotedIdentifierCasing("x", "\"x\"", true);
        testCreatePartitionedTableWithQuotedIdentifierCasing("X", "\"x\"", true);
        testCreatePartitionedTableWithQuotedIdentifierCasing("\"x\"", "\"x\"", true);
        testCreatePartitionedTableWithQuotedIdentifierCasing("\"X\"", "\"x\"", true);
        testCreatePartitionedTableWithQuotedIdentifierCasing("x", "X", true);
        testCreatePartitionedTableWithQuotedIdentifierCasing("X", "X", true);
        testCreatePartitionedTableWithQuotedIdentifierCasing("\"x\"", "X", true);
        testCreatePartitionedTableWithQuotedIdentifierCasing("\"X\"", "X", true);
        testCreatePartitionedTableWithQuotedIdentifierCasing("x", "\"X\"", false);
        testCreatePartitionedTableWithQuotedIdentifierCasing("X", "\"X\"", false);
        testCreatePartitionedTableWithQuotedIdentifierCasing("\"x\"", "\"X\"", false);
        testCreatePartitionedTableWithQuotedIdentifierCasing("\"X\"", "\"X\"", false);
    }

    private void testCreatePartitionedTableWithQuotedIdentifierCasing(String columnName, String partitioningField, boolean success)
    {
        String tableName = "partitioning_" + randomNameSuffix();
        @Language("SQL") String sql = format("CREATE TABLE %s (%s bigint) WITH (partitioning = ARRAY['%s'])", tableName, columnName, partitioningField);
        if (success) {
            assertUpdate(sql);
            assertUpdate("DROP TABLE " + tableName);
        }
        else {
            assertQueryFails(sql, "Unable to parse partitioning value: .*");
        }
    }

    @Test
    public void testPartitionColumnNameConflict()
    {
        try (TestTable table = newTrinoTable("test_conflict_partition", "(ts timestamp, ts_day int) WITH (partitioning = ARRAY['day(ts)'])")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (TIMESTAMP '2021-07-24 03:43:57.987654', 1)", 1);

            assertThat(query("SELECT * FROM " + table.getName()))
                    .matches("VALUES (TIMESTAMP '2021-07-24 03:43:57.987654', 1)");
            assertThat(query("SELECT partition.ts_day_2 FROM \"" + table.getName() + "$partitions\""))
                    .matches("VALUES DATE '2021-07-24'");
        }

        try (TestTable table = newTrinoTable("test_conflict_partition", "(ts timestamp, ts_day int)")) {
            assertUpdate("ALTER TABLE " + table.getName() + " SET PROPERTIES partitioning = ARRAY['day(ts)']");
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (TIMESTAMP '2021-07-24 03:43:57.987654', 1)", 1);

            assertThat(query("SELECT * FROM " + table.getName()))
                    .matches("VALUES (TIMESTAMP '2021-07-24 03:43:57.987654', 1)");
            assertThat(query("SELECT partition.ts_day_2 FROM \"" + table.getName() + "$partitions\""))
                    .matches("VALUES DATE '2021-07-24'");
        }
    }

    @Test // regression test for https://github.com/trinodb/trino/issues/26492
    public void testAlterPartitionColumnPreservesExistingPartitions()
    {
        try (TestTable table = newTrinoTable("test_alter_partition", "(part_day timestamp, part_month timestamp, ts timestamp) WITH (partitioning = ARRAY['day(part_day)'])")) {
            assertUpdate("ALTER TABLE " + table.getName() + " SET PROPERTIES partitioning = ARRAY['day(part_day)','ts']");
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (TIMESTAMP '2021-07-24 03:43:57.987654', TIMESTAMP '2021-07-24 03:43:57.987654', TIMESTAMP '2021-09-01 03:43:57.987654')", 1);

            assertThat(query("TABLE " + table.getName()))
                    .matches("VALUES (TIMESTAMP '2021-07-24 03:43:57.987654', TIMESTAMP '2021-07-24 03:43:57.987654', TIMESTAMP '2021-09-01 03:43:57.987654')");
            assertThat(query("SELECT partition.part_day_day FROM \"" + table.getName() + "$partitions\""))
                    .matches("VALUES DATE '2021-07-24'");
            assertThat(query("SELECT partition.ts FROM \"" + table.getName() + "$partitions\""))
                    .matches("VALUES TIMESTAMP '2021-09-01 03:43:57.987654'");
            assertThat((String) computeScalar("SHOW CREATE TABLE " + table.getName()))
                    .contains("partitioning = ARRAY['day(part_day)','ts']");

            assertUpdate("ALTER TABLE " + table.getName() + " SET PROPERTIES partitioning = ARRAY['day(part_day)', 'month(part_month)']");
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (TIMESTAMP '2021-07-24 03:43:57.987654', TIMESTAMP '2021-07-24 03:43:57.987654', TIMESTAMP '2021-09-01 03:43:57.987654')", 1);
            assertThat(query("TABLE " + table.getName()))
                    .matches("VALUES (TIMESTAMP '2021-07-24 03:43:57.987654', TIMESTAMP '2021-07-24 03:43:57.987654', TIMESTAMP '2021-09-01 03:43:57.987654'), " +
                            "(TIMESTAMP '2021-07-24 03:43:57.987654', TIMESTAMP '2021-07-24 03:43:57.987654', TIMESTAMP '2021-09-01 03:43:57.987654')");
            assertThat(query("SELECT partition.part_day_day FROM \"" + table.getName() + "$partitions\""))
                    .matches("VALUES DATE '2021-07-24', DATE '2021-07-24'");
            assertThat(query("SELECT partition.ts FROM \"" + table.getName() + "$partitions\""))
                    .matches("VALUES NULL, TIMESTAMP '2021-09-01 03:43:57.987654'");
            assertThat(query("SELECT partition.part_month_month FROM \"" + table.getName() + "$partitions\""))
                    .matches("VALUES NULL, 618");
        }
    }

    @Test
    public void testSortByAllTypes()
    {
        String tableName = "test_sort_by_all_types_" + randomNameSuffix();
        assertUpdate("" +
                "CREATE TABLE " + tableName + " (" +
                "  a_boolean boolean, " +
                "  an_integer integer, " +
                "  a_bigint bigint, " +
                "  a_real real, " +
                "  a_double double, " +
                "  a_short_decimal decimal(5,2), " +
                "  a_long_decimal decimal(38,20), " +
                "  a_varchar varchar, " +
                "  a_varbinary varbinary, " +
                "  a_date date, " +
                "  a_time time(6), " +
                "  a_timestamp timestamp(6), " +
                "  a_timestamptz timestamp(6) with time zone, " +
                "  a_uuid uuid, " +
                "  a_row row(id integer, vc varchar, t time(6), ts timestamp(6), tstz timestamp(6) with time zone), " + // not sorted on, but still written to sort temp file, if any
                "  an_array array(varchar), " +
                "  a_map map(integer, varchar) " +
                ") " +
                "WITH (" +
                "sorted_by = ARRAY[" +
                "  'a_boolean', " +
                "  'an_integer', " +
                "  'a_bigint', " +
                "  'a_real', " +
                "  'a_double', " +
                "  'a_short_decimal', " +
                "  'a_long_decimal', " +
                "  'a_varchar', " +
                "  'a_varbinary', " +
                "  'a_date', " +
                "  'a_time', " +
                "  'a_timestamp', " +
                "  'a_timestamptz', " +
                "  'a_uuid'" +
                "  ]" +
                ")");
        String values = "(" +
                "true, " +
                "1, " +
                "BIGINT '2', " +
                "REAL '3.0', " +
                "DOUBLE '4.0', " +
                "DECIMAL '5.00', " +
                "CAST(DECIMAL '6.00' AS decimal(38,20)), " +
                "VARCHAR 'seven', " +
                "X'88888888', " +
                "DATE '2022-09-09', " +
                "TIME '10:10:10.000000', " +
                "TIMESTAMP '2022-11-11 11:11:11.000000', " +
                "TIMESTAMP '2022-11-11 11:11:11.000000 UTC', " +
                "UUID '12121212-1212-1212-1212-121212121212', " +
                "CAST(ROW(13, 'thirteen', TIME '10:10:10.000000', TIMESTAMP '2022-11-11 11:11:11.000000', TIMESTAMP '2022-11-11 11:11:11.000000 UTC') AS row(id integer, vc varchar, t time(6), ts timestamp(6), tstz timestamp(6) with time zone)), " +
                "ARRAY[VARCHAR 'four', 'teen'], " +
                "MAP(ARRAY[15], ARRAY[VARCHAR 'fifteen']))";
        String highValues = "(" +
                "true, " +
                "999999999, " +
                "BIGINT '999999999', " +
                "REAL '999.999', " +
                "DOUBLE '999.999', " +
                "DECIMAL '999.99', " +
                "DECIMAL '6.00', " +
                "'zzzzzzzzzzzzzz', " +
                "X'FFFFFFFF', " +
                "DATE '2099-12-31', " +
                "TIME '23:59:59.999999', " +
                "TIMESTAMP '2099-12-31 23:59:59.000000', " +
                "TIMESTAMP '2099-12-31 23:59:59.000000 UTC', " +
                "UUID 'FFFFFFFF-FFFF-FFFF-FFFF-FFFFFFFFFFFF', " +
                "CAST(ROW(999, 'zzzzzzzz', TIME '23:59:59.999999', TIMESTAMP '2099-12-31 23:59:59.000000', TIMESTAMP '2099-12-31 23:59:59.000000 UTC') AS row(id integer, vc varchar, t time(6), ts timestamp(6), tstz timestamp(6) with time zone)), " +
                "ARRAY['zzzz', 'zzzz'], " +
                "MAP(ARRAY[999], ARRAY['zzzz']))";
        String lowValues = "(" +
                "false, " +
                "0, " +
                "BIGINT '0', " +
                "REAL '0', " +
                "DOUBLE '0', " +
                "DECIMAL '0', " +
                "DECIMAL '0', " +
                "'', " +
                "X'00000000', " +
                "DATE '2000-01-01', " +
                "TIME '00:00:00.000000', " +
                "TIMESTAMP '2000-01-01 00:00:00.000000', " +
                "TIMESTAMP '2000-01-01 00:00:00.000000 UTC', " +
                "UUID '00000000-0000-0000-0000-000000000000', " +
                "CAST(ROW(0, '', TIME '00:00:00.000000', TIMESTAMP '2000-01-01 00:00:00.000000', TIMESTAMP '2000-01-01 00:00:00.000000 UTC') AS row(id integer, vc varchar, t time(6), ts timestamp(6), tstz timestamp(6) with time zone)), " +
                "ARRAY['', ''], " +
                "MAP(ARRAY[0], ARRAY['']))";

        assertUpdate("INSERT INTO " + tableName + " VALUES " + values + ", " + highValues + ", " + lowValues, 3);
        assertThat(query("TABLE " + tableName))
                .matches("VALUES " + values + ", " + highValues + ", " + lowValues);

        // Insert "large" number of rows, supposedly topping over iceberg.writer-sort-buffer-size so that temporary files are utilized by the sorting writer.
        assertUpdate(
                """
                INSERT INTO %s
                SELECT v.*
                FROM (VALUES %s, %s, %s) v
                CROSS JOIN UNNEST (sequence(1, 10_000)) a(i)
                """.formatted(tableName, values, highValues, lowValues),
                30000);

        computeActual("SELECT sort_order_id from \"" + tableName + "$files\"")
                .getOnlyColumn()
                .forEach(sortOrderId -> assertThat((Integer) sortOrderId).isEqualTo(1));

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testEmptySortedByList()
    {
        String tableName = "test_empty_sorted_by_list_" + randomNameSuffix();
        assertUpdate("" +
                "CREATE TABLE " + tableName + " (a_boolean boolean, an_integer integer) " +
                "  WITH (partitioning = ARRAY['an_integer'], sorted_by = ARRAY[])");
        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testCreateSortedTableWithQuotedIdentifierCasing()
    {
        testCreateSortedTableWithQuotedIdentifierCasing("col", "col");
        testCreateSortedTableWithQuotedIdentifierCasing("COL", "col");
        testCreateSortedTableWithQuotedIdentifierCasing("\"col\"", "col");
        testCreateSortedTableWithQuotedIdentifierCasing("\"COL\"", "col");
        testCreateSortedTableWithQuotedIdentifierCasing("col", "\"col\"");
        testCreateSortedTableWithQuotedIdentifierCasing("COL", "\"col\"");
        testCreateSortedTableWithQuotedIdentifierCasing("\"col\"", "\"col\"");
        testCreateSortedTableWithQuotedIdentifierCasing("\"COL\"", "\"col\"");
    }

    private void testCreateSortedTableWithQuotedIdentifierCasing(String columnName, String sortField)
    {
        String tableName = "test_create_sorted_table_with_quotes_" + randomNameSuffix();
        assertUpdate(format("CREATE TABLE %s (%s bigint) WITH (sorted_by = ARRAY['%s'])", tableName, columnName, sortField));
        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testCreateSortedTableWithSortTransform()
    {
        try (TestTable table = newTrinoTable(
                "test_sort_with_transform",
                "(vc VARCHAR, ts TIMESTAMP(6)) WITH (sorted_by = ARRAY[" +
                        "'bucket(vc, 3)', " +
                        "'truncate(vc, 3) DESC', " +
                        "'year(ts) ASC NULLS LAST', " +
                        "'month(ts) DESC NULLS FIRST', " +
                        "'day(ts)', " +
                        "'hour(ts)', " +
                        "'void(vc)'])")) {
            assertThat((String) computeScalar("SHOW CREATE TABLE " + table.getName()))
                    .contains("sorted_by = ARRAY['bucket(vc, 3) ASC NULLS FIRST','truncate(vc, 3) DESC NULLS LAST','year(ts) ASC NULLS LAST','month(ts) DESC NULLS FIRST','day(ts) ASC NULLS FIRST','hour(ts) ASC NULLS FIRST','void(vc) ASC NULLS FIRST']");
            assertQuery(
                    "SELECT value FROM \"" + table.getName() + "$properties\" WHERE key = 'sort-order'",
                    "VALUES 'bucket(vc, 3) ASC NULLS FIRST, truncate(vc, 3) DESC NULLS LAST, year(ts) ASC NULLS LAST, month(ts) DESC NULLS FIRST, day(ts) ASC NULLS FIRST, hour(ts) ASC NULLS FIRST, void(vc) ASC NULLS FIRST'");

            assertUpdate("ALTER TABLE " + table.getName() + " SET PROPERTIES sorted_by = ARRAY['bucket(ts, 5) DESC']");
            assertThat((String) computeScalar("SHOW CREATE TABLE " + table.getName()))
                    .contains("sorted_by = ARRAY['bucket(ts, 5) DESC NULLS LAST']");
        }

        String tableName = "test_sort_with_invalid_transform_" + randomNameSuffix();
        assertThat(query(format("CREATE TABLE %s (col TIMESTAMP(6)) WITH (sorted_by = ARRAY['date(col)'])", tableName)))
                .failure().hasMessageContaining("Unable to parse sort field: [date(col)]");
        assertThat(query(format("CREATE TABLE %s (col TIMESTAMP(6)) WITH (sorted_by = ARRAY['truncate(col, 3)'])", tableName)))
                .failure().hasMessageContaining("Invalid sorted_by definition");
    }

    @Test
    public void testSortedWritingTransformDeterminesFileOrder()
    {
        assertTransformFileOrder("x", "BIGINT", "5", "6", "5");
        assertTransformFileOrder("year(x)", "DATE", "DATE '2023-12-01'", "DATE '2024-01-01'", "DATE '2023-01-01'");
        assertTransformFileOrder("month(x) DESC", "DATE", "DATE '2024-02-01'", "DATE '2024-01-31'", "DATE '2024-02-20'");
        assertTransformFileOrder("day(x) DESC", "TIMESTAMP(6) WITH TIME ZONE", "TIMESTAMP '2024-01-02 01:00:00 UTC'", "TIMESTAMP '2024-01-01 23:00:00 UTC'", "TIMESTAMP '2024-01-02 22:00:00 UTC'");
        assertTransformFileOrder("hour(x) DESC", "TIMESTAMP(6)", "TIMESTAMP '2024-01-01 10:05:00'", "TIMESTAMP '2024-01-01 09:55:00'", "TIMESTAMP '2024-01-01 10:50:00'");
        assertTransformFileOrder("bucket(x, 2)", "BIGINT", "10", "5", "4");
        assertTransformFileOrder("truncate(x, 10) DESC", "BIGINT", "21", "5", "25");
        assertTransformFileOrder("truncate(x, 2) DESC", "VARCHAR", "'ab1'", "'aa9'", "'ab9'");
        assertTransformFileOrder("truncate(\"x.name\", 2) DESC", "ROW(name VARCHAR)", "ROW('ab1')", "ROW('aa9')", "ROW('ab9')");
        assertTransformFileOrder("year(x) DESC', 'month(x) DESC", "DATE", "DATE '2024-03-05'", "DATE '2024-02-28'", "DATE '2024-03-20'");
    }

    // Rows 1 and 3 share the sort key, so the expected order differs from insertion order and, under a transform, from value order
    private void assertTransformFileOrder(String transform, String type, String first, String second, String third)
    {
        try (TestTable table = newTrinoTable("test_sort_transform_order", "(id INTEGER, x " + type + ") WITH (sorted_by = ARRAY['" + transform + "', 'id'])")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (1, " + first + "), (2, " + second + "), (3, " + third + ")", 3);
            assertThat(computeScalar("SELECT count(*) FROM \"" + table.getName() + "$files\"")).isEqualTo(1L);
            assertThat(computeActual("SELECT id FROM " + table.getName()).getOnlyColumn().toList()).containsExactly(1, 3, 2);
        }
    }

    @Test
    public void testSortOrderChange()
    {
        try (TestTable table = newTrinoTable(
                "test_sort_order_change",
                "WITH (sorted_by = ARRAY['comment']) AS SELECT * FROM nation WITH NO DATA")) {
            assertUpdate("INSERT INTO " + table.getName() + " SELECT * FROM nation", 25);
            Set<String> sortedByComment = new HashSet<>();
            computeActual("SELECT file_path from \"" + table.getName() + "$files\"").getOnlyColumnAsSet()
                    .forEach(fileName -> sortedByComment.add((String) fileName));

            assertUpdate("ALTER TABLE " + table.getName() + " SET PROPERTIES sorted_by = ARRAY['name']");
            assertUpdate("INSERT INTO " + table.getName() + " SELECT * FROM nation", 25);

            for (MaterializedRow row : computeActual("SELECT file_path, sort_order_id from \"" + table.getName() + "$files\"").getMaterializedRows()) {
                String path = (String) row.getField(0);
                int sortOrderId = (Integer) row.getField(1);
                if (sortedByComment.contains(path)) {
                    assertThat(isFileSorted(path, "comment")).isTrue();
                    assertThat(sortOrderId).isEqualTo(1);
                }
                else {
                    assertThat(isFileSorted(path, "name")).isTrue();
                    assertThat(sortOrderId).isEqualTo(2);
                }
            }
            assertQuery("SELECT * FROM " + table.getName(), "SELECT * FROM nation UNION ALL SELECT * FROM nation");
        }
    }

    @Test
    public void testSortedByNestedField()
    {
        Session withSmallRowGroups = withSmallRowGroups(getSession());

        // Verify 1-level nesting
        try (TestTable table = newTrinoTable(
                "test_sorted_by_nested_field",
                "(id INT, row_t ROW(other VARCHAR, name VARCHAR)) WITH (format = '" + format.name() + "', sorted_by = ARRAY[ '\"row_t.name\"' ])")) {
            assertUpdate(
                    withSmallRowGroups,
                    // other field contains reverse-ordered values to ensure the sort check targets the correct (name) field
                    "INSERT INTO " + table.getName() + "(id, row_t) " +
                            "SELECT id, ROW(CONCAT('r', LPAD(CAST(501 - id AS VARCHAR), 3, '0')), CONCAT('v', LPAD(CAST(id AS VARCHAR), 3, '0'))) " +
                            "FROM UNNEST(sequence(1, 500)) AS t(id)",
                    500);

            for (Object filePath : computeActual("SELECT file_path from \"" + table.getName() + "$files\"").getOnlyColumnAsSet()) {
                assertThat(isFileSorted((String) filePath, "row_t.name")).isTrue();
            }
            assertThat(query("SELECT id, row_t.name FROM " + table.getName()))
                    .matches("SELECT CAST(id AS integer), CONCAT('v', LPAD(CAST(id AS VARCHAR), 3, '0')) FROM UNNEST(sequence(1, 500)) AS t(id)");
        }

        // Verify 2-level nesting
        try (TestTable table = newTrinoTable(
                "test_sorted_by_deeply_nested_field",
                "(id INT, outer_t ROW(other VARCHAR, inner_t ROW(other VARCHAR, name VARCHAR))) WITH (format = '" + format.name() + "', sorted_by = ARRAY[ '\"outer_t.inner_t.name\"' ])")) {
            assertUpdate(
                    withSmallRowGroups,
                    // other fields contain reverse-ordered values to ensure the sort check targets the correct (name) field
                    "INSERT INTO " + table.getName() + "(id, outer_t) " +
                            "SELECT id, ROW(CONCAT('r', LPAD(CAST(501 - id AS VARCHAR), 3, '0')), ROW(CONCAT('r', LPAD(CAST(501 - id AS VARCHAR), 3, '0')), CONCAT('v', LPAD(CAST(id AS VARCHAR), 3, '0')))) " +
                            "FROM UNNEST(sequence(1, 500)) AS t(id)",
                    500);

            for (Object filePath : computeActual("SELECT file_path from \"" + table.getName() + "$files\"").getOnlyColumnAsSet()) {
                assertThat(isFileSorted((String) filePath, "outer_t.inner_t.name")).isTrue();
            }
            assertThat(query("SELECT id, outer_t.inner_t.name FROM " + table.getName()))
                    .matches("SELECT CAST(id AS integer), CONCAT('v', LPAD(CAST(id AS VARCHAR), 3, '0')) FROM UNNEST(sequence(1, 500)) AS t(id)");
        }

        // Verify NULL values in the sort field are handled
        try (TestTable table = newTrinoTable(
                "test_sorted_by_nested_field_with_nulls",
                "(id INT, row_t ROW(name VARCHAR)) WITH (format = '" + format.name() + "', sorted_by = ARRAY['\"row_t.name\"'])")) {
            assertUpdate(
                    withSmallRowGroups,
                    "INSERT INTO " + table.getName() + "(id, row_t) " +
                            "SELECT id, IF(id % 100 = 0, NULL, ROW(CONCAT('v', LPAD(CAST(id AS VARCHAR), 3, '0')))) " +
                            "FROM UNNEST(sequence(1, 500)) AS t(id)",
                    500);
            for (Object filePath : computeActual("SELECT file_path from \"" + table.getName() + "$files\"").getOnlyColumnAsSet()) {
                assertThat(isFileSorted((String) filePath, "row_t.name")).isTrue();
            }
            assertThat(query("SELECT count(*) FROM " + table.getName() + " WHERE row_t IS NULL"))
                    .matches("VALUES BIGINT '5'");
            assertThat(query("SELECT count(*) FROM " + table.getName() + " WHERE row_t.name IS NOT NULL"))
                    .matches("VALUES BIGINT '495'");
        }

        // Uses tpch.tiny.lineitem (60k rows) to force spilling through temp files
        try (TestTable table = newTrinoTable(
                "test_sorted_nested_spill",
                "(orderkey BIGINT, row_t ROW(comment VARCHAR)) WITH (format = '" + format.name() + "', sorted_by = ARRAY['\"row_t.comment\"'])")) {
            assertUpdate(
                    "INSERT INTO " + table.getName() + " SELECT orderkey, ROW(comment) FROM tpch.tiny.lineitem",
                    "VALUES 60175");
            for (Object filePath : computeActual("SELECT file_path from \"" + table.getName() + "$files\"").getOnlyColumnAsSet()) {
                assertThat(isFileSorted((String) filePath, "row_t.comment")).isTrue();
            }
        }

        // Verify mixed sort key (top-level column + nested field); channel/path alignment must be correct or sort targets wrong column
        try (TestTable table = newTrinoTable(
                "test_sorted_mixed_key",
                "(id INT, row_t ROW(name VARCHAR)) WITH (format = '" + format.name() + "', sorted_by = ARRAY['id', '\"row_t.name\"'])")) {
            assertUpdate(
                    withSmallRowGroups,
                    "INSERT INTO " + table.getName() + "(id, row_t) " +
                            "SELECT id, ROW(CONCAT('v', LPAD(CAST(id AS VARCHAR), 3, '0'))) " +
                            "FROM UNNEST(sequence(1, 500)) AS t(id)",
                    500);
            for (Object filePath : computeActual("SELECT file_path from \"" + table.getName() + "$files\"").getOnlyColumnAsSet()) {
                assertThat(isFileSorted((String) filePath, "row_t.name")).isTrue();
            }
        }

        // Verify nested sort on a partitioned table (opens more than one writer)
        try (TestTable table = newTrinoTable(
                "test_sorted_nested_partitioned",
                "(id INT, part VARCHAR, row_t ROW(name VARCHAR)) WITH (format = '" + format.name() + "', partitioning = ARRAY['part'], sorted_by = ARRAY['\"row_t.name\"'])")) {
            assertUpdate(
                    withSmallRowGroups,
                    "INSERT INTO " + table.getName() + "(id, part, row_t) " +
                            "SELECT id, IF(id % 2 = 0, 'even', 'odd'), ROW(CONCAT('v', LPAD(CAST(id AS VARCHAR), 3, '0'))) " +
                            "FROM UNNEST(sequence(1, 500)) AS t(id)",
                    500);
            for (Object filePath : computeActual("SELECT file_path from \"" + table.getName() + "$files\"").getOnlyColumnAsSet()) {
                assertThat(isFileSorted((String) filePath, "row_t.name")).isTrue();
            }
        }

        // Verify ALTER TABLE SET PROPERTIES and OPTIMIZE with nested sort field
        try (TestTable table = newTrinoTable(
                "test_sorted_nested_optimize",
                "(id INT, row_t ROW(name VARCHAR)) WITH (format = '" + format.name() + "')")) {
            assertUpdate("INSERT INTO " + table.getName() + "(id, row_t) VALUES (1, ROW('b')), (2, ROW('a'))", 2);
            assertUpdate("INSERT INTO " + table.getName() + "(id, row_t) VALUES (3, ROW('d')), (4, ROW('c'))", 2);
            assertUpdate("ALTER TABLE " + table.getName() + " SET PROPERTIES sorted_by = ARRAY['\"row_t.name\"']");
            assertUpdate(withSingleWriterPerTask(getSession()), "ALTER TABLE " + table.getName() + " EXECUTE optimize");
            for (MaterializedRow row : computeActual("SELECT file_path, sort_order_id from \"" + table.getName() + "$files\"").getMaterializedRows()) {
                assertThat(isFileSorted((String) row.getField(0), "row_t.name")).isTrue();
                assertThat((Integer) row.getField(1)).isEqualTo(1);
            }
            assertQuery("SELECT id FROM " + table.getName() + " ORDER BY row_t.name", "VALUES 2, 1, 4, 3");
        }
    }

    @Test
    public void testSortingDisabled()
    {
        Session withSortingDisabled = Session.builder(getSession())
                .setCatalogSessionProperty(ICEBERG_CATALOG, "sorted_writing_enabled", "false")
                .build();
        try (TestTable table = newTrinoTable(
                "test_sorting_disabled",
                "WITH (sorted_by = ARRAY['comment']) AS SELECT * FROM nation WITH NO DATA")) {
            assertUpdate(withSortingDisabled, "INSERT INTO " + table.getName() + " SELECT * FROM nation", 25);
            for (MaterializedRow row : computeActual("SELECT file_path, sort_order_id from \"" + table.getName() + "$files\"").getMaterializedRows()) {
                assertThat(isFileSorted((String) row.getField(0), "comment")).isFalse();
                assertThat(((Integer) row.getField(1))).isEqualTo(0);
            }
            assertQuery("SELECT * FROM " + table.getName(), "SELECT * FROM nation");
        }
    }

    @Test
    public void testOptimizeWithSortOrder()
    {
        try (TestTable table = newTrinoTable(
                "test_optimize_with_sort_order",
                "WITH (sorted_by = ARRAY['comment']) AS SELECT * FROM nation WITH NO DATA")) {
            assertUpdate("INSERT INTO " + table.getName() + " SELECT * FROM nation WHERE nationkey < 10", 10);
            assertUpdate("INSERT INTO " + table.getName() + " SELECT * FROM nation WHERE nationkey >= 10 AND nationkey < 20", 10);
            assertUpdate("INSERT INTO " + table.getName() + " SELECT * FROM nation WHERE nationkey >= 20", 5);
            assertUpdate("ALTER TABLE " + table.getName() + " SET PROPERTIES sorted_by = ARRAY['comment']");
            // For optimize we need to set task_min_writer_count to 1, otherwise it will create more than one file.
            assertUpdate(withSingleWriterPerTask(getSession()), "ALTER TABLE " + table.getName() + " EXECUTE optimize");

            for (MaterializedRow row : computeActual("SELECT file_path, sort_order_id from \"" + table.getName() + "$files\"").getMaterializedRows()) {
                assertThat(isFileSorted((String) row.getField(0), "comment")).isTrue();
                assertThat(((Integer) row.getField(1))).isEqualTo(1);
            }
            assertQuery("SELECT * FROM " + table.getName(), "SELECT * FROM nation");
        }
    }

    @Test
    public void testOptimizeWithSameSortOrder()
    {
        try (TestTable table = newTrinoTable(
                "test_optimize_with_same_sort_order",
                "AS SELECT * FROM nation WITH NO DATA")) {
            assertUpdate("INSERT INTO " + table.getName() + " SELECT * FROM nation WHERE nationkey < 10", 10);
            assertUpdate("INSERT INTO " + table.getName() + " SELECT * FROM nation WHERE nationkey >= 10 AND nationkey < 20", 10);
            assertUpdate("INSERT INTO " + table.getName() + " SELECT * FROM nation WHERE nationkey >= 20", 5);
            assertUpdate("ALTER TABLE " + table.getName() + " SET PROPERTIES sorted_by = ARRAY['comment']");

            assertUpdate(withSingleWriterPerTask(getSession()), "ALTER TABLE " + table.getName() + " EXECUTE optimize (sorted_by => ARRAY['comment'])");

            for (MaterializedRow row : computeActual("SELECT file_path, sort_order_id from \"" + table.getName() + "$files\"").getMaterializedRows()) {
                assertThat(isFileSorted((String) row.getField(0), "comment")).isTrue();
                assertThat(((Integer) row.getField(1))).isEqualTo(1);
            }
            assertQuery("SELECT * FROM " + table.getName(), "SELECT * FROM nation");
        }
    }

    @Test
    public void testOptimizeWithDifferentSortOrder()
    {
        try (TestTable table = newTrinoTable(
                "test_optimize_with_different_sort_order",
                "AS SELECT * FROM nation WITH NO DATA")) {
            assertUpdate("INSERT INTO " + table.getName() + " SELECT * FROM nation WHERE nationkey < 10", 10);
            assertUpdate("INSERT INTO " + table.getName() + " SELECT * FROM nation WHERE nationkey >= 10 AND nationkey < 20", 10);
            assertUpdate("INSERT INTO " + table.getName() + " SELECT * FROM nation WHERE nationkey >= 20", 5);
            assertUpdate("ALTER TABLE " + table.getName() + " SET PROPERTIES sorted_by = ARRAY['comment']");

            assertUpdate(withSingleWriterPerTask(getSession()), "ALTER TABLE " + table.getName() + " EXECUTE optimize (sorted_by => ARRAY['name'])");

            for (MaterializedRow row : computeActual("SELECT file_path, sort_order_id from \"" + table.getName() + "$files\"").getMaterializedRows()) {
                assertThat(isFileSorted((String) row.getField(0), "name")).isTrue();
                assertThat(((Integer) row.getField(1))).isEqualTo(0);
            }
            assertQuery("SELECT * FROM " + table.getName(), "SELECT * FROM nation");
        }
    }

    @Test
    public void testOptimizeWithNewSortOrder()
    {
        try (TestTable table = newTrinoTable(
                "test_optimize_with_new_sort_order",
                "WITH (sorted_by = ARRAY['comment']) AS SELECT * FROM nation WITH NO DATA")) {
            assertUpdate("INSERT INTO " + table.getName() + " SELECT * FROM nation WHERE nationkey < 10", 10);
            assertUpdate("INSERT INTO " + table.getName() + " SELECT * FROM nation WHERE nationkey >= 10 AND nationkey < 20", 10);
            assertUpdate("INSERT INTO " + table.getName() + " SELECT * FROM nation WHERE nationkey >= 20", 5);

            assertUpdate(withSingleWriterPerTask(getSession()), "ALTER TABLE " + table.getName() + " EXECUTE optimize (sorted_by => ARRAY['name'])");

            for (MaterializedRow row : computeActual("SELECT file_path, sort_order_id from \"" + table.getName() + "$files\"").getMaterializedRows()) {
                assertThat(isFileSorted((String) row.getField(0), "name")).isTrue();
                assertThat(((Integer) row.getField(1))).isEqualTo(0);
            }
            assertQuery("SELECT * FROM " + table.getName(), "SELECT * FROM nation");
        }
    }

    @Test
    public void testOptimizeWithEmptySortOrder()
    {
        try (TestTable table = newTrinoTable(
                "test_optimize_with_empty_sort_order",
                "WITH (sorted_by = ARRAY['comment']) AS SELECT * FROM nation WITH NO DATA")) {
            assertUpdate("INSERT INTO " + table.getName() + " SELECT * FROM nation WHERE nationkey >= 20", 5);
            assertUpdate("INSERT INTO " + table.getName() + " SELECT * FROM nation WHERE nationkey < 10", 10);
            assertUpdate("INSERT INTO " + table.getName() + " SELECT * FROM nation WHERE nationkey >= 10 AND nationkey < 20", 10);

            assertUpdate(withSingleWriterPerTask(getSession()), "ALTER TABLE " + table.getName() + " EXECUTE optimize (sorted_by => ARRAY[])");

            for (MaterializedRow row : computeActual("SELECT sort_order_id from \"" + table.getName() + "$files\"").getMaterializedRows()) {
                assertThat(((Integer) row.getField(0))).isEqualTo(0);
            }
            assertQuery("SELECT * FROM " + table.getName(), "SELECT * FROM nation");
        }
    }

    @Test
    public void testOptimizeWithInvalidSortOrder()
    {
        try (TestTable table = newTrinoTable("test_optimize_with_invalid_sort_order", "AS SELECT * FROM nation WITH NO DATA")) {
            assertThat(query("ALTER TABLE " + table.getName() + " EXECUTE optimize (sorted_by => ARRAY['no_such_column'])"))
                    .failure().hasMessageContaining("Invalid sorted_by definition");
        }
    }

    @Test
    public void testUpdateWithSortOrder()
    {
        try (TestTable table = newTrinoTable(
                "test_sorted_update",
                "WITH (sorted_by = ARRAY['comment']) AS TABLE tpch.tiny.customer WITH NO DATA")) {
            assertUpdate(
                    "INSERT INTO " + table.getName() + " TABLE tpch.tiny.customer",
                    "VALUES 1500");
            assertUpdate("UPDATE " + table.getName() + " SET comment = substring(comment, 2)", 1500);
            assertQuery(
                    "SELECT custkey, name, address, nationkey, phone, acctbal, mktsegment, comment FROM " + table.getName(),
                    "SELECT custkey, name, address, nationkey, phone, acctbal, mktsegment, substring(comment, 2) FROM customer");
            for (MaterializedRow row : computeActual("SELECT file_path, sort_order_id from \"" + table.getName() + "$files\" WHERE content != 1").getMaterializedRows()) {
                assertThat(isFileSorted((String) row.getField(0), "comment")).isTrue();
                assertThat(((Integer) row.getField(1))).isEqualTo(1);
            }

            // Verify MERGE INTO maintains sort order
            assertUpdate(
                    "MERGE INTO " + table.getName() + " t USING (SELECT custkey, comment FROM tpch.tiny.customer WHERE custkey <= 1000) s " +
                            "ON t.custkey = s.custkey " +
                            "WHEN MATCHED THEN UPDATE SET comment = s.comment",
                    1000);
            for (MaterializedRow row : computeActual("SELECT file_path, sort_order_id from \"" + table.getName() + "$files\" WHERE content != 1").getMaterializedRows()) {
                assertThat(isFileSorted((String) row.getField(0), "comment")).isTrue();
                assertThat(((Integer) row.getField(1))).isEqualTo(1);
            }
        }
    }

    @Test
    public void testCreateWithSortOrder()
    {
        // Verify that CTAS with sorted_by creates sorted files
        String tableName = "test_create_with_sort_order_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " WITH (sorted_by = ARRAY['comment']) AS SELECT * FROM nation", 25);
        for (MaterializedRow row : computeActual("SELECT file_path, sort_order_id from \"" + tableName + "$files\"").getMaterializedRows()) {
            assertThat(isFileSorted((String) row.getField(0), "comment")).isTrue();
            assertThat(((Integer) row.getField(1))).isEqualTo(1);
        }
        assertQuery("SELECT * FROM " + tableName, "SELECT * FROM nation");
        assertUpdate("DROP TABLE " + tableName);
    }

    protected abstract boolean isFileSorted(String path, String sortColumnName);

    @Test
    public void testSortingOnNestedField()
    {
        String tableName = "test_sorting_on_nested_field" + randomNameSuffix();
        assertThat(query("CREATE TABLE " + tableName + " (nationkey BIGINT, row_t ROW(name VARCHAR, regionkey BIGINT, comment VARCHAR)) " +
                "WITH (sorted_by = ARRAY['row_t.comment'])"))
                .failure().hasMessageContaining("Unable to parse sort field: [row_t.comment]");
        assertThat(query("CREATE TABLE " + tableName + " (nationkey BIGINT, row_t ROW(name VARCHAR, regionkey BIGINT, comment VARCHAR)) " +
                "WITH (sorted_by = ARRAY['\"row_t\".\"comment\"'])"))
                .failure().hasMessageContaining("Unable to parse sort field: [\"row_t\".\"comment\"]");

        assertUpdate("CREATE TABLE " + tableName + " (nationkey BIGINT, row_t ROW(name VARCHAR, regionkey BIGINT, comment VARCHAR)) " +
                "WITH (sorted_by = ARRAY['\"row_t.comment\"'])");
        assertThat((String) computeScalar("SHOW CREATE TABLE " + tableName))
                .contains("sorted_by = ARRAY['\"row_t.comment\" ASC NULLS FIRST']");

        assertThat(query("ALTER TABLE " + tableName + " DROP COLUMN row_t")).failure()
                .hasMessage("Failed to drop column: Cannot find source column for sort field: identity(5) ASC NULLS FIRST");
        assertThat(query("ALTER TABLE " + tableName + " DROP COLUMN row_t.comment")).failure()
                .hasMessage("Cannot drop sort field: row_t.comment");

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testSortingOnNonStructNestedField()
    {
        String tableName = "test_non_struct_sort_" + randomNameSuffix();
        assertThat(query("CREATE TABLE " + tableName + " (arr ARRAY(VARCHAR)) WITH (sorted_by = ARRAY['\"arr.element\"'])")).failure()
                .hasMessage("Column not found: arr.element");
        assertThat(query("CREATE TABLE " + tableName + " (m MAP(VARCHAR, VARCHAR)) WITH (sorted_by = ARRAY['\"m.key\"'])")).failure()
                .hasMessage("Column not found: m.key");
        assertThat(query("CREATE TABLE " + tableName + " (m MAP(VARCHAR, VARCHAR)) WITH (sorted_by = ARRAY['\"m.value\"'])")).failure()
                .hasMessage("Column not found: m.value");
        assertThat(query("CREATE TABLE " + tableName + " (arrs ARRAY(ROW(x VARCHAR))) WITH (sorted_by = ARRAY['\"arrs.element.x\"'])")).failure()
                .hasMessage("Column not found: arrs.element.x");
    }

    @Test
    public void testDroppingSortColumn()
    {
        try (TestTable table = newTrinoTable(
                "test_dropping_sort_column",
                "WITH (sorted_by = ARRAY['comment']) AS SELECT * FROM nation WITH NO DATA")) {
            assertUpdate("INSERT INTO " + table.getName() + " SELECT * FROM nation", 25);
            assertThat(query("ALTER TABLE " + table.getName() + " DROP COLUMN comment"))
                    .failure().hasMessageContaining("Cannot drop sort field: comment");
        }
    }

    @Test
    public void testTableComments()
    {
        File tempDir = getDistributedQueryRunner().getCoordinator().getBaseDataDir().toFile();
        String tempDirPath = tempDir.toURI().toASCIIString() + randomNameSuffix();
        String createTableTemplate = "" +
                "CREATE TABLE iceberg.tpch.test_table_comments (\n" +
                "   _x bigint\n" +
                ")\n" +
                "COMMENT '%s'\n" +
                "WITH (\n" +
                format("   format = '%s',\n", format) +
                "   format_version = 2,\n" +
                format("   location = '%s'\n", tempDirPath) +
                ")";
        String createTableWithoutComment = "" +
                "CREATE TABLE iceberg.tpch.test_table_comments (\n" +
                "   _x bigint\n" +
                ")\n" +
                "WITH (\n" +
                "   format = '" + format + "',\n" +
                "   format_version = 2,\n" +
                "   location = '" + tempDirPath + "'\n" +
                ")";
        String createTableSql = format(createTableTemplate, "test table comment", format);
        assertUpdate(createTableSql);
        assertThat(computeScalar("SHOW CREATE TABLE test_table_comments")).isEqualTo(createTableSql);

        assertUpdate("COMMENT ON TABLE test_table_comments IS 'different test table comment'");
        assertThat(computeScalar("SHOW CREATE TABLE test_table_comments")).isEqualTo(format(createTableTemplate, "different test table comment", format));

        assertUpdate("COMMENT ON TABLE test_table_comments IS NULL");
        assertThat(computeScalar("SHOW CREATE TABLE test_table_comments")).isEqualTo(createTableWithoutComment);
        assertUpdate("DROP TABLE iceberg.tpch.test_table_comments");

        assertUpdate(createTableWithoutComment);
        assertThat(computeScalar("SHOW CREATE TABLE test_table_comments")).isEqualTo(createTableWithoutComment);

        assertUpdate("DROP TABLE iceberg.tpch.test_table_comments");
    }

    @Test
    public void testRollbackSnapshot()
    {
        testRollbackSnapshot("ALTER TABLE tpch.test_rollback EXECUTE rollback_to_snapshot(%s)");
        testRollbackSnapshot("ALTER TABLE tpch.test_rollback EXECUTE rollback_to_snapshot(snapshot_id => %s)");
        testRollbackSnapshot("CALL system.rollback_to_snapshot('tpch', 'test_rollback', %s)");
    }

    private void testRollbackSnapshot(String rollbackToSnapshotFormat)
    {
        assertUpdate("CREATE TABLE test_rollback (col0 INTEGER, col1 BIGINT)");
        long afterCreateTableId = getCurrentSnapshotId("test_rollback");

        assertUpdate("INSERT INTO test_rollback (col0, col1) VALUES (123, CAST(987 AS BIGINT))", 1);
        long afterFirstInsertId = getCurrentSnapshotId("test_rollback");
        assertQuery("SELECT * FROM test_rollback ORDER BY col0", "VALUES (123, CAST(987 AS BIGINT))");

        // Check that rollback_to_snapshot can be executed also when it does not do any changes
        assertUpdate(format(rollbackToSnapshotFormat, afterFirstInsertId));
        assertQuery("SELECT * FROM test_rollback ORDER BY col0", "VALUES (123, CAST(987 AS BIGINT))");

        assertUpdate("INSERT INTO test_rollback (col0, col1) VALUES (456, CAST(654 AS BIGINT))", 1);
        assertQuery("SELECT * FROM test_rollback ORDER BY col0", "VALUES (123, CAST(987 AS BIGINT)), (456, CAST(654 AS BIGINT))");

        assertUpdate(format(rollbackToSnapshotFormat, afterFirstInsertId));
        assertQuery("SELECT * FROM test_rollback ORDER BY col0", "VALUES (123, CAST(987 AS BIGINT))");

        assertUpdate(format(rollbackToSnapshotFormat, afterCreateTableId));
        assertThat((long) computeActual("SELECT COUNT(*) FROM test_rollback").getOnlyValue()).isEqualTo(0);

        assertUpdate("INSERT INTO test_rollback (col0, col1) VALUES (789, CAST(987 AS BIGINT))", 1);
        long afterSecondInsertId = getCurrentSnapshotId("test_rollback");

        // extra insert which should be dropped on rollback
        assertUpdate("INSERT INTO test_rollback (col0, col1) VALUES (999, CAST(999 AS BIGINT))", 1);

        assertUpdate(format(rollbackToSnapshotFormat, afterSecondInsertId));
        assertQuery("SELECT * FROM test_rollback ORDER BY col0", "VALUES (789, CAST(987 AS BIGINT))");

        assertUpdate("DROP TABLE test_rollback");
    }

    @Test
    void testRollbackToSnapshotWithNullArgument()
    {
        assertQueryFails("CALL system.rollback_to_snapshot(NULL, 'customer_orders', 8954597067493422955)", ".*schema cannot be null.*");
        assertQueryFails("CALL system.rollback_to_snapshot('testdb', NULL, 8954597067493422955)", ".*table cannot be null.*");
        assertQueryFails("CALL system.rollback_to_snapshot('testdb', 'customer_orders', NULL)", ".*snapshot_id cannot be null.*");
    }

    @Override
    protected String errorMessageForInsertIntoNotNullColumn(String columnName)
    {
        return "NULL value not allowed for NOT NULL column: " + columnName;
    }

    @Test
    public void testSchemaEvolution()
    {
        assertUpdate("CREATE TABLE test_schema_evolution_drop_end (col0 INTEGER, col1 INTEGER, col2 INTEGER)");
        assertUpdate("INSERT INTO test_schema_evolution_drop_end VALUES (0, 1, 2)", 1);
        assertQuery("SELECT * FROM test_schema_evolution_drop_end", "VALUES(0, 1, 2)");
        assertUpdate("ALTER TABLE test_schema_evolution_drop_end DROP COLUMN col2");
        assertQuery("SELECT * FROM test_schema_evolution_drop_end", "VALUES(0, 1)");
        assertUpdate("ALTER TABLE test_schema_evolution_drop_end ADD COLUMN col2 INTEGER");
        assertQuery("SELECT * FROM test_schema_evolution_drop_end", "VALUES(0, 1, NULL)");
        assertUpdate("INSERT INTO test_schema_evolution_drop_end VALUES (3, 4, 5)", 1);
        assertQuery("SELECT * FROM test_schema_evolution_drop_end", "VALUES(0, 1, NULL), (3, 4, 5)");
        assertUpdate("DROP TABLE test_schema_evolution_drop_end");

        assertUpdate("CREATE TABLE test_schema_evolution_drop_middle (col0 INTEGER, col1 INTEGER, col2 INTEGER)");
        assertUpdate("INSERT INTO test_schema_evolution_drop_middle VALUES (0, 1, 2)", 1);
        assertQuery("SELECT * FROM test_schema_evolution_drop_middle", "VALUES(0, 1, 2)");
        assertUpdate("ALTER TABLE test_schema_evolution_drop_middle DROP COLUMN col1");
        assertQuery("SELECT * FROM test_schema_evolution_drop_middle", "VALUES(0, 2)");
        assertUpdate("ALTER TABLE test_schema_evolution_drop_middle ADD COLUMN col1 INTEGER");
        assertUpdate("INSERT INTO test_schema_evolution_drop_middle VALUES (3, 4, 5)", 1);
        assertQuery("SELECT * FROM test_schema_evolution_drop_middle", "VALUES(0, 2, NULL), (3, 4, 5)");
        assertUpdate("DROP TABLE test_schema_evolution_drop_middle");
    }

    @Test
    @Override
    public void testDropRowFieldWhenDuplicates()
    {
        // Override because Iceberg doesn't allow duplicated field names in a row type
        assertThatThrownBy(super::testDropRowFieldWhenDuplicates)
                .hasMessage("Field name 'a' specified more than once");
    }

    @Test
    @Override // Override because ambiguous field name is disallowed in the connector
    public void testDropAmbiguousRowFieldCaseSensitivity()
    {
        assertThatThrownBy(super::testDropAmbiguousRowFieldCaseSensitivity)
                .hasMessage("Field name 'some_field' specified more than once");
    }

    @Test
    public void testDuplicatedFieldNames()
    {
        String tableName = "test_duplicated_field_names" + randomNameSuffix();

        assertQueryFails("CREATE TABLE " + tableName + "(col row(x int, \"X\" int))", "Field name 'x' specified more than once");
        assertQueryFails("CREATE TABLE " + tableName + " AS SELECT cast(NULL AS row(x int, \"X\" int)) col", "Field name 'x' specified more than once");

        assertQueryFails("CREATE TABLE " + tableName + "(col array(row(x int, \"X\" int)))", "Field name 'x' specified more than once");
        assertQueryFails("CREATE TABLE " + tableName + " AS SELECT cast(NULL AS array(row(x int, \"X\" int))) col", "Field name 'x' specified more than once");

        assertQueryFails("CREATE TABLE " + tableName + "(col map(int, row(x int, \"X\" int)))", "Field name 'x' specified more than once");
        assertQueryFails("CREATE TABLE " + tableName + " AS SELECT cast(NULL AS map(int, row(x int, \"X\" int))) col", "Field name 'x' specified more than once");

        assertQueryFails("CREATE TABLE " + tableName + "(col row(a row(x int, \"X\" int)))", "Field name 'x' specified more than once");
        assertQueryFails("CREATE TABLE " + tableName + " AS SELECT cast(NULL AS row(a row(x int, \"X\" int))) col", "Field name 'x' specified more than once");

        try (TestTable table = newTrinoTable("test_duplicated_field_names_", "(id int)")) {
            assertQueryFails("ALTER TABLE " + table.getName() + " ADD COLUMN col row(x int, \"X\" int)", ".* Field name 'x' specified more than once");

            assertUpdate("ALTER TABLE " + table.getName() + " ADD COLUMN col row(\"X\" int)");
            assertQueryFails("ALTER TABLE " + table.getName() + " ADD COLUMN col.x int", "line 1:1: Field 'x' already exists");

            assertQueryFails("ALTER TABLE " + table.getName() + " ALTER COLUMN col SET DATA TYPE row(x int, \"X\" int)", "Field name 'x' specified more than once");
        }
    }

    @Test
    public void testDropPartitionColumn()
    {
        String tableName = "test_drop_partition_column_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " (id INTEGER, name VARCHAR, age INTEGER, nested ROW(f1 integer, f2 integer)) " +
                "WITH (partitioning = ARRAY['id', 'truncate(name, 5)', 'void(age)', '\"nested.f1\"'])");
        assertQueryFails("ALTER TABLE " + tableName + " DROP COLUMN id", "Cannot drop partition field: id");
        assertQueryFails("ALTER TABLE " + tableName + " DROP COLUMN name", "Cannot drop partition field: name");
        assertQueryFails("ALTER TABLE " + tableName + " DROP COLUMN age", "Cannot drop partition field: age");
        assertQueryFails("ALTER TABLE " + tableName + " DROP COLUMN nested", "Failed to drop column.*");
        assertQueryFails("ALTER TABLE " + tableName + " DROP COLUMN nested.f1", "Cannot drop partition field: nested.f1");
        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    void testDropHiddenMetadataColumn()
    {
        try (TestTable table = newTrinoTable("test_drop_metadata_column_", "(id int, col int) WITH (partitioning = ARRAY['col'])")) {
            assertQueryFails("ALTER TABLE " + table.getName() + " DROP COLUMN \"$partition\"", "line 1:1: Cannot drop hidden column");
            assertQueryFails("ALTER TABLE " + table.getName() + " DROP COLUMN \"$path\"", "line 1:1: Cannot drop hidden column");
            assertQueryFails("ALTER TABLE " + table.getName() + " DROP COLUMN \"$file_modified_time\"", "line 1:1: Cannot drop hidden column");
            assertQueryFails("ALTER TABLE " + table.getName() + " DROP COLUMN \"$spec_id\"", "line 1:1: Cannot drop hidden column");
        }
    }

    @Test
    public void testDropColumnUsedInOlderPartitionSpecs()
    {
        String tableName = "test_drop_partition_column_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " (id INTEGER, name VARCHAR, age INTEGER) WITH (partitioning = ARRAY['id', 'truncate(name, 5)', 'void(age)'])");
        assertUpdate("ALTER TABLE " + tableName + " SET PROPERTIES partitioning = ARRAY[]");
        assertQueryFails("ALTER TABLE " + tableName + " DROP COLUMN id", "Cannot drop column which is used by an old partition spec: id");
        assertQueryFails("ALTER TABLE " + tableName + " DROP COLUMN name", "Cannot drop column which is used by an old partition spec: name");
        assertQueryFails("ALTER TABLE " + tableName + " DROP COLUMN age", "Cannot drop column which is used by an old partition spec: age");
        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testShowStatsAfterAddColumn()
    {
        assertUpdate("CREATE TABLE test_show_stats_after_add_column (col0 INTEGER, col1 INTEGER, col2 INTEGER)");
        // Insert separately to ensure the table has multiple data files
        assertUpdate("INSERT INTO test_show_stats_after_add_column VALUES (1, 2, 3)", 1);
        assertUpdate("INSERT INTO test_show_stats_after_add_column VALUES (4, 5, 6)", 1);
        assertUpdate("INSERT INTO test_show_stats_after_add_column VALUES (NULL, NULL, NULL)", 1);
        assertUpdate("INSERT INTO test_show_stats_after_add_column VALUES (7, 8, 9)", 1);

        if (format != AVRO) {
            assertThat(query("SHOW STATS FOR test_show_stats_after_add_column"))
                    .skippingTypesCheck()
                    .matches("VALUES " +
                            "  ('col0', NULL, 3e0, 25e-2, NULL, '1', '7')," +
                            "  ('col1', NULL, 3e0, 25e-2, NULL, '2', '8'), " +
                            "  ('col2', NULL, 3e0, 25e-2, NULL, '3', '9'), " +
                            "  (NULL, NULL, NULL, NULL, 4e0, NULL, NULL)");
        }
        else {
            assertThat(query("SHOW STATS FOR test_show_stats_after_add_column"))
                    .skippingTypesCheck()
                    .matches("VALUES " +
                            "  ('col0', NULL, 3e0, 0.1e0, NULL, NULL, NULL)," +
                            "  ('col1', NULL, 3e0, 0.1e0, NULL, NULL, NULL), " +
                            "  ('col2', NULL, 3e0, 0.1e0, NULL, NULL, NULL), " +
                            "  (NULL, NULL, NULL, NULL, 4e0, NULL, NULL)");
        }

        // Columns added after some data files exist will not have valid statistics because not all files have min/max/null count statistics for the new column
        assertUpdate("ALTER TABLE test_show_stats_after_add_column ADD COLUMN col3 INTEGER");
        assertUpdate("INSERT INTO test_show_stats_after_add_column VALUES (10, 11, 12, 13)", 1);
        if (format != AVRO) {
            assertThat(query("SHOW STATS FOR test_show_stats_after_add_column"))
                    .skippingTypesCheck()
                    .matches("VALUES " +
                            "  ('col0', NULL, 4e0, 2e-1, NULL, '1', '10')," +
                            "  ('col1', NULL, 4e0, 2e-1, NULL, '2', '11'), " +
                            "  ('col2', NULL, 4e0, 2e-1, NULL, '3', '12'), " +
                            "  ('col3', NULL, NULL, 0, NULL, NULL, NULL), " +
                            "  (NULL, NULL, NULL, NULL, 5e0, NULL, NULL)");
        }
        else {
            assertThat(query("SHOW STATS FOR test_show_stats_after_add_column"))
                    .skippingTypesCheck()
                    .matches("VALUES " +
                            "  ('col0', NULL, 4e0, 0.1e0, NULL, NULL, NULL)," +
                            "  ('col1', NULL, 4e0, 0.1e0, NULL, NULL, NULL), " +
                            "  ('col2', NULL, 4e0, 0.1e0, NULL, NULL, NULL), " +
                            "  ('col3', NULL, NULL, NULL, NULL, NULL, NULL), " +
                            "  (NULL, NULL, NULL, NULL, 5e0, NULL, NULL)");
        }
    }

    @Test
    public void testLargeInOnPartitionedColumns()
    {
        assertUpdate("CREATE TABLE test_in_predicate_large_set (col1 BIGINT, col2 BIGINT) WITH (partitioning = ARRAY['col2'])");
        assertUpdate("INSERT INTO test_in_predicate_large_set VALUES (1, 10)", 1L);
        assertUpdate("INSERT INTO test_in_predicate_large_set VALUES (2, 20)", 1L);

        List<String> predicates = range(0, 25_000).boxed()
                .map(Object::toString)
                .collect(toImmutableList());
        String filter = format("col2 IN (%s)", join(",", predicates));
        assertThat(query("SELECT * FROM test_in_predicate_large_set WHERE " + filter))
                .matches("TABLE test_in_predicate_large_set");

        assertUpdate("DROP TABLE test_in_predicate_large_set");
    }

    @Test
    public void testTableNameCollision()
    {
        String tableName = "test_rename_table_" + randomNameSuffix();
        String tmpName = "test_rename_table_tmp_" + randomNameSuffix();
        try {
            assertUpdate("CREATE TABLE " + tmpName + " AS SELECT 1 as a", 1);
            assertUpdate("ALTER TABLE " + tmpName + " RENAME TO " + tableName);
            assertUpdate("CREATE TABLE " + tmpName + " AS SELECT 2 as a", 1);
            assertQuery("SELECT * FROM " + tmpName, "VALUES 2");
            assertQuery("SELECT * FROM " + tableName, "VALUES 1");
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS " + tableName);
            assertUpdate("DROP TABLE IF EXISTS " + tmpName);
        }
    }

    @Test
    public void testCreateTableSucceedsOnEmptyDirectory()
    {
        File tempDir = getDistributedQueryRunner().getCoordinator().getBaseDataDir().toFile();
        String tmpName = "test_rename_table_tmp_" + randomNameSuffix();
        Path newPath = tempDir.toPath().resolve(tmpName);
        File directory = newPath.toFile();
        verify(directory.mkdirs(), "Could not make directory on filesystem");
        try {
            assertUpdate("CREATE TABLE " + tmpName + " WITH (location='" + directory + "') AS SELECT 1 as a", 1);
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS " + tmpName);
        }
    }

    @Test
    public void testCreateTableLike()
    {
        IcebergFileFormat otherFormat = (format == PARQUET) ? ORC : PARQUET;
        testCreateTableLikeForFormat(otherFormat);
    }

    private void testCreateTableLikeForFormat(IcebergFileFormat otherFormat)
    {
        File tempDir = getDistributedQueryRunner().getCoordinator().getBaseDataDir().toFile();
        String tempDirPath = tempDir.toURI().toASCIIString() + randomNameSuffix();

        // LIKE source INCLUDING PROPERTIES copies all the properties of the source table, including the `location`.
        // For this reason the source and the copied table will share the same directory.
        // This test does not drop intentionally the created tables to avoid affecting the source table or the information_schema.
        assertUpdate(format("CREATE TABLE test_create_table_like_original (col1 INTEGER, aDate DATE) WITH(format = '%s', location = '%s', partitioning = ARRAY['aDate'])", format, tempDirPath));
        assertThat(getTablePropertiesString("test_create_table_like_original")).isEqualTo(format(
                """
                WITH (
                   format = '%s',
                   format_version = %s,
                   location = '%s',
                   partitioning = ARRAY['adate']
                )""",
                format,
                formatVersion,
                tempDirPath));

        assertUpdate("CREATE TABLE test_create_table_like_copy0 (LIKE test_create_table_like_original, col2 INTEGER)");
        assertUpdate("INSERT INTO test_create_table_like_copy0 (col1, aDate, col2) VALUES (1, CAST('1950-06-28' AS DATE), 3)", 1);
        assertQuery("SELECT * from test_create_table_like_copy0", "VALUES(1, CAST('1950-06-28' AS DATE), 3)");

        assertUpdate("CREATE TABLE test_create_table_like_copy1 (LIKE test_create_table_like_original)");
        assertThat(getTablePropertiesString("test_create_table_like_copy1")).isEqualTo(format(
                """
                WITH (
                   format = '%s',
                   format_version = %s,
                   location = '%s'
                )""",
                format,
                formatVersion,
                getTableLocation("test_create_table_like_copy1")));

        assertUpdate("CREATE TABLE test_create_table_like_copy2 (LIKE test_create_table_like_original EXCLUDING PROPERTIES)");
        assertThat(getTablePropertiesString("test_create_table_like_copy2")).isEqualTo(format(
                """
                WITH (
                   format = '%s',
                   format_version = %s,
                   location = '%s'
                )""",
                format,
                formatVersion,
                getTableLocation("test_create_table_like_copy2")));
        assertUpdate("DROP TABLE test_create_table_like_copy2");

        assertQueryFails(
                "CREATE TABLE test_create_table_like_copy3 (LIKE test_create_table_like_original INCLUDING PROPERTIES)",
                "Cannot create a table on a non-empty location.*");

        assertQueryFails(format("CREATE TABLE test_create_table_like_copy4 (LIKE test_create_table_like_original INCLUDING PROPERTIES) WITH (format = '%s')", otherFormat),
                "Cannot create a table on a non-empty location.*");
    }

    private String getTablePropertiesString(String tableName)
    {
        MaterializedResult showCreateTable = computeActual("SHOW CREATE TABLE " + tableName);
        String createTable = (String) getOnlyElement(showCreateTable.getOnlyColumnAsSet());
        Matcher matcher = WITH_CLAUSE_EXTRACTOR.matcher(createTable);
        return matcher.matches() ? matcher.group(1) : null;
    }

    @Test
    public void testPredicating()
    {
        assertUpdate("CREATE TABLE test_predicating_on_real (col REAL)");
        assertUpdate("INSERT INTO test_predicating_on_real VALUES 1.2", 1);
        assertQuery("SELECT * FROM test_predicating_on_real WHERE col = 1.2", "VALUES 1.2");
        assertUpdate("DROP TABLE test_predicating_on_real");
    }

    @Test
    public void testHourTransformTimestamp()
    {
        assertUpdate("CREATE TABLE test_hour_transform_timestamp (d timestamp(6), b bigint) WITH (partitioning = ARRAY['hour(d)'])");

        @Language("SQL") String values = "VALUES " +
                "(NULL, 101)," +
                "(TIMESTAMP '1969-12-31 22:22:22.222222', 8)," +
                "(TIMESTAMP '1969-12-31 23:33:11.456789', 9)," +
                "(TIMESTAMP '1969-12-31 23:44:55.567890', 10)," +
                "(TIMESTAMP '1970-01-01 00:55:44.765432', 11)," +
                "(TIMESTAMP '2015-01-01 10:01:23.123456', 1)," +
                "(TIMESTAMP '2015-01-01 10:10:02.987654', 2)," +
                "(TIMESTAMP '2015-01-01 10:55:00.456789', 3)," +
                "(TIMESTAMP '2015-05-15 12:05:01.234567', 4)," +
                "(TIMESTAMP '2015-05-15 12:21:02.345678', 5)," +
                "(TIMESTAMP '2020-02-21 13:11:11.876543', 6)," +
                "(TIMESTAMP '2020-02-21 13:12:12.654321', 7)";
        assertUpdate("INSERT INTO test_hour_transform_timestamp " + values, 12);
        assertQuery("SELECT * FROM test_hour_transform_timestamp", values);

        @Language("SQL") String expected = "VALUES " +
                "(NULL, 1, NULL, NULL, 101, 101), " +
                "(-2, 1, TIMESTAMP '1969-12-31 22:22:22.222222', TIMESTAMP '1969-12-31 22:22:22.222222', 8, 8), " +
                "(-1, 2, TIMESTAMP '1969-12-31 23:33:11.456789', TIMESTAMP '1969-12-31 23:44:55.567890', 9, 10), " +
                "(0, 1, TIMESTAMP '1970-01-01 00:55:44.765432', TIMESTAMP '1970-01-01 00:55:44.765432', 11, 11), " +
                "(394474, 3, TIMESTAMP '2015-01-01 10:01:23.123456', TIMESTAMP '2015-01-01 10:55:00.456789', 1, 3), " +
                "(397692, 2, TIMESTAMP '2015-05-15 12:05:01.234567', TIMESTAMP '2015-05-15 12:21:02.345678', 4, 5), " +
                "(439525, 2, TIMESTAMP '2020-02-21 13:11:11.876543', TIMESTAMP '2020-02-21 13:12:12.654321', 6, 7)";
        String expectedTimestampStats = "NULL, 11e0, 0.0833333e0, NULL, '1969-12-31 22:22:22.222222', '2020-02-21 13:12:12.654321'";
        String expectedBigIntStats = "NULL, 12e0, 0e0, NULL, '1', '101'";
        if (format == ORC) {
            expected = "VALUES " +
                    "(NULL, 1, NULL, NULL, 101, 101), " +
                    "(-2, 1, TIMESTAMP '1969-12-31 22:22:22.222000', TIMESTAMP '1969-12-31 22:22:22.222999', 8, 8), " +
                    "(-1, 2, TIMESTAMP '1969-12-31 23:33:11.456000', TIMESTAMP '1969-12-31 23:44:55.567999', 9, 10), " +
                    "(0, 1, TIMESTAMP '1970-01-01 00:55:44.765000', TIMESTAMP '1970-01-01 00:55:44.765999', 11, 11), " +
                    "(394474, 3, TIMESTAMP '2015-01-01 10:01:23.123000', TIMESTAMP '2015-01-01 10:55:00.456999', 1, 3), " +
                    "(397692, 2, TIMESTAMP '2015-05-15 12:05:01.234000', TIMESTAMP '2015-05-15 12:21:02.345999', 4, 5), " +
                    "(439525, 2, TIMESTAMP '2020-02-21 13:11:11.876000', TIMESTAMP '2020-02-21 13:12:12.654999', 6, 7)";
            expectedTimestampStats = "NULL, 11e0, 0.0833333e0, NULL, '1969-12-31 22:22:22.222000', '2020-02-21 13:12:12.654999'";
        }
        else if (format == AVRO) {
            expected = "VALUES " +
                    "(NULL, 1, NULL, NULL, NULL, NULL), " +
                    "(-2, 1, NULL, NULL, NULL, NULL), " +
                    "(-1, 2, NULL, NULL, NULL, NULL), " +
                    "(0, 1, NULL, NULL, NULL, NULL), " +
                    "(394474, 3, NULL, NULL, NULL, NULL), " +
                    "(397692, 2, NULL, NULL, NULL, NULL), " +
                    "(439525, 2, NULL, NULL, NULL, NULL)";
            expectedTimestampStats = "NULL, 11e0, 0.0833333e0, NULL, NULL, NULL";
            expectedBigIntStats = "NULL, 12e0, 0e0, NULL, NULL, NULL";
        }

        assertQuery("SELECT partition.d_hour, record_count, data.d.min, data.d.max, data.b.min, data.b.max FROM \"test_hour_transform_timestamp$partitions\"", expected);

        // Exercise IcebergMetadata.applyFilter with non-empty Constraint.predicate, via non-pushdownable predicates
        assertQuery(
                "SELECT * FROM test_hour_transform_timestamp WHERE day_of_week(d) = 3 AND b % 7 = 3",
                "VALUES (TIMESTAMP '1969-12-31 23:44:55.567890', 10)");

        assertThat(query("SHOW STATS FOR test_hour_transform_timestamp"))
                .skippingTypesCheck()
                .matches("VALUES " +
                        "  ('d', " + expectedTimestampStats + "), " +
                        "  ('b', " + expectedBigIntStats + "), " +
                        "  (NULL, NULL, NULL, NULL, 12e0, NULL, NULL)");

        assertThat(query("SELECT * FROM test_hour_transform_timestamp WHERE d IS NOT NULL"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_hour_transform_timestamp WHERE d IS NULL"))
                .isFullyPushedDown();

        assertThat(query("SELECT * FROM test_hour_transform_timestamp WHERE d >= DATE '2015-05-15'"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_hour_transform_timestamp WHERE CAST(d AS date) >= DATE '2015-05-15'"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_hour_transform_timestamp WHERE CAST(d AS DATE) BETWEEN DATE '2015-05-15' AND DATE '2015-06-15'"))
                .isFullyPushedDown();

        assertThat(query("SELECT * FROM test_hour_transform_timestamp WHERE d >= TIMESTAMP '2015-05-15 12:00:00'"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_hour_transform_timestamp WHERE d BETWEEN TIMESTAMP '2015-05-15 12:00:00' AND TIMESTAMP '2015-06-15 11:59:59.999999'"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_hour_transform_timestamp WHERE d >= TIMESTAMP '2015-05-15 12:00:00.000001'"))
                .isNotFullyPushedDown(FilterNode.class);
        assertThat(query("SELECT * FROM test_hour_transform_timestamp WHERE d BETWEEN TIMESTAMP '2015-05-15 12:00:00.000001' AND TIMESTAMP '2015-06-15 11:59:59.999999'"))
                .isNotFullyPushedDown(FilterNode.class);
        assertThat(query("SELECT * FROM test_hour_transform_timestamp WHERE d BETWEEN TIMESTAMP '2015-05-15 12:00:00' AND TIMESTAMP '2015-06-15 12:00:00.00000'"))
                .isNotFullyPushedDown(FilterNode.class);

        // date()
        assertThat(query("SELECT * FROM test_hour_transform_timestamp WHERE date(d) = DATE '2015-05-15'"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_hour_transform_timestamp WHERE date(d) BETWEEN DATE '2015-05-15' AND DATE '2015-06-15'"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_hour_transform_timestamp WHERE date(d) BETWEEN TIMESTAMP '2015-05-15 12:00:00' AND TIMESTAMP '2015-06-15 12:00:00.00000'"))
                .isFullyPushedDown();

        // year()
        assertThat(query("SELECT * FROM test_hour_transform_timestamp WHERE year(d) = 2015"))
                .isFullyPushedDown();

        // date_trunc
        assertThat(query("SELECT * FROM test_hour_transform_timestamp WHERE date_trunc('hour', d) = TIMESTAMP '2015-05-15 12:00:00'"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_hour_transform_timestamp WHERE date_trunc('day', d) = DATE '2015-05-15'"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_hour_transform_timestamp WHERE date_trunc('month', d) = DATE '2015-05-01'"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_hour_transform_timestamp WHERE date_trunc('year', d) = DATE '2015-01-01'"))
                .isFullyPushedDown();

        assertUpdate("DROP TABLE test_hour_transform_timestamp");
    }

    @Test
    public void testHourTransformTimestampWithTimeZone()
    {
        assertUpdate("CREATE TABLE test_hour_transform_timestamptz (d timestamp(6) with time zone, b integer) WITH (partitioning = ARRAY['hour(d)'])");

        @Language("SQL") String values = "VALUES " +
                "(NULL, 101)," +
                "(TIMESTAMP '1969-12-31 22:22:22.222222 UTC', 8)," +
                "(TIMESTAMP '1969-12-31 23:33:11.456789 UTC', 9)," +
                "(TIMESTAMP '1969-12-31 23:44:55.567890 UTC', 10)," +
                "(TIMESTAMP '1970-01-01 00:55:44.765432 UTC', 11)," +
                "(TIMESTAMP '2015-01-01 10:01:23.123456 UTC', 1)," +
                "(TIMESTAMP '2015-01-01 10:10:02.987654 UTC', 2)," +
                "(TIMESTAMP '2015-01-01 10:55:00.456789 UTC', 3)," +
                "(TIMESTAMP '2015-05-15 12:05:01.234567 UTC', 4)," +
                "(TIMESTAMP '2015-05-15 12:21:02.345678 UTC', 5)," +
                "(TIMESTAMP '2020-02-21 13:11:11.876543 UTC', 6)," +
                "(TIMESTAMP '2020-02-21 13:12:12.654321 UTC', 7)";
        assertUpdate("INSERT INTO test_hour_transform_timestamptz " + values, 12);
        assertThat(query("SELECT * FROM test_hour_transform_timestamptz"))
                .matches(values);

        @Language("SQL") String expected = "VALUES " +
                "(NULL, BIGINT '1', NULL, NULL, 101, 101), " +
                "(-2, 1, TIMESTAMP '1969-12-31 22:22:22.222222 UTC', TIMESTAMP '1969-12-31 22:22:22.222222 UTC', 8, 8), " +
                "(-1, 2, TIMESTAMP '1969-12-31 23:33:11.456789 UTC', TIMESTAMP '1969-12-31 23:44:55.567890 UTC', 9, 10), " +
                "(0, 1, TIMESTAMP '1970-01-01 00:55:44.765432 UTC', TIMESTAMP '1970-01-01 00:55:44.765432 UTC', 11, 11), " +
                "(394474, 3, TIMESTAMP '2015-01-01 10:01:23.123456 UTC', TIMESTAMP '2015-01-01 10:55:00.456789 UTC', 1, 3), " +
                "(397692, 2, TIMESTAMP '2015-05-15 12:05:01.234567 UTC', TIMESTAMP '2015-05-15 12:21:02.345678 UTC', 4, 5), " +
                "(439525, 2, TIMESTAMP '2020-02-21 13:11:11.876543 UTC', TIMESTAMP '2020-02-21 13:12:12.654321 UTC', 6, 7)";
        String expectedTimestampStats = "NULL, 11e0, 0.0833333e0, NULL, '1969-12-31 22:22:22.222 UTC', '2020-02-21 13:12:12.654 UTC'";
        String expectedBigIntStats = "NULL, 12e0, 0e0, NULL, '1', '101'";
        if (format == ORC) {
            expected = "VALUES " +
                    "(NULL, BIGINT '1', NULL, NULL, 101, 101), " +
                    "(-2, 1, TIMESTAMP '1969-12-31 22:22:22.222000 UTC', TIMESTAMP '1969-12-31 22:22:22.222999 UTC', 8, 8), " +
                    "(-1, 2, TIMESTAMP '1969-12-31 23:33:11.456000 UTC', TIMESTAMP '1969-12-31 23:44:55.567999 UTC', 9, 10), " +
                    "(0, 1, TIMESTAMP '1970-01-01 00:55:44.765000 UTC', TIMESTAMP '1970-01-01 00:55:44.765999 UTC', 11, 11), " +
                    "(394474, 3, TIMESTAMP '2015-01-01 10:01:23.123000 UTC', TIMESTAMP '2015-01-01 10:55:00.456999 UTC', 1, 3), " +
                    "(397692, 2, TIMESTAMP '2015-05-15 12:05:01.234000 UTC', TIMESTAMP '2015-05-15 12:21:02.345999 UTC', 4, 5), " +
                    "(439525, 2, TIMESTAMP '2020-02-21 13:11:11.876000 UTC', TIMESTAMP '2020-02-21 13:12:12.654999 UTC', 6, 7)";
            expectedTimestampStats = "NULL, 11e0, 0.0833333e0, NULL, '1969-12-31 22:22:22.222 UTC', '2020-02-21 13:12:12.654 UTC'";
        }
        else if (format == AVRO) {
            expected = "VALUES " +
                    "(NULL, BIGINT '1', CAST(NULL AS timestamp(6) with time zone), CAST(NULL AS timestamp(6) with time zone), CAST(NULL AS integer), CAST(NULL AS integer)), " +
                    "(-2, 1, NULL, NULL, NULL, NULL), " +
                    "(-1, 2, NULL, NULL, NULL, NULL), " +
                    "(0, 1, NULL, NULL, NULL, NULL), " +
                    "(394474, 3, NULL, NULL, NULL, NULL), " +
                    "(397692, 2, NULL, NULL, NULL, NULL), " +
                    "(439525, 2, NULL, NULL, NULL, NULL)";
            expectedTimestampStats = "NULL, 11e0, 0.0833333e0, NULL, NULL, NULL";
            expectedBigIntStats = "NULL, 12e0, 0e0, NULL, NULL, NULL";
        }

        assertThat(query("SELECT partition.d_hour, record_count, data.d.min, data.d.max, data.b.min, data.b.max FROM \"test_hour_transform_timestamptz$partitions\""))
                .matches(expected);

        // Exercise IcebergMetadata.applyFilter with non-empty Constraint.predicate, via non-pushdownable predicates
        assertThat(query("SELECT * FROM test_hour_transform_timestamptz WHERE day_of_week(d) = 3 AND b % 7 = 3"))
                .matches("VALUES (TIMESTAMP '1969-12-31 23:44:55.567890 UTC', 10)");

        assertThat(query("SHOW STATS FOR test_hour_transform_timestamptz"))
                .skippingTypesCheck()
                .matches("VALUES " +
                        "  ('d', " + expectedTimestampStats + "), " +
                        "  ('b', " + expectedBigIntStats + "), " +
                        "  (NULL, NULL, NULL, NULL, 12e0, NULL, NULL)");

        assertThat(query("SELECT * FROM test_hour_transform_timestamptz WHERE d IS NOT NULL"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_hour_transform_timestamptz WHERE d IS NULL"))
                .isFullyPushedDown();

        assertThat(query("SELECT * FROM test_hour_transform_timestamptz WHERE d >= DATE '2015-05-15'"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_hour_transform_timestamptz WHERE CAST(d AS date) >= DATE '2015-05-15'"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_hour_transform_timestamptz WHERE CAST(d AS date) BETWEEN DATE '2015-05-15' AND DATE '2015-06-15'"))
                .isFullyPushedDown();

        assertThat(query("SELECT * FROM test_hour_transform_timestamptz WHERE d >= TIMESTAMP '2015-05-15 12:00:00 UTC'"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_hour_transform_timestamptz WHERE d >= TIMESTAMP '2015-05-15 12:00:00.000001 UTC'"))
                .isNotFullyPushedDown(FilterNode.class);

        // date()
        assertThat(query("SELECT * FROM test_hour_transform_timestamptz WHERE date(d) = DATE '2015-05-15'"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_hour_transform_timestamptz WHERE date(d) BETWEEN DATE '2015-05-15' AND DATE '2015-06-15'"))
                .isFullyPushedDown();

        // year()
        assertThat(query("SELECT * FROM test_hour_transform_timestamptz WHERE year(d) = 2015"))
                .isFullyPushedDown();

        // date_trunc
        assertThat(query("SELECT * FROM test_hour_transform_timestamptz WHERE date_trunc('hour', d) = TIMESTAMP '2015-05-15 12:00:00.000000 UTC'"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_hour_transform_timestamptz WHERE date_trunc('day', d) = TIMESTAMP '2015-05-15 00:00:00.000000 UTC'"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_hour_transform_timestamptz WHERE date_trunc('month', d) = TIMESTAMP '2015-05-01 00:00:00.000000 UTC'"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_hour_transform_timestamptz WHERE date_trunc('year', d) = TIMESTAMP '2015-01-01 00:00:00.000000 UTC'"))
                .isFullyPushedDown();

        assertUpdate("DROP TABLE test_hour_transform_timestamptz");
    }

    @Test
    public void testPartitionPredicatePushdownWithHistoricalPartitionSpecs()
    {
        // Start with a bucket transform, which cannot be used for predicate pushdown
        String tableName = "test_partition_predicate_pushdown_with_historical_partition_specs";
        assertUpdate("CREATE TABLE " + tableName + " (d TIMESTAMP(6), b INTEGER) WITH (partitioning = ARRAY['bucket(b, 3)'])");
        @Language("SQL") String selectQuery = "SELECT b FROM " + tableName + " WHERE CAST(d AS date) < DATE '2015-01-02'";

        @Language("SQL") String initialValues =
                "(TIMESTAMP '1969-12-31 22:22:22.222222', 8)," +
                        "(TIMESTAMP '1969-12-31 23:33:11.456789', 9)," +
                        "(TIMESTAMP '1969-12-31 23:44:55.567890', 10)";
        assertUpdate("INSERT INTO " + tableName + " VALUES " + initialValues, 3);
        assertThat(query(selectQuery))
                .containsAll("VALUES 8, 9, 10")
                .isNotFullyPushedDown(FilterNode.class);

        @Language("SQL") String hourTransformValues =
                "(TIMESTAMP '2015-01-01 10:01:23.123456', 1)," +
                        "(TIMESTAMP '2015-01-02 10:10:02.987654', 2)," +
                        "(TIMESTAMP '2015-01-03 10:55:00.456789', 3)";
        // While the bucket transform is still used the hour transform still cannot be used for pushdown
        assertUpdate("ALTER TABLE " + tableName + " SET PROPERTIES partitioning = ARRAY['hour(d)']");
        assertUpdate("INSERT INTO " + tableName + " VALUES " + hourTransformValues, 3);
        assertThat(query(selectQuery))
                .containsAll("VALUES 1, 8, 9, 10")
                .isNotFullyPushedDown(FilterNode.class);

        // The old partition scheme is no longer used so pushdown using the hour transform is allowed
        assertUpdate("DELETE FROM " + tableName + " WHERE year(d) = 1969", 3);
        assertUpdate("ALTER TABLE " + tableName + " EXECUTE optimize");
        assertUpdate("INSERT INTO " + tableName + " VALUES " + initialValues, 3);
        assertThat(query(selectQuery))
                .containsAll("VALUES 1, 8, 9, 10")
                .isFullyPushedDown();

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testPartitionPredicatePushdownWithNestedFieldPartitioning()
    {
        // Start with a bucket transform, which cannot be used for predicate pushdown
        String tableName = "test_partition_predicate_pushdown_with_nested_field_partitioning";
        assertUpdate("CREATE TABLE " + tableName + " (parent ROW(child1 TIMESTAMP(6), child2 INTEGER)) WITH (partitioning = ARRAY['bucket(\"parent.child2\", 3)'])");
        String selectQuery = "SELECT parent.child2 FROM " + tableName + " WHERE CAST(parent.child1 AS date) < DATE '2015-01-02'";

        String initialValues =
                "ROW(ROW(TIMESTAMP '1969-12-31 22:22:22.222222', 8))," +
                        "ROW(ROW(TIMESTAMP '1969-12-31 23:33:11.456789', 9))," +
                        "ROW(ROW(TIMESTAMP '1969-12-31 23:44:55.567890', 10))";
        assertUpdate("INSERT INTO " + tableName + " VALUES " + initialValues, 3);
        assertThat(query(selectQuery))
                .containsAll("VALUES 8, 9, 10")
                .isNotFullyPushedDown(FilterNode.class);

        String hourTransformValues =
                "ROW(ROW(TIMESTAMP '2015-01-01 10:01:23.123456', 1))," +
                        "ROW(ROW(TIMESTAMP '2015-01-02 10:10:02.987654', 2))," +
                        "ROW(ROW(TIMESTAMP '2015-01-03 10:55:00.456789', 3))";
        // While the bucket transform is still used, the hour transform cannot be used for pushdown
        assertUpdate("ALTER TABLE " + tableName + " SET PROPERTIES partitioning = ARRAY['hour(\"parent.child1\")']");
        assertUpdate("INSERT INTO " + tableName + " VALUES " + hourTransformValues, 3);
        assertThat(query(selectQuery))
                .containsAll("VALUES 1, 8, 9, 10")
                .isNotFullyPushedDown(FilterNode.class);

        // The old partition scheme is no longer used so pushdown using the hour transform is allowed
        assertUpdate("DELETE FROM " + tableName + " WHERE year(parent.child1) = 1969", 3);
        assertUpdate("ALTER TABLE " + tableName + " EXECUTE optimize");
        assertUpdate("INSERT INTO " + tableName + " VALUES " + initialValues, 3);
        assertThat(query(selectQuery))
                .containsAll("VALUES 1, 8, 9, 10")
                .isFullyPushedDown();

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testDayTransformDate()
    {
        assertUpdate("CREATE TABLE test_day_transform_date (d DATE, b BIGINT) WITH (partitioning = ARRAY['day(d)'])");

        @Language("SQL") String values = "VALUES " +
                "(NULL, 101)," +
                "(DATE '1969-01-01', 10), " +
                "(DATE '1969-12-31', 11), " +
                "(DATE '1970-01-01', 1), " +
                "(DATE '1970-03-04', 2), " +
                "(DATE '2015-01-01', 3), " +
                "(DATE '2015-01-13', 4), " +
                "(DATE '2015-01-13', 5), " +
                "(DATE '2015-05-15', 6), " +
                "(DATE '2015-05-15', 7), " +
                "(DATE '2020-02-21', 8), " +
                "(DATE '2020-02-21', 9)";
        assertUpdate("INSERT INTO test_day_transform_date " + values, 12);
        assertQuery("SELECT * FROM test_day_transform_date", values);

        String expected = "VALUES " +
                "(NULL, 1, NULL, NULL, 101, 101), " +
                "(DATE '1969-01-01', 1, DATE '1969-01-01', DATE '1969-01-01', 10, 10), " +
                "(DATE '1969-12-31', 1, DATE '1969-12-31', DATE '1969-12-31', 11, 11), " +
                "(DATE '1970-01-01', 1, DATE '1970-01-01', DATE '1970-01-01', 1, 1), " +
                "(DATE '1970-03-04', 1, DATE '1970-03-04', DATE '1970-03-04', 2, 2), " +
                "(DATE '2015-01-01', 1, DATE '2015-01-01', DATE '2015-01-01', 3, 3), " +
                "(DATE '2015-01-13', 2, DATE '2015-01-13', DATE '2015-01-13', 4, 5), " +
                "(DATE '2015-05-15', 2, DATE '2015-05-15', DATE '2015-05-15', 6, 7), " +
                "(DATE '2020-02-21', 2, DATE '2020-02-21', DATE '2020-02-21', 8, 9)";
        if (format == AVRO) {
            expected = "VALUES " +
                    "(NULL, 1, NULL, NULL, NULL, NULL), " +
                    "(DATE '1969-01-01', 1, NULL, NULL, NULL, NULL), " +
                    "(DATE '1969-12-31', 1, NULL, NULL, NULL, NULL), " +
                    "(DATE '1970-01-01', 1, NULL, NULL, NULL, NULL), " +
                    "(DATE '1970-03-04', 1, NULL, NULL, NULL, NULL), " +
                    "(DATE '2015-01-01', 1, NULL, NULL, NULL, NULL), " +
                    "(DATE '2015-01-13', 2, NULL, NULL, NULL, NULL), " +
                    "(DATE '2015-05-15', 2, NULL, NULL, NULL, NULL), " +
                    "(DATE '2020-02-21', 2, NULL, NULL, NULL, NULL)";
        }
        assertQuery(
                "SELECT partition.d_day, record_count, data.d.min, data.d.max, data.b.min, data.b.max FROM \"test_day_transform_date$partitions\"",
                expected);

        // Exercise IcebergMetadata.applyFilter with non-empty Constraint.predicate, via non-pushdownable predicates
        assertQuery(
                "SELECT * FROM test_day_transform_date WHERE day_of_week(d) = 3 AND b % 7 = 3",
                "VALUES (DATE '1969-01-01', 10)");

        String expectedTransformed = "VALUES " +
                "  ('d', NULL, 8e0, 0.0833333e0, NULL, '1969-01-01', '2020-02-21'), " +
                "  ('b', NULL, 12e0, 0e0, NULL, '1', '101'), " +
                "  (NULL, NULL, NULL, NULL, 12e0, NULL, NULL)";
        if (format == AVRO) {
            expectedTransformed = "VALUES " +
                    "  ('d', NULL, 8e0, 0.1e0, NULL, NULL, NULL), " +
                    "  ('b', NULL, 12e0, 0e0, NULL, NULL, NULL), " +
                    "  (NULL, NULL, NULL, NULL, 12e0, NULL, NULL)";
        }
        assertThat(query("SHOW STATS FOR test_day_transform_date"))
                .skippingTypesCheck()
                .matches(expectedTransformed);

        assertThat(query("SELECT * FROM test_day_transform_date WHERE d IS NOT NULL"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_day_transform_date WHERE d IS NULL"))
                .isFullyPushedDown();

        assertThat(query("SELECT * FROM test_day_transform_date WHERE d >= DATE '2015-01-13'"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_day_transform_date WHERE CAST(d AS date) >= DATE '2015-01-13'"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_day_transform_date WHERE d BETWEEN DATE '2015-01-13' AND DATE '2015-01-14'"))
                .isFullyPushedDown();

        // d comparison with TIMESTAMP can be unwrapped
        assertThat(query("SELECT * FROM test_day_transform_date WHERE d >= TIMESTAMP '2015-01-13 00:00:00'"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_day_transform_date WHERE d >= TIMESTAMP '2015-01-13 00:00:00.000001'"))
                .isFullyPushedDown();

        // date()
        assertThat(query("SELECT * FROM test_day_transform_date WHERE date(d) = DATE '2015-01-13'"))
                .isFullyPushedDown();

        // year()
        assertThat(query("SELECT * FROM test_day_transform_date WHERE year(d) = 2015"))
                .isFullyPushedDown();

        // date_trunc
        assertThat(query("SELECT * FROM test_day_transform_date WHERE date_trunc('day', d) = DATE '2015-01-13'"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_day_transform_date WHERE date_trunc('week', d) = DATE '2015-01-12'"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_day_transform_date WHERE date_trunc('month', d) = DATE '2015-01-01'"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_day_transform_date WHERE date_trunc('quarter', d) = DATE '2015-01-01'"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_day_transform_date WHERE date_trunc('year', d) = DATE '2015-01-01'"))
                .isFullyPushedDown();

        assertUpdate("DROP TABLE test_day_transform_date");
    }

    @Test
    public void testDayTransformTimestamp()
    {
        assertUpdate("CREATE TABLE test_day_transform_timestamp (d TIMESTAMP(6), b BIGINT) WITH (partitioning = ARRAY['day(d)'])");

        @Language("SQL") String values = "VALUES " +
                "(NULL, 101)," +
                "(TIMESTAMP '1969-12-25 15:13:12.876543', 8)," +
                "(TIMESTAMP '1969-12-30 18:47:33.345678', 9)," +
                "(TIMESTAMP '1969-12-31 00:00:00.000000', 10)," +
                "(TIMESTAMP '1969-12-31 05:06:07.234567', 11)," +
                "(TIMESTAMP '1970-01-01 12:03:08.456789', 12)," +
                "(TIMESTAMP '2015-01-01 10:01:23.123456', 1)," +
                "(TIMESTAMP '2015-01-01 11:10:02.987654', 2)," +
                "(TIMESTAMP '2015-01-01 12:55:00.456789', 3)," +
                "(TIMESTAMP '2015-05-15 13:05:01.234567', 4)," +
                "(TIMESTAMP '2015-05-15 14:21:02.345678', 5)," +
                "(TIMESTAMP '2020-02-21 15:11:11.876543', 6)," +
                "(TIMESTAMP '2020-02-21 16:12:12.654321', 7)";
        assertUpdate("INSERT INTO test_day_transform_timestamp " + values, 13);
        assertQuery("SELECT * FROM test_day_transform_timestamp", values);

        @Language("SQL") String expected = "VALUES " +
                "(NULL, 1, NULL, NULL, 101, 101), " +
                "(DATE '1969-12-25', 1, TIMESTAMP '1969-12-25 15:13:12.876543', TIMESTAMP '1969-12-25 15:13:12.876543', 8, 8), " +
                "(DATE '1969-12-30', 1, TIMESTAMP '1969-12-30 18:47:33.345678', TIMESTAMP '1969-12-30 18:47:33.345678', 9, 9), " +
                "(DATE '1969-12-31', 2, TIMESTAMP '1969-12-31 00:00:00.000000', TIMESTAMP '1969-12-31 05:06:07.234567', 10, 11), " +
                "(DATE '1970-01-01', 1, TIMESTAMP '1970-01-01 12:03:08.456789', TIMESTAMP '1970-01-01 12:03:08.456789', 12, 12), " +
                "(DATE '2015-01-01', 3, TIMESTAMP '2015-01-01 10:01:23.123456', TIMESTAMP '2015-01-01 12:55:00.456789', 1, 3), " +
                "(DATE '2015-05-15', 2, TIMESTAMP '2015-05-15 13:05:01.234567', TIMESTAMP '2015-05-15 14:21:02.345678', 4, 5), " +
                "(DATE '2020-02-21', 2, TIMESTAMP '2020-02-21 15:11:11.876543', TIMESTAMP '2020-02-21 16:12:12.654321', 6, 7)";
        String expectedTimestampStats = "VALUES " +
                "  ('d', NULL, 12e0, 0.0769231e0, NULL, '1969-12-25 15:13:12.876543', '2020-02-21 16:12:12.654321'), " +
                "  ('b', NULL, 13e0, 0e0, NULL, '1', '101'), " +
                "  (NULL, NULL, NULL, NULL, 13e0, NULL, NULL)";

        if (format == ORC) {
            expected = "VALUES " +
                    "(NULL, 1, NULL, NULL, 101, 101), " +
                    "(DATE '1969-12-25', 1, TIMESTAMP '1969-12-25 15:13:12.876000', TIMESTAMP '1969-12-25 15:13:12.876999', 8, 8), " +
                    "(DATE '1969-12-30', 1, TIMESTAMP '1969-12-30 18:47:33.345000', TIMESTAMP '1969-12-30 18:47:33.345999', 9, 9), " +
                    "(DATE '1969-12-31', 2, TIMESTAMP '1969-12-31 00:00:00.000000', TIMESTAMP '1969-12-31 05:06:07.234999', 10, 11), " +
                    "(DATE '1970-01-01', 1, TIMESTAMP '1970-01-01 12:03:08.456000', TIMESTAMP '1970-01-01 12:03:08.456999', 12, 12), " +
                    "(DATE '2015-01-01', 3, TIMESTAMP '2015-01-01 10:01:23.123000', TIMESTAMP '2015-01-01 12:55:00.456999', 1, 3), " +
                    "(DATE '2015-05-15', 2, TIMESTAMP '2015-05-15 13:05:01.234000', TIMESTAMP '2015-05-15 14:21:02.345999', 4, 5), " +
                    "(DATE '2020-02-21', 2, TIMESTAMP '2020-02-21 15:11:11.876000', TIMESTAMP '2020-02-21 16:12:12.654999', 6, 7)";
            expectedTimestampStats = "VALUES " +
                    "  ('d', NULL, 12e0, 0.0769231e0, NULL, '1969-12-25 15:13:12.876000', '2020-02-21 16:12:12.654999'), " +
                    "  ('b', NULL, 13e0, 0e0, NULL, '1', '101'), " +
                    "  (NULL, NULL, NULL, NULL, 13e0, NULL, NULL)";
        }
        else if (format == AVRO) {
            expected = "VALUES " +
                    "(NULL, 1, NULL, NULL, NULL, NULL), " +
                    "(DATE '1969-12-25', 1, NULL, NULL, NULL, NULL), " +
                    "(DATE '1969-12-30', 1, NULL, NULL, NULL, NULL), " +
                    "(DATE '1969-12-31', 2, NULL, NULL, NULL, NULL), " +
                    "(DATE '1970-01-01', 1, NULL, NULL, NULL, NULL), " +
                    "(DATE '2015-01-01', 3, NULL, NULL, NULL, NULL), " +
                    "(DATE '2015-05-15', 2, NULL, NULL, NULL, NULL), " +
                    "(DATE '2020-02-21', 2, NULL, NULL, NULL, NULL)";
            expectedTimestampStats = "VALUES " +
                    "  ('d', NULL, 12e0, 0.076923e0, NULL, NULL, NULL), " +
                    "  ('b', NULL, 13e0, 0e0, NULL, NULL, NULL), " +
                    "  (NULL, NULL, NULL, NULL, 13e0, NULL, NULL)";
        }

        assertQuery("SELECT partition.d_day, record_count, data.d.min, data.d.max, data.b.min, data.b.max FROM \"test_day_transform_timestamp$partitions\"", expected);

        // Exercise IcebergMetadata.applyFilter with non-empty Constraint.predicate, via non-pushdownable predicates
        assertQuery(
                "SELECT * FROM test_day_transform_timestamp WHERE day_of_week(d) = 3 AND b % 7 = 3",
                "VALUES (TIMESTAMP '1969-12-31 00:00:00.000000', 10)");

        assertThat(query("SHOW STATS FOR test_day_transform_timestamp"))
                .skippingTypesCheck()
                .matches(expectedTimestampStats);

        assertThat(query("SELECT * FROM test_day_transform_timestamp WHERE d IS NOT NULL"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_day_transform_timestamp WHERE d IS NULL"))
                .isFullyPushedDown();

        assertThat(query("SELECT * FROM test_day_transform_timestamp WHERE d >= DATE '2015-05-15'"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_day_transform_timestamp WHERE CAST(d AS date) >= DATE '2015-05-15'"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_day_transform_timestamp WHERE d BETWEEN DATE '2015-05-15' AND DATE '2015-05-16'"))
                .isNotFullyPushedDown(FilterNode.class);

        assertThat(query("SELECT * FROM test_day_transform_timestamp WHERE d >= TIMESTAMP '2015-05-15 00:00:00'"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_day_transform_timestamp WHERE d BETWEEN TIMESTAMP '2015-05-15 00:00:00' AND TIMESTAMP '2015-05-16 23:59:59.999999'"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_day_transform_timestamp WHERE d >= TIMESTAMP '2015-05-15 00:00:00.000001'"))
                .isNotFullyPushedDown(FilterNode.class);
        assertThat(query("SELECT * FROM test_day_transform_timestamp WHERE d BETWEEN TIMESTAMP '2015-05-15 00:00:00' AND TIMESTAMP '2015-05-16 00:00:00'"))
                .isNotFullyPushedDown(FilterNode.class);

        // date()
        assertThat(query("SELECT * FROM test_day_transform_timestamp WHERE date(d) = DATE '2015-05-15'"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_day_transform_timestamp WHERE date(d) BETWEEN DATE '2015-05-15' AND DATE '2015-06-15'"))
                .isFullyPushedDown();

        // year()
        assertThat(query("SELECT * FROM test_day_transform_timestamp WHERE year(d) = 2015"))
                .isFullyPushedDown();

        // date_trunc
        assertThat(query("SELECT * FROM test_day_transform_timestamp WHERE date_trunc('day', d) = DATE '2015-05-15'"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_day_transform_timestamp WHERE date_trunc('week', d) = DATE '2015-05-11'"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_day_transform_timestamp WHERE date_trunc('month', d) = DATE '2015-05-01'"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_day_transform_timestamp WHERE date_trunc('quarter', d) = DATE '2015-04-01'"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_day_transform_timestamp WHERE date_trunc('year', d) = DATE '2015-01-01'"))
                .isFullyPushedDown();

        assertUpdate("DROP TABLE test_day_transform_timestamp");
    }

    @Test
    public void testDayTransformTimestampWithTimeZone()
    {
        assertUpdate("CREATE TABLE test_day_transform_timestamptz (d timestamp(6) with time zone, b integer) WITH (partitioning = ARRAY['day(d)'])");

        String values = "VALUES " +
                "(NULL, 101)," +
                "(TIMESTAMP '1969-12-25 15:13:12.876543 UTC', 8)," +
                "(TIMESTAMP '1969-12-30 18:47:33.345678 UTC', 9)," +
                "(TIMESTAMP '1969-12-31 00:00:00.000000 UTC', 10)," +
                "(TIMESTAMP '1969-12-31 05:06:07.234567 UTC', 11)," +
                "(TIMESTAMP '1970-01-01 12:03:08.456789 UTC', 12)," +
                "(TIMESTAMP '2015-01-01 10:01:23.123456 UTC', 1)," +
                "(TIMESTAMP '2015-01-01 11:10:02.987654 UTC', 2)," +
                "(TIMESTAMP '2015-01-01 12:55:00.456789 UTC', 3)," +
                "(TIMESTAMP '2015-05-15 13:05:01.234567 UTC', 4)," +
                "(TIMESTAMP '2015-05-15 14:21:02.345678 UTC', 5)," +
                "(TIMESTAMP '2020-02-21 15:11:11.876543 UTC', 6)," +
                "(TIMESTAMP '2020-02-21 16:12:12.654321 UTC', 7)";
        assertUpdate("INSERT INTO test_day_transform_timestamptz " + values, 13);
        assertThat(query("SELECT * FROM test_day_transform_timestamptz"))
                .matches(values);

        String expected = "VALUES " +
                "(NULL, BIGINT '1', NULL, NULL, 101, 101), " +
                "(DATE '1969-12-25', 1, TIMESTAMP '1969-12-25 15:13:12.876543 UTC', TIMESTAMP '1969-12-25 15:13:12.876543 UTC', 8, 8), " +
                "(DATE '1969-12-30', 1, TIMESTAMP '1969-12-30 18:47:33.345678 UTC', TIMESTAMP '1969-12-30 18:47:33.345678 UTC', 9, 9), " +
                "(DATE '1969-12-31', 2, TIMESTAMP '1969-12-31 00:00:00.000000 UTC', TIMESTAMP '1969-12-31 05:06:07.234567 UTC', 10, 11), " +
                "(DATE '1970-01-01', 1, TIMESTAMP '1970-01-01 12:03:08.456789 UTC', TIMESTAMP '1970-01-01 12:03:08.456789 UTC', 12, 12), " +
                "(DATE '2015-01-01', 3, TIMESTAMP '2015-01-01 10:01:23.123456 UTC', TIMESTAMP '2015-01-01 12:55:00.456789 UTC', 1, 3), " +
                "(DATE '2015-05-15', 2, TIMESTAMP '2015-05-15 13:05:01.234567 UTC', TIMESTAMP '2015-05-15 14:21:02.345678 UTC', 4, 5), " +
                "(DATE '2020-02-21', 2, TIMESTAMP '2020-02-21 15:11:11.876543 UTC', TIMESTAMP '2020-02-21 16:12:12.654321 UTC', 6, 7)";
        String expectedTimestampStats = "NULL, 12e0, 0.0769231e0, NULL, '1969-12-25 15:13:12.876 UTC', '2020-02-21 16:12:12.654 UTC'";
        String expectedIntegerStats = "NULL, 13e0, 0e0, NULL, '1', '101'";
        if (format == ORC) {
            expected = "VALUES " +
                    "(NULL, BIGINT '1', NULL, NULL, 101, 101), " +
                    "(DATE '1969-12-25', 1, TIMESTAMP '1969-12-25 15:13:12.876000 UTC', TIMESTAMP '1969-12-25 15:13:12.876999 UTC', 8, 8), " +
                    "(DATE '1969-12-30', 1, TIMESTAMP '1969-12-30 18:47:33.345000 UTC', TIMESTAMP '1969-12-30 18:47:33.345999 UTC', 9, 9), " +
                    "(DATE '1969-12-31', 2, TIMESTAMP '1969-12-31 00:00:00.000000 UTC', TIMESTAMP '1969-12-31 05:06:07.234999 UTC', 10, 11), " +
                    "(DATE '1970-01-01', 1, TIMESTAMP '1970-01-01 12:03:08.456000 UTC', TIMESTAMP '1970-01-01 12:03:08.456999 UTC', 12, 12), " +
                    "(DATE '2015-01-01', 3, TIMESTAMP '2015-01-01 10:01:23.123000 UTC', TIMESTAMP '2015-01-01 12:55:00.456999 UTC', 1, 3), " +
                    "(DATE '2015-05-15', 2, TIMESTAMP '2015-05-15 13:05:01.234000 UTC', TIMESTAMP '2015-05-15 14:21:02.345999 UTC', 4, 5), " +
                    "(DATE '2020-02-21', 2, TIMESTAMP '2020-02-21 15:11:11.876000 UTC', TIMESTAMP '2020-02-21 16:12:12.654999 UTC', 6, 7)";
        }
        else if (format == AVRO) {
            expected = "VALUES " +
                    "(NULL, BIGINT '1', NULL, NULL, NULL, NULL), " +
                    "(DATE '1969-12-25', 1, NULL, NULL, NULL, NULL), " +
                    "(DATE '1969-12-30', 1, NULL, NULL, NULL, NULL), " +
                    "(DATE '1969-12-31', 2, NULL, NULL, NULL, NULL), " +
                    "(DATE '1970-01-01', 1, NULL, NULL, NULL, NULL), " +
                    "(DATE '2015-01-01', 3, NULL, NULL, NULL, NULL), " +
                    "(DATE '2015-05-15', 2, NULL, NULL, NULL, NULL), " +
                    "(DATE '2020-02-21', 2, NULL, NULL, NULL, NULL)";
            expectedTimestampStats = "NULL, 12e0, 0.0769231e0, NULL, NULL, NULL";
            expectedIntegerStats = "NULL, 13e0, 0e0, NULL, NULL, NULL";
        }

        assertThat(query("SELECT partition.d_day, record_count, data.d.min, data.d.max, data.b.min, data.b.max FROM \"test_day_transform_timestamptz$partitions\""))
                .skippingTypesCheck()
                .matches(expected);

        // Exercise IcebergMetadata.applyFilter with non-empty Constraint.predicate, via non-pushdownable predicates
        assertThat(query("SELECT * FROM test_day_transform_timestamptz WHERE day_of_week(d) = 3 AND b % 7 = 3"))
                .matches("VALUES (TIMESTAMP '1969-12-31 00:00:00.000000 UTC', 10)");

        assertThat(query("SHOW STATS FOR test_day_transform_timestamptz"))
                .skippingTypesCheck()
                .matches("VALUES " +
                        "  ('d', " + expectedTimestampStats + "), " +
                        "  ('b', " + expectedIntegerStats + "), " +
                        "  (NULL, NULL, NULL, NULL, 13e0, NULL, NULL)");

        assertThat(query("SELECT * FROM test_day_transform_timestamptz WHERE d IS NOT NULL"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_day_transform_timestamptz WHERE d IS NULL"))
                .isFullyPushedDown();

        // Tests run with non-UTC session, so timestamp_tz > a_date will not align with partition boundaries. Use with_timezone to align it.
        assertThat(query("SELECT * FROM test_day_transform_timestamptz WHERE d >= with_timezone(DATE '2015-05-15', 'UTC')"))
                .isFullyPushedDown();

        assertThat(query("SELECT * FROM test_day_transform_timestamptz WHERE CAST(d AS date) >= DATE '2015-05-15'"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_day_transform_timestamptz WHERE CAST(d AS date) >= DATE '2015-05-15' AND d < TIMESTAMP '2015-05-15 02:00:00 Europe/Warsaw'"))
                // Engine can eliminate the table scan after connector accepts the filter pushdown
                .hasPlan(node(OutputNode.class, node(ValuesNode.class)))
                .returnsEmptyResult();

        assertThat(query("SELECT * FROM test_day_transform_timestamptz WHERE d >= TIMESTAMP '2015-05-15 00:00:00 UTC'"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_day_transform_timestamptz WHERE d >= TIMESTAMP '2015-05-15 00:00:00.000001 UTC'"))
                .isNotFullyPushedDown(FilterNode.class);

        // date()
        assertThat(query("SELECT * FROM test_day_transform_timestamptz WHERE date(d) = DATE '2015-05-15'"))
                .isFullyPushedDown();

        // year()
        assertThat(query("SELECT * FROM test_day_transform_timestamptz WHERE year(d) = 2015"))
                .isFullyPushedDown();

        // date_trunc
        assertThat(query("SELECT * FROM test_day_transform_timestamptz WHERE date_trunc('day', d) = TIMESTAMP '2015-05-15 00:00:00.000000 UTC'"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_day_transform_timestamptz WHERE date_trunc('month', d) = TIMESTAMP '2015-05-01 00:00:00.000000 UTC'"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_day_transform_timestamptz WHERE date_trunc('year', d) = TIMESTAMP '2015-01-01 00:00:00.000000 UTC'"))
                .isFullyPushedDown();

        assertUpdate("DROP TABLE test_day_transform_timestamptz");
    }

    @Test
    public void testMonthTransformDate()
    {
        assertUpdate("CREATE TABLE test_month_transform_date (d DATE, b BIGINT) WITH (partitioning = ARRAY['month(d)'])");

        @Language("SQL") String values = "VALUES " +
                "(NULL, 101)," +
                "(DATE '1969-11-13', 1)," +
                "(DATE '1969-12-01', 2)," +
                "(DATE '1969-12-02', 3)," +
                "(DATE '1969-12-31', 4)," +
                "(DATE '1970-01-01', 5), " +
                "(DATE '1970-05-13', 6), " +
                "(DATE '1970-12-31', 7), " +
                "(DATE '2020-01-01', 8), " +
                "(DATE '2020-06-16', 9), " +
                "(DATE '2020-06-28', 10), " +
                "(DATE '2020-06-06', 11), " +
                "(DATE '2020-07-18', 12), " +
                "(DATE '2020-07-28', 13), " +
                "(DATE '2020-12-31', 14)";
        assertUpdate("INSERT INTO test_month_transform_date " + values, 15);
        assertQuery("SELECT * FROM test_month_transform_date", values);

        String expectedDateStats = "NULL, 14e0, 0.0666667e0, NULL, '1969-11-13', '2020-12-31'";
        String expectedBigIntStats = "NULL, 15e0, 0e0, NULL, '1', '101'";
        if (format != AVRO) {
            assertQuery(
                    "SELECT partition.d_month, record_count, data.d.min, data.d.max, data.b.min, data.b.max FROM \"test_month_transform_date$partitions\"",
                    "VALUES " +
                            "(NULL, 1, NULL, NULL, 101, 101), " +
                            "(-2, 1, DATE '1969-11-13', DATE '1969-11-13', 1, 1), " +
                            "(-1, 3, DATE '1969-12-01', DATE '1969-12-31', 2, 4), " +
                            "(0, 1, DATE '1970-01-01', DATE '1970-01-01', 5, 5), " +
                            "(4, 1, DATE '1970-05-13', DATE '1970-05-13', 6, 6), " +
                            "(11, 1, DATE '1970-12-31', DATE '1970-12-31', 7, 7), " +
                            "(600, 1, DATE '2020-01-01', DATE '2020-01-01', 8, 8), " +
                            "(605, 3, DATE '2020-06-06', DATE '2020-06-28', 9, 11), " +
                            "(606, 2, DATE '2020-07-18', DATE '2020-07-28', 12, 13), " +
                            "(611, 1, DATE '2020-12-31', DATE '2020-12-31', 14, 14)");
        }
        else {
            assertQuery(
                    "SELECT partition.d_month, record_count, data.d.min, data.d.max, data.b.min, data.b.max FROM \"test_month_transform_date$partitions\"",
                    "VALUES " +
                            "(NULL, 1, NULL, NULL, NULL, NULL), " +
                            "(-2, 1, NULL, NULL, NULL, NULL), " +
                            "(-1, 3, NULL, NULL, NULL, NULL), " +
                            "(0, 1, NULL, NULL, NULL, NULL), " +
                            "(4, 1, NULL, NULL, NULL, NULL), " +
                            "(11, 1, NULL, NULL, NULL, NULL), " +
                            "(600, 1, NULL, NULL, NULL, NULL), " +
                            "(605, 3, NULL, NULL, NULL, NULL), " +
                            "(606, 2, NULL, NULL, NULL, NULL), " +
                            "(611, 1, NULL, NULL, NULL, NULL)");
            expectedDateStats = "NULL, 14e0, 0.0666667e0, NULL, NULL, NULL";
            expectedBigIntStats = "NULL, 15e0, 0e0, NULL, NULL, NULL";
        }

        // Exercise IcebergMetadata.applyFilter with non-empty Constraint.predicate, via non-pushdownable predicates
        assertQuery(
                "SELECT * FROM test_month_transform_date WHERE day_of_week(d) = 7 AND b % 7 = 3",
                "VALUES (DATE '2020-06-28', 10)");

        assertThat(query("SHOW STATS FOR test_month_transform_date"))
                .skippingTypesCheck()
                .matches("VALUES " +
                        "  ('d', " + expectedDateStats + "), " +
                        "  ('b', " + expectedBigIntStats + "), " +
                        "  (NULL, NULL, NULL, NULL, 15e0, NULL, NULL)");

        assertThat(query("SELECT * FROM test_month_transform_date WHERE d IS NOT NULL"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_month_transform_date WHERE d IS NULL"))
                .isFullyPushedDown();

        assertThat(query("SELECT * FROM test_month_transform_date WHERE d >= DATE '2020-06-01'"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_month_transform_date WHERE d >= DATE '2020-06-02'"))
                .isNotFullyPushedDown(FilterNode.class);
        assertThat(query("SELECT * FROM test_month_transform_date WHERE CAST(d AS date) >= DATE '2020-06-01'"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_month_transform_date WHERE CAST(d AS date) >= DATE '2020-06-02'"))
                .isNotFullyPushedDown(FilterNode.class);
        assertThat(query("SELECT * FROM test_month_transform_date WHERE d BETWEEN DATE '2020-06-01' AND DATE '2020-07-31'"))
                .isFullyPushedDown();

        // d comparison with TIMESTAMP can be unwrapped
        assertThat(query("SELECT * FROM test_month_transform_date WHERE d >= TIMESTAMP '2015-06-01 00:00:00'"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_month_transform_date WHERE d >= TIMESTAMP '2015-05-01 00:00:00.000001'"))
                .isNotFullyPushedDown(FilterNode.class);
        assertThat(query("SELECT * FROM test_month_transform_date WHERE d BETWEEN TIMESTAMP '2015-05-01 00:00:00' AND TIMESTAMP '2015-06-30 00:00:00'"))
                .isFullyPushedDown();

        // year()
        assertThat(query("SELECT * FROM test_month_transform_date WHERE year(d) = 2015"))
                .isFullyPushedDown();

        // date_trunc
        assertThat(query("SELECT * FROM test_month_transform_date WHERE date_trunc('month', d) = DATE '2015-01-01'"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_month_transform_date WHERE date_trunc('year', d) = DATE '2015-01-01'"))
                .isFullyPushedDown();

        if (format != AVRO) {
            assertThat(query("SHOW STATS FOR test_month_transform_date"))
                    .skippingTypesCheck()
                    .matches("VALUES " +
                            "  ('d', NULL, 14e0, 0.0666667e0, NULL, '1969-11-13', '2020-12-31'), " +
                            "  ('b', NULL, 15e0, 0e0, NULL, '1', '101'), " +
                            "  (NULL, NULL, NULL, NULL, 15e0, NULL, NULL)");
        }
        else {
            assertThat(query("SHOW STATS FOR test_month_transform_date"))
                    .skippingTypesCheck()
                    .matches("VALUES " +
                            "  ('d', NULL, 14e0, 0.0666667e0, NULL, NULL, NULL), " +
                            "  ('b', NULL, 15e0, 0e0, NULL, NULL, NULL), " +
                            "  (NULL, NULL, NULL, NULL, 15e0, NULL, NULL)");
        }

        assertUpdate("DROP TABLE test_month_transform_date");
    }

    @Test
    public void testMonthTransformTimestamp()
    {
        assertUpdate("CREATE TABLE test_month_transform_timestamp (d TIMESTAMP(6), b BIGINT) WITH (partitioning = ARRAY['month(d)'])");

        @Language("SQL") String values = "VALUES " +
                "(NULL, 101)," +
                "(TIMESTAMP '1969-11-15 15:13:12.876543', 8)," +
                "(TIMESTAMP '1969-11-19 18:47:33.345678', 9)," +
                "(TIMESTAMP '1969-12-01 00:00:00.000000', 10)," +
                "(TIMESTAMP '1969-12-01 05:06:07.234567', 11)," +
                "(TIMESTAMP '1970-01-01 12:03:08.456789', 12)," +
                "(TIMESTAMP '2015-01-01 10:01:23.123456', 1)," +
                "(TIMESTAMP '2015-01-01 11:10:02.987654', 2)," +
                "(TIMESTAMP '2015-01-01 12:55:00.456789', 3)," +
                "(TIMESTAMP '2015-05-15 13:05:01.234567', 4)," +
                "(TIMESTAMP '2015-05-15 14:21:02.345678', 5)," +
                "(TIMESTAMP '2020-02-21 15:11:11.876543', 6)," +
                "(TIMESTAMP '2020-02-21 16:12:12.654321', 7)";
        assertUpdate("INSERT INTO test_month_transform_timestamp " + values, 13);
        assertQuery("SELECT * FROM test_month_transform_timestamp", values);

        @Language("SQL") String expected = "VALUES " +
                "(NULL, 1, NULL, NULL, 101, 101), " +
                "(-2, 2, TIMESTAMP '1969-11-15 15:13:12.876543', TIMESTAMP '1969-11-19 18:47:33.345678', 8, 9), " +
                "(-1, 2, TIMESTAMP '1969-12-01 00:00:00.000000', TIMESTAMP '1969-12-01 05:06:07.234567', 10, 11), " +
                "(0, 1, TIMESTAMP '1970-01-01 12:03:08.456789', TIMESTAMP '1970-01-01 12:03:08.456789', 12, 12), " +
                "(540, 3, TIMESTAMP '2015-01-01 10:01:23.123456', TIMESTAMP '2015-01-01 12:55:00.456789', 1, 3), " +
                "(544, 2, TIMESTAMP '2015-05-15 13:05:01.234567', TIMESTAMP '2015-05-15 14:21:02.345678', 4, 5), " +
                "(601, 2, TIMESTAMP '2020-02-21 15:11:11.876543', TIMESTAMP '2020-02-21 16:12:12.654321', 6, 7)";
        String expectedTimestampStats = "VALUES " +
                "  ('d', NULL, 12e0, 0.0769231e0, NULL, '1969-11-15 15:13:12.876543', '2020-02-21 16:12:12.654321'), " +
                "  ('b', NULL, 13e0, 0e0, NULL, '1', '101'), " +
                "  (NULL, NULL, NULL, NULL, 13e0, NULL, NULL)";

        if (format == ORC) {
            expected = "VALUES " +
                    "(NULL, 1, NULL, NULL, 101, 101), " +
                    "(-2, 2, TIMESTAMP '1969-11-15 15:13:12.876000', TIMESTAMP '1969-11-19 18:47:33.345999', 8, 9), " +
                    "(-1, 2, TIMESTAMP '1969-12-01 00:00:00.000000', TIMESTAMP '1969-12-01 05:06:07.234999', 10, 11), " +
                    "(0, 1, TIMESTAMP '1970-01-01 12:03:08.456000', TIMESTAMP '1970-01-01 12:03:08.456999', 12, 12), " +
                    "(540, 3, TIMESTAMP '2015-01-01 10:01:23.123000', TIMESTAMP '2015-01-01 12:55:00.456999', 1, 3), " +
                    "(544, 2, TIMESTAMP '2015-05-15 13:05:01.234000', TIMESTAMP '2015-05-15 14:21:02.345999', 4, 5), " +
                    "(601, 2, TIMESTAMP '2020-02-21 15:11:11.876000', TIMESTAMP '2020-02-21 16:12:12.654999', 6, 7)";
            expectedTimestampStats = "VALUES " +
                    "  ('d', NULL, 12e0, 0.0769231e0, NULL, '1969-11-15 15:13:12.876000', '2020-02-21 16:12:12.654999'), " +
                    "  ('b', NULL, 13e0, 0e0, NULL, '1', '101'), " +
                    "  (NULL, NULL, NULL, NULL, 13e0, NULL, NULL)";
        }
        else if (format == AVRO) {
            expected = "VALUES " +
                    "(NULL, 1, NULL, NULL, NULL, NULL), " +
                    "(-2, 2, NULL, NULL, NULL, NULL), " +
                    "(-1, 2, NULL, NULL, NULL, NULL), " +
                    "(0, 1, NULL, NULL, NULL, NULL), " +
                    "(540, 3, NULL, NULL, NULL, NULL), " +
                    "(544, 2, NULL, NULL, NULL, NULL), " +
                    "(601, 2, NULL, NULL, NULL, NULL)";
            expectedTimestampStats = "VALUES " +
                    "  ('d', NULL, 12e0, 0.0769231e0, NULL, NULL, NULL), " +
                    "  ('b', NULL, 13e0, 0e0, NULL, NULL, NULL), " +
                    "  (NULL, NULL, NULL, NULL, 13e0, NULL, NULL)";
        }

        assertQuery("SELECT partition.d_month, record_count, data.d.min, data.d.max, data.b.min, data.b.max FROM \"test_month_transform_timestamp$partitions\"", expected);

        // Exercise IcebergMetadata.applyFilter with non-empty Constraint.predicate, via non-pushdownable predicates
        assertQuery(
                "SELECT * FROM test_month_transform_timestamp WHERE day_of_week(d) = 1 AND b % 7 = 3",
                "VALUES (TIMESTAMP '1969-12-01 00:00:00.000000', 10)");

        assertThat(query("SHOW STATS FOR test_month_transform_timestamp"))
                .skippingTypesCheck()
                .matches(expectedTimestampStats);

        assertThat(query("SELECT * FROM test_month_transform_timestamp WHERE d IS NOT NULL"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_month_transform_timestamp WHERE d IS NULL"))
                .isFullyPushedDown();

        assertThat(query("SELECT * FROM test_month_transform_timestamp WHERE d >= DATE '2015-05-01'"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_month_transform_timestamp WHERE d >= DATE '2015-05-02'"))
                .isNotFullyPushedDown(FilterNode.class);
        assertThat(query("SELECT * FROM test_month_transform_timestamp WHERE CAST(d AS date) >= DATE '2015-05-01'"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_month_transform_timestamp WHERE CAST(d AS date) >= DATE '2015-05-02'"))
                .isNotFullyPushedDown(FilterNode.class);

        assertThat(query("SELECT * FROM test_month_transform_timestamp WHERE d >= TIMESTAMP '2015-05-01 00:00:00'"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_month_transform_timestamp WHERE d >= TIMESTAMP '2015-05-01 00:00:00.000001'"))
                .isNotFullyPushedDown(FilterNode.class);

        assertThat(query("SELECT * FROM test_month_transform_timestamp WHERE d BETWEEN DATE '2015-05-01' AND DATE '2015-06-01'"))
                .isNotFullyPushedDown(FilterNode.class);
        assertThat(query("SELECT * FROM test_month_transform_timestamp WHERE d BETWEEN DATE '2015-05-01' AND TIMESTAMP '2015-05-31 23:59:59.999999'"))
                .isFullyPushedDown();

        // year()
        assertThat(query("SELECT * FROM test_month_transform_timestamp WHERE year(d) = 2015"))
                .isFullyPushedDown();

        // date_trunc
        assertThat(query("SELECT * FROM test_month_transform_timestamp WHERE date_trunc('month', d) = DATE '2015-05-01'"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_month_transform_timestamp WHERE date_trunc('year', d) = DATE '2015-01-01'"))
                .isFullyPushedDown();

        assertUpdate("DROP TABLE test_month_transform_timestamp");
    }

    @Test
    public void testMonthTransformTimestampWithTimeZone()
    {
        assertUpdate("CREATE TABLE test_month_transform_timestamptz (d timestamp(6) with time zone, b integer) WITH (partitioning = ARRAY['month(d)'])");

        String values = "VALUES " +
                "(NULL, 101)," +
                "(TIMESTAMP '1969-11-15 15:13:12.876543 UTC', 8)," +
                "(TIMESTAMP '1969-11-19 18:47:33.345678 UTC', 9)," +
                "(TIMESTAMP '1969-12-01 00:00:00.000000 UTC', 10)," +
                "(TIMESTAMP '1969-12-01 05:06:07.234567 UTC', 11)," +
                "(TIMESTAMP '1970-01-01 12:03:08.456789 UTC', 12)," +
                "(TIMESTAMP '2015-01-01 10:01:23.123456 UTC', 1)," +
                "(TIMESTAMP '2015-01-01 11:10:02.987654 UTC', 2)," +
                "(TIMESTAMP '2015-01-01 12:55:00.456789 UTC', 3)," +
                "(TIMESTAMP '2015-05-15 13:05:01.234567 UTC', 4)," +
                "(TIMESTAMP '2015-05-15 14:21:02.345678 UTC', 5)," +
                "(TIMESTAMP '2020-02-21 15:11:11.876543 UTC', 6)," +
                "(TIMESTAMP '2020-02-21 16:12:12.654321 UTC', 7)";
        assertUpdate("INSERT INTO test_month_transform_timestamptz " + values, 13);
        assertThat(query("SELECT * FROM test_month_transform_timestamptz"))
                .matches(values);

        String expected = "VALUES " +
                "(NULL, BIGINT '1', NULL, NULL, 101, 101), " +
                "(-2, 2, TIMESTAMP '1969-11-15 15:13:12.876543 UTC', TIMESTAMP '1969-11-19 18:47:33.345678 UTC', 8, 9), " +
                "(-1, 2, TIMESTAMP '1969-12-01 00:00:00.000000 UTC', TIMESTAMP '1969-12-01 05:06:07.234567 UTC', 10, 11), " +
                "(0, 1, TIMESTAMP '1970-01-01 12:03:08.456789 UTC', TIMESTAMP '1970-01-01 12:03:08.456789 UTC', 12, 12), " +
                "(540, 3, TIMESTAMP '2015-01-01 10:01:23.123456 UTC', TIMESTAMP '2015-01-01 12:55:00.456789 UTC', 1, 3), " +
                "(544, 2, TIMESTAMP '2015-05-15 13:05:01.234567 UTC', TIMESTAMP '2015-05-15 14:21:02.345678 UTC', 4, 5), " +
                "(601, 2, TIMESTAMP '2020-02-21 15:11:11.876543 UTC', TIMESTAMP '2020-02-21 16:12:12.654321 UTC', 6, 7)";
        String expectedTimestampStats = "NULL, 12e0, 0.0769231e0, NULL, '1969-11-15 15:13:12.876 UTC', '2020-02-21 16:12:12.654 UTC'";
        String expectedIntegerStats = "NULL, 13e0, 0e0, NULL, '1', '101'";
        if (format == ORC) {
            expected = "VALUES " +
                    "(NULL, BIGINT '1', NULL, NULL, 101, 101), " +
                    "(-2, 2, TIMESTAMP '1969-11-15 15:13:12.876000 UTC', TIMESTAMP '1969-11-19 18:47:33.345999 UTC', 8, 9), " +
                    "(-1, 2, TIMESTAMP '1969-12-01 00:00:00.000000 UTC', TIMESTAMP '1969-12-01 05:06:07.234999 UTC', 10, 11), " +
                    "(0, 1, TIMESTAMP '1970-01-01 12:03:08.456000 UTC', TIMESTAMP '1970-01-01 12:03:08.456999 UTC', 12, 12), " +
                    "(540, 3, TIMESTAMP '2015-01-01 10:01:23.123000 UTC', TIMESTAMP '2015-01-01 12:55:00.456999 UTC', 1, 3), " +
                    "(544, 2, TIMESTAMP '2015-05-15 13:05:01.234000 UTC', TIMESTAMP '2015-05-15 14:21:02.345999 UTC', 4, 5), " +
                    "(601, 2, TIMESTAMP '2020-02-21 15:11:11.876000 UTC', TIMESTAMP '2020-02-21 16:12:12.654999 UTC', 6, 7)";
        }
        else if (format == AVRO) {
            expected = "VALUES " +
                    "(NULL, BIGINT '1', NULL, NULL, NULL, NULL), " +
                    "(-2, 2, NULL, NULL, NULL, NULL), " +
                    "(-1, 2, NULL, NULL, NULL, NULL), " +
                    "(0, 1, NULL, NULL, NULL, NULL), " +
                    "(540, 3, NULL, NULL, NULL, NULL), " +
                    "(544, 2, NULL, NULL, NULL, NULL), " +
                    "(601, 2, NULL, NULL, NULL, NULL)";
            expectedTimestampStats = "NULL, 12e0, 0.0769231e0, NULL, NULL, NULL";
            expectedIntegerStats = "NULL, 13e0, 0e0, NULL, NULL, NULL";
        }

        assertThat(query("SELECT partition.d_month, record_count, data.d.min, data.d.max, data.b.min, data.b.max FROM \"test_month_transform_timestamptz$partitions\""))
                .skippingTypesCheck()
                .matches(expected);

        // Exercise IcebergMetadata.applyFilter with non-empty Constraint.predicate, via non-pushdownable predicates
        assertThat(query("SELECT * FROM test_month_transform_timestamptz WHERE day_of_week(d) = 1 AND b % 7 = 3"))
                .matches("VALUES (TIMESTAMP '1969-12-01 00:00:00.000000 UTC', 10)");

        assertThat(query("SHOW STATS FOR test_month_transform_timestamptz"))
                .skippingTypesCheck()
                .matches("VALUES " +
                        "  ('d', " + expectedTimestampStats + "), " +
                        "  ('b', " + expectedIntegerStats + "), " +
                        "  (NULL, NULL, NULL, NULL, 13e0, NULL, NULL)");

        assertThat(query("SELECT * FROM test_month_transform_timestamptz WHERE d IS NOT NULL"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_month_transform_timestamptz WHERE d IS NULL"))
                .isFullyPushedDown();

        // Tests run with non-UTC session, so timestamp_tz > a_date will not align with partition boundaries. Use with_timezone to align it.
        assertThat(query("SELECT * FROM test_month_transform_timestamptz WHERE d >= with_timezone(DATE '2015-05-01', 'UTC')"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_month_transform_timestamptz WHERE d >= with_timezone(DATE '2015-05-02', 'UTC')"))
                .isNotFullyPushedDown(FilterNode.class);

        assertThat(query("SELECT * FROM test_month_transform_timestamptz WHERE CAST(d AS date) >= DATE '2015-05-01'"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_month_transform_timestamptz WHERE CAST(d AS date) >= DATE '2015-05-02'"))
                .isNotFullyPushedDown(FilterNode.class);
        assertThat(query("SELECT * FROM test_month_transform_timestamptz WHERE CAST(d AS date) >= DATE '2015-05-01' AND d < TIMESTAMP '2015-05-01 02:00:00 Europe/Warsaw'"))
                // Engine can eliminate the table scan after connector accepts the filter pushdown
                .hasPlan(node(OutputNode.class, node(ValuesNode.class)))
                .returnsEmptyResult();

        assertThat(query("SELECT * FROM test_month_transform_timestamptz WHERE d >= TIMESTAMP '2015-05-01 00:00:00 UTC'"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_month_transform_timestamptz WHERE d >= TIMESTAMP '2015-05-01 00:00:00.000001 UTC'"))
                .isNotFullyPushedDown(FilterNode.class);

        // year()
        assertThat(query("SELECT * FROM test_month_transform_timestamptz WHERE year(d) = 2015"))
                .isFullyPushedDown();

        // date_trunc
        assertThat(query("SELECT * FROM test_month_transform_timestamptz WHERE date_trunc('month', d) = TIMESTAMP '2015-05-01 00:00:00.000000 UTC'"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_month_transform_timestamptz WHERE date_trunc('year', d) = TIMESTAMP '2015-01-01 00:00:00.000000 UTC'"))
                .isFullyPushedDown();

        assertUpdate("DROP TABLE test_month_transform_timestamptz");
    }

    @Test
    public void testYearTransformDate()
    {
        assertUpdate("CREATE TABLE test_year_transform_date (d DATE, b BIGINT) WITH (partitioning = ARRAY['year(d)'])");

        @Language("SQL") String values = "VALUES " +
                "(NULL, 101)," +
                "(DATE '1968-10-13', 1), " +
                "(DATE '1969-01-01', 2), " +
                "(DATE '1969-03-15', 3), " +
                "(DATE '1970-01-01', 4), " +
                "(DATE '1970-03-05', 5), " +
                "(DATE '2015-01-01', 6), " +
                "(DATE '2015-06-16', 7), " +
                "(DATE '2015-07-28', 8), " +
                "(DATE '2016-05-15', 9), " +
                "(DATE '2016-06-06', 10), " +
                "(DATE '2020-02-21', 11), " +
                "(DATE '2020-11-10', 12)";
        assertUpdate("INSERT INTO test_year_transform_date " + values, 13);
        assertQuery("SELECT * FROM test_year_transform_date", values);

        if (format != AVRO) {
            assertQuery(
                    "SELECT partition.d_year, record_count, data.d.min, data.d.max, data.b.min, data.b.max FROM \"test_year_transform_date$partitions\"",
                    "VALUES " +
                            "(NULL, 1, NULL, NULL, 101, 101), " +
                            "(-2, 1, DATE '1968-10-13', DATE '1968-10-13', 1, 1), " +
                            "(-1, 2, DATE '1969-01-01', DATE '1969-03-15', 2, 3), " +
                            "(0, 2, DATE '1970-01-01', DATE '1970-03-05', 4, 5), " +
                            "(45, 3, DATE '2015-01-01', DATE '2015-07-28', 6, 8), " +
                            "(46, 2, DATE '2016-05-15', DATE '2016-06-06', 9, 10), " +
                            "(50, 2, DATE '2020-02-21', DATE '2020-11-10', 11, 12)");
        }
        else {
            assertQuery(
                    "SELECT partition.d_year, record_count, data.d.min, data.d.max, data.b.min, data.b.max FROM \"test_year_transform_date$partitions\"",
                    "VALUES " +
                            "(NULL, 1, NULL, NULL, NULL, NULL), " +
                            "(-2, 1, NULL, NULL, NULL, NULL), " +
                            "(-1, 2, NULL, NULL, NULL, NULL), " +
                            "(0, 2, NULL, NULL, NULL, NULl), " +
                            "(45, 3, NULL, NULL, NULL, NULL), " +
                            "(46, 2, NULL, NULL, NULL, NULL), " +
                            "(50, 2, NULL, NULL, NULL, NULL)");
        }

        // Exercise IcebergMetadata.applyFilter with non-empty Constraint.predicate, via non-pushdownable predicates
        assertQuery(
                "SELECT * FROM test_year_transform_date WHERE day_of_week(d) = 1 AND b % 7 = 3",
                "VALUES (DATE '2016-06-06', 10)");

        if (format != AVRO) {
            assertThat(query("SHOW STATS FOR test_year_transform_date"))
                    .skippingTypesCheck()
                    .matches("VALUES " +
                            "  ('d', NULL, 12e0, 0.0769231e0, NULL, '1968-10-13', '2020-11-10'), " +
                            "  ('b', NULL, 13e0, 0e0, NULL, '1', '101'), " +
                            "  (NULL, NULL, NULL, NULL, 13e0, NULL, NULL)");
        }
        else {
            assertThat(query("SHOW STATS FOR test_year_transform_date"))
                    .skippingTypesCheck()
                    .matches("VALUES " +
                            "  ('d', NULL, 12e0, 0.0769231e0, NULL, NULL, NULL), " +
                            "  ('b', NULL, 13e0, 0e0, NULL, NULL, NULL), " +
                            "  (NULL, NULL, NULL, NULL, 13e0, NULL, NULL)");
        }

        assertThat(query("SELECT * FROM test_year_transform_date WHERE d IS NOT NULL"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_year_transform_date WHERE d IS NULL"))
                .isFullyPushedDown();

        assertThat(query("SELECT * FROM test_year_transform_date WHERE d >= DATE '2015-01-01'"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_year_transform_date WHERE d >= DATE '2015-01-02'"))
                .isNotFullyPushedDown(FilterNode.class);
        assertThat(query("SELECT * FROM test_year_transform_date WHERE CAST(d AS date) >= DATE '2015-01-01'"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_year_transform_date WHERE CAST(d AS date) >= DATE '2015-01-02'"))
                .isNotFullyPushedDown(FilterNode.class);
        assertThat(query("SELECT * FROM test_year_transform_date WHERE d BETWEEN DATE '2015-01-01' AND DATE '2016-01-01'"))
                .isNotFullyPushedDown(FilterNode.class);
        assertThat(query("SELECT * FROM test_year_transform_date WHERE d BETWEEN DATE '2015-01-01' AND TIMESTAMP '2015-12-31 23:59:59.999999'"))
                .isFullyPushedDown();

        // d comparison with TIMESTAMP can be unwrapped
        assertThat(query("SELECT * FROM test_year_transform_date WHERE d >= TIMESTAMP '2015-01-01 00:00:00'"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_year_transform_date WHERE d >= TIMESTAMP '2015-01-01 00:00:00.000001'"))
                .isNotFullyPushedDown(FilterNode.class);

        // year()
        assertThat(query("SELECT * FROM test_year_transform_date WHERE year(d) = 2015"))
                .isFullyPushedDown();

        // date_trunc
        assertThat(query("SELECT * FROM test_year_transform_date WHERE date_trunc('year', d) = DATE '2015-01-01'"))
                .isFullyPushedDown();

        if (format != AVRO) {
            assertThat(query("SHOW STATS FOR test_year_transform_date"))
                    .skippingTypesCheck()
                    .matches("VALUES " +
                            "  ('d', NULL, 12e0, 0.0769231e0, NULL, '1968-10-13', '2020-11-10'), " +
                            "  ('b', NULL, 13e0, 0e0, NULL, '1', '101'), " +
                            "  (NULL, NULL, NULL, NULL, 13e0, NULL, NULL)");
        }
        else {
            assertThat(query("SHOW STATS FOR test_year_transform_date"))
                    .skippingTypesCheck()
                    .matches("VALUES " +
                            "  ('d', NULL, 12e0, 0.0769231e0, NULL, NULL, NULL), " +
                            "  ('b', NULL, 13e0, 0e0, NULL, NULL, NULL), " +
                            "  (NULL, NULL, NULL, NULL, 13e0, NULL, NULL)");
        }

        assertUpdate("DROP TABLE test_year_transform_date");
    }

    @Test
    public void testYearTransformTimestamp()
    {
        assertUpdate("CREATE TABLE test_year_transform_timestamp (d TIMESTAMP(6), b BIGINT) WITH (partitioning = ARRAY['year(d)'])");

        @Language("SQL") String values = "VALUES " +
                "(NULL, 101)," +
                "(TIMESTAMP '1968-03-15 15:13:12.876543', 1)," +
                "(TIMESTAMP '1968-11-19 18:47:33.345678', 2)," +
                "(TIMESTAMP '1969-01-01 00:00:00.000000', 3)," +
                "(TIMESTAMP '1969-01-01 05:06:07.234567', 4)," +
                "(TIMESTAMP '1970-01-18 12:03:08.456789', 5)," +
                "(TIMESTAMP '1970-03-14 10:01:23.123456', 6)," +
                "(TIMESTAMP '1970-08-19 11:10:02.987654', 7)," +
                "(TIMESTAMP '1970-12-31 12:55:00.456789', 8)," +
                "(TIMESTAMP '2015-05-15 13:05:01.234567', 9)," +
                "(TIMESTAMP '2015-09-15 14:21:02.345678', 10)," +
                "(TIMESTAMP '2020-02-21 15:11:11.876543', 11)," +
                "(TIMESTAMP '2020-08-21 16:12:12.654321', 12)";
        assertUpdate("INSERT INTO test_year_transform_timestamp " + values, 13);
        assertQuery("SELECT * FROM test_year_transform_timestamp", values);

        @Language("SQL") String expected = "VALUES " +
                "(NULL, 1, NULL, NULL, 101, 101), " +
                "(-2, 2, TIMESTAMP '1968-03-15 15:13:12.876543', TIMESTAMP '1968-11-19 18:47:33.345678', 1, 2), " +
                "(-1, 2, TIMESTAMP '1969-01-01 00:00:00.000000', TIMESTAMP '1969-01-01 05:06:07.234567', 3, 4), " +
                "(0, 4, TIMESTAMP '1970-01-18 12:03:08.456789', TIMESTAMP '1970-12-31 12:55:00.456789', 5, 8), " +
                "(45, 2, TIMESTAMP '2015-05-15 13:05:01.234567', TIMESTAMP '2015-09-15 14:21:02.345678', 9, 10), " +
                "(50, 2, TIMESTAMP '2020-02-21 15:11:11.876543', TIMESTAMP '2020-08-21 16:12:12.654321', 11, 12)";
        String expectedTimestampStats = "VALUES " +
                "  ('d', NULL, 12e0, 0.0769231e0, NULL, '1968-03-15 15:13:12.876543', '2020-08-21 16:12:12.654321'), " +
                "  ('b', NULL, 13e0, 0e0, NULL, '1', '101'), " +
                "  (NULL, NULL, NULL, NULL, 13e0, NULL, NULL)";

        if (format == ORC) {
            expected = "VALUES " +
                    "(NULL, 1, NULL, NULL, 101, 101), " +
                    "(-2, 2, TIMESTAMP '1968-03-15 15:13:12.876000', TIMESTAMP '1968-11-19 18:47:33.345999', 1, 2), " +
                    "(-1, 2, TIMESTAMP '1969-01-01 00:00:00.000000', TIMESTAMP '1969-01-01 05:06:07.234999', 3, 4), " +
                    "(0, 4, TIMESTAMP '1970-01-18 12:03:08.456000', TIMESTAMP '1970-12-31 12:55:00.456999', 5, 8), " +
                    "(45, 2, TIMESTAMP '2015-05-15 13:05:01.234000', TIMESTAMP '2015-09-15 14:21:02.345999', 9, 10), " +
                    "(50, 2, TIMESTAMP '2020-02-21 15:11:11.876000', TIMESTAMP '2020-08-21 16:12:12.654999', 11, 12)";
            expectedTimestampStats = "VALUES " +
                    "  ('d', NULL, 12e0, 0.0769231e0, NULL, '1968-03-15 15:13:12.876000', '2020-08-21 16:12:12.654999'), " +
                    "  ('b', NULL, 13e0, 0e0, NULL, '1', '101'), " +
                    "  (NULL, NULL, NULL, NULL, 13e0, NULL, NULL)";
        }
        else if (format == AVRO) {
            expected = "VALUES " +
                    "(NULL, 1, NULL, NULL, NULL, NULL), " +
                    "(-2, 2, NULL, NULL, NULL, NULL), " +
                    "(-1, 2, NULL, NULL, NULL, NULL), " +
                    "(0, 4, NULL, NULL, NULL, NULL), " +
                    "(45, 2, NULL, NULL, NULL, NULL), " +
                    "(50, 2, NULL, NULL, NULL, NULL)";
            expectedTimestampStats = "VALUES " +
                    "  ('d', NULL, 12e0, 0.0769231e0, NULL, NULL, NULL), " +
                    "  ('b', NULL, 13e0, 0e0, NULL, NULL, NULL), " +
                    "  (NULL, NULL, NULL, NULL, 13e0, NULL, NULL)";
        }

        assertQuery("SELECT partition.d_year, record_count, data.d.min, data.d.max, data.b.min, data.b.max FROM \"test_year_transform_timestamp$partitions\"", expected);

        // Exercise IcebergMetadata.applyFilter with non-empty Constraint.predicate, via non-pushdownable predicates
        assertQuery(
                "SELECT * FROM test_year_transform_timestamp WHERE day_of_week(d) = 2 AND b % 7 = 3",
                "VALUES (TIMESTAMP '2015-09-15 14:21:02.345678', 10)");

        assertThat(query("SHOW STATS FOR test_year_transform_timestamp"))
                .skippingTypesCheck()
                .matches(expectedTimestampStats);

        assertThat(query("SELECT * FROM test_year_transform_timestamp WHERE d IS NOT NULL"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_year_transform_timestamp WHERE d IS NULL"))
                .isFullyPushedDown();

        assertThat(query("SELECT * FROM test_year_transform_timestamp WHERE d >= DATE '2015-01-01'"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_year_transform_timestamp WHERE d >= DATE '2015-01-02'"))
                .isNotFullyPushedDown(FilterNode.class);
        assertThat(query("SELECT * FROM test_year_transform_timestamp WHERE CAST(d AS date) >= DATE '2015-01-01'"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_year_transform_timestamp WHERE CAST(d AS date) >= DATE '2015-01-02'"))
                .isNotFullyPushedDown(FilterNode.class);
        assertThat(query("SELECT * FROM test_year_transform_timestamp WHERE CAST(d AS date) BETWEEN DATE '2015-01-01' AND DATE '2016-12-31'"))
                .isFullyPushedDown();

        assertThat(query("SELECT * FROM test_year_transform_timestamp WHERE d >= TIMESTAMP '2015-01-01 00:00:00'"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_year_transform_timestamp WHERE d >= TIMESTAMP '2015-01-01 00:00:00.000001'"))
                .isNotFullyPushedDown(FilterNode.class);

        // year()
        assertThat(query("SELECT * FROM test_year_transform_timestamp WHERE year(d) = 2015"))
                .isFullyPushedDown();

        // date_trunc
        assertThat(query("SELECT * FROM test_year_transform_timestamp WHERE date_trunc('year', d) = DATE '2015-01-01'"))
                .isFullyPushedDown();

        assertUpdate("DROP TABLE test_year_transform_timestamp");
    }

    @Test
    public void testYearTransformTimestampWithTimeZone()
    {
        assertUpdate("CREATE TABLE test_year_transform_timestamptz (d timestamp(6) with time zone, b integer) WITH (partitioning = ARRAY['year(d)'])");

        String values = "VALUES " +
                "(NULL, 101)," +
                "(TIMESTAMP '1968-03-15 15:13:12.876543 UTC', 1)," +
                "(TIMESTAMP '1968-11-19 18:47:33.345678 UTC', 2)," +
                "(TIMESTAMP '1969-01-01 00:00:00.000000 UTC', 3)," +
                "(TIMESTAMP '1969-01-01 05:06:07.234567 UTC', 4)," +
                "(TIMESTAMP '1970-01-18 12:03:08.456789 UTC', 5)," +
                "(TIMESTAMP '1970-03-14 10:01:23.123456 UTC', 6)," +
                "(TIMESTAMP '1970-08-19 11:10:02.987654 UTC', 7)," +
                "(TIMESTAMP '1970-12-31 12:55:00.456789 UTC', 8)," +
                "(TIMESTAMP '2015-05-15 13:05:01.234567 UTC', 9)," +
                "(TIMESTAMP '2015-09-15 14:21:02.345678 UTC', 10)," +
                "(TIMESTAMP '2020-02-21 15:11:11.876543 UTC', 11)," +
                "(TIMESTAMP '2020-08-21 16:12:12.654321 UTC', 12)";
        assertUpdate("INSERT INTO test_year_transform_timestamptz " + values, 13);
        assertThat(query("SELECT * FROM test_year_transform_timestamptz"))
                .matches(values);

        String expected = "VALUES " +
                "(NULL, BIGINT '1', NULL, NULL, 101, 101), " +
                "(-2, 2, TIMESTAMP '1968-03-15 15:13:12.876543 UTC', TIMESTAMP '1968-11-19 18:47:33.345678 UTC', 1, 2), " +
                "(-1, 2, TIMESTAMP '1969-01-01 00:00:00.000000 UTC', TIMESTAMP '1969-01-01 05:06:07.234567 UTC', 3, 4), " +
                "(0, 4, TIMESTAMP '1970-01-18 12:03:08.456789 UTC', TIMESTAMP '1970-12-31 12:55:00.456789 UTC', 5, 8), " +
                "(45, 2, TIMESTAMP '2015-05-15 13:05:01.234567 UTC', TIMESTAMP '2015-09-15 14:21:02.345678 UTC', 9, 10), " +
                "(50, 2, TIMESTAMP '2020-02-21 15:11:11.876543 UTC', TIMESTAMP '2020-08-21 16:12:12.654321 UTC', 11, 12)";
        String expectedTimestampStats = "NULL, 12e0, 0.0769231e0, NULL, '1968-03-15 15:13:12.876 UTC', '2020-08-21 16:12:12.654 UTC'";
        String expectedIntegerStats = "NULL, 13e0, 0e0, NULL, '1', '101'";
        if (format == ORC) {
            expected = "VALUES " +
                    "(NULL, BIGINT '1', NULL, NULL, 101, 101), " +
                    "(-2, 2, TIMESTAMP '1968-03-15 15:13:12.876000 UTC', TIMESTAMP '1968-11-19 18:47:33.345999 UTC', 1, 2), " +
                    "(-1, 2, TIMESTAMP '1969-01-01 00:00:00.000000 UTC', TIMESTAMP '1969-01-01 05:06:07.234999 UTC', 3, 4), " +
                    "(0, 4, TIMESTAMP '1970-01-18 12:03:08.456000 UTC', TIMESTAMP '1970-12-31 12:55:00.456999 UTC', 5, 8), " +
                    "(45, 2, TIMESTAMP '2015-05-15 13:05:01.234000 UTC', TIMESTAMP '2015-09-15 14:21:02.345999 UTC', 9, 10), " +
                    "(50, 2, TIMESTAMP '2020-02-21 15:11:11.876000 UTC', TIMESTAMP '2020-08-21 16:12:12.654999 UTC', 11, 12)";
        }
        else if (format == AVRO) {
            expected = "VALUES " +
                    "(NULL, BIGINT '1', NULL, NULL, NULL, NULL), " +
                    "(-2, 2, NULL, NULL, NULL, NULL), " +
                    "(-1, 2, NULL, NULL, NULL, NULL), " +
                    "(0, 4, NULL, NULL, NULL, NULL), " +
                    "(45, 2, NULL, NULL, NULL, NULL), " +
                    "(50, 2, NULL, NULL, NULL, NULL)";
            expectedTimestampStats = "NULL, 12e0, 0.0769231e0, NULL, NULL, NULL";
            expectedIntegerStats = "NULL, 13e0, 0e0, NULL, NULL, NULL";
        }

        assertThat(query("SELECT partition.d_year, record_count, data.d.min, data.d.max, data.b.min, data.b.max FROM \"test_year_transform_timestamptz$partitions\""))
                .skippingTypesCheck()
                .matches(expected);

        // Exercise IcebergMetadata.applyFilter with non-empty Constraint.predicate, via non-pushdownable predicates
        assertThat(query("SELECT * FROM test_year_transform_timestamptz WHERE day_of_week(d) = 2 AND b % 7 = 3"))
                .matches("VALUES (TIMESTAMP '2015-09-15 14:21:02.345678 UTC', 10)");

        assertThat(query("SHOW STATS FOR test_year_transform_timestamptz"))
                .skippingTypesCheck()
                .matches("VALUES " +
                        "  ('d', " + expectedTimestampStats + "), " +
                        "  ('b', " + expectedIntegerStats + "), " +
                        "  (NULL, NULL, NULL, NULL, 13e0, NULL, NULL)");

        assertThat(query("SELECT * FROM test_year_transform_timestamptz WHERE d IS NOT NULL"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_year_transform_timestamptz WHERE d IS NULL"))
                .isFullyPushedDown();

        // Tests run with non-UTC session, so timestamp_tz > a_date will not align with partition boundaries. Use with_timezone to align it.
        assertThat(query("SELECT * FROM test_year_transform_timestamptz WHERE d >= with_timezone(DATE '2015-01-01', 'UTC')"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_year_transform_timestamptz WHERE d >= with_timezone(DATE '2015-01-02', 'UTC')"))
                .isNotFullyPushedDown(FilterNode.class);
        assertThat(query("SELECT * FROM test_year_transform_timestamptz WHERE d BETWEEN DATE '2015-01-01' AND DATE '2016-01-01'"))
                .isNotFullyPushedDown(FilterNode.class);
        assertThat(query("SELECT * FROM test_year_transform_timestamptz WHERE d BETWEEN with_timezone(DATE '2015-01-01', 'UTC') AND with_timezone(TIMESTAMP '2016-12-31 23:59:59.999999', 'UTC')"))
                .isFullyPushedDown();

        assertThat(query("SELECT * FROM test_year_transform_timestamptz WHERE CAST(d AS date) >= DATE '2015-01-01'"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_year_transform_timestamptz WHERE CAST(d AS date) >= DATE '2015-01-02'"))
                .isNotFullyPushedDown(FilterNode.class);
        assertThat(query("SELECT * FROM test_year_transform_timestamptz WHERE CAST(d AS date) >= DATE '2015-01-01' AND d < TIMESTAMP '2015-01-01 01:00:00 Europe/Warsaw'"))
                // Engine can eliminate the table scan after connector accepts the filter pushdown
                .hasPlan(node(OutputNode.class, node(ValuesNode.class)))
                .returnsEmptyResult();
        assertThat(query("SELECT * FROM test_year_transform_timestamptz WHERE CAST(d AS date) BETWEEN DATE '2015-01-01' AND DATE '2016-12-31'"))
                .isFullyPushedDown();

        assertThat(query("SELECT * FROM test_year_transform_timestamptz WHERE d >= TIMESTAMP '2015-01-01 00:00:00 UTC'"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_year_transform_timestamptz WHERE d >= TIMESTAMP '2015-01-01 00:00:00.000001 UTC'"))
                .isNotFullyPushedDown(FilterNode.class);

        // year()
        assertThat(query("SELECT * FROM test_year_transform_timestamptz WHERE year(d) = 2015"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_year_transform_timestamptz WHERE year(d) IS DISTINCT FROM 2015"))
                .isNotFullyPushedDown(FilterNode.class);
        assertThat(query("SELECT * FROM test_year_transform_timestamptz WHERE year(d) IS NOT DISTINCT FROM 2015"))
                .isFullyPushedDown();

        // date_trunc
        assertThat(query("SELECT * FROM test_year_transform_timestamptz WHERE date_trunc('year', d) = TIMESTAMP '2015-01-01 00:00:00.000000 UTC'"))
                .isFullyPushedDown();

        assertUpdate("DROP TABLE test_year_transform_timestamptz");
    }

    @Test
    public void testYearTransformTimestampNano()
    {
        assertUpdate("CREATE TABLE test_year_transform_ts_nano (d TIMESTAMP(9), b INTEGER) WITH (format_version = 3, partitioning = ARRAY['year(d)'])");

        String values = "VALUES " +
                "(NULL, 101)," +
                "(TIMESTAMP '2020-01-15 12:30:45.123456789', 1)," +
                "(TIMESTAMP '2020-06-30 23:59:59.999999999', 2)," +
                "(TIMESTAMP '2021-01-01 00:00:00.000000001', 3)," +
                "(TIMESTAMP '2021-12-31 23:59:59.999999999', 4)";
        assertUpdate("INSERT INTO test_year_transform_ts_nano " + values, 5);
        assertThat(query("SELECT * FROM test_year_transform_ts_nano"))
                .matches(values);

        // Verify partition structure
        assertThat(query("SELECT partition.d_year, record_count FROM \"test_year_transform_ts_nano$partitions\" ORDER BY d_year NULLS FIRST"))
                .skippingTypesCheck()
                .matches("VALUES (NULL, BIGINT '1'), (50, BIGINT '2'), (51, BIGINT '2')");

        // Verify predicate pushdown
        assertThat(query("SELECT * FROM test_year_transform_ts_nano WHERE d IS NOT NULL"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_year_transform_ts_nano WHERE d IS NULL"))
                .isFullyPushedDown();
        // Verify predicates work without overflow (key fix for nano timestamps)
        assertThat(query("SELECT b FROM test_year_transform_ts_nano WHERE d >= DATE '2021-01-01' ORDER BY b"))
                .matches("VALUES 3, 4");
        assertThat(query("SELECT b FROM test_year_transform_ts_nano WHERE d >= TIMESTAMP '2021-01-01 00:00:00.000000000' ORDER BY b"))
                .matches("VALUES 3, 4");
        assertThat(query("SELECT b FROM test_year_transform_ts_nano WHERE d >= TIMESTAMP '2021-01-01 00:00:00.000000001' ORDER BY b"))
                .matches("VALUES 3, 4");

        // year()
        assertThat(query("SELECT * FROM test_year_transform_ts_nano WHERE year(d) = 2020"))
                .isFullyPushedDown();

        // date_trunc
        assertThat(query("SELECT * FROM test_year_transform_ts_nano WHERE date_trunc('year', d) = DATE '2020-01-01'"))
                .isFullyPushedDown();

        assertUpdate("DROP TABLE test_year_transform_ts_nano");
    }

    @Test
    public void testYearTransformTimestampNanoWithTimeZone()
    {
        assertUpdate("CREATE TABLE test_year_transform_ts_nano_tz (d TIMESTAMP(9) WITH TIME ZONE, b INTEGER) WITH (format_version = 3, partitioning = ARRAY['year(d)'])");

        String values = "VALUES " +
                "(NULL, 101)," +
                "(TIMESTAMP '2020-01-15 12:30:45.123456789 UTC', 1)," +
                "(TIMESTAMP '2020-06-30 23:59:59.999999999 UTC', 2)," +
                "(TIMESTAMP '2021-01-01 00:00:00.000000001 UTC', 3)," +
                "(TIMESTAMP '2021-12-31 23:59:59.999999999 UTC', 4)";
        assertUpdate("INSERT INTO test_year_transform_ts_nano_tz " + values, 5);
        assertThat(query("SELECT * FROM test_year_transform_ts_nano_tz"))
                .matches(values);

        // Verify partition structure
        assertThat(query("SELECT partition.d_year, record_count FROM \"test_year_transform_ts_nano_tz$partitions\" ORDER BY d_year NULLS FIRST"))
                .skippingTypesCheck()
                .matches("VALUES (NULL, BIGINT '1'), (50, BIGINT '2'), (51, BIGINT '2')");

        // Verify predicate pushdown
        assertThat(query("SELECT * FROM test_year_transform_ts_nano_tz WHERE d IS NOT NULL"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_year_transform_ts_nano_tz WHERE d IS NULL"))
                .isFullyPushedDown();
        // Verify predicates work without overflow (key fix for nano timestamps)
        assertThat(query("SELECT b FROM test_year_transform_ts_nano_tz WHERE d >= TIMESTAMP '2021-01-01 00:00:00.000000000 UTC' ORDER BY b"))
                .matches("VALUES 3, 4");
        assertThat(query("SELECT b FROM test_year_transform_ts_nano_tz WHERE d >= TIMESTAMP '2021-01-01 00:00:00.000000001 UTC' ORDER BY b"))
                .matches("VALUES 3, 4");

        // year()
        assertThat(query("SELECT * FROM test_year_transform_ts_nano_tz WHERE year(d) = 2020"))
                .isFullyPushedDown();

        // date_trunc
        assertThat(query("SELECT * FROM test_year_transform_ts_nano_tz WHERE date_trunc('year', d) = TIMESTAMP '2020-01-01 00:00:00.000000 UTC'"))
                .isFullyPushedDown();

        assertUpdate("DROP TABLE test_year_transform_ts_nano_tz");
    }

    @Test
    public void testHourTransformTimestampNano()
    {
        assertUpdate("CREATE TABLE test_hour_transform_ts_nano (d TIMESTAMP(9), b INTEGER) WITH (format_version = 3, partitioning = ARRAY['hour(d)'])");

        String values = "VALUES " +
                "(NULL, 101)," +
                "(TIMESTAMP '2024-01-15 10:00:00.000000001', 1)," +
                "(TIMESTAMP '2024-01-15 10:59:59.999999999', 2)," +
                "(TIMESTAMP '2024-01-15 11:00:00.000000001', 3)," +
                "(TIMESTAMP '2024-01-15 11:30:45.123456789', 4)";
        assertUpdate("INSERT INTO test_hour_transform_ts_nano " + values, 5);
        assertThat(query("SELECT * FROM test_hour_transform_ts_nano"))
                .matches(values);

        // Verify predicate pushdown
        assertThat(query("SELECT * FROM test_hour_transform_ts_nano WHERE d IS NOT NULL"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_hour_transform_ts_nano WHERE d IS NULL"))
                .isFullyPushedDown();
        // Verify predicates work without overflow (key fix for nano timestamps)
        assertThat(query("SELECT b FROM test_hour_transform_ts_nano WHERE d >= TIMESTAMP '2024-01-15 11:00:00.000000000' ORDER BY b"))
                .matches("VALUES 3, 4");
        assertThat(query("SELECT b FROM test_hour_transform_ts_nano WHERE d >= TIMESTAMP '2024-01-15 11:00:00.000000001' ORDER BY b"))
                .matches("VALUES 3, 4");

        // date_trunc
        assertThat(query("SELECT * FROM test_hour_transform_ts_nano WHERE date_trunc('hour', d) = TIMESTAMP '2024-01-15 10:00:00'"))
                .isFullyPushedDown();

        assertUpdate("DROP TABLE test_hour_transform_ts_nano");
    }

    @Test
    public void testHourTransformTimestampNanoWithTimeZone()
    {
        assertUpdate("CREATE TABLE test_hour_transform_ts_nano_tz (d TIMESTAMP(9) WITH TIME ZONE, b INTEGER) WITH (format_version = 3, partitioning = ARRAY['hour(d)'])");

        String values = "VALUES " +
                "(NULL, 101)," +
                "(TIMESTAMP '2024-01-15 10:00:00.000000001 UTC', 1)," +
                "(TIMESTAMP '2024-01-15 10:59:59.999999999 UTC', 2)," +
                "(TIMESTAMP '2024-01-15 11:00:00.000000001 UTC', 3)," +
                "(TIMESTAMP '2024-01-15 11:30:45.123456789 UTC', 4)";
        assertUpdate("INSERT INTO test_hour_transform_ts_nano_tz " + values, 5);
        assertThat(query("SELECT * FROM test_hour_transform_ts_nano_tz"))
                .matches(values);

        // Verify predicate pushdown
        assertThat(query("SELECT * FROM test_hour_transform_ts_nano_tz WHERE d IS NOT NULL"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_hour_transform_ts_nano_tz WHERE d IS NULL"))
                .isFullyPushedDown();
        // Verify predicates work without overflow (key fix for nano timestamps)
        assertThat(query("SELECT b FROM test_hour_transform_ts_nano_tz WHERE d >= TIMESTAMP '2024-01-15 11:00:00.000000000 UTC' ORDER BY b"))
                .matches("VALUES 3, 4");
        assertThat(query("SELECT b FROM test_hour_transform_ts_nano_tz WHERE d >= TIMESTAMP '2024-01-15 11:00:00.000000001 UTC' ORDER BY b"))
                .matches("VALUES 3, 4");

        // date_trunc
        assertThat(query("SELECT * FROM test_hour_transform_ts_nano_tz WHERE date_trunc('hour', d) = TIMESTAMP '2024-01-15 10:00:00.000000 UTC'"))
                .isFullyPushedDown();

        assertUpdate("DROP TABLE test_hour_transform_ts_nano_tz");
    }

    @Test
    public void testTruncateVarcharStrictRange()
    {
        assertUpdate("CREATE TABLE test_truncate_varchar_strict_range (d VARCHAR, b BIGINT) WITH (partitioning = ARRAY['truncate(d, 30)'])");
        assertUpdate("INSERT INTO test_truncate_varchar_strict_range VALUES ('abcdefghijklmnopqrst', 1), ('abcdefghijklmnopqrstu', 2), ('x', 3)", 3);

        assertThat(query("SELECT b FROM test_truncate_varchar_strict_range WHERE d > 'abcdefghijklmnopqrst'"))
                .isNotFullyPushedDown(FilterNode.class)
                .matches("VALUES BIGINT '2', BIGINT '3'");
        assertThat(query("SELECT b FROM test_truncate_varchar_strict_range WHERE d < 'abcdefghijklmnopqrstu'"))
                .isNotFullyPushedDown(FilterNode.class)
                .matches("VALUES BIGINT '1'");
        assertThat(query("SELECT b FROM test_truncate_varchar_strict_range WHERE d <= 'abcdefghijklmnopqrst'"))
                .isFullyPushedDown()
                .matches("VALUES BIGINT '1'");

        assertUpdate("DROP TABLE test_truncate_varchar_strict_range");
    }

    @Test
    public void testTruncateTextTransform()
    {
        assertUpdate("CREATE TABLE test_truncate_text_transform (d VARCHAR, b BIGINT) WITH (partitioning = ARRAY['truncate(d, 2)'])");
        String select = "SELECT partition.d_trunc, record_count, data.d.min AS d_min, data.d.max AS d_max, data.b.min AS b_min, data.b.max AS b_max FROM \"test_truncate_text_transform$partitions\"";

        assertUpdate("INSERT INTO test_truncate_text_transform VALUES" +
                "(NULL, 101)," +
                "('abcd', 1)," +
                "('abxy', 2)," +
                "('ab598', 3)," +
                "('Kielce', 4)," +
                "('Kiev', 5)," +
                "('Greece', 6)," +
                "('Grozny', 7)", 8);

        assertQuery("SELECT partition.d_trunc FROM \"test_truncate_text_transform$partitions\"", "VALUES NULL, 'ab', 'Ki', 'Gr'");

        assertQuery("SELECT b FROM test_truncate_text_transform WHERE substring(d, 1, 2) = 'ab'", "VALUES 1, 2, 3");
        assertQuery(
                select + " WHERE partition.d_trunc = 'ab'",
                format == AVRO ? "VALUES ('ab', 3, NULL, NULL, NULL, NULL)" : "VALUES ('ab', 3, 'ab598', 'abxy', 1, 3)");

        assertQuery("SELECT b FROM test_truncate_text_transform WHERE substring(d, 1, 2) = 'Ki'", "VALUES 4, 5");
        assertQuery(
                select + " WHERE partition.d_trunc = 'Ki'",
                format == AVRO ? "VALUES ('Ki', 2, NULL, NULL, NULL, NULL)" : "VALUES ('Ki', 2, 'Kielce', 'Kiev', 4, 5)");

        assertQuery("SELECT b FROM test_truncate_text_transform WHERE substring(d, 1, 2) = 'Gr'", "VALUES 6, 7");
        assertQuery(
                select + " WHERE partition.d_trunc = 'Gr'",
                format == AVRO ? "VALUES ('Gr', 2, NULL, NULL, NULL, NULL)" : "VALUES ('Gr', 2, 'Greece', 'Grozny', 6, 7)");

        // Exercise IcebergMetadata.applyFilter with non-empty Constraint.predicate, via non-pushdownable predicates
        assertQuery(
                "SELECT * FROM test_truncate_text_transform WHERE length(d) = 4 AND b % 7 = 2",
                "VALUES ('abxy', 2)");

        assertThat(query("SHOW STATS FOR test_truncate_text_transform"))
                .skippingTypesCheck()
                .matches("VALUES " +
                        "  ('d', " + (format == PARQUET ? "545e0" : "NULL") + ", 7e0, " + (format == AVRO ? "0.1e0" : "0.125e0") + ", NULL, NULL, NULL), " +
                        "  ('b', NULL, 8e0, 0e0, NULL, " + (format == AVRO ? "NULL, NULL" : "'1', '101'") + "), " +
                        "  (NULL, NULL, NULL, NULL, 8e0, NULL, NULL)");

        assertThat(query("SELECT * FROM test_truncate_text_transform WHERE d IS NOT NULL"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_truncate_text_transform WHERE d IS NULL"))
                .isFullyPushedDown();

        assertThat(query("SELECT * FROM test_truncate_text_transform WHERE d >= 'ab'"))
                .isNotFullyPushedDown(FilterNode.class); // TODO subsume partition boundary filters on varchar
        // Currently, prefix-checking LIKE -> range conversion is part of DomainTranslator and doesn't allow for filter elimination. TODO subsume prefix-checking LIKE with truncate().
        assertThat(query("SELECT * FROM test_truncate_text_transform WHERE d LIKE 'ab%'"))
                .isNotFullyPushedDown(FilterNode.class);
        // condition to long to subsume, we use truncate(2)
        assertThat(query("SELECT * FROM test_truncate_text_transform WHERE d >= 'abc'"))
                .isNotFullyPushedDown(FilterNode.class);
        // condition to long to subsume, we use truncate(2)
        assertThat(query("SELECT * FROM test_truncate_text_transform WHERE d LIKE 'abc%'"))
                .isNotFullyPushedDown(FilterNode.class);

        assertUpdate("DROP TABLE test_truncate_text_transform");
    }

    @Test
    public void testTruncateIntegerTransform()
    {
        testTruncateIntegerTransform("integer");
        testTruncateIntegerTransform("bigint");
    }

    private void testTruncateIntegerTransform(String dataType)
    {
        String table = format("test_truncate_%s_transform", dataType);
        assertUpdate(format("CREATE TABLE %s (d %s, b BIGINT) WITH (partitioning = ARRAY['truncate(d, 10)'])", table, dataType));
        String select = "SELECT partition.d_trunc, record_count, data.d.min AS d_min, data.d.max AS d_max, data.b.min AS b_min, data.b.max AS b_max FROM \"" + table + "$partitions\"";

        assertUpdate("INSERT INTO " + table + " VALUES" +
                "(NULL, 101)," +
                "(0, 1)," +
                "(1, 2)," +
                "(5, 3)," +
                "(9, 4)," +
                "(10, 5)," +
                "(11, 6)," +
                "(120, 7)," +
                "(121, 8)," +
                "(123, 9)," +
                "(-1, 10)," +
                "(-5, 11)," +
                "(-10, 12)," +
                "(-11, 13)," +
                "(-123, 14)," +
                "(-130, 15)", 16);

        assertQuery("SELECT partition.d_trunc FROM \"" + table + "$partitions\"", "VALUES NULL, 0, 10, 120, -10, -20, -130");

        assertQuery("SELECT b FROM " + table + " WHERE d IN (0, 1, 5, 9)", "VALUES 1, 2, 3, 4");
        assertQuery(
                select + " WHERE partition.d_trunc = 0",
                format == AVRO ? "VALUES (0, 4, NULL, NULL,NULL, NULL)" : "VALUES (0, 4, 0, 9, 1, 4)");

        assertQuery("SELECT b FROM " + table + " WHERE d IN (10, 11)", "VALUES 5, 6");
        assertQuery(
                select + " WHERE partition.d_trunc = 10",
                format == AVRO ? "VALUES (10, 2, NULL, NULL,NULL, NULL)" : "VALUES (10, 2, 10, 11, 5, 6)");

        assertQuery("SELECT b FROM " + table + " WHERE d IN (120, 121, 123)", "VALUES 7, 8, 9");
        assertQuery(
                select + " WHERE partition.d_trunc = 120",
                format == AVRO ? "VALUES (120, 3, NULL, NULL, NULL, NULL)" : "VALUES (120, 3, 120, 123, 7, 9)");

        assertQuery("SELECT b FROM " + table + " WHERE d IN (-1, -5, -10)", "VALUES 10, 11, 12");
        assertQuery(
                select + " WHERE partition.d_trunc = -10",
                format == AVRO ? "VALUES (-10, 3, NULL, NULL, NULL, NULL)" : "VALUES (-10, 3, -10, -1, 10, 12)");

        assertQuery("SELECT b FROM " + table + " WHERE d = -11", "VALUES 13");
        assertQuery(
                select + " WHERE partition.d_trunc = -20",
                format == AVRO ? "VALUES (-20, 1, NULL, NULL, NULL, NULL)" : "VALUES (-20, 1, -11, -11, 13, 13)");

        assertQuery("SELECT b FROM " + table + " WHERE d IN (-123, -130)", "VALUES 14, 15");
        assertQuery(
                select + " WHERE partition.d_trunc = -130",
                format == AVRO ? "VALUES (-130, 2, NULL, NULL, NULL, NULL)" : "VALUES (-130, 2, -130, -123, 14, 15)");

        // Exercise IcebergMetadata.applyFilter with non-empty Constraint.predicate, via non-pushdownable predicates
        assertQuery(
                "SELECT * FROM " + table + " WHERE d % 10 = -1 AND b % 7 = 3",
                "VALUES (-1, 10)");

        if (format != AVRO) {
            assertThat(query("SHOW STATS FOR " + table))
                    .skippingTypesCheck()
                    .matches("VALUES " +
                            "  ('d', NULL, 15e0, 0.0625e0, NULL, '-130', '123'), " +
                            "  ('b', NULL, 16e0, 0e0, NULL, '1', '101'), " +
                            "  (NULL, NULL, NULL, NULL, 16e0, NULL, NULL)");
        }
        else {
            assertThat(query("SHOW STATS FOR " + table))
                    .skippingTypesCheck()
                    .matches("VALUES " +
                            "  ('d', NULL, 15e0, 0.0625e0, NULL, NULL, NULL), " +
                            "  ('b', NULL, 16e0, 0e0, NULL, NULL, NULL), " +
                            "  (NULL, NULL, NULL, NULL, 16e0, NULL, NULL)");
        }

        assertThat(query("SELECT * FROM " + table + " WHERE d IS NOT NULL"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM " + table + " WHERE d IS NULL"))
                .isFullyPushedDown();

        assertThat(query("SELECT * FROM " + table + " WHERE d >= 10"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM " + table + " WHERE d > 10"))
                .isNotFullyPushedDown(FilterNode.class);
        assertThat(query("SELECT * FROM " + table + " WHERE d >= 11"))
                .isNotFullyPushedDown(FilterNode.class);

        assertUpdate("DROP TABLE " + table);
    }

    @Test
    public void testTruncateDecimalTransform()
    {
        assertUpdate("CREATE TABLE test_truncate_decimal_transform (d DECIMAL(9, 2), b BIGINT) WITH (partitioning = ARRAY['truncate(d, 10)'])");
        String select = "SELECT partition.d_trunc, record_count, data.d.min AS d_min, data.d.max AS d_max, data.b.min AS b_min, data.b.max AS b_max FROM \"test_truncate_decimal_transform$partitions\"";

        assertUpdate("INSERT INTO test_truncate_decimal_transform VALUES" +
                "(NULL, 101)," +
                "(12.34, 1)," +
                "(12.30, 2)," +
                "(12.29, 3)," +
                "(0.05, 4)," +
                "(-0.05, 5)", 6);

        assertQuery("SELECT partition.d_trunc FROM \"test_truncate_decimal_transform$partitions\"", "VALUES NULL, 12.30, 12.20, 0.00, -0.10");

        assertQuery("SELECT b FROM test_truncate_decimal_transform WHERE d IN (12.34, 12.30)", "VALUES 1, 2");
        assertQuery(
                select + " WHERE partition.d_trunc = 12.30",
                format == AVRO ? "VALUES (12.30, 2, NULL, NULL, NULL, NULL)" : "VALUES (12.30, 2, 12.30, 12.34, 1, 2)");

        assertQuery("SELECT b FROM test_truncate_decimal_transform WHERE d = 12.29", "VALUES 3");
        assertQuery(
                select + " WHERE partition.d_trunc = 12.20",
                format == AVRO ? "VALUES (12.20, 1, NULL, NULL, NULL, NULL)" : "VALUES (12.20, 1, 12.29, 12.29, 3, 3)");

        assertQuery("SELECT b FROM test_truncate_decimal_transform WHERE d = 0.05", "VALUES 4");
        assertQuery(
                select + " WHERE partition.d_trunc = 0.00",
                format == AVRO ? "VALUES (0.00, 1, NULL, NULL, NULL, NULL)" : "VALUES (0.00, 1, 0.05, 0.05, 4, 4)");

        assertQuery("SELECT b FROM test_truncate_decimal_transform WHERE d = -0.05", "VALUES 5");
        assertQuery(
                select + " WHERE partition.d_trunc = -0.10",
                format == AVRO ? "VALUES (-0.10, 1, NULL, NULL, NULL, NULL)" : "VALUES (-0.10, 1, -0.05, -0.05, 5, 5)");

        // Exercise IcebergMetadata.applyFilter with non-empty Constraint.predicate, via non-pushdownable predicates
        assertQuery(
                "SELECT * FROM test_truncate_decimal_transform WHERE d * 100 % 10 = 9 AND b % 7 = 3",
                "VALUES (12.29, 3)");

        if (format == ORC || format == PARQUET) {
            assertThat(query("SHOW STATS FOR test_truncate_decimal_transform"))
                    .skippingTypesCheck()
                    .matches("VALUES " +
                            "  ('d', NULL, 5e0, 0.166667e0, NULL, '-0.05', '12.34'), " +
                            "  ('b', NULL, 6e0, 0e0, NULL, '1', '101'), " +
                            "  (NULL, NULL, NULL, NULL, 6e0, NULL, NULL)");
        }
        else if (format == AVRO) {
            assertThat(query("SHOW STATS FOR test_truncate_decimal_transform"))
                    .skippingTypesCheck()
                    .matches("VALUES " +
                            "  ('d', NULL, 5e0, 0.1e0, NULL, NULL, NULL), " +
                            "  ('b', NULL, 6e0, 0e0, NULL, NULL, NULL), " +
                            "  (NULL, NULL, NULL, NULL, 6e0, NULL, NULL)");
        }

        assertThat(query("SELECT * FROM test_truncate_decimal_transform WHERE d IS NOT NULL"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_truncate_decimal_transform WHERE d IS NULL"))
                .isFullyPushedDown();

        assertThat(query("SELECT * FROM test_truncate_decimal_transform WHERE d >= 12.20"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_truncate_decimal_transform WHERE d > 12.19"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM test_truncate_decimal_transform WHERE d > 12.20"))
                .isNotFullyPushedDown(FilterNode.class);
        assertThat(query("SELECT * FROM test_truncate_decimal_transform WHERE d >= 12.21"))
                .isNotFullyPushedDown(FilterNode.class);

        assertUpdate("DROP TABLE test_truncate_decimal_transform");
    }

    @Test
    public void testBucketTransform()
    {
        testBucketTransformForType("DATE", "DATE '2020-05-19'", "DATE '2020-08-19'", "DATE '2020-11-19'");
        testBucketTransformForType("VARCHAR", "CAST('abcd' AS VARCHAR)", "CAST('mommy' AS VARCHAR)", "CAST('abxy' AS VARCHAR)");
        testBucketTransformForType("INTEGER", "10", "12", "20");
        testBucketTransformForType("BIGINT", "CAST(100000000 AS BIGINT)", "CAST(200000002 AS BIGINT)", "CAST(400000001 AS BIGINT)");
        testBucketTransformForType(
                "UUID",
                "CAST('206caec7-68b9-4778-81b2-a12ece70c8b1' AS UUID)",
                "CAST('906caec7-68b9-4778-81b2-a12ece70c8b1' AS UUID)",
                "CAST('406caec7-68b9-4778-81b2-a12ece70c8b1' AS UUID)");
        testBucketTransformForType("VARBINARY", "x'04'", "x'21'", "x'02'");
    }

    protected void testBucketTransformForType(
            String type,
            String value,
            String greaterValueInSameBucket,
            String valueInOtherBucket)
    {
        String tableName = format("test_bucket_transform%s", type.toLowerCase(ENGLISH));

        assertUpdate(format("CREATE TABLE %s (d %s) WITH (partitioning = ARRAY['bucket(d, 2)'])", tableName, type));
        assertUpdate(format("INSERT INTO %s VALUES (NULL), (%s), (%s), (%s)", tableName, value, greaterValueInSameBucket, valueInOtherBucket), 4);
        assertThat(query(format("SELECT * FROM %s", tableName))).matches(format("VALUES (NULL), (%s), (%s), (%s)", value, greaterValueInSameBucket, valueInOtherBucket));
        assertThat(query(format("SELECT * FROM %s WHERE d <= %s AND (rand() = 42 OR d != %s)", tableName, value, valueInOtherBucket)))
                .matches("VALUES " + value);
        assertThat(query(format("SELECT * FROM %s WHERE d >= %s AND (rand() = 42 OR d != %s)", tableName, greaterValueInSameBucket, valueInOtherBucket)))
                .matches("VALUES " + greaterValueInSameBucket);

        String selectFromPartitions = format("SELECT partition.d_bucket, record_count, data.d.min AS d_min, data.d.max AS d_max FROM \"%s$partitions\"", tableName);

        if (supportsIcebergFileStatistics(type)) {
            assertQuery(selectFromPartitions + " WHERE partition.d_bucket = 0", format("VALUES(0, %d, %s, %s)", 2, value, greaterValueInSameBucket));
            assertQuery(selectFromPartitions + " WHERE partition.d_bucket = 1", format("VALUES(1, %d, %s, %s)", 1, valueInOtherBucket, valueInOtherBucket));
        }
        else {
            assertQuery(selectFromPartitions + " WHERE partition.d_bucket = 0", format("VALUES(0, %d, null, null)", 2));
            assertQuery(selectFromPartitions + " WHERE partition.d_bucket = 1", format("VALUES(1, %d, null, null)", 1));
        }

        assertThat(query("SHOW STATS FOR " + tableName))
                .result()
                .exceptColumns("data_size", "low_value", "high_value") // these may vary between types
                .skippingTypesCheck()
                .matches("VALUES " +
                        "  ('d', 3e0, " + (format == AVRO ? "0.1e0" : "0.25e0") + ", NULL), " +
                        "  (NULL, NULL, NULL, 4e0)");

        assertThat(query("SELECT * FROM " + tableName + " WHERE d IS NULL"))
                .isFullyPushedDown();
        assertThat(query("SELECT * FROM " + tableName + " WHERE d IS NOT NULL"))
                .isNotFullyPushedDown(FilterNode.class); // this could be subsumed

        // Bucketing transform doesn't allow comparison filter elimination
        assertThat(query("SELECT * FROM " + tableName + " WHERE d >= " + value))
                .isNotFullyPushedDown(FilterNode.class);
        assertThat(query("SELECT * FROM " + tableName + " WHERE d >= " + greaterValueInSameBucket))
                .isNotFullyPushedDown(FilterNode.class);
        assertThat(query("SELECT * FROM " + tableName + " WHERE d >= " + valueInOtherBucket))
                .isNotFullyPushedDown(FilterNode.class);

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testApplyFilterWithNonEmptyConstraintPredicate()
    {
        assertUpdate("CREATE TABLE test_apply_functional_constraint (d VARCHAR, b BIGINT) WITH (partitioning = ARRAY['bucket(d, 2)'])");
        assertUpdate(
                "INSERT INTO test_apply_functional_constraint VALUES" +
                        "('abcd', 1)," +
                        "('abxy', 2)," +
                        "('ab598', 3)," +
                        "('Kielce', 4)," +
                        "('Kiev', 5)," +
                        "('Greece', 6)," +
                        "('Grozny', 7)",
                7);

        assertQuery(
                "SELECT * FROM test_apply_functional_constraint WHERE length(d) = 4 AND b % 7 = 2",
                "VALUES ('abxy', 2)");

        String expected = switch (format) {
            case ORC -> "VALUES " +
                    "  ('d', NULL, 7e0, 0e0, NULL, NULL, NULL), " +
                    "  ('b', NULL, 7e0, 0e0, NULL, '1', '7'), " +
                    "  (NULL, NULL, NULL, NULL, 7e0, NULL, NULL)";
            case PARQUET -> "VALUES " +
                    "  ('d', 364e0, 7e0, 0e0, NULL, NULL, NULL), " +
                    "  ('b', NULL, 7e0, 0e0, NULL, '1', '7'), " +
                    "  (NULL, NULL, NULL, NULL, 7e0, NULL, NULL)";
            case AVRO -> "VALUES " +
                    "  ('d', NULL, 7e0, 0e0, NULL, NULL, NULL), " +
                    "  ('b', NULL, 7e0, 0e0, NULL, NULL, NULL), " +
                    "  (NULL, NULL, NULL, NULL, 7e0, NULL, NULL)";
        };
        assertThat(query("SHOW STATS FOR test_apply_functional_constraint"))
                .skippingTypesCheck()
                .matches(expected);

        assertUpdate("DROP TABLE test_apply_functional_constraint");
    }

    @Test
    void testVoidTransformWithMultiplePartitionFields()
    {
        // test multiple partition fields with void transform in front of the other partition fields
        try (TestTable table = newTrinoTable("test_void_transform_", "(a VARCHAR, b BIGINT, c VARCHAR) WITH (partitioning = ARRAY['void(b)', 'c'])")) {
            String values =
                    """
                    (VARCHAR 'abcd', BIGINT '1', VARCHAR 'x'),
                    ('abxy', 2, 'x'),
                    ('xyzd', 3, 'x'),
                    (NULL, 4, 'xx'),
                    (NULL, 5, NULL)
                    """;
            assertUpdate("INSERT INTO " + table.getName() + " VALUES " + values, 5);
            assertThat(query("TABLE " + table.getName()))
                    .matches("VALUES " + values);

            assertThat(query("SELECT COUNT(*) FROM \"%s$partitions\"".formatted(table.getName())))
                    .matches("VALUES BIGINT '3'");
        }
    }

    @Test
    public void testVoidTransform()
    {
        assertUpdate("CREATE TABLE test_void_transform (d VARCHAR, b BIGINT) WITH (partitioning = ARRAY['void(d)'])");
        String values = "VALUES " +
                "('abcd', 1)," +
                "('abxy', 2)," +
                "('ab598', 3)," +
                "('mommy', 4)," +
                "('Warsaw', 5)," +
                "(NULL, 6)," +
                "(NULL, 7)";
        assertUpdate("INSERT INTO test_void_transform " + values, 7);
        assertQuery("SELECT * FROM test_void_transform", values);

        assertQuery("SELECT COUNT(*) FROM \"test_void_transform$partitions\"", "SELECT 1");
        if (format != AVRO) {
            assertQuery(
                    "SELECT partition.d_null, record_count, file_count, data.d.min, data.d.max, data.d.null_count, data.d.nan_count, data.b.min, data.b.max, data.b.null_count, data.b.nan_count FROM \"test_void_transform$partitions\"",
                    "VALUES (NULL, 7, 1, 'Warsaw', 'mommy', 2, NULL, 1, 7, 0, NULL)");
        }
        else {
            assertQuery(
                    "SELECT partition.d_null, record_count, file_count, data.d.min, data.d.max, data.d.null_count, data.d.nan_count, data.b.min, data.b.max, data.b.null_count, data.b.nan_count FROM \"test_void_transform$partitions\"",
                    "VALUES (NULL, 7, 1, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)");
        }

        assertQuery(
                "SELECT d, b FROM test_void_transform WHERE d IS NOT NULL",
                "VALUES " +
                        "('abcd', 1)," +
                        "('abxy', 2)," +
                        "('ab598', 3)," +
                        "('mommy', 4)," +
                        "('Warsaw', 5)");

        assertQuery("SELECT b FROM test_void_transform WHERE d IS NULL", "VALUES 6, 7");

        if (format != AVRO) {
            assertThat(query("SHOW STATS FOR test_void_transform"))
                    .skippingTypesCheck()
                    .matches("VALUES " +
                            "  ('d', " + (format == PARQUET ? "189e0" : "NULL") + ", 5e0, 0.2857142857142857, NULL, NULL, NULL), " +
                            "  ('b', NULL, 7e0, 0e0, NULL, '1', '7'), " +
                            "  (NULL, NULL, NULL, NULL, 7e0, NULL, NULL)");
        }
        else {
            assertThat(query("SHOW STATS FOR test_void_transform"))
                    .skippingTypesCheck()
                    .matches("VALUES " +
                            "  ('d', NULL, 5e0, 0.1e0, NULL, NULL, NULL), " +
                            "  ('b', NULL, 7e0, 0e0, NULL, NULL, NULL), " +
                            "  (NULL, NULL, NULL, NULL, 7e0, NULL, NULL)");
        }

        // Void transform doesn't allow filter elimination
        assertThat(query("SELECT * FROM test_void_transform WHERE d IS NULL"))
                .isNotFullyPushedDown(FilterNode.class);
        assertThat(query("SELECT * FROM test_void_transform WHERE d IS NOT NULL"))
                .isNotFullyPushedDown(FilterNode.class);
        assertThat(query("SELECT * FROM test_void_transform WHERE d >= 'abc'"))
                .isNotFullyPushedDown(FilterNode.class);

        assertUpdate("DROP TABLE " + "test_void_transform");
    }

    @Test
    public void testMetadataDeleteSimple()
    {
        assertUpdate("CREATE TABLE test_metadata_delete_simple (col1 BIGINT, col2 BIGINT) WITH (partitioning = ARRAY['col1'])");
        assertUpdate("INSERT INTO test_metadata_delete_simple VALUES(1, 100), (1, 101), (1, 102), (2, 200), (2, 201), (3, 300)", 6);
        assertQuery("SELECT sum(col2) FROM test_metadata_delete_simple", "SELECT 1004");
        assertQuery("SELECT count(*) FROM \"test_metadata_delete_simple$partitions\"", "SELECT 3");
        assertUpdate("DELETE FROM test_metadata_delete_simple WHERE col1 = 1", 3);
        assertQuery("SELECT sum(col2) FROM test_metadata_delete_simple", "SELECT 701");
        assertQuery("SELECT count(*) FROM \"test_metadata_delete_simple$partitions\"", "SELECT 2");
        assertUpdate("DROP TABLE test_metadata_delete_simple");
    }

    @Test
    void testPartitionPredicateExcludesNullPartition()
    {
        try (TestTable table = newTrinoTable("test_null_partition_predicate", "(id integer, region varchar) WITH (partitioning = ARRAY['region'])", ImmutableList.of("1, 'EU'", "2, 'US'", "3, NULL"))) {
            assertQuery("SELECT id FROM " + table.getName() + " WHERE region <> 'US'", "VALUES 1");
            assertUpdate("DELETE FROM " + table.getName() + " WHERE region <> 'US'", 1);
            assertQuery("SELECT id FROM " + table.getName(), "VALUES 2, 3");
        }
        try (TestTable table = newTrinoTable("test_null_partition_predicate", "(id integer, ts timestamp(6) with time zone) WITH (partitioning = ARRAY['day(ts)'])", ImmutableList.of("1, TIMESTAMP '2024-06-01 10:00 UTC'", "2, TIMESTAMP '2023-01-01 10:00 UTC'", "3, NULL"))) {
            assertQuery("SELECT id FROM " + table.getName() + " WHERE ts < TIMESTAMP '2024-01-01 00:00 UTC'", "VALUES 2");
            assertUpdate("DELETE FROM " + table.getName() + " WHERE ts < TIMESTAMP '2024-01-01 00:00 UTC'", 1);
            assertQuery("SELECT id FROM " + table.getName(), "VALUES 1, 3");
        }
    }

    @Test
    public void testMetadataDelete()
    {
        assertUpdate("CREATE TABLE test_metadata_delete (" +
                "  orderkey BIGINT," +
                "  linenumber INTEGER," +
                "  linestatus VARCHAR" +
                ") " +
                "WITH (" +
                "  partitioning = ARRAY[ 'linenumber', 'linestatus' ]" +
                ")");

        assertUpdate(
                "" +
                        "INSERT INTO test_metadata_delete " +
                        "SELECT orderkey, linenumber, linestatus " +
                        "FROM tpch.tiny.lineitem",
                "SELECT count(*) FROM lineitem");

        assertQuery("SELECT COUNT(*) FROM \"test_metadata_delete$partitions\"", "SELECT 14");

        assertUpdate("DELETE FROM test_metadata_delete WHERE linestatus = 'F' AND linenumber = 3", 5378);
        assertQuery("SELECT * FROM test_metadata_delete", "SELECT orderkey, linenumber, linestatus FROM lineitem WHERE linestatus <> 'F' or linenumber <> 3");
        assertQuery("SELECT count(*) FROM \"test_metadata_delete$partitions\"", "SELECT 13");

        assertUpdate("DELETE FROM test_metadata_delete WHERE linestatus='O'", 30049);
        assertQuery("SELECT count(*) FROM \"test_metadata_delete$partitions\"", "SELECT 6");
        assertQuery("SELECT * FROM test_metadata_delete", "SELECT orderkey, linenumber, linestatus FROM lineitem WHERE linestatus <> 'O' AND linenumber <> 3");

        assertUpdate("DROP TABLE test_metadata_delete");
    }

    @Test
    public void testInSet()
    {
        testInSet(31);
        testInSet(35);
    }

    private void testInSet(int inCount)
    {
        String values = range(1, inCount + 1)
                .mapToObj(n -> format("(%s, %s)", n, n + 10))
                .collect(joining(", "));
        String inList = range(1, inCount + 1)
                .mapToObj(Integer::toString)
                .collect(joining(", "));

        assertUpdate("CREATE TABLE test_in_set (col1 INTEGER, col2 BIGINT)");
        assertUpdate(format("INSERT INTO test_in_set VALUES %s", values), inCount);
        // This proves that SELECTs with large IN phrases work correctly
        computeActual(format("SELECT col1 FROM test_in_set WHERE col1 IN (%s)", inList));
        assertUpdate("DROP TABLE test_in_set");
    }

    @Test
    public void testMaxInferredColumnDefaults()
    {
        String columns = IntStream.rangeClosed(1, 102)
                .mapToObj(i -> "c" + i + " varchar")
                .collect(joining(", "));
        String values = IntStream.rangeClosed(1, 102)
                .mapToObj(i -> "'v" + i + "'")
                .collect(joining(", "));
        try (TestTable table = newTrinoTable("test_max_inferred_column_defaults", "(" + columns + ") WITH (sorted_by = ARRAY['c102'], max_inferred_metrics_column_defaults = 100)")) {
            assertThat((String) computeScalar("SHOW CREATE TABLE " + table.getName()))
                    .contains("max_inferred_metrics_column_defaults = 100");
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (" + values + ")", 1);
            if (format == ORC) {
                assertThat(query("SELECT cardinality(value_counts), upper_bounds.\"100\", upper_bounds.\"101\", upper_bounds.\"102\" FROM \"" + table.getName() + "$files\""))
                        .matches("VALUES (BIGINT '101', VARCHAR 'v100', CAST(NULL AS varchar), VARCHAR 'v102')");
            }
        }
    }

    @Test
    public void testUpdatingMaxInferredMetricsColumnDefaults()
    {
        try (TestTable table = newTrinoTable("test_max_inferred_metrics_column_defaults", "(x int)")) {
            assertThat((String) computeScalar("SHOW CREATE TABLE " + table.getName()))
                    .doesNotContain("max_inferred_metrics_column_defaults = ");
            assertThat(getTableProperties(table.getName()))
                    .doesNotContainKey("write.metadata.metrics.max-inferred-column-defaults");

            assertUpdate("ALTER TABLE " + table.getName() + " SET PROPERTIES max_inferred_metrics_column_defaults = 5");
            assertThat((String) computeScalar("SHOW CREATE TABLE " + table.getName()))
                    .contains("max_inferred_metrics_column_defaults = 5");
            assertThat(getTableProperties(table.getName()))
                    .containsEntry("write.metadata.metrics.max-inferred-column-defaults", "5");

            assertUpdate("ALTER TABLE " + table.getName() + " SET PROPERTIES max_inferred_metrics_column_defaults = 1");
            assertThat((String) computeScalar("SHOW CREATE TABLE " + table.getName()))
                    .contains("max_inferred_metrics_column_defaults = 1");
            assertThat(getTableProperties(table.getName()))
                    .containsEntry("write.metadata.metrics.max-inferred-column-defaults", "1");

            assertUpdate("ALTER TABLE " + table.getName() + " SET PROPERTIES max_inferred_metrics_column_defaults = 0");
            assertThat((String) computeScalar("SHOW CREATE TABLE " + table.getName()))
                    .contains("max_inferred_metrics_column_defaults = 0");
            assertThat(getTableProperties(table.getName()))
                    .containsEntry("write.metadata.metrics.max-inferred-column-defaults", "0");

            assertUpdate("ALTER TABLE " + table.getName() + " SET PROPERTIES max_inferred_metrics_column_defaults = DEFAULT");
            assertThat((String) computeScalar("SHOW CREATE TABLE " + table.getName()))
                    .doesNotContain("max_inferred_metrics_column_defaults = ");
            assertThat(getTableProperties(table.getName()))
                    .doesNotContainKey("write.metadata.metrics.max-inferred-column-defaults");

            assertQueryFails(
                    "ALTER TABLE " + table.getName() + " SET PROPERTIES max_inferred_metrics_column_defaults = -1",
                    ".* max_inferred_metrics_column_defaults must be greater than or equal to 0");
        }
    }

    @Test
    public void testCreateTableWithMaxInferredMetricsColumnDefaults()
    {
        try (TestTable table = newTrinoTable("test_create_max_inferred_metrics_column_defaults", "(x int) WITH (max_inferred_metrics_column_defaults = 5)")) {
            assertThat((String) computeScalar("SHOW CREATE TABLE " + table.getName()))
                    .contains("max_inferred_metrics_column_defaults = 5");
            assertThat(getTableProperties(table.getName()))
                    .containsEntry("write.metadata.metrics.max-inferred-column-defaults", "5");
        }

        assertQueryFails(
                "CREATE TABLE test_create_invalid_max_inferred_metrics_column_defaults (x int) WITH (max_inferred_metrics_column_defaults = -1)",
                ".* max_inferred_metrics_column_defaults must be greater than or equal to 0");
    }

    @Test
    public void testCreateTableAsSelectWithMaxInferredMetricsColumnDefaults()
    {
        try (TestTable table = newTrinoTable("test_ctas_max_inferred_metrics_column_defaults", "WITH (max_inferred_metrics_column_defaults = 5) AS SELECT 1 x")) {
            assertThat((String) computeScalar("SHOW CREATE TABLE " + table.getName()))
                    .contains("max_inferred_metrics_column_defaults = 5");
            assertThat(getTableProperties(table.getName()))
                    .containsEntry("write.metadata.metrics.max-inferred-column-defaults", "5");
        }

        assertQueryFails(
                "CREATE TABLE test_ctas_invalid_max_inferred_metrics_column_defaults WITH (max_inferred_metrics_column_defaults = -1) AS SELECT 1 x",
                ".* max_inferred_metrics_column_defaults must be greater than or equal to 0");
    }

    @Test
    public void testBasicTableStatistics()
    {
        String tableName = "test_basic_table_statistics";
        assertUpdate(format("CREATE TABLE %s (col REAL)", tableName));

        assertThat(query("SHOW STATS FOR " + tableName))
                .skippingTypesCheck()
                .matches("VALUES " +
                        "  ('col', 0e0, 0e0, 1e0, NULL, NULL, NULL), " +
                        "  (NULL, NULL, NULL, NULL, 0e0, NULL, NULL)");

        assertUpdate("INSERT INTO " + tableName + " VALUES -10", 1);
        assertUpdate("INSERT INTO " + tableName + " VALUES 100", 1);

        MaterializedResult result = computeActual("SHOW STATS FOR " + tableName);
        MaterializedResult expectedStatistics =
                resultBuilder(VARCHAR, DOUBLE, DOUBLE, DOUBLE, DOUBLE, VARCHAR, VARCHAR)
                        .row("col", null, 2.0, 0.0, null, "-10.0", "100.0")
                        .row(null, null, null, null, 2.0, null, null)
                        .build();
        if (format == AVRO) {
            expectedStatistics =
                    resultBuilder(VARCHAR, DOUBLE, DOUBLE, DOUBLE, DOUBLE, VARCHAR, VARCHAR)
                            .row("col", null, 2.0, 0.0, null, null, null)
                            .row(null, null, null, null, 2.0, null, null)
                            .build();
        }
        assertThat(result).containsExactlyElementsOf(expectedStatistics);

        assertUpdate("INSERT INTO " + tableName + " VALUES 200", 1);

        result = computeActual("SHOW STATS FOR " + tableName);
        expectedStatistics =
                resultBuilder(VARCHAR, DOUBLE, DOUBLE, DOUBLE, DOUBLE, VARCHAR, VARCHAR)
                        .row("col", null, 3.0, 0.0, null, "-10.0", "200.0")
                        .row(null, null, null, null, 3.0, null, null)
                        .build();
        if (format == AVRO) {
            expectedStatistics =
                    resultBuilder(VARCHAR, DOUBLE, DOUBLE, DOUBLE, DOUBLE, VARCHAR, VARCHAR)
                            .row("col", null, 3.0, 0.0, null, null, null)
                            .row(null, null, null, null, 3.0, null, null)
                            .build();
        }
        assertThat(result).containsExactlyElementsOf(expectedStatistics);

        assertUpdate("DROP TABLE " + tableName);
    }

    /**
     * @see TestIcebergStatistics
     */
    @Test
    public void testBasicAnalyze()
    {
        String tableName = "test_basic_analyze";

        assertUpdate("CREATE TABLE " + tableName + " AS SELECT * FROM tpch.tiny.region", 5);

        String statsWithNdv = format == AVRO
                ? ("VALUES " +
                "  ('regionkey', NULL, 5e0, 0e0, NULL, NULL, NULL), " +
                "  ('name', NULL, 5e0, 0e0, NULL, NULL, NULL), " +
                "  ('comment', NULL, 5e0, 0e0, NULL, NULL, NULL), " +
                "  (NULL, NULL, NULL, NULL, 5e0, NULL, NULL)")
                : ("VALUES " +
                "  ('regionkey', NULL, 5e0, 0e0, NULL, '0', '4'), " +
                "  ('name', " + (format == PARQUET ? "229e0" : "NULL") + ", 5e0, 0e0, NULL, NULL, NULL), " +
                "  ('comment', " + (format == PARQUET ? "661e0" : "NULL") + ", 5e0, 0e0, NULL, NULL, NULL), " +
                "  (NULL, NULL, NULL, NULL, 5e0, NULL, NULL)");

        assertThat(query("SHOW STATS FOR " + tableName)).skippingTypesCheck().matches(statsWithNdv);

        // ANALYZE the table
        assertUpdate("ANALYZE " + tableName);
        // After ANALYZE, NDV information present
        assertThat(query("SHOW STATS FOR " + tableName))
                .skippingTypesCheck()
                .matches(statsWithNdv);

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testMultipleColumnTableStatistics()
    {
        String tableName = "test_multiple_table_statistics";
        assertUpdate(format("CREATE TABLE %s (col1 REAL, col2 INTEGER, col3 DATE)", tableName));
        assertUpdate("INSERT INTO " + tableName + " VALUES (-10, -1, DATE '2019-06-28')", 1);
        assertUpdate("INSERT INTO " + tableName + " VALUES (100, 10, DATE '2020-01-01')", 1);

        MaterializedResult result = computeActual("SHOW STATS FOR " + tableName);

        MaterializedResult expectedStatistics =
                resultBuilder(VARCHAR, DOUBLE, DOUBLE, DOUBLE, DOUBLE, VARCHAR, VARCHAR)
                        .row("col1", null, 2.0, 0.0, null, "-10.0", "100.0")
                        .row("col2", null, 2.0, 0.0, null, "-1", "10")
                        .row("col3", null, 2.0, 0.0, null, "2019-06-28", "2020-01-01")
                        .row(null, null, null, null, 2.0, null, null)
                        .build();
        if (format == AVRO) {
            expectedStatistics = resultBuilder(VARCHAR, DOUBLE, DOUBLE, DOUBLE, DOUBLE, VARCHAR, VARCHAR)
                    .row("col1", null, 2.0, 0.0, null, null, null)
                    .row("col2", null, 2.0, 0.0, null, null, null)
                    .row("col3", null, 2.0, 0.0, null, null, null)
                    .row(null, null, null, null, 2.0, null, null)
                    .build();
        }
        assertThat(result).containsExactlyElementsOf(expectedStatistics);

        assertUpdate("INSERT INTO " + tableName + " VALUES (200, 20, DATE '2020-06-28')", 1);
        result = computeActual("SHOW STATS FOR " + tableName);
        expectedStatistics =
                resultBuilder(VARCHAR, DOUBLE, DOUBLE, DOUBLE, DOUBLE, VARCHAR, VARCHAR)
                        .row("col1", null, 3.0, 0.0, null, "-10.0", "200.0")
                        .row("col2", null, 3.0, 0.0, null, "-1", "20")
                        .row("col3", null, 3.0, 0.0, null, "2019-06-28", "2020-06-28")
                        .row(null, null, null, null, 3.0, null, null)
                        .build();
        if (format == AVRO) {
            expectedStatistics =
                    resultBuilder(VARCHAR, DOUBLE, DOUBLE, DOUBLE, DOUBLE, VARCHAR, VARCHAR)
                            .row("col1", null, 3.0, 0.0, null, null, null)
                            .row("col2", null, 3.0, 0.0, null, null, null)
                            .row("col3", null, 3.0, 0.0, null, null, null)
                            .row(null, null, null, null, 3.0, null, null)
                            .build();
        }
        assertThat(result).containsExactlyElementsOf(expectedStatistics);

        assertUpdate("INSERT INTO " + tableName + " VALUES " + IntStream.rangeClosed(21, 25)
                .mapToObj(i -> format("(200, %d, DATE '2020-07-%d')", i, i))
                .collect(joining(", ")), 5);

        assertUpdate("INSERT INTO " + tableName + " VALUES " + IntStream.rangeClosed(26, 30)
                .mapToObj(i -> format("(NULL, %d, DATE '2020-06-%d')", i, i))
                .collect(joining(", ")), 5);

        result = computeActual("SHOW STATS FOR " + tableName);

        expectedStatistics =
                resultBuilder(VARCHAR, DOUBLE, DOUBLE, DOUBLE, DOUBLE, VARCHAR, VARCHAR)
                        .row("col1", null, 3.0, 5.0 / 13.0, null, "-10.0", "200.0")
                        .row("col2", null, 13.0, 0.0, null, "-1", "30")
                        .row("col3", null, 12.0, 0.0, null, "2019-06-28", "2020-07-25")
                        .row(null, null, null, null, 13.0, null, null)
                        .build();
        if (format == AVRO) {
            expectedStatistics =
                    resultBuilder(VARCHAR, DOUBLE, DOUBLE, DOUBLE, DOUBLE, VARCHAR, VARCHAR)
                            .row("col1", null, 3.0, 0.1, null, null, null)
                            .row("col2", null, 13.0, 0.0, null, null, null)
                            .row("col3", null, 12.0, 1.0 / 13.0, null, null, null)
                            .row(null, null, null, null, 13.0, null, null)
                            .build();
        }
        assertThat(result).containsExactlyElementsOf(expectedStatistics);

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testPartitionedTableStatistics()
    {
        assertUpdate("CREATE TABLE iceberg.tpch.test_partitioned_table_statistics (col1 REAL, col2 BIGINT) WITH (partitioning = ARRAY['col2'])");

        assertUpdate("INSERT INTO test_partitioned_table_statistics VALUES (-10, -1)", 1);
        assertUpdate("INSERT INTO test_partitioned_table_statistics VALUES (100, 10)", 1);

        MaterializedResult result = computeActual("SHOW STATS FOR iceberg.tpch.test_partitioned_table_statistics");
        assertThat(result.getRowCount()).isEqualTo(3);

        MaterializedRow row0 = result.getMaterializedRows().get(0);
        assertThat(row0.getField(0)).isEqualTo("col1");
        assertThat(row0.getField(3)).isEqualTo(0.0);
        if (format != AVRO) {
            assertThat(row0.getField(5)).isEqualTo("-10.0");
            assertThat(row0.getField(6)).isEqualTo("100.0");
        }
        else {
            assertThat(row0.getField(5)).isNull();
            assertThat(row0.getField(6)).isNull();
        }

        MaterializedRow row1 = result.getMaterializedRows().get(1);
        assertThat(row1.getField(0)).isEqualTo("col2");
        assertThat(row1.getField(3)).isEqualTo(0.0);
        if (format != AVRO) {
            assertThat(row1.getField(5)).isEqualTo("-1");
            assertThat(row1.getField(6)).isEqualTo("10");
        }
        else {
            assertThat(row0.getField(5)).isNull();
            assertThat(row0.getField(6)).isNull();
        }

        MaterializedRow row2 = result.getMaterializedRows().get(2);
        assertThat(row2.getField(4)).isEqualTo(2.0);

        assertUpdate("INSERT INTO test_partitioned_table_statistics VALUES " + IntStream.rangeClosed(1, 5)
                .mapToObj(i -> format("(%d, 10)", i + 100))
                .collect(joining(", ")), 5);

        assertUpdate("INSERT INTO test_partitioned_table_statistics VALUES " + IntStream.rangeClosed(6, 10)
                .mapToObj(_ -> "(NULL, 10)")
                .collect(joining(", ")), 5);

        result = computeActual("SHOW STATS FOR iceberg.tpch.test_partitioned_table_statistics");
        assertThat(result.getRowCount()).isEqualTo(3);
        row0 = result.getMaterializedRows().get(0);
        assertThat(row0.getField(0)).isEqualTo("col1");
        if (format != AVRO) {
            assertThat((double) row0.getField(3)).isCloseTo(5.0 / 12.0, offset(1e-10));
            assertThat(row0.getField(5)).isEqualTo("-10.0");
            assertThat(row0.getField(6)).isEqualTo("105.0");
        }
        else {
            assertThat(row0.getField(3)).isEqualTo(0.1);
            assertThat(row0.getField(5)).isNull();
            assertThat(row0.getField(6)).isNull();
        }

        row1 = result.getMaterializedRows().get(1);
        assertThat(row1.getField(0)).isEqualTo("col2");
        if (format != AVRO) {
            assertThat(row1.getField(3)).isEqualTo(0.0);
            assertThat(row1.getField(5)).isEqualTo("-1");
            assertThat(row1.getField(6)).isEqualTo("10");
        }
        else {
            assertThat(row0.getField(3)).isEqualTo(0.1);
            assertThat(row0.getField(5)).isNull();
            assertThat(row0.getField(6)).isNull();
        }

        row2 = result.getMaterializedRows().get(2);
        assertThat(row2.getField(4)).isEqualTo(12.0);

        assertUpdate("INSERT INTO test_partitioned_table_statistics VALUES " + IntStream.rangeClosed(6, 10)
                .mapToObj(_ -> "(100, NULL)")
                .collect(joining(", ")), 5);

        result = computeActual("SHOW STATS FOR iceberg.tpch.test_partitioned_table_statistics");
        row0 = result.getMaterializedRows().get(0);
        assertThat(row0.getField(0)).isEqualTo("col1");
        if (format != AVRO) {
            assertThat(row0.getField(3)).isEqualTo(5.0 / 17.0);
            assertThat(row0.getField(5)).isEqualTo("-10.0");
            assertThat(row0.getField(6)).isEqualTo("105.0");
        }
        else {
            assertThat(row0.getField(3)).isEqualTo(0.1);
            assertThat(row0.getField(5)).isNull();
            assertThat(row0.getField(6)).isNull();
        }

        row1 = result.getMaterializedRows().get(1);
        assertThat(row1.getField(0)).isEqualTo("col2");
        if (format != AVRO) {
            assertThat(row1.getField(3)).isEqualTo(5.0 / 17.0);
            assertThat(row1.getField(5)).isEqualTo("-1");
            assertThat(row1.getField(6)).isEqualTo("10");
        }
        else {
            assertThat(row0.getField(3)).isEqualTo(0.1);
            assertThat(row0.getField(5)).isNull();
            assertThat(row0.getField(6)).isNull();
        }

        row2 = result.getMaterializedRows().get(2);
        assertThat(row2.getField(4)).isEqualTo(17.0);

        assertUpdate("DROP TABLE iceberg.tpch.test_partitioned_table_statistics");
    }

    @Test
    public void testPredicatePushdown()
    {
        QualifiedObjectName tableName = new QualifiedObjectName("iceberg", "tpch", "test_predicate");
        assertUpdate(format("CREATE TABLE %s (col1 BIGINT, col2 BIGINT, col3 BIGINT) WITH (partitioning = ARRAY['col2', 'col3'])", tableName));
        assertUpdate(format("INSERT INTO %s VALUES (1, 10, 100)", tableName), 1L);
        assertUpdate(format("INSERT INTO %s VALUES (2, 20, 200)", tableName), 1L);

        assertQuery(format("SELECT * FROM %s WHERE col1 = 1", tableName), "VALUES (1, 10, 100)");
        assertFilterPushdown(
                tableName,
                ImmutableMap.of("col1", singleValue(BIGINT, 1L)),
                ImmutableMap.of(),
                ImmutableMap.of("col1", singleValue(BIGINT, 1L)));

        assertQuery(format("SELECT * FROM %s WHERE col2 = 10", tableName), "VALUES (1, 10, 100)");
        assertFilterPushdown(
                tableName,
                ImmutableMap.of("col2", singleValue(BIGINT, 10L)),
                ImmutableMap.of("col2", singleValue(BIGINT, 10L)),
                ImmutableMap.of());

        assertQuery(format("SELECT * FROM %s WHERE col1 = 1 AND col2 = 10", tableName), "VALUES (1, 10, 100)");
        assertFilterPushdown(
                tableName,
                ImmutableMap.of("col1", singleValue(BIGINT, 1L), "col2", singleValue(BIGINT, 10L)),
                ImmutableMap.of("col2", singleValue(BIGINT, 10L)),
                ImmutableMap.of("col1", singleValue(BIGINT, 1L)));

        // Assert pushdown for an IN predicate with value count above the default compaction threshold
        List<Long> values = LongStream.range(1L, 1010L).boxed()
                .filter(index -> index != 20L)
                .collect(toImmutableList());
        assertThat(values).hasSizeGreaterThan(new IcebergConfig().getDomainCompactionThreshold());
        String valuesString = join(",", values.stream().map(Object::toString).collect(toImmutableList()));
        String inPredicate = "%s IN (" + valuesString + ")";
        assertQuery(
                format("SELECT * FROM %s WHERE %s AND %s", tableName, format(inPredicate, "col1"), format(inPredicate, "col2")),
                "VALUES (1, 10, 100)");

        assertFilterPushdown(
                tableName,
                ImmutableMap.of("col1", multipleValues(BIGINT, values), "col2", multipleValues(BIGINT, values)),
                ImmutableMap.of("col2", multipleValues(BIGINT, values)),
                // Unenforced predicate is simplified during split generation, but not reflected here
                ImmutableMap.of("col1", multipleValues(BIGINT, values)));

        assertUpdate("DROP TABLE " + tableName.objectName());
    }

    @Test
    public void testPredicateOnDataColumnIsNotPushedDown()
    {
        try (TestTable testTable = newTrinoTable(
                "test_predicate_on_data_column_is_not_pushed_down",
                "(a integer)")) {
            assertThat(query("SELECT * FROM " + testTable.getName() + " WHERE a = 10"))
                    .isNotFullyPushedDown(FilterNode.class);
            assertUpdate("INSERT INTO " + testTable.getName() + " VALUES 10", 1);
            assertThat(query("SELECT * FROM " + testTable.getName() + " WHERE a = 10"))
                    .isNotFullyPushedDown(FilterNode.class);
        }
    }

    @Test
    public void testPredicateOnDataColumnForPartitionedTableIsNotPushedDown()
    {
        try (TestTable testTable = newTrinoTable(
                "test_predicate_on_data_column_for_partitioned_table_is_not_pushed_down",
                "(a integer, dt date) WITH (partitioning = ARRAY['dt'])")) {
            assertThat(query("SELECT * FROM " + testTable.getName() + " WHERE a = 10"))
                    .isNotFullyPushedDown(FilterNode.class);
            assertUpdate("INSERT INTO " + testTable.getName() + " VALUES (10, date '2025-02-18')", 1);
            assertThat(query("SELECT * FROM " + testTable.getName() + " WHERE a = 10"))
                    .isNotFullyPushedDown(FilterNode.class);
        }
    }

    @Test
    public void testPredicatesWithStructuralTypes()
    {
        String tableName = "test_predicate_with_structural_types";
        assertUpdate("CREATE TABLE " + tableName + " (id INT, array_t ARRAY(BIGINT), map_t MAP(BIGINT, BIGINT), struct_t ROW(f1 BIGINT, f2 BIGINT))");
        assertUpdate(
                "INSERT INTO " + tableName + " VALUES " +
                        "(1, ARRAY[1, 2, 3], MAP(ARRAY[1,3], ARRAY[2,4]), ROW(1, 2)), " +
                        "(11, ARRAY[11, 12, 13], MAP(ARRAY[11, 13], ARRAY[12, 14]), ROW(11, 12)), " +
                        "(11, ARRAY[111, 112, 113], MAP(ARRAY[111, 13], ARRAY[112, 114]), ROW(111, 112)), " +
                        "(21, ARRAY[21, 22, 23], MAP(ARRAY[21, 23], ARRAY[22, 24]), ROW(21, 22))",
                4);

        assertQuery("SELECT id FROM " + tableName + " WHERE array_t = ARRAY[1, 2, 3]", "VALUES 1");
        assertQuery("SELECT id FROM " + tableName + " WHERE map_t = MAP(ARRAY[11, 13], ARRAY[12, 14])", "VALUES 11");
        assertQuery("SELECT id FROM " + tableName + " WHERE struct_t = ROW(21, 22)", "VALUES 21");
        assertQuery("SELECT struct_t.f1  FROM " + tableName + " WHERE id = 11 AND map_t = MAP(ARRAY[11, 13], ARRAY[12, 14])", "VALUES 11");

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testPartitionsTableWithColumnNameConflict()
    {
        testPartitionsTableWithColumnNameConflict(true);
        testPartitionsTableWithColumnNameConflict(false);
    }

    private void testPartitionsTableWithColumnNameConflict(boolean partitioned)
    {
        assertUpdate("DROP TABLE IF EXISTS test_partitions_with_conflict");
        assertUpdate("CREATE TABLE test_partitions_with_conflict (" +
                " p integer, " +
                " row_count integer, " +
                " record_count integer, " +
                " file_count integer, " +
                " total_size integer " +
                ") " +
                (partitioned ? "WITH(partitioning = ARRAY['p'])" : ""));

        assertUpdate("INSERT INTO test_partitions_with_conflict VALUES (11, 12, 13, 14, 15)", 1);

        // sanity check
        assertThat(query("SELECT * FROM test_partitions_with_conflict"))
                .matches("VALUES (11, 12, 13, 14, 15)");

        // test $partitions
        if (format != AVRO) {
            assertThat(query("SELECT * FROM \"test_partitions_with_conflict$partitions\""))
                    .matches("SELECT " +
                            (partitioned ? "CAST(ROW(11) AS row(p integer)), " : "") +
                            "BIGINT '1', " +
                            "BIGINT '1', " +
                            // total_size is not exactly deterministic, so grab whatever value there is
                            "(SELECT total_size FROM \"test_partitions_with_conflict$partitions\"), " +
                            "CAST(" +
                            "  ROW (" +
                            (partitioned ? "" : "  ROW(11, 11, 0, NULL), ") +
                            "    ROW(12, 12, 0, NULL), " +
                            "    ROW(13, 13, 0, NULL), " +
                            "    ROW(14, 14, 0, NULL), " +
                            "    ROW(15, 15, 0, NULL) " +
                            "  ) " +
                            "  AS row(" +
                            (partitioned ? "" : "    p row(min integer, max integer, null_count bigint, nan_count bigint), ") +
                            "    row_count row(min integer, max integer, null_count bigint, nan_count bigint), " +
                            "    record_count row(min integer, max integer, null_count bigint, nan_count bigint), " +
                            "    file_count row(min integer, max integer, null_count bigint, nan_count bigint), " +
                            "    total_size row(min integer, max integer, null_count bigint, nan_count bigint) " +
                            "  )" +
                            ")");
        }
        else {
            assertThat(query("SELECT * FROM \"test_partitions_with_conflict$partitions\""))
                    .matches("SELECT " +
                            (partitioned ? "CAST(ROW(11) AS row(p integer)), " : "") +
                            "BIGINT '1', " +
                            "BIGINT '1', " +
                            // total_size is not exactly deterministic, so grab whatever value there is
                            "(SELECT total_size FROM \"test_partitions_with_conflict$partitions\"), " +
                            "CAST(" +
                            "  ROW (" +
                            (partitioned ? "" : "  NULL, ") +
                            "    NULL, " +
                            "    NULL, " +
                            "    NULL, " +
                            "    NULL " +
                            "  ) " +
                            " AS row(" +
                            (partitioned ? "" : "    p row(min integer, max integer, null_count bigint, nan_count bigint), ") +
                            "    row_count row(min integer, max integer, null_count bigint, nan_count bigint), " +
                            "    record_count row(min integer, max integer, null_count bigint, nan_count bigint), " +
                            "    file_count row(min integer, max integer, null_count bigint, nan_count bigint), " +
                            "    total_size row(min integer, max integer, null_count bigint, nan_count bigint) " +
                            "  )" +
                            ")");
        }

        assertUpdate("DROP TABLE test_partitions_with_conflict");
    }

    private void assertFilterPushdown(
            QualifiedObjectName tableName,
            Map<String, Domain> filter,
            Map<String, Domain> expectedEnforcedPredicate,
            Map<String, Domain> expectedUnenforcedPredicate)
    {
        Metadata metadata = getQueryRunner().getPlannerContext().getMetadata();

        newTransaction().execute(getSession(), session -> {
            TableHandle table = metadata.getTableHandle(session, tableName)
                    .orElseThrow(() -> new TableNotFoundException(tableName.asSchemaTableName()));

            Map<String, ColumnHandle> columns = metadata.getColumnHandles(session, table);
            TupleDomain<ColumnHandle> domains = TupleDomain.withColumnDomains(
                    filter.entrySet().stream()
                            .collect(toImmutableMap(entry -> columns.get(entry.getKey()), Entry::getValue)));

            Optional<ConstraintApplicationResult<TableHandle>> result = metadata.applyFilter(session, table, new Constraint(domains));

            assertThat((expectedUnenforcedPredicate == null && expectedEnforcedPredicate == null)).isEqualTo(result.isEmpty());

            if (result.isPresent()) {
                IcebergTableHandle newTable = (IcebergTableHandle) result.get().getHandle().connectorHandle();

                assertThat(newTable.getEnforcedPredicate()).isEqualTo(TupleDomain.withColumnDomains(expectedEnforcedPredicate.entrySet().stream()
                        .collect(toImmutableMap(entry -> columns.get(entry.getKey()), Entry::getValue))));

                assertThat(newTable.getUnenforcedPredicate()).isEqualTo(TupleDomain.withColumnDomains(expectedUnenforcedPredicate.entrySet().stream()
                        .collect(toImmutableMap(entry -> columns.get(entry.getKey()), Entry::getValue))));
            }
        });
    }

    @Test
    public void testCreateExternalTableWithNonExistingSchemaLocation()
            throws Exception
    {
        String schemaName = "test_schema_without_location" + randomNameSuffix();
        String schemaLocation = "/tmp/" + schemaName;

        fileSystem.createDirectory(Location.of(schemaLocation));
        assertUpdate("CREATE SCHEMA iceberg." + schemaName + " WITH (location = '" + schemaLocation + "')");
        fileSystem.deleteDirectory(Location.of(schemaLocation));

        String tableName = "test_create_external" + randomNameSuffix();
        String tableLocation = "/tmp/" + tableName;

        String schemaAndTableName = format("%s.%s", schemaName, tableName);
        assertUpdate("CREATE TABLE " + schemaAndTableName + " (a bigint, b varchar) WITH (location = '" + tableLocation + "')");

        assertUpdate(
                "INSERT INTO " + schemaAndTableName + "(a, b) VALUES" +
                        "(NULL, NULL)," +
                        "(-42, 'abc')," +
                        "(9223372036854775807, 'abcdefghijklmnopqrstuvwxyz')",
                3);
        assertThat(query("SELECT * FROM " + schemaAndTableName))
                .skippingTypesCheck()
                .matches("VALUES" +
                        "(NULL, NULL)," +
                        "(-42, 'abc')," +
                        "(9223372036854775807, 'abcdefghijklmnopqrstuvwxyz')");

        assertUpdate("DROP TABLE " + schemaAndTableName);
        assertUpdate("DROP SCHEMA " + schemaName);
    }

    @Test
    public void testCreateNestedPartitionedTable()
    {
        assertUpdate("CREATE TABLE test_nested_table_1 (" +
                " bool BOOLEAN" +
                ", int INTEGER" +
                ", arr ARRAY(VARCHAR)" +
                ", big BIGINT" +
                ", rl REAL" +
                ", dbl DOUBLE" +
                ", mp MAP(INTEGER, VARCHAR)" +
                ", dec DECIMAL(5,2)" +
                ", vc VARCHAR" +
                ", vb VARBINARY" +
                ", ts TIMESTAMP(6)" +
                ", tstz TIMESTAMP(6) WITH TIME ZONE" +
                ", str ROW(id INTEGER, vc VARCHAR)" +
                ", dt DATE)" +
                " WITH (partitioning = ARRAY['int'])");

        assertUpdate(
                "INSERT INTO test_nested_table_1 " +
                        " select true, 1, array['uno', 'dos', 'tres'], BIGINT '1', REAL '1.0', DOUBLE '1.0', map(array[1,2,3,4], array['ek','don','teen','char'])," +
                        " CAST(1.0 as DECIMAL(5,2))," +
                        " 'one', VARBINARY 'binary0/1values',\n" +
                        " TIMESTAMP '2021-07-24 02:43:57.348000'," +
                        " TIMESTAMP '2021-07-24 02:43:57.348000 UTC'," +
                        " (CAST(ROW(null, 'this is a random value') AS ROW(int, varchar))), " +
                        " DATE '2021-07-24'",
                1);
        assertThat(computeActual("SELECT * from test_nested_table_1").getRowCount()).isEqualTo(1);

        if (format != AVRO) {
            assertThat(query("SHOW STATS FOR test_nested_table_1"))
                    .skippingTypesCheck()
                    .matches("VALUES " +
                            "  ('bool', NULL, 1e0, 0e0, NULL, 'true', 'true'), " +
                            "  ('int', NULL, 1e0, 0e0, NULL, '1', '1'), " +
                            "  ('arr', NULL, NULL, " + (format == ORC ? "0e0" : "NULL") + ", NULL, NULL, NULL), " +
                            "  ('big', NULL, 1e0, 0e0, NULL, '1', '1'), " +
                            "  ('rl', NULL, 1e0, 0e0, NULL, '1.0', '1.0'), " +
                            "  ('dbl', NULL, 1e0, 0e0, NULL, '1.0', '1.0'), " +
                            "  ('mp', NULL, NULL, " + (format == ORC ? "0e0" : "NULL") + ", NULL, NULL, NULL), " +
                            "  ('dec', NULL, 1e0, 0e0, NULL, '1.0', '1.0'), " +
                            "  ('vc', " + (format == PARQUET ? "108e0" : "NULL") + ", 1e0, 0e0, NULL, NULL, NULL), " +
                            "  ('vb', " + (format == PARQUET ? "72e0" : "NULL") + ", 1e0, 0e0, NULL, NULL, NULL), " +
                            "  ('ts', NULL, 1e0, 0e0, NULL, '2021-07-24 02:43:57.348000', " + (format == ORC ? "'2021-07-24 02:43:57.348999'" : "'2021-07-24 02:43:57.348000'") + "), " +
                            "  ('tstz', NULL, 1e0, 0e0, NULL, '2021-07-24 02:43:57.348 UTC', '2021-07-24 02:43:57.348 UTC'), " +
                            "  ('str', NULL, NULL, " + (format == ORC ? "0e0" : "NULL") + ", NULL, NULL, NULL), " +
                            "  ('dt', NULL, 1e0, 0e0, NULL, '2021-07-24', '2021-07-24'), " +
                            "  (NULL, NULL, NULL, NULL, 1e0, NULL, NULL)");
        }
        else {
            assertThat(query("SHOW STATS FOR test_nested_table_1"))
                    .skippingTypesCheck()
                    .matches("VALUES " +
                            "  ('bool', NULL, 1e0, 0e0, NULL, NULL, NULL), " +
                            "  ('int', NULL, 1e0, 0e0, NULL, '1', '1'), " +
                            "  ('arr', NULL, NULL, NULL, NULL, NULL, NULL), " +
                            "  ('big', NULL, 1e0, 0e0, NULL, NULL, NULL), " +
                            "  ('rl', NULL, 1e0, 0e0, NULL, NULL, NULL), " +
                            "  ('dbl', NULL, 1e0, 0e0, NULL, NULL, NULL), " +
                            "  ('mp', NULL, NULL, NULL, NULL, NULL, NULL), " +
                            "  ('dec', NULL, 1e0, 0e0, NULL, NULL, NULL), " +
                            "  ('vc', NULL, 1e0, 0e0, NULL, NULL, NULL), " +
                            "  ('vb', NULL, 1e0, 0e0, NULL, NULL, NULL), " +
                            "  ('ts', NULL, 1e0, 0e0, NULL, NULL, NULL), " +
                            "  ('tstz', NULL, 1e0, 0e0, NULL, NULL, NULL), " +
                            "  ('str', NULL, NULL, NULL, NULL, NULL, NULL), " +
                            "  ('dt', NULL, 1e0, 0e0, NULL, NULL, NULL), " +
                            "  (NULL, NULL, NULL, NULL, 1e0, NULL, NULL)");
        }

        assertUpdate("DROP TABLE test_nested_table_1");

        assertUpdate("" +
                "CREATE TABLE test_nested_table_2 (" +
                " int INTEGER" +
                ", arr ARRAY(ROW(id INTEGER, vc VARCHAR))" +
                ", big BIGINT" +
                ", rl REAL" +
                ", dbl DOUBLE" +
                ", mp MAP(INTEGER, ARRAY(VARCHAR))" +
                ", dec DECIMAL(5,2)" +
                ", str ROW(id INTEGER, vc VARCHAR, arr ARRAY(INTEGER))" +
                ", vc VARCHAR)" +
                " WITH (partitioning = ARRAY['int'])");

        assertUpdate(
                "INSERT INTO test_nested_table_2 " +
                        " select 1, array[cast(row(1, null) as row(int, varchar)), cast(row(2, 'dos') as row(int, varchar))], BIGINT '1', REAL '1.0', DOUBLE '1.0', " +
                        "map(array[1,2], array[array['ek', 'one'], array['don', 'do', 'two']]), CAST(1.0 as DECIMAL(5,2)), " +
                        "CAST(ROW(1, 'this is a random value', null) AS ROW(int, varchar, array(int))), 'one'",
                1);
        assertThat(computeActual("SELECT * from test_nested_table_2").getRowCount()).isEqualTo(1);

        if (format != AVRO) {
            assertThat(query("SHOW STATS FOR test_nested_table_2"))
                    .skippingTypesCheck()
                    .matches("VALUES " +
                            "  ('int', NULL, 1e0, 0e0, NULL, '1', '1'), " +
                            "  ('arr', NULL, NULL, " + (format == ORC ? "0e0" : "NULL") + ", NULL, NULL, NULL), " +
                            "  ('big', NULL, 1e0, 0e0, NULL, '1', '1'), " +
                            "  ('rl', NULL, 1e0, 0e0, NULL, '1.0', '1.0'), " +
                            "  ('dbl', NULL, 1e0, 0e0, NULL, '1.0', '1.0'), " +
                            "  ('mp', NULL, NULL, " + (format == ORC ? "0e0" : "NULL") + ", NULL, NULL, NULL), " +
                            "  ('dec', NULL, 1e0, 0e0, NULL, '1.0', '1.0'), " +
                            "  ('vc', " + (format == PARQUET ? "108e0" : "NULL") + ", 1e0, 0e0, NULL, NULL, NULL), " +
                            "  ('str', NULL, NULL, " + (format == ORC ? "0e0" : "NULL") + ", NULL, NULL, NULL), " +
                            "  (NULL, NULL, NULL, NULL, 1e0, NULL, NULL)");
        }
        else {
            assertThat(query("SHOW STATS FOR test_nested_table_2"))
                    .skippingTypesCheck()
                    .matches("VALUES " +
                            "  ('int', NULL, 1e0, 0e0, NULL, '1', '1'), " +
                            "  ('arr', NULL, NULL, NULL, NULL, NULL, NULL), " +
                            "  ('big', NULL, 1e0, 0e0, NULL, NULL, NULL), " +
                            "  ('rl', NULL, 1e0, 0e0, NULL, NULL, NULL), " +
                            "  ('dbl', NULL, 1e0, 0e0, NULL, NULL, NULL), " +
                            "  ('mp', NULL, NULL, NULL, NULL, NULL, NULL), " +
                            "  ('dec', NULL, 1e0, 0e0, NULL, NULL, NULL), " +
                            "  ('vc', NULL, 1e0, 0e0, NULL, NULL, NULL), " +
                            "  ('str', NULL, NULL, NULL, NULL, NULL, NULL), " +
                            "  (NULL, NULL, NULL, NULL, 1e0, NULL, NULL)");
        }

        assertUpdate("CREATE TABLE test_nested_table_3 WITH (partitioning = ARRAY['int']) AS SELECT * FROM test_nested_table_2", 1);

        assertThat(computeActual("SELECT * FROM test_nested_table_3").getRowCount()).isEqualTo(1);

        assertThat(query("SHOW STATS FOR test_nested_table_3"))
                .matches("SHOW STATS FOR test_nested_table_2");

        assertUpdate("DROP TABLE test_nested_table_2");
        assertUpdate("DROP TABLE test_nested_table_3");
    }

    @Test
    public void testSerializableReadIsolation()
    {
        assertUpdate("CREATE TABLE test_read_isolation (x int)");
        assertUpdate("INSERT INTO test_read_isolation VALUES 123, 456", 2);

        withTransaction(session -> {
            assertQuery(session, "SELECT * FROM test_read_isolation", "VALUES 123, 456");

            assertUpdate("INSERT INTO test_read_isolation VALUES 789", 1);
            assertQuery("SELECT * FROM test_read_isolation", "VALUES 123, 456, 789");

            assertQuery(session, "SELECT * FROM test_read_isolation", "VALUES 123, 456");
        });

        assertQuery("SELECT * FROM test_read_isolation", "VALUES 123, 456, 789");

        assertUpdate("DROP TABLE test_read_isolation");
    }

    private void withTransaction(Consumer<Session> consumer)
    {
        transaction(getQueryRunner().getTransactionManager(), getQueryRunner().getPlannerContext().getMetadata(), getQueryRunner().getAccessControl())
                .readCommitted()
                .execute(getSession(), consumer);
    }

    @Test
    public void testOptimizedMetadataQueries()
    {
        Session session = Session.builder(getSession())
                .setSystemProperty("optimize_metadata_queries", "true")
                .build();

        assertUpdate("CREATE TABLE test_metadata_optimization (a BIGINT, b BIGINT, c BIGINT) WITH (PARTITIONING = ARRAY['b', 'c'])");

        assertUpdate("INSERT INTO test_metadata_optimization VALUES (5, 6, 7), (8, 9, 10)", 2);

        assertQuery(session, "SELECT DISTINCT b FROM test_metadata_optimization", "VALUES (6), (9)");
        assertQuery(session, "SELECT DISTINCT b, c FROM test_metadata_optimization", "VALUES (6, 7), (9, 10)");
        assertQuery(session, "SELECT DISTINCT b FROM test_metadata_optimization WHERE b < 7", "VALUES (6)");
        assertQuery(session, "SELECT DISTINCT b FROM test_metadata_optimization WHERE c > 8", "VALUES (9)");

        // Predicates on hidden columns are enforced by the split source, so the optimization must not apply
        assertQuery(session, "SELECT DISTINCT b, c FROM test_metadata_optimization WHERE \"$partition\".b = 6 AND \"$partition\".c = 7", "VALUES (6, 7)");
        assertQuery(session, "SELECT DISTINCT b, c FROM test_metadata_optimization WHERE \"$path\" = (SELECT \"$path\" FROM test_metadata_optimization WHERE a = 5)", "VALUES (6, 7)");
        assertQueryReturnsEmptyResult(session, "SELECT DISTINCT b, c FROM test_metadata_optimization WHERE \"$file_modified_time\" < TIMESTAMP '2000-01-01 00:00:00 UTC'");
        assertQuery(session, "SELECT DISTINCT b, c FROM test_metadata_optimization WHERE \"$spec_id\" = 0", "VALUES (6, 7), (9, 10)");
        assertQueryReturnsEmptyResult(session, "SELECT DISTINCT b, c FROM test_metadata_optimization WHERE \"$spec_id\" = 99");

        // Assert behavior after metadata delete
        assertUpdate("DELETE FROM test_metadata_optimization WHERE b = 6", 1);
        assertQuery(session, "SELECT DISTINCT b FROM test_metadata_optimization", "VALUES (9)");

        // Assert behavior after deleting the last row of a partition with a row-level delete
        assertUpdate("INSERT INTO test_metadata_optimization VALUES (11, 12, 13), (14, 12, 15)", 2);
        assertUpdate("DELETE FROM test_metadata_optimization WHERE b = 12 AND a = 11", 1);
        assertQuery(session, "SELECT DISTINCT b, c FROM test_metadata_optimization", "VALUES (9, 10), (12, 15)");

        assertUpdate("DROP TABLE test_metadata_optimization");
    }

    @Test
    public void testFileSizeInManifest()
            throws Exception
    {
        assertUpdate("CREATE TABLE test_file_size_in_manifest (" +
                "a_bigint bigint, " +
                "a_varchar varchar, " +
                "a_long_decimal decimal(38,20), " +
                "a_map map(varchar, integer))");

        assertUpdate(
                "INSERT INTO test_file_size_in_manifest VALUES " +
                        "(NULL, NULL, NULL, NULL), " +
                        "(42, 'some varchar value', DECIMAL '123456789123456789.123456789123456789', map(ARRAY['abc', 'def'], ARRAY[113, -237843832]))",
                2);

        MaterializedResult files = computeActual("SELECT file_path, record_count, file_size_in_bytes FROM \"test_file_size_in_manifest$files\"");
        long totalRecordCount = 0;
        for (MaterializedRow row : files.getMaterializedRows()) {
            String path = (String) row.getField(0);
            Long recordCount = (Long) row.getField(1);
            Long fileSizeInBytes = (Long) row.getField(2);

            totalRecordCount += recordCount;
            assertThat(fileSizeInBytes).isEqualTo(fileSize(path));
        }
        // Verify sum(record_count) to make sure we have all the files.
        assertThat(totalRecordCount).isEqualTo(2);
    }

    @Test
    public void testIncorrectIcebergFileSizes()
            throws Exception
    {
        // Create a table with a single insert
        assertUpdate("CREATE TABLE test_iceberg_file_size (x BIGINT)");
        assertUpdate("INSERT INTO test_iceberg_file_size VALUES (123), (456), (758)", 3);

        // Get manifest file
        MaterializedResult result = computeActual("SELECT path FROM \"test_iceberg_file_size$manifests\"");
        assertThat(result.getRowCount()).isEqualTo(1);
        String manifestFile = (String) result.getOnlyValue();

        // Read manifest file
        Schema schema;
        GenericData.Record entry = null;
        try (DataFileReader<GenericData.Record> dataFileReader = readManifestFile(manifestFile)) {
            schema = dataFileReader.getSchema();
            int recordCount = 0;
            while (dataFileReader.hasNext()) {
                entry = dataFileReader.next();
                recordCount++;
            }
            assertThat(recordCount).isEqualTo(1);
        }

        // Alter data file entry to store incorrect file size
        GenericData.Record dataFile = (GenericData.Record) entry.get("data_file");
        long alteredValue = 50L;
        assertThat(dataFile.get("file_size_in_bytes"))
                .isNotEqualTo(alteredValue);
        dataFile.put("file_size_in_bytes", alteredValue);

        // Write altered metadata
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try (DataFileWriter<GenericData.Record> dataFileWriter = new DataFileWriter<>(new GenericDatumWriter<>(schema))) {
            dataFileWriter.create(schema, out);
            dataFileWriter.append(entry);
        }
        fileSystem.newOutputFile(Location.of(manifestFile)).createOrOverwrite(out.toByteArray());

        // Ignoring Iceberg provided file size makes the query succeed
        Session session = Session.builder(getSession())
                .setCatalogSessionProperty("iceberg", "use_file_size_from_metadata", "false")
                .build();
        assertQuery(session, "SELECT * FROM test_iceberg_file_size", "VALUES (123), (456), (758)");

        // Using Iceberg provided file size fails the query
        assertQueryFails(
                "SELECT * FROM test_iceberg_file_size",
                "(Malformed ORC file\\. (Invalid file metadata|Invalid postscript).*)|(.*Malformed Parquet file.*)");

        assertUpdate("DROP TABLE test_iceberg_file_size");
    }

    protected DataFileReader<GenericData.Record> readManifestFile(String location)
            throws IOException
    {
        Path tempFile = getDistributedQueryRunner().getCoordinator().getBaseDataDir().resolve(randomUUID() + "-manifest-copy");
        try (InputStream inputStream = fileSystem.newInputFile(Location.of(location)).newStream()) {
            Files.copy(inputStream, tempFile);
        }
        return new DataFileReader<>(tempFile.toFile(), new GenericDatumReader<>());
    }

    @Test
    public void testSplitPruningForFilterOnPartitionColumn()
    {
        String tableName = "nation_partitioned_pruning";

        assertUpdate("DROP TABLE IF EXISTS " + tableName);

        // disable writes redistribution to have predictable number of files written per partition (one).
        Session noRedistributeWrites = Session.builder(getSession())
                .setSystemProperty("redistribute_writes", "false")
                .build();

        assertUpdate(noRedistributeWrites, "CREATE TABLE " + tableName + " WITH (partitioning = ARRAY['regionkey']) AS SELECT * FROM nation", 25);

        // sanity check that table contains exactly 5 files
        assertThat(query("SELECT count(*) FROM \"" + tableName + "$files\"")).matches("VALUES CAST(5 AS BIGINT)");

        verifySplitCount("SELECT * FROM " + tableName, 5);
        verifySplitCount("SELECT * FROM " + tableName + " WHERE regionkey = 3", 1);
        verifySplitCount("SELECT * FROM " + tableName + " WHERE regionkey < 2", 2);
        verifySplitCount("SELECT * FROM " + tableName + " WHERE regionkey < 0", 0);
        verifySplitCount("SELECT * FROM " + tableName + " WHERE regionkey > 1 AND regionkey < 4", 2);
        verifySplitCount("SELECT * FROM " + tableName + " WHERE regionkey % 5 = 3", 1);

        assertUpdate("DROP TABLE " + tableName);

        // Partition by multiple columns
        assertUpdate(noRedistributeWrites, "CREATE TABLE " + tableName + " WITH (partitioning = ARRAY['regionkey', 'nationkey']) AS SELECT * FROM nation", 25);
        // Create 2 files per partition
        assertUpdate(noRedistributeWrites, "INSERT INTO " + tableName + " SELECT * FROM nation", 25);
        // sanity check that table contains exactly 50 files
        assertThat(computeScalar("SELECT count(*) FROM \"" + tableName + "$files\"")).isEqualTo(50L);

        verifySplitCount("SELECT * FROM " + tableName + " WHERE regionkey % 5 = 3", 10);
        verifySplitCount("SELECT * FROM " + tableName + " WHERE (regionkey * 2) - nationkey = 0", 6);

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testSplitPruningForAtTimeZoneFilterOnPartitionColumn()
    {
        String tableName = "test_split_pruning_at_timezone";

        assertUpdate("DROP TABLE IF EXISTS " + tableName);

        assertUpdate("CREATE TABLE " + tableName + " (id BIGINT, zone VARCHAR, ts TIMESTAMP(6) WITH TIME ZONE) WITH (partitioning = ARRAY['month(ts)'])");
        assertUpdate("INSERT INTO " + tableName + " VALUES " +
                "(1, 'UTC', TIMESTAMP '2025-01-15 10:00:00.000000 UTC'), " +
                "(2, 'Asia/Jerusalem', TIMESTAMP '2025-02-15 10:00:00.000000 UTC'), " +
                "(3, 'America/New_York', TIMESTAMP '2025-03-15 10:00:00.000000 UTC')", 3);

        // sanity check that table contains exactly one file per month partition
        assertThat(computeScalar("SELECT count(*) FROM \"" + tableName + "$files\"")).isEqualTo(3L);

        verifySplitCount("SELECT * FROM " + tableName, 3);

        // at_timezone changes only the zone a value is rendered in, never the instant, so comparisons
        // over it prune partitions exactly like comparisons on the column itself
        verifySplitCount("SELECT * FROM " + tableName + " WHERE at_timezone(ts, 'UTC') = TIMESTAMP '2025-01-15 10:00:00.000000 UTC'", 1);
        verifySplitCount("SELECT * FROM " + tableName + " WHERE at_timezone(ts, 'Asia/Jerusalem') < TIMESTAMP '2025-02-01 00:00:00.000000 UTC'", 1);
        // the zone argument may be a column, as in views exposing each row's timestamp in its own zone
        verifySplitCount("SELECT * FROM " + tableName + " WHERE at_timezone(ts, zone) = TIMESTAMP '2025-01-15 10:00:00.000000 UTC'", 1);
        verifySplitCount("SELECT * FROM " + tableName + " WHERE at_timezone(ts, zone) BETWEEN TIMESTAMP '2025-02-01 00:00:00.000000 UTC' AND TIMESTAMP '2025-02-28 00:00:00.000000 UTC'", 1);
        verifySplitCount("SELECT * FROM " + tableName + " WHERE at_timezone(ts, zone) < TIMESTAMP '2020-01-01 00:00:00.000000 UTC'", 0);

        // A row with an invalid zone pins the pruning boundary. It is inserted after the checks
        // above because verifySplitCount cross-checks against a pushdown-disabled run, which would
        // evaluate the invalid zone on every row.
        assertUpdate("INSERT INTO " + tableName + " VALUES (4, 'bogus_zone', TIMESTAMP '2025-04-15 10:00:00.000000 UTC')", 1);

        // the invalid-zone row's partition is outside the derived instant range, so it is pruned
        // and never evaluated: the query succeeds
        MaterializedResultWithPlan pruned = getDistributedQueryRunner().executeWithPlan(
                getSession(),
                "SELECT id FROM " + tableName + " WHERE at_timezone(ts, zone) < TIMESTAMP '2025-02-01 00:00:00.000000 UTC'");
        assertThat(pruned.result().getOnlyValue()).isEqualTo(1L);
        verifySplitCount(pruned.queryId(), 1);

        // a non-deterministic disjunct prevents domain derivation: no pruning, the row is
        // evaluated, and the invalid zone fails the query
        assertQueryFails(
                "SELECT id FROM " + tableName + " WHERE at_timezone(ts, zone) < TIMESTAMP '2025-02-01 00:00:00.000000 UTC' OR rand() < 42",
                "'bogus_zone' is not a valid time zone");

        // a row with the matching instant but a null zone lands in the same partition as row 1, so
        // it survives pruning; the retained predicate evaluates to null for it and filters it out
        assertUpdate("INSERT INTO " + tableName + " VALUES (5, NULL, TIMESTAMP '2025-01-15 10:00:00.000000 UTC')", 1);
        assertThat(query("SELECT id FROM " + tableName + " WHERE at_timezone(ts, zone) = TIMESTAMP '2025-01-15 10:00:00.000000 UTC'"))
                .matches("VALUES BIGINT '1'");

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testSplitPruningForAtTimeZoneFilterWithDstAmbiguousValue()
    {
        String tableName = "test_split_pruning_at_timezone_dst";

        assertUpdate("DROP TABLE IF EXISTS " + tableName);

        // disable writes redistribution to have predictable number of files written per partition (one).
        Session noRedistributeWrites = Session.builder(getSession())
                .setSystemProperty("redistribute_writes", "false")
                .build();

        // The zone is a column: a constant zone is unwrapped by the comparison preimage rule before
        // pushdown, so only a column zone exercises the DomainTranslator derivation.
        assertUpdate("CREATE TABLE " + tableName + " (id BIGINT, zone VARCHAR, ts TIMESTAMP(6) WITH TIME ZONE) WITH (partitioning = ARRAY['month(ts)'])");
        // The wall time 2020-10-25 02:31:18 Europe/Warsaw is ambiguous: it occurs at 00:31:18 UTC
        // (CEST, before the DST fall-back) and again at 01:31:18 UTC (CET, after). Store a row at
        // each occurrence to verify pruning matches exactly the rows the comparison itself matches.
        assertUpdate(noRedistributeWrites, "INSERT INTO " + tableName + " VALUES " +
                "(1, 'Europe/Warsaw', TIMESTAMP '2020-10-25 00:31:18.000000 UTC'), " +
                "(2, 'Europe/Warsaw', TIMESTAMP '2020-10-25 01:31:18.000000 UTC'), " +
                "(3, 'Europe/Warsaw', TIMESTAMP '2020-11-15 10:00:00.000000 UTC')", 3);

        // an ambiguous literal resolves to a single instant (the earlier offset) during analysis;
        // the pruned plan must match exactly the same row as the comparison itself
        assertThat(query("SELECT id FROM " + tableName + " WHERE at_timezone(ts, zone) = TIMESTAMP '2020-10-25 02:31:18.000000 Europe/Warsaw'"))
                .matches("VALUES BIGINT '1'");
        verifySplitCount("SELECT * FROM " + tableName + " WHERE at_timezone(ts, zone) = TIMESTAMP '2020-10-25 02:31:18.000000 Europe/Warsaw'", 1);

        // a range spanning the repeated hour matches both occurrences
        assertThat(query("SELECT id FROM " + tableName + " WHERE at_timezone(ts, zone)" +
                " BETWEEN TIMESTAMP '2020-10-25 02:00:00.000000 Europe/Warsaw' AND TIMESTAMP '2020-10-25 03:00:00.000000 Europe/Warsaw'"))
                .matches("VALUES BIGINT '1', BIGINT '2'");
        verifySplitCount("SELECT * FROM " + tableName + " WHERE at_timezone(ts, zone)" +
                " BETWEEN TIMESTAMP '2020-10-25 02:00:00.000000 Europe/Warsaw' AND TIMESTAMP '2020-10-25 03:00:00.000000 Europe/Warsaw'", 1);

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testSplitPruningForFilterThroughProjection()
    {
        // The derived table carries its own WHERE clause, so the constraint is derived through both
        // the projection and the residual filter the connector cannot fully enforce. Primary
        // coverage is in TestDeriveTableScanConstraintThroughProject.
        String tableName = "test_split_pruning_through_projection";

        assertUpdate("DROP TABLE IF EXISTS " + tableName);

        assertUpdate("CREATE TABLE " + tableName + " (id BIGINT, part INTEGER) WITH (partitioning = ARRAY['part'])");
        assertUpdate("INSERT INTO " + tableName + " VALUES (1, 10), (2, 20), (3, 30), (4, 40)", 4);

        verifySplitCount("SELECT * FROM (SELECT id, CAST(part AS bigint) AS p FROM " + tableName + " WHERE id IS NOT NULL)" +
                " WHERE p BETWEEN 5 AND 15 OR p BETWEEN 25 AND 35", 2);

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testSplitPruningOnDataColumnForFilterThroughProjection()
    {
        try (TestTable table = newTrinoTable("test_split_pruning_data_column_through_projection", "(a integer, b integer)")) {
            for (int a : List.of(1, 2, 5, 10)) {
                assertUpdate("INSERT INTO " + table.getName() + " VALUES (" + a + ", 1)", 1);
            }
            int expectedSplitCount = supportsIcebergFileStatistics("integer") ? 2 : 4;
            verifySplitCount("SELECT a FROM (SELECT a, CAST(a AS bigint) AS e FROM " + table.getName() + ") WHERE e = 2 OR e BETWEEN 4 AND 7", expectedSplitCount);
            verifySplitCount("SELECT a FROM (SELECT a, CAST(a AS bigint) AS e FROM " + table.getName() + " WHERE b > 0) WHERE e = 2 OR e BETWEEN 4 AND 7", expectedSplitCount);
        }
    }

    @Test
    public void testAllAvailableTypes()
    {
        assertUpdate("CREATE TABLE test_all_types (" +
                "  a_boolean boolean, " +
                "  an_integer integer, " +
                "  a_bigint bigint, " +
                "  a_real real, " +
                "  a_double double, " +
                "  a_short_decimal decimal(5,2), " +
                "  a_long_decimal decimal(38,20), " +
                "  a_varchar varchar, " +
                "  a_varbinary varbinary, " +
                "  a_date date, " +
                "  a_time time(6), " +
                "  a_timestamp timestamp(6), " +
                "  a_timestamptz timestamp(6) with time zone, " +
                "  a_uuid uuid, " +
                "  a_variant variant, " +
                "  a_row row(id integer, vc varchar), " +
                "  an_array array(varchar), " +
                "  a_map map(integer, varchar) " +
                ")" +
                " WITH (FORMAT_VERSION = 3)");

        String values = "VALUES (" +
                "true, " +
                "1, " +
                "BIGINT '1', " +
                "REAL '1.0', " +
                "DOUBLE '1.0', " +
                "CAST(1.0 AS decimal(5,2)), " +
                "CAST(11.0 AS decimal(38,20)), " +
                "VARCHAR 'onefsadfdsf', " +
                "X'000102f0feff', " +
                "DATE '2021-07-24'," +
                "TIME '02:43:57.987654', " +
                "TIMESTAMP '2021-07-24 03:43:57.987654'," +
                "TIMESTAMP '2021-07-24 04:43:57.987654 UTC', " +
                "UUID '20050910-1330-11e9-ffff-2a86e4085a59', " +
                "CAST(42 as VARIANT), " +
                "CAST(ROW(42, 'this is a random value') AS ROW(id int, vc varchar)), " +
                "ARRAY[VARCHAR 'uno', 'dos', 'tres'], " +
                "map(ARRAY[1,2], ARRAY['ek', VARCHAR 'one'])) ";

        String nullValues = nCopies(18, "NULL").stream()
                .collect(joining(", ", "VALUES (", ")"));

        assertUpdate("INSERT INTO test_all_types " + values, 1);
        assertUpdate("INSERT INTO test_all_types " + nullValues, 1);

        // SELECT
        assertThat(query("SELECT * FROM test_all_types"))
                .matches(values + " UNION ALL " + nullValues);

        // SELECT with predicates
        assertThat(query("SELECT * FROM test_all_types WHERE " +
                "    a_boolean = true " +
                "AND an_integer = 1 " +
                "AND a_bigint = BIGINT '1' " +
                "AND a_real = REAL '1.0' " +
                "AND a_double = DOUBLE '1.0' " +
                "AND a_short_decimal = CAST(1.0 AS decimal(5,2)) " +
                "AND a_long_decimal = CAST(11.0 AS decimal(38,20)) " +
                "AND a_varchar = VARCHAR 'onefsadfdsf' " +
                "AND a_varbinary = X'000102f0feff' " +
                "AND a_date = DATE '2021-07-24' " +
                "AND a_time = TIME '02:43:57.987654' " +
                "AND a_timestamp = TIMESTAMP '2021-07-24 03:43:57.987654' " +
                "AND a_timestamptz = TIMESTAMP '2021-07-24 04:43:57.987654 UTC' " +
                "AND a_uuid = UUID '20050910-1330-11e9-ffff-2a86e4085a59' " +
                "AND a_variant = CAST(42 as VARIANT) " +
                "AND a_row = CAST(ROW(42, 'this is a random value') AS ROW(id int, vc varchar)) " +
                "AND an_array = ARRAY[VARCHAR 'uno', 'dos', 'tres'] " +
                "AND a_map = map(ARRAY[1,2], ARRAY['ek', VARCHAR 'one']) " +
                ""))
                .matches(values);

        assertThat(query("SELECT * FROM test_all_types WHERE " +
                "    a_boolean IS NULL " +
                "AND an_integer IS NULL " +
                "AND a_bigint IS NULL " +
                "AND a_real IS NULL " +
                "AND a_double IS NULL " +
                "AND a_short_decimal IS NULL " +
                "AND a_long_decimal IS NULL " +
                "AND a_varchar IS NULL " +
                "AND a_varbinary IS NULL " +
                "AND a_date IS NULL " +
                "AND a_time IS NULL " +
                "AND a_timestamp IS NULL " +
                "AND a_timestamptz IS NULL " +
                "AND a_uuid IS NULL " +
                "AND a_variant IS NULL " +
                "AND a_row IS NULL " +
                "AND an_array IS NULL " +
                "AND a_map IS NULL " +
                ""))
                .skippingTypesCheck()
                .matches(nullValues);

        // SHOW STATS
        if (format != AVRO) {
            assertThat(query("SHOW STATS FOR test_all_types"))
                    .skippingTypesCheck()
                    .matches("VALUES " +
                            "  ('a_boolean', NULL, 1e0, 0.5e0, NULL, 'true', 'true'), " +
                            "  ('an_integer', NULL, 1e0, 0.5e0, NULL, '1', '1'), " +
                            "  ('a_bigint', NULL, 1e0, 0.5e0, NULL, '1', '1'), " +
                            "  ('a_real', NULL, 1e0, 0.5e0, NULL, '1.0', '1.0'), " +
                            "  ('a_double', NULL, 1e0, 0.5e0, NULL, '1.0', '1.0'), " +
                            "  ('a_short_decimal', NULL, 1e0, 0.5e0, NULL, '1.0', '1.0'), " +
                            "  ('a_long_decimal', NULL, 1e0, 0.5e0, NULL, '11.0', '11.0'), " +
                            "  ('a_varchar', " + (format == PARQUET ? "229e0" : "NULL") + ", 1e0, 0.5e0, NULL, NULL, NULL), " +
                            "  ('a_varbinary', " + (format == PARQUET ? "112e0" : "NULL") + ", 1e0, 0.5e0, NULL, NULL, NULL), " +
                            "  ('a_date', NULL, 1e0, 0.5e0, NULL, '2021-07-24', '2021-07-24'), " +
                            "  ('a_time', NULL, 1e0, 0.5e0, NULL, NULL, NULL), " +
                            "  ('a_timestamp', NULL, 1e0, 0.5e0, NULL, " + (format == ORC ? "'2021-07-24 03:43:57.987000', '2021-07-24 03:43:57.987999'" : "'2021-07-24 03:43:57.987654', '2021-07-24 03:43:57.987654'") + "), " +
                            "  ('a_timestamptz', NULL, 1e0, 0.5e0, NULL, '2021-07-24 04:43:57.987 UTC', '2021-07-24 04:43:57.987 UTC'), " +
                            "  ('a_uuid', NULL, 1e0, 0.5e0, NULL, NULL, NULL), " +
                            "  ('a_variant', NULL, NULL, " + (format == ORC ? "0.5e0" : "NULL") + ", NULL, NULL, NULL), " +
                            "  ('a_row', NULL, NULL, " + (format == ORC ? "0.5" : "NULL") + ", NULL, NULL, NULL), " +
                            "  ('an_array', NULL, NULL, " + (format == ORC ? "0.5" : "NULL") + ", NULL, NULL, NULL), " +
                            "  ('a_map', NULL, NULL, " + (format == ORC ? "0.5" : "NULL") + ", NULL, NULL, NULL), " +
                            "  (NULL, NULL, NULL, NULL, 2e0, NULL, NULL)");
        }
        else {
            assertThat(query("SHOW STATS FOR test_all_types"))
                    .skippingTypesCheck()
                    .matches("VALUES " +
                            "  ('a_boolean', NULL, 1e0, 0.1e0, NULL, NULL, NULL), " +
                            "  ('an_integer', NULL, 1e0, 0.1e0, NULL, NULL, NULL), " +
                            "  ('a_bigint', NULL, 1e0, 0.1e0, NULL, NULL, NULL), " +
                            "  ('a_real', NULL, 1e0, 0.1e0, NULL, NULL, NULL), " +
                            "  ('a_double', NULL, 1e0, 0.1e0, NULL, NULL, NULL), " +
                            "  ('a_short_decimal', NULL, 1e0, 0.1e0, NULL, NULL, NULL), " +
                            "  ('a_long_decimal', NULL, 1e0, 0.1e0, NULL, NULL, NULL), " +
                            "  ('a_varchar', NULL, 1e0, 0.1e0, NULL, NULL, NULL), " +
                            "  ('a_varbinary', NULL, 1e0, 0.1e0, NULL, NULL, NULL), " +
                            "  ('a_date', NULL, 1e0, 0.1e0, NULL, NULL, NULL), " +
                            "  ('a_time', NULL, 1e0, 0.1e0, NULL, NULL, NULL), " +
                            "  ('a_timestamp', NULL, 1e0, 0.1e0, NULL, NULL, NULL), " +
                            "  ('a_timestamptz', NULL, 1e0, 0.1e0, NULL, NULL, NULL), " +
                            "  ('a_uuid', NULL, 1e0, 0.1e0, NULL, NULL, NULL), " +
                            "  ('a_variant', NULL, NULL, NULL, NULL, NULL, NULL), " +
                            "  ('a_row', NULL, NULL, NULL, NULL, NULL, NULL), " +
                            "  ('an_array', NULL, NULL, NULL, NULL, NULL, NULL), " +
                            "  ('a_map', NULL, NULL, NULL, NULL, NULL, NULL), " +
                            "  (NULL, NULL, NULL, NULL, 2e0, NULL, NULL)");
        }

        // ANALYZE
        assertUpdate("ANALYZE test_all_types");
        if (format != AVRO) {
            assertThat(query("SHOW STATS FOR test_all_types"))
                    .skippingTypesCheck()
                    .matches("VALUES " +
                            "  ('a_boolean', NULL, 1e0, 0.5e0, NULL, 'true', 'true'), " +
                            "  ('an_integer', NULL, 1e0, 0.5e0, NULL, '1', '1'), " +
                            "  ('a_bigint', NULL, 1e0, 0.5e0, NULL, '1', '1'), " +
                            "  ('a_real', NULL, 1e0, 0.5e0, NULL, '1.0', '1.0'), " +
                            "  ('a_double', NULL, 1e0, 0.5e0, NULL, '1.0', '1.0'), " +
                            "  ('a_short_decimal', NULL, 1e0, 0.5e0, NULL, '1.0', '1.0'), " +
                            "  ('a_long_decimal', NULL, 1e0, 0.5e0, NULL, '11.0', '11.0'), " +
                            "  ('a_varchar', " + (format == PARQUET ? "229e0" : "NULL") + ", 1e0, 0.5e0, NULL, NULL, NULL), " +
                            "  ('a_varbinary', " + (format == PARQUET ? "112e0" : "NULL") + ", 1e0, 0.5e0, NULL, NULL, NULL), " +
                            "  ('a_date', NULL, 1e0, 0.5e0, NULL, '2021-07-24', '2021-07-24'), " +
                            "  ('a_time', NULL, 1e0, 0.5e0, NULL, NULL, NULL), " +
                            "  ('a_timestamp', NULL, 1e0, 0.5e0, NULL, " + (format == ORC ? "'2021-07-24 03:43:57.987000', '2021-07-24 03:43:57.987999'" : "'2021-07-24 03:43:57.987654', '2021-07-24 03:43:57.987654'") + "), " +
                            "  ('a_timestamptz', NULL, 1e0, 0.5e0, NULL, '2021-07-24 04:43:57.987 UTC', '2021-07-24 04:43:57.987 UTC'), " +
                            "  ('a_uuid', NULL, 1e0, 0.5e0, NULL, NULL, NULL), " +
                            "  ('a_variant', NULL, NULL, " + (format == ORC ? "0.5e0" : "NULL") + ", NULL, NULL, NULL), " +
                            "  ('a_row', NULL, NULL, " + (format == ORC ? "0.5" : "NULL") + ", NULL, NULL, NULL), " +
                            "  ('an_array', NULL, NULL, " + (format == ORC ? "0.5" : "NULL") + ", NULL, NULL, NULL), " +
                            "  ('a_map', NULL, NULL, " + (format == ORC ? "0.5" : "NULL") + ", NULL, NULL, NULL), " +
                            "  (NULL, NULL, NULL, NULL, 2e0, NULL, NULL)");
        }
        else {
            assertThat(query("SHOW STATS FOR test_all_types"))
                    .skippingTypesCheck()
                    .matches("VALUES " +
                            "  ('a_boolean', NULL, 1e0, 0.1e0, NULL, NULL, NULL), " +
                            "  ('an_integer', NULL, 1e0, 0.1e0, NULL, NULL, NULL), " +
                            "  ('a_bigint', NULL, 1e0, 0.1e0, NULL, NULL, NULL), " +
                            "  ('a_real', NULL, 1e0, 0.1e0, NULL, NULL, NULL), " +
                            "  ('a_double', NULL, 1e0, 0.1e0, NULL, NULL, NULL), " +
                            "  ('a_short_decimal', NULL, 1e0, 0.1e0, NULL, NULL, NULL), " +
                            "  ('a_long_decimal', NULL, 1e0, 0.1e0, NULL, NULL, NULL), " +
                            "  ('a_varchar', NULL, 1e0, 0.1e0, NULL, NULL, NULL), " +
                            "  ('a_varbinary', NULL, 1e0, 0.1e0, NULL, NULL, NULL), " +
                            "  ('a_date', NULL, 1e0, 0.1e0, NULL, NULL, NULL), " +
                            "  ('a_time', NULL, 1e0, 0.1e0, NULL, NULL, NULL), " +
                            "  ('a_timestamp', NULL, 1e0, 0.1e0, NULL, NULL, NULL), " +
                            "  ('a_timestamptz', NULL, 1e0, 0.1e0, NULL, NULL, NULL), " +
                            "  ('a_uuid', NULL, 1e0, 0.1e0, NULL, NULL, NULL), " +
                            "  ('a_variant', NULL, NULL, NULL, NULL, NULL, NULL), " +
                            "  ('a_row', NULL, NULL, NULL, NULL, NULL, NULL), " +
                            "  ('an_array', NULL, NULL, NULL, NULL, NULL, NULL), " +
                            "  ('a_map', NULL, NULL, NULL, NULL, NULL, NULL), " +
                            "  (NULL, NULL, NULL, NULL, 2e0, NULL, NULL)");
        }

        // $partitions
        String schema = getSession().getSchema().orElseThrow();
        assertThat(query("SELECT column_name FROM information_schema.columns WHERE table_schema = '" + schema + "' AND table_name = 'test_all_types$partitions' "))
                .skippingTypesCheck()
                .matches("VALUES 'record_count', 'file_count', 'total_size', 'data'");
        if (format != AVRO) {
            assertThat(query("SELECT " +
                    "  record_count," +
                    "  file_count, " +
                    "  data.a_boolean, " +
                    "  data.an_integer, " +
                    "  data.a_bigint, " +
                    "  data.a_real, " +
                    "  data.a_double, " +
                    "  data.a_short_decimal, " +
                    "  data.a_long_decimal, " +
                    "  data.a_varchar, " +
                    "  data.a_varbinary, " +
                    "  data.a_date, " +
                    "  data.a_time, " +
                    "  data.a_timestamp, " +
                    "  data.a_timestamptz, " +
                    "  data.a_uuid " +
                    " FROM \"test_all_types$partitions\" "))
                    .matches(
                            "VALUES (" +
                                    "  BIGINT '2', " +
                                    "  BIGINT '2', " +
                                    "  CAST(ROW(true, true, 1, NULL) AS ROW(min boolean, max boolean, null_count bigint, nan_count bigint)), " +
                                    "  CAST(ROW(1, 1, 1, NULL) AS ROW(min integer, max integer, null_count bigint, nan_count bigint)), " +
                                    "  CAST(ROW(1, 1, 1, NULL) AS ROW(min bigint, max bigint, null_count bigint, nan_count bigint)), " +
                                    "  CAST(ROW(1, 1, 1, NULL) AS ROW(min real, max real, null_count bigint, nan_count bigint)), " +
                                    "  CAST(ROW(1, 1, 1, NULL) AS ROW(min double, max double, null_count bigint, nan_count bigint)), " +
                                    "  CAST(ROW(1, 1, 1, NULL) AS ROW(min decimal(5,2), max decimal(5,2), null_count bigint, nan_count bigint)), " +
                                    "  CAST(ROW(11, 11, 1, NULL) AS ROW(min decimal(38,20), max decimal(38,20), null_count bigint, nan_count bigint)), " +
                                    "  CAST(ROW('onefsadfdsf', 'onefsadfdsf', 1, NULL) AS ROW(min varchar, max varchar, null_count bigint, nan_count bigint)), " +
                                    (format == ORC ?
                                            "  CAST(ROW(NULL, NULL, 1, NULL) AS ROW(min varbinary, max varbinary, null_count bigint, nan_count bigint)), " :
                                            "  CAST(ROW(X'000102f0feff', X'000102f0feff', 1, NULL) AS ROW(min varbinary, max varbinary, null_count bigint, nan_count bigint)), ") +
                                    "  CAST(ROW(DATE '2021-07-24', DATE '2021-07-24', 1, NULL) AS ROW(min date, max date, null_count bigint, nan_count bigint)), " +
                                    "  CAST(ROW(TIME '02:43:57.987654', TIME '02:43:57.987654', 1, NULL) AS ROW(min time(6), max time(6), null_count bigint, nan_count bigint)), " +
                                    (format == ORC ?
                                            "  CAST(ROW(TIMESTAMP '2021-07-24 03:43:57.987000', TIMESTAMP '2021-07-24 03:43:57.987999', 1, NULL) AS ROW(min timestamp(6), max timestamp(6), null_count bigint, nan_count bigint)), " :
                                            "  CAST(ROW(TIMESTAMP '2021-07-24 03:43:57.987654', TIMESTAMP '2021-07-24 03:43:57.987654', 1, NULL) AS ROW(min timestamp(6), max timestamp(6), null_count bigint, nan_count bigint)), ") +
                                    (format == ORC ?
                                            "  CAST(ROW(TIMESTAMP '2021-07-24 04:43:57.987000 UTC', TIMESTAMP '2021-07-24 04:43:57.987999 UTC', 1, NULL) AS ROW(min timestamp(6) with time zone, max timestamp(6) with time zone, null_count bigint, nan_count bigint)), " :
                                            "  CAST(ROW(TIMESTAMP '2021-07-24 04:43:57.987654 UTC', TIMESTAMP '2021-07-24 04:43:57.987654 UTC', 1, NULL) AS ROW(min timestamp(6) with time zone, max timestamp(6) with time zone, null_count bigint, nan_count bigint)), ") +
                                    (format == ORC ?
                                            "  CAST(ROW(NULL, NULL, 1, NULL) AS ROW(min uuid, max uuid, null_count bigint, nan_count bigint)) " :
                                            "  CAST(ROW(UUID '20050910-1330-11e9-ffff-2a86e4085a59', UUID '20050910-1330-11e9-ffff-2a86e4085a59', 1, NULL) AS ROW(min uuid, max uuid, null_count bigint, nan_count bigint)) "
                                    ) +
                                    ")");
        }
        else {
            assertThat(query("SELECT " +
                    "  record_count," +
                    "  file_count, " +
                    "  data.a_boolean, " +
                    "  data.an_integer, " +
                    "  data.a_bigint, " +
                    "  data.a_real, " +
                    "  data.a_double, " +
                    "  data.a_short_decimal, " +
                    "  data.a_long_decimal, " +
                    "  data.a_varchar, " +
                    "  data.a_varbinary, " +
                    "  data.a_date, " +
                    "  data.a_time, " +
                    "  data.a_timestamp, " +
                    "  data.a_timestamptz, " +
                    "  data.a_uuid " +
                    " FROM \"test_all_types$partitions\" "))
                    .matches(
                            "VALUES (" +
                                    "  BIGINT '2', " +
                                    "  BIGINT '2', " +
                                    "  CAST(NULL AS ROW(min boolean, max boolean, null_count bigint, nan_count bigint)), " +
                                    "  CAST(NULL AS ROW(min integer, max integer, null_count bigint, nan_count bigint)), " +
                                    "  CAST(NULL AS ROW(min bigint, max bigint, null_count bigint, nan_count bigint)), " +
                                    "  CAST(NULL AS ROW(min real, max real, null_count bigint, nan_count bigint)), " +
                                    "  CAST(NULL AS ROW(min double, max double, null_count bigint, nan_count bigint)), " +
                                    "  CAST(NULL AS ROW(min decimal(5,2), max decimal(5,2), null_count bigint, nan_count bigint)), " +
                                    "  CAST(NULL AS ROW(min decimal(38,20), max decimal(38,20), null_count bigint, nan_count bigint)), " +
                                    "  CAST(NULL AS ROW(min varchar, max varchar, null_count bigint, nan_count bigint)), " +
                                    "  CAST(NULL AS ROW(min varbinary, max varbinary, null_count bigint, nan_count bigint)), " +
                                    "  CAST(NULL AS ROW(min date, max date, null_count bigint, nan_count bigint)), " +
                                    "  CAST(NULL AS ROW(min time(6), max time(6), null_count bigint, nan_count bigint)), " +
                                    "  CAST(NULL AS ROW(min timestamp(6), max timestamp(6), null_count bigint, nan_count bigint)), " +
                                    "  CAST(NULL AS ROW(min timestamp(6) with time zone, max timestamp(6) with time zone, null_count bigint, nan_count bigint)), " +
                                    "  CAST(NULL AS ROW(min uuid, max uuid, null_count bigint, nan_count bigint)) " +
                                    ")");
        }

        assertUpdate("DROP TABLE test_all_types");
    }

    @Test
    public void testVariantValueTypes()
    {
        try (TestTable table = newTrinoTable(
                "test_variant_value_types",
                "(v variant) WITH (FORMAT_VERSION = 3)")) {
            String values =
                    """
                    VALUES
                    CAST(NULL AS VARIANT),
                    CAST(true AS VARIANT),
                    CAST(TINYINT '1' AS VARIANT),
                    CAST(SMALLINT '1' AS VARIANT),
                    CAST(INTEGER '1' AS VARIANT),
                    CAST(BIGINT '1' AS VARIANT),
                    CAST(REAL '1.0' AS VARIANT),
                    CAST(DOUBLE '1.0' AS VARIANT),
                    CAST(DECIMAL '1.23' AS VARIANT),
                    CAST('hello' AS VARIANT),
                    CAST(X'000102f0feff' AS VARIANT),
                    CAST(DATE '2021-07-24' AS VARIANT),
                    CAST(TIME '02:43:57.987654' AS VARIANT),
                    CAST(TIMESTAMP '2021-07-24 03:43:57.987654' AS VARIANT),
                    CAST(TIMESTAMP '2021-07-24 03:43:57.987654321' AS VARIANT),
                    CAST(TIMESTAMP '2021-07-24 04:43:57.987654 UTC' AS VARIANT),
                    CAST(TIMESTAMP '2021-07-24 04:43:57.987654321 UTC' AS VARIANT),
                    CAST(UUID '20050910-1330-11e9-ffff-2a86e4085a59' AS VARIANT),
                    CAST(ARRAY['uno', 'dos'] AS VARIANT),
                    CAST(MAP(ARRAY['a', 'b'], ARRAY[1, 2]) AS VARIANT),
                    CAST(CAST(ROW(42, 'x') AS ROW(id integer, vc varchar)) AS VARIANT)
                    """;

            assertUpdate("INSERT INTO " + table.getName() + " " + values, 21);

            assertThat(query("SELECT * FROM " + table.getName()))
                    .matches(values);
        }
    }

    @Test
    public void testNestedVariant()
    {
        // Tests variant nested inside array and row types
        try (TestTable table = newTrinoTable(
                "test_nested_variant",
                "(" +
                        "variant_array array(variant), " +
                        "variant_row row(v variant, i integer)) " +
                        "WITH (FORMAT_VERSION = 3)")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (" +
                    "ARRAY[CAST(1 AS VARIANT), CAST('hello' AS VARIANT), CAST(NULL AS VARIANT)], " +
                    "CAST(ROW(42, 123) AS ROW(v variant, i integer)))", 1);
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (NULL, NULL)", 1);

            assertThat(query("SELECT * FROM " + table.getName()))
                    .matches(
                            """
                            VALUES (
                            ARRAY[CAST(1 AS VARIANT), CAST('hello' AS VARIANT), CAST(NULL AS VARIANT)],
                            CAST(ROW(42, 123) AS ROW(v variant, i integer))),
                            (NULL, NULL)
                            """);
        }
    }

    @Test
    public void testRepartitionDataOnCtas()
    {
        // identity partitioning column
        testRepartitionData(getSession(), "tpch.tiny.orders", true, "'orderstatus'", 3);
        // bucketing
        testRepartitionData(getSession(), "tpch.tiny.orders", true, "'bucket(custkey, 13)'", 13);
        // varchar-based
        testRepartitionData(getSession(), "tpch.tiny.orders", true, "'truncate(comment, 1)'", 35);
        // complex; would exceed 100 open writers limit in IcebergPageSink without write repartitioning
        testRepartitionData(getSession(), "tpch.tiny.orders", true, "'bucket(custkey, 4)', 'truncate(comment, 1)'", 131);
        // same column multiple times
        testRepartitionData(getSession(), "tpch.tiny.orders", true, "'truncate(comment, 1)', 'orderstatus', 'bucket(comment, 2)'", 180);
    }

    @Test
    public void testRepartitionDataOnInsert()
    {
        // identity partitioning column
        testRepartitionData(getSession(), "tpch.tiny.orders", false, "'orderstatus'", 3);
        // bucketing
        testRepartitionData(getSession(), "tpch.tiny.orders", false, "'bucket(custkey, 13)'", 13);
        // varchar-based
        testRepartitionData(getSession(), "tpch.tiny.orders", false, "'truncate(comment, 1)'", 35);
        // complex; would exceed 100 open writers limit in IcebergPageSink without write repartitioning
        testRepartitionData(getSession(), "tpch.tiny.orders", false, "'bucket(custkey, 4)', 'truncate(comment, 1)'", 131);
        // same column multiple times
        testRepartitionData(getSession(), "tpch.tiny.orders", false, "'truncate(comment, 1)', 'orderstatus', 'bucket(comment, 2)'", 180);
    }

    @Test
    public void testStatsBasedRepartitionDataOnCtas()
    {
        testStatsBasedRepartitionData(true);
    }

    @Test
    public void testStatsBasedRepartitionDataOnInsert()
    {
        testStatsBasedRepartitionData(false);
    }

    private void testStatsBasedRepartitionData(boolean ctas)
    {
        String catalog = getSession().getCatalog().orElseThrow();
        try (TestTable sourceTable = new TestTable(
                sql -> assertQuerySucceeds(
                        Session.builder(getSession())
                                .setCatalogSessionProperty(catalog, COLLECT_EXTENDED_STATISTICS_ON_WRITE, "true")
                                .build(),
                        sql),
                "temp_table_analyzed",
                "AS SELECT orderkey, custkey, orderstatus FROM tpch.\"sf0.03\".orders")) {
            Session sessionRepartitionMany = Session.builder(getSession())
                    .setSystemProperty(SCALE_WRITERS, "false")
                    .setSystemProperty(USE_PREFERRED_WRITE_PARTITIONING, "false")
                    .build();
            // Use DISTINCT to add data redistribution between source table and the writer. This makes it more likely that all writers get some data.
            String sourceRelation = "(SELECT DISTINCT orderkey, custkey, orderstatus FROM " + sourceTable.getName() + ")";
            testRepartitionData(
                    getSession(),
                    sourceRelation,
                    ctas,
                    "'orderstatus'",
                    3);
            // Test uses relatively small table (45K rows). When engine doesn't redistribute data for writes,
            // occasionally a worker node doesn't get any data and fewer files get created.
            assertEventually(new Duration(3, MINUTES), () -> {
                testRepartitionData(
                        sessionRepartitionMany,
                        sourceRelation,
                        ctas,
                        "'orderstatus'",
                        9);
            });
        }
    }

    private void testRepartitionData(Session session, String sourceRelation, boolean ctas, String partitioning, int expectedFiles)
    {
        String tableName = "repartition" +
                "_" + sourceRelation.replaceAll("[^a-zA-Z0-9]", "") +
                (ctas ? "ctas" : "insert") +
                "_" + partitioning.replaceAll("[^a-zA-Z0-9]", "") +
                "_" + randomNameSuffix();

        long rowCount = (long) computeScalar(session, "SELECT count(*) FROM " + sourceRelation);

        if (ctas) {
            assertUpdate(
                    session,
                    "CREATE TABLE " + tableName + " WITH (partitioning = ARRAY[" + partitioning + "]) " +
                            "AS SELECT * FROM " + sourceRelation,
                    rowCount);
        }
        else {
            assertUpdate(
                    session,
                    "CREATE TABLE " + tableName + " WITH (partitioning = ARRAY[" + partitioning + "]) " +
                            "AS SELECT * FROM " + sourceRelation + " WITH NO DATA",
                    0);
            // Use source table big enough so that there will be multiple pages being written.
            assertUpdate(session, "INSERT INTO " + tableName + " SELECT * FROM " + sourceRelation, rowCount);
        }

        // verify written data
        assertThat(query(session, "TABLE " + tableName))
                .skippingTypesCheck()
                .matches("SELECT * FROM " + sourceRelation);

        // verify data files, i.e. repartitioning took place
        assertThat(query(session, "SELECT count(*) FROM \"" + tableName + "$files\""))
                .matches("VALUES BIGINT '" + expectedFiles + "'");

        assertUpdate(session, "DROP TABLE " + tableName);
    }

    @Test
    public void testSplitPruningForFilterOnNonPartitionColumn()
    {
        WideDataMappingTable wideTable = createWideDataMappingTable();
        try (TestTable table = newTrinoTable("test_split_pruning_non_partitioned", "(row_id int, " + wideTable.columns() + ")")) {
            String tableName = table.getName();
            // Insert separately to ensure two files with one value each
            assertUpdate("INSERT INTO " + tableName + " VALUES (1, " + wideTable.sampleValues() + ")", 1);
            assertUpdate("INSERT INTO " + tableName + " VALUES (2, " + wideTable.highValues() + ")", 1);
            assertQuery("select count(*) from \"" + tableName + "$files\"", "VALUES 2");
            verifySplitCount("SELECT row_id FROM " + tableName, 2);

            List<DataMappingTestSetup> setups = wideTable.setups();
            for (int i = 0; i < setups.size(); i++) {
                DataMappingTestSetup testSetup = setups.get(i);
                String typeName = testSetup.getTrinoTypeName();
                String column = "col_" + i;
                String sampleValue = testSetup.getSampleValueLiteral();
                String highValue = testSetup.getHighValueLiteral();

                int expectedSplitCount = supportsIcebergFileStatistics(typeName) ? 1 : 2;
                verifySplitCount("SELECT row_id FROM " + tableName + " WHERE " + column + " = " + sampleValue, expectedSplitCount, typeName + ": = " + sampleValue);
                verifySplitCount("SELECT row_id FROM " + tableName + " WHERE " + column + " = " + highValue, expectedSplitCount, typeName + ": = " + highValue);

                // ORC max timestamp statistics are truncated to millisecond precision and then appended with 999 microseconds.
                // Therefore, sampleValue and highValue are within the max timestamp & there will be 2 splits.
                verifySplitCount("SELECT row_id FROM " + tableName + " WHERE " + column + " > " + sampleValue,
                        (format == ORC && typeName.contains("timestamp") ? 2 : expectedSplitCount),
                        typeName + ": > " + sampleValue);
                verifySplitCount("SELECT row_id FROM " + tableName + " WHERE " + column + " < " + highValue,
                        (format == ORC && typeName.contains("timestamp(6)") ? 2 : expectedSplitCount),
                        typeName + ": < " + highValue);
            }
        }
    }

    @Test
    public void testGetIcebergTableWithLegacyOrcBloomFilterProperties()
            throws IOException
    {
        String tableName = "test_get_table_with_legacy_orc_bloom_filter_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " AS SELECT 1 x, 'INDIA' y", 1);

        String tableLocation = getTableLocation(tableName);
        String metadataLocation = getLatestMetadataLocation(fileSystem, tableLocation);

        TableMetadata tableMetadata = TableMetadataParser.read(FILE_IO_FACTORY.create(fileSystem), metadataLocation);
        Map<String, String> newProperties = ImmutableMap.<String, String>builder()
                .putAll(tableMetadata.properties())
                .put("orc.bloom.filter.columns", "x,y") // legacy incorrect property
                .put("orc.bloom.filter.fpp", "0.2") // legacy incorrect property
                .buildOrThrow();
        TableMetadata newTableMetadata = newTableMetadata(
                tableMetadata.schema(),
                tableMetadata.spec(),
                tableMetadata.sortOrder(),
                tableMetadata.location(),
                newProperties);
        byte[] metadataJson = TableMetadataParser.toJson(newTableMetadata).getBytes(UTF_8);
        fileSystem.newOutputFile(Location.of(metadataLocation)).createOrOverwrite(metadataJson);

        assertThat((String) computeScalar("SHOW CREATE TABLE " + tableName))
                .contains("orc_bloom_filter_columns", "orc_bloom_filter_fpp");
    }

    protected abstract boolean supportsIcebergFileStatistics(String typeName);

    @Test
    public void testSplitPruningFromDataFileStatistics()
    {
        WideDataMappingTable wideTable = createWideDataMappingTable();
        try (TestTable table = newTrinoTable(
                "test_split_pruning_data_file_statistics",
                // Random double is needed to make sure rows are different. Otherwise compression may deduplicate rows, resulting in only one row group
                "(" + wideTable.columns() + ", r double) WITH (parquet_writer_row_group_size = '256B')")) {
            String tableName = table.getName();
            String values =
                    Stream.concat(
                                    nCopies(100, wideTable.sampleValues()).stream(),
                                    nCopies(100, wideTable.highValues()).stream())
                            .map(row -> "(" + row + ", rand())")
                            .collect(joining(", "));
            assertUpdate(withSmallRowGroups(getSession()), "INSERT INTO " + tableName + " VALUES " + values, 200);

            List<DataMappingTestSetup> setups = wideTable.setups();
            for (int i = 0; i < setups.size(); i++) {
                DataMappingTestSetup testSetup = setups.get(i);
                String typeName = testSetup.getTrinoTypeName();
                String column = "col_" + i;
                String sampleValue = testSetup.getSampleValueLiteral();
                String query = "SELECT " + column + ", r FROM " + tableName + " WHERE " + column + " = " + sampleValue;
                verifyPredicatePushdownDataRead(query, supportsRowGroupStatistics(typeName), typeName + ": = " + sampleValue);
            }
        }
    }

    private WideDataMappingTable createWideDataMappingTable()
    {
        List<DataMappingTestSetup> setups = testDataMappingSmokeTestDataProvider().stream()
                .filter(testSetup -> !testSetup.isUnsupportedType())
                .collect(toImmutableList());
        String columns = IntStream.range(0, setups.size())
                .mapToObj(i -> format("col_%d %s", i, setups.get(i).getTrinoTypeName()))
                .collect(joining(", "));
        String sampleValues = setups.stream()
                .map(DataMappingTestSetup::getSampleValueLiteral)
                .collect(joining(", "));
        String highValues = setups.stream()
                .map(DataMappingTestSetup::getHighValueLiteral)
                .collect(joining(", "));
        return new WideDataMappingTable(setups, columns, sampleValues, highValues);
    }

    private record WideDataMappingTable(List<DataMappingTestSetup> setups, String columns, String sampleValues, String highValues) {}

    protected abstract boolean supportsRowGroupStatistics(String typeName);

    @Test
    public void testPartitionOnlyScanPhysicalInputDataSize()
    {
        try (TestTable table = newTrinoTable(
                "test_partition_only_scan_input",
                "WITH (partitioning = ARRAY['part']) AS SELECT x, x % 3 part FROM UNNEST(sequence(1, 10000)) t(x)")) {
            // Reading only partition columns does not read data files
            OperatorStats partitionOnlyStats = getOperatorStats(executeWithQueryId("SELECT DISTINCT part FROM " + table.getName()));
            assertThat(partitionOnlyStats.getPhysicalInputPositions()).isEqualTo(10000);
            assertThat(partitionOnlyStats.getPhysicalInputDataSize().toBytes()).isZero();

            OperatorStats dataColumnStats = getOperatorStats(executeWithQueryId("SELECT DISTINCT x FROM " + table.getName()));
            assertThat(dataColumnStats.getPhysicalInputDataSize().toBytes()).isPositive();
        }
    }

    private void verifySplitCount(String query, int expectedSplitCount)
    {
        verifySplitCount(query, expectedSplitCount, query);
    }

    private void verifySplitCount(String query, int expectedSplitCount, String description)
    {
        MaterializedResultWithPlan selectAllPartitionsResult = getDistributedQueryRunner().executeWithPlan(getSession(), query);
        assertEqualsIgnoreOrder(selectAllPartitionsResult.result().getMaterializedRows(), computeActual(withoutPredicatePushdown(getSession()), query).getMaterializedRows());
        verifySplitCount(selectAllPartitionsResult.queryId(), expectedSplitCount, description);
    }

    private void verifyPredicatePushdownDataRead(@Language("SQL") String query, boolean supportsPushdown, String description)
    {
        MaterializedResultWithPlan resultWithPredicatePushdown = getDistributedQueryRunner().executeWithPlan(getSession(), query);
        MaterializedResultWithPlan resultWithoutPredicatePushdown = getDistributedQueryRunner().executeWithPlan(
                withoutPredicatePushdown(getSession()),
                query);
        assertEqualsIgnoreOrder(
                resultWithPredicatePushdown.result().getMaterializedRows(),
                resultWithoutPredicatePushdown.result().getMaterializedRows());

        DataSize withPushdownDataSize = getOperatorStats(resultWithPredicatePushdown.queryId()).getInputDataSize();
        DataSize withoutPushdownDataSize = getOperatorStats(resultWithoutPredicatePushdown.queryId()).getInputDataSize();
        if (supportsPushdown) {
            assertThat(withPushdownDataSize).as("%s", description).isLessThan(withoutPushdownDataSize);
        }
        else {
            assertThat(withPushdownDataSize).as("%s", description).isEqualTo(withoutPushdownDataSize);
        }
    }

    private Session withoutPredicatePushdown(Session session)
    {
        return Session.builder(session)
                .setSystemProperty("allow_pushdown_into_connectors", "false")
                .build();
    }

    private void verifySplitCount(QueryId queryId, long expectedSplitCount)
    {
        verifySplitCount(queryId, expectedSplitCount, queryId.toString());
    }

    private void verifySplitCount(QueryId queryId, long expectedSplitCount, String description)
    {
        checkArgument(expectedSplitCount >= 0);
        OperatorStats operatorStats = getOperatorStats(queryId);
        if (expectedSplitCount > 0) {
            assertThat(operatorStats.getTotalDrivers()).as("%s", description).isEqualTo(expectedSplitCount);
            assertThat(operatorStats.getPhysicalInputPositions()).as("%s", description).isGreaterThan(0);
            assertThat(operatorStats.getPhysicalInputReadTime().getValue()).as("%s", description).isGreaterThan(0);
        }
        else {
            // expectedSplitCount == 0
            assertThat(operatorStats.getTotalDrivers()).as("%s", description).isEqualTo(1);
            assertThat(operatorStats.getPhysicalInputPositions()).as("%s", description).isEqualTo(0);
            assertThat(operatorStats.getPhysicalInputReadTime().toMillis()).as("%s", description).isEqualTo(0);
        }
    }

    protected OperatorStats getOperatorStats(QueryId queryId)
    {
        try {
            return getDistributedQueryRunner().getCoordinator()
                    .getQueryManager()
                    .getFullQueryInfo(queryId)
                    .getQueryStats()
                    .getOperatorSummaries()
                    .stream()
                    .filter(summary -> summary.getOperatorType().startsWith("TableScan") || summary.getOperatorType().startsWith("Scan"))
                    .collect(onlyElement());
        }
        catch (NoSuchElementException e) {
            throw new RuntimeException("Couldn't find operator summary, probably due to query statistic collection error", e);
        }
    }

    @Override
    protected TestTable createTableWithDefaultColumns()
    {
        return new TestTable(
                getQueryRunner()::execute,
                "tpch.table",
                "(col_required BIGINT NOT NULL," +
                        "col_nullable BIGINT," +
                        "col_default BIGINT DEFAULT 43," +
                        "col_nonnull_default BIGINT DEFAULT 42 NOT NULL," +
                        "col_required2 BIGINT NOT NULL)" +
                        "WITH (format_version = 3)");
    }

    @Override
    protected Optional<DataMappingTestSetup> filterDataMappingSmokeTestData(DataMappingTestSetup dataMappingTestSetup)
    {
        String typeName = dataMappingTestSetup.getTrinoTypeName();
        if (typeName.equals("char(3)")) {
            return Optional.of(new DataMappingTestSetup(typeName, "'ab'", dataMappingTestSetup.getHighValueLiteral()));
        }
        return Optional.of(dataMappingTestSetup);
    }

    @Test
    public void testAmbiguousColumnsWithDots()
    {
        assertThatThrownBy(() -> assertUpdate("CREATE TABLE ambiguous (\"a.cow\" BIGINT, a ROW(cow BIGINT))"))
                .hasMessage("Invalid schema: multiple fields for name a.cow: 1 and 3");

        assertUpdate("CREATE TABLE ambiguous (\"a.cow\" BIGINT, b ROW(cow BIGINT))");
        assertThatThrownBy(() -> assertUpdate("ALTER TABLE ambiguous RENAME COLUMN b TO a"))
                .hasMessage("Failed to rename column: Invalid schema: multiple fields for name a.cow: 1 and 3");
        assertUpdate("DROP TABLE ambiguous");

        assertUpdate("CREATE TABLE ambiguous (a ROW(cow BIGINT))");
        assertThatThrownBy(() -> assertUpdate("ALTER TABLE ambiguous ADD COLUMN \"a.cow\" BIGINT"))
                .hasMessage("Failed to add column: Cannot add column, name already exists: a.cow");
        assertUpdate("DROP TABLE ambiguous");
    }

    @Test
    public void testSchemaEvolutionWithDereferenceProjections()
    {
        // Fields are identified uniquely based on unique id's. If a column is dropped and recreated with the same name it should not return dropped data.
        String tableName = "evolve_test_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " (dummy BIGINT, a row(b BIGINT, c VARCHAR))");
        assertUpdate("INSERT INTO " + tableName + " VALUES (1, ROW(1, 'abc'))", 1);
        assertUpdate("ALTER TABLE " + tableName + " DROP COLUMN a");
        assertUpdate("ALTER TABLE " + tableName + " ADD COLUMN a ROW(b VARCHAR, c BIGINT)");
        assertQuery("SELECT a.b FROM " + tableName, "VALUES NULL");
        assertUpdate("DROP TABLE " + tableName);

        // Verify changing subfield ordering does not revive dropped data
        assertUpdate("CREATE TABLE " + tableName + " (dummy BIGINT, a ROW(b BIGINT, c VARCHAR), d BIGINT) with (partitioning = ARRAY['d'])");
        assertUpdate("INSERT INTO " + tableName + " VALUES (1, ROW(2, 'abc'), 3)", 1);
        assertUpdate("ALTER TABLE " + tableName + " DROP COLUMN a");
        assertUpdate("ALTER TABLE " + tableName + " ADD COLUMN a ROW(c VARCHAR, b BIGINT)");
        assertUpdate("INSERT INTO " + tableName + " VALUES (4, 5, ROW('def', 6))", 1);
        assertQuery("SELECT a.b FROM " + tableName + " WHERE d = 3", "VALUES NULL");
        assertQuery("SELECT a.b FROM " + tableName + " WHERE d = 5", "VALUES 6");
        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testProjectionPushdownWithBetweenSymmetric()
    {
        try (TestTable table = newTrinoTable("test_projection_between_symmetric", "(value integer, bounds row(low integer, high integer))")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (5, ROW(0, 10)), (5, ROW(10, 0)), (20, ROW(0, 10))", 3);
            assertQuery("SELECT value + 1 BETWEEN SYMMETRIC bounds.low AND bounds.high FROM " + table.getName(), "VALUES true, true, false");
        }
    }

    @Test
    public void testProjectionPushdownWithOverlappingNestedFields()
    {
        try (TestTable table = newTrinoTable(
                "test_projection_pushdown_overlapping_",
                "(id INT, a ROW(b INT, c ROW(d INT, e VARCHAR, f ROW(g INT, h INT)), i INT))",
                ImmutableList.of(
                        "1, ROW(2, ROW(3, 'x', ROW(4, 5)), 6)",
                        "11, ROW(12, ROW(13, 'y', NULL), 16)",
                        "21, NULL"))) {
            // Fields of one row in an order different from the declared order
            assertThat(query("SELECT a.i, a.c.f.h, a.c.d, id, a.b FROM " + table.getName()))
                    .matches("VALUES (6, 5, 3, 1, 2), (16, NULL, 13, 11, 12), (NULL, NULL, NULL, 21, NULL)");
            // A nested field together with the row fields that contain it
            assertThat(query("SELECT a.c.f.g, CAST(a.c AS JSON), a.i, CAST(a AS JSON) FROM " + table.getName() + " WHERE a.c.e = 'x'"))
                    .matches("VALUES (4, JSON '{\"d\":3,\"e\":\"x\",\"f\":{\"g\":4,\"h\":5}}', 6, JSON '{\"b\":2,\"c\":{\"d\":3,\"e\":\"x\",\"f\":{\"g\":4,\"h\":5}},\"i\":6}')");
            assertThat(query("SELECT a.c.f.h, a.c.f, a.c.e FROM " + table.getName() + " WHERE a.c.d = 3"))
                    .matches("VALUES (5, CAST(ROW(4, 5) AS ROW(g INT, h INT)), VARCHAR 'x')");
            // The filter reads a field the output drops
            assertThat(query("SELECT a.i, a.c.f.g FROM " + table.getName() + " WHERE a.c.d = 3 AND a.b = 2"))
                    .matches("VALUES (6, 4)");
            // Nested fields of a table with row-level deletes
            assertUpdate("DELETE FROM " + table.getName() + " WHERE a.c.d = 3", 1);
            assertThat(query("SELECT a.c.e, a.i, a.c.d FROM " + table.getName()))
                    .matches("VALUES (VARCHAR 'y', 16, 13), (NULL, NULL, NULL)");
        }
    }

    @Test
    public void testProjectionPushdownWithNestedSchemaEvolution()
    {
        try (TestTable table = newTrinoTable(
                "test_projection_pushdown_evolution_",
                "(id INT, a ROW(b INT, c ROW(d INT, e VARCHAR), f VARCHAR))",
                ImmutableList.of("1, ROW(10, ROW(100, 'x'), 'k1')"))) {
            assertUpdate("ALTER TABLE " + table.getName() + " ADD COLUMN a.g INT");
            assertUpdate("ALTER TABLE " + table.getName() + " ADD COLUMN a.c.h INT");
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (2, ROW(20, ROW(200, 'y', 2000), 'k2', 2))", 1);
            // Added fields together with fields of the first file
            assertQuery("SELECT id, a.g, a.c.h, a.b, a.c.d FROM " + table.getName(), "VALUES (1, NULL, NULL, 10, 100), (2, 2, 2000, 20, 200)");
            assertQuery("SELECT a.c.d, a.f FROM " + table.getName() + " WHERE a.g IS NULL AND a.c.h IS NULL", "VALUES (100, 'k1')");

            assertUpdate("ALTER TABLE " + table.getName() + " RENAME COLUMN a.f TO renamed");
            assertUpdate("ALTER TABLE " + table.getName() + " ALTER COLUMN a.b SET DATA TYPE BIGINT");
            assertUpdate("ALTER TABLE " + table.getName() + " DROP COLUMN a.c.e");
            assertUpdate("ALTER TABLE " + table.getName() + " ADD COLUMN a.c.e VARCHAR");
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (3, ROW(30, ROW(300, 3000, 'z'), 'k3', 3))", 1);
            // Renamed, widened and re-added fields
            assertQuery(
                    "SELECT id, a.renamed, a.b, a.c.e, a.c.d FROM " + table.getName(),
                    "VALUES (1, 'k1', 10, NULL, 100), (2, 'k2', 20, NULL, 200), (3, 'k3', 30, 'z', 300)");
            assertQuery("SELECT a.c.e, a.g, a.c.h FROM " + table.getName() + " WHERE a.renamed <> 'k1' AND a.b >= 20", "VALUES (NULL, 2, 2000), ('z', 3, 3000)");
            // The whole row together with its fields
            assertThat(query("SELECT a.c.e, CAST(a AS JSON), a.g FROM " + table.getName() + " WHERE a.c.d = 300"))
                    .matches("VALUES (VARCHAR 'z', JSON '{\"b\":30,\"c\":{\"d\":300,\"h\":3000,\"e\":\"z\"},\"renamed\":\"k3\",\"g\":3}', 3)");
        }
    }

    @Test
    public void testProjectionPushdownWithNestedFieldsTimeTravel()
    {
        try (TestTable table = newTrinoTable(
                "test_projection_pushdown_time_travel_",
                "(id INT, a ROW(b INT, c ROW(d INT, e VARCHAR), f VARCHAR))",
                ImmutableList.of("1, ROW(10, ROW(100, 'x'), 'k1')"))) {
            long firstSnapshotId = getCurrentSnapshotId(table.getName());
            assertUpdate("ALTER TABLE " + table.getName() + " DROP COLUMN a.b");
            assertUpdate("ALTER TABLE " + table.getName() + " RENAME COLUMN a.f TO renamed");
            assertUpdate("ALTER TABLE " + table.getName() + " ADD COLUMN a.c.g INT");
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (2, ROW(ROW(200, 'y', 2000), 'k2'))", 1);
            long secondSnapshotId = getCurrentSnapshotId(table.getName());

            // The first snapshot is read with its own fields
            assertQuery("SELECT id, a.f, a.b, a.c.e, a.c.d FROM " + table.getName() + " FOR VERSION AS OF " + firstSnapshotId, "VALUES (1, 'k1', 10, 'x', 100)");
            assertQuery("SELECT a.c.d, a.b FROM " + table.getName() + " FOR VERSION AS OF " + firstSnapshotId + " WHERE a.f = 'k1' AND a.c.e = 'x'", "VALUES (100, 10)");
            assertQuery(
                    "SELECT id, a.renamed, a.c.g, a.c.d FROM " + table.getName() + " FOR VERSION AS OF " + secondSnapshotId,
                    "VALUES (1, 'k1', NULL, 100), (2, 'k2', 2000, 200)");
            // Both snapshots in one query
            assertQuery(
                    "SELECT new.id, old.a.b, new.a.c.g, old.a.c.d, new.a.renamed " +
                            "FROM " + table.getName() + " FOR VERSION AS OF " + firstSnapshotId + " old " +
                            "JOIN " + table.getName() + " new ON old.a.c.d = new.a.c.d",
                    "VALUES (1, 10, NULL, 100, 'k1')");
        }
    }

    @Test
    public void testProjectionPushdownWithNestedPartitionField()
    {
        try (TestTable table = newTrinoTable(
                "test_projection_pushdown_nested_partition_",
                "(id INT, a ROW(b INT, part VARCHAR, c ROW(d INT, inner_part INT, e VARCHAR))) WITH (partitioning = ARRAY['\"a.part\"', '\"a.c.inner_part\"'])",
                ImmutableList.of(
                        "1, ROW(10, 'p1', ROW(100, 1000, 'x'))",
                        "2, ROW(20, 'p2', ROW(200, 2000, 'y'))",
                        "3, ROW(30, 'p1', ROW(300, NULL, 'z'))"))) {
            // Partition fields together with fields read from the file
            assertQuery(
                    "SELECT a.part, a.b, a.c.inner_part, id, a.c.e FROM " + table.getName(),
                    "VALUES ('p1', 10, 1000, 1, 'x'), ('p2', 20, 2000, 2, 'y'), ('p1', 30, NULL, 3, 'z')");
            assertQuery("SELECT a.c.d, a.part FROM " + table.getName() + " WHERE a.part = 'p1' AND a.b > 10", "VALUES (300, 'p1')");
            assertQuery("SELECT a.b, a.c.e FROM " + table.getName() + " WHERE a.c.inner_part = 2000", "VALUES (20, 'y')");
            // A partition field together with the rows that contain it
            assertThat(query("SELECT a.c.inner_part, CAST(a.c AS JSON), a.part, CAST(a AS JSON) FROM " + table.getName() + " WHERE a.c.d = 100"))
                    .matches("VALUES (1000, JSON '{\"d\":100,\"inner_part\":1000,\"e\":\"x\"}', VARCHAR 'p1', JSON '{\"b\":10,\"part\":\"p1\",\"c\":{\"d\":100,\"inner_part\":1000,\"e\":\"x\"}}')");
            // Nested fields of a partitioned table with row-level deletes
            assertUpdate("DELETE FROM " + table.getName() + " WHERE a.c.d = 100", 1);
            assertQuery("SELECT a.part, a.c.e, a.b FROM " + table.getName(), "VALUES ('p2', 'y', 20), ('p1', 'z', 30)");
        }
    }

    @Test
    public void testReadArrayOfRowsWithoutReadableFields()
    {
        try (TestTable table = newTrinoTable(
                "test_array_of_rows_without_readable_fields_",
                "(id INT, " +
                        "items ARRAY(ROW(x INT)), " +
                        "array_first ROW(items ARRAY(ROW(x INT)), id INT, unused INT), " +
                        "array_last ROW(id INT, items ARRAY(ROW(x INT))))")) {
            assertUpdate(
                    "INSERT INTO " + table.getName() + " VALUES " +
                            "(1, NULL, ROW(NULL, 42, 0), ROW(42, NULL)), " +
                            "(2, ARRAY[ROW(7), ROW(8)], ROW(ARRAY[ROW(7), ROW(8)], 43, 0), ROW(43, ARRAY[ROW(7), ROW(8)]))",
                    2);
            for (String array : ImmutableList.of("items", "array_first.items", "array_last.items")) {
                assertUpdate("ALTER TABLE " + table.getName() + " ADD COLUMN " + array + ".element.y INT");
                assertUpdate("ALTER TABLE " + table.getName() + " DROP COLUMN " + array + ".element.x");
            }
            assertUpdate("ALTER TABLE " + table.getName() + " ADD COLUMN array_first.a INT");

            String nullItems = "CAST(NULL AS ARRAY(ROW(y INT)))";
            String items;
            if (format == PARQUET) {
                // Parquet reads an array as NULL when the file has no field of its elements
                items = nullItems;
            }
            else {
                items = "CAST(ARRAY[ROW(NULL), ROW(NULL)] AS ARRAY(ROW(y INT)))";
            }
            String arrayFirstType = "ROW(items ARRAY(ROW(y INT)), id INT, unused INT, a INT)";
            String arrayLastType = "ROW(id INT, items ARRAY(ROW(y INT)))";

            assertThat(query("SELECT id, items FROM " + table.getName()))
                    .matches("VALUES (1, %s), (2, %s)".formatted(nullItems, items));
            assertThat(query("SELECT array_first FROM " + table.getName()))
                    .matches("VALUES ROW(CAST(ROW(%s, 42, 0, NULL) AS %s)), ROW(CAST(ROW(%s, 43, 0, NULL) AS %s))".formatted(nullItems, arrayFirstType, items, arrayFirstType));
            assertThat(query("SELECT array_last FROM " + table.getName()))
                    .matches("VALUES ROW(CAST(ROW(42, %s) AS %s)), ROW(CAST(ROW(43, %s) AS %s))".formatted(nullItems, arrayLastType, items, arrayLastType));
            // The array is the last field read from the row
            assertThat(query("SELECT array_first.id, array_first.a, array_first.items FROM " + table.getName()))
                    .matches("VALUES (42, CAST(NULL AS INT), %s), (43, CAST(NULL AS INT), %s)".formatted(nullItems, items));
        }
    }

    @Test
    public void testProjectionPushdownAfterRename()
    {
        assertUpdate("CREATE TABLE projection_pushdown_after_rename (id INT, a ROW(b INT, c ROW (d INT)))");
        assertUpdate("INSERT INTO projection_pushdown_after_rename VALUES (1, ROW(2, ROW(3))), (11, ROW(12, ROW(13)))", 2);
        assertUpdate("INSERT INTO projection_pushdown_after_rename VALUES (21, ROW(22, ROW(23)))", 1);

        String expected = "VALUES (11, JSON '{\"b\":12,\"c\":{\"d\":13}}', 13)";
        assertQuery("SELECT id, CAST(a AS JSON), a.c.d FROM projection_pushdown_after_rename WHERE a.b = 12", expected);
        assertUpdate("ALTER TABLE projection_pushdown_after_rename RENAME COLUMN a TO row_t");
        assertQuery("SELECT id, CAST(row_t AS JSON), row_t.c.d FROM projection_pushdown_after_rename WHERE row_t.b = 12", expected);

        assertUpdate("DROP TABLE IF EXISTS projection_pushdown_after_rename");
    }

    @Test
    public void testProjectionPushdownOnPartitionedTables()
    {
        assertUpdate("CREATE TABLE table_with_partition_at_beginning (id BIGINT, root ROW(f1 BIGINT, f2 BIGINT)) WITH (partitioning = ARRAY['id'])");
        assertUpdate("INSERT INTO table_with_partition_at_beginning VALUES (1, ROW(1, 2)), (1, ROW(2, 3)), (1, ROW(3, 4))", 3);
        assertQuery("SELECT id, root.f2 FROM table_with_partition_at_beginning", "VALUES (1, 2), (1, 3), (1, 4)");
        assertUpdate("DROP TABLE table_with_partition_at_beginning");

        assertUpdate("CREATE TABLE table_with_partition_at_end (root ROW(f1 BIGINT, f2 BIGINT), id BIGINT) WITH (partitioning = ARRAY['id'])");
        assertUpdate("INSERT INTO table_with_partition_at_end VALUES (ROW(1, 2), 1), (ROW(2, 3), 1), (ROW(3, 4), 1)", 3);
        assertQuery("SELECT root.f2, id FROM table_with_partition_at_end", "VALUES (2, 1), (3, 1), (4, 1)");
        assertUpdate("DROP TABLE table_with_partition_at_end");
    }

    @Test
    public void testProjectionPushdownOnPartitionedTableWithComments()
    {
        assertUpdate("CREATE TABLE test_projection_pushdown_comments (id BIGINT COMMENT 'id', qid BIGINT COMMENT 'QID', root ROW(f1 BIGINT, f2 BIGINT) COMMENT 'root') WITH (partitioning = ARRAY['id'])");
        assertUpdate("INSERT INTO test_projection_pushdown_comments VALUES (1, 1, ROW(1, 2)), (1, 2, ROW(2, 3)), (1, 3, ROW(3, 4))", 3);
        assertQuery("SELECT id, root.f2 FROM test_projection_pushdown_comments", "VALUES (1, 2), (1, 3), (1, 4)");
        // Query with predicates on both nested and top-level columns (with partition column)
        assertQuery("SELECT id, root.f2 FROM test_projection_pushdown_comments WHERE id = 1 AND qid = 1 AND root.f1 = 1", "VALUES (1, 2)");
        // Query with predicates on both nested and top-level columns (no partition column)
        assertQuery("SELECT id, root.f2 FROM test_projection_pushdown_comments WHERE qid = 2 AND root.f1 = 2", "VALUES (1, 3)");
        // Query with predicates on top-level columns only
        assertQuery("SELECT id, root.f2 FROM test_projection_pushdown_comments WHERE id = 1 AND qid = 1", "VALUES (1, 2)");
        // Query with predicates on nested columns only
        assertQuery("SELECT id, root.f2 FROM test_projection_pushdown_comments WHERE root.f1 = 2", "VALUES (1, 3)");
        assertUpdate("DROP TABLE IF EXISTS test_projection_pushdown_comments");
    }

    @Test
    public void testMaxWriterTaskCount()
    {
        int workerCount = getQueryRunner().getNodeCount();
        checkState(workerCount > 1, "testMaxWriterTaskCount requires multiple workers");

        assertUpdate("CREATE TABLE test_max_writer_task_count_insert (id BIGINT) WITH (partitioning = ARRAY['id'])");

        Session session = Session.builder(getSession())
                // disable writer scaling for the test
                .setSystemProperty(SCALE_WRITERS, "false")
                .setSystemProperty(TASK_SCALE_WRITERS_ENABLED, "false")
                // limit number of writer tasks to 1
                .setSystemProperty(MAX_WRITER_TASK_COUNT, "1")
                .setSystemProperty(MAX_HASH_PARTITION_COUNT, Integer.toString(workerCount))
                .build();
        QueryId id = getDistributedQueryRunner()
                .executeWithPlan(session,
                        """
                        INSERT INTO test_max_writer_task_count_insert
                        SELECT * FROM TABLE(sequence(start => 0, stop => 100, step => 1))
                        """)
                .queryId();
        StagesInfo stagesInfo = getDistributedQueryRunner()
                .getCoordinator()
                .getFullQueryInfo(id)
                .getStages()
                .orElseThrow();
        StageId outputStageId = stagesInfo.getOutputStageId();
        StageInfo writerStage = stagesInfo.getSubStages(outputStageId).getFirst();
        assertThat(PlanNodeSearcher.searchFrom(writerStage.plan().getRoot()).whereIsInstanceOfAny(TableWriterNode.class).matches()).isTrue();
        assertThat(writerStage.tasks().size()).isEqualTo(1);

        assertUpdate("DROP TABLE IF EXISTS test_max_writer_task_count_insert");
    }

    @Test
    public void testOptimize()
            throws Exception
    {
        for (int formatVersion = IcebergConfig.FORMAT_VERSION_SUPPORT_MIN; formatVersion <= IcebergConfig.FORMAT_VERSION_SUPPORT_MAX; formatVersion++) {
            String tableName = "test_optimize_" + randomNameSuffix();
            assertUpdate("CREATE TABLE " + tableName + " (key integer, value varchar) WITH (format_version = " + formatVersion + ")");

            // DistributedQueryRunner sets node-scheduler.include-coordinator by default, so include coordinator
            int workerCount = getQueryRunner().getNodeCount();

            // optimize an empty table
            assertQuerySucceeds(withSingleWriterPerTask(getSession()), "ALTER TABLE " + tableName + " EXECUTE OPTIMIZE");
            assertThat(getActiveFiles(tableName)).isEmpty();

            assertUpdate("INSERT INTO " + tableName + " VALUES (11, 'eleven')", 1);
            assertUpdate("INSERT INTO " + tableName + " VALUES (12, 'zwölf')", 1);
            assertUpdate("INSERT INTO " + tableName + " VALUES (13, 'trzynaście')", 1);
            assertUpdate("INSERT INTO " + tableName + " VALUES (14, 'quatorze')", 1);
            assertUpdate("INSERT INTO " + tableName + " VALUES (15, 'пʼятнадцять')", 1);

            List<String> initialFiles = getActiveFiles(tableName);
            assertThat(initialFiles)
                    .hasSize(5)
                    // Verify we have sufficiently many test rows with respect to worker count.
                    .hasSizeGreaterThan(workerCount);

            // For optimize we need to set task_min_writer_count to 1, otherwise it will create more than one file.
            assertUpdate(
                    withSingleWriterPerTask(getSession()),
                    "ALTER TABLE " + tableName + " EXECUTE OPTIMIZE",
                    "VALUES ('rewritten_data_files_count', 5), ('removed_delete_files_count', 0), ('added_data_files_count', 1)");
            assertThat(query("SELECT sum(key), listagg(value, ' ') WITHIN GROUP (ORDER BY key) FROM " + tableName))
                    .matches("VALUES (BIGINT '65', VARCHAR 'eleven zwölf trzynaście quatorze пʼятнадцять')");
            List<String> updatedFiles = getActiveFiles(tableName);
            assertThat(updatedFiles)
                    .hasSizeBetween(1, workerCount)
                    .doesNotContainAnyElementsOf(initialFiles);
            // No files should be removed (this is expire_snapshots's job, when it exists)
            assertEqualsIgnoreOrder(getAllDataFilesFromTableDirectory(tableName), concat(initialFiles, updatedFiles));

            // optimize with low retention threshold, nothing should change
            // For optimize we need to set task_min_writer_count to 1, otherwise it will create more than one file.
            computeActual(withSingleWriterPerTask(getSession()), "ALTER TABLE " + tableName + " EXECUTE OPTIMIZE (file_size_threshold => '33B')");
            assertThat(query("SELECT sum(key), listagg(value, ' ') WITHIN GROUP (ORDER BY key) FROM " + tableName))
                    .matches("VALUES (BIGINT '65', VARCHAR 'eleven zwölf trzynaście quatorze пʼятнадцять')");
            assertThat(getActiveFiles(tableName)).isEqualTo(updatedFiles);
            assertEqualsIgnoreOrder(getAllDataFilesFromTableDirectory(tableName), concat(initialFiles, updatedFiles));

            // optimize with delimited procedure name
            assertQueryFails("ALTER TABLE " + tableName + " EXECUTE \"optimize\"", "Table procedure not registered: optimize");
            assertUpdate("ALTER TABLE " + tableName + " EXECUTE \"OPTIMIZE\"");
            // optimize with delimited parameter name (and procedure name)
            assertUpdate("ALTER TABLE " + tableName + " EXECUTE \"OPTIMIZE\" (\"file_size_threshold\" => '33B')"); // TODO (https://github.com/trinodb/trino/issues/11326) this should fail
            assertUpdate("ALTER TABLE " + tableName + " EXECUTE \"OPTIMIZE\" (\"FILE_SIZE_THRESHOLD\" => '33B')");
            assertUpdate("DROP TABLE " + tableName);
        }
    }

    @Test
    public void testOptimizeMaterializedView()
            throws Exception
    {
        String tableName = "test_optimize_mv_src_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " (key integer, value varchar)");
        String mvName = "test_optimize_mv_" + randomNameSuffix();
        assertUpdate("CREATE MATERIALIZED VIEW " + mvName + " AS SELECT * FROM " + tableName);

        // DistributedQueryRunner sets node-scheduler.include-coordinator by default, so include coordinator
        int workerCount = getQueryRunner().getNodeCount();

        // optimize an empty storage table
        assertQuerySucceeds(withSingleWriterPerTask(getSession()), "ALTER MATERIALIZED VIEW " + mvName + " EXECUTE OPTIMIZE");
        assertThat(getSnapshotIds(mvName)).isEmpty();

        assertUpdate("INSERT INTO " + tableName + " VALUES (11, 'eleven')", 1);
        assertUpdate("REFRESH MATERIALIZED VIEW " + mvName, 1);
        assertUpdate("INSERT INTO " + tableName + " VALUES (12, 'zwölf')", 1);
        assertUpdate("REFRESH MATERIALIZED VIEW " + mvName, 1);
        assertUpdate("INSERT INTO " + tableName + " VALUES (13, 'trzynaście')", 1);
        assertUpdate("REFRESH MATERIALIZED VIEW " + mvName, 1);
        assertUpdate("INSERT INTO " + tableName + " VALUES (14, 'quatorze')", 1);
        assertUpdate("REFRESH MATERIALIZED VIEW " + mvName, 1);
        assertUpdate("INSERT INTO " + tableName + " VALUES (15, 'пʼятнадцять')", 1);
        assertUpdate("REFRESH MATERIALIZED VIEW " + mvName, 1);

        List<String> initialFiles = getActiveFiles(mvName);
        assertThat(initialFiles)
                .hasSize(5)
                // Verify we have sufficiently many test rows with respect to worker count.
                .hasSizeGreaterThan(workerCount);

        // For optimize we need to set task_min_writer_count to 1, otherwise it will create more than one file.
        assertUpdate(
                withSingleWriterPerTask(getSession()),
                "ALTER MATERIALIZED VIEW " + mvName + " EXECUTE OPTIMIZE",
                "VALUES ('rewritten_data_files_count', 5), ('removed_delete_files_count', 0), ('added_data_files_count', 1)");
        assertThat(query("SELECT sum(key), listagg(value, ' ') WITHIN GROUP (ORDER BY key) FROM " + mvName))
                .matches("VALUES (BIGINT '65', VARCHAR 'eleven zwölf trzynaście quatorze пʼятнадцять')");
        List<String> updatedFiles = getActiveFiles(mvName);
        assertThat(updatedFiles)
                .hasSizeBetween(1, workerCount)
                .doesNotContainAnyElementsOf(initialFiles);
        // No files should be removed (this is expire_snapshots's job, when it exists)
        assertEqualsIgnoreOrder(getAllDataFilesFromMvStorageTableDirectory(mvName), concat(initialFiles, updatedFiles));

        assertUpdate("DROP MATERIALIZED VIEW " + mvName);
        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testOptimizeForPartitionedTable()
            throws IOException
    {
        for (int formatVersion = IcebergConfig.FORMAT_VERSION_SUPPORT_MIN; formatVersion <= IcebergConfig.FORMAT_VERSION_SUPPORT_MAX; formatVersion++) {
            // This test will have its own session to make sure partitioning is indeed forced and is not a result
            // of session configuration
            Session session = testSessionBuilder()
                    .setCatalog(getQueryRunner().getDefaultSession().getCatalog())
                    .setSchema(getQueryRunner().getDefaultSession().getSchema())
                    .setSystemProperty("use_preferred_write_partitioning", "true")
                    .build();
            String tableName = "test_repartitiong_during_optimize_" + randomNameSuffix();
            assertUpdate(session, "CREATE TABLE " + tableName + " (key varchar, value integer) WITH (format_version = " + formatVersion + ", partitioning = ARRAY['key'])");
            // optimize an empty table
            assertQuerySucceeds(withSingleWriterPerTask(session), "ALTER TABLE " + tableName + " EXECUTE OPTIMIZE");

            assertUpdate(session, "INSERT INTO " + tableName + " VALUES ('one', 1)", 1);
            assertUpdate(session, "INSERT INTO " + tableName + " VALUES ('one', 2)", 1);
            assertUpdate(session, "INSERT INTO " + tableName + " VALUES ('one', 3)", 1);
            assertUpdate(session, "INSERT INTO " + tableName + " VALUES ('one', 4)", 1);
            assertUpdate(session, "INSERT INTO " + tableName + " VALUES ('one', 5)", 1);
            assertUpdate(session, "INSERT INTO " + tableName + " VALUES ('one', 6)", 1);
            assertUpdate(session, "INSERT INTO " + tableName + " VALUES ('one', 7)", 1);
            assertUpdate(session, "INSERT INTO " + tableName + " VALUES ('two', 8)", 1);
            assertUpdate(session, "INSERT INTO " + tableName + " VALUES ('two', 9)", 1);
            assertUpdate(session, "INSERT INTO " + tableName + " VALUES ('three', 10)", 1);

            List<String> initialFiles = getActiveFiles(tableName);
            assertThat(initialFiles).hasSize(10);

            // For optimize we need to set task_min_writer_count to 1, otherwise it will create more than one file.
            computeActual(withSingleWriterPerTask(session), "ALTER TABLE " + tableName + " EXECUTE OPTIMIZE");

            assertThat(query(session, "SELECT sum(value), listagg(key, ' ') WITHIN GROUP (ORDER BY key) FROM " + tableName))
                    .matches("VALUES (BIGINT '55', VARCHAR 'one one one one one one one three two two')");

            List<String> updatedFiles = getActiveFiles(tableName);
            // as we force repartitioning there should be only 3 partitions
            assertThat(updatedFiles).hasSize(3);
            assertEqualsIgnoreOrder(getAllDataFilesFromTableDirectory(tableName), ImmutableSet.copyOf(concat(initialFiles, updatedFiles)));

            assertUpdate("DROP TABLE " + tableName);
        }
    }

    @Test
    public void testOptimizeTimePartitionedTable()
    {
        testOptimizeTimePartitionedTable("date", "%s", 15);
        testOptimizeTimePartitionedTable("date", "day(%s)", 15);
        testOptimizeTimePartitionedTable("date", "month(%s)", 3);
        testOptimizeTimePartitionedTable("timestamp(6)", "day(%s)", 15);
        testOptimizeTimePartitionedTable("timestamp(6)", "month(%s)", 3);
        testOptimizeTimePartitionedTable("timestamp(6) with time zone", "day(%s)", 15);
        testOptimizeTimePartitionedTable("timestamp(6) with time zone", "month(%s)", 3);
    }

    private void testOptimizeTimePartitionedTable(String dataType, String partitioningFormat, int expectedFilesAfterOptimize)
    {
        String tableName = "test_optimize_time_partitioned_" +
                (dataType + "_" + partitioningFormat).toLowerCase(ENGLISH).replaceAll("[^a-z0-9_]", "");
        assertUpdate(format("CREATE TABLE %s(p %s, val varchar) WITH (partitioning = ARRAY['%s'])", tableName, dataType, format(partitioningFormat, "p")));

        // Do several inserts so ensure more than one input file
        for (int hour = 0; hour < 5; hour++) {
            assertUpdate(
                    "" +
                            "INSERT INTO " + tableName + " " +
                            "SELECT CAST(t AS " + dataType + "), CAST(t AS varchar) " +
                            "FROM (" +
                            "    SELECT " +
                            "        TIMESTAMP '2022-01-16 10:05:06.123456 UTC'" +
                            "            + month * INTERVAL '1' MONTH " +
                            "            + day * INTERVAL '1' DAY " +
                            "            + " + hour + " * INTERVAL '1' HOUR " +
                            "            AS t" +
                            "    FROM UNNEST(sequence(1, 5)) AS _(month)" +
                            "    CROSS JOIN UNNEST(sequence(1, 5)) AS _(day)" +
                            ")",
                    25);
        }

        String optimizeDate = "DATE '2022-04-01'";
        assertThat((long) computeScalar("SELECT count(DISTINCT \"$path\") FROM " + tableName))
                .as("total file count")
                .isGreaterThanOrEqualTo(5);
        long filesBeforeOptimizeDate = (long) computeScalar("SELECT count(DISTINCT \"$path\") FROM " + tableName + " WHERE p < " + optimizeDate);
        assertThat(filesBeforeOptimizeDate)
                .as("file count before optimize date")
                .isGreaterThanOrEqualTo(5);
        assertThat((long) computeScalar("SELECT count(DISTINCT \"$path\") FROM " + tableName + " WHERE p >= " + optimizeDate))
                .as("file count after optimize date")
                .isGreaterThanOrEqualTo(5);

        assertUpdate(
                // For optimize we need to set task_min_writer_count to 1, otherwise it will create more than one file.
                // Use UTC zone so that DATE and TIMESTAMP WITH TIME ZONE comparisons align with partition boundaries.
                withSingleWriterPerTask(Session.builder(getSession())
                        .setTimeZoneKey(UTC_KEY)
                        .build()),
                "ALTER TABLE " + tableName + " EXECUTE optimize WHERE p >= " + optimizeDate);

        assertThat((long) computeScalar("SELECT count(DISTINCT \"$path\") FROM " + tableName + " WHERE p < " + optimizeDate))
                .as("file count before optimize date, after the optimize")
                .isEqualTo(filesBeforeOptimizeDate);
        assertThat((long) computeScalar("SELECT count(DISTINCT \"$path\") FROM " + tableName + " WHERE p >= " + optimizeDate))
                .as("file count after optimize date, after the optimize")
                .isEqualTo(expectedFilesAfterOptimize);

        // Verify that WHERE CAST(p AS date) ... form works in non-UTC zone
        assertUpdate(
                // For optimize we need to set task_min_writer_count to 1, otherwise it will create more than one file.
                withSingleWriterPerTask(Session.builder(getSession())
                        .setTimeZoneKey(getTimeZoneKey("Asia/Kathmandu"))
                        .build()),
                "ALTER TABLE " + tableName + " EXECUTE optimize WHERE CAST(p AS date) >= " + optimizeDate);

        // Table state shouldn't change substantially (but files may be rewritten)
        assertThat((long) computeScalar("SELECT count(DISTINCT \"$path\") FROM " + tableName + " WHERE p < " + optimizeDate))
                .as("file count before optimize date, after the second optimize")
                .isEqualTo(filesBeforeOptimizeDate);
        assertThat((long) computeScalar("SELECT count(DISTINCT \"$path\") FROM " + tableName + " WHERE p >= " + optimizeDate))
                .as("file count after optimize date, after the second optimize")
                .isEqualTo(expectedFilesAfterOptimize);

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testInIntegerPredicatePushdown()
    {
        try (TestTable table = newTrinoTable("test_in_predicate", "(an_integer integer, a_bigint bigint, data varchar) WITH (partitioning = ARRAY['an_integer', 'a_bigint'])")) {
            assertUpdate("INSERT INTO " + table.getName() + " SELECT i, i, CAST(i AS varchar) FROM UNNEST(sequence(1, 10)) AS t(i)", 10);

            // integer column + IN with consecutive values
            assertThat(query("SELECT * FROM " + table.getName() + " WHERE CAST(an_integer AS smallint) IN (SMALLINT '1', SMALLINT '2', SMALLINT '3')")).isNotFullyPushedDown(FilterNode.class);
            assertThat(query("SELECT * FROM " + table.getName() + " WHERE an_integer                   IN (INTEGER  '1', INTEGER  '2', INTEGER  '3')")).isFullyPushedDown();
            assertThat(query("SELECT * FROM " + table.getName() + " WHERE CAST(an_integer AS bigint)   IN (BIGINT   '1', BIGINT   '2', BIGINT   '3')")).isFullyPushedDown();

            // bigint column + IN with consecutive values
            assertThat(query("SELECT * FROM " + table.getName() + " WHERE CAST(a_bigint AS smallint)   IN (SMALLINT '1', SMALLINT '2', SMALLINT '3')")).isNotFullyPushedDown(FilterNode.class);
            assertThat(query("SELECT * FROM " + table.getName() + " WHERE CAST(a_bigint AS integer)    IN (INTEGER  '1', INTEGER  '2', INTEGER  '3')")).isNotFullyPushedDown(FilterNode.class);
            assertThat(query("SELECT * FROM " + table.getName() + " WHERE a_bigint                     IN (BIGINT   '1', BIGINT   '2', BIGINT   '3')")).isFullyPushedDown();

            // integer column + IN with non-consecutive values
            assertThat(query("SELECT * FROM " + table.getName() + " WHERE CAST(an_integer AS smallint) IN (SMALLINT '1', SMALLINT '7', SMALLINT '3')")).isNotFullyPushedDown(FilterNode.class);
            assertThat(query("SELECT * FROM " + table.getName() + " WHERE an_integer                   IN (INTEGER  '1', INTEGER  '7', INTEGER  '3')")).isFullyPushedDown();
            assertThat(query("SELECT * FROM " + table.getName() + " WHERE CAST(an_integer AS bigint)   IN (BIGINT   '1', BIGINT   '7', BIGINT   '3')")).isFullyPushedDown();

            // bigint column + IN with non-consecutive values
            assertThat(query("SELECT * FROM " + table.getName() + " WHERE CAST(a_bigint AS smallint)   IN (SMALLINT '1', SMALLINT '7', SMALLINT '3')")).isNotFullyPushedDown(FilterNode.class);
            assertThat(query("SELECT * FROM " + table.getName() + " WHERE CAST(a_bigint AS integer)    IN (INTEGER  '1', INTEGER  '7', INTEGER  '3')")).isNotFullyPushedDown(FilterNode.class);
            assertThat(query("SELECT * FROM " + table.getName() + " WHERE a_bigint                     IN (BIGINT   '1', BIGINT   '7', BIGINT   '3')")).isFullyPushedDown();
        }
    }

    @Test
    public void testInTimestampDatePredicatePushdown()
    {
        try (TestTable table = newTrinoTable("test_in_timestamp_date_predicate", "(a_timestamp timestamp(6), data varchar) WITH (partitioning = ARRAY['day(a_timestamp)'])")) {
            assertUpdate("INSERT INTO " + table.getName() + " SELECT date_add('day', i, TIMESTAMP '2025-01-01 12:34:56.123456'), CAST(i AS varchar) FROM UNNEST(sequence(1, 10)) AS t(i)", 10);

            assertThat(query("SELECT * FROM " + table.getName() + " WHERE CAST(a_timestamp AS date) =  DATE '2025-01-03'")).isFullyPushedDown();

            // IN with consecutive values
            assertThat(query("SELECT * FROM " + table.getName() + " WHERE CAST(a_timestamp AS date) IN (DATE '2025-01-03', DATE '2025-01-04', DATE '2025-01-05')")).isFullyPushedDown();

            // IN with non-consecutive values
            assertThat(query("SELECT * FROM " + table.getName() + " WHERE CAST(a_timestamp AS date) IN (DATE '2025-01-03', DATE '2025-01-09', DATE '2025-01-05')")).isFullyPushedDown();
        }
    }

    @Test
    public void testSelectWithDisjunctTimestampFilter()
    {
        // https://github.com/trinodb/trino/issues/27136
        String tableName = "test_select_disjunct_ts_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " (c1 integer, c2_ts timestamp(6) with time zone, c3 double) " +
                "WITH (format = 'PARQUET', partitioning = ARRAY['month(c2_ts)'])");

        assertUpdate("INSERT INTO " + tableName + " VALUES " +
                "(1, TIMESTAMP '2025-07-13 00:00:00.000000 UTC', 0.1), " +
                "(2, TIMESTAMP '2025-10-10 00:00:00.000000 UTC', 0.0)", 2);

        // Verify OR predicate pushdown with direct timestamp comparisons
        assertThat(query("SELECT * FROM " + tableName + " WHERE c2_ts >= TIMESTAMP '2025-07-01 00:00:00.000000 UTC' AND c2_ts < TIMESTAMP '2025-08-01 00:00:00.000000 UTC' " +
                "OR c2_ts >= TIMESTAMP '2025-10-01 00:00:00.000000 UTC' AND c2_ts < TIMESTAMP '2025-11-01 00:00:00.000000 UTC'"))
                .isFullyPushedDown();

        // Verify OR predicate pushdown with date() cast
        assertThat(query("SELECT * FROM " + tableName + " WHERE date(c2_ts) BETWEEN DATE '2025-07-01' AND DATE '2025-07-31' " +
                "OR date(c2_ts) BETWEEN DATE '2025-10-01' AND DATE '2025-10-31'"))
                .isFullyPushedDown();

        // Verify that OPTIMIZE with the same disjunctive date() predicate succeeds
        computeActual("ALTER TABLE " + tableName + " EXECUTE OPTIMIZE WHERE " +
                "date(c2_ts) BETWEEN DATE '2025-07-01' AND DATE '2025-07-31' " +
                "OR date(c2_ts) BETWEEN DATE '2025-10-01' AND DATE '2025-10-31'");

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testOptimizeTableAfterDeleteWithFormatVersion2()
    {
        String tableName = "test_optimize_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " AS SELECT * FROM nation", 25);

        List<String> initialFiles = getActiveFiles(tableName);

        assertUpdate("DELETE FROM " + tableName + " WHERE nationkey = 7", 1);

        // Verify that delete files exists
        assertQuery(
                "SELECT summary['total-delete-files'] FROM \"" + tableName + "$snapshots\" WHERE snapshot_id = " + getCurrentSnapshotId(tableName),
                "VALUES '1'");

        // For optimize we need to set task_min_writer_count to 1, otherwise it will create more than one file.
        assertUpdate(
                withSingleWriterPerTask(getSession()),
                "ALTER TABLE " + tableName + " EXECUTE OPTIMIZE",
                "VALUES ('rewritten_data_files_count', 1), ('removed_delete_files_count', 1), ('added_data_files_count', 1)");

        List<String> updatedFiles = getActiveFiles(tableName);
        assertThat(updatedFiles)
                .hasSize(1)
                .isNotEqualTo(initialFiles);

        assertThat(query("SELECT * FROM " + tableName))
                .matches("SELECT * FROM nation WHERE nationkey != 7");

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testOptimizeCleansUpDeleteFiles()
            throws IOException
    {
        String tableName = "test_optimize_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " WITH (partitioning = ARRAY['regionkey']) AS SELECT * FROM nation", 25);

        // There are 5 distinct region keys, so we expect 5 data files. A 'content' value of 0 corresponds to a data file, and a value of 1
        // corresponds to a delete file
        assertQuery(
                "SELECT content, count(*) FROM \"" + tableName + "$files\" GROUP BY content",
                "VALUES (0, 5)");

        // Test that OPTIMIZE filtered on the partition column rewrites the corresponding data file and removes the delete file
        assertUpdate("DELETE FROM " + tableName + " WHERE nationkey = 7", 1);
        assertQuery(
                "SELECT content, count(*) FROM \"" + tableName + "$files\" GROUP BY content",
                "VALUES (0, 5), (1, 1)");

        Session session = withSingleWriterPerTask(getSession());
        computeActual(session, "ALTER TABLE " + tableName + " EXECUTE OPTIMIZE WHERE regionkey = 3");
        assertQuery(
                "SELECT content, count(*) FROM \"" + tableName + "$files\" GROUP BY content",
                "VALUES (0, 5)");

        // Test that OPTIMIZE using the $partition column rewrites the corresponding data file and removes the delete file
        assertUpdate("DELETE FROM " + tableName + " WHERE nationkey = 8", 1);
        assertQuery(
                "SELECT content, count(*) FROM \"" + tableName + "$files\" GROUP BY content",
                "VALUES (0, 5), (1, 1)");

        computeActual(session, "ALTER TABLE " + tableName + " EXECUTE OPTIMIZE WHERE \"$partition\".regionkey = 2");
        assertQuery(
                "SELECT content, count(*) FROM \"" + tableName + "$files\" GROUP BY content",
                "VALUES (0, 5)");

        assertQuery(
                "SELECT * FROM " + tableName,
                "SELECT * FROM nation WHERE nationkey NOT IN (7, 8)");
        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testDeleteOnIdentityPartitionedTableProducesOneDeleteEntryPerDataFile()
    {
        Session session = Session.builder(getSession())
                .setSystemProperty(TASK_MIN_WRITER_COUNT, "4")
                .setSystemProperty(TASK_MAX_WRITER_COUNT, "4")
                .build();

        try (TestTable table = newTrinoTable(
                "test_identity_partitioned_deletes_",
                """
                WITH (partitioning = ARRAY['regionkey']) AS
                SELECT id, id % 5 regionkey
                FROM UNNEST(sequence(0, 499)) t(id)""")) {
            assertQuery(
                    "SELECT content, count(*) FROM \"" + table.getName() + "$files\" GROUP BY content",
                    "VALUES (0, 5)");

            assertUpdate(session, "DELETE FROM " + table.getName() + " WHERE id % 2 = 0", 250);

            assertThat(query("SELECT count(*) FROM \"" + table.getName() + "$files\" WHERE content = 1"))
                    .matches("VALUES BIGINT '5'");
            assertQuery(
                    "SELECT count(*) FROM " + table.getName(),
                    "VALUES 250");
            assertQuery(
                    "SELECT count(*) FROM " + table.getName() + " WHERE id % 2 = 0",
                    "VALUES 0");
        }
    }

    @Test
    public void testOptimizeFilesDoNotInheritSequenceNumber()
            throws IOException
    {
        String tableName = "test_optimize_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " AS SELECT * FROM nation", 25);

        assertUpdate("DELETE FROM " + tableName + " WHERE nationkey = 7", 1);

        // Verify that delete file exists
        assertQuery(
                "SELECT summary['total-delete-files'] FROM \"" + tableName + "$snapshots\" WHERE snapshot_id = " + getCurrentSnapshotId(tableName),
                "VALUES '1'");

        // For optimize we need to set task_min_writer_count to 1, otherwise it will create more than one file.
        computeActual(withSingleWriterPerTask(getSession()), "ALTER TABLE " + tableName + " EXECUTE OPTIMIZE");

        List<IcebergEntry> activeEntries = getIcebergEntries(tableName);
        assertThat(activeEntries).hasSize(3);

        // New rewritten data file should not inherit sequence number as it is a rewrite
        assertThat(activeEntries.stream().filter(entry -> entry.status() == 1))
                .hasSize(1)
                .allMatch(entry -> entry.sequenceNumber() == 2 && entry.fileSequenceNumber() == 3);

        // Other files should inherit sequence number
        assertThat(activeEntries.stream().filter(entry -> entry.status() == 2))
                .hasSize(2)
                .allMatch(entry -> entry.sequenceNumber().equals(entry.fileSequenceNumber()));

        assertThat(query("SELECT * FROM " + tableName))
                .matches("SELECT * FROM nation WHERE nationkey != 7");

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testOptimizeSnapshot()
    {
        String tableName = "test_optimize_snapshot_" + randomNameSuffix();

        assertUpdate("CREATE TABLE " + tableName + " (a) AS VALUES 11", 1);
        long snapshotId = getCurrentSnapshotId(tableName);
        assertUpdate("INSERT INTO " + tableName + " VALUES 22", 1);
        assertThat(query("ALTER TABLE \"%s@%d\" EXECUTE OPTIMIZE".formatted(tableName, snapshotId)))
                .failure().hasMessage(format("line 1:7: Table 'iceberg.tpch.\"%s@%s\"' does not exist", tableName, snapshotId));
        assertThat(query("SELECT * FROM " + tableName))
                .matches("VALUES 11, 22");

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testOptimizeSystemTable()
    {
        assertThat(query("ALTER TABLE \"nation$files\" EXECUTE OPTIMIZE"))
                .failure().hasMessage("This connector does not support table procedures");
        assertThat(query("ALTER TABLE \"nation$snapshots\" EXECUTE OPTIMIZE"))
                .failure().hasMessage("This connector does not support table procedures");
    }

    @Test
    void testOptimizeOnlyOneFileShouldHaveNoEffect()
    {
        String tableName = "test_optimize_one_file_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " (a integer)");
        assertUpdate("INSERT INTO " + tableName + " VALUES 1, 2", 2);

        List<String> initialFiles = getActiveFiles(tableName);
        assertThat(initialFiles).hasSize(1);

        computeActual("ALTER TABLE " + tableName + " EXECUTE OPTIMIZE");
        assertUpdate(
                "ALTER TABLE " + tableName + " EXECUTE OPTIMIZE",
                "VALUES ('rewritten_data_files_count', 0), ('removed_delete_files_count', 0), ('added_data_files_count', 0)");
        assertThat(query("SELECT a FROM " + tableName))
                .matches("VALUES 1, 2");
        assertEqualsIgnoreOrder(getActiveFiles(tableName), initialFiles);

        assertUpdate("DELETE FROM " + tableName + " WHERE a = 1", 1);
        // Calling optimize after adding a DELETE should result in compaction
        computeActual("ALTER TABLE " + tableName + " EXECUTE OPTIMIZE");
        assertThat(query("SELECT a FROM " + tableName))
                .matches("VALUES 2");
        assertThat(getActiveFiles(tableName))
                .hasSize(1)
                .doesNotContainAnyElementsOf(initialFiles);

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    void testOptimizeAfterChangeInPartitioning()
    {
        String tableName = "test_optimize_after_change_in_partitioning_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " WITH (partitioning = ARRAY['bucket(nationkey, 5)']) AS SELECT * FROM tpch.tiny.supplier", 100);
        List<String> initialFiles = getActiveFiles(tableName);
        assertThat(initialFiles).hasSize(5);

        // OPTIMIZE shouldn't have to rewrite files
        computeActual("ALTER TABLE " + tableName + " EXECUTE OPTIMIZE");
        assertThat(query("SELECT COUNT(*) FROM " + tableName)).matches("VALUES BIGINT '100'");
        assertEqualsIgnoreOrder(getActiveFiles(tableName), initialFiles);

        // Change in partitioning should result in OPTIMIZE rewriting all files
        assertUpdate("ALTER TABLE " + tableName + " SET PROPERTIES partitioning = ARRAY['nationkey']");
        computeActual("ALTER TABLE " + tableName + " EXECUTE OPTIMIZE");
        assertThat(query("SELECT COUNT(*) FROM " + tableName)).matches("VALUES BIGINT '100'");
        List<String> filesAfterPartioningChange = getActiveFiles(tableName);
        assertThat(filesAfterPartioningChange)
                .hasSize(25)
                .doesNotContainAnyElementsOf(initialFiles);

        // OPTIMIZE shouldn't have to rewrite files anymore
        computeActual("ALTER TABLE " + tableName + " EXECUTE OPTIMIZE");
        assertThat(query("SELECT COUNT(*) FROM " + tableName)).matches("VALUES BIGINT '100'");
        List<String> activeFiles = getActiveFiles(tableName);
        assertThat(activeFiles).hasSize(25);
        assertEqualsIgnoreOrder(activeFiles, filesAfterPartioningChange);
    }

    private List<String> getActiveFiles(String tableName)
    {
        return computeActual(format("SELECT file_path FROM \"%s$files\"", tableName)).getOnlyColumn()
                .map(String.class::cast)
                .collect(toImmutableList());
    }

    private List<IcebergEntry> getIcebergEntries(String tableName)
    {
        return computeActual(format("SELECT status, data_file.file_path, sequence_number, file_sequence_number FROM \"%s$entries\"", tableName))
                .getMaterializedRows()
                .stream()
                .map(row -> new IcebergEntry((int) row.getField(0), (String) row.getField(1), (Long) row.getField(2), (Long) row.getField(3)))
                .collect(toImmutableList());
    }

    private record IcebergEntry(int status, String filePath, Long sequenceNumber, Long fileSequenceNumber) {}

    protected String getTableLocation(String tableName)
    {
        return getLocationFromShowCreate("SHOW CREATE TABLE " + tableName);
    }

    protected String getMvStorageTableLocation(String mvName)
    {
        return getLocationFromShowCreate("SHOW CREATE MATERIALIZED VIEW " + mvName);
    }

    private String getLocationFromShowCreate(String showCreateStatement)
    {
        Pattern locationPattern = Pattern.compile(".*location = '(.*?)'.*", Pattern.DOTALL);
        Matcher m = locationPattern.matcher((String) computeActual(showCreateStatement).getOnlyValue());
        if (m.find()) {
            String location = m.group(1);
            verify(!m.find(), "Unexpected second match");
            return location;
        }
        throw new IllegalStateException("Location not found in " + showCreateStatement + " result");
    }

    protected List<String> getAllDataFilesFromTableDirectory(String tableName)
            throws IOException
    {
        return listFiles(getIcebergTableDataPath(getTableLocation(tableName)));
    }

    protected List<String> getAllDataFilesFromMvStorageTableDirectory(String mvName)
            throws IOException
    {
        return listFiles(getIcebergTableDataPath(getMvStorageTableLocation(mvName)));
    }

    @Test
    public void testOptimizeParameterValidation()
    {
        assertQueryFails(
                "ALTER TABLE no_such_table_exists EXECUTE OPTIMIZE",
                "\\Qline 1:7: Table 'iceberg.tpch.no_such_table_exists' does not exist");
        assertQueryFails(
                "ALTER TABLE nation EXECUTE OPTIMIZE (file_size_threshold => '33')",
                "\\Qline 1:38: Unable to set catalog 'iceberg' table procedure 'OPTIMIZE' property 'file_size_threshold' to ['33']: size is not a valid data size string: 33");
        assertQueryFails(
                "ALTER TABLE nation EXECUTE OPTIMIZE (file_size_threshold => '33s')",
                "\\Qline 1:38: Unable to set catalog 'iceberg' table procedure 'OPTIMIZE' property 'file_size_threshold' to ['33s']: Unknown unit: s");
    }

    @Test
    public void testTargetMaxFileSize()
    {
        String tableName = "test_default_max_file_size" + randomNameSuffix();
        @Language("SQL") String createTableSql = format("CREATE TABLE %s AS SELECT * FROM tpch.sf1.lineitem LIMIT 200000", tableName);

        Session session = Session.builder(getSession())
                .setSystemProperty("task_min_writer_count", "1")
                // task scale writers should be disabled since we want to write with a single task writer
                .setSystemProperty("task_scale_writers_enabled", "false")
                .build();
        assertUpdate(session, createTableSql, 200000);
        List<String> initialFiles = getActiveFiles(tableName);
        assertThat(initialFiles.size()).isLessThanOrEqualTo(3);
        assertUpdate(format("DROP TABLE %s", tableName));

        DataSize maxSize = DataSize.of(80, DataSize.Unit.KILOBYTE);
        String createTableWithMaxFileSizeSql = format(
                "CREATE TABLE %s WITH (target_max_file_size = '%s') AS SELECT * FROM tpch.sf1.lineitem LIMIT 200000",
                tableName,
                maxSize);

        assertUpdate(session, createTableWithMaxFileSizeSql, 200000);
        assertThat(query(format("SELECT count(*) FROM %s", tableName))).matches("VALUES BIGINT '200000'");
        List<String> updatedFiles = getActiveFiles(tableName);
        assertThat(updatedFiles.size()).isGreaterThan(10);

        computeActual(format("SELECT file_size_in_bytes FROM \"%s$files\"", tableName))
                .getMaterializedRows()
                // as target_max_file_size is set to quite low value it can happen that created files are bigger,
                // so just to be safe we check if it is not much bigger
                .forEach(row -> assertThat((Long) row.getField(0)).isBetween(1L, maxSize.toBytes() * 6));
        assertUpdate(format("DROP TABLE %s", tableName));
    }

    @Test
    public void testTargetMaxFileSizeOnSortedTable()
    {
        String tableName = "test_default_max_file_size_sorted_" + randomNameSuffix();
        @Language("SQL") String createTableSql = format("CREATE TABLE %s WITH (sorted_by = ARRAY['shipdate']) AS SELECT * FROM tpch.sf1.lineitem LIMIT 200000", tableName);

        Session session = Session.builder(getSession())
                .setSystemProperty("task_min_writer_count", "1")
                // task scale writers should be disabled since we want to write with a single task writer
                .setSystemProperty("task_scale_writers_enabled", "false")
                .build();
        assertUpdate(session, createTableSql, 200000);
        List<String> initialFiles = getActiveFiles(tableName);
        assertThat(initialFiles.size()).isLessThanOrEqualTo(3);
        assertUpdate(format("DROP TABLE %s", tableName));

        DataSize maxSize = DataSize.of(50, DataSize.Unit.KILOBYTE);
        String createTableWithMaxFileSizeSql = format(
                "CREATE TABLE %s WITH (sorted_by = ARRAY['shipdate'], target_max_file_size = '%s') AS SELECT * FROM tpch.sf1.lineitem LIMIT 200000",
                tableName,
                maxSize);

        assertUpdate(session, createTableWithMaxFileSizeSql, 200000);
        assertThat(query(format("SELECT count(*) FROM %s", tableName))).matches("VALUES BIGINT '200000'");
        List<String> updatedFiles = getActiveFiles(tableName);
        assertThat(updatedFiles.size()).isGreaterThan(5);

        computeActual(format("SELECT file_size_in_bytes FROM \"%s$files\"", tableName))
                .getMaterializedRows()
                // as target_max_file_size is set to quite low value it can happen that created files are bigger,
                // so just to be safe we check if it is not much bigger
                .forEach(row -> assertThat((Long) row.getField(0)).isBetween(1L, maxSize.toBytes() * 20));
        assertUpdate(format("DROP TABLE %s", tableName));
    }

    @Test
    public void testWriteTablePropertiesRoundTrip()
    {
        assertQueryFails(
                "CREATE TABLE test_invalid_parquet_writer_row_group_size_" + randomNameSuffix() + " (a int) WITH (parquet_writer_row_group_size = '3GB')",
                ".*\\Qparquet_writer_row_group_size must be at most 2GB\\E.*");

        try (TestTable table = newTrinoTable(
                "test_write_table_properties_round_trip",
                "(a int) WITH (target_max_file_size = '100MB', parquet_writer_row_group_size = '4MB')")) {
            String tableName = table.getName();

            // Properties surface in SHOW CREATE TABLE
            assertThat((String) computeScalar("SHOW CREATE TABLE " + tableName))
                    .contains("target_max_file_size = '100MB'")
                    .contains("parquet_writer_row_group_size = '4MB'");

            // Properties are persisted as Iceberg native properties
            assertThat(getTableProperties(tableName))
                    .containsEntry(WRITE_TARGET_FILE_SIZE_BYTES, Long.toString(100L * 1024 * 1024))
                    .containsEntry(PARQUET_ROW_GROUP_SIZE_BYTES, Long.toString(4L * 1024 * 1024));

            // ALTER TABLE SET PROPERTIES updates both
            assertUpdate("ALTER TABLE " + tableName + " SET PROPERTIES target_max_file_size = '200MB', parquet_writer_row_group_size = '8MB'");
            assertThat((String) computeScalar("SHOW CREATE TABLE " + tableName))
                    .contains("target_max_file_size = '200MB'")
                    .contains("parquet_writer_row_group_size = '8MB'");
            assertThat(getTableProperties(tableName))
                    .containsEntry(WRITE_TARGET_FILE_SIZE_BYTES, Long.toString(200L * 1024 * 1024))
                    .containsEntry(PARQUET_ROW_GROUP_SIZE_BYTES, Long.toString(8L * 1024 * 1024));
        }
    }

    @Test
    public void testDroppingIcebergAndCreatingANewTableWithTheSameNameShouldBePossible()
    {
        assertUpdate("CREATE TABLE test_iceberg_recreate (a_int) AS VALUES (1)", 1);
        assertThat(query("SELECT min(a_int) FROM test_iceberg_recreate")).matches("VALUES 1");
        assertUpdate("DROP TABLE test_iceberg_recreate");

        assertUpdate("CREATE TABLE test_iceberg_recreate (a_varchar) AS VALUES ('Trino')", 1);
        assertThat(query("SELECT min(a_varchar) FROM test_iceberg_recreate")).matches("VALUES CAST('Trino' AS varchar)");
        assertUpdate("DROP TABLE test_iceberg_recreate");
    }

    @Test
    public void testDropTableDeleteData()
    {
        String tableName = "test_drop_table_delete_data" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " (a_int) AS VALUES (1)", 1);
        String tableLocation = getTableLocation(tableName);
        assertUpdate("DROP TABLE " + tableName);

        // Create a new table with the same location to verify the data was deleted in the above DROP TABLE
        assertUpdate("CREATE TABLE " + tableName + "(a_int INTEGER) WITH (location = '" + tableLocation + "')");
        assertQueryReturnsEmptyResult("SELECT * FROM " + tableName);

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    void testPartitionHiddenColumn()
    {
        String tableName = "test_partition_" + randomNameSuffix();
        @Language("SQL") String createTable = "CREATE TABLE " + tableName + " " +
                "WITH (partitioning = ARRAY['zip']) AS " +
                "SELECT * FROM (VALUES " +
                "(0, 0), (3, 0), (6, 0), " +
                "(1, 1), (4, 1), (7, 1), " +
                "(2, 2), (5, 2) " +
                " ) t(userid, zip)";
        assertUpdate(createTable, 8);

        // Describe output should not have the $partition hidden column
        assertThat(query("DESCRIBE " + tableName))
                .skippingTypesCheck()
                .matches("VALUES ('userid', 'integer', '', ''), ('zip', 'integer', '', '')");

        assertThat(query("SELECT userid, \"$partition\" FROM " + tableName + " WHERE userid = 2"))
                .matches("VALUES (2, CAST(ROW(2) AS ROW(zip INTEGER)))");

        // Predicates on a partition field are pushed down
        assertThat(query("SELECT userid FROM " + tableName + " WHERE \"$partition\".zip = 2"))
                .matches("VALUES 2, 5")
                .isFullyPushedDown();
        assertThat(query("SELECT userid FROM " + tableName + " WHERE \"$partition\".zip IN (0, 2)"))
                .matches("VALUES 0, 2, 3, 5, 6")
                .isFullyPushedDown();
        assertThat(query("SELECT userid FROM " + tableName + " WHERE \"$partition\".zip <> 2"))
                .matches("VALUES 0, 1, 3, 4, 6, 7")
                .isFullyPushedDown();
        assertThat(query("SELECT userid FROM " + tableName + " WHERE \"$partition\".zip >= 1"))
                .matches("VALUES 1, 2, 4, 5, 7")
                .isFullyPushedDown();
        assertThat(query("SELECT userid FROM " + tableName + " WHERE \"$partition\".zip IS NOT NULL"))
                .matches("VALUES 0, 1, 2, 3, 4, 5, 6, 7")
                .isFullyPushedDown();
        assertThat(query("SELECT userid FROM " + tableName + " WHERE \"$partition\".zip IS NULL"))
                .returnsEmptyResult()
                .isFullyPushedDown();

        // Equality and IN on the whole row are pushed down and evaluated with SQL row equality
        assertThat(query("SELECT userid FROM " + tableName + " WHERE \"$partition\" = ROW(2)"))
                .matches("VALUES 2, 5")
                .isFullyPushedDown();
        assertThat(query("SELECT userid FROM " + tableName + " WHERE \"$partition\" = ROW(2) AND \"$partition\".zip = 2"))
                .matches("VALUES 2, 5")
                .isFullyPushedDown();
        assertThat(query("SELECT userid FROM " + tableName + " WHERE \"$partition\" IN (ROW(0), ROW(2))"))
                .matches("VALUES 0, 2, 3, 5, 6")
                .isFullyPushedDown();
        assertThat(query("SELECT userid FROM " + tableName + " WHERE \"$partition\" = ROW(0) OR \"$partition\" = ROW(2)"))
                .matches("VALUES 0, 2, 3, 5, 6")
                .isFullyPushedDown();
        assertThat(query("SELECT userid FROM " + tableName + " WHERE \"$partition\" IS NULL"))
                .returnsEmptyResult()
                .isFullyPushedDown();
        int zip2Files = toIntExact((long) computeScalar("SELECT count(DISTINCT \"$path\") FROM " + tableName + " WHERE zip = 2"));
        verifySplitCount("SELECT userid FROM " + tableName + " WHERE \"$partition\" = ROW(2)", zip2Files);
        assertThat(query("SELECT userid FROM " + tableName + " WHERE \"$partition\" = ROW(2) AND \"$partition\".zip = 0"))
                .returnsEmptyResult();

        // The engine builds no domain for other comparisons of whole rows, so it evaluates them
        assertThat(query("SELECT userid FROM " + tableName + " WHERE \"$partition\" > ROW(1)"))
                .matches("VALUES 2, 5")
                .isNotFullyPushedDown(FilterNode.class);
        assertThat(query("SELECT userid FROM " + tableName + " WHERE \"$partition\" <> ROW(0)"))
                .matches("VALUES 1, 2, 4, 5, 7")
                .isNotFullyPushedDown(FilterNode.class);
        assertThat(query("SELECT userid FROM " + tableName + " WHERE \"$partition\" IS DISTINCT FROM ROW(0)"))
                .matches("VALUES 1, 2, 4, 5, 7")
                .isNotFullyPushedDown(FilterNode.class);
        assertThat(query("SELECT userid FROM " + tableName + " WHERE \"$partition\" IS NOT NULL"))
                .matches("VALUES 0, 1, 2, 3, 4, 5, 6, 7")
                .isNotFullyPushedDown(FilterNode.class);
        assertThat(query("SELECT userid FROM " + tableName + " WHERE \"$partition\" = ROW(2) AND \"$partition\" <> ROW(0)"))
                .matches("VALUES 2, 5")
                .isNotFullyPushedDown(FilterNode.class);

        // Expressions over a partition field are not pushed down
        assertThat(query("SELECT userid FROM " + tableName + " WHERE \"$partition\".zip + 1 = 3"))
                .matches("VALUES 2, 5")
                .isNotFullyPushedDown(FilterNode.class);

        // Only predicates that prune files satisfy the partition filter requirement
        Session partitionFilterRequired = withPartitionFilterRequired(getSession());
        assertQuery(partitionFilterRequired, "SELECT userid FROM " + tableName + " WHERE \"$partition\".zip = 2", "VALUES 2, 5");
        assertQuery(partitionFilterRequired, "SELECT userid FROM " + tableName + " WHERE \"$partition\" = ROW(2)", "VALUES 2, 5");
        assertQueryReturnsEmptyResult(partitionFilterRequired, "SELECT userid FROM " + tableName + " WHERE \"$partition\" IS NULL");
        assertQueryFails(partitionFilterRequired, "SELECT userid FROM " + tableName + " WHERE \"$partition\" > ROW(1)", "Filter required for .* on at least one of the partition columns: zip");

        // Predicates on data columns are unaffected
        assertThat(query("SELECT userid FROM " + tableName + " WHERE \"$partition\".zip = 2 AND userid > 0"))
                .matches("VALUES 2, 5");

        assertQueryFails("SELECT userid FROM " + tableName + " WHERE \"$partition\" = 'zip=2'", "line 1:65: Cannot apply operator: row\\(\"zip\" integer\\) = varchar\\(5\\)");

        String min = format == AVRO ? "NULL" : "'2'";
        String max = format == AVRO ? "NULL" : "'5'";
        assertThat(query("SHOW STATS FOR (SELECT userid FROM " + tableName + " WHERE \"$partition\".zip = 2)"))
                .skippingTypesCheck()
                .matches("VALUES " +
                        "('userid', NULL, 2e0, 0e0, NULL, " + min + ", " + max + "), " +
                        "(NULL, NULL, NULL, NULL, 2e0, NULL, NULL)");

        // EXPLAIN triggers stats calculation and also rendering
        assertQuerySucceeds("EXPLAIN SELECT userid FROM " + tableName + " WHERE \"$partition\".zip = 2");

        assertUpdate("DELETE FROM " + tableName + " WHERE \"$partition\".zip = 2", 2);
        assertQuery("SELECT userid FROM " + tableName, "VALUES 0, 1, 3, 4, 6, 7");
        assertUpdate("UPDATE " + tableName + " SET userid = userid + 10 WHERE \"$partition\".zip = 1", 3);
        assertQuery("SELECT userid FROM " + tableName + " WHERE zip = 1", "VALUES 11, 14, 17");

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    void testPartitionHiddenNestedField()
    {
        try (TestTable table = newTrinoTable("test_nested_partition", "WITH (partitioning = ARRAY['\"part.f\"']) AS SELECT * FROM (VALUES (1, CAST(ROW(10) AS ROW(f int))), (2, CAST(ROW(20) AS ROW(f int)))) t(id, part)")) {
            assertThat(query("SELECT id, \"$partition\" FROM " + table.getName()))
                    .matches("VALUES (1, CAST(ROW(10) AS ROW(\"part.f\" INTEGER))), (2, CAST(ROW(20) AS ROW(\"part.f\" INTEGER)))");
            assertThat(query("SELECT id FROM " + table.getName() + " WHERE \"$partition\".\"part.f\" = 10"))
                    .matches("VALUES 1")
                    .isFullyPushedDown();
        }
    }

    @Test
    void testPartitionHiddenColumnNull()
    {
        try (TestTable table = newTrinoTable("test_null_partition", "WITH (partitioning = ARRAY['part']) AS SELECT * FROM (VALUES (1, CAST(NULL AS integer)), (2, 5)) t(id, part)")) {
            assertThat(query("SELECT id, \"$partition\" FROM " + table.getName()))
                    .matches("VALUES (1, CAST(ROW(NULL) AS ROW(part INTEGER))), (2, CAST(ROW(5) AS ROW(part INTEGER)))");
            assertThat(query("SELECT id FROM " + table.getName() + " WHERE \"$partition\".part IS NULL"))
                    .matches("VALUES 1")
                    .isFullyPushedDown();

            // The engine builds no domain for rows with a NULL field, so it evaluates the comparison
            assertThat(query("SELECT id FROM " + table.getName() + " WHERE \"$partition\" = CAST(ROW(NULL) AS ROW(part INTEGER))"))
                    .returnsEmptyResult()
                    .isNotFullyPushedDown(FilterNode.class);
            assertThat(query("SELECT id FROM " + table.getName() + " WHERE \"$partition\" IS NOT DISTINCT FROM CAST(ROW(NULL) AS ROW(part INTEGER))"))
                    .matches("VALUES 1")
                    .isNotFullyPushedDown(FilterNode.class);
            // IN drops rows with a NULL field, and no remaining row equals the NULL partition
            assertThat(query("SELECT id FROM " + table.getName() + " WHERE \"$partition\" IN (CAST(ROW(NULL) AS ROW(part INTEGER)), ROW(5))"))
                    .matches("VALUES 2")
                    .isFullyPushedDown();
        }
    }

    @Test
    void testPartitionHiddenColumnNaN()
    {
        try (TestTable table = newTrinoTable("test_nan_partition", "WITH (partitioning = ARRAY['part']) AS SELECT * FROM (VALUES (1, nan()), (2, 1e0)) t(id, part)")) {
            // The engine builds no domain for rows with a NaN field, so it evaluates the comparison
            assertThat(query("SELECT id FROM " + table.getName() + " WHERE \"$partition\" = ROW(nan())"))
                    .returnsEmptyResult()
                    .isNotFullyPushedDown(FilterNode.class);
            assertThat(query("SELECT id FROM " + table.getName() + " WHERE \"$partition\" IS NOT DISTINCT FROM ROW(nan())"))
                    .matches("VALUES 1")
                    .isNotFullyPushedDown(FilterNode.class);
            // IN drops rows with a NaN field, and no remaining row equals the NaN partition
            assertThat(query("SELECT id FROM " + table.getName() + " WHERE \"$partition\" IN (ROW(nan()), ROW(1e0))"))
                    .matches("VALUES 2")
                    .isFullyPushedDown();
        }
    }

    @Test
    void testPartitionHiddenColumnWithNonPartitionTable()
    {
        try (TestTable table = newTrinoTable("test_non_partition", " AS SELECT 1 id")) {
            assertQueryFails("SELECT id, \"$partition\" FROM " + table.getName(), ".*Column '\\$partition' cannot be resolved");
        }
    }

    @Test
    void testPartitionHiddenColumnMultiplePartitions()
    {
        try (TestTable table = newTrinoTable("test_multiple_partition", "WITH (partitioning = ARRAY['p1', 'p2']) AS SELECT * FROM (VALUES (1, 10, 100), (2, 20, 200)) t(id, p1, p2)")) {
            assertThat(query("SELECT id, \"$partition\" FROM " + table.getName()))
                    .matches("VALUES (1, CAST(ROW(10, 100) AS ROW(p1 INTEGER, p2 INTEGER))), (2, CAST(ROW(20, 200) AS ROW(p1 INTEGER, p2 INTEGER)))");
            assertThat(query("SELECT id FROM " + table.getName() + " WHERE \"$partition\".p1 = 10 AND \"$partition\".p2 = 100"))
                    .matches("VALUES 1")
                    .isFullyPushedDown();
            // Whole-row IN is matched against each file's partition row, so neither file is read
            assertThat(query("SELECT id FROM " + table.getName() + " WHERE \"$partition\" IN (ROW(10, 200), ROW(20, 100))"))
                    .returnsEmptyResult()
                    .isFullyPushedDown();
            // The engine builds no domain for range comparisons of rows
            assertThat(query("SELECT id FROM " + table.getName() + " WHERE \"$partition\" > ROW(10, 100)"))
                    .matches("VALUES 2")
                    .isNotFullyPushedDown(FilterNode.class);
            // OR across fields is not pushed down
            assertThat(query("SELECT id FROM " + table.getName() + " WHERE \"$partition\".p1 = 10 OR \"$partition\".p2 = 999"))
                    .matches("VALUES 1")
                    .isNotFullyPushedDown(FilterNode.class);
        }
    }

    @Test
    void testPartitionHiddenColumnTransform()
    {
        testPartitionHiddenColumnTransform("year(part)", "part_year", "INTEGER", "timestamp '2017-05-01 10:12:34'", "47", "timestamp '2018-05-01 10:12:34'", "48");
        testPartitionHiddenColumnTransform("month(part)", "part_month", "INTEGER", "timestamp '2017-05-01 10:12:34'", "568", "timestamp '2018-05-01 10:12:34'", "580");
        testPartitionHiddenColumnTransform("day(part)", "part_day", "DATE", "timestamp '2017-05-01 10:12:34'", "DATE '2017-05-01'", "timestamp '2018-05-01 10:12:34'", "DATE '2018-05-01'");
        testPartitionHiddenColumnTransform("hour(part)", "part_hour", "INTEGER", "timestamp '2017-05-01 10:12:34'", "414898", "timestamp '2018-05-01 10:12:34'", "423658");
        testPartitionHiddenColumnTransform("bucket(part, 10)", "part_bucket", "INTEGER", "1", "6", "2", "2");
        testPartitionHiddenColumnTransform("truncate(part, 3)", "part_trunc", "VARCHAR", "'abcde'", "'abc'", "'vwxyz'", "'vwx'");
    }

    private void testPartitionHiddenColumnTransform(String partitioning, String fieldName, String fieldType, String firstInput, String firstPartition, String secondInput, String secondPartition)
    {
        try (TestTable table = newTrinoTable("test_transform_partition", "WITH (partitioning = ARRAY['" + partitioning + "']) AS SELECT 1 id, " + firstInput + " part")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (2, " + secondInput + ")", 1);

            String rowType = "ROW(" + fieldName + " " + fieldType + ")";
            assertThat(query("SELECT id, \"$partition\" FROM " + table.getName()))
                    .matches("VALUES (1, CAST(ROW(" + firstPartition + ") AS " + rowType + ")), (2, CAST(ROW(" + secondPartition + ") AS " + rowType + "))");

            assertThat(query("SELECT id FROM " + table.getName() + " WHERE \"$partition\"." + fieldName + " = " + firstPartition))
                    .isFullyPushedDown()
                    .matches("VALUES 1");

            assertThat(query("SELECT id FROM " + table.getName() + " WHERE \"$partition\"." + fieldName + " = " + secondPartition))
                    .isFullyPushedDown()
                    .matches("VALUES 2");
        }
    }

    @Test
    void testPartitionHiddenColumnRenameColumn()
    {
        try (TestTable table = newTrinoTable("test_rename_partition", "WITH (partitioning = ARRAY['part']) AS SELECT 1 id, 10 part")) {
            assertThat(query("SELECT id, \"$partition\" FROM " + table.getName()))
                    .matches("VALUES (1, CAST(ROW(10) AS ROW(part INTEGER)))");

            // The partition field keeps its name when the source column is renamed
            assertUpdate("ALTER TABLE " + table.getName() + " RENAME COLUMN part TO renamed_part");
            assertThat(query("SELECT id, \"$partition\" FROM " + table.getName()))
                    .matches("VALUES (1, CAST(ROW(10) AS ROW(part INTEGER)))");

            assertUpdate("INSERT INTO " + table.getName() + " VALUES (2, 20)", 1);
            assertThat(query("SELECT id, \"$partition\" FROM " + table.getName()))
                    .matches("VALUES (1, CAST(ROW(10) AS ROW(part INTEGER))), (2, CAST(ROW(20) AS ROW(part INTEGER)))");

            assertThat(query("SELECT id FROM " + table.getName() + " WHERE \"$partition\".part = 10"))
                    .isFullyPushedDown()
                    .matches("VALUES 1");

            assertThat(query("SELECT id FROM " + table.getName() + " WHERE \"$partition\".part = 20"))
                    .isFullyPushedDown()
                    .matches("VALUES 2");
        }
    }

    @Test
    void testPartitionHiddenColumnTimeTravelBeforePartitionColumnAdded()
    {
        try (TestTable table = newTrinoTable("test_partition_time_travel", "AS SELECT 1 x")) {
            long snapshotId = getCurrentSnapshotId(table.getName());

            assertUpdate("ALTER TABLE " + table.getName() + " ADD COLUMN y integer");
            assertUpdate("ALTER TABLE " + table.getName() + " SET PROPERTIES partitioning = ARRAY['y']");
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (2, 20)", 1);

            // The snapshot predates column y, but $partition is typed from the current schema
            assertThat(query("SELECT x, \"$partition\" FROM " + table.getName() + " FOR VERSION AS OF " + snapshotId))
                    .matches("VALUES (1, CAST(ROW(NULL) AS ROW(y INTEGER)))");
            assertThat(query("SELECT x FROM " + table.getName() + " FOR VERSION AS OF " + snapshotId + " WHERE \"$partition\".y IS NULL"))
                    .matches("VALUES 1")
                    .isFullyPushedDown();

            assertThat(query("SELECT x, \"$partition\" FROM " + table.getName()))
                    .matches("VALUES (1, CAST(ROW(NULL) AS ROW(y INTEGER))), (2, CAST(ROW(20) AS ROW(y INTEGER)))");
        }
    }

    @Test
    void testPartitionHiddenColumnChangePartition()
    {
        try (TestTable table = newTrinoTable("test_change_partition", "WITH (partitioning = ARRAY['y']) AS SELECT 1 x, 10 y")) {
            assertThat(query("SELECT x, \"$partition\" FROM " + table.getName()))
                    .matches("VALUES (1, CAST(ROW(10) AS ROW(y INTEGER)))");

            // Fields absent from a row's partition spec are null
            assertUpdate("ALTER TABLE " + table.getName() + " SET PROPERTIES partitioning = ARRAY['x']");
            assertThat(query("SELECT x, \"$partition\" FROM " + table.getName()))
                    .matches("VALUES (1, CAST(ROW(10, NULL) AS ROW(y INTEGER, x INTEGER)))");

            assertUpdate("INSERT INTO " + table.getName() + " VALUES (2, 20)", 1);
            assertThat(query("SELECT x, \"$partition\" FROM " + table.getName()))
                    .matches("VALUES (1, CAST(ROW(10, NULL) AS ROW(y INTEGER, x INTEGER))), (2, CAST(ROW(NULL, 2) AS ROW(y INTEGER, x INTEGER)))");

            assertThat(query("SELECT x FROM " + table.getName() + " WHERE \"$partition\".y = 10"))
                    .isFullyPushedDown()
                    .matches("VALUES 1");

            assertThat(query("SELECT x FROM " + table.getName() + " WHERE \"$partition\".x = 2"))
                    .isFullyPushedDown()
                    .matches("VALUES 2");

            assertThat(query("SELECT x FROM " + table.getName() + " WHERE \"$partition\".x IS NULL"))
                    .isFullyPushedDown()
                    .matches("VALUES 1");

            // The engine builds no domain for rows with a NULL field, so it evaluates the comparison
            assertThat(query("SELECT x FROM " + table.getName() + " WHERE \"$partition\" = CAST(ROW(10, NULL) AS ROW(y INTEGER, x INTEGER))"))
                    .returnsEmptyResult()
                    .isNotFullyPushedDown(FilterNode.class);
            assertThat(query("SELECT x FROM " + table.getName() + " WHERE \"$partition\" > CAST(ROW(10, NULL) AS ROW(y INTEGER, x INTEGER))"))
                    .returnsEmptyResult()
                    .isNotFullyPushedDown(FilterNode.class);
            // A file whose spec lacks a field has NULL there, which equality never matches
            assertThat(query("SELECT x FROM " + table.getName() + " WHERE \"$partition\" = ROW(10, 1)"))
                    .returnsEmptyResult()
                    .isFullyPushedDown();
            // IN drops rows with a NULL field
            assertThat(query("SELECT x FROM " + table.getName() + " WHERE \"$partition\" IN (CAST(ROW(10, NULL) AS ROW(y INTEGER, x INTEGER)), ROW(10, 1))"))
                    .returnsEmptyResult()
                    .isFullyPushedDown();
            assertThat(query("SELECT x FROM " + table.getName() + " WHERE \"$partition\" = CAST(ROW(NULL, 2) AS ROW(y INTEGER, x INTEGER)) OR \"$partition\".y = 10"))
                    .matches("VALUES 1");

            // Time travel to a snapshot with files of both specs
            long snapshotId = getCurrentSnapshotId(table.getName());
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (3, 30)", 1);
            assertThat(query("SELECT x FROM " + table.getName() + " FOR VERSION AS OF " + snapshotId + " WHERE \"$partition\".y = 10"))
                    .isFullyPushedDown()
                    .matches("VALUES 1");
        }
    }

    @Test
    void testPartitionHiddenColumnFieldReAddedInV1Table()
    {
        try (TestTable table = newTrinoTable("test_partition_readded", "WITH (format_version = 1, partitioning = ARRAY['x']) AS SELECT 1 x, 10 y")) {
            assertUpdate("ALTER TABLE " + table.getName() + " SET PROPERTIES partitioning = ARRAY[]");
            assertUpdate("ALTER TABLE " + table.getName() + " SET PROPERTIES partitioning = ARRAY['x']");
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (3, 30)", 1);

            // In v1 the removed field keeps its id, so the original x and the re-added x both appear; the earlier one is suffixed with its field id
            assertThat(query("SELECT y, \"$partition\" FROM " + table.getName()))
                    .matches("VALUES (10, CAST(ROW(1, NULL) AS ROW(x_1000 INTEGER, x INTEGER))), (30, CAST(ROW(NULL, 3) AS ROW(x_1000 INTEGER, x INTEGER)))");
            assertThat(query("SELECT y FROM " + table.getName() + " WHERE \"$partition\".x_1000 = 1"))
                    .isFullyPushedDown()
                    .matches("VALUES 10");
        }
    }

    @Test
    void testPartitionHiddenColumnFieldIdCollidingWithDataColumnId()
    {
        // Partition field ids start at 1000, so bucket(c1) shares its id with data column c1000
        String columns = IntStream.rangeClosed(1, 1000)
                .mapToObj(i -> "c" + i + " integer")
                .collect(joining(", "));
        try (TestTable table = newTrinoTable("test_partition_field_id_collision", "(" + columns + ") WITH (partitioning = ARRAY['bucket(c1, 4)', 'c1000'])")) {
            String values = IntStream.rangeClosed(1, 1000)
                    .mapToObj(i -> i == 1000 ? "42" : "1")
                    .collect(joining(", "));
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (" + values + ")", 1);

            int bucket = (int) computeScalar("SELECT partition.c1_bucket FROM \"" + table.getName() + "$partitions\"");
            assertThat(bucket).isNotEqualTo(42);

            // Selecting only partition values takes the page generation fast path
            assertThat(query("SELECT \"$partition\".c1_bucket, \"$partition\".c1000, c1000 FROM " + table.getName()))
                    .matches("VALUES (" + bucket + ", 42, 42)");
            // Selecting c1 also exercises the file reader
            assertThat(query("SELECT c1, \"$partition\".c1_bucket, \"$partition\".c1000, c1000 FROM " + table.getName()))
                    .matches("VALUES (1, " + bucket + ", 42, 42)");
            assertThat(query("SELECT \"$partition\" FROM " + table.getName()))
                    .matches("SELECT CAST(ROW(" + bucket + ", 42) AS ROW(c1_bucket INTEGER, c1000 INTEGER))");
            assertThat(query("SELECT \"$partition\".c1_bucket FROM " + table.getName()))
                    .matches("VALUES " + bucket);

            // Statistics of the data column sharing its id are not reported for the partition field
            assertThat(query("SHOW STATS FOR (SELECT \"$partition\".c1_bucket FROM " + table.getName() + ")"))
                    .skippingTypesCheck()
                    .matches("VALUES ('c1_bucket', NULL, NULL, NULL, NULL, NULL, NULL), (NULL, NULL, NULL, NULL, 1e0, NULL, NULL)");

            // An expression over the partition field is not a filter on the partition column sharing its id
            assertQueryFails(
                    withPartitionFilterRequired(getSession()),
                    "SELECT c1000 FROM " + table.getName() + " WHERE \"$partition\".c1_bucket + 1 = " + (bucket + 1),
                    "Filter required for .* on at least one of the partition columns: c1, c1000");

            // A dynamic filter on the partition field must not be applied to the stats of the data column sharing its id.
            // Not partitioned by c1000, as an identity partition already keeps that id out of the reader predicate.
            try (TestTable dynamicFilterTable = newTrinoTable("test_partition_field_id_collision_dynamic_filter", "(" + columns + ") WITH (partitioning = ARRAY['bucket(c1, 4)'])");
                    TestTable build = newTrinoTable("test_partition_field_build", "(v integer)")) {
                assertUpdate("INSERT INTO " + dynamicFilterTable.getName() + " VALUES (" + values + ")", 1);
                assertUpdate("INSERT INTO " + build.getName() + " VALUES " + bucket, 1);
                Session session = Session.builder(getSession())
                        .setSystemProperty(JOIN_DISTRIBUTION_TYPE, "BROADCAST")
                        .setCatalogSessionProperty(getSession().getCatalog().orElseThrow(), DYNAMIC_FILTERING_WAIT_TIMEOUT, "10s")
                        .build();
                assertThat(query(session, "SELECT t.c1000 FROM " + dynamicFilterTable.getName() + " t JOIN " + build.getName() + " b ON t.\"$partition\".c1_bucket = b.v"))
                        .matches("VALUES 42");
            }
        }
    }

    @Test
    void testOptimizeWithPartitionHiddenColumn()
    {
        try (TestTable table = newTrinoTable("test_optimize_partition", "(id int, part int) WITH (partitioning = ARRAY['bucket(part, 3)'])")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (1, 10), (2, 20), (3, 30)", 3);
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (4, 10), (5, 20), (6, 30)", 3);

            Set<Object> filesInBucket0Before = computeActual("SELECT \"$path\" FROM " + table.getName() + " WHERE \"$partition\".part_bucket = 0").getOnlyColumnAsSet();
            Set<Object> filesInBucket1Before = computeActual("SELECT \"$path\" FROM " + table.getName() + " WHERE \"$partition\".part_bucket = 1").getOnlyColumnAsSet();
            Set<Object> filesInBucket2Before = computeActual("SELECT \"$path\" FROM " + table.getName() + " WHERE \"$partition\".part_bucket = 2").getOnlyColumnAsSet();

            assertThat(filesInBucket0Before).hasSize(2);
            assertThat(filesInBucket1Before).hasSize(2);
            assertThat(filesInBucket2Before).hasSize(2);

            // OPTIMIZE requires the filter to be enforced by the connector
            assertThatThrownBy(() -> computeActual("ALTER TABLE " + table.getName() + " EXECUTE OPTIMIZE WHERE \"$partition\".part_bucket + 1 = 1"))
                    .hasMessageContaining("connector was not able to handle provided WHERE expression");
            assertThatThrownBy(() -> computeActual("ALTER TABLE " + table.getName() + " EXECUTE OPTIMIZE WHERE \"$partition\" <> ROW(0)"))
                    .hasMessageContaining("connector was not able to handle provided WHERE expression");

            // Execute optimize procedure on the specific partition
            assertUpdate("ALTER TABLE " + table.getName() + " EXECUTE OPTIMIZE WHERE \"$partition\" = ROW(0)");
            assertThat(query("SELECT * FROM " + table.getName()))
                    .matches("VALUES (1, 10), (2, 20), (3, 30), (4, 10), (5, 20), (6, 30)");

            Set<Object> filesInBucket0After = computeActual("SELECT \"$path\" FROM " + table.getName() + " WHERE \"$partition\".part_bucket = 0").getOnlyColumnAsSet();
            Set<Object> filesInBucket1After = computeActual("SELECT \"$path\" FROM " + table.getName() + " WHERE \"$partition\".part_bucket = 1").getOnlyColumnAsSet();
            Set<Object> filesInBucket2After = computeActual("SELECT \"$path\" FROM " + table.getName() + " WHERE \"$partition\".part_bucket = 2").getOnlyColumnAsSet();

            assertThat(filesInBucket0After).hasSize(1).doesNotContain(filesInBucket0Before);
            assertThat(filesInBucket1After).hasSize(2).isEqualTo(filesInBucket1Before);
            assertThat(filesInBucket2After).hasSize(2).isEqualTo(filesInBucket2Before);

            // Repeat optimize procedure on the same bucket and verify that the file isn't rewritten
            assertUpdate("ALTER TABLE " + table.getName() + " EXECUTE OPTIMIZE WHERE \"$partition\" IN (ROW(0), ROW(3))");
            assertThat(query("SELECT * FROM " + table.getName()))
                    .matches("VALUES (1, 10), (2, 20), (3, 30), (4, 10), (5, 20), (6, 30)");

            Set<Object> filesInBucket0Repeat = computeActual("SELECT \"$path\" FROM " + table.getName() + " WHERE \"$partition\".part_bucket = 0").getOnlyColumnAsSet();
            Set<Object> filesInBucket1Repeat = computeActual("SELECT \"$path\" FROM " + table.getName() + " WHERE \"$partition\".part_bucket = 1").getOnlyColumnAsSet();
            Set<Object> filesInBucket2Repeat = computeActual("SELECT \"$path\" FROM " + table.getName() + " WHERE \"$partition\".part_bucket = 2").getOnlyColumnAsSet();

            assertThat(filesInBucket0Repeat).hasSize(1).isEqualTo(filesInBucket0After);
            assertThat(filesInBucket1Repeat).hasSize(2).isEqualTo(filesInBucket1After);
            assertThat(filesInBucket2Repeat).hasSize(2).isEqualTo(filesInBucket2After);
        }
    }

    @Test
    void testOptimizeWithPartitionHiddenColumnAfterChangeInPartitioning()
    {
        try (TestTable table = newTrinoTable("test_optimize_partition_evolution", "WITH (partitioning = ARRAY['bucket(nationkey, 5)']) AS SELECT * FROM tpch.tiny.nation")) {
            assertUpdate("INSERT INTO " + table.getName() + " SELECT * FROM tpch.tiny.nation", 25);
            assertUpdate("ALTER TABLE " + table.getName() + " SET PROPERTIES partitioning = ARRAY['nationkey']");
            assertUpdate("INSERT INTO " + table.getName() + " SELECT * FROM tpch.tiny.nation", 25);

            // Files of the old spec have no nationkey field, and files of the new spec have no nationkey_bucket field
            Set<Object> oldSpecFiles = computeActual("SELECT DISTINCT \"$path\" FROM " + table.getName() + " WHERE \"$partition\".nationkey IS NULL").getOnlyColumnAsSet();
            Set<Object> newSpecFiles = computeActual("SELECT DISTINCT \"$path\" FROM " + table.getName() + " WHERE \"$partition\".nationkey_bucket IS NULL").getOnlyColumnAsSet();
            assertThat(oldSpecFiles).hasSize(10);
            assertThat(newSpecFiles).hasSize(25);

            // Only the files of the old spec are rewritten
            assertUpdate("ALTER TABLE " + table.getName() + " EXECUTE OPTIMIZE WHERE \"$partition\".nationkey IS NULL");
            assertThat(computeActual("SELECT DISTINCT \"$path\" FROM " + table.getName() + " WHERE \"$partition\".nationkey IS NULL").getOnlyColumnAsSet())
                    .isEmpty();
            assertThat(computeActual("SELECT DISTINCT \"$path\" FROM " + table.getName() + " WHERE \"$partition\".nationkey_bucket IS NULL").getOnlyColumnAsSet())
                    .containsAll(newSpecFiles);
            assertThat(query("SELECT count(*) FROM " + table.getName()))
                    .matches("VALUES BIGINT '75'");
        }
    }

    @Test
    public void testPathHiddenColumn()
    {
        String tableName = "test_path_" + randomNameSuffix();
        @Language("SQL") String createTable = "CREATE TABLE " + tableName + " " +
                "WITH ( partitioning = ARRAY['zip'] ) AS " +
                "SELECT * FROM (VALUES " +
                "(0, 0), (3, 0), (6, 0), " +
                "(1, 1), (4, 1), (7, 1), " +
                "(2, 2), (5, 2) " +
                " ) t(userid, zip)";
        assertUpdate(createTable, 8);

        // Describe output should not have the $path hidden column
        assertThat(query("DESCRIBE " + tableName))
                .skippingTypesCheck()
                .matches("VALUES ('userid', 'integer', '', ''), ('zip', 'integer', '', '')");

        assertThat(query("SELECT file_path FROM \"" + tableName + "$files\""))
                .matches("SELECT DISTINCT \"$path\" as file_path FROM " + tableName);

        String somePath = (String) computeScalar("SELECT \"$path\" FROM " + tableName + " WHERE userid = 2");
        String anotherPath = (String) computeScalar("SELECT \"$path\" FROM " + tableName + " WHERE userid = 3");
        assertThat(query("SELECT userid FROM " + tableName + " WHERE \"$path\" = '" + somePath + "'"))
                .matches("VALUES 2, 5")
                .isFullyPushedDown();
        assertThat(query("SELECT userid FROM " + tableName + " WHERE \"$path\" IN ('" + somePath + "', '" + anotherPath + "')"))
                .matches("VALUES 0, 2, 3, 5, 6")
                .isFullyPushedDown();
        assertThat(query("SELECT userid FROM " + tableName + " WHERE \"$path\" <> '" + somePath + "'"))
                .matches("VALUES 0, 1, 3, 4, 6, 7")
                .isFullyPushedDown();
        assertThat(query("SELECT userid FROM " + tableName + " WHERE \"$path\" = '" + somePath + "' AND userid > 0"))
                .matches("VALUES 2, 5");

        assertThat(query("SELECT userid FROM " + tableName + " WHERE \"$path\" IS NOT NULL"))
                .matches("VALUES 0, 1, 2, 3, 4, 5, 6, 7")
                .isFullyPushedDown();
        assertThat(query("SELECT userid FROM " + tableName + " WHERE \"$path\" IS NULL"))
                .returnsEmptyResult()
                .isFullyPushedDown();

        assertQuerySucceeds("SHOW STATS FOR (SELECT userid FROM " + tableName + " WHERE \"$path\" = '" + somePath + "')");
        // EXPLAIN triggers stats calculation and also rendering
        assertQuerySucceeds("EXPLAIN SELECT userid FROM " + tableName + " WHERE \"$path\" = '" + somePath + "'");

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testOptimizeWithPathColumn()
    {
        String tableName = "test_optimize_with_path_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " (id integer)");

        assertUpdate("INSERT INTO " + tableName + " VALUES (1)", 1);
        assertUpdate("INSERT INTO " + tableName + " VALUES (2)", 1);
        assertUpdate("INSERT INTO " + tableName + " VALUES (3)", 1);
        assertUpdate("INSERT INTO " + tableName + " VALUES (4)", 1);

        String firstPath = (String) computeScalar("SELECT \"$path\" FROM " + tableName + " WHERE id = 1");
        String secondPath = (String) computeScalar("SELECT \"$path\" FROM " + tableName + " WHERE id = 2");
        String thirdPath = (String) computeScalar("SELECT \"$path\" FROM " + tableName + " WHERE id = 3");
        String fourthPath = (String) computeScalar("SELECT \"$path\" FROM " + tableName + " WHERE id = 4");

        List<String> initialFiles = getActiveFiles(tableName);
        assertThat(initialFiles).hasSize(4);

        // For optimize we need to set task_min_writer_count to 1, otherwise it will create more than one file.
        assertQuerySucceeds(withSingleWriterPerTask(getSession()), "ALTER TABLE " + tableName + " EXECUTE OPTIMIZE WHERE \"$path\" = '" + firstPath + "' OR \"$path\" = '" + secondPath + "'");
        assertQuerySucceeds(withSingleWriterPerTask(getSession()), "ALTER TABLE " + tableName + " EXECUTE OPTIMIZE WHERE \"$path\" = '" + thirdPath + "' OR \"$path\" = '" + fourthPath + "'");

        List<String> updatedFiles = getActiveFiles(tableName);
        assertThat(updatedFiles)
                .hasSize(2)
                .doesNotContainAnyElementsOf(initialFiles);

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testCollectingStatisticsWithPathColumnPredicate()
    {
        assertQuerySucceeds("EXPLAIN SELECT * FROM region WHERE \"$path\" = ''");

        Session collectingStatisticsSession = Session.builder(getSession())
                .setSystemProperty("collect_plan_statistics_for_all_queries", "true")
                .build();
        String tableName = "test_collect_statistics_with_path_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + "(id integer, value integer)");

        assertUpdate("INSERT INTO " + tableName + " VALUES (1, 1)", 1);
        assertUpdate("INSERT INTO " + tableName + " VALUES (2, 2)", 1);
        assertUpdate("INSERT INTO " + tableName + " VALUES (3, null)", 1);
        assertUpdate("INSERT INTO " + tableName + " VALUES (4, 4)", 1);

        // Make sure the whole table has stats
        MaterializedResult tableStatistics = computeActual(collectingStatisticsSession, "SHOW STATS FOR (SELECT * FROM %s WHERE \"$path\" IS NOT NULL)".formatted(tableName));
        MaterializedResult expectedTableStatistics =
                resultBuilder(VARCHAR, DOUBLE, DOUBLE, DOUBLE, DOUBLE, VARCHAR, VARCHAR)
                        .row("id", null, 4.0, 0.0, null, "1", "4")
                        .row("value", null, 3.0, 0.25, null, "1", "4")
                        .row(null, null, null, null, 4.0, null, null)
                        .build();
        if (format == AVRO) {
            expectedTableStatistics =
                    resultBuilder(VARCHAR, DOUBLE, DOUBLE, DOUBLE, DOUBLE, VARCHAR, VARCHAR)
                            .row("id", null, 4.0, 0.0, null, null, null)
                            .row("value", null, 3.0, 0.1, null, null, null)
                            .row(null, null, null, null, 4.0, null, null)
                            .build();
        }
        assertThat(tableStatistics).containsExactlyElementsOf(expectedTableStatistics);

        String firstPath = (String) computeScalar(collectingStatisticsSession, "SELECT \"$path\" FROM " + tableName + " WHERE id = 1");
        String secondPath = (String) computeScalar(collectingStatisticsSession, "SELECT \"$path\" FROM " + tableName + " WHERE id = 2");
        String thirdPath = (String) computeScalar(collectingStatisticsSession, "SELECT \"$path\" FROM " + tableName + " WHERE id = 3");
        String fourthPath = (String) computeScalar(collectingStatisticsSession, "SELECT \"$path\" FROM " + tableName + " WHERE id = 4");

        String pathPredicateSql = "SELECT * FROM " + tableName + " WHERE \"$path\" = '%s'";
        // Check the predicate with path
        assertQuery(collectingStatisticsSession, pathPredicateSql.formatted(firstPath), "VALUES (1, 1)");
        assertQuery(collectingStatisticsSession, pathPredicateSql.formatted(secondPath), "VALUES (2, 2)");
        assertQuery(collectingStatisticsSession, "SELECT COUNT(*) FROM %s WHERE \"$path\" = '%s' OR \"$path\" = '%s'".formatted(tableName, thirdPath, fourthPath), "VALUES 2");

        MaterializedResult firstPathStatistics = computeActual(collectingStatisticsSession, "SHOW STATS FOR (" + pathPredicateSql.formatted(firstPath) + ")");
        MaterializedResult expectedFirstPathStatistics =
                resultBuilder(VARCHAR, DOUBLE, DOUBLE, DOUBLE, DOUBLE, VARCHAR, VARCHAR)
                        .row("id", null, 1.0, 0.0, null, "1", "1")
                        .row("value", null, 1.0, 0.0, null, "1", "1")
                        .row(null, null, null, null, 1.0, null, null)
                        .build();
        if (format == AVRO) {
            expectedFirstPathStatistics =
                    resultBuilder(VARCHAR, DOUBLE, DOUBLE, DOUBLE, DOUBLE, VARCHAR, VARCHAR)
                            .row("id", null, 1.0, 0.0, null, null, null)
                            .row("value", null, 1.0, 0.0, null, null, null)
                            .row(null, null, null, null, 1.0, null, null)
                            .build();
        }
        assertThat(firstPathStatistics).containsExactlyElementsOf(expectedFirstPathStatistics);

        MaterializedResult secondThirdPathStatistics = computeActual(collectingStatisticsSession, "SHOW STATS FOR (SELECT * FROM %s WHERE \"$path\" IN ('%s', '%s'))".formatted(tableName, secondPath, thirdPath));
        MaterializedResult expectedSecondThirdPathStatistics =
                resultBuilder(VARCHAR, DOUBLE, DOUBLE, DOUBLE, DOUBLE, VARCHAR, VARCHAR)
                        .row("id", null, 2.0, 0.0, null, "2", "3")
                        .row("value", null, 1.0, 0.5, null, "2", "2")
                        .row(null, null, null, null, 2.0, null, null)
                        .build();
        if (format == AVRO) {
            expectedSecondThirdPathStatistics =
                    resultBuilder(VARCHAR, DOUBLE, DOUBLE, DOUBLE, DOUBLE, VARCHAR, VARCHAR)
                            .row("id", null, 2.0, 0.0, null, null, null)
                            .row("value", null, 2.0, 0.0, null, null, null)
                            .row(null, null, null, null, 2.0, null, null)
                            .build();
        }
        assertThat(secondThirdPathStatistics).containsExactlyElementsOf(expectedSecondThirdPathStatistics);

        MaterializedResult fourthPathStatistics = computeActual(collectingStatisticsSession, "SHOW STATS FOR (" + pathPredicateSql.formatted(fourthPath) + ")");
        MaterializedResult expectedFourthPathStatistics =
                resultBuilder(VARCHAR, DOUBLE, DOUBLE, DOUBLE, DOUBLE, VARCHAR, VARCHAR)
                        .row("id", null, 1.0, 0.0, null, "4", "4")
                        .row("value", null, 1.0, 0.0, null, "4", "4")
                        .row(null, null, null, null, 1.0, null, null)
                        .build();
        if (format == AVRO) {
            expectedFourthPathStatistics =
                    resultBuilder(VARCHAR, DOUBLE, DOUBLE, DOUBLE, DOUBLE, VARCHAR, VARCHAR)
                            .row("id", null, 1.0, 0.0, null, null, null)
                            .row("value", null, 1.0, 0.0, null, null, null)
                            .row(null, null, null, null, 1.0, null, null)
                            .build();
        }
        assertThat(fourthPathStatistics).containsExactlyElementsOf(expectedFourthPathStatistics);

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testDeleteWithPathColumn()
    {
        try (TestTable table = newTrinoTable("test_delete_with_path_", "(key int)")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (1)", 1);
            sleepUninterruptibly(1, MILLISECONDS);
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (2)", 1);

            String firstFilePath = (String) computeScalar("SELECT \"$path\" FROM " + table.getName() + " WHERE key = 1");
            assertUpdate("DELETE FROM " + table.getName() + " WHERE \"$path\" = '" + firstFilePath + "'", 1);
            assertQuery("SELECT * FROM " + table.getName(), "VALUES 2");
        }
    }

    @Test
    public void testDynamicFilteringWithPathColumn()
    {
        try (TestTable dataTable = newTrinoTable("test_df_path_data_", "(id int, value varchar)");
                TestTable filterTable = newTrinoTable("test_df_path_filter_", "(filter_id int, file_path varchar)")) {
            assertUpdate("INSERT INTO " + dataTable.getName() + " VALUES (1, 'a'), (2, 'b')", 2);
            assertUpdate("INSERT INTO " + dataTable.getName() + " VALUES (3, 'c'), (4, 'd')", 2);
            assertUpdate("INSERT INTO " + dataTable.getName() + " VALUES (5, 'e'), (6, 'f')", 2);

            String firstPath = (String) computeScalar("SELECT \"$path\" FROM " + dataTable.getName() + " WHERE id = 1");
            String secondPath = (String) computeScalar("SELECT \"$path\" FROM " + dataTable.getName() + " WHERE id = 3");
            assertUpdate("INSERT INTO " + filterTable.getName() + " VALUES (1, '%s'), (2, '%s')".formatted(firstPath, secondPath), 2);

            String selectQuery = "SELECT d.id, d.value FROM %s d JOIN %s f ON d.\"$path\" = f.file_path ORDER BY d.id"
                    .formatted(dataTable.getName(), filterTable.getName());
            Session session = Session.builder(getSession())
                    .setCatalogSessionProperty("iceberg", DYNAMIC_FILTERING_WAIT_TIMEOUT, "1s")
                    .build();
            assertQuery(session, selectQuery, "VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd')");
        }
    }

    @Test
    public void testFileModifiedTimeHiddenColumn()
            throws Exception
    {
        ZonedDateTime beforeTime = (ZonedDateTime) computeScalar("SELECT current_timestamp(3)");
        if (storageTimePrecision.toMillis(1) > 1) {
            storageTimePrecision.sleep(1);
        }
        try (TestTable table = newTrinoTable("test_file_modified_time_", "(col) AS VALUES (1)")) {
            // Describe output should not have the $file_modified_time hidden column
            assertThat(query("DESCRIBE " + table.getName()))
                    .skippingTypesCheck()
                    .matches("VALUES ('col', 'integer', '', '')");

            ZonedDateTime fileModifiedTime = (ZonedDateTime) computeScalar("SELECT \"$file_modified_time\" FROM " + table.getName());
            ZonedDateTime afterTime = (ZonedDateTime) computeScalar("SELECT current_timestamp(3)");
            assertThat(fileModifiedTime).isBetween(beforeTime, afterTime);

            storageTimePrecision.sleep(1);
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (2)", 1);
            ZonedDateTime anotherFileModifiedTime = (ZonedDateTime) computeScalar("SELECT max(\"$file_modified_time\") FROM " + table.getName());
            assertThat(fileModifiedTime)
                    .isNotEqualTo(anotherFileModifiedTime);
            assertThat(anotherFileModifiedTime).isAfter(fileModifiedTime); // to detect potential clock backward adjustment

            assertThat(query("SELECT col FROM " + table.getName() + " WHERE \"$file_modified_time\" = from_iso8601_timestamp('" + fileModifiedTime.format(ISO_OFFSET_DATE_TIME) + "')"))
                    .matches("VALUES 1")
                    .isFullyPushedDown();
            assertThat(query("SELECT col FROM " + table.getName() + " WHERE \"$file_modified_time\" IN (from_iso8601_timestamp('" + fileModifiedTime.format(ISO_OFFSET_DATE_TIME) + "'), from_iso8601_timestamp('" + anotherFileModifiedTime.format(ISO_OFFSET_DATE_TIME) + "'))"))
                    .matches("VALUES 1, 2")
                    .isFullyPushedDown();
            assertThat(query("SELECT col FROM " + table.getName() + " WHERE \"$file_modified_time\" <> from_iso8601_timestamp('" + fileModifiedTime.format(ISO_OFFSET_DATE_TIME) + "')"))
                    .matches("VALUES 2")
                    .isFullyPushedDown();
            assertThat(query("SELECT col FROM " + table.getName() + " WHERE \"$file_modified_time\" IS NOT NULL"))
                    .matches("VALUES 1, 2")
                    .isFullyPushedDown();
            assertThat(query("SELECT col FROM " + table.getName() + " WHERE \"$file_modified_time\" IS NULL"))
                    .returnsEmptyResult()
                    .isFullyPushedDown();

            assertQuerySucceeds("SHOW STATS FOR (SELECT col FROM " + table.getName() + " WHERE \"$file_modified_time\" = from_iso8601_timestamp('" + fileModifiedTime.format(ISO_OFFSET_DATE_TIME) + "'))");
            // EXPLAIN triggers stats calculation and also rendering
            assertQuerySucceeds("EXPLAIN SELECT col FROM " + table.getName() + " WHERE \"$file_modified_time\" = from_iso8601_timestamp('" + fileModifiedTime.format(ISO_OFFSET_DATE_TIME) + "')");
        }
    }

    @Test
    public void testSpecIdHiddenColumn()
    {
        try (TestTable table = newTrinoTable("test_spec_id_", "(col integer, part integer)")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (1, 10)", 1);
            assertUpdate("ALTER TABLE " + table.getName() + " SET PROPERTIES partitioning = ARRAY['part']");
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (2, 20)", 1);

            // Describe output should not have the $spec_id hidden column
            assertThat(query("DESCRIBE " + table.getName()))
                    .skippingTypesCheck()
                    .matches("VALUES ('col', 'integer', '', ''), ('part', 'integer', '', '')");

            assertThat(query("SELECT col, \"$spec_id\" FROM " + table.getName()))
                    .matches("VALUES (1, 0), (2, 1)");

            assertThat(query("SELECT col FROM " + table.getName() + " WHERE \"$spec_id\" = 0"))
                    .matches("VALUES 1")
                    .isFullyPushedDown();
            assertThat(query("SELECT col FROM " + table.getName() + " WHERE \"$spec_id\" IN (0, 1)"))
                    .matches("VALUES 1, 2")
                    .isFullyPushedDown();
            assertThat(query("SELECT col FROM " + table.getName() + " WHERE \"$spec_id\" <> 0"))
                    .matches("VALUES 2")
                    .isFullyPushedDown();
            assertThat(query("SELECT col FROM " + table.getName() + " WHERE \"$spec_id\" IS NOT NULL"))
                    .matches("VALUES 1, 2")
                    .isFullyPushedDown();
            assertThat(query("SELECT col FROM " + table.getName() + " WHERE \"$spec_id\" IS NULL"))
                    .returnsEmptyResult()
                    .isFullyPushedDown();

            // A $spec_id matching no specification prunes every file
            assertThat(query("SELECT col FROM " + table.getName() + " WHERE \"$spec_id\" = 99"))
                    .returnsEmptyResult()
                    .isFullyPushedDown();
            assertThat(query("SELECT col FROM " + table.getName() + " WHERE \"$spec_id\" = 99 AND part = 10"))
                    .returnsEmptyResult();

            assertQuerySucceeds("SHOW STATS FOR (SELECT col FROM " + table.getName() + " WHERE \"$spec_id\" = 0)");
            // EXPLAIN triggers stats calculation and also rendering
            assertQuerySucceeds("EXPLAIN SELECT col FROM " + table.getName() + " WHERE \"$spec_id\" = 0");
        }
    }

    @Test
    public void testDynamicFilteringWithSpecIdColumn()
    {
        try (TestTable dataTable = newTrinoTable("test_df_spec_id_data_", "(id int, part int)");
                TestTable filterTable = newTrinoTable("test_df_spec_id_filter_", "(spec_id int)")) {
            assertUpdate("INSERT INTO " + dataTable.getName() + " VALUES (1, 10), (2, 10)", 2);
            assertUpdate("ALTER TABLE " + dataTable.getName() + " SET PROPERTIES partitioning = ARRAY['part']");
            assertUpdate("INSERT INTO " + dataTable.getName() + " VALUES (3, 20), (4, 20)", 2);
            assertUpdate("INSERT INTO " + filterTable.getName() + " VALUES 1", 1);

            String selectQuery = "SELECT d.id FROM %s d JOIN %s f ON d.\"$spec_id\" = f.spec_id"
                    .formatted(dataTable.getName(), filterTable.getName());
            Session session = Session.builder(getSession())
                    .setCatalogSessionProperty("iceberg", DYNAMIC_FILTERING_WAIT_TIMEOUT, "1s")
                    .build();
            assertQuery(session, selectQuery, "VALUES 3, 4");
        }
    }

    @Test
    public void testOptimizeWithSpecIdColumn()
    {
        try (TestTable table = newTrinoTable("test_optimize_with_spec_id_", "(id integer, part integer)")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (1, 10)", 1);
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (2, 10)", 1);
            assertUpdate("ALTER TABLE " + table.getName() + " SET PROPERTIES partitioning = ARRAY['part']");
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (3, 20)", 1);

            assertThat(getActiveFiles(table.getName())).hasSize(3);
            assertThat(query("SELECT DISTINCT \"$spec_id\" FROM " + table.getName())).matches("VALUES 0, 1");

            // Optimizing the current specification leaves files written with the previous one untouched
            assertQuerySucceeds(withSingleWriterPerTask(getSession()), "ALTER TABLE " + table.getName() + " EXECUTE OPTIMIZE WHERE \"$spec_id\" = 1");
            assertThat(query("SELECT DISTINCT \"$spec_id\" FROM " + table.getName())).matches("VALUES 0, 1");

            // Optimizing the previous specification rewrites those files into the current partitioning
            assertQuerySucceeds(withSingleWriterPerTask(getSession()), "ALTER TABLE " + table.getName() + " EXECUTE OPTIMIZE WHERE \"$spec_id\" = 0");
            assertThat(query("SELECT DISTINCT \"$spec_id\" FROM " + table.getName())).matches("VALUES 1");

            assertThat(query("SELECT * FROM " + table.getName())).matches("VALUES (1, 10), (2, 10), (3, 20)");
        }
    }

    @Test
    public void testOptimizeWithSpecIdColumnAndPartitionPredicate()
    {
        // spec 0 partitions by (foo, bar), spec 1 partitions by (baz)
        try (TestTable table = newTrinoTable("test_optimize_spec_id_partition_", "(foo varchar, bar integer, baz integer) WITH (partitioning = ARRAY['foo', 'bar'])")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES ('a', 1, 100)", 1);
            assertUpdate("INSERT INTO " + table.getName() + " VALUES ('a', 1, 200)", 1);
            assertUpdate("INSERT INTO " + table.getName() + " VALUES ('b', 2, 300)", 1);
            assertUpdate("ALTER TABLE " + table.getName() + " SET PROPERTIES partitioning = ARRAY['baz']");
            assertUpdate("INSERT INTO " + table.getName() + " VALUES ('c', 3, 400)", 1);

            // foo is not a partition column in spec 1, but the $spec_id predicate restricts the scan to spec 0 where it is
            assertThat(query("SELECT baz FROM " + table.getName() + " WHERE \"$spec_id\" = 0 AND foo = 'a'"))
                    .matches("VALUES 100, 200")
                    .isFullyPushedDown();

            // Spanning both specs leaves the filter to the engine, because spec 1 does not partition by foo
            assertThat(query("SELECT baz FROM " + table.getName() + " WHERE \"$spec_id\" IN (0, 1) AND foo = 'a'"))
                    .matches("VALUES 100, 200")
                    .isNotFullyPushedDown(FilterNode.class);

            assertThat(getActiveFiles(table.getName())).hasSize(4);

            assertQuerySucceeds(withSingleWriterPerTask(getSession()), "ALTER TABLE " + table.getName() + " EXECUTE OPTIMIZE WHERE \"$spec_id\" = 0 AND foo = 'a'");

            // Only the targeted files are rewritten, into the current partitioning
            assertThat(query("SELECT foo, \"$spec_id\" FROM " + table.getName()))
                    .matches("VALUES (VARCHAR 'a', 1), (VARCHAR 'a', 1), (VARCHAR 'b', 0), (VARCHAR 'c', 1)");
            assertThat(query("SELECT * FROM " + table.getName()))
                    .matches("VALUES (VARCHAR 'a', 1, 100), (VARCHAR 'a', 1, 200), (VARCHAR 'b', 2, 300), (VARCHAR 'c', 3, 400)");

            // OPTIMIZE still fails when the predicate is not enforceable in every selected spec
            assertThatThrownBy(() -> getQueryRunner().execute("ALTER TABLE " + table.getName() + " EXECUTE OPTIMIZE WHERE \"$spec_id\" IN (0, 1) AND foo = 'a'"))
                    .isInstanceOf(QueryFailedException.class)
                    .hasMessage("Unexpected FilterNode found in plan; probably connector was not able to handle provided WHERE expression");
        }
    }

    @Test
    public void testOptimizeWithFileModifiedTimeColumn()
            throws Exception
    {
        try (TestTable table = newTrinoTable("test_optimize_with_file_modified_time_", "(id INT)")) {
            String tableName = table.getName();

            assertUpdate("INSERT INTO " + tableName + " VALUES (1)", 1);
            storageTimePrecision.sleep(1);
            assertUpdate("INSERT INTO " + tableName + " VALUES (2)", 1);
            storageTimePrecision.sleep(1);
            assertUpdate("INSERT INTO " + tableName + " VALUES (3)", 1);
            storageTimePrecision.sleep(1);
            assertUpdate("INSERT INTO " + tableName + " VALUES (4)", 1);

            ZonedDateTime firstFileModifiedTime = (ZonedDateTime) computeScalar("SELECT \"$file_modified_time\" FROM " + tableName + " WHERE id = 1");
            ZonedDateTime secondFileModifiedTime = (ZonedDateTime) computeScalar("SELECT \"$file_modified_time\" FROM " + tableName + " WHERE id = 2");
            ZonedDateTime thirdFileModifiedTime = (ZonedDateTime) computeScalar("SELECT \"$file_modified_time\" FROM " + tableName + " WHERE id = 3");
            ZonedDateTime fourthFileModifiedTime = (ZonedDateTime) computeScalar("SELECT \"$file_modified_time\" FROM " + tableName + " WHERE id = 4");
            // Sanity check
            assertThat(List.of(firstFileModifiedTime, secondFileModifiedTime, thirdFileModifiedTime, fourthFileModifiedTime))
                    .doesNotHaveDuplicates();

            List<String> initialFiles = getActiveFiles(tableName);
            assertThat(initialFiles).hasSize(4);

            storageTimePrecision.sleep(1);
            // For optimize we need to set task_min_writer_count to 1, otherwise it will create more than one file.
            assertQuerySucceeds(withSingleWriterPerTask(getSession()), "ALTER TABLE " + tableName + " EXECUTE OPTIMIZE WHERE " +
                    "\"$file_modified_time\" = from_iso8601_timestamp('" + firstFileModifiedTime.format(ISO_OFFSET_DATE_TIME) + "') OR " +
                    "\"$file_modified_time\" = from_iso8601_timestamp('" + secondFileModifiedTime.format(ISO_OFFSET_DATE_TIME) + "')");
            assertQuerySucceeds(withSingleWriterPerTask(getSession()), "ALTER TABLE " + tableName + " EXECUTE OPTIMIZE WHERE " +
                    "\"$file_modified_time\" = from_iso8601_timestamp('" + thirdFileModifiedTime.format(ISO_OFFSET_DATE_TIME) + "') OR " +
                    "\"$file_modified_time\" = from_iso8601_timestamp('" + fourthFileModifiedTime.format(ISO_OFFSET_DATE_TIME) + "')");

            List<String> updatedFiles = getActiveFiles(tableName);
            assertThat(updatedFiles)
                    .hasSize(2)
                    .doesNotContainAnyElementsOf(initialFiles);
        }
    }

    @Test
    public void testDeleteWithFileModifiedTimeColumn()
            throws Exception
    {
        try (TestTable table = newTrinoTable("test_delete_with_file_modified_time_", "(key int)")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (1)", 1);
            storageTimePrecision.sleep(1);
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (2)", 1);

            ZonedDateTime oldModifiedTime = (ZonedDateTime) computeScalar("SELECT \"$file_modified_time\" FROM " + table.getName() + " WHERE key = 1");
            assertUpdate("DELETE FROM " + table.getName() + " WHERE \"$file_modified_time\" = from_iso8601_timestamp('" + oldModifiedTime.format(ISO_OFFSET_DATE_TIME) + "')", 1);
            assertQuery("SELECT * FROM " + table.getName(), "VALUES 2");
        }
    }

    @Test
    public void testExpireSnapshots()
            throws Exception
    {
        String tableName = "test_expiring_snapshots_" + randomNameSuffix();
        Session sessionWithShortRetentionUnlocked = prepareCleanUpSession();
        assertUpdate("CREATE TABLE " + tableName + " (key varchar, value integer)");
        assertUpdate("INSERT INTO " + tableName + " VALUES ('one', 1)", 1);
        assertUpdate("INSERT INTO " + tableName + " VALUES ('two', 2)", 1);
        assertThat(query("SELECT sum(value), listagg(key, ' ') WITHIN GROUP (ORDER BY key) FROM " + tableName))
                .matches("VALUES (BIGINT '3', VARCHAR 'one two')");

        List<Long> initialSnapshots = getSnapshotIds(tableName);
        String tableLocation = getTableLocation(tableName);
        List<String> initialFiles = getAllMetadataFilesFromTableDirectory(tableLocation);
        assertQuerySucceeds(sessionWithShortRetentionUnlocked, "ALTER TABLE " + tableName + " EXECUTE EXPIRE_SNAPSHOTS (retention_threshold => '0s')");

        assertThat(query("SELECT sum(value), listagg(key, ' ') WITHIN GROUP (ORDER BY key) FROM " + tableName))
                .matches("VALUES (BIGINT '3', VARCHAR 'one two')");
        List<String> updatedFiles = getAllMetadataFilesFromTableDirectory(tableLocation);
        List<Long> updatedSnapshots = getSnapshotIds(tableName);
        assertThat(updatedFiles).hasSize(initialFiles.size() - 2);
        assertThat(updatedSnapshots.size()).isLessThan(initialSnapshots.size());
        assertThat(updatedSnapshots).hasSize(1);
        assertThat(initialSnapshots).containsAll(updatedSnapshots);
    }

    @Test
    public void testExpireSnapshotsWithGcDisabled()
    {
        try (TestTable table = newTrinoTable("test_expire_snapshots_gc_disabled_", "(key varchar, value integer) WITH (gc_enabled = false)")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES ('one', 1)", 1);
            assertUpdate("INSERT INTO " + table.getName() + " VALUES ('two', 2)", 1);
            List<Long> initialSnapshots = getSnapshotIds(table.getName());

            assertThat(query(
                    prepareCleanUpSession(),
                    "ALTER TABLE " + table.getName() + " EXECUTE EXPIRE_SNAPSHOTS (retention_threshold => '0s')"))
                    .failure()
                    .hasErrorCode(ICEBERG_GC_DISABLED)
                    .hasMessage("Cannot expire snapshots from a table with 'gc_enabled' set to false");
            assertThat(getSnapshotIds(table.getName())).isEqualTo(initialSnapshots);
        }
    }

    @Test
    public void testExpireSnapshotsMaterializedView()
            throws Exception
    {
        String tableName = "test_expiring_snapshots_" + randomNameSuffix();
        String mvName = "test_expiring_snapshots_mv_" + randomNameSuffix();
        Session sessionWithShortRetentionUnlocked = prepareCleanUpSession();
        assertUpdate("CREATE TABLE " + tableName + " (key varchar, value integer)");
        assertUpdate("CREATE MATERIALIZED VIEW " + mvName + " AS SELECT * FROM " + tableName);

        assertUpdate("INSERT INTO " + tableName + " VALUES ('one', 1)", 1);
        assertUpdate("REFRESH MATERIALIZED VIEW " + mvName, 1);

        assertUpdate("INSERT INTO " + tableName + " VALUES ('two', 2)", 1);
        assertUpdate("REFRESH MATERIALIZED VIEW " + mvName, 1);

        assertThat(query("SELECT sum(value), listagg(key, ' ') WITHIN GROUP (ORDER BY key) FROM " + mvName))
                .matches("VALUES (BIGINT '3', VARCHAR 'one two')");

        List<Long> initialSnapshots = getSnapshotIds(mvName);
        String storageTableLocation = getMvStorageTableLocation(mvName);
        List<String> initialFiles = getAllMetadataFilesFromTableDirectory(storageTableLocation);
        assertQuerySucceeds(sessionWithShortRetentionUnlocked, "ALTER MATERIALIZED VIEW " + mvName + " EXECUTE EXPIRE_SNAPSHOTS (retention_threshold => '0s')");

        assertThat(query("SELECT sum(value), listagg(key, ' ') WITHIN GROUP (ORDER BY key) FROM " + mvName))
                .matches("VALUES (BIGINT '3', VARCHAR 'one two')");
        List<String> updatedFiles = getAllMetadataFilesFromTableDirectory(storageTableLocation);
        List<Long> updatedSnapshots = getSnapshotIds(mvName);
        assertThat(updatedFiles).hasSizeLessThan(initialFiles.size());
        assertThat(updatedSnapshots.size()).isLessThan(initialSnapshots.size());
        assertThat(updatedSnapshots).hasSize(1);
        assertThat(initialSnapshots).containsAll(updatedSnapshots);
    }

    @Test
    public void testExpireSnapshotsPartitionedTable()
            throws Exception
    {
        String tableName = "test_expiring_snapshots_partitioned_table" + randomNameSuffix();
        Session sessionWithShortRetentionUnlocked = prepareCleanUpSession();
        assertUpdate("CREATE TABLE " + tableName + " (col1 BIGINT, col2 BIGINT) WITH (partitioning = ARRAY['col1'])");
        assertUpdate("INSERT INTO " + tableName + " VALUES(1, 100), (1, 101), (1, 102), (2, 200), (2, 201), (3, 300)", 6);
        assertUpdate("DELETE FROM " + tableName + " WHERE col1 = 1", 3);
        assertUpdate("INSERT INTO " + tableName + " VALUES(4, 400)", 1);
        assertQuery("SELECT sum(col2) FROM " + tableName, "SELECT 1101");
        List<String> initialDataFiles = getAllDataFilesFromTableDirectory(tableName);
        List<Long> initialSnapshots = getSnapshotIds(tableName);

        assertQuerySucceeds(sessionWithShortRetentionUnlocked, "ALTER TABLE " + tableName + " EXECUTE EXPIRE_SNAPSHOTS (retention_threshold => '0s')");

        List<String> updatedDataFiles = getAllDataFilesFromTableDirectory(tableName);
        List<Long> updatedSnapshots = getSnapshotIds(tableName);
        assertQuery("SELECT sum(col2) FROM " + tableName, "SELECT 1101");
        assertThat(updatedDataFiles.size()).isLessThan(initialDataFiles.size());
        assertThat(updatedSnapshots.size()).isLessThan(initialSnapshots.size());
    }

    @Test
    public void testExpireSnapshotsRetainLast()
            throws Exception
    {
        String tableName = "test_expiring_snapshots_" + randomNameSuffix();
        Session sessionWithShortRetentionUnlocked = prepareCleanUpSession();
        assertUpdate("CREATE TABLE " + tableName + " (key varchar, value integer)");
        assertUpdate("INSERT INTO " + tableName + " VALUES ('one', 1)", 1);
        assertUpdate("INSERT INTO " + tableName + " VALUES ('two', 2)", 1);
        assertUpdate("INSERT INTO " + tableName + " VALUES ('three', 3)", 1);
        assertThat(query("SELECT sum(value), listagg(key, ' ') WITHIN GROUP (ORDER BY key) FROM " + tableName))
                .matches("VALUES (BIGINT '6', VARCHAR 'one three two')");

        List<Long> initialSnapshots = getSnapshotIds(tableName);
        String tableLocation = getTableLocation(tableName);
        List<String> initialFiles = getAllMetadataFilesFromTableDirectory(tableLocation);
        assertQuerySucceeds(sessionWithShortRetentionUnlocked, "ALTER TABLE " + tableName + " EXECUTE EXPIRE_SNAPSHOTS (retention_threshold => '0s', retain_last => 2)");

        assertThat(query("SELECT sum(value), listagg(key, ' ') WITHIN GROUP (ORDER BY key) FROM " + tableName))
                .matches("VALUES (BIGINT '6', VARCHAR 'one three two')");
        List<String> updatedFiles = getAllMetadataFilesFromTableDirectory(tableLocation);
        List<Long> updatedSnapshots = getSnapshotIds(tableName);
        assertThat(updatedFiles).hasSize(initialFiles.size() - 2);
        assertThat(updatedSnapshots.size()).isLessThan(initialSnapshots.size());
        assertThat(updatedSnapshots).hasSize(2);
        assertThat(initialSnapshots).containsAll(updatedSnapshots);
    }

    @Test
    public void testExpireSnapshotsCleanExpiredMetadata()
            throws Exception
    {
        String tableName = "test_expiring_snapshots_" + randomNameSuffix();
        Session sessionWithShortRetentionUnlocked = prepareCleanUpSession();
        assertUpdate("CREATE TABLE " + tableName + " (key varchar, value integer)");
        assertUpdate("INSERT INTO " + tableName + " VALUES ('one', 1)", 1);
        assertUpdate("ALTER TABLE " + tableName + " DROP COLUMN value");
        assertUpdate("INSERT INTO " + tableName + " VALUES 'two'", 1);
        assertThat(query("SELECT * FROM " + tableName))
                .matches("VALUES VARCHAR 'one', 'two'");

        List<Long> initialSnapshots = getSnapshotIds(tableName);
        String tableLocation = getTableLocation(tableName);
        List<String> initialFiles = getAllMetadataFilesFromTableDirectory(tableLocation);
        assertQuerySucceeds(sessionWithShortRetentionUnlocked, "ALTER TABLE " + tableName + " EXECUTE EXPIRE_SNAPSHOTS(retention_threshold => '0s', clean_expired_metadata => true)");

        assertThat(query("SELECT * FROM " + tableName))
                .matches("VALUES VARCHAR 'one', 'two'");
        List<String> updatedFiles = getAllMetadataFilesFromTableDirectory(tableLocation);
        List<Long> updatedSnapshots = getSnapshotIds(tableName);
        assertThat(updatedFiles).hasSize(initialFiles.size() - 2);
        assertThat(updatedSnapshots.size()).isLessThan(initialSnapshots.size());
        assertThat(updatedSnapshots).hasSize(1);
        assertThat(initialSnapshots).containsAll(updatedSnapshots);

        for (String updateFile : updatedFiles) {
            if (!updateFile.endsWith(".metadata.json")) {
                continue;
            }

            String fileName = updateFile.substring(updateFile.lastIndexOf('/') + 1);
            String metadata = readFile(updateFile);
            if (fileName.startsWith("00000") || fileName.startsWith("00001")) {
                // CREATE TABLE and first INSERT only have schema-id 0
                assertThat(metadata).contains("\"schema-id\":0").doesNotContain("\"schema-id\":1");
            }
            else if (fileName.startsWith("00002") || fileName.startsWith("00003")) {
                // DROP COLUMN and second INSERT have both schema-id 0 and 1
                assertThat(metadata).contains("\"schema-id\":0", "\"schema-id\":1");
            }
            else if (fileName.startsWith("00004")) {
                // Final metadata only has schema-id 1 after cleaning expired metadata
                assertThat(metadata).contains("\"schema-id\":1").doesNotContain("\"schema-id\":0");
            }
            else {
                throw new IllegalStateException("Unexpected metadata file: " + updateFile);
            }
        }
    }

    private String readFile(String location)
            throws IOException
    {
        try (TrinoInputStream inputStream = fileSystem.newInputFile(Location.of(location)).newStream()) {
            return new String(inputStream.readAllBytes(), UTF_8);
        }
    }

    @Test
    public void testExpireSnapshotsOnSnapshot()
    {
        String tableName = "test_expire_snapshots_on_snapshot_" + randomNameSuffix();

        assertUpdate("CREATE TABLE " + tableName + " (a) AS VALUES 11", 1);
        long snapshotId = getCurrentSnapshotId(tableName);
        assertUpdate("INSERT INTO " + tableName + " VALUES 22", 1);
        assertThat(query("ALTER TABLE \"%s@%d\" EXECUTE EXPIRE_SNAPSHOTS".formatted(tableName, snapshotId)))
                .failure().hasMessage(format("line 1:7: Table 'iceberg.tpch.\"%s@%s\"' does not exist", tableName, snapshotId));
        assertThat(query("SELECT * FROM " + tableName))
                .matches("VALUES 11, 22");

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testExpireSnapshotsSystemTable()
    {
        assertThat(query("ALTER TABLE \"nation$files\" EXECUTE EXPIRE_SNAPSHOTS"))
                .failure().hasMessage("This connector does not support table procedures");
        assertThat(query("ALTER TABLE \"nation$snapshots\" EXECUTE EXPIRE_SNAPSHOTS"))
                .failure().hasMessage("This connector does not support table procedures");
    }

    @Test
    public void testExplainExpireSnapshotOutput()
    {
        String tableName = "test_expiring_snapshots_output" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " (key varchar, value integer) WITH (partitioning = ARRAY['key'])");
        assertUpdate("INSERT INTO " + tableName + " VALUES ('one', 1)", 1);
        assertUpdate("INSERT INTO " + tableName + " VALUES ('two', 2)", 1);

        assertExplain("EXPLAIN ALTER TABLE " + tableName + " EXECUTE EXPIRE_SNAPSHOTS (retention_threshold => '0s')",
                "SimpleTableExecute\\[table = iceberg:schemaTableName:tpch.test_expiring_snapshots.*\\[retentionThreshold=0\\.00s, retainLast=1, cleanExpiredMetadata=false].*");
    }

    @Test
    public void testExpireSnapshotsParameterValidation()
    {
        assertQueryFails(
                "ALTER TABLE no_such_table_exists EXECUTE EXPIRE_SNAPSHOTS",
                "\\Qline 1:7: Table 'iceberg.tpch.no_such_table_exists' does not exist");
        assertQueryFails(
                "ALTER TABLE nation EXECUTE EXPIRE_SNAPSHOTS (retention_threshold => '33')",
                "\\Qline 1:46: Unable to set catalog 'iceberg' table procedure 'EXPIRE_SNAPSHOTS' property 'retention_threshold' to ['33']: duration is not a valid data duration string: 33");
        assertQueryFails(
                "ALTER TABLE nation EXECUTE EXPIRE_SNAPSHOTS (retention_threshold => '33mb')",
                "\\Qline 1:46: Unable to set catalog 'iceberg' table procedure 'EXPIRE_SNAPSHOTS' property 'retention_threshold' to ['33mb']: Unknown time unit: mb");
        assertQueryFails(
                "ALTER TABLE nation EXECUTE EXPIRE_SNAPSHOTS (retention_threshold => '33s')",
                "\\QRetention specified (33.00s) is shorter than the minimum retention configured in the system (7.00d). Minimum retention can be changed with iceberg.expire-snapshots.min-retention configuration property or iceberg.expire_snapshots_min_retention session property");

        assertQueryFails(
                "ALTER TABLE nation EXECUTE EXPIRE_SNAPSHOTS (retain_last => 0)",
                ".* Number of snapshots to retain must be at least 1");
        assertQueryFails(
                "ALTER TABLE nation EXECUTE EXPIRE_SNAPSHOTS (retain_last => -1)",
                ".* Number of snapshots to retain must be at least 1");
    }

    @Test
    public void testExplainOptimize()
    {
        Session sessionWithIgnoreStatsCalculatorFailuresFalse = withoutIgnoreStatsCalculatorFailures(getSession());

        String tableName = "test_explain_optimize" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " (key varchar, value integer) WITH (partitioning = ARRAY['key'])");
        assertUpdate("INSERT INTO " + tableName + " VALUES ('one', 1)", 1);
        assertUpdate("INSERT INTO " + tableName + " VALUES ('two', 2)", 1);

        assertExplain(
                sessionWithIgnoreStatsCalculatorFailuresFalse,
                "EXPLAIN ALTER TABLE " + tableName + " EXECUTE OPTIMIZE",
                ".*Output layout:.*");
    }

    @Test
    public void testExplainAnalyzeOptimize()
    {
        Session sessionWithIgnoreStatsCalculatorFailuresFalse = withoutIgnoreStatsCalculatorFailures(getSession());

        String tableName = "test_explain_analyze_optimize" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " (key varchar, value integer) WITH (partitioning = ARRAY['key'])");
        assertUpdate("INSERT INTO " + tableName + " VALUES ('one', 1)", 1);
        assertUpdate("INSERT INTO " + tableName + " VALUES ('two', 2)", 1);

        assertExplain(
                sessionWithIgnoreStatsCalculatorFailuresFalse,
                "EXPLAIN ANALYZE ALTER TABLE " + tableName + " EXECUTE OPTIMIZE",
                ".*Output layout:.*");
    }

    @Test
    public void testRemoveOrphanFilesWithUnexpectedMissingManifest()
            throws Exception
    {
        String tableName = "test_remove_orphan_files_with_missing_manifest_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " (key varchar, value integer)");
        assertUpdate("INSERT INTO " + tableName + " VALUES ('one', 1)", 1);
        String manifestFileToRemove = (String) computeScalar("SELECT path FROM \"" + tableName + "$manifests\"");
        fileSystem.deleteFile(Location.of(manifestFileToRemove));

        assertThat(query("ALTER TABLE " + tableName + " EXECUTE REMOVE_ORPHAN_FILES"))
                .failure()
                .hasErrorCode(ICEBERG_INVALID_METADATA)
                .hasMessage("Manifest file does not exist: " + manifestFileToRemove);
    }

    @Test
    public void testRemoveOrphanFiles()
            throws Exception
    {
        String tableName = "test_deleting_orphan_files_unnecessary_files" + randomNameSuffix();
        Session sessionWithShortRetentionUnlocked = prepareCleanUpSession();
        assertUpdate("CREATE TABLE " + tableName + " (key varchar, value integer)");
        assertUpdate("INSERT INTO " + tableName + " VALUES ('one', 1)", 1);
        assertUpdate("INSERT INTO " + tableName + " VALUES ('two', 2), ('three', 3)", 2);
        assertUpdate("DELETE FROM " + tableName + " WHERE key = 'two'", 1);
        String location = getTableLocation(tableName);
        String orphanFile1 = getIcebergTableDataPath(location) + "/invalidData1." + format;
        String orphanFile2 = getIcebergTableDataPath(location) + "/invalidData2." + format;
        int orphanFile1Bytes = 123;
        int orphanFile2Bytes = 456;
        int totalOrphanBytes = orphanFile1Bytes + orphanFile2Bytes;
        createFile(orphanFile1, new byte[orphanFile1Bytes]);
        createFile(orphanFile2, new byte[orphanFile2Bytes]);
        List<String> initialDataFiles = getAllDataFilesFromTableDirectory(tableName);
        assertThat(initialDataFiles).contains(orphanFile1, orphanFile2);

        assertUpdate(
                sessionWithShortRetentionUnlocked,
                "ALTER TABLE " + tableName + " EXECUTE REMOVE_ORPHAN_FILES (retention_threshold => '0s')",
                "VALUES ('processed_manifests_count', 3), ('active_files_count', 16), ('scanned_files_count', 18), ('deleted_files_count', 2), ('deleted_bytes', " + totalOrphanBytes + ")");
        assertQuery("SELECT * FROM " + tableName, "VALUES ('one', 1), ('three', 3)");

        List<String> updatedDataFiles = getAllDataFilesFromTableDirectory(tableName);
        assertThat(updatedDataFiles.size()).isLessThan(initialDataFiles.size());
        assertThat(updatedDataFiles).doesNotContain(orphanFile1, orphanFile2);
    }

    @Test
    public void testRemoveOrphanFilesWithGcDisabled()
            throws Exception
    {
        try (TestTable table = newTrinoTable("test_remove_orphan_files_gc_disabled_", "(key varchar, value integer) WITH (gc_enabled = false)")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES ('one', 1)", 1);
            String orphanFile = getIcebergTableDataPath(getTableLocation(table.getName())) + "/invalidData." + format;
            createFile(orphanFile, new byte[123]);

            assertThat(query(
                    prepareCleanUpSession(),
                    "ALTER TABLE " + table.getName() + " EXECUTE REMOVE_ORPHAN_FILES (retention_threshold => '0s')"))
                    .failure()
                    .hasErrorCode(ICEBERG_GC_DISABLED)
                    .hasMessage("Cannot remove orphan files from a table with 'gc_enabled' set to false");
            assertThat(getAllDataFilesFromTableDirectory(table.getName())).contains(orphanFile);
        }
    }

    @Test
    public void testRemoveOrphanFilesMaterializedView()
            throws Exception
    {
        String tableName = "test_deleting_orphan_files_unnecessary_files_" + randomNameSuffix();
        String mvName = "test_deleting_orphan_files_unnecessary_files_mv_" + randomNameSuffix();
        Session sessionWithShortRetentionUnlocked = prepareCleanUpSession();
        assertUpdate("CREATE TABLE " + tableName + " (key varchar, value integer)");
        assertUpdate("CREATE MATERIALIZED VIEW " + mvName + " AS SELECT * FROM " + tableName);
        assertUpdate("INSERT INTO " + tableName + " VALUES ('one', 1)", 1);
        assertUpdate("REFRESH MATERIALIZED VIEW " + mvName, 1);
        assertUpdate("INSERT INTO " + tableName + " VALUES ('two', 2), ('three', 3)", 2);
        assertUpdate("REFRESH MATERIALIZED VIEW " + mvName, 2);
        assertUpdate("DELETE FROM " + tableName + " WHERE key = 'two'", 1);
        // performs full refresh as there has been a DELETE, so refresh goes through whole table (2 rows)
        assertUpdate("REFRESH MATERIALIZED VIEW " + mvName, 2);
        String location = getMvStorageTableLocation(mvName);
        String orphanFile1 = getIcebergTableDataPath(location) + "/invalidData1." + format;
        String orphanFile2 = getIcebergTableDataPath(location) + "/invalidData2." + format;
        int orphanFile1Bytes = 123;
        int orphanFile2Bytes = 456;
        int totalOrphanBytes = orphanFile1Bytes + orphanFile2Bytes;
        createFile(orphanFile1, new byte[orphanFile1Bytes]);
        createFile(orphanFile2, new byte[orphanFile2Bytes]);
        List<String> initialDataFiles = getAllDataFilesFromMvStorageTableDirectory(mvName);
        assertThat(initialDataFiles).contains(orphanFile1, orphanFile2);

        assertUpdate(
                sessionWithShortRetentionUnlocked,
                "ALTER MATERIALIZED VIEW " + mvName + " EXECUTE REMOVE_ORPHAN_FILES (retention_threshold => '0s')",
                "VALUES ('processed_manifests_count', 5), ('active_files_count', 17), ('scanned_files_count', 19), ('deleted_files_count', 2), ('deleted_bytes', " + totalOrphanBytes + ")");
        assertQuery("SELECT * FROM " + mvName, "VALUES ('one', 1), ('three', 3)");

        List<String> updatedDataFiles = getAllDataFilesFromMvStorageTableDirectory(mvName);
        assertThat(updatedDataFiles.size()).isLessThan(initialDataFiles.size());
        assertThat(updatedDataFiles).doesNotContain(orphanFile1, orphanFile2);
    }

    @Test
    public void testIfRemoveOrphanFilesCleansUnnecessaryDataFilesInPartitionedTable()
            throws Exception
    {
        String tableName = "test_deleting_orphan_files_unnecessary_files" + randomNameSuffix();
        Session sessionWithShortRetentionUnlocked = prepareCleanUpSession();
        assertUpdate("CREATE TABLE " + tableName + " (key varchar, value integer) WITH (partitioning = ARRAY['key'])");
        assertUpdate("INSERT INTO " + tableName + " VALUES ('one', 1)", 1);
        assertUpdate("INSERT INTO " + tableName + " VALUES ('two', 2)", 1);
        String tableLocation = getTableLocation(tableName);
        String orphanFile = getIcebergTableDataPath(tableLocation) + "/key=one/invalidData." + format;
        createFile(orphanFile);
        List<String> initialDataFiles = getAllDataFilesFromTableDirectory(tableName);
        assertThat(initialDataFiles).contains(orphanFile);

        assertQuerySucceeds(sessionWithShortRetentionUnlocked, "ALTER TABLE " + tableName + " EXECUTE REMOVE_ORPHAN_FILES (retention_threshold => '0s')");

        List<String> updatedDataFiles = getAllDataFilesFromTableDirectory(tableName);
        assertThat(updatedDataFiles.size()).isLessThan(initialDataFiles.size());
        assertThat(updatedDataFiles).doesNotContain(orphanFile);
    }

    @Test
    public void testIfRemoveOrphanFilesCleansUnnecessaryMetadataFilesInPartitionedTable()
            throws Exception
    {
        String tableName = "test_deleting_orphan_files_unnecessary_files" + randomNameSuffix();
        Session sessionWithShortRetentionUnlocked = prepareCleanUpSession();
        assertUpdate("CREATE TABLE " + tableName + " (key varchar, value integer) WITH (partitioning = ARRAY['key'])");
        assertUpdate("INSERT INTO " + tableName + " VALUES ('one', 1)", 1);
        assertUpdate("INSERT INTO " + tableName + " VALUES ('two', 2)", 1);
        String tableLocation = getTableLocation(tableName);
        String orphanMetadataFile = getIcebergTableMetadataPath(tableLocation) + "/invalidData." + format;
        createFile(orphanMetadataFile);
        List<String> initialMetadataFiles = getAllMetadataFilesFromTableDirectory(tableLocation);
        assertThat(initialMetadataFiles).contains(orphanMetadataFile);

        assertQuerySucceeds(sessionWithShortRetentionUnlocked, "ALTER TABLE " + tableName + " EXECUTE REMOVE_ORPHAN_FILES (retention_threshold => '0s')");

        List<String> updatedMetadataFiles = getAllMetadataFilesFromTableDirectory(tableLocation);
        assertThat(updatedMetadataFiles.size()).isLessThan(initialMetadataFiles.size());
        assertThat(updatedMetadataFiles).doesNotContain(orphanMetadataFile);
    }

    @Test
    public void testCleaningUpWithTableWithSpecifiedLocation()
            throws IOException
    {
        testCleaningUpWithTableWithSpecifiedLocation("");
        testCleaningUpWithTableWithSpecifiedLocation("/");
        testCleaningUpWithTableWithSpecifiedLocation("//");
        testCleaningUpWithTableWithSpecifiedLocation("///");
    }

    private void testCleaningUpWithTableWithSpecifiedLocation(String suffix)
            throws IOException
    {
        String tableName = "test_table_cleaning_up_with_location" + randomNameSuffix();
        String tableLocation = getDistributedQueryRunner().getCoordinator().getBaseDataDir().toUri().toASCIIString() + randomNameSuffix() + suffix;
        String tableDirectory = new File(URI.create(tableLocation)).getPath(); // validates this is file:// URI and normalizes

        assertUpdate(format("CREATE TABLE %s (key varchar, value integer) WITH(location = '%s')", tableName, tableLocation));
        assertUpdate("INSERT INTO " + tableName + " VALUES ('one', 1)", 1);
        assertUpdate("INSERT INTO " + tableName + " VALUES ('two', 2)", 1);

        List<String> initialMetadataFiles = getAllMetadataFilesFromTableDirectory(tableDirectory);
        List<Long> initialSnapshots = getSnapshotIds(tableName);
        assertThat(initialSnapshots).as("initialSnapshots")
                .hasSize(3); // CREATE TABLE creates a snapshot

        Session sessionWithShortRetentionUnlocked = prepareCleanUpSession();
        assertQuerySucceeds(sessionWithShortRetentionUnlocked, "ALTER TABLE " + tableName + " EXECUTE EXPIRE_SNAPSHOTS (retention_threshold => '0s')");
        assertQuerySucceeds(sessionWithShortRetentionUnlocked, "ALTER TABLE " + tableName + " EXECUTE REMOVE_ORPHAN_FILES (retention_threshold => '0s')");
        List<String> prunedMetadataFiles = getAllMetadataFilesFromTableDirectory(tableDirectory);
        List<Long> prunedSnapshots = getSnapshotIds(tableName);
        assertThat(prunedMetadataFiles).as("prunedMetadataFiles")
                .hasSize(initialMetadataFiles.size() - 2);
        assertThat(prunedSnapshots).as("prunedSnapshots")
                .hasSizeLessThan(initialSnapshots.size())
                .hasSize(1);
        assertThat(initialSnapshots).containsAll(prunedSnapshots);

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testExplainRemoveOrphanFilesOutput()
    {
        String tableName = "test_remove_orphan_files_output" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " (key varchar, value integer) WITH (partitioning = ARRAY['key'])");
        assertUpdate("INSERT INTO " + tableName + " VALUES ('one', 1)", 1);
        assertUpdate("INSERT INTO " + tableName + " VALUES ('two', 2)", 1);

        assertExplain("EXPLAIN ALTER TABLE " + tableName + " EXECUTE REMOVE_ORPHAN_FILES (retention_threshold => '0s')",
                "SimpleTableExecute\\[table = iceberg:schemaTableName:tpch.test_remove_orphan_files.*\\[retentionThreshold=0\\.00s].*");
    }

    @Test
    public void testRemoveOrphanFilesParameterValidation()
    {
        assertQueryFails(
                "ALTER TABLE no_such_table_exists EXECUTE REMOVE_ORPHAN_FILES",
                "\\Qline 1:7: Table 'iceberg.tpch.no_such_table_exists' does not exist");
        assertQueryFails(
                "ALTER TABLE nation EXECUTE REMOVE_ORPHAN_FILES (retention_threshold => '33')",
                "\\Qline 1:49: Unable to set catalog 'iceberg' table procedure 'REMOVE_ORPHAN_FILES' property 'retention_threshold' to ['33']: duration is not a valid data duration string: 33");
        assertQueryFails(
                "ALTER TABLE nation EXECUTE REMOVE_ORPHAN_FILES (retention_threshold => '33mb')",
                "\\Qline 1:49: Unable to set catalog 'iceberg' table procedure 'REMOVE_ORPHAN_FILES' property 'retention_threshold' to ['33mb']: Unknown time unit: mb");
        assertQueryFails(
                "ALTER TABLE nation EXECUTE REMOVE_ORPHAN_FILES (retention_threshold => '33s')",
                "\\QRetention specified (33.00s) is shorter than the minimum retention configured in the system (7.00d). Minimum retention can be changed with iceberg.remove-orphan-files.min-retention configuration property or iceberg.remove_orphan_files_min_retention session property");
    }

    @Test
    public void testRemoveOrphanFilesOnSnapshot()
    {
        String tableName = "test_remove_orphan_files_on_snapshot_" + randomNameSuffix();

        assertUpdate("CREATE TABLE " + tableName + " (a) AS VALUES 11", 1);
        long snapshotId = getCurrentSnapshotId(tableName);
        assertUpdate("INSERT INTO " + tableName + " VALUES 22", 1);
        assertThat(query("ALTER TABLE \"%s@%d\" EXECUTE REMOVE_ORPHAN_FILES".formatted(tableName, snapshotId)))
                .failure().hasMessage(format("line 1:7: Table 'iceberg.tpch.\"%s@%s\"' does not exist", tableName, snapshotId));
        assertThat(query("SELECT * FROM " + tableName))
                .matches("VALUES 11, 22");

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testRemoveOrphanFilesSystemTable()
    {
        assertThat(query("ALTER TABLE \"nation$files\" EXECUTE REMOVE_ORPHAN_FILES"))
                .failure().hasMessage("This connector does not support table procedures");
        assertThat(query("ALTER TABLE \"nation$snapshots\" EXECUTE REMOVE_ORPHAN_FILES"))
                .failure().hasMessage("This connector does not support table procedures");
    }

    @Test
    public void testIfDeletesReturnsNumberOfRemovedRows()
    {
        String tableName = "test_delete_returns_number_of_rows_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " (key varchar, value integer) WITH (partitioning = ARRAY['key'])");
        assertUpdate("INSERT INTO " + tableName + " VALUES ('one', 1)", 1);
        assertUpdate("INSERT INTO " + tableName + " VALUES ('one', 2)", 1);
        assertUpdate("INSERT INTO " + tableName + " VALUES ('one', 3)", 1);
        assertUpdate("INSERT INTO " + tableName + " VALUES ('two', 1)", 1);
        assertUpdate("INSERT INTO " + tableName + " VALUES ('two', 2)", 1);
        assertUpdate("DELETE FROM " + tableName + " WHERE key = 'one'", 3);
        assertUpdate("DELETE FROM " + tableName + " WHERE key = 'one'"); // TODO change this when iceberg will guarantee to always return this (https://github.com/apache/iceberg/issues/4647)
        assertUpdate("DELETE FROM " + tableName + " WHERE key = 'three'");
        assertUpdate("DELETE FROM " + tableName + " WHERE key = 'two'", 2);
    }

    @Test
    public void testUpdatingFileFormat()
    {
        String tableName = "test_updating_file_format_" + randomNameSuffix();

        assertUpdate("CREATE TABLE " + tableName + " WITH (format = 'orc') AS SELECT * FROM nation WHERE nationkey < 10", "SELECT count(*) FROM nation WHERE nationkey < 10");
        assertQuery("SELECT value FROM \"" + tableName + "$properties\" WHERE key = 'write.format.default'", "VALUES 'ORC'");

        assertUpdate("ALTER TABLE " + tableName + " SET PROPERTIES format = 'parquet'");
        assertQuery("SELECT value FROM \"" + tableName + "$properties\" WHERE key = 'write.format.default'", "VALUES 'PARQUET'");
        assertUpdate("INSERT INTO " + tableName + " SELECT * FROM nation WHERE nationkey >= 10", "SELECT count(*) FROM nation WHERE nationkey >= 10");

        assertQuery("SELECT * FROM " + tableName, "SELECT * FROM nation");
        assertQuery("SELECT count(*) FROM \"" + tableName + "$files\" WHERE file_path LIKE '%.orc'", "VALUES 1");
        assertQuery("SELECT count(*) FROM \"" + tableName + "$files\" WHERE file_path LIKE '%.parquet'", "VALUES 1");

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testCreateTableAsWithCompressionCodecs()
    {
        String compressionProperty = getCompressionPropertyName(format);

        for (HiveCompressionCodec compressionCodec : getCompressionCodecs(Optional.empty())) {
            String tableName = format("test_ctas_%s_codec_%s_%s", compressionCodec.name(), format, randomNameSuffix());
            if (isCompressionCodecSupportedForFormat(format, compressionCodec)) {
                assertUpdate(
                        format("CREATE TABLE %s WITH (format = '%s', compression_codec = '%s') AS SELECT * FROM nation", tableName, format, compressionCodec.name()),
                        "SELECT count(*) FROM nation");

                assertThat(getTableProperties(tableName))
                        .containsEntry(DEFAULT_FILE_FORMAT, format.toString())
                        .containsEntry(compressionProperty, toCompressionCodecTableProperty(format, compressionCodec));

                assertThat(query("SELECT * FROM " + tableName)).matches("SELECT * FROM nation");
                assertThat(query(format("SELECT count(*) FROM \"%s$files\" WHERE file_path LIKE '%%.%s'", tableName, format.name().toLowerCase(ENGLISH))))
                        .matches("SELECT BIGINT '1'");

                assertUpdate(
                        "INSERT INTO " + tableName + " SELECT * FROM nation WHERE nationkey >= 10",
                        "SELECT count(*) FROM nation WHERE nationkey >= 10");

                assertUpdate("DROP TABLE " + tableName);
            }
            else {
                assertQueryFails(
                        format("CREATE TABLE %s WITH (format = '%s', compression_codec = '%s') AS SELECT * FROM nation", tableName, format, compressionCodec.name()),
                        "Compression codec LZ4 not supported for .*");
            }
        }
    }

    @Test
    public void testCreateTableAsWithCompressionCodecUnsupported()
    {
        String tableName = format("test_ctas_unsupported_%s_%s", format, randomNameSuffix());

        assertQueryFails("CREATE TABLE " + tableName + " WITH (format = '" + format + "', compression_codec = 'unsupported') AS SELECT * FROM nation",
                ".* \\QUnable to set catalog 'iceberg' table property 'compression_codec' to ['unsupported']: Invalid value [unsupported]. Valid values: [NONE, SNAPPY, LZ4, ZSTD, GZIP]");
    }

    @Test
    public void testUpdatingOnlyCompressionCodec()
    {
        String tableName = "test_updating_compression_codec_" + randomNameSuffix();
        HiveCompressionCodec initialCompressionCodec = HiveCompressionCodec.ZSTD;

        List<HiveCompressionCodec> compressionCodecs = getCompressionCodecs(Optional.of(initialCompressionCodec));

        for (HiveCompressionCodec compressionCodec : compressionCodecs) {
            String compressionProperty = getCompressionPropertyName(format);
            String newCompressionCodec = compressionCodec.name();

            assertThat(query(format("CREATE TABLE %s WITH (format = '%s', compression_codec = '%s') AS SELECT * FROM nation WHERE nationkey < 10", tableName, format, initialCompressionCodec)))
                    .matches("SELECT count(*) FROM nation WHERE nationkey < 10");
            assertThat(getTableProperties(tableName))
                    .containsEntry(DEFAULT_FILE_FORMAT, format.toString())
                    .containsEntry(compressionProperty, toCompressionCodecTableProperty(format, initialCompressionCodec));

            if (isCompressionCodecSupportedForFormat(format, compressionCodec)) {
                assertUpdate(format("ALTER TABLE %s SET PROPERTIES compression_codec = '%s'", tableName, newCompressionCodec));
                assertThat(getTableProperties(tableName))
                        .containsEntry(DEFAULT_FILE_FORMAT, format.toString())
                        .containsEntry(compressionProperty, toCompressionCodecTableProperty(format, compressionCodec));
                assertUpdate(
                        "INSERT INTO " + tableName + " SELECT * FROM nation WHERE nationkey >= 10",
                        "SELECT count(*) FROM nation WHERE nationkey >= 10");

                assertThat(query("SELECT * FROM " + tableName)).matches("SELECT * FROM nation");
                assertThat(query(format("SELECT count(*) FROM \"%s$files\" WHERE file_path LIKE '%%.%s'", tableName, format.name().toLowerCase(ENGLISH))))
                        .matches("SELECT BIGINT '2'");
            }
            else {
                assertQueryFails(
                        format("ALTER TABLE %s SET PROPERTIES compression_codec = '%s'", tableName, newCompressionCodec),
                        "Compression codec %s not supported for .*".formatted(newCompressionCodec));
            }
            assertUpdate("DROP TABLE " + tableName);
        }
    }

    @Test
    public void testUpdatingOnlyFileFormat()
    {
        String tableName = "test_updating_compression_codec_" + randomNameSuffix();

        List<IcebergFileFormat> newFileFormats = getFileFormats(format);

        for (IcebergFileFormat fileFormat : newFileFormats) {
            for (HiveCompressionCodec compressionCodec : getCompressionCodecs(Optional.empty())) {
                String compressionProperty = getCompressionPropertyName(format);

                ImmutableMap.Builder<IcebergFileFormat, Integer> fileCounter = ImmutableMap.builder();

                if (isCompressionCodecSupportedForFormat(format, compressionCodec)) {
                    assertUpdate(
                            format("CREATE TABLE %s WITH (format = '%s', compression_codec = '%s') AS SELECT * FROM nation WHERE nationkey < 10", tableName, format, compressionCodec),
                            "SELECT count(*) FROM nation WHERE nationkey < 10");

                    assertThat(getTableProperties(tableName))
                            .containsEntry(DEFAULT_FILE_FORMAT, format.toString())
                            .containsEntry(compressionProperty, toCompressionCodecTableProperty(format, compressionCodec));

                    fileCounter.put(format, 1);

                    String newCompressionProperty = getCompressionPropertyName(fileFormat);

                    if (isCompressionCodecSupportedForFormat(fileFormat, compressionCodec)) {
                        assertUpdate("ALTER TABLE " + tableName + " SET PROPERTIES format = '" + fileFormat + "'");
                        assertThat(getTableProperties(tableName))
                                .containsEntry(DEFAULT_FILE_FORMAT, fileFormat.toString())
                                .containsEntry(newCompressionProperty, toCompressionCodecTableProperty(fileFormat, compressionCodec));
                        assertUpdate(
                                "INSERT INTO " + tableName + " SELECT * FROM nation WHERE nationkey >= 10",
                                "SELECT count(*) FROM nation WHERE nationkey >= 10");
                        fileCounter.put(fileFormat, 1);

                        assertThat(query("SELECT * FROM " + tableName)).matches("SELECT * FROM nation");

                        // Verify number of files per suffix
                        for (Entry<IcebergFileFormat, Integer> entry : fileCounter.buildOrThrow().entrySet()) {
                            assertThat(query(format("SELECT count(*) FROM \"%s$files\" WHERE file_path LIKE '%%.%s'", tableName, entry.getKey().name().toLowerCase(ENGLISH))))
                                    .matches("SELECT BIGINT '1'");
                        }
                    }
                    else {
                        assertQueryFails("ALTER TABLE " + tableName + " SET PROPERTIES format = '" + fileFormat + "'",
                                "Compression codec %s not supported for .*".formatted(compressionCodec.name()));
                    }

                    assertUpdate("DROP TABLE " + tableName);
                }
                else {
                    assertQueryFails(format("CREATE TABLE %s WITH (format = '%s', compression_codec = '%s') AS SELECT * FROM nation", tableName, format, compressionCodec.name()),
                            "Compression codec %s not supported for .*".formatted(compressionCodec.name()));
                }
            }
        }
    }

    @Test
    public void testUpdatingCompressionCodecBothFileFormatAndCompression()
    {
        String tableName = "test_updating_file_format_compression_codec_" + randomNameSuffix();
        HiveCompressionCodec initialCompressionCodec = HiveCompressionCodec.ZSTD;

        List<IcebergFileFormat> newFileFormats = getFileFormats(format);

        for (IcebergFileFormat fileFormat : newFileFormats) {
            List<HiveCompressionCodec> compressionCodecs = getCompressionCodecs(Optional.of(initialCompressionCodec));
            for (HiveCompressionCodec compressionCodec : compressionCodecs) {
                String compressionProperty = getCompressionPropertyName(format);
                String newCompressionCodec = compressionCodec.name();

                ImmutableMap.Builder<IcebergFileFormat, Integer> fileCounter = ImmutableMap.builder();

                // Create initial table
                assertUpdate(
                        format("CREATE TABLE %s WITH (format = '%s', compression_codec = '%s') AS SELECT * FROM nation WHERE nationkey < 10", tableName, format, initialCompressionCodec),
                        "SELECT count(*) FROM nation WHERE nationkey < 10");
                assertThat(getTableProperties(tableName))
                        .containsEntry(DEFAULT_FILE_FORMAT, format.toString())
                        .containsEntry(compressionProperty, toCompressionCodecTableProperty(format, initialCompressionCodec));

                fileCounter.put(format, 1);

                compressionProperty = getCompressionPropertyName(fileFormat);

                // Modify both storage and compression properties
                if (isCompressionCodecSupportedForFormat(fileFormat, compressionCodec)) {
                    assertUpdate(format("ALTER TABLE %s SET PROPERTIES format = '%s', compression_codec = '%s'", tableName, fileFormat, newCompressionCodec));
                    assertThat(getTableProperties(tableName))
                            .containsEntry(DEFAULT_FILE_FORMAT, fileFormat.toString())
                            .containsEntry(compressionProperty, toCompressionCodecTableProperty(fileFormat, compressionCodec));
                    assertUpdate(
                            "INSERT INTO " + tableName + " SELECT * FROM nation WHERE nationkey >= 10",
                            "SELECT count(*) FROM nation WHERE nationkey >= 10");
                    fileCounter.put(fileFormat, 1);

                    assertThat(query("SELECT * FROM " + tableName)).matches("SELECT * FROM nation");

                    // Verify number of files per suffix
                    for (Entry<IcebergFileFormat, Integer> entry : fileCounter.buildOrThrow().entrySet()) {
                        assertThat(query(format("SELECT count(*) FROM \"%s$files\" WHERE file_path LIKE '%%.%s'", tableName, entry.getKey().name().toLowerCase(ENGLISH))))
                                .matches("SELECT BIGINT '1'");
                    }
                }
                else {
                    assertQueryFails(format("ALTER TABLE %s SET PROPERTIES format = '%s', compression_codec = '%s'", tableName, fileFormat, newCompressionCodec),
                            "Compression codec LZ4 not supported for .*");
                }

                assertUpdate("DROP TABLE " + tableName);
            }
        }
    }

    @Test
    public void testUpdatingFileFormatCompressionMixed()
    {
        try (TestTable table = newTrinoTable("test_updating_file_format_compression_mixed", "WITH (format = 'AVRO') AS SELECT * FROM nation")) {
            assertThat(getTableProperties(table.getName())).doesNotContainKey(PARQUET_COMPRESSION);

            assertUpdate("ALTER TABLE " + table.getName() + " SET PROPERTIES compression_codec = 'ZSTD'");

            assertThat(getTableProperties(table.getName()))
                    .containsEntry(DEFAULT_FILE_FORMAT, AVRO.name())
                    .containsEntry(AVRO_COMPRESSION, toCompressionCodecTableProperty(AVRO, HiveCompressionCodec.ZSTD));
        }
    }

    @Test
    public void testUpdatingMaxCommitRetry()
    {
        try (TestTable table = newTrinoTable("test_max_commit_retry", "(x int) WITH (max_commit_retry = 1)")) {
            assertThat(computeScalar("SELECT value FROM \"" + table.getName() + "$properties\" WHERE key = 'commit.retry.num-retries'"))
                    .isEqualTo("1");

            assertUpdate("ALTER TABLE " + table.getName() + " SET PROPERTIES max_commit_retry = 100");
            assertThat(computeScalar("SELECT value FROM \"" + table.getName() + "$properties\" WHERE key = 'commit.retry.num-retries'"))
                    .isEqualTo("100");

            assertUpdate("ALTER TABLE " + table.getName() + " SET PROPERTIES max_commit_retry = 0");
            assertThat(computeScalar("SELECT value FROM \"" + table.getName() + "$properties\" WHERE key = 'commit.retry.num-retries'"))
                    .isEqualTo("0");

            assertQueryFails("ALTER TABLE " + table.getName() + " SET PROPERTIES max_commit_retry = -1", ".* max_commit_retry must be greater than or equal to 0");
            assertThat(computeScalar("SELECT value FROM \"" + table.getName() + "$properties\" WHERE key = 'commit.retry.num-retries'"))
                    .isEqualTo("0");

            assertQueryFails("ALTER TABLE " + table.getName() + " SET PROPERTIES max_commit_retry = NULL", ".* \\QInvalid null value for catalog 'iceberg' table property 'max_commit_retry' from [null]");
            assertThat(computeScalar("SELECT value FROM \"" + table.getName() + "$properties\" WHERE key = 'commit.retry.num-retries'"))
                    .isEqualTo("0");
        }
    }

    @Test
    public void testUpdatingDeleteAfterCommitEnabled()
    {
        try (TestTable table = newTrinoTable("test_delete_after_commit_enabled", "(x int)")) {
            assertThat(getTableProperties(table.getName()))
                    .doesNotContainKey("write.metadata.delete-after-commit.enabled");

            assertUpdate("ALTER TABLE " + table.getName() + " SET PROPERTIES delete_after_commit_enabled = true");
            assertThat(getTableProperties(table.getName()))
                    .containsEntry("write.metadata.delete-after-commit.enabled", "true");

            assertUpdate("ALTER TABLE " + table.getName() + " SET PROPERTIES delete_after_commit_enabled = false");
            assertThat(getTableProperties(table.getName()))
                    .containsEntry("write.metadata.delete-after-commit.enabled", "false");
        }
    }

    @Test
    public void testUpdatingMaxPreviousVersions()
    {
        try (TestTable table = newTrinoTable("test_max_previous_versions", "(x int)")) {
            assertThat(getTableProperties(table.getName()))
                    .doesNotContainKey("write.metadata.previous-versions-max");

            assertUpdate("ALTER TABLE " + table.getName() + " SET PROPERTIES max_previous_versions = 5");
            assertThat(getTableProperties(table.getName()))
                    .containsEntry("write.metadata.previous-versions-max", "5");

            assertUpdate("ALTER TABLE " + table.getName() + " SET PROPERTIES max_previous_versions = 1");
            assertThat(getTableProperties(table.getName()))
                    .containsEntry("write.metadata.previous-versions-max", "1");

            assertQueryFails(
                    "ALTER TABLE " + table.getName() + " SET PROPERTIES max_previous_versions = 0",
                    ".* max_previous_versions must be greater than or equal to 1");
        }
    }

    @Test
    public void testUpdatingInvalidTableProperty()
    {
        String tableName = "test_updating_invalid_table_property_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " (a INT, b INT)");
        assertThat(query("ALTER TABLE " + tableName + " SET PROPERTIES not_a_valid_table_property = 'a value'"))
                .failure().hasMessage("line 1:76: Catalog 'iceberg' table property 'not_a_valid_table_property' does not exist");
        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testEmptyCreateTableAsSelect()
    {
        String tableName = "test_empty_ctas_" + randomNameSuffix();

        assertUpdate("CREATE TABLE " + tableName + " AS SELECT * FROM nation WHERE false", 0);
        List<Long> initialTableSnapshots = getSnapshotIds(tableName);
        assertThat(initialTableSnapshots.size())
                .withFailMessage("CTAS operations must create Iceberg snapshot independently whether the selection is empty or not")
                .isEqualTo(1);
        assertQueryReturnsEmptyResult("SELECT * FROM " + tableName);

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testEmptyInsert()
    {
        String tableName = "test_empty_insert_" + randomNameSuffix();

        assertUpdate("CREATE TABLE " + tableName + " AS SELECT * FROM nation", "SELECT count(*) FROM nation");
        List<Long> initialTableSnapshots = getSnapshotIds(tableName);

        assertUpdate("INSERT INTO " + tableName + " SELECT * FROM nation WHERE false", 0);
        List<Long> updatedTableSnapshots = getSnapshotIds(tableName);

        assertThat(initialTableSnapshots)
                .withFailMessage("INSERT operations that are not changing the state of the table must not cause the creation of a new Iceberg snapshot")
                .hasSize(1)
                .isEqualTo(updatedTableSnapshots);

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testEmptyUpdate()
    {
        String tableName = "test_empty_update_" + randomNameSuffix();

        assertUpdate("CREATE TABLE " + tableName + " AS SELECT * FROM nation", "SELECT count(*) FROM nation");
        List<Long> initialTableSnapshots = getSnapshotIds(tableName);

        assertUpdate("UPDATE " + tableName + " SET comment = 'new comment' WHERE nationkey IS NULL", 0);
        List<Long> updatedTableSnapshots = getSnapshotIds(tableName);

        assertThat(initialTableSnapshots)
                .withFailMessage("UPDATE operations that are not changing the state of the table must not cause the creation of a new Iceberg snapshot")
                .hasSize(1)
                .isEqualTo(updatedTableSnapshots);

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testEmptyDelete()
    {
        String tableName = "test_empty_delete_" + randomNameSuffix();

        assertUpdate("CREATE TABLE " + tableName + " WITH (format = '" + format.name() + "') AS SELECT * FROM nation", "SELECT count(*) FROM nation");
        List<Long> initialTableSnapshots = getSnapshotIds(tableName);

        assertUpdate("DELETE FROM " + tableName + " WHERE nationkey IS NULL", 0);
        List<Long> updatedTableSnapshots = getSnapshotIds(tableName);

        assertThat(initialTableSnapshots)
                .withFailMessage("DELETE operations that are not changing the state of the table must not cause the creation of a new Iceberg snapshot")
                .hasSize(1)
                .isEqualTo(updatedTableSnapshots);

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testEmptyFilesTruncate()
    {
        try (TestTable table = newTrinoTable("test_empty_files_truncate_", "AS SELECT 1 AS id")) {
            assertUpdate("TRUNCATE TABLE " + table.getName());
            assertQueryReturnsEmptyResult("SELECT * FROM \"" + table.getName() + "$files\"");
        }
    }

    @Test
    public void testModifyingOldSnapshotIsNotPossible()
    {
        String tableName = "test_modifying_old_snapshot_" + randomNameSuffix();
        assertUpdate(format("CREATE TABLE %s (col int)", tableName));
        assertUpdate(format("INSERT INTO %s VALUES 1,2,3", tableName), 3);
        long oldSnapshotId = getCurrentSnapshotId(tableName);
        assertUpdate(format("INSERT INTO %s VALUES 4,5,6", tableName), 3);
        assertQuery(format("SELECT * FROM %s FOR VERSION AS OF %d", tableName, oldSnapshotId), "VALUES 1,2,3");
        assertThat(query(format("INSERT INTO \"%s@%d\" VALUES 7,8,9", tableName, oldSnapshotId)))
                .failure().hasMessage(format("line 1:1: Table 'iceberg.tpch.\"%s@%s\"' does not exist", tableName, oldSnapshotId));
        assertThat(query(format("DELETE FROM \"%s@%d\" WHERE col = 5", tableName, oldSnapshotId)))
                .failure().hasMessage(format("line 1:1: Table 'iceberg.tpch.\"%s@%s\"' does not exist", tableName, oldSnapshotId));
        assertThat(query(format("UPDATE \"%s@%d\" SET col = 50 WHERE col = 5", tableName, oldSnapshotId)))
                .failure().hasMessage(format("line 1:1: Table 'iceberg.tpch.\"%s@%s\"' does not exist", tableName, oldSnapshotId));
        assertThat(query(format("INSERT INTO \"%s@%d\" VALUES 7,8,9", tableName, getCurrentSnapshotId(tableName))))
                .failure().hasMessage(format("line 1:1: Table 'iceberg.tpch.\"%s@%s\"' does not exist", tableName, getCurrentSnapshotId(tableName)));
        assertThat(query(format("DELETE FROM \"%s@%d\" WHERE col = 9", tableName, getCurrentSnapshotId(tableName))))
                .failure().hasMessage(format("line 1:1: Table 'iceberg.tpch.\"%s@%s\"' does not exist", tableName, getCurrentSnapshotId(tableName)));
        assertThatThrownBy(() -> assertUpdate(format("UPDATE \"%s@%d\" set col = 50 WHERE col = 5", tableName, getCurrentSnapshotId(tableName))))
                .hasMessage(format("line 1:1: Table 'iceberg.tpch.\"%s@%s\"' does not exist", tableName, getCurrentSnapshotId(tableName)));
        assertThat(query(format("ALTER TABLE \"%s@%d\" EXECUTE OPTIMIZE", tableName, oldSnapshotId)))
                .failure().hasMessage(format("line 1:7: Table 'iceberg.tpch.\"%s@%s\"' does not exist", tableName, oldSnapshotId));
        assertQuery(format("SELECT * FROM %s", tableName), "VALUES 1,2,3,4,5,6");

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testCreateTableAsSelectFromVersionedTable()
            throws Exception
    {
        String sourceTableName = "test_ctas_versioned_source_" + randomNameSuffix();
        String snapshotVersionedSinkTableName = "test_ctas_snapshot_versioned_sink_" + randomNameSuffix();
        String timestampVersionedSinkTableName = "test_ctas_timestamp_versioned_sink_" + randomNameSuffix();

        assertUpdate("CREATE TABLE " + sourceTableName + "(an_integer integer)");
        // Enforce having exactly one snapshot of the table at the timestamp corresponding to `afterInsert123EpochMillis`
        Thread.sleep(1);
        assertUpdate("INSERT INTO " + sourceTableName + " VALUES 1, 2, 3", 3);
        long afterInsert123SnapshotId = getCurrentSnapshotId(sourceTableName);
        long afterInsert123EpochMillis = getCommittedAtInEpochMilliseconds(sourceTableName, afterInsert123SnapshotId);
        Thread.sleep(1);
        assertUpdate("INSERT INTO " + sourceTableName + " VALUES 4, 5, 6", 3);
        long afterInsert456SnapshotId = getCurrentSnapshotId(sourceTableName);
        assertUpdate("INSERT INTO " + sourceTableName + " VALUES 7, 8, 9", 3);

        assertUpdate("CREATE TABLE " + snapshotVersionedSinkTableName + " AS SELECT * FROM " + sourceTableName + " FOR VERSION AS OF " + afterInsert456SnapshotId, 6);
        assertUpdate("CREATE TABLE " + timestampVersionedSinkTableName + " AS SELECT * FROM " + sourceTableName + " FOR TIMESTAMP AS OF " + timestampLiteral(afterInsert123EpochMillis, 9), 3);

        assertQuery("SELECT * FROM " + sourceTableName, "VALUES 1, 2, 3, 4, 5, 6, 7, 8, 9");
        assertQuery("SELECT * FROM " + snapshotVersionedSinkTableName, "VALUES 1, 2, 3, 4, 5, 6");
        assertQuery("SELECT * FROM " + timestampVersionedSinkTableName, "VALUES 1, 2, 3");

        assertUpdate("DROP TABLE " + sourceTableName);
        assertUpdate("DROP TABLE " + snapshotVersionedSinkTableName);
        assertUpdate("DROP TABLE " + timestampVersionedSinkTableName);
    }

    @Test
    public void testSubqueryContainVersionedTable()
    {
        String tableName = "test_subquery_versioned" + randomNameSuffix();

        assertUpdate("CREATE TABLE " + tableName + " AS SELECT 1 id", 1);
        long snapshotId = getCurrentSnapshotId(tableName);
        String timestamp = timestampLiteral(getCommittedAtInEpochMilliseconds(tableName, snapshotId), 9);
        assertUpdate("INSERT INTO " + tableName + " VALUES 2", 1);

        assertQuery("SELECT * FROM " + tableName + " WHERE id = (SELECT id FROM " + tableName + " FOR VERSION AS OF " + snapshotId + ")", "VALUES 1");
        assertQuery("SELECT * FROM " + tableName + " WHERE id = (SELECT id FROM " + tableName + " FOR TIMESTAMP AS OF " + timestamp + ")", "VALUES 1");

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testReadingFromSpecificSnapshot()
    {
        String tableName = "test_reading_snapshot" + randomNameSuffix();
        assertUpdate(format("CREATE TABLE %s (a bigint, b bigint)", tableName));
        assertUpdate(format("INSERT INTO %s VALUES(1, 1)", tableName), 1);
        List<Long> ids = getSnapshotsIdsByCreationOrder(tableName);

        assertQuery(format("SELECT count(*) FROM %s FOR VERSION AS OF %d", tableName, ids.get(0)), "VALUES(0)");
        assertQuery(format("SELECT * FROM %s FOR VERSION AS OF %d", tableName, ids.get(1)), "VALUES(1,1)");
        assertUpdate(format("DROP TABLE %s", tableName));
    }

    @Test
    public void testSelectWithMoreThanOneSnapshotOfTheSameTable()
    {
        String tableName = "test_reading_snapshot" + randomNameSuffix();
        assertUpdate(format("CREATE TABLE %s (a bigint, b bigint)", tableName));
        assertUpdate(format("INSERT INTO %s VALUES(1, 1)", tableName), 1);
        assertUpdate(format("INSERT INTO %s VALUES(2, 2)", tableName), 1);
        assertUpdate(format("INSERT INTO %s VALUES(3, 3)", tableName), 1);
        List<Long> ids = getSnapshotsIdsByCreationOrder(tableName);

        assertQuery(format("SELECT * FROM %s", tableName), "SELECT * FROM (VALUES(1,1), (2,2), (3,3))");
        assertQuery(
                format("SELECT * FROM %1$s EXCEPT (SELECT * FROM %1$s FOR VERSION AS OF %2$d EXCEPT SELECT * FROM %1$s FOR VERSION AS OF %3$d)", tableName, ids.get(2), ids.get(1)),
                "SELECT * FROM (VALUES(1,1), (3,3))");
        assertUpdate(format("DROP TABLE %s", tableName));
    }

    @Test
    public void testInsertingIntoTablesWithColumnsWithQuotesInName()
    {
        String tableName = "test_inserting_into_tables_with_quotes_" + randomNameSuffix();
        assertUpdate(format("CREATE TABLE %s (\"an identifier with \"\"quotes\"\" \" INTEGER, x row (\"another identifier\" INTEGER))", tableName));
        assertUpdate(format("INSERT INTO %s VALUES (1, row(11))", tableName), 1);
        assertThat(query(format("SELECT * FROM %s", tableName)))
                .matches("VALUES (INTEGER '1', CAST(ROW(11) AS ROW(\"another identifier\"INTEGER)))");
        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testInsertIntoBucketedColumnTaskWriterCount()
    {
        int taskWriterCount = 4;
        assertThat(taskWriterCount).isGreaterThan(getQueryRunner().getNodeCount());
        Session session = Session.builder(getSession())
                .setSystemProperty(TASK_MIN_WRITER_COUNT, String.valueOf(taskWriterCount))
                .setSystemProperty(TASK_MAX_WRITER_COUNT, String.valueOf(taskWriterCount))
                .build();

        String tableName = "test_inserting_into_bucketed_column_task_writer_count_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " (x INT) WITH (partitioning = ARRAY['bucket(x, 7)'])");

        assertUpdate(session, "INSERT INTO " + tableName + " SELECT nationkey FROM nation", 25);
        assertQuery("SELECT * FROM " + tableName, "SELECT nationkey FROM nation");

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testReadFromVersionedTableWithSchemaEvolution()
    {
        String tableName = "test_versioned_table_schema_evolution_" + randomNameSuffix();

        assertQuerySucceeds("CREATE TABLE " + tableName + "(col1 varchar)");
        long v1SnapshotId = getCurrentSnapshotId(tableName);
        assertThat(query("SELECT * FROM " + tableName + " FOR VERSION AS OF " + v1SnapshotId))
                .result()
                .hasTypes(ImmutableList.of(VARCHAR))
                .isEmpty();

        assertUpdate("ALTER TABLE " + tableName + " ADD COLUMN  col2 integer");
        assertThat(query("SELECT * FROM " + tableName))
                .result()
                .hasTypes(ImmutableList.of(VARCHAR, INTEGER))
                .isEmpty();

        assertUpdate("INSERT INTO " + tableName + " VALUES ('a', 11)", 1);
        long v2SnapshotId = getCurrentSnapshotId(tableName);
        assertThat(query("SELECT * FROM " + tableName + " FOR VERSION AS OF " + v2SnapshotId))
                .result()
                .hasTypes(ImmutableList.of(VARCHAR, INTEGER))
                .matches("VALUES (VARCHAR 'a', 11)");
        assertThat(query("SELECT * FROM " + tableName))
                .result()
                .hasTypes(ImmutableList.of(VARCHAR, INTEGER))
                .matches("VALUES (VARCHAR 'a', 11)");

        assertUpdate("ALTER TABLE " + tableName + " ADD COLUMN  col3 bigint");
        assertThat(query("SELECT * FROM " + tableName + " FOR VERSION AS OF " + v2SnapshotId))
                .result()
                .hasTypes(ImmutableList.of(VARCHAR, INTEGER))
                .matches("VALUES (VARCHAR 'a', 11)");
        assertThat(query("SELECT * FROM " + tableName))
                .result()
                .hasTypes(ImmutableList.of(VARCHAR, INTEGER, BIGINT))
                .matches("VALUES (VARCHAR 'a', 11, CAST(NULL AS bigint))");

        assertUpdate("INSERT INTO " + tableName + " VALUES ('b', 22, 32)", 1);
        long v3SnapshotId = getCurrentSnapshotId(tableName);
        assertThat(query("SELECT * FROM " + tableName + " FOR VERSION AS OF " + v1SnapshotId))
                .result()
                .hasTypes(ImmutableList.of(VARCHAR))
                .isEmpty();
        assertThat(query("SELECT * FROM " + tableName + " FOR VERSION AS OF " + v2SnapshotId))
                .result()
                .hasTypes(ImmutableList.of(VARCHAR, INTEGER))
                .matches("VALUES (VARCHAR 'a', 11)");
        assertThat(query("SELECT * FROM " + tableName + " FOR VERSION AS OF " + v3SnapshotId))
                .result()
                .hasTypes(ImmutableList.of(VARCHAR, INTEGER, BIGINT))
                .matches("VALUES (VARCHAR 'a', 11, NULL), (VARCHAR 'b', 22, BIGINT '32')");
        assertThat(query("SELECT * FROM " + tableName))
                .result()
                .hasTypes(ImmutableList.of(VARCHAR, INTEGER, BIGINT))
                .matches("VALUES (VARCHAR 'a', 11, NULL), (VARCHAR 'b', 22, BIGINT '32')");
    }

    @Test
    public void testReadFromVersionedTableWithSchemaEvolutionDropColumn()
    {
        String tableName = "test_versioned_table_schema_evolution_drop_column_" + randomNameSuffix();

        assertQuerySucceeds("CREATE TABLE " + tableName + "(col1 varchar, col2 integer, col3 boolean)");
        long v1SnapshotId = getCurrentSnapshotId(tableName);
        assertThat(query("SELECT * FROM " + tableName + " FOR VERSION AS OF " + v1SnapshotId))
                .result()
                .hasTypes(ImmutableList.of(VARCHAR, INTEGER, BOOLEAN))
                .isEmpty();

        assertUpdate("INSERT INTO " + tableName + " VALUES ('a', 1, true)", 1);
        long v2SnapshotId = getCurrentSnapshotId(tableName);
        assertThat(query("SELECT * FROM " + tableName + " FOR VERSION AS OF " + v2SnapshotId))
                .result()
                .hasTypes(ImmutableList.of(VARCHAR, INTEGER, BOOLEAN))
                .matches("VALUES (VARCHAR 'a', 1, true)");

        assertUpdate("ALTER TABLE " + tableName + " DROP COLUMN  col3");
        assertUpdate("INSERT INTO " + tableName + " VALUES ('b', 2)", 1);
        long v3SnapshotId = getCurrentSnapshotId(tableName);
        assertThat(query("SELECT * FROM " + tableName + " FOR VERSION AS OF " + v3SnapshotId))
                .result()
                .hasTypes(ImmutableList.of(VARCHAR, INTEGER))
                .matches("VALUES (VARCHAR 'a', 1), (VARCHAR 'b', 2)");
        assertThat(query("SELECT * FROM " + tableName))
                .result()
                .hasTypes(ImmutableList.of(VARCHAR, INTEGER))
                .matches("VALUES (VARCHAR 'a', 1), (VARCHAR 'b', 2)");
        assertThat(query("SELECT * FROM " + tableName + " FOR VERSION AS OF " + v2SnapshotId))
                .result()
                .hasTypes(ImmutableList.of(VARCHAR, INTEGER, BOOLEAN))
                .matches("VALUES (VARCHAR 'a', 1, true)");

        assertUpdate("ALTER TABLE " + tableName + " DROP COLUMN  col2");
        assertUpdate("INSERT INTO " + tableName + " VALUES ('c')", 1);
        long v4SnapshotId = getCurrentSnapshotId(tableName);
        assertThat(query("SELECT * FROM " + tableName + " FOR VERSION AS OF " + v4SnapshotId))
                .result()
                .hasTypes(ImmutableList.of(VARCHAR))
                .matches("VALUES (VARCHAR 'a'), (VARCHAR 'b'), (VARCHAR 'c')");
        assertThat(query("SELECT * FROM " + tableName))
                .result()
                .hasTypes(ImmutableList.of(VARCHAR))
                .matches("VALUES (VARCHAR 'a'), (VARCHAR 'b'), (VARCHAR 'c')");
        assertThat(query("SELECT * FROM " + tableName + " FOR VERSION AS OF " + v3SnapshotId))
                .result()
                .hasTypes(ImmutableList.of(VARCHAR, INTEGER))
                .matches("VALUES (VARCHAR 'a', 1), (VARCHAR 'b', 2)");
        assertThat(query("SELECT * FROM " + tableName + " FOR VERSION AS OF " + v2SnapshotId))
                .result()
                .hasTypes(ImmutableList.of(VARCHAR, INTEGER, BOOLEAN))
                .matches("VALUES (VARCHAR 'a', 1, true)");

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testReadFromVersionedTableWithPartitionSpecEvolution()
            throws Exception
    {
        String tableName = "test_version_table_with_partition_spec_evolution_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " (day varchar, views bigint) WITH(partitioning = ARRAY['day'])");
        long v1SnapshotId = getCurrentSnapshotId(tableName);
        long v1EpochMillis = getCommittedAtInEpochMilliseconds(tableName, v1SnapshotId);
        Thread.sleep(1);

        assertUpdate("INSERT INTO " + tableName + " (day, views) VALUES ('2022-06-01', 1)", 1);
        long v2SnapshotId = getCurrentSnapshotId(tableName);
        long v2EpochMillis = getCommittedAtInEpochMilliseconds(tableName, v2SnapshotId);
        Thread.sleep(1);

        assertUpdate("ALTER TABLE " + tableName + " ADD COLUMN hour varchar");
        assertUpdate("ALTER TABLE " + tableName + " SET PROPERTIES partitioning = ARRAY['day', 'hour']");
        assertUpdate("INSERT INTO " + tableName + " (day, hour, views) VALUES ('2022-06-02', '10', 2), ('2022-06-02', '10', 3), ('2022-06-02', '11', 10)", 3);
        long v3SnapshotId = getCurrentSnapshotId(tableName);
        long v3EpochMillis = getCommittedAtInEpochMilliseconds(tableName, v3SnapshotId);

        assertThat(query("SELECT sum(views), day  FROM " + tableName + " GROUP BY day"))
                .matches("VALUES ROW(BIGINT '1', VARCHAR '2022-06-01'), ROW(BIGINT '15', VARCHAR '2022-06-02')");
        assertThat(query("SELECT sum(views), day  FROM " + tableName + " FOR VERSION AS OF " + v1SnapshotId + " GROUP BY day"))
                .returnsEmptyResult();
        assertThat(query("SELECT sum(views), day  FROM " + tableName + " FOR TIMESTAMP AS OF " + timestampLiteral(v1EpochMillis, 9) + " GROUP BY day"))
                .returnsEmptyResult();
        assertThat(query("SELECT sum(views), day  FROM " + tableName + " FOR VERSION AS OF " + v2SnapshotId + " GROUP BY day"))
                .matches("VALUES ROW(BIGINT '1', VARCHAR '2022-06-01')");
        assertThat(query("SELECT sum(views), day  FROM " + tableName + " FOR TIMESTAMP AS OF " + timestampLiteral(v2EpochMillis, 9) + " GROUP BY day"))
                .matches("VALUES ROW(BIGINT '1', VARCHAR '2022-06-01')");
        assertThat(query("SELECT sum(views), day  FROM " + tableName + " FOR VERSION AS OF " + v3SnapshotId + " GROUP BY day"))
                .matches("VALUES ROW(BIGINT '1', VARCHAR '2022-06-01'), ROW(BIGINT '15', VARCHAR '2022-06-02')");
        assertThat(query("SELECT sum(views), day  FROM " + tableName + " FOR TIMESTAMP AS OF " + timestampLiteral(v3EpochMillis, 9) + " GROUP BY day"))
                .matches("VALUES ROW(BIGINT '1', VARCHAR '2022-06-01'), ROW(BIGINT '15', VARCHAR '2022-06-02')");

        assertThat(query("SELECT sum(views), day, hour  FROM " + tableName + " FOR VERSION AS OF " + v3SnapshotId + " WHERE day = '2022-06-02' GROUP BY day, hour"))
                .matches("VALUES ROW(BIGINT '5', VARCHAR '2022-06-02', VARCHAR '10'), ROW(BIGINT '10', VARCHAR '2022-06-02', VARCHAR '11')");
        assertThat(query("SELECT sum(views), day, hour  FROM " + tableName + " FOR TIMESTAMP AS OF " + timestampLiteral(v3EpochMillis, 9) + " WHERE day = '2022-06-02' GROUP BY day, hour"))
                .matches("VALUES ROW(BIGINT '5', VARCHAR '2022-06-02', VARCHAR '10'), ROW(BIGINT '10', VARCHAR '2022-06-02', VARCHAR '11')");
    }

    @Test
    public void testReadFromVersionedTableWithExpiredHistory()
            throws Exception
    {
        String tableName = "test_version_table_with_expired_snapshots_" + randomNameSuffix();
        Session sessionWithShortRetentionUnlocked = prepareCleanUpSession();
        assertUpdate("CREATE TABLE " + tableName + " (key varchar, value integer)");
        long v1SnapshotId = getCurrentSnapshotId(tableName);
        long v1EpochMillis = getCommittedAtInEpochMilliseconds(tableName, v1SnapshotId);
        Thread.sleep(1);
        assertUpdate("INSERT INTO " + tableName + " VALUES ('one', 1)", 1);
        long v2SnapshotId = getCurrentSnapshotId(tableName);
        long v2EpochMillis = getCommittedAtInEpochMilliseconds(tableName, v2SnapshotId);
        Thread.sleep(1);
        assertUpdate("INSERT INTO " + tableName + " VALUES ('two', 2)", 1);
        long v3SnapshotId = getCurrentSnapshotId(tableName);
        long v3EpochMillis = getCommittedAtInEpochMilliseconds(tableName, v3SnapshotId);
        assertThat(query("SELECT sum(value), listagg(key, ' ') WITHIN GROUP (ORDER BY key) FROM " + tableName))
                .matches("VALUES (BIGINT '3', VARCHAR 'one two')");
        List<Long> initialSnapshots = getSnapshotIds(tableName);
        assertQuerySucceeds(sessionWithShortRetentionUnlocked, "ALTER TABLE " + tableName + " EXECUTE EXPIRE_SNAPSHOTS (retention_threshold => '0s')");
        List<Long> updatedSnapshots = getSnapshotIds(tableName);
        assertThat(updatedSnapshots.size()).isLessThan(initialSnapshots.size());
        assertThat(updatedSnapshots).hasSize(1);

        assertThat(query("SELECT sum(value), listagg(key, ' ') WITHIN GROUP (ORDER BY key) FROM " + tableName + " FOR VERSION AS OF " + v3SnapshotId))
                .matches("VALUES (BIGINT '3', VARCHAR 'one two')");
        assertThat(query("SELECT sum(value), listagg(key, ' ') WITHIN GROUP (ORDER BY key) FROM " + tableName + " FOR TIMESTAMP AS OF " + timestampLiteral(v3EpochMillis, 9)))
                .matches("VALUES (BIGINT '3', VARCHAR 'one two')");

        assertQueryFails("SELECT * FROM " + tableName + " FOR VERSION AS OF " + v2SnapshotId, "Iceberg snapshot ID does not exists\\: " + v2SnapshotId);
        assertQueryFails("SELECT * FROM " + tableName + " FOR TIMESTAMP AS OF " + timestampLiteral(v2EpochMillis, 9), "No version history table .* at or before .*");
        assertQueryFails("SELECT * FROM " + tableName + " FOR VERSION AS OF " + v1SnapshotId, "Iceberg snapshot ID does not exists\\: " + v1SnapshotId);
        assertQueryFails("SELECT * FROM " + tableName + " FOR TIMESTAMP AS OF " + timestampLiteral(v1EpochMillis, 9), "No version history table .* at or before .*");
    }

    @Test
    public void testPreparedStatementWithParameterizedVersionedTable()
    {
        Session session = Session.builder(getSession())
                .addPreparedStatement("my_query", "SELECT * FROM region FOR VERSION AS OF ?")
                .build();
        long snapshotId = getCurrentSnapshotId("region");

        assertThat(query(session, "EXECUTE my_query USING " + snapshotId))
                .matches("TABLE region");

        assertQueryFails(session, "EXECUTE my_query USING " + (snapshotId - 1), "Iceberg snapshot ID does not exists: .*");
        assertQueryFails(session, "DESCRIBE OUTPUT my_query", ".* DESCRIBE is not supported if a versioned table uses parameters");
    }

    @Test
    public void testDescribeOutputWithVersionedTable()
    {
        try (TestTable table = newTrinoTable("test", "(x int)", List.of("1"))) {
            Session firstSession = Session.builder(getSession())
                    .addPreparedStatement("my_query", "SELECT * FROM %s FOR VERSION AS OF %s".formatted(table.getName(), getCurrentSnapshotId(table.getName())))
                    .build();
            assertThat(query(firstSession, "DESCRIBE OUTPUT my_query"))
                    .matches("VALUES ('x', 'iceberg', 'tpch', '" + table.getName() + "', 'integer', 4, false)");

            // Add a new snapshot with a new column for a different output
            assertUpdate("ALTER TABLE " + table.getName() + " ADD COLUMN y int");
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (2, 2)", 1);

            Session secondSession = Session.builder(getSession())
                    .addPreparedStatement("my_query", "SELECT * FROM %s FOR VERSION AS OF %s".formatted(table.getName(), getCurrentSnapshotId(table.getName())))
                    .build();
            assertThat(query(firstSession, "DESCRIBE OUTPUT my_query"))
                    .matches("VALUES ('x', 'iceberg', 'tpch', '" + table.getName() + "', 'integer', 4, false)");
            assertThat(query(secondSession, "DESCRIBE OUTPUT my_query"))
                    .matches("VALUES" +
                            "('x', 'iceberg', 'tpch', '" + table.getName() + "', 'integer', 4, false)," +
                            "('y', 'iceberg', 'tpch', '" + table.getName() + "', 'integer', 4, false)");
        }
    }

    @Test
    public void testTimeTravelWithFilterOnRenamedColumn()
    {
        testTimeTravelWithFilterOnRenamedColumn(false);
        testTimeTravelWithFilterOnRenamedColumn(true);
    }

    private void testTimeTravelWithFilterOnRenamedColumn(boolean partitioned)
    {
        String partition = partitioned ? "WITH (partitioning = ARRAY['part'])" : "";
        try (TestTable table = newTrinoTable("time_travel_with_filter_on_rename_", "(x int, y int, part int)" + partition)) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (1, 1, 1), (1, 2, 2), (2, 2, 2)", 3);
            assertThat(query("SELECT * FROM " + table.getName()))
                    .matches("VALUES (1, 1, 1), (1, 2, 2), (2, 2, 2)");
            long firstSnapshotId = getCurrentSnapshotId(table.getName());

            assertUpdate("ALTER TABLE " + table.getName() + " RENAME COLUMN x TO renamed_x");

            // generate a new version
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (1, 2, 3)", 1);

            assertThat(query("SELECT * FROM " + table.getName() + " FOR VERSION AS OF " + firstSnapshotId + " WHERE x = 1"))
                    .matches("VALUES (1, 1, 1), (1, 2, 2)");
        }
    }

    @Test
    public void testTimeTravelWithFilterOnDroppedColumn()
    {
        testTimeTravelWithFilterOnDroppedColumn(false);
        testTimeTravelWithFilterOnDroppedColumn(true);
    }

    private void testTimeTravelWithFilterOnDroppedColumn(boolean partitioned)
    {
        String partition = partitioned ? "WITH (partitioning = ARRAY['part'])" : "";
        try (TestTable table = newTrinoTable("time_travel_with_filter_on_drop_", "(x int, y int, part int)" + partition)) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (1, 1, 1), (1, 2, 2), (2, 2, 2)", 3);
            assertThat(query("SELECT * FROM " + table.getName()))
                    .matches("VALUES (1, 1, 1), (1, 2, 2), (2, 2, 2)");
            long firstSnapshotId = getCurrentSnapshotId(table.getName());

            assertUpdate("ALTER TABLE " + table.getName() + " DROP COLUMN x");

            // generate a new version
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (1, 2)", 1);

            assertThat(query("SELECT * FROM " + table.getName() + " FOR VERSION AS OF " + firstSnapshotId + " WHERE x = 1"))
                    .matches("VALUES (1, 1, 1), (1, 2, 2)");
        }
    }

    @Test
    public void testTimeTravelWithFilterOnRenamedPartitionColumn()
    {
        try (TestTable table = newTrinoTable("time_travel_with_filter_on_drop_", "(x int, part1 int, part2 int) WITH (partitioning = ARRAY['part1', 'part2'])")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (1, 1, 1), (1, 1, 2), (2, 2, 2)", 3);
            assertThat(query("SELECT * FROM " + table.getName()))
                    .matches("VALUES (1, 1, 1), (1, 1, 2), (2, 2, 2)");
            long firstSnapshotId = getCurrentSnapshotId(table.getName());

            assertUpdate("ALTER TABLE " + table.getName() + " RENAME COLUMN part1 TO renamed_part");

            // generate a new version
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (1, 1, 3)", 1);

            assertThat(query("SELECT * FROM " + table.getName() + " FOR VERSION AS OF " + firstSnapshotId + " WHERE part1 = 1"))
                    .matches("VALUES (1, 1, 1), (1, 1, 2)");
        }
    }

    @Test
    public void testDeleteRetainsTableHistory()
    {
        String tableName = "test_delete_retains_table_history_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + "(c1 INT, c2 INT)");
        assertUpdate("INSERT INTO " + tableName + " VALUES (1, 1), (2, 2), (3, 3)", 3);
        assertUpdate("INSERT INTO " + tableName + " VALUES (3, 3), (4, 4), (5, 5)", 3);
        List<Long> snapshots = getTableHistory(tableName);

        assertUpdate("DELETE FROM " + tableName + " WHERE c1 < 4", 4);
        List<Long> snapshotsAfterDelete = getTableHistory(tableName);
        assertThat(snapshotsAfterDelete.size()).isGreaterThan(snapshots.size());
        assertThat(snapshotsAfterDelete).containsAll(snapshots);
    }

    @Test
    public void testDeleteRetainsMetadataFile()
    {
        String tableName = "test_delete_retains_metadata_file_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + "(c1 INT, c2 INT)");
        assertUpdate("INSERT INTO " + tableName + " VALUES (1, 1), (2, 2), (3, 3)", 3);
        assertUpdate("INSERT INTO " + tableName + " VALUES (3, 3), (4, 4), (5, 5)", 3);
        List<Long> metadataLogEntries = getLatestSequenceNumbersInMetadataLogEntries(tableName);

        assertUpdate("DELETE FROM " + tableName + " WHERE c1 < 4", 4);
        List<Long> metadataLogEntriesAfterDelete = getLatestSequenceNumbersInMetadataLogEntries(tableName);
        assertThat(metadataLogEntriesAfterDelete)
                .hasSizeGreaterThan(metadataLogEntries.size())
                .containsAll(metadataLogEntries);
        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testCreateOrReplaceTableSnapshots()
    {
        try (TestTable table = newTrinoTable("test_create_or_replace_", " AS SELECT BIGINT '42' a, DOUBLE '-38.5' b")) {
            long v1SnapshotId = getCurrentSnapshotId(table.getName());

            assertUpdate("CREATE OR REPLACE TABLE " + table.getName() + " AS SELECT BIGINT '-42' a, DOUBLE '38.5' b", 1);
            assertThat(query("SELECT CAST(a AS bigint), b FROM " + table.getName()))
                    .matches("VALUES (BIGINT '-42', 385e-1)");

            assertThat(query("SELECT a, b  FROM " + table.getName() + " FOR VERSION AS OF " + v1SnapshotId))
                    .matches("VALUES (BIGINT '42', -385e-1)");
        }
    }

    @Test
    public void testCreateOrReplaceTableChangeColumnNamesAndTypes()
    {
        try (TestTable table = newTrinoTable("test_create_or_replace_", " AS SELECT BIGINT '42' a, DOUBLE '-38.5' b")) {
            long v1SnapshotId = getCurrentSnapshotId(table.getName());

            assertUpdate("CREATE OR REPLACE TABLE " + table.getName() + " AS SELECT CAST(ARRAY[ROW('test')] AS ARRAY(ROW(field VARCHAR))) a, VARCHAR 'test2' b", 1);
            assertThat(query("SELECT * FROM " + table.getName()))
                    .matches("VALUES (CAST(ARRAY[ROW('test')] AS ARRAY(ROW(field VARCHAR))), VARCHAR 'test2')");

            assertThat(query("SELECT * FROM " + table.getName() + " FOR VERSION AS OF " + v1SnapshotId))
                    .matches("VALUES (BIGINT '42', -385e-1)");
        }
    }

    @Test
    public void testCreateOrReplaceTableChangePartitionBucketCount()
    {
        try (TestTable table = newTrinoTable("test_create_or_replace_", "(a int, b varchar) WITH (partitioning = ARRAY['bucket(a, 10)'])")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (1, 'v1')", 1);
            long v1SnapshotId = getCurrentSnapshotId(table.getName());

            assertUpdate("CREATE OR REPLACE TABLE " + table.getName() + " WITH (partitioning = ARRAY['bucket(a, 11)']) AS SELECT 2 a, 'v2' b", 1);
            assertThat(query("SELECT a, b FROM " + table.getName()))
                    .matches("VALUES (2, CAST('v2' AS VARCHAR))");

            // Reading $files must not throw "Invalid schema: multiple fields for name partition.*_bucket"
            assertThat(query("SELECT count(*) FROM \"" + table.getName() + "$files\""))
                    .matches("VALUES BIGINT '1'");

            assertThat(query("SELECT a, b FROM " + table.getName() + " FOR VERSION AS OF " + v1SnapshotId))
                    .matches("VALUES (1, CAST('v1' AS VARCHAR))");

            assertThat((String) computeScalar("SHOW CREATE TABLE " + table.getName()))
                    .contains("partitioning = ARRAY['bucket(a, 11)']");
        }
    }

    @Test
    public void testCreateOrReplaceTableChangePartitionedTableIntoUnpartitioned()
    {
        try (TestTable table = newTrinoTable("test_create_or_replace_", " WITH (partitioning=ARRAY['a']) AS SELECT BIGINT '42' a, 'some data' b UNION ALL SELECT BIGINT '43' a, 'another data' b")) {
            long v1SnapshotId = getCurrentSnapshotId(table.getName());

            assertUpdate("CREATE OR REPLACE TABLE " + table.getName() + " WITH (sorted_by=ARRAY['a']) AS SELECT BIGINT '22' a, 'new data' b", 1);
            assertThat(query("SELECT * FROM " + table.getName()))
                    .matches("VALUES (BIGINT '22', CAST('new data' AS VARCHAR))");

            assertThat(query("SELECT partition FROM \"" + table.getName() + "$partitions\""))
                    .matches("VALUES (ROW(CAST (ROW(NULL) AS ROW(a BIGINT))))");

            assertThat(query("SELECT * FROM " + table.getName() + " FOR VERSION AS OF " + v1SnapshotId))
                    .matches("VALUES (BIGINT '42', CAST('some data' AS VARCHAR)), (BIGINT '43', CAST('another data' AS VARCHAR))");

            assertThat((String) computeScalar("SHOW CREATE TABLE " + table.getName()))
                    .contains("sorted_by = ARRAY['a ASC NULLS FIRST']");
            assertThat((String) computeScalar("SHOW CREATE TABLE " + table.getName()))
                    .doesNotContain("partitioning = ARRAY['a']");
        }
    }

    @Test
    public void testCreateOrReplaceTableChangeUnpartitionedTableIntoPartitioned()
    {
        try (TestTable table = newTrinoTable("test_create_or_replace_", " WITH (sorted_by=ARRAY['a']) AS SELECT BIGINT '22' a, CAST('some data' AS VARCHAR) b")) {
            long v1SnapshotId = getCurrentSnapshotId(table.getName());

            assertUpdate("CREATE OR REPLACE TABLE " + table.getName() + " WITH (partitioning=ARRAY['a']) AS SELECT BIGINT '42' a, 'some data' b UNION ALL SELECT BIGINT '43' a, 'another data' b", 2);
            assertThat(query("SELECT * FROM " + table.getName()))
                    .matches("VALUES (BIGINT '42', CAST('some data' AS VARCHAR)), (BIGINT '43', CAST('another data' AS VARCHAR))");

            assertThat(query("SELECT partition FROM \"" + table.getName() + "$partitions\""))
                    .matches("VALUES (ROW(CAST (ROW(BIGINT '42') AS ROW(a BIGINT)))), (ROW(CAST (ROW(BIGINT '43') AS ROW(a BIGINT))))");

            assertThat(query("SELECT * FROM " + table.getName() + " FOR VERSION AS OF " + v1SnapshotId))
                    .matches("VALUES (BIGINT '22', CAST('some data' AS VARCHAR))");

            assertThat((String) computeScalar("SHOW CREATE TABLE " + table.getName()))
                    .contains("partitioning = ARRAY['a']");
            assertThat((String) computeScalar("SHOW CREATE TABLE " + table.getName()))
                    .doesNotContain("sorted_by = ARRAY['a ASC NULLS FIRST']");
        }
    }

    @Test
    public void testCreateOrReplaceTableWithComments()
    {
        try (TestTable table = newTrinoTable("test_create_or_replace_", " (a BIGINT COMMENT 'This is a column') COMMENT 'This is a table'")) {
            long v1SnapshotId = getCurrentSnapshotId(table.getName());

            assertUpdate("CREATE OR REPLACE TABLE " + table.getName() + " AS SELECT 1 a", 1);
            assertThat(query("SELECT * FROM " + table.getName()))
                    .matches("VALUES 1");

            assertThat(query("SELECT * FROM " + table.getName() + " FOR VERSION AS OF " + v1SnapshotId))
                    .returnsEmptyResult();

            assertThat(getTableComment(table.getName()))
                    .isNull();
            assertThat(getColumnComment(table.getName(), "a"))
                    .isNull();

            assertUpdate("CREATE OR REPLACE TABLE " + table.getName() + " (a BIGINT COMMENT 'This is a column') COMMENT 'This is a table'");

            assertThat(getTableComment(table.getName()))
                    .isEqualTo("This is a table");
            assertThat(getColumnComment(table.getName(), "a"))
                    .isEqualTo("This is a column");
        }
    }

    @Test
    public void testCreateOrReplaceTableWithSameLocation()
    {
        try (TestTable table = newTrinoTable(
                "test_create_or_replace_with_same_location_",
                "(a integer)")) {
            String initialTableLocation = getTableLocation(table.getName());
            assertUpdate("INSERT INTO " + table.getName() + " VALUES 1", 1);
            assertThat(query("SELECT * FROM " + table.getName()))
                    .matches("VALUES 1");
            long v1SnapshotId = getCurrentSnapshotId(table.getName());
            assertUpdate("CREATE OR REPLACE TABLE " + table.getName() + " (a integer)");
            assertThat(getTableLocation(table.getName()))
                    .isEqualTo(initialTableLocation);
            assertUpdate("CREATE OR REPLACE TABLE " + table.getName() + " (a integer) WITH (location = '" + initialTableLocation + "')");
            String initialTableLocationWithTrailingSlash = initialTableLocation.endsWith("/") ? initialTableLocation : initialTableLocation + "/";
            assertUpdate("CREATE OR REPLACE TABLE " + table.getName() + " (a integer) WITH (location = '" + initialTableLocationWithTrailingSlash + "')");
            assertThat(getTableLocation(table.getName()))
                    .isEqualTo(initialTableLocation);
            assertThat(query("SELECT * FROM " + table.getName()))
                    .returnsEmptyResult();
            assertUpdate("CREATE OR REPLACE TABLE " + table.getName() + " WITH (location = '" + initialTableLocation + "') AS SELECT 2 as a", 1);
            assertThat(query("SELECT * FROM " + table.getName()))
                    .matches("VALUES 2");
            assertThat(getTableLocation(table.getName()))
                    .isEqualTo(initialTableLocation);
            assertThat(query("SELECT *  FROM " + table.getName() + " FOR VERSION AS OF " + v1SnapshotId))
                    .matches("VALUES 1");
        }
    }

    @Test
    public void testCreateOrReplaceTableWithChangeInLocation()
    {
        try (TestTable table = newTrinoTable("test_create_or_replace_change_location_", "(a integer) ")) {
            String initialTableLocation = getTableLocation(table.getName()) + randomNameSuffix();
            long v1SnapshotId = getCurrentSnapshotId(table.getName());
            assertQueryFails(
                    "CREATE OR REPLACE TABLE " + table.getName() + " (a integer) WITH (location = '%s')".formatted(initialTableLocation),
                    "The provided location '%s' does not match the existing table location '.*'".formatted(initialTableLocation));
            assertQueryFails(
                    "CREATE OR REPLACE TABLE " + table.getName() + " WITH (location = '%s') AS SELECT 1 AS a".formatted(initialTableLocation),
                    "The provided location '%s' does not match the existing table location '.*'".formatted(initialTableLocation));
            assertThat(getCurrentSnapshotId(table.getName()))
                    .isEqualTo(v1SnapshotId);
        }
    }

    @Test
    public void testMergeSimpleSelectPartitioned()
    {
        String targetTable = "merge_simple_target_" + randomNameSuffix();
        String sourceTable = "merge_simple_source_" + randomNameSuffix();
        assertUpdate(format("CREATE TABLE %s (customer VARCHAR, purchases INT, address VARCHAR) WITH (partitioning = ARRAY['address'])", targetTable));

        assertUpdate(format("INSERT INTO %s (customer, purchases, address) VALUES ('Aaron', 5, 'Antioch'), ('Bill', 7, 'Buena'), ('Carol', 3, 'Cambridge'), ('Dave', 11, 'Devon')", targetTable), 4);

        assertUpdate(format("CREATE TABLE %s (customer VARCHAR, purchases INT, address VARCHAR)", sourceTable));

        assertUpdate(format("INSERT INTO %s (customer, purchases, address) VALUES ('Aaron', 6, 'Arches'), ('Ed', 7, 'Etherville'), ('Carol', 9, 'Centreville'), ('Dave', 11, 'Darbyshire')", sourceTable), 4);

        String sql = format("MERGE INTO %s t USING %s s ON (t.customer = s.customer)", targetTable, sourceTable) +
                "    WHEN MATCHED AND s.address = 'Centreville' THEN DELETE" +
                "    WHEN MATCHED THEN UPDATE SET purchases = s.purchases + t.purchases, address = s.address" +
                "    WHEN NOT MATCHED THEN INSERT (customer, purchases, address) VALUES(s.customer, s.purchases, s.address)";

        assertUpdate(sql, 4);

        assertQuery("SELECT * FROM " + targetTable, "VALUES ('Aaron', 11, 'Arches'), ('Ed', 7, 'Etherville'), ('Bill', 7, 'Buena'), ('Dave', 22, 'Darbyshire')");

        assertUpdate("DROP TABLE " + sourceTable);
        assertUpdate("DROP TABLE " + targetTable);
    }

    @Test
    public void testMergeUpdateWithVariousLayouts()
    {
        testMergeUpdateWithVariousLayouts(1, "");
        testMergeUpdateWithVariousLayouts(4, "");
        testMergeUpdateWithVariousLayouts(1, "WITH (partitioning = ARRAY['customer'])");
        testMergeUpdateWithVariousLayouts(4, "WITH (partitioning = ARRAY['customer'])");
        testMergeUpdateWithVariousLayouts(1, "WITH (partitioning = ARRAY['purchase'])");
        testMergeUpdateWithVariousLayouts(4, "WITH (partitioning = ARRAY['purchase'])");
        testMergeUpdateWithVariousLayouts(1, "WITH (partitioning = ARRAY['bucket(customer, 3)'])");
        testMergeUpdateWithVariousLayouts(4, "WITH (partitioning = ARRAY['bucket(customer, 3)'])");
        testMergeUpdateWithVariousLayouts(1, "WITH (partitioning = ARRAY['bucket(purchase, 4)'])");
        testMergeUpdateWithVariousLayouts(4, "WITH (partitioning = ARRAY['bucket(purchase, 4)'])");
    }

    private void testMergeUpdateWithVariousLayouts(int writers, String partitioning)
    {
        Session session = Session.builder(getSession())
                .setSystemProperty(TASK_MIN_WRITER_COUNT, String.valueOf(writers))
                .build();

        String targetTable = "merge_formats_target_" + randomNameSuffix();
        String sourceTable = "merge_formats_source_" + randomNameSuffix();
        assertUpdate(format("CREATE TABLE %s (customer VARCHAR, purchase VARCHAR) %s", targetTable, partitioning));

        assertUpdate(format("INSERT INTO %s (customer, purchase) VALUES ('Dave', 'dates'), ('Lou', 'limes'), ('Carol', 'candles')", targetTable), 3);
        assertQuery("SELECT * FROM " + targetTable, "VALUES ('Dave', 'dates'), ('Lou', 'limes'), ('Carol', 'candles')");

        assertUpdate(format("CREATE TABLE %s (customer VARCHAR, purchase VARCHAR)", sourceTable));

        assertUpdate(format("INSERT INTO %s (customer, purchase) VALUES ('Craig', 'candles'), ('Len', 'limes'), ('Joe', 'jellybeans')", sourceTable), 3);

        String sql = format("MERGE INTO %s t USING %s s ON (t.purchase = s.purchase)", targetTable, sourceTable) +
                "    WHEN MATCHED AND s.purchase = 'limes' THEN DELETE" +
                "    WHEN MATCHED THEN UPDATE SET customer = CONCAT(t.customer, '_', s.customer)" +
                "    WHEN NOT MATCHED THEN INSERT (customer, purchase) VALUES(s.customer, s.purchase)";

        assertUpdate(session, sql, 3);

        assertQuery("SELECT * FROM " + targetTable, "VALUES ('Dave', 'dates'), ('Carol_Craig', 'candles'), ('Joe', 'jellybeans')");
        assertUpdate("DROP TABLE " + sourceTable);
        assertUpdate("DROP TABLE " + targetTable);
    }

    @Test
    @Override
    public void testMergeMultipleOperations()
    {
        testMergeMultipleOperations(1, "", false);
        testMergeMultipleOperations(4, "", false);
        testMergeMultipleOperations(1, "WITH (partitioning = ARRAY['customer'])", false);
        testMergeMultipleOperations(4, "WITH (partitioning = ARRAY['customer'])", false);
        testMergeMultipleOperations(1, "WITH (partitioning = ARRAY['purchase'])", false);
        testMergeMultipleOperations(4, "WITH (partitioning = ARRAY['purchase'])", false);
        testMergeMultipleOperations(1, "WITH (partitioning = ARRAY['bucket(customer, 3)'])", false);
        testMergeMultipleOperations(4, "WITH (partitioning = ARRAY['bucket(customer, 3)'])", false);
        testMergeMultipleOperations(1, "WITH (partitioning = ARRAY['bucket(purchase, 4)'])", false);
        testMergeMultipleOperations(4, "WITH (partitioning = ARRAY['bucket(purchase, 4)'])", false);
        testMergeMultipleOperations(1, "", true);
        testMergeMultipleOperations(4, "WITH (partitioning = ARRAY['customer'])", true);
        testMergeMultipleOperations(1, "WITH (partitioning = ARRAY['bucket(customer, 3)'])", true);
        testMergeMultipleOperations(4, "WITH (partitioning = ARRAY['bucket(purchase, 4)'])", true);
    }

    private void testMergeMultipleOperations(int writers, String partitioning, boolean determinePartitionCountForWrite)
    {
        Session session = Session.builder(getSession())
                .setSystemProperty(TASK_MIN_WRITER_COUNT, String.valueOf(writers))
                .setSystemProperty(TASK_MAX_WRITER_COUNT, String.valueOf(writers))
                .setSystemProperty(DETERMINE_PARTITION_COUNT_FOR_WRITE_ENABLED, Boolean.toString(determinePartitionCountForWrite))
                .build();

        int targetCustomerCount = 32;
        String targetTable = "merge_multiple_" + randomNameSuffix();
        assertUpdate(format("CREATE TABLE %s (purchase INT, zipcode INT, spouse VARCHAR, address VARCHAR, customer VARCHAR) %s", targetTable, partitioning));
        String originalInsertFirstHalf = range(1, targetCustomerCount / 2)
                .mapToObj(intValue -> format("('joe_%s', %s, %s, 'jan_%s', '%s Poe Ct')", intValue, 1000, 91000, intValue, intValue))
                .collect(joining(", "));
        String originalInsertSecondHalf = range(targetCustomerCount / 2, targetCustomerCount)
                .mapToObj(intValue -> format("('joe_%s', %s, %s, 'jan_%s', '%s Poe Ct')", intValue, 2000, 92000, intValue, intValue))
                .collect(joining(", "));

        assertUpdate(format("INSERT INTO %s (customer, purchase, zipcode, spouse, address) VALUES %s, %s", targetTable, originalInsertFirstHalf, originalInsertSecondHalf), targetCustomerCount - 1);

        String firstMergeSource = range(targetCustomerCount / 2, targetCustomerCount)
                .mapToObj(intValue -> format("('joe_%s', %s, %s, 'jill_%s', '%s Eop Ct')", intValue, 3000, 83000, intValue, intValue))
                .collect(joining(", "));

        assertUpdate(
                session,
                format("MERGE INTO %s t USING (VALUES %s) AS s(customer, purchase, zipcode, spouse, address)", targetTable, firstMergeSource) +
                        "    ON t.customer = s.customer" +
                        "    WHEN MATCHED THEN UPDATE SET purchase = s.purchase, zipcode = s.zipcode, spouse = s.spouse, address = s.address",
                targetCustomerCount / 2);

        assertQuery(
                "SELECT customer, purchase, zipcode, spouse, address FROM " + targetTable,
                format("VALUES %s, %s", originalInsertFirstHalf, firstMergeSource));

        String nextInsert = range(targetCustomerCount, targetCustomerCount * 3 / 2)
                .mapToObj(intValue -> format("('jack_%s', %s, %s, 'jan_%s', '%s Poe Ct')", intValue, 4000, 74000, intValue, intValue))
                .collect(joining(", "));

        assertUpdate(format("INSERT INTO %s (customer, purchase, zipcode, spouse, address) VALUES %s", targetTable, nextInsert), targetCustomerCount / 2);

        String secondMergeSource = range(1, targetCustomerCount * 3 / 2)
                .mapToObj(intValue -> format("('joe_%s', %s, %s, 'jen_%s', '%s Poe Ct')", intValue, 5000, 85000, intValue, intValue))
                .collect(joining(", "));

        assertUpdate(
                session,
                format("MERGE INTO %s t USING (VALUES %s) AS s(customer, purchase, zipcode, spouse, address)", targetTable, secondMergeSource) +
                        "    ON t.customer = s.customer" +
                        "    WHEN MATCHED AND t.zipcode = 91000 THEN DELETE" +
                        "    WHEN MATCHED AND s.zipcode = 85000 THEN UPDATE SET zipcode = 60000" +
                        "    WHEN MATCHED THEN UPDATE SET zipcode = s.zipcode, spouse = s.spouse, address = s.address" +
                        "    WHEN NOT MATCHED THEN INSERT (customer, purchase, zipcode, spouse, address) VALUES(s.customer, s.purchase, s.zipcode, s.spouse, s.address)",
                targetCustomerCount * 3 / 2 - 1);

        String updatedBeginning = range(targetCustomerCount / 2, targetCustomerCount)
                .mapToObj(intValue -> format("('joe_%s', %s, %s, 'jill_%s', '%s Eop Ct')", intValue, 3000, 60000, intValue, intValue))
                .collect(joining(", "));
        String updatedMiddle = range(targetCustomerCount, targetCustomerCount * 3 / 2)
                .mapToObj(intValue -> format("('joe_%s', %s, %s, 'jen_%s', '%s Poe Ct')", intValue, 5000, 85000, intValue, intValue))
                .collect(joining(", "));
        String updatedEnd = range(targetCustomerCount, targetCustomerCount * 3 / 2)
                .mapToObj(intValue -> format("('jack_%s', %s, %s, 'jan_%s', '%s Poe Ct')", intValue, 4000, 74000, intValue, intValue))
                .collect(joining(", "));

        assertQuery(
                "SELECT customer, purchase, zipcode, spouse, address FROM " + targetTable,
                format("VALUES %s, %s, %s", updatedBeginning, updatedMiddle, updatedEnd));

        assertUpdate("DROP TABLE " + targetTable);
    }

    @Test
    public void testMergeSimpleQueryPartitioned()
    {
        String targetTable = "merge_simple_" + randomNameSuffix();
        assertUpdate(format("CREATE TABLE %s (customer VARCHAR, purchases INT, address VARCHAR) WITH (partitioning = ARRAY['address'])", targetTable));

        assertUpdate(format("INSERT INTO %s (customer, purchases, address) VALUES ('Aaron', 5, 'Antioch'), ('Bill', 7, 'Buena'), ('Carol', 3, 'Cambridge'), ('Dave', 11, 'Devon')", targetTable), 4);

        @Language("SQL") String query = format("MERGE INTO %s t USING ", targetTable) +
                "(SELECT * FROM (VALUES ('Aaron', 6, 'Arches'), ('Carol', 9, 'Centreville'), ('Dave', 11, 'Darbyshire'), ('Ed', 7, 'Etherville'))) AS s(customer, purchases, address)" +
                "    " +
                "ON (t.customer = s.customer)" +
                "    WHEN MATCHED AND s.address = 'Centreville' THEN DELETE" +
                "    WHEN MATCHED THEN UPDATE SET purchases = s.purchases + t.purchases, address = s.address" +
                "    WHEN NOT MATCHED THEN INSERT (customer, purchases, address) VALUES(s.customer, s.purchases, s.address)";
        assertUpdate(query, 4);

        assertQuery("SELECT * FROM " + targetTable, "VALUES ('Aaron', 11, 'Arches'), ('Bill', 7, 'Buena'), ('Dave', 22, 'Darbyshire'), ('Ed', 7, 'Etherville')");

        assertUpdate("DROP TABLE " + targetTable);
    }

    @Test
    @Override
    public void testMergeMultipleRowsMatchFails()
    {
        testMergeMultipleRowsMatchFails("CREATE TABLE %s (customer VARCHAR, purchases INT, address VARCHAR)");
        testMergeMultipleRowsMatchFails("CREATE TABLE %s (customer VARCHAR, purchases INT, address VARCHAR) WITH (partitioning = ARRAY['bucket(customer, 3)'])");
        testMergeMultipleRowsMatchFails("CREATE TABLE %s (customer VARCHAR, purchases INT, address VARCHAR) WITH (partitioning = ARRAY['customer'])");
        testMergeMultipleRowsMatchFails("CREATE TABLE %s (customer VARCHAR, address VARCHAR, purchases INT) WITH (partitioning = ARRAY['address'])");
        testMergeMultipleRowsMatchFails("CREATE TABLE %s (purchases INT, customer VARCHAR, address VARCHAR) WITH (partitioning = ARRAY['address', 'customer'])");
    }

    private void testMergeMultipleRowsMatchFails(String createTableSql)
    {
        String targetTable = "merge_multiple_target_" + randomNameSuffix();
        String sourceTable = "merge_multiple_source_" + randomNameSuffix();
        assertUpdate(format(createTableSql, targetTable));

        assertUpdate(format("INSERT INTO %s (customer, purchases, address) VALUES ('Aaron', 5, 'Antioch'), ('Bill', 7, 'Antioch')", targetTable), 2);

        assertUpdate(format("CREATE TABLE %s (customer VARCHAR, purchases INT, address VARCHAR)", sourceTable));

        assertUpdate(format("INSERT INTO %s (customer, purchases, address) VALUES ('Aaron', 6, 'Adelphi'), ('Aaron', 8, 'Ashland')", sourceTable), 2);

        assertThatThrownBy(() -> computeActual(format("MERGE INTO %s t USING %s s ON (t.customer = s.customer)", targetTable, sourceTable) +
                "    WHEN MATCHED THEN UPDATE SET address = s.address"))
                .hasMessage("One MERGE target table row matched more than one source row");

        assertUpdate(
                format("MERGE INTO %s t USING %s s ON (t.customer = s.customer)", targetTable, sourceTable) +
                        "    WHEN MATCHED AND s.address = 'Adelphi' THEN UPDATE SET address = s.address",
                1);
        assertQuery("SELECT customer, purchases, address FROM " + targetTable, "VALUES ('Aaron', 5, 'Adelphi'), ('Bill', 7, 'Antioch')");
        assertUpdate("DROP TABLE " + sourceTable);
        assertUpdate("DROP TABLE " + targetTable);
    }

    @Test
    public void testMergeWithDifferentPartitioning()
    {
        testMergeWithDifferentPartitioning(
                "target_partitioned_source_and_target_partitioned_and_bucketed",
                "CREATE TABLE %s (customer VARCHAR, purchases INT, address VARCHAR) WITH (partitioning = ARRAY['address', 'bucket(customer, 3)'])",
                "CREATE TABLE %s (customer VARCHAR, purchases INT, address VARCHAR) WITH (partitioning = ARRAY['address', 'bucket(customer, 3)'])");
        testMergeWithDifferentPartitioning(
                "target_flat_source_partitioned_by_customer",
                "CREATE TABLE %s (customer VARCHAR, purchases INT, address VARCHAR)",
                "CREATE TABLE %s (purchases INT, address VARCHAR, customer VARCHAR) WITH (partitioning = ARRAY['customer'])");
        testMergeWithDifferentPartitioning(
                "target_partitioned_by_customer_source_flat",
                "CREATE TABLE %s (customer VARCHAR, purchases INT, address VARCHAR) WITH (partitioning = ARRAY['customer'])",
                "CREATE TABLE %s (customer VARCHAR, purchases INT, address VARCHAR)");
        testMergeWithDifferentPartitioning(
                "target_bucketed_by_customer_source_flat",
                "CREATE TABLE %s (customer VARCHAR, purchases INT, address VARCHAR) WITH (partitioning = ARRAY['bucket(customer, 3)'])",
                "CREATE TABLE %s (customer VARCHAR, purchases INT, address VARCHAR)");
        testMergeWithDifferentPartitioning(
                "target_partitioned_source_partitioned_and_bucketed",
                "CREATE TABLE %s (customer VARCHAR, purchases INT, address VARCHAR) WITH (partitioning = ARRAY['customer'])",
                "CREATE TABLE %s (customer VARCHAR, purchases INT, address VARCHAR) WITH (partitioning = ARRAY['address', 'bucket(customer, 3)'])");
        testMergeWithDifferentPartitioning(
                "target_partitioned_target_partitioned_and_bucketed",
                "CREATE TABLE %s (customer VARCHAR, purchases INT, address VARCHAR) WITH (partitioning = ARRAY['address', 'bucket(customer, 3)'])",
                "CREATE TABLE %s (customer VARCHAR, purchases INT, address VARCHAR) WITH (partitioning = ARRAY['customer'])");
    }

    private void testMergeWithDifferentPartitioning(String testDescription, String createTargetTableSql, String createSourceTableSql)
    {
        String targetTable = format("%s_target_%s", testDescription, randomNameSuffix());
        String sourceTable = format("%s_source_%s", testDescription, randomNameSuffix());

        assertUpdate(format(createTargetTableSql, targetTable));

        assertUpdate(format("INSERT INTO %s (customer, purchases, address) VALUES ('Aaron', 5, 'Antioch'), ('Bill', 7, 'Buena'), ('Carol', 3, 'Cambridge'), ('Dave', 11, 'Devon')", targetTable), 4);

        assertUpdate(format(createSourceTableSql, sourceTable));

        assertUpdate(format("INSERT INTO %s (customer, purchases, address) VALUES ('Aaron', 6, 'Arches'), ('Ed', 7, 'Etherville'), ('Carol', 9, 'Centreville'), ('Dave', 11, 'Darbyshire')", sourceTable), 4);

        @Language("SQL") String sql = format("MERGE INTO %s t USING %s s ON (t.customer = s.customer)", targetTable, sourceTable) +
                "    WHEN MATCHED AND s.address = 'Centreville' THEN DELETE" +
                "    WHEN MATCHED THEN UPDATE SET purchases = s.purchases + t.purchases, address = s.address" +
                "    WHEN NOT MATCHED THEN INSERT (customer, purchases, address) VALUES(s.customer, s.purchases, s.address)";
        assertUpdate(sql, 4);

        assertQuery("SELECT * FROM " + targetTable, "VALUES ('Aaron', 11, 'Arches'), ('Bill', 7, 'Buena'), ('Dave', 22, 'Darbyshire'), ('Ed', 7, 'Etherville')");

        assertUpdate("DROP TABLE " + sourceTable);
        assertUpdate("DROP TABLE " + targetTable);
    }

    @Override
    protected OptionalInt maxSchemaNameLength()
    {
        // This value depends on metastore type
        return OptionalInt.of(128);
    }

    @Override
    protected void verifySchemaNameLengthFailurePermissible(Throwable e)
    {
        assertThat(e).hasMessageMatching("Schema name must be shorter than or equal to '128' characters but got '129'");
    }

    @Test
    public void testSnapshotSummariesHaveTrinoQueryIdFormatV1()
    {
        String tableName = "test_snapshot_query_ids_v1" + randomNameSuffix();

        // Create empty table
        assertQueryIdAndUserStored(tableName, executeWithQueryId(format("CREATE TABLE %s (a bigint, b bigint) WITH (format_version = 1, partitioning = ARRAY['a'])", tableName)));

        // Insert some records, creating 3 partitions
        assertQueryIdAndUserStored(tableName, executeWithQueryId(format("INSERT INTO %s VALUES (1, 100), (2, 300), (2, 350), (3, 250)", tableName)));

        // Delete whole partition
        assertQueryIdAndUserStored(tableName, executeWithQueryId(format("DELETE FROM %s WHERE a = 2", tableName)));

        // Insert some more and then optimize
        assertQueryIdAndUserStored(tableName, executeWithQueryId(format("INSERT INTO %s VALUES (1, 400)", tableName)));
        assertQueryIdAndUserStored(tableName, executeWithQueryId(format("ALTER TABLE %s EXECUTE OPTIMIZE", tableName)));
    }

    @Test
    public void testSnapshotSummariesHaveTrinoQueryIdFormatV2()
    {
        String tableName = "test_snapshot_query_ids_v2" + randomNameSuffix();
        String sourceTableName = "test_source_table_for_ctas" + randomNameSuffix();
        assertUpdate(format("CREATE TABLE %s (a bigint, b bigint)", sourceTableName));
        assertUpdate(format("INSERT INTO %s VALUES (1, 1), (1, 4), (1, 20), (2, 2)", sourceTableName), 4);

        // Create table with CTAS
        assertQueryIdAndUserStored(tableName, executeWithQueryId(format("CREATE TABLE %s WITH (format_version = 2, partitioning = ARRAY['a']) " +
                "AS SELECT * FROM %s", tableName, sourceTableName)));

        // Insert records
        assertQueryIdAndUserStored(tableName, executeWithQueryId(format("INSERT INTO %s VALUES (1, 100), (2, 300), (3, 250)", tableName)));

        // Delete a whole partition
        assertQueryIdAndUserStored(tableName, executeWithQueryId(format("DELETE FROM %s WHERE a = 2", tableName)));

        // Delete an individual row
        assertQueryIdAndUserStored(tableName, executeWithQueryId(format("DELETE FROM %s WHERE a = 1 AND b = 4", tableName)));

        // Update an individual row
        assertQueryIdAndUserStored(tableName, executeWithQueryId(format("UPDATE %s SET b = 900 WHERE a = 1 AND b = 1", tableName)));

        // Merge
        assertQueryIdAndUserStored(tableName, executeWithQueryId(format("MERGE INTO %s t USING %s s ON t.a = s.a AND t.b = s.b " +
                "WHEN MATCHED THEN UPDATE SET b = t.b * 50", tableName, sourceTableName)));
    }

    @Override
    protected OptionalInt maxTableNameLength()
    {
        // This value depends on metastore type
        return OptionalInt.of(128);
    }

    @Override
    protected OptionalInt maxTableRenameLength()
    {
        // This value depends on metastore type
        return OptionalInt.of(128);
    }

    @Test
    public void testSetPartitionedColumnType()
    {
        try (TestTable table = newTrinoTable("test_set_partitioned_column_type_", "WITH (partitioning = ARRAY['part']) AS SELECT 1 AS id, CAST(123 AS integer) AS part")) {
            assertUpdate("ALTER TABLE " + table.getName() + " ALTER COLUMN part SET DATA TYPE bigint");

            assertThat(query("SELECT part FROM " + table.getName()))
                    .matches("VALUES bigint '123'");
            assertThat(query("SELECT id FROM " + table.getName() + " WHERE part = 123"))
                    .isFullyPushedDown();
            assertThat((String) computeScalar("SHOW CREATE TABLE " + table.getName()))
                    .contains("partitioning = ARRAY['part']");
            assertThat(query("SELECT \"$partition\" FROM " + table.getName()))
                    .matches("SELECT CAST(ROW(123) AS ROW(part BIGINT))");
        }
    }

    @Test
    public void testSetPartitionedColumnTypeTimeTravel()
    {
        try (TestTable table = newTrinoTable("test_set_partitioned_column_type_time_travel_", "WITH (partitioning = ARRAY['part']) AS SELECT 1 AS id, REAL '1.5' AS part")) {
            long snapshotId = getCurrentSnapshotId(table.getName());
            assertUpdate("ALTER TABLE " + table.getName() + " ALTER COLUMN part SET DATA TYPE double");

            assertThat(query("SELECT part, \"$partition\" FROM " + table.getName() + " FOR VERSION AS OF " + snapshotId))
                    .matches("VALUES (REAL '1.5', CAST(ROW(1.5) AS ROW(part DOUBLE)))");
        }
    }

    @Test
    public void testSetTransformPartitionedColumnType()
    {
        try (TestTable table = newTrinoTable("test_set_partitioned_column_type_", "WITH (partitioning = ARRAY['bucket(part, 10)']) AS SELECT CAST(123 AS integer) AS part")) {
            assertUpdate("ALTER TABLE " + table.getName() + " ALTER COLUMN part SET DATA TYPE bigint");

            assertThat(query("SELECT * FROM " + table.getName()))
                    .matches("VALUES bigint '123'");
            assertThat((String) computeScalar("SHOW CREATE TABLE " + table.getName()))
                    .contains("partitioning = ARRAY['bucket(part, 10)']");
        }
    }

    @Test // regression test for https://github.com/trinodb/trino/issues/29802
    public void testColumnTypeEvolutionWithStatistics()
    {
        testColumnTypeEvolutionWithStatistics("INT", "BIGINT");
        testColumnTypeEvolutionWithStatistics("DECIMAL(5, 3)", "DECIMAL(10, 3)");
        testColumnTypeEvolutionWithStatistics("DECIMAL(5, 3)", "DECIMAL(38, 3)");
        testColumnTypeEvolutionWithStatistics("DECIMAL(28, 3)", "DECIMAL(38, 3)");
        // The Parquet predicate cannot use the float statistics of an older file yet, see https://github.com/trinodb/trino/issues/30544
        if (format != PARQUET) {
            testColumnTypeEvolutionWithStatistics("REAL", "DOUBLE");
        }
    }

    private void testColumnTypeEvolutionWithStatistics(String initialType, String newType)
    {
        try (TestTable table = newTrinoTable("test_stats_type_change", "(x %s)".formatted(initialType), List.of("1", "2"))) {
            assertUpdate("ALTER TABLE " + table.getName() + " ALTER COLUMN x SET DATA TYPE " + newType);

            assertThat(query("SELECT * FROM " + table.getName() + " WHERE x IN (SELECT DISTINCT x FROM " + table.getName() + ")"))
                    .matches("VALUES CAST(1 AS %1$s), CAST(2 AS %1$s)".formatted(newType));
            assertThat(query("SELECT * FROM %s WHERE x = CAST(1 AS %s)".formatted(table.getName(), newType)))
                    .matches("VALUES CAST(1 AS %s)".formatted(newType));
        }
    }

    @Test // regression test for https://github.com/trinodb/trino/issues/32466
    public void testColumnTypeEvolutionTimeTravelWithStatistics()
    {
        testColumnTypeEvolutionTimeTravelWithStatistics("INT", "BIGINT", "1", "2");
        testColumnTypeEvolutionTimeTravelWithStatistics("DECIMAL(5, 3)", "DECIMAL(38, 3)", "1.0", "2.0");
        testColumnTypeEvolutionTimeTravelWithStatistics("REAL", "DOUBLE", "1.0", "2.0");
    }

    private void testColumnTypeEvolutionTimeTravelWithStatistics(String initialType, String newType, String lowValue, String highValue)
    {
        try (TestTable table = newTrinoTable("test_stats_type_change_time_travel", "(x %s)".formatted(initialType), List.of("1", "2"))) {
            String snapshot = table.getName() + " FOR VERSION AS OF " + getCurrentSnapshotId(table.getName());
            assertUpdate("ALTER TABLE " + table.getName() + " ALTER COLUMN x SET DATA TYPE " + newType);

            // Avro files have no column bounds
            assertThat(query("SHOW STATS FOR (SELECT * FROM " + snapshot + ")"))
                    .result()
                    .projected("column_name", "low_value", "high_value")
                    .skippingTypesCheck()
                    .matches(format == AVRO ?
                            "VALUES ('x', NULL, NULL), (NULL, NULL, NULL)" :
                            "VALUES ('x', '%s', '%s'), (NULL, NULL, NULL)".formatted(lowValue, highValue));
            assertThat(query("SELECT a.x FROM " + snapshot + " a JOIN " + snapshot + " b ON a.x = b.x"))
                    .matches("VALUES CAST(1 AS %1$s), CAST(2 AS %1$s)".formatted(initialType));
        }
    }

    @Test
    public void testAlterTableWithUnsupportedProperties()
    {
        String tableName = "test_alter_table_with_unsupported_properties_" + randomNameSuffix();

        assertUpdate("CREATE TABLE " + tableName + " (a bigint)");

        assertQueryFails("ALTER TABLE " + tableName + " SET PROPERTIES location = '/var/data/table/', orc_bloom_filter_fpp = 0.5",
                "The following properties cannot be updated: location, orc_bloom_filter_fpp");

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testDropTableWithMissingMetadataFile()
            throws Exception
    {
        String tableName = "test_drop_table_with_missing_metadata_file_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " AS SELECT 1 x, 'INDIA' y", 1);

        String tableLocation = getTableLocation(tableName);
        Location metadataLocation = Location.of(getLatestMetadataLocation(fileSystem, tableLocation));

        // Delete current metadata file
        fileSystem.deleteFile(metadataLocation);
        assertThat(fileSystem.newInputFile(metadataLocation).exists())
                .describedAs("Current metadata file should not exist")
                .isFalse();

        // try to drop table
        assertUpdate("DROP TABLE " + tableName);
        assertThat(getQueryRunner().tableExists(getSession(), tableName)).isFalse();
        assertThat(fileSystem.listFiles(Location.of(tableLocation)).hasNext())
                .describedAs("Table location should not exist")
                .isFalse();
    }

    @Test
    public void testDropTableWithMissingSnapshotFile()
            throws Exception
    {
        String tableName = "test_drop_table_with_missing_snapshot_file_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " AS SELECT 1 x, 'INDIA' y", 1);

        String tableLocation = getTableLocation(tableName);
        String metadataLocation = getLatestMetadataLocation(fileSystem, tableLocation);
        TableMetadata tableMetadata = TableMetadataParser.read(FILE_IO_FACTORY.create(fileSystem), metadataLocation);
        Location currentSnapshotFile = Location.of(tableMetadata.currentSnapshot().manifestListLocation());

        // Delete current snapshot file
        fileSystem.deleteFile(currentSnapshotFile);
        assertThat(fileSystem.newInputFile(currentSnapshotFile).exists())
                .describedAs("Current snapshot file should not exist")
                .isFalse();

        // try to drop table
        assertUpdate("DROP TABLE " + tableName);
        assertThat(getQueryRunner().tableExists(getSession(), tableName)).isFalse();
        assertThat(fileSystem.listFiles(Location.of(tableLocation)).hasNext())
                .describedAs("Table location should not exist")
                .isFalse();
    }

    @Test
    public void testDropTableWithMissingManifestListFile()
            throws Exception
    {
        String tableName = "test_drop_table_with_missing_manifest_list_file_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " AS SELECT 1 x, 'INDIA' y", 1);

        String tableLocation = getTableLocation(tableName);
        String metadataLocation = getLatestMetadataLocation(fileSystem, tableLocation);
        FileIO fileIo = FILE_IO_FACTORY.create(fileSystem);
        TableMetadata tableMetadata = TableMetadataParser.read(fileIo, metadataLocation);
        Location manifestListFile = Location.of(tableMetadata.currentSnapshot().allManifests(fileIo).get(0).path());

        // Delete Manifest List file
        fileSystem.deleteFile(manifestListFile);
        assertThat(fileSystem.newInputFile(manifestListFile).exists())
                .describedAs("Manifest list file should not exist")
                .isFalse();

        // try to drop table
        assertUpdate("DROP TABLE " + tableName);
        assertThat(getQueryRunner().tableExists(getSession(), tableName)).isFalse();
        assertThat(fileSystem.listFiles(Location.of(tableLocation)).hasNext())
                .describedAs("Table location should not exist")
                .isFalse();
    }

    @Test
    public void testDropTableWithMissingDataFile()
            throws Exception
    {
        String tableName = "test_drop_table_with_missing_data_file_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " AS SELECT 1 x, 'INDIA' y", 1);
        assertUpdate("INSERT INTO " + tableName + " VALUES (2, 'POLAND')", 1);

        Location tableLocation = Location.of(getTableLocation(tableName));
        Location tableDataPath = tableLocation.appendPath("data");
        FileIterator fileIterator = fileSystem.listFiles(tableDataPath);
        assertThat(fileIterator.hasNext()).isTrue();
        Location dataFile = fileIterator.next().location();

        // Delete data file
        fileSystem.deleteFile(dataFile);
        assertThat(fileSystem.newInputFile(dataFile).exists())
                .describedAs("Data file should not exist")
                .isFalse();

        // try to drop table
        assertUpdate("DROP TABLE " + tableName);
        assertThat(getQueryRunner().tableExists(getSession(), tableName)).isFalse();
        assertThat(fileSystem.listFiles(tableLocation).hasNext())
                .describedAs("Table location should not exist")
                .isFalse();
    }

    @Test
    public void testDropTableWithNonExistentTableLocation()
            throws Exception
    {
        String tableName = "test_drop_table_with_non_existent_table_location_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " AS SELECT 1 x, 'INDIA' y", 1);
        assertUpdate("INSERT INTO " + tableName + " VALUES (2, 'POLAND')", 1);

        Location tableLocation = Location.of(getTableLocation(tableName));

        // Delete table location
        fileSystem.deleteDirectory(tableLocation);
        assertThat(fileSystem.listFiles(tableLocation).hasNext())
                .describedAs("Table location should not exist")
                .isFalse();

        // try to drop table
        assertUpdate("DROP TABLE " + tableName);
        assertThat(getQueryRunner().tableExists(getSession(), tableName)).isFalse();
    }

    @Test
    public void testCorruptedTableLocation()
            throws Exception
    {
        String tableName = "test_corrupted_table_location_" + randomNameSuffix();
        SchemaTableName schemaTableName = SchemaTableName.schemaTableName(getSession().getSchema().orElseThrow(), tableName);
        assertUpdate("CREATE TABLE " + tableName + " (id INT, country VARCHAR, independence ROW(month VARCHAR, year INT))");
        assertUpdate("INSERT INTO " + tableName + " VALUES (1, 'INDIA', ROW ('Aug', 1947)), (2, 'POLAND', ROW ('Nov', 1918)), (3, 'USA', ROW ('Jul', 1776))", 3);

        Location tableLocation = Location.of(getTableLocation(tableName));
        Location metadataLocation = tableLocation.appendPath("metadata");

        // break the table by deleting all metadata files
        fileSystem.deleteDirectory(metadataLocation);
        assertThat(fileSystem.listFiles(metadataLocation).hasNext())
                .describedAs("Metadata location should not exist")
                .isFalse();

        // Assert queries fail cleanly
        assertQueryFails("TABLE " + tableName, "Metadata not found in metadata location for table " + schemaTableName);
        assertQueryFails("SELECT * FROM " + tableName + " WHERE false", "Metadata not found in metadata location for table " + schemaTableName);
        assertQueryFails("SELECT 1 FROM " + tableName + " WHERE false", "Metadata not found in metadata location for table " + schemaTableName);
        assertQueryFails("SHOW CREATE TABLE " + tableName, "Metadata not found in metadata location for table " + schemaTableName);
        assertQueryFails("CREATE TABLE a_new_table (LIKE " + tableName + " EXCLUDING PROPERTIES)", "Metadata not found in metadata location for table " + schemaTableName);
        assertQueryFails("CREATE OR REPLACE TABLE " + tableName + " (id INT, country VARCHAR, independence ROW(month VARCHAR, year INT))", "Metadata not found in metadata location for table " + schemaTableName);
        assertQueryFails("CREATE OR REPLACE TABLE " + tableName + " AS SELECT 1 x, 'IRELAND' y", "Metadata not found in metadata location for table " + schemaTableName);
        assertQueryFails("DESCRIBE " + tableName, "Metadata not found in metadata location for table " + schemaTableName);
        assertQueryFails("SHOW COLUMNS FROM " + tableName, "Metadata not found in metadata location for table " + schemaTableName);
        assertQueryFails("SHOW STATS FOR " + tableName, "Metadata not found in metadata location for table " + schemaTableName);
        assertQueryFails("ANALYZE " + tableName, "Metadata not found in metadata location for table " + schemaTableName);
        assertQueryFails("ALTER TABLE " + tableName + " EXECUTE optimize", "Metadata not found in metadata location for table " + schemaTableName);
        assertQueryFails("ALTER TABLE " + tableName + " EXECUTE vacuum", "Metadata not found in metadata location for table " + schemaTableName);
        assertQueryFails("ALTER TABLE " + tableName + " RENAME TO bad_person_some_new_name", "Metadata not found in metadata location for table " + schemaTableName);
        assertQueryFails("ALTER TABLE " + tableName + " ADD COLUMN foo int", "Metadata not found in metadata location for table " + schemaTableName);
        assertQueryFails("ALTER TABLE " + tableName + " ADD COLUMN independence.month int", "Metadata not found in metadata location for table " + schemaTableName);
        assertQueryFails("ALTER TABLE " + tableName + " DROP COLUMN country", "Metadata not found in metadata location for table " + schemaTableName);
        assertQueryFails("ALTER TABLE " + tableName + " DROP COLUMN independence.month", "Metadata not found in metadata location for table " + schemaTableName);
        assertQueryFails("ALTER TABLE " + tableName + " SET PROPERTIES format = 'PARQUET'", "Metadata not found in metadata location for table " + schemaTableName);
        assertQueryFails("INSERT INTO " + tableName + " VALUES (NULL, NULL, ROW(NULL, NULL))", "Metadata not found in metadata location for table " + schemaTableName);
        assertQueryFails("UPDATE " + tableName + " SET country = 'AUSTRIA'", "Metadata not found in metadata location for table " + schemaTableName);
        assertQueryFails("DELETE FROM " + tableName, "Metadata not found in metadata location for table " + schemaTableName);
        assertQueryFails("MERGE INTO  " + tableName + " USING (SELECT 1 a) input ON true WHEN MATCHED THEN DELETE", "Metadata not found in metadata location for table " + schemaTableName);
        assertQueryFails("TRUNCATE TABLE " + tableName, "Metadata not found in metadata location for table " + schemaTableName);
        assertQueryFails("COMMENT ON TABLE " + tableName + " IS NULL", "Metadata not found in metadata location for table " + schemaTableName);
        assertQueryFails("COMMENT ON COLUMN " + tableName + ".foo IS NULL", "Metadata not found in metadata location for table " + schemaTableName);
        assertQueryFails("ALTER TABLE " + tableName + " EXECUTE rollback_to_snapshot(8954597067493422955)", "Metadata not found in metadata location for table " + schemaTableName);

        // Avoid failing metadata queries

        assertQuery("SHOW TABLES LIKE 'test_corrupted_table_location_%' ESCAPE '\\'", "VALUES '" + tableName + "'");
        assertQueryReturnsEmptyResult("SELECT column_name, data_type FROM information_schema.columns " +
                "WHERE table_schema = CURRENT_SCHEMA AND table_name LIKE 'test_corrupted_table_location_%' ESCAPE '\\'");
        assertQueryReturnsEmptyResult("SELECT column_name, data_type FROM system.jdbc.columns " +
                "WHERE table_cat = CURRENT_CATALOG AND table_schem = CURRENT_SCHEMA AND table_name LIKE 'test_corrupted_table_location_%' ESCAPE '\\'");

        // DROP TABLE should succeed so that users can remove their corrupted table
        assertQuerySucceeds("DROP TABLE " + tableName);
        assertThat(getQueryRunner().tableExists(getSession(), tableName)).isFalse();
        assertThat(fileSystem.listFiles(tableLocation).hasNext())
                .describedAs("Table location should not exist")
                .isFalse();
    }

    @Test
    @Timeout(10)
    public void testNoRetryWhenMetadataFileInvalid()
            throws Exception
    {
        String tableName = "test_no_retry_when_metadata_file_invalid_" + randomNameSuffix();

        assertUpdate("CREATE TABLE " + tableName + " AS SELECT 1 id", 1);

        String tableLocation = getTableLocation(tableName);
        String metadataFileLocation = getLatestMetadataLocation(fileSystem, tableLocation);

        JsonMapper mapper = new JsonMapper(JSON_FACTORY);
        JsonNode jsonNode = mapper.readValue(fileSystem.newInputFile(Location.of(metadataFileLocation)).newStream(), JsonNode.class);
        ArrayNode fieldsNode = (ArrayNode) jsonNode.get("schemas").get(0).get("fields");
        JsonNode newFieldNode = fieldsNode.get(0).deepCopy();
        // Add duplicate field to produce validation error while reading the metadata file
        fieldsNode.add(newFieldNode);

        byte[] modifiedJson = mapper.writerWithDefaultPrettyPrinter().writeValueAsBytes(jsonNode);

        // Corrupt metadata file by overwriting the invalid metadata content
        fileSystem.newOutputFile(Location.of(metadataFileLocation)).createOrOverwrite(modifiedJson);

        assertThat(query("SELECT * FROM " + tableName))
                .failure().hasMessage("Invalid metadata file for table tpch.%s".formatted(tableName));

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testInsertWithUnsupportedSortTransform()
            throws Exception
    {
        String tableName = "test_insert_unsupported_sort_transform_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " (id BIGINT) WITH (sorted_by = ARRAY['id'])");

        // Simulate a sort order written by another engine with a transform unknown to Trino
        String metadataFileLocation = getLatestMetadataLocation(fileSystem, getTableLocation(tableName));
        JsonMapper mapper = new JsonMapper(JSON_FACTORY);
        JsonNode jsonNode = mapper.readValue(fileSystem.newInputFile(Location.of(metadataFileLocation)).newStream(), JsonNode.class);
        for (JsonNode sortOrder : jsonNode.get("sort-orders")) {
            for (JsonNode field : sortOrder.get("fields")) {
                ObjectNode fieldNode = (ObjectNode) field;
                fieldNode.put("transform", "unknown_transform");
            }
        }
        fileSystem.newOutputFile(Location.of(metadataFileLocation)).createOrOverwrite(mapper.writeValueAsBytes(jsonNode));

        assertUpdate("INSERT INTO " + tableName + " VALUES 3, 1, 2", 3);
        assertThat(query("SELECT id FROM " + tableName)).matches("VALUES BIGINT '1', 2, 3");
        // Files are written without the sort order id because Trino cannot apply the transform
        assertThat(query("SELECT DISTINCT sort_order_id FROM \"" + tableName + "$files\"")).matches("VALUES 0");

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testTableChangesFunctionAfterSchemaChange()
    {
        try (TestTable table = newTrinoTable(
                "test_table_changes_function_",
                "AS SELECT nationkey, name FROM tpch.tiny.nation WITH NO DATA")) {
            long initialSnapshot = getCurrentSnapshotId(table.getName());
            assertUpdate("INSERT INTO " + table.getName() + " SELECT nationkey, name FROM nation WHERE nationkey < 5", 5);
            long snapshotAfterInsert = getCurrentSnapshotId(table.getName());

            assertUpdate("ALTER TABLE " + table.getName() + " DROP COLUMN name");
            assertUpdate("INSERT INTO " + table.getName() + " SELECT nationkey FROM nation WHERE nationkey >= 5 AND nationkey < 10", 5);
            long snapshotAfterDropColumn = getCurrentSnapshotId(table.getName());

            assertUpdate("ALTER TABLE " + table.getName() + " ADD COLUMN comment VARCHAR");
            assertUpdate("INSERT INTO " + table.getName() + " SELECT nationkey, comment FROM nation WHERE nationkey >= 10 AND nationkey < 15", 5);
            long snapshotAfterAddColumn = getCurrentSnapshotId(table.getName());

            assertUpdate("ALTER TABLE " + table.getName() + " ADD COLUMN name VARCHAR");
            assertUpdate("INSERT INTO " + table.getName() + " SELECT nationkey, comment, name FROM nation WHERE nationkey >= 15", 10);
            long snapshotAfterReaddingNameColumn = getCurrentSnapshotId(table.getName());

            assertQuery(
                    "SELECT nationkey, name, _change_type, _change_version_id, _change_ordinal " +
                            "FROM TABLE(system.table_changes(CURRENT_SCHEMA, '%s', %s, %s))".formatted(table.getName(), initialSnapshot, snapshotAfterInsert),
                    "SELECT nationkey, name, 'insert', %s, 0 FROM nation WHERE nationkey < 5".formatted(snapshotAfterInsert));

            assertQuery(
                    "SELECT nationkey, _change_type, _change_version_id, _change_ordinal " +
                            "FROM TABLE(system.table_changes(CURRENT_SCHEMA, '%s', %s, %s))".formatted(table.getName(), initialSnapshot, snapshotAfterDropColumn),
                    "SELECT nationkey, 'insert', %s, 0 FROM nation WHERE nationkey < 5 UNION SELECT nationkey, 'insert', %s, 1 FROM nation WHERE nationkey >= 5 AND nationkey < 10 ".formatted(snapshotAfterInsert, snapshotAfterDropColumn));

            assertQuery(
                    "SELECT nationkey, comment, _change_type, _change_version_id, _change_ordinal " +
                            "FROM TABLE(system.table_changes(CURRENT_SCHEMA, '%s', %s, %s))".formatted(table.getName(), initialSnapshot, snapshotAfterAddColumn),
                    ("SELECT nationkey, NULL, 'insert', %s, 0 FROM nation WHERE nationkey < 5 " +
                            "UNION SELECT nationkey, NULL, 'insert', %s, 1 FROM nation WHERE nationkey >= 5 AND nationkey < 10 " +
                            "UNION SELECT nationkey, comment, 'insert', %s, 2 FROM nation WHERE nationkey >= 10 AND nationkey < 15").formatted(snapshotAfterInsert, snapshotAfterDropColumn, snapshotAfterAddColumn));

            assertQuery(
                    "SELECT nationkey, comment, name, _change_type, _change_version_id, _change_ordinal " +
                            "FROM TABLE(system.table_changes(CURRENT_SCHEMA, '%s', %s, %s))".formatted(table.getName(), initialSnapshot, snapshotAfterReaddingNameColumn),
                    ("SELECT nationkey, NULL, NULL, 'insert', %s, 0 FROM nation WHERE nationkey < 5 " +
                            "UNION SELECT nationkey, NULL, NULL, 'insert', %s, 1 FROM nation WHERE nationkey >= 5 AND nationkey < 10 " +
                            "UNION SELECT nationkey, comment, NULL, 'insert', %s, 2 FROM nation WHERE nationkey >= 10 AND nationkey < 15" +
                            "UNION SELECT nationkey, comment, name, 'insert', %s, 3 FROM nation WHERE nationkey >= 15").formatted(snapshotAfterInsert, snapshotAfterDropColumn, snapshotAfterAddColumn, snapshotAfterReaddingNameColumn));
        }
    }

    @Test
    public void testTableChangesFunctionInvalidArguments()
    {
        assertQueryFails(
                "SELECT * FROM TABLE(system.table_changes(start_snapshot_id => 1, end_snapshot_id => 2))",
                ".*: Missing argument: SCHEMA_NAME");
        assertQueryFails(
                "SELECT * FROM TABLE(system.table_changes(schema_name => 'tpch', start_snapshot_id => 1, end_snapshot_id => 2))",
                ".* Missing argument: TABLE_NAME");
    }

    @Test
    public void testIdentityPartitionFilterMissing()
    {
        String tableName = "test_partition_" + randomNameSuffix();

        Session session = withPartitionFilterRequired(getSession());

        assertUpdate(session, "CREATE TABLE " + tableName + " (id integer, a varchar, b varchar, ds varchar) WITH (partitioning = ARRAY['ds'])");
        assertUpdate(session, "INSERT INTO " + tableName + " (id, a, ds) VALUES (1, 'a', 'a')", 1);
        assertQueryFails(session, "SELECT id FROM " + tableName + " WHERE ds IS NOT null OR true", "Filter required for tpch\\." + tableName + " on at least one of the partition columns: ds");
        assertUpdate(session, "DROP TABLE " + tableName);
    }

    @Test
    public void testBucketPartitionFilterMissing()
    {
        String tableName = "test_partition_" + randomNameSuffix();

        Session session = withPartitionFilterRequired(getSession());

        assertUpdate(session, "CREATE TABLE " + tableName + " (id integer, a varchar, b varchar, ds varchar) WITH (partitioning = ARRAY['bucket(ds, 16)'])");
        assertUpdate(session, "INSERT INTO " + tableName + " (id, a, ds) VALUES (1, 'a', 'a')", 1);
        assertQueryFails(session, "SELECT id FROM " + tableName + " WHERE ds IS NOT null OR true", "Filter required for tpch\\." + tableName + " on at least one of the partition columns: ds");
        assertUpdate(session, "DROP TABLE " + tableName);
    }

    @Test
    public void testIdentityPartitionFilterIncluded()
    {
        String tableName = "test_partition_" + randomNameSuffix();

        Session session = withPartitionFilterRequired(getSession());

        assertUpdate(session, "CREATE TABLE " + tableName + " (id integer, a varchar, b varchar, ds varchar) WITH (partitioning = ARRAY['ds'])");
        assertUpdate(session, "INSERT INTO " + tableName + " (id, a, ds) VALUES (1, 'a', 'a')", 1);
        String query = "SELECT id FROM " + tableName + " WHERE ds = 'a'";
        assertQuery(session, query, "VALUES 1");
        assertUpdate(session, "DROP TABLE " + tableName);
    }

    @Test
    public void testBucketedSelect()
    {
        try {
            // table is partitioned on (key1), (key2), or (key1, key2)
            assertUpdate(
                    "CREATE TABLE test_bucketed_select WITH (partitioning = ARRAY['bucket(key1, 13)', 'bucket(key2, 17)']) AS SELECT orderkey key1, custkey key2, comment value1 FROM orders",
                    15000);
            Session planWithTableNodePartitioning = Session.builder(getSession())
                    .setCatalogSessionProperty("iceberg", BUCKET_EXECUTION_ENABLED, "true")
                    .build();
            Session planWithoutTableNodePartitioning = Session.builder(getSession())
                    .setCatalogSessionProperty("iceberg", BUCKET_EXECUTION_ENABLED, "false")
                    .build();

            // a basic scan should not use a partitioned read as it is not helpful to the query
            @Language("SQL") String query = "SELECT value1 FROM test_bucketed_select WHERE key1 < 10";
            @Language("SQL") String expectedQuery = "SELECT comment FROM orders WHERE orderkey < 10";
            assertQuery(planWithTableNodePartitioning, query, expectedQuery, assertNoReadPartitioning("key1", "key2"));

            // aggregation on key1, key2, or (key1, key2) should not require a remote exchange
            query = "SELECT count(value1) FROM test_bucketed_select GROUP BY key1";
            expectedQuery = "SELECT count(comment) FROM orders GROUP BY orderkey";
            assertQuery(planWithTableNodePartitioning, query, expectedQuery, assertRemoteExchangesCount(0));
            assertQuery(planWithoutTableNodePartitioning, query, expectedQuery, assertRemoteExchangesCount(1));

            query = "SELECT count(value1) FROM test_bucketed_select GROUP BY key2";
            expectedQuery = "SELECT count(comment) FROM orders GROUP BY custkey";
            assertQuery(planWithTableNodePartitioning, query, expectedQuery, assertRemoteExchangesCount(0));
            assertQuery(planWithoutTableNodePartitioning, query, expectedQuery, assertRemoteExchangesCount(1));

            query = "SELECT count(value1) FROM test_bucketed_select GROUP BY key2, key1";
            expectedQuery = "SELECT count(comment) FROM orders GROUP BY custkey, orderkey";
            assertQuery(planWithTableNodePartitioning, query, expectedQuery, assertRemoteExchangesCount(0));
            assertQuery(planWithoutTableNodePartitioning, query, expectedQuery, assertRemoteExchangesCount(1));

            // join on key1, key2, or (key1, key2) should not require a remote exchange
            query = "SELECT key1 FROM test_bucketed_select JOIN test_bucketed_select USING (key1)";
            expectedQuery = "SELECT a.orderkey FROM orders a JOIN orders USING (orderkey)";
            assertQuery(planWithTableNodePartitioning, query, expectedQuery, assertRemoteExchangesCount(0));
            assertQuery(planWithoutTableNodePartitioning, query, expectedQuery, assertRemoteExchangesCount(2));

            query = "SELECT key2 FROM test_bucketed_select JOIN test_bucketed_select USING (key2)";
            expectedQuery = "SELECT a.custkey FROM orders a JOIN orders USING (custkey)";
            assertQuery(planWithTableNodePartitioning, query, expectedQuery, assertRemoteExchangesCount(0));
            assertQuery(planWithoutTableNodePartitioning, query, expectedQuery, assertRemoteExchangesCount(2));

            query = "SELECT key2, key1 FROM test_bucketed_select JOIN test_bucketed_select USING (key2, key1)";
            expectedQuery = "SELECT a.custkey, a.orderkey FROM orders a JOIN orders USING (custkey, orderkey)";
            assertQuery(planWithTableNodePartitioning, query, expectedQuery, assertRemoteExchangesCount(0));
            assertQuery(planWithoutTableNodePartitioning, query, expectedQuery, assertRemoteExchangesCount(2));

            query = "SELECT a.key2, b.key1 FROM test_bucketed_select a JOIN test_bucketed_select b on a.key1 = b.key2";
            expectedQuery = "SELECT a.custkey, b.orderkey FROM orders a JOIN orders b on a.orderkey = b.custkey";
            assertQuery(planWithTableNodePartitioning, query, expectedQuery, assertRemoteExchangesCount(1));
            assertQuery(planWithoutTableNodePartitioning, query, expectedQuery, assertRemoteExchangesCount(2));

            // optimize should not require a remote exchange between the scan and the execute nodes
            query = "ALTER TABLE test_bucketed_select EXECUTE OPTIMIZE";
            assertUpdate(planWithTableNodePartitioning, query, assertRemoteExchangesCount(1));
            assertUpdate(planWithoutTableNodePartitioning, query, assertRemoteExchangesCount(2));
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS test_bucketed_select");
        }
    }

    @Test
    public void testBucketedJoinOnDecimal()
    {
        try (TestTable table = newTrinoTable(
                "test_bucketed_join_decimal_",
                "WITH (partitioning = ARRAY['bucket(short_key, 13)', 'bucket(long_key, 17)']) AS " +
                        "SELECT CAST(orderkey AS decimal(18, 0)) short_key, CAST(orderkey AS decimal(38, 0)) long_key FROM tpch.tiny.orders")) {
            Session session = Session.builder(getSession())
                    .setSystemProperty(JOIN_DISTRIBUTION_TYPE, "PARTITIONED")
                    .setCatalogSessionProperty(ICEBERG_CATALOG, BUCKET_EXECUTION_ENABLED, "true")
                    .build();
            assertQuery(
                    session,
                    "SELECT count(*) FROM " + table.getName() + " JOIN (SELECT CAST(orderkey AS decimal(18, 0)) short_key FROM tpch.tiny.lineitem) USING (short_key)",
                    "VALUES 60175");
            assertQuery(
                    session,
                    "SELECT count(*) FROM " + table.getName() + " JOIN (SELECT CAST(orderkey AS decimal(38, 0)) long_key FROM tpch.tiny.lineitem) USING (long_key)",
                    "VALUES 60175");
        }
    }

    @Test
    public void testBucketPartitionFilterIncluded()
    {
        String tableName = "test_partition_" + randomNameSuffix();

        Session session = withPartitionFilterRequired(getSession());

        assertUpdate(session, "CREATE TABLE " + tableName + " (id integer, a varchar, b varchar, ds varchar) WITH (partitioning = ARRAY['bucket(ds, 16)'])");
        assertUpdate(session, "INSERT INTO " + tableName + " (id, a, ds) VALUES (1, 'a', 'a'), (2, 'b', 'b')", 2);
        String query = "SELECT id FROM " + tableName + " WHERE ds = 'a'";
        assertQuery(session, query, "VALUES 1");
        assertUpdate(session, "DROP TABLE " + tableName);
    }

    @Test
    public void testMultiPartitionedTableFilterIncluded()
    {
        String tableName = "test_partition_" + randomNameSuffix();

        Session session = withPartitionFilterRequired(getSession());

        assertUpdate(session, "CREATE TABLE " + tableName + " (id integer, a varchar, b varchar, ds varchar) WITH (partitioning = ARRAY['id', 'bucket(ds, 16)'])");
        assertUpdate(session, "INSERT INTO " + tableName + " (id, a, ds) VALUES (1, 'a', 'a'), (2, 'b', 'b')", 2);
        // include predicate only on 'id', not on 'ds'
        String query = "SELECT id, ds FROM " + tableName + " WHERE id = 2";
        assertQuery(session, query, "VALUES (2, 'b')");
        assertUpdate(session, "DROP TABLE " + tableName);
    }

    @Test
    public void testIdentityPartitionIsNotNullFilter()
    {
        String tableName = "test_partition_" + randomNameSuffix();

        Session session = withPartitionFilterRequired(getSession());

        assertUpdate(session, "CREATE TABLE " + tableName + " (id integer, a varchar, b varchar, ds varchar) WITH (partitioning = ARRAY['ds'])");
        assertUpdate(session, "INSERT INTO " + tableName + " (id, a, ds) VALUES (1, 'a', 'a')", 1);
        assertQuery(session, "SELECT id FROM " + tableName + " WHERE ds IS NOT null", "VALUES 1");
        assertUpdate(session, "DROP TABLE " + tableName);
    }

    @Test
    public void testJoinPartitionFilterIncluded()
    {
        String tableName1 = "test_partition_" + randomNameSuffix();
        String tableName2 = "test_partition_" + randomNameSuffix();

        Session session = withPartitionFilterRequired(getSession());

        assertUpdate(session, "CREATE TABLE " + tableName1 + " (id integer, a varchar, b varchar, ds varchar) WITH (partitioning = ARRAY['ds'])");
        assertUpdate(session, "INSERT INTO " + tableName1 + " (id, a, ds) VALUES (1, 'a', 'a')", 1);
        assertUpdate(session, "CREATE TABLE " + tableName2 + " (id integer, a varchar, b varchar, ds varchar) WITH (partitioning = ARRAY['ds'])");
        assertUpdate(session, "INSERT INTO " + tableName2 + " (id, a, ds) VALUES (1, 'a', 'a')", 1);
        assertQuery(session, "SELECT a.id, b.id FROM " + tableName1 + " a JOIN " + tableName2 + " b ON (a.ds = b.ds) WHERE a.ds = 'a'", "VALUES (1, 1)");
        assertUpdate(session, "DROP TABLE " + tableName1);
        assertUpdate(session, "DROP TABLE " + tableName2);
    }

    @Test
    public void testJoinWithMissingPartitionFilter()
    {
        String tableName1 = "test_partition_" + randomNameSuffix();
        String tableName2 = "test_partition_" + randomNameSuffix();

        Session session = withPartitionFilterRequired(getSession());

        assertUpdate(session, "CREATE TABLE " + tableName1 + " (id integer, a varchar, b varchar, ds varchar) WITH (partitioning = ARRAY['ds'])");
        assertUpdate(session, "INSERT INTO " + tableName1 + " (id, a, ds) VALUES (1, 'a', 'a')", 1);
        assertUpdate(session, "CREATE TABLE " + tableName2 + " (id integer, a varchar, b varchar, ds varchar) WITH (partitioning = ARRAY['ds'])");
        assertUpdate(session, "INSERT INTO " + tableName2 + " (id, a, ds) VALUES (1, 'a', 'a')", 1);
        assertQueryFails(session, "SELECT a.id, b.id FROM " + tableName1 + " a JOIN " + tableName2 + " b ON (a.id = b.id) WHERE a.ds = 'a'", "Filter required for tpch\\." + tableName2 + " on at least one of the partition columns: ds");
        assertUpdate(session, "DROP TABLE " + tableName1);
        assertUpdate(session, "DROP TABLE " + tableName2);
    }

    @Test
    public void testJoinWithPartitionFilterOnPartitionedTable()
    {
        String tableName1 = "test_partition_" + randomNameSuffix();
        String tableName2 = "test_partition_" + randomNameSuffix();

        Session session = withPartitionFilterRequired(getSession());

        assertUpdate(session, "CREATE TABLE " + tableName1 + " (id integer, a varchar, b varchar, ds varchar) WITH (partitioning = ARRAY['ds'])");
        assertUpdate(session, "INSERT INTO " + tableName1 + " (id, a, ds) VALUES (1, 'a', 'a')", 1);
        assertUpdate(session, "CREATE TABLE " + tableName2 + " (id integer, a varchar, b varchar, ds varchar)");
        assertUpdate(session, "INSERT INTO " + tableName2 + " (id, a, ds) VALUES (1, 'a', 'a')", 1);
        assertQuery(session, "SELECT a.id, b.id FROM " + tableName1 + " a JOIN " + tableName2 + " b ON (a.id = b.id) WHERE a.ds = 'a'", "VALUES (1, 1)");
        assertUpdate(session, "DROP TABLE " + tableName1);
        assertUpdate(session, "DROP TABLE " + tableName2);
    }

    @Test
    public void testPartitionPredicateWithCasting()
    {
        String tableName = "test_partition_" + randomNameSuffix();

        Session session = withPartitionFilterRequired(getSession());

        assertUpdate(session, "CREATE TABLE " + tableName + " (id integer, a varchar, b varchar, ds varchar) WITH (partitioning = ARRAY['ds'])");
        assertUpdate(session, "INSERT INTO " + tableName + " (id, a, ds) VALUES (1, '1', '1')", 1);
        String query = "SELECT id FROM " + tableName + " WHERE cast(ds as integer) = 1";
        assertQuery(session, query, "VALUES 1");
        assertUpdate(session, "DROP TABLE " + tableName);
    }

    @Test
    public void testNestedQueryWithInnerPartitionPredicate()
    {
        String tableName = "test_partition_" + randomNameSuffix();

        Session session = withPartitionFilterRequired(getSession());

        assertUpdate(session, "CREATE TABLE " + tableName + " (id integer, a varchar, b varchar, ds varchar) WITH (partitioning = ARRAY['ds'])");
        assertUpdate(session, "INSERT INTO " + tableName + " (id, a, ds) VALUES (1, '1', '1')", 1);
        String query = "SELECT id FROM (SELECT * FROM " + tableName + " WHERE cast(ds as integer) = 1) WHERE cast(a as integer) = 1";
        assertQuery(session, query, "VALUES 1");
        assertUpdate(session, "DROP TABLE " + tableName + "");
    }

    @Test
    public void testPredicateOnNonPartitionColumn()
    {
        String tableName = "test_partition_" + randomNameSuffix();

        Session session = withPartitionFilterRequired(getSession());

        assertUpdate(session, "CREATE TABLE " + tableName + " (id integer, a varchar, b varchar, ds varchar) WITH (partitioning = ARRAY['ds'])");
        assertUpdate(session, "INSERT INTO " + tableName + " (id, a, ds) VALUES (1, '1', '1')", 1);
        String query = "SELECT id FROM " + tableName + " WHERE cast(b as integer) = 1";
        assertQueryFails(session, query, "Filter required for tpch\\." + tableName + " on at least one of the partition columns: ds");
        assertUpdate(session, "DROP TABLE " + tableName);
    }

    @Test
    public void testNonSelectStatementsWithPartitionFilterRequired()
    {
        String tableName1 = "test_partition_" + randomNameSuffix();
        String tableName2 = "test_partition_" + randomNameSuffix();

        Session session = withPartitionFilterRequired(getSession());

        assertUpdate(session, "CREATE TABLE " + tableName1 + " (id integer, a varchar, b varchar, ds varchar) WITH (partitioning = ARRAY['ds'])");
        assertUpdate(session, "CREATE TABLE " + tableName2 + " (id integer, a varchar, b varchar, ds varchar) WITH (partitioning = ARRAY['ds'])");
        assertUpdate(session, "INSERT INTO " + tableName1 + " (id, a, ds) VALUES (1, '1', '1'), (2, '2', '2')", 2);
        assertUpdate(session, "INSERT INTO " + tableName2 + " (id, a, ds) VALUES (1, '1', '1'), (3, '3', '3')", 2);

        // These non-SELECT statements fail without a partition filter
        String errorMessage = "Filter required for tpch\\." + tableName1 + " on at least one of the partition columns: ds";
        assertQueryFails(session, "ALTER TABLE " + tableName1 + " EXECUTE optimize", errorMessage);
        assertQueryFails(session, "UPDATE " + tableName1 + " SET a = 'New'", errorMessage);
        assertQueryFails(session, "MERGE INTO " + tableName1 + " AS a USING " + tableName2 + " AS b ON (a.ds = b.ds) WHEN MATCHED THEN UPDATE SET a = 'New'", errorMessage);
        assertQueryFails(session, "DELETE FROM " + tableName1 + " WHERE a = '1'", errorMessage);

        // Adding partition filters to each solves the problem
        assertQuerySucceeds(session, "ALTER TABLE " + tableName1 + " EXECUTE optimize WHERE ds in ('2', '4')");
        assertQuerySucceeds(session, "UPDATE " + tableName1 + " SET a = 'New' WHERE ds = '2'");
        assertQuerySucceeds(session, "MERGE INTO " + tableName1 + " AS a USING (SELECT * FROM " + tableName2 + " WHERE ds = '1') AS b ON (a.ds = b.ds) WHEN MATCHED THEN UPDATE SET a = 'New'");
        assertQuerySucceeds(session, "DELETE FROM " + tableName1 + " WHERE ds = '1'");

        // Analyze should always succeed, since currently it cannot take a partition argument like Hive
        assertQuerySucceeds(session, "ANALYZE " + tableName1);
        assertQuerySucceeds(session, "ANALYZE " + tableName2 + " WITH (columns = ARRAY['id', 'a'])");

        assertUpdate(session, "DROP TABLE " + tableName1);
        assertUpdate(session, "DROP TABLE " + tableName2);
    }

    @Test
    public void testPartitionFilterRequiredSchemas()
    {
        String schemaName = "test_unenforced_schema_" + randomNameSuffix();
        String tableName = "test_partition_" + randomNameSuffix();

        Session session = Session.builder(withPartitionFilterRequired(getSession()))
                .setCatalogSessionProperty("iceberg", "query_partition_filter_required_schemas", "[\"tpch\"]")
                .build();

        assertUpdate(session, "CREATE SCHEMA " + schemaName);
        assertUpdate(session, format("CREATE TABLE %s.%s (id, a, ds) WITH (partitioning = ARRAY['ds']) AS SELECT 1, '1', '1'", schemaName, tableName), 1);
        assertUpdate(session, "CREATE TABLE " + tableName + " (id, a, ds) WITH (partitioning = ARRAY['ds']) AS SELECT 1, '1', '1'", 1);

        String enforcedQuery = "SELECT id FROM tpch." + tableName + " WHERE a = '1'";
        assertQueryFails(session, enforcedQuery, "Filter required for tpch\\." + tableName + " on at least one of the partition columns: ds");

        String unenforcedQuery = format("SELECT id FROM %s.%s WHERE a = '1'", schemaName, tableName);
        assertQuerySucceeds(session, unenforcedQuery);

        assertUpdate(session, "DROP TABLE " + tableName);
        assertUpdate(session, "DROP SCHEMA " + schemaName + " CASCADE");
    }

    @Test
    public void testIgnorePartitionFilterRequiredSchemas()
    {
        String tableName = "test_partition_" + randomNameSuffix();

        Session session = Session.builder(getSession())
                .setCatalogSessionProperty("iceberg", "query_partition_filter_required_schemas", "[\"tpch\"]")
                .build();
        assertUpdate(session, "CREATE TABLE " + tableName + " (id, a, ds) WITH (partitioning = ARRAY['ds']) AS SELECT 1, '1', '1'", 1);
        assertQuerySucceeds(session, "SELECT id FROM " + tableName + " WHERE a = '1'");
        assertUpdate(session, "DROP TABLE " + tableName);
    }

    private static Session withPartitionFilterRequired(Session session)
    {
        return Session.builder(session)
                .setCatalogSessionProperty("iceberg", "query_partition_filter_required", "true")
                .build();
    }

    @Test
    public void testUuidDynamicFilter()
    {
        String catalog = getSession().getCatalog().orElseThrow();
        try (TestTable dataTable = newTrinoTable("data_table", "(value uuid)");
                TestTable filteringTable = newTrinoTable("filtering_table", "(filtering_value uuid)")) {
            assertUpdate("INSERT INTO " + dataTable.getName() + " VALUES UUID 'f73894f0-5447-41c5-a727-436d04c7f8ab', UUID '4f676658-67c9-4e80-83be-ec75f0b9d0c9'", 2);
            assertUpdate("INSERT INTO " + filteringTable.getName() + " VALUES UUID 'f73894f0-5447-41c5-a727-436d04c7f8ab'", 1);

            assertThat(query(
                    Session.builder(getSession())
                            .setCatalogSessionProperty(catalog, DYNAMIC_FILTERING_WAIT_TIMEOUT, "10s")
                            .build(),
                    "SELECT value FROM " + dataTable.getName() + " WHERE EXISTS (SELECT 1 FROM " + filteringTable.getName() + " WHERE filtering_value = value)"))
                    .matches("VALUES UUID 'f73894f0-5447-41c5-a727-436d04c7f8ab'");
        }
    }

    @Test
    public void testDynamicFilterWithExplicitPartitionFilter()
    {
        String catalog = getSession().getCatalog().orElseThrow();
        try (TestTable salesTable = newTrinoTable("sales_table", "(date date, receipt_id varchar, amount decimal(10,2)) with (partitioning=array['date'])");
                TestTable dimensionTable = newTrinoTable("dimension_table", "(date date, following_holiday boolean, year int)")) {
            assertUpdate(
                    """
                    INSERT INTO %s
                    VALUES
                        (DATE '2023-01-01' , false, 2023),
                        (DATE '2023-01-02' , true, 2023),
                        (DATE '2023-01-03' , false, 2023)""".formatted(dimensionTable.getName()),
                    3);
            assertUpdate(
                    """
                    INSERT INTO %s
                    VALUES
                        (DATE '2023-01-02' , '#2023#1', DECIMAL '122.12'),
                        (DATE '2023-01-02' , '#2023#2', DECIMAL '124.12'),
                        (DATE '2023-01-02' , '#2023#3', DECIMAL '99.99'),
                        (DATE '2023-01-02' , '#2023#4', DECIMAL '95.12'),
                        (DATE '2023-01-03' , '#2023#5', DECIMAL '199.12'),
                        (DATE '2023-01-04' , '#2023#6', DECIMAL '99.55'),
                        (DATE '2023-01-05' , '#2023#7', DECIMAL '50.11'),
                        (DATE '2023-01-05' , '#2023#8', DECIMAL '60.20'),
                        (DATE '2023-01-05' , '#2023#9', DECIMAL '70.75'),
                        (DATE '2023-01-05' , '#2023#10', DECIMAL '80.12')""".formatted(salesTable.getName()),
                    10);

            String selectQuery =
                    """
                    SELECT receipt_id
                    FROM %s s
                    JOIN %s d
                        ON  s.date = d.date
                    WHERE
                        d.following_holiday = true AND
                        d.date BETWEEN DATE '2023-01-01' AND DATE '2024-01-01'""".formatted(salesTable.getName(), dimensionTable.getName());
            MaterializedResultWithPlan result = getDistributedQueryRunner().executeWithPlan(
                    Session.builder(getSession())
                            .setCatalogSessionProperty(catalog, DYNAMIC_FILTERING_WAIT_TIMEOUT, "10s")
                            .build(),
                    selectQuery);
            MaterializedResult expected = computeActual(
                    Session.builder(getSession())
                            .setSystemProperty(ENABLE_DYNAMIC_FILTERING, "false")
                            .build(),
                    selectQuery);
            assertEqualsIgnoreOrder(result.result(), expected);

            DynamicFilterService.DynamicFiltersStats dynamicFiltersStats = getDistributedQueryRunner().getCoordinator()
                    .getQueryManager()
                    .getFullQueryInfo(result.queryId())
                    .getQueryStats()
                    .getDynamicFiltersStats();
            // The dynamic filter reduces the range specified for the partition column `date` from `date :: [[2023-01-01, 2024-01-01]]` to `date :: {[2023-01-02]}`
            assertThat(dynamicFiltersStats.getTotalDynamicFilters()).isEqualTo(1L);
            assertThat(dynamicFiltersStats.getLazyDynamicFilters()).isEqualTo(1L);
            assertThat(dynamicFiltersStats.getReplicatedDynamicFilters()).isEqualTo(0L);
            assertThat(dynamicFiltersStats.getDynamicFiltersCompleted()).isEqualTo(1L);
        }
    }

    @Override
    protected void verifyTableNameLengthFailurePermissible(Throwable e)
    {
        assertThat(e).hasMessageMatching(".*Table name must be shorter than or equal to '128' characters but got .*");
    }

    @Test
    public void testTypeCoercionOnCreateTableAsSelect()
    {
        testTypeCoercionOnCreateTableAsSelect(true);
    }

    @Test
    public void testTypeCoercionOnCreateTableAsSelectWithNoData()
    {
        testTypeCoercionOnCreateTableAsSelect(false);
    }

    private void testTypeCoercionOnCreateTableAsSelect(boolean withData)
    {
        List<TypeCoercionTestSetup> setups = typeCoercionOnCreateTableAsSelectProvider();
        String selectItems = IntStream.range(0, setups.size())
                .mapToObj(i -> format("%s c%d", setups.get(i).sourceValueLiteral(), i))
                .collect(joining(", "));
        try (TestTable testTable = newTrinoTable(
                "test_coercion_show_create_table",
                "AS SELECT " + selectItems + (withData ? "" : " WITH NO DATA"))) {
            assertColumnTypes(testTable.getName(), setups);
            if (withData) {
                MaterializedRow actualRow = getOnlyElement(computeActual("SELECT * FROM " + testTable.getName()).getMaterializedRows());
                MaterializedRow expectedRow = getOnlyElement(computeActual("SELECT " + setups.stream()
                        .map(TypeCoercionTestSetup::newValueLiteral)
                        .collect(joining(", "))).getMaterializedRows());
                assertThat(actualRow.getFieldCount()).isEqualTo(setups.size());
                assertSoftly(softly -> {
                    for (int i = 0; i < setups.size(); i++) {
                        TypeCoercionTestSetup setup = setups.get(i);
                        softly.assertThat(actualRow.getField(i))
                                .as("source value: %s, new type: %s, new value: %s", setup.sourceValueLiteral(), setup.newColumnType(), setup.newValueLiteral())
                                .isEqualTo(expectedRow.getField(i));
                    }
                });
            }
        }
    }

    private void assertColumnTypes(String tableName, List<TypeCoercionTestSetup> setups)
    {
        Map<String, String> actualTypes = computeActual("DESCRIBE " + tableName).getMaterializedRows().stream()
                .collect(toImmutableMap(row -> (String) row.getField(0), row -> (String) row.getField(1)));
        assertThat(actualTypes).hasSize(setups.size());
        assertSoftly(softly -> {
            for (int i = 0; i < setups.size(); i++) {
                TypeCoercionTestSetup setup = setups.get(i);
                softly.assertThat(actualTypes.get("c" + i))
                        .as("source value: %s, new type: %s", setup.sourceValueLiteral(), setup.newColumnType())
                        .isEqualTo(setup.newColumnType());
            }
        });
    }

    private List<TypeCoercionTestSetup> typeCoercionOnCreateTableAsSelectProvider()
    {
        return typeCoercionOnCreateTableAsSelectData().stream()
                .map(this::filterTypeCoercionOnCreateTableAsSelectProvider)
                .flatMap(Optional::stream)
                .collect(toList());
    }

    protected Optional<TypeCoercionTestSetup> filterTypeCoercionOnCreateTableAsSelectProvider(TypeCoercionTestSetup setup)
    {
        if (formatVersion >= 3 &&
                setup.newColumnType().equals("timestamp(6)") &&
                setup.sourceValueLiteral().startsWith("TIMESTAMP '")) {
            String timestampLiteral = setup.sourceValueLiteral().substring("TIMESTAMP '".length(), setup.sourceValueLiteral().length() - 1);
            int fractionSeparator = timestampLiteral.indexOf('.');
            if (fractionSeparator >= 0) {
                String fractionalSeconds = timestampLiteral.substring(fractionSeparator + 1);
                if (fractionalSeconds.length() > 6) {
                    return Optional.of(new TypeCoercionTestSetup(
                            setup.sourceValueLiteral(),
                            "timestamp(9)",
                            toTimestampNanosLiteral(timestampLiteral)));
                }
            }
        }

        return Optional.of(setup);
    }

    private static String toTimestampNanosLiteral(String timestampLiteral)
    {
        int fractionSeparator = timestampLiteral.indexOf('.');
        String wholeSeconds = timestampLiteral.substring(0, fractionSeparator);
        String fractionalSeconds = timestampLiteral.substring(fractionSeparator + 1);

        long nanos = new BigDecimal("0." + fractionalSeconds)
                .movePointRight(9)
                .setScale(0, HALF_UP)
                .longValueExact();

        LocalDateTime timestamp = LocalDateTime.parse(wholeSeconds, SQL_TIMESTAMP_FORMATTER);
        if (nanos == 1_000_000_000L) {
            timestamp = timestamp.plusSeconds(1);
            nanos = 0;
        }

        return "TIMESTAMP '%s.%09d'".formatted(timestamp.format(SQL_TIMESTAMP_FORMATTER), nanos);
    }

    private List<TypeCoercionTestSetup> typeCoercionOnCreateTableAsSelectData()
    {
        return ImmutableList.<TypeCoercionTestSetup>builder()
                .add(new TypeCoercionTestSetup("TINYINT '127'", "integer", "INTEGER '127'"))
                .add(new TypeCoercionTestSetup("SMALLINT '32767'", "integer", "INTEGER '32767'"))
                .add(new TypeCoercionTestSetup("TIMESTAMP '1970-01-01 00:00:00'", "timestamp(6)", "TIMESTAMP '1970-01-01 00:00:00.000000'"))
                .add(new TypeCoercionTestSetup("TIMESTAMP '1970-01-01 00:00:00.9'", "timestamp(6)", "TIMESTAMP '1970-01-01 00:00:00.900000'"))
                .add(new TypeCoercionTestSetup("TIMESTAMP '1970-01-01 00:00:00.56'", "timestamp(6)", "TIMESTAMP '1970-01-01 00:00:00.560000'"))
                .add(new TypeCoercionTestSetup("TIMESTAMP '1970-01-01 00:00:00.123'", "timestamp(6)", "TIMESTAMP '1970-01-01 00:00:00.123000'"))
                .add(new TypeCoercionTestSetup("TIMESTAMP '1970-01-01 00:00:00.4896'", "timestamp(6)", "TIMESTAMP '1970-01-01 00:00:00.489600'"))
                .add(new TypeCoercionTestSetup("TIMESTAMP '1970-01-01 00:00:00.89356'", "timestamp(6)", "TIMESTAMP '1970-01-01 00:00:00.893560'"))
                .add(new TypeCoercionTestSetup("TIMESTAMP '1970-01-01 00:00:00.123000'", "timestamp(6)", "TIMESTAMP '1970-01-01 00:00:00.123000'"))
                .add(new TypeCoercionTestSetup("TIMESTAMP '1970-01-01 00:00:00.999'", "timestamp(6)", "TIMESTAMP '1970-01-01 00:00:00.999000'"))
                .add(new TypeCoercionTestSetup("TIMESTAMP '1970-01-01 00:00:00.123456'", "timestamp(6)", "TIMESTAMP '1970-01-01 00:00:00.123456'"))
                .add(new TypeCoercionTestSetup("TIMESTAMP '2020-09-27 12:34:56.1'", "timestamp(6)", "TIMESTAMP '2020-09-27 12:34:56.100000'"))
                .add(new TypeCoercionTestSetup("TIMESTAMP '2020-09-27 12:34:56.9'", "timestamp(6)", "TIMESTAMP '2020-09-27 12:34:56.900000'"))
                .add(new TypeCoercionTestSetup("TIMESTAMP '2020-09-27 12:34:56.123'", "timestamp(6)", "TIMESTAMP '2020-09-27 12:34:56.123000'"))
                .add(new TypeCoercionTestSetup("TIMESTAMP '2020-09-27 12:34:56.123000'", "timestamp(6)", "TIMESTAMP '2020-09-27 12:34:56.123000'"))
                .add(new TypeCoercionTestSetup("TIMESTAMP '2020-09-27 12:34:56.999'", "timestamp(6)", "TIMESTAMP '2020-09-27 12:34:56.999000'"))
                .add(new TypeCoercionTestSetup("TIMESTAMP '2020-09-27 12:34:56.123456'", "timestamp(6)", "TIMESTAMP '2020-09-27 12:34:56.123456'"))
                .add(new TypeCoercionTestSetup("TIMESTAMP '1970-01-01 00:00:00.1234561'", "timestamp(6)", "TIMESTAMP '1970-01-01 00:00:00.123456'"))
                .add(new TypeCoercionTestSetup("TIMESTAMP '1970-01-01 00:00:00.123456499'", "timestamp(6)", "TIMESTAMP '1970-01-01 00:00:00.123456'"))
                .add(new TypeCoercionTestSetup("TIMESTAMP '1970-01-01 00:00:00.123456499999'", "timestamp(6)", "TIMESTAMP '1970-01-01 00:00:00.123456'"))
                .add(new TypeCoercionTestSetup("TIMESTAMP '1970-01-01 00:00:00.1234565'", "timestamp(6)", "TIMESTAMP '1970-01-01 00:00:00.123457'"))
                .add(new TypeCoercionTestSetup("TIMESTAMP '1970-01-01 00:00:00.111222333444'", "timestamp(6)", "TIMESTAMP '1970-01-01 00:00:00.111222'"))
                .add(new TypeCoercionTestSetup("TIMESTAMP '1970-01-01 00:00:00.9999995'", "timestamp(6)", "TIMESTAMP '1970-01-01 00:00:01.000000'"))
                .add(new TypeCoercionTestSetup("TIMESTAMP '1970-01-01 23:59:59.9999995'", "timestamp(6)", "TIMESTAMP '1970-01-02 00:00:00.000000'"))
                .add(new TypeCoercionTestSetup("TIMESTAMP '1969-12-31 23:59:59.9999995'", "timestamp(6)", "TIMESTAMP '1970-01-01 00:00:00.000000'"))
                .add(new TypeCoercionTestSetup("TIMESTAMP '1969-12-31 23:59:59.999999499999'", "timestamp(6)", "TIMESTAMP '1969-12-31 23:59:59.999999'"))
                .add(new TypeCoercionTestSetup("TIMESTAMP '1969-12-31 23:59:59.9999994'", "timestamp(6)", "TIMESTAMP '1969-12-31 23:59:59.999999'"))
                .add(new TypeCoercionTestSetup("TIMESTAMP '1970-01-01 00:00:00.1234567891'", "timestamp(6)", "TIMESTAMP '1970-01-01 00:00:00.123457'"))
                .add(new TypeCoercionTestSetup("TIMESTAMP '1970-01-01 00:00:00.12345678949'", "timestamp(6)", "TIMESTAMP '1970-01-01 00:00:00.123457'"))
                .add(new TypeCoercionTestSetup("TIMESTAMP '1970-01-01 00:00:00.123456789499'", "timestamp(6)", "TIMESTAMP '1970-01-01 00:00:00.123457'"))
                .add(new TypeCoercionTestSetup("TIMESTAMP '1970-01-01 00:00:00.1234567895'", "timestamp(6)", "TIMESTAMP '1970-01-01 00:00:00.123457'"))
                .add(new TypeCoercionTestSetup("TIMESTAMP '1970-01-01 00:00:00.111222333444'", "timestamp(6)", "TIMESTAMP '1970-01-01 00:00:00.111222'"))
                .add(new TypeCoercionTestSetup("TIMESTAMP '1970-01-01 00:00:00.9999999995'", "timestamp(6)", "TIMESTAMP '1970-01-01 00:00:01.000000'"))
                .add(new TypeCoercionTestSetup("TIMESTAMP '1970-01-01 23:59:59.9999999995'", "timestamp(6)", "TIMESTAMP '1970-01-02 00:00:00.000000'"))
                .add(new TypeCoercionTestSetup("TIMESTAMP '1969-12-31 23:59:59.9999999995'", "timestamp(6)", "TIMESTAMP '1970-01-01 00:00:00.000000'"))
                .add(new TypeCoercionTestSetup("TIMESTAMP '1969-12-31 23:59:59.999999999499'", "timestamp(6)", "TIMESTAMP '1970-01-01 00:00:00.000000'"))
                .add(new TypeCoercionTestSetup("TIMESTAMP '1969-12-31 23:59:59.9999999994'", "timestamp(6)", "TIMESTAMP '1970-01-01 00:00:00.000000'"))
                .add(new TypeCoercionTestSetup("TIME '00:00:00'", "time(6)", "TIME '00:00:00.000000'"))
                .add(new TypeCoercionTestSetup("TIME '00:00:00.9'", "time(6)", "TIME '00:00:00.900000'"))
                .add(new TypeCoercionTestSetup("TIME '00:00:00.56'", "time(6)", "TIME '00:00:00.560000'"))
                .add(new TypeCoercionTestSetup("TIME '00:00:00.123'", "time(6)", "TIME '00:00:00.123000'"))
                .add(new TypeCoercionTestSetup("TIME '00:00:00.4896'", "time(6)", "TIME '00:00:00.489600'"))
                .add(new TypeCoercionTestSetup("TIME '00:00:00.89356'", "time(6)", "TIME '00:00:00.893560'"))
                .add(new TypeCoercionTestSetup("TIME '00:00:00.123000'", "time(6)", "TIME '00:00:00.123000'"))
                .add(new TypeCoercionTestSetup("TIME '00:00:00.999'", "time(6)", "TIME '00:00:00.999000'"))
                .add(new TypeCoercionTestSetup("TIME '00:00:00.123456'", "time(6)", "TIME '00:00:00.123456'"))
                .add(new TypeCoercionTestSetup("TIME '12:34:56.1'", "time(6)", "TIME '12:34:56.100000'"))
                .add(new TypeCoercionTestSetup("TIME '12:34:56.9'", "time(6)", "TIME '12:34:56.900000'"))
                .add(new TypeCoercionTestSetup("TIME '12:34:56.123'", "time(6)", "TIME '12:34:56.123000'"))
                .add(new TypeCoercionTestSetup("TIME '12:34:56.123000'", "time(6)", "TIME '12:34:56.123000'"))
                .add(new TypeCoercionTestSetup("TIME '12:34:56.999'", "time(6)", "TIME '12:34:56.999000'"))
                .add(new TypeCoercionTestSetup("TIME '12:34:56.123456'", "time(6)", "TIME '12:34:56.123456'"))
                .add(new TypeCoercionTestSetup("TIME '00:00:00.1234561'", "time(6)", "TIME '00:00:00.123456'"))
                .add(new TypeCoercionTestSetup("TIME '00:00:00.123456499'", "time(6)", "TIME '00:00:00.123456'"))
                .add(new TypeCoercionTestSetup("TIME '00:00:00.123456499999'", "time(6)", "TIME '00:00:00.123456'"))
                .add(new TypeCoercionTestSetup("TIME '00:00:00.1234565'", "time(6)", "TIME '00:00:00.123457'"))
                .add(new TypeCoercionTestSetup("TIME '00:00:00.111222333444'", "time(6)", "TIME '00:00:00.111222'"))
                .add(new TypeCoercionTestSetup("TIME '00:00:00.9999995'", "time(6)", "TIME '00:00:01.000000'"))
                .add(new TypeCoercionTestSetup("TIME '23:59:59.9999995'", "time(6)", "TIME '00:00:00.000000'"))
                .add(new TypeCoercionTestSetup("TIME '23:59:59.999999499999'", "time(6)", "TIME '23:59:59.999999'"))
                .add(new TypeCoercionTestSetup("TIME '23:59:59.9999994'", "time(6)", "TIME '23:59:59.999999'"))
                .add(new TypeCoercionTestSetup("CHAR 'A'", "varchar", "'A'"))
                .add(new TypeCoercionTestSetup("CHAR 'é'", "varchar", "'é'"))
                .add(new TypeCoercionTestSetup("CHAR 'A '", "varchar", "'A'"))
                .add(new TypeCoercionTestSetup("CHAR ' A'", "varchar", "' A'"))
                .add(new TypeCoercionTestSetup("CHAR 'ABc'", "varchar", "'ABc'"))
                .add(new TypeCoercionTestSetup("ARRAY[CHAR 'A']", "array(varchar)", "ARRAY['A']"))
                .add(new TypeCoercionTestSetup("ARRAY[ARRAY[CHAR 'nested']]", "array(array(varchar))", "ARRAY[ARRAY['nested']]"))
                .add(new TypeCoercionTestSetup("MAP(ARRAY[CHAR 'key'], ARRAY[CHAR 'value'])", "map(varchar, varchar)", "MAP(ARRAY['key'], ARRAY['value'])"))
                .add(new TypeCoercionTestSetup("MAP(ARRAY[CHAR 'key'], ARRAY[ARRAY[CHAR 'value']])", "map(varchar, array(varchar))", "MAP(ARRAY['key'], ARRAY[ARRAY['value']])"))
                // TODO Add test case for MAP type with ARRAY keys once https://github.com/trinodb/trino/issues/1146 is resolved
                .add(new TypeCoercionTestSetup("CAST(ROW('a') AS ROW(x CHAR))", "row(\"x\" varchar)", "CAST(ROW('a') AS ROW(x VARCHAR))"))
                .add(new TypeCoercionTestSetup("CAST(ROW(ROW('a')) AS ROW(x ROW(y CHAR)))", "row(\"x\" row(\"y\" varchar))", "CAST(ROW(ROW('a')) AS ROW(x ROW(y VARCHAR)))"))
                // tinyint -> integer
                .add(new TypeCoercionTestSetup("ARRAY[TINYINT '127']", "array(integer)", "ARRAY[127]"))
                .add(new TypeCoercionTestSetup("ARRAY[ARRAY[TINYINT '127']]", "array(array(integer))", "ARRAY[ARRAY[127]]"))
                .add(new TypeCoercionTestSetup("MAP(ARRAY[TINYINT '1'], ARRAY[TINYINT '10'])", "map(integer, integer)", "MAP(ARRAY[1], ARRAY[10])"))
                .add(new TypeCoercionTestSetup("MAP(ARRAY[TINYINT '1'], ARRAY[ARRAY[TINYINT '10']])", "map(integer, array(integer))", "MAP(ARRAY[1], ARRAY[ARRAY[10]])"))
                .add(new TypeCoercionTestSetup("CAST(ROW(127) AS ROW(x TINYINT))", "row(\"x\" integer)", "CAST(ROW(127) AS ROW(x INTEGER))"))
                .add(new TypeCoercionTestSetup("CAST(ROW(ROW(127)) AS ROW(x ROW(y TINYINT)))", "row(\"x\" row(\"y\" integer))", "CAST(ROW(ROW(127)) AS ROW(x ROW(y INTEGER)))"))
                // smallint -> integer
                .add(new TypeCoercionTestSetup("ARRAY[SMALLINT '32767']", "array(integer)", "ARRAY[32767]"))
                .add(new TypeCoercionTestSetup("ARRAY[ARRAY[SMALLINT '32767']]", "array(array(integer))", "ARRAY[ARRAY[32767]]"))
                .add(new TypeCoercionTestSetup("MAP(ARRAY[SMALLINT '1'], ARRAY[SMALLINT '10'])", "map(integer, integer)", "MAP(ARRAY[1], ARRAY[10])"))
                .add(new TypeCoercionTestSetup("MAP(ARRAY[SMALLINT '1'], ARRAY[ARRAY[SMALLINT '10']])", "map(integer, array(integer))", "MAP(ARRAY[1], ARRAY[ARRAY[10]])"))
                .add(new TypeCoercionTestSetup("CAST(ROW(32767) AS ROW(x SMALLINT))", "row(\"x\" integer)", "CAST(ROW(32767) AS ROW(x INTEGER))"))
                .add(new TypeCoercionTestSetup("CAST(ROW(ROW(32767)) AS ROW(x ROW(y SMALLINT)))", "row(\"x\" row(\"y\" integer))", "CAST(ROW(ROW(32767)) AS ROW(x ROW(y INTEGER)))"))
                .build();
    }

    public record TypeCoercionTestSetup(@Language("SQL") String sourceValueLiteral, String newColumnType, @Language("SQL") String newValueLiteral)
    {
        public TypeCoercionTestSetup
        {
            requireNonNull(sourceValueLiteral, "sourceValueLiteral is null");
            requireNonNull(newColumnType, "newColumnType is null");
            requireNonNull(newValueLiteral, "newValueLiteral is null");
        }

        public TypeCoercionTestSetup withNewValueLiteral(String newValueLiteral)
        {
            return new TypeCoercionTestSetup(sourceValueLiteral, newColumnType, newValueLiteral);
        }
    }

    @Test
    public void testAddColumnWithTypeCoercion()
    {
        String expectedTimestampType = formatVersion >= 3 ? "timestamp(9)" : "timestamp(6)";
        String expectedTimestampWithTimeZoneType = formatVersion >= 3 ? "timestamp(9) with time zone" : "timestamp(6) with time zone";

        testAddColumnWithTypeCoercion("tinyint", "integer");
        testAddColumnWithTypeCoercion("smallint", "integer");

        testAddColumnWithTypeCoercion("timestamp with time zone", "timestamp(6) with time zone");
        testAddColumnWithTypeCoercion("timestamp(0) with time zone", "timestamp(6) with time zone");
        testAddColumnWithTypeCoercion("timestamp(1) with time zone", "timestamp(6) with time zone");
        testAddColumnWithTypeCoercion("timestamp(2) with time zone", "timestamp(6) with time zone");
        testAddColumnWithTypeCoercion("timestamp(3) with time zone", "timestamp(6) with time zone");
        testAddColumnWithTypeCoercion("timestamp(4) with time zone", "timestamp(6) with time zone");
        testAddColumnWithTypeCoercion("timestamp(5) with time zone", "timestamp(6) with time zone");
        testAddColumnWithTypeCoercion("timestamp(6) with time zone", "timestamp(6) with time zone");
        testAddColumnWithTypeCoercion("timestamp(7) with time zone", expectedTimestampWithTimeZoneType);
        testAddColumnWithTypeCoercion("timestamp(8) with time zone", expectedTimestampWithTimeZoneType);
        testAddColumnWithTypeCoercion("timestamp(9) with time zone", expectedTimestampWithTimeZoneType);
        testAddColumnWithTypeCoercion("timestamp(10) with time zone", expectedTimestampWithTimeZoneType);
        testAddColumnWithTypeCoercion("timestamp(11) with time zone", expectedTimestampWithTimeZoneType);
        testAddColumnWithTypeCoercion("timestamp(12) with time zone", expectedTimestampWithTimeZoneType);

        testAddColumnWithTypeCoercion("timestamp", "timestamp(6)");
        testAddColumnWithTypeCoercion("timestamp(0)", "timestamp(6)");
        testAddColumnWithTypeCoercion("timestamp(1)", "timestamp(6)");
        testAddColumnWithTypeCoercion("timestamp(2)", "timestamp(6)");
        testAddColumnWithTypeCoercion("timestamp(3)", "timestamp(6)");
        testAddColumnWithTypeCoercion("timestamp(4)", "timestamp(6)");
        testAddColumnWithTypeCoercion("timestamp(5)", "timestamp(6)");
        testAddColumnWithTypeCoercion("timestamp(6)", "timestamp(6)");
        testAddColumnWithTypeCoercion("timestamp(7)", expectedTimestampType);
        testAddColumnWithTypeCoercion("timestamp(8)", expectedTimestampType);
        testAddColumnWithTypeCoercion("timestamp(9)", expectedTimestampType);
        testAddColumnWithTypeCoercion("timestamp(10)", expectedTimestampType);
        testAddColumnWithTypeCoercion("timestamp(11)", expectedTimestampType);
        testAddColumnWithTypeCoercion("timestamp(12)", expectedTimestampType);

        testAddColumnWithTypeCoercion("time", "time(6)");
        testAddColumnWithTypeCoercion("time(0)", "time(6)");
        testAddColumnWithTypeCoercion("time(1)", "time(6)");
        testAddColumnWithTypeCoercion("time(2)", "time(6)");
        testAddColumnWithTypeCoercion("time(3)", "time(6)");
        testAddColumnWithTypeCoercion("time(4)", "time(6)");
        testAddColumnWithTypeCoercion("time(5)", "time(6)");
        testAddColumnWithTypeCoercion("time(6)", "time(6)");
        testAddColumnWithTypeCoercion("time(7)", "time(6)");
        testAddColumnWithTypeCoercion("time(8)", "time(6)");
        testAddColumnWithTypeCoercion("time(9)", "time(6)");
        testAddColumnWithTypeCoercion("time(10)", "time(6)");
        testAddColumnWithTypeCoercion("time(11)", "time(6)");
        testAddColumnWithTypeCoercion("time(12)", "time(6)");

        testAddColumnWithTypeCoercion("char(1)", "varchar");

        testAddColumnWithTypeCoercion("array(char(10))", "array(varchar)");
        testAddColumnWithTypeCoercion("map(char(20), char(30))", "map(varchar, varchar)");
        testAddColumnWithTypeCoercion("row(x char(40))", "row(\"x\" varchar)");

        testAddColumnWithTypeCoercion("array(tinyint)", "array(integer)");
        testAddColumnWithTypeCoercion("map(tinyint, tinyint)", "map(integer, integer)");
        testAddColumnWithTypeCoercion("row(x tinyint)", "row(\"x\" integer)");

        testAddColumnWithTypeCoercion("array(smallint)", "array(integer)");
        testAddColumnWithTypeCoercion("map(smallint, smallint)", "map(integer, integer)");
        testAddColumnWithTypeCoercion("row(x smallint)", "row(\"x\" integer)");
    }

    private void testAddColumnWithTypeCoercion(String columnType, String expectedColumnType)
    {
        try (TestTable testTable = newTrinoTable("test_coercion_add_column", "(a varchar, b row(x integer))")) {
            assertUpdate("ALTER TABLE " + testTable.getName() + " ADD COLUMN b.y " + columnType);
            assertThat(getColumnType(testTable.getName(), "b")).isEqualTo("row(\"x\" integer, \"y\" %s)".formatted(expectedColumnType));

            assertUpdate("ALTER TABLE " + testTable.getName() + " ADD COLUMN c " + columnType);
            assertThat(getColumnType(testTable.getName(), "c")).isEqualTo(expectedColumnType);
        }
    }

    @Test
    public void testSystemTables()
    {
        String catalog = getSession().getCatalog().orElseThrow();
        String schema = getSession().getSchema().orElseThrow();
        for (TableType tableType : TableType.values()) {
            if (tableType != TableType.DATA) {
                // Like a system table. Make sure this is "table not found".
                assertQueryFails(
                        "TABLE \"$%s\"".formatted(tableType.name().toLowerCase(ENGLISH)),
                        "\\Qline 1:1: Table '%s.%s.\"$%s\"' does not exist".formatted(catalog, schema, tableType.name().toLowerCase(ENGLISH)));
            }
        }

        // given the base table exists
        assertQuerySucceeds("TABLE nation");
        // verify that <base>$<invalid-suffix> results in table not found
        assertQueryFails("TABLE \"nation$foo\"", "\\Qline 1:1: Table '%s.%s.\"nation$foo\"' does not exist".formatted(catalog, schema));
    }

    @Test
    public void testExtraProperties()
    {
        String tableName = "test_create_table_with_multiple_extra_properties_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " (c1 integer) WITH (extra_properties = MAP(ARRAY['extra.property.one', 'extra.property.TWO'], ARRAY['one', 'two']))");

        assertThat(query("SELECT key, value FROM \"" + tableName + "$properties\" WHERE key IN ('extra.property.one', 'extra.property.two')"))
                .skippingTypesCheck()
                .matches("VALUES ('extra.property.one', 'one'), ('extra.property.two', 'two')");

        assertUpdate("ALTER TABLE " + tableName + " SET PROPERTIES extra_properties = MAP(ARRAY['extra.property.one'], ARRAY['updated'])");
        assertThat(query("SELECT key, value FROM \"" + tableName + "$properties\" WHERE key IN ('extra.property.one', 'extra.property.two')"))
                .skippingTypesCheck()
                .matches("VALUES ('extra.property.one', 'updated'), ('extra.property.two', 'two')");

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testReplaceTableExtraProperties()
    {
        String tableName = "test_replace_table_with_multiple_extra_properties_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " (c1 integer) WITH (extra_properties = MAP(ARRAY['extra.property.one', 'extra.property.two'], ARRAY['one', 'two']))");
        assertUpdate("CREATE OR REPLACE TABLE " + tableName + " (c1 integer) WITH (extra_properties = MAP(ARRAY['extra.property.three'], ARRAY['three']))");

        assertThat(query("SELECT key, value FROM \"" + tableName + "$properties\" WHERE key IN ('extra.property.one', 'extra.property.two', 'extra.property.three')"))
                .skippingTypesCheck()
                .matches("VALUES ('extra.property.three', 'three')");

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testCreateTableAsSelectWithExtraProperties()
    {
        String tableName = "test_ctas_with_extra_properties_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " WITH (extra_properties = MAP(ARRAY['extra.property.one', 'extra.property.two'], ARRAY['one', 'two'])) " +
                "AS SELECT 1 as c1", 1);

        assertThat(query("SELECT key, value FROM \"" + tableName + "$properties\" WHERE key IN ('extra.property.one', 'extra.property.two')"))
                .skippingTypesCheck()
                .matches("VALUES ('extra.property.one', 'one'), ('extra.property.two', 'two')");

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testShowCreateNotContainExtraProperties()
    {
        String tableName = "test_show_create_table_with_extra_properties_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " (c1 integer) WITH (extra_properties = MAP(ARRAY['extra.property.one', 'extra.property.two'], ARRAY['one', 'two']))");

        assertThat((String) computeScalar("SHOW CREATE TABLE " + tableName)).doesNotContain("extra_properties =", "extra.property.one", "extra.property.two");

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testNullExtraProperty()
    {
        assertQueryFails(
                "CREATE TABLE test_create_table_with_null_extra_properties (c1 integer) WITH (extra_properties = MAP(ARRAY['null.property'], ARRAY[null]))",
                ".*\\QUnable to set catalog 'iceberg' table property 'extra_properties' to [MAP(ARRAY['null.property'], ARRAY[null])]: Extra table property value cannot be null '{null.property=null}'\\E");

        assertQueryFails(
                "CREATE TABLE test_create_table_with_as_null_extra_properties WITH (extra_properties = MAP(ARRAY['null.property'], ARRAY[null])) AS SELECT 1 as c1",
                ".*\\QUnable to set catalog 'iceberg' table property 'extra_properties' to [MAP(ARRAY['null.property'], ARRAY[null])]: Extra table property value cannot be null '{null.property=null}'\\E");
    }

    @Test
    public void testIllegalExtraPropertyKey()
    {
        assertQueryFails(
                "CREATE TABLE test_create_table_with_illegal_extra_properties (c1 integer) WITH (extra_properties = MAP(ARRAY['sorted_by'], ARRAY['id']))",
                "\\QIllegal keys in extra_properties: [sorted_by]");

        assertQueryFails(
                "CREATE TABLE test_create_table_as_with_illegal_extra_properties WITH (extra_properties = MAP(ARRAY['extra_properties'], ARRAY['some_value'])) AS SELECT 1 as c1",
                "\\QIllegal keys in extra_properties: [extra_properties]");

        assertQueryFails(
                "CREATE TABLE test_create_table_with_as_illegal_extra_properties WITH (extra_properties = MAP(ARRAY['write.format.default'], ARRAY['ORC'])) AS SELECT 1 as c1",
                "\\QIllegal keys in extra_properties: [write.format.default]");

        assertQueryFails(
                "CREATE TABLE test_create_table_with_as_illegal_extra_properties WITH (extra_properties = MAP(ARRAY['comment'], ARRAY['some comment'])) AS SELECT 1 as c1",
                "\\QIllegal keys in extra_properties: [comment]");

        assertQueryFails(
                "CREATE TABLE test_create_table_with_as_illegal_extra_properties WITH (extra_properties = MAP(ARRAY['not_allowed_property'], ARRAY['foo'])) AS SELECT 1 as c1",
                "\\QIllegal keys in extra_properties: [not_allowed_property]");

        assertQueryFails(
                "CREATE TABLE test_create_table_with_gc_enabled_via_extra_properties WITH (extra_properties = MAP(ARRAY['gc.enabled'], ARRAY['false'])) AS SELECT 1 as c1",
                "\\QIllegal keys in extra_properties: [gc.enabled]");

        assertQueryFails(
                "CREATE TABLE test_create_table_with_as_illegal_extra_properties WITH (extra_properties = MAP(ARRAY['write.metadata.metrics.max-inferred-column-defaults'], ARRAY['1'])) AS SELECT 1 as c1",
                "\\QIllegal keys in extra_properties: [write.metadata.metrics.max-inferred-column-defaults]");
    }

    @Test
    public void testSetIllegalExtraPropertyKey()
    {
        try (TestTable table = newTrinoTable("test_set_illegal_table_properties", "(x int)")) {
            assertQueryFails(
                    "ALTER TABLE " + table.getName() + " SET PROPERTIES extra_properties = MAP(ARRAY['sorted_by'], ARRAY['id'])",
                    "\\QIllegal keys in extra_properties: [sorted_by]");
            assertQueryFails(
                    "ALTER TABLE " + table.getName() + " SET PROPERTIES extra_properties = MAP(ARRAY['comment'], ARRAY['some comment'])",
                    "\\QIllegal keys in extra_properties: [comment]");
            assertQueryFails(
                    "ALTER TABLE " + table.getName() + " SET PROPERTIES extra_properties = MAP(ARRAY['not_allowed_property'], ARRAY['foo'])",
                    "\\QIllegal keys in extra_properties: [not_allowed_property]");
            assertQueryFails(
                    "ALTER TABLE " + table.getName() + " SET PROPERTIES extra_properties = MAP(ARRAY['gc.enabled'], ARRAY['false'])",
                    "\\QIllegal keys in extra_properties: [gc.enabled]");
        }
    }

    @Test
    public void testGcEnabled()
    {
        try (TestTable table = newTrinoTable("test_gc_enabled_", "(x integer) WITH (gc_enabled = false)")) {
            assertThat(getTableProperties(table.getName())).containsEntry("gc.enabled", "false");
            assertThat((String) computeScalar("SHOW CREATE TABLE " + table.getName()))
                    .contains("gc_enabled = false");
        }

        try (TestTable table = newTrinoTable("test_gc_enabled_alter_", "(x integer)")) {
            assertUpdate("ALTER TABLE " + table.getName() + " SET PROPERTIES gc_enabled = false");
            assertThat(getTableProperties(table.getName())).containsEntry("gc.enabled", "false");

            assertUpdate("ALTER TABLE " + table.getName() + " SET PROPERTIES gc_enabled = true");
            assertThat(getTableProperties(table.getName())).containsEntry("gc.enabled", "true");
        }
    }

    @Test
    void testExplainAnalyzeSplitSourceMetrics()
    {
        assertExplainAnalyze(
                "EXPLAIN ANALYZE VERBOSE SELECT * FROM nation a",
                "splits generation metrics");
    }

    @Test
    void testScanMetrics()
    {
        MaterializedResultWithPlan result = getDistributedQueryRunner().executeWithPlan(getSession(), "SELECT name FROM region");
        assertThat(getOperatorStats(result.queryId()).getConnectorMetrics().getMetrics())
                .contains(entry("projectedFieldIds", new IntList(ImmutableList.of(2))));
    }

    @Test
    void testCommitMetrics()
    {
        try (TestTable table = newTrinoTable(
                "test_commit_metrics",
                "AS SELECT * FROM nation WITH NO DATA")) {
            assertQueryStats(
                    getSession(),
                    "INSERT INTO " + table.getName() + " SELECT * FROM nation",
                    queryStats -> {
                        TableFinishInfo info = getTableFinishInfo(queryStats);
                        assertThat(info.getConnectorOutputMetadata()).contains("\"added-records\":\"25\"");
                    },
                    _ -> {});
        }

        String tableName = "test_commit_metrics_ctas_" + randomNameSuffix();
        assertQueryStats(
                getSession(),
                "CREATE TABLE " + tableName + " AS SELECT * FROM nation",
                queryStats -> {
                    TableFinishInfo info = getTableFinishInfo(queryStats);
                    assertThat(info.getConnectorOutputMetadata()).contains("\"added-records\":\"25\"");
                },
                _ -> {});
        assertUpdate("DROP TABLE " + tableName);

        String materializedViewName = "test_commit_metrics_mv_" + randomNameSuffix();
        assertUpdate("CREATE MATERIALIZED VIEW " + materializedViewName + " AS SELECT * FROM nation");
        assertQueryStats(
                getSession(),
                "REFRESH MATERIALIZED VIEW " + materializedViewName,
                queryStats -> {
                    TableFinishInfo info = getTableFinishInfo(queryStats);
                    assertThat(info.getConnectorOutputMetadata()).contains("\"added-records\":\"25\"");
                },
                _ -> {});
        assertUpdate("DROP MATERIALIZED VIEW " + materializedViewName);
    }

    @Test
    void testRowLineageWithMaterializedViews()
    {
        if (formatVersion < 3) {
            return;
        }

        try (TestTable table = newTrinoTable("test_materialized_views", "(id int, name varchar) WITH (format_version = 3)")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (1, 'Alice'), (2, 'Bob')", 2);

            String materializedViewName = "test_materialized_view_" + randomNameSuffix();
            assertUpdate("CREATE MATERIALIZED VIEW " + materializedViewName + " AS SELECT id, name, \"$row_id\", \"$last_updated_sequence_number\" FROM " + table.getName());

            assertUpdate("REFRESH MATERIALIZED VIEW " + materializedViewName, 2);

            assertThat(query("SELECT id, name, \"$row_id\", \"$last_updated_sequence_number\" FROM " + materializedViewName + " ORDER BY id"))
                    .matches(
                            """
                            VALUES (1, VARCHAR 'Alice', BIGINT '0', BIGINT '2'),
                                   (2, VARCHAR 'Bob', BIGINT '1', BIGINT '2')
                            """);

            assertUpdate("UPDATE " + table.getName() + " SET name = 'Alice Updated' WHERE id = 1", 1);

            assertUpdate("REFRESH MATERIALIZED VIEW " + materializedViewName, 2);

            assertThat(query("SELECT id, name, \"$row_id\", \"$last_updated_sequence_number\" FROM " + materializedViewName + " ORDER BY id"))
                    .matches(
                            """
                            VALUES (1, VARCHAR 'Alice Updated', BIGINT '0', BIGINT '3'),
                                   (2, VARCHAR 'Bob', BIGINT '1', BIGINT '2')
                            """);

            assertUpdate("DROP MATERIALIZED VIEW " + materializedViewName);
        }
    }

    private static TableFinishInfo getTableFinishInfo(QueryStats queryStats)
    {
        OperatorStats finishOperatorStats = queryStats.getOperatorSummaries()
                .stream()
                .filter(summary -> summary.getOperatorType().startsWith("TableFinish"))
                .collect(onlyElement());
        return (TableFinishInfo) finishOperatorStats.getInfo();
    }

    // regression test for https://github.com/trinodb/trino/issues/22922
    @Test
    void testArrayElementChange()
    {
        try (TestTable table = newTrinoTable(
                "test_array_schema_change",
                "(col array(row(a varchar, b varchar)))",
                List.of("CAST(array[row('a', 'b')] AS array(row(a varchar, b varchar)))"))) {
            assertUpdate("ALTER TABLE " + table.getName() + " DROP COLUMN col.element.a");
            assertUpdate("ALTER TABLE " + table.getName() + " ADD COLUMN col.element.c varchar");
            assertUpdate("ALTER TABLE " + table.getName() + " DROP COLUMN col.element.b");

            String expected = format == ORC || format == AVRO ? "CAST(array[row(NULL)] AS array(row(c varchar)))" : "CAST(NULL AS array(row(c varchar)))";
            assertThat(query("SELECT * FROM " + table.getName()))
                    .matches("VALUES " + expected);
        }
    }

    // MAP type is tested in TestIcebergV2.testMapValueSchemaChange

    @Test
    void testRowFieldChange()
    {
        try (TestTable table = newTrinoTable(
                "test_row_schema_change",
                "(col row(a varchar, b varchar))")) {
            assertUpdate("INSERT INTO " + table.getName() + " SELECT CAST(row('a', 'b') AS row(a varchar, b varchar))", 1);

            assertUpdate("ALTER TABLE " + table.getName() + " DROP COLUMN col.a");
            assertUpdate("ALTER TABLE " + table.getName() + " ADD COLUMN col.c varchar");
            assertUpdate("ALTER TABLE " + table.getName() + " DROP COLUMN col.b");

            String expected = format == ORC || format == AVRO ? "CAST(row(NULL) AS row(c varchar))" : "CAST(NULL AS row(c varchar))";
            assertThat(query("SELECT * FROM " + table.getName()))
                    .matches("SELECT " + expected);
        }
    }

    @Test
    public void testObjectStoreLayoutEnabledAndDataLocation()
            throws Exception
    {
        String tableName = "test_object_store_layout_enabled_data_location" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " WITH (object_store_layout_enabled = true, data_location = 'local:///data-location/xyz') AS SELECT 1 AS val", 1);

        Location tableLocation = Location.of(getTableLocation(tableName));
        assertThat(fileSystem.directoryExists(tableLocation).get()).isTrue();

        String filePath = (String) computeScalar("SELECT file_path FROM \"" + tableName + "$files\"");
        Location dataFileLocation = Location.of(filePath);
        assertThat(fileSystem.newInputFile(dataFileLocation).exists()).isTrue();
        assertThat(filePath).matches("local:///data-location/xyz/.{6}/tpch/%s.*".formatted(tableName));

        assertUpdate("DROP TABLE " + tableName);
        assertThat(fileSystem.newInputFile(dataFileLocation).exists()).isFalse();
        assertThat(fileSystem.newInputFile(tableLocation).exists()).isFalse();
    }

    @Test
    public void testCreateTableWithDataLocationWithoutObjectStoreLayout()
    {
        String tableName = "test_data_location_no_object_store" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " WITH (data_location = 'local:///data-location/xyz') AS SELECT 1 AS val", 1);

        assertQuery("SELECT * FROM " + tableName, "VALUES 1");
        String filePath = (String) computeScalar("SELECT file_path FROM \"" + tableName + "$files\"");
        assertThat(filePath).startsWith("local:///data-location/xyz/");

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testCatalogMetadataMetrics()
    {
        MaterializedResultWithPlan result = getQueryRunner().executeWithPlan(
                getSession(),
                "SELECT count(*) FROM region r, nation n WHERE r.regionkey = n.regionkey");
        Map<String, Metrics> metrics = getCatalogMetadataMetrics(result.queryId());
        assertCountMetricExists(metrics, "iceberg", "metastore.all.time.total");
        assertDistributionMetricExists(metrics, "iceberg", "metastore.all.time.distribution");
        assertCountMetricExists(metrics, "iceberg", "metastore.getTable.time.total");
        assertDistributionMetricExists(metrics, "iceberg", "metastore.getTable.time.distribution");
    }

    @Test
    public void testCatalogMetadataMetricsWithOptimizerTimeoutExceeded()
    {
        String query = "SELECT count(*) FROM region r, nation n, mock_metrics.default.mock_table m WHERE r.regionkey = n.regionkey";
        try {
            Session smallOptimizerTimeout = TestingSession.testSessionBuilder(getSession())
                    .setSystemProperty(ITERATIVE_OPTIMIZER_TIMEOUT, "100ms")
                    .build();
            MaterializedResultWithPlan result = getQueryRunner().executeWithPlan(smallOptimizerTimeout, query);
            fail(format("Expected query to fail: %s [QueryId: %s]", query, result.queryId()));
        }
        catch (QueryFailedException e) {
            assertThat(e.getMessage()).contains("The optimizer exhausted the time limit");
            Map<String, Metrics> metrics = getCatalogMetadataMetrics(e.getQueryId());
            assertCountMetricExists(metrics, "iceberg", "metastore.all.time.total");
            assertCountMetricExists(metrics, "iceberg", "metastore.getTable.time.total");
        }
    }

    @Test
    @Override
    public void testSetFieldMapKeyType()
    {
        // Iceberg doesn't support change a map 'key' column. Only map values can be changed.
        assertThatThrownBy(super::testSetFieldMapKeyType)
                .hasMessageContaining("Failed to set field type: Cannot alter map keys");
    }

    @Test
    @Override
    public void testSetNestedFieldMapKeyType()
    {
        // Iceberg doesn't support change a map 'key' column. Only map values can be changed.
        assertThatThrownBy(super::testSetNestedFieldMapKeyType)
                .hasMessageContaining("Failed to set field type: Cannot alter map keys");
    }

    @Override
    protected Optional<SetColumnTypeSetup> filterSetColumnTypesDataProvider(SetColumnTypeSetup setup)
    {
        if (setup.sourceColumnType().equals("timestamp(3) with time zone")) {
            // The connector returns UTC instead of the given time zone
            return Optional.of(setup.withNewValueLiteral("TIMESTAMP '2020-02-12 14:03:00.123000 +00:00'"));
        }
        return switch ("%s -> %s".formatted(setup.sourceColumnType(), setup.newColumnType())) {
            // Iceberg allows updating column types if the update is safe. Safe updates are:
            // - int to bigint
            // - float to double
            // - decimal(P,S) to decimal(P2,S) when P2 > P (scale cannot change)
            // https://iceberg.apache.org/docs/latest/spark-ddl/#alter-table--alter-column
            case "tinyint -> smallint",
                 "bigint -> integer",
                 "bigint -> smallint",
                 "bigint -> tinyint",
                 "decimal(5,3) -> decimal(5,2)",
                 "char(25) -> char(20)",
                 "varchar -> char(20)",
                 "time(6) -> time(3)",
                 "timestamp(6) -> timestamp(3)",
                 // Iceberg cannot update map keys
                 "map(integer, varchar) -> map(bigint, varchar)" -> Optional.of(setup.asUnsupported());

            // Iceberg connector ignores the varchar length
            case "varchar(100) -> varchar(50)" -> Optional.empty();
            default -> Optional.of(setup);
        };
    }

    @Override
    protected void verifySetColumnTypeFailurePermissible(Throwable e)
    {
        assertThat(e).hasMessageMatching(".*(Failed to set column type: Cannot change (column type:|type from .* to )" +
                "|Time precision \\(3\\) not supported for Iceberg. Use \"time\\(6\\)\" instead" +
                "|" + ICEBERG_TIMESTAMP_PRECISION_FAILURE +
                "|Type not supported for Iceberg: (tinyint|smallint|char\\(20\\))" +
                "|Cannot update map keys).*");
    }

    @Override
    protected Optional<SetColumnTypeSetup> filterSetFieldTypesDataProvider(SetColumnTypeSetup setup)
    {
        if (setup.sourceColumnType().equals("timestamp(3) with time zone")) {
            // The connector returns UTC instead of the given time zone
            return Optional.of(setup.withNewValueLiteral("TIMESTAMP '2020-02-12 14:03:00.123000 +00:00'"));
        }
        return switch ("%s -> %s".formatted(setup.sourceColumnType(), setup.newColumnType())) {
            // Iceberg allows updating column types if the update is safe. Safe updates are:
            // - int to bigint
            // - float to double
            // - decimal(P,S) to decimal(P2,S) when P2 > P (scale cannot change)
            // https://iceberg.apache.org/docs/latest/spark-ddl/#alter-table--alter-column
            case "tinyint -> smallint",
                 "bigint -> integer",
                 "bigint -> smallint",
                 "bigint -> tinyint",
                 "decimal(5,3) -> decimal(5,2)",
                 "char(25) -> char(20)",
                 "varchar -> char(20)",
                 "time(6) -> time(3)",
                 "timestamp(6) -> timestamp(3)",
                 // Iceberg cannot update map keys
                 "map(integer, varchar) -> map(bigint, varchar)" -> Optional.of(setup.asUnsupported());

            // Iceberg connector ignores the varchar length
            case "varchar(100) -> varchar(50)" -> Optional.empty();
            default -> Optional.of(setup);
        };
    }

    @Override
    protected void verifySetFieldTypeFailurePermissible(Throwable e)
    {
        assertThat(e).hasMessageMatching(".*(Failed to set field type: Cannot change (column type:|type from .* to )" +
                "|Time precision \\(3\\) not supported for Iceberg. Use \"time\\(6\\)\" instead" +
                "|" + ICEBERG_TIMESTAMP_PRECISION_FAILURE +
                "|Type not supported for Iceberg: (tinyint|smallint|char\\(20\\))" +
                "|Cannot update map keys).*");
    }

    @Override
    protected Session withoutSmallFileThreshold(Session session)
    {
        return Session.builder(session)
                .setCatalogSessionProperty(getSession().getCatalog().orElseThrow(), "parquet_small_file_threshold", "0B")
                .setCatalogSessionProperty(getSession().getCatalog().orElseThrow(), "orc_tiny_stripe_threshold", "0B")
                .build();
    }

    private Session withoutIgnoreStatsCalculatorFailures(Session session)
    {
        return Session.builder(session)
                .setSystemProperty(IGNORE_STATS_CALCULATOR_FAILURES, "false")
                .build();
    }

    private Session withSingleWriterPerTask(Session session)
    {
        return Session.builder(session)
                .setSystemProperty("task_min_writer_count", "1")
                .build();
    }

    private Session prepareCleanUpSession()
    {
        return Session.builder(getSession())
                .setCatalogSessionProperty("iceberg", "expire_snapshots_min_retention", "0s")
                .setCatalogSessionProperty("iceberg", "remove_orphan_files_min_retention", "0s")
                .build();
    }

    private List<String> getAllMetadataFilesFromTableDirectory(String tableLocation)
            throws IOException
    {
        return listFiles(getIcebergTableMetadataPath(tableLocation));
    }

    protected List<String> listFiles(String directory)
            throws IOException
    {
        ImmutableList.Builder<String> files = ImmutableList.builder();
        FileIterator listing = fileSystem.listFiles(Location.of(directory));
        while (listing.hasNext()) {
            String location = listing.next().location().toString();
            if (location.matches(".*/\\..*\\.crc")) {
                continue;
            }
            files.add(location);
        }
        return files.build();
    }

    protected long fileSize(String location)
            throws IOException
    {
        return fileSystem.newInputFile(Location.of(location)).length();
    }

    protected void createFile(String location)
            throws IOException
    {
        fileSystem.newOutputFile(Location.of(location)).create().close();
    }

    protected void createFile(String location, byte[] content)
            throws IOException
    {
        fileSystem.newOutputFile(Location.of(location)).createOrOverwrite(content);
    }

    private List<Long> getSnapshotIds(String tableName)
    {
        return getQueryRunner().execute(format("SELECT snapshot_id FROM \"%s$snapshots\"", tableName))
                .getOnlyColumn()
                .map(Long.class::cast)
                .collect(toImmutableList());
    }

    private List<Long> getTableHistory(String tableName)
    {
        return getQueryRunner().execute(format("SELECT snapshot_id FROM \"%s$history\"", tableName))
                .getOnlyColumn()
                .map(Long.class::cast)
                .collect(toImmutableList());
    }

    private List<Long> getLatestSequenceNumbersInMetadataLogEntries(String tableName)
    {
        return getQueryRunner().execute(format("SELECT latest_sequence_number FROM \"%s$metadata_log_entries\"", tableName))
                .getOnlyColumn()
                .map(Long.class::cast)
                .collect(toImmutableList());
    }

    private long getCurrentSnapshotId(String tableName)
    {
        return (long) computeScalar("SELECT snapshot_id FROM \"" + tableName + "$snapshots\" ORDER BY committed_at DESC FETCH FIRST 1 ROW WITH TIES");
    }

    private String getIcebergTableDataPath(String tableLocation)
    {
        return tableLocation + "/data";
    }

    private String getIcebergTableMetadataPath(String tableLocation)
    {
        return tableLocation + "/metadata";
    }

    private long getCommittedAtInEpochMilliseconds(String tableName, long snapshotId)
    {
        return ((ZonedDateTime) computeActual(format("SELECT committed_at FROM \"%s$snapshots\" WHERE snapshot_id=%s LIMIT 1", tableName, snapshotId)).getOnlyValue())
                .toInstant().toEpochMilli();
    }

    private static String timestampLiteral(long epochMilliSeconds, int precision)
    {
        return DateTimeFormatter.ofPattern("'TIMESTAMP '''uuuu-MM-dd HH:mm:ss." + "S".repeat(precision) + " VV''")
                .format(Instant.ofEpochMilli(epochMilliSeconds).atZone(UTC));
    }

    private List<Long> getSnapshotsIdsByCreationOrder(String tableName)
    {
        int idField = 0;
        return getQueryRunner().execute(
                        format("SELECT snapshot_id FROM \"%s$snapshots\" ORDER BY committed_at", tableName))
                .getMaterializedRows().stream()
                .map(row -> (Long) row.getField(idField))
                .collect(toList());
    }

    private String getFieldFromLatestSnapshotSummary(String tableName, String summaryFieldName)
    {
        return getQueryRunner().execute(format("SELECT json_extract_scalar(CAST(SUMMARY AS JSON), '$.%s') FROM \"%s$snapshots\" ORDER BY committed_at DESC LIMIT 1", summaryFieldName, tableName))
                .getOnlyColumn()
                .map(String.class::cast)
                .findFirst()
                .orElseThrow(() -> new IllegalStateException(format("Table '%s' has zero snapshots or does not have the '%s' field in its snapshot summary.", tableName, summaryFieldName)));
    }

    private QueryId executeWithQueryId(String sql)
    {
        return getDistributedQueryRunner()
                .executeWithPlan(getSession(), sql)
                .queryId();
    }

    private void assertQueryIdAndUserStored(String tableName, QueryId queryId)
    {
        assertThat(getFieldFromLatestSnapshotSummary(tableName, TRINO_QUERY_ID_NAME))
                .isEqualTo(queryId.id());
        assertThat(getFieldFromLatestSnapshotSummary(tableName, TRINO_USER_NAME))
                .isEqualTo("user");
    }

    private Consumer<Plan> assertRemoteExchangesCount(int expectedRemoteExchangesCount)
    {
        return plan -> {
            int actualRemoteExchangesCount = searchFrom(plan.getRoot())
                    .where(node -> node instanceof ExchangeNode exchangeNode && exchangeNode.getScope() == ExchangeNode.Scope.REMOTE)
                    .count();
            assertThat(actualRemoteExchangesCount).isEqualTo(expectedRemoteExchangesCount);
        };
    }

    private Consumer<Plan> assertNoReadPartitioning(String... columnNames)
    {
        return plan -> {
            List<TableScanNode> tableScanNodes = searchFrom(plan.getRoot()).where(node -> node instanceof TableScanNode)
                    .findAll().stream()
                    .map(TableScanNode.class::cast)
                    .collect(toImmutableList());
            for (TableScanNode tableScanNode : tableScanNodes) {
                assertThat(tableScanNode.getUseConnectorNodePartitioning().orElseThrow()).isFalse();
                IcebergTableHandle connectorTableHandle = (IcebergTableHandle) tableScanNode.getTable().connectorHandle();
                assertThat(connectorTableHandle.getTablePartitioning()).isPresent();
                // iceberg table should have partitioning for the columns but should not be active
                IcebergTablePartitioning tablePartitioning = connectorTableHandle.getTablePartitioning().orElseThrow();
                Set<String> actualPartitionColumns = tablePartitioning.partitioningColumns().stream().map(IcebergColumnHandle::getName).collect(Collectors.toSet());
                assertThat(actualPartitionColumns).containsExactlyInAnyOrder(columnNames);
                assertThat(tablePartitioning.active()).isFalse();
            }
        };
    }

    private Map<String, String> getTableProperties(String tableName)
    {
        return computeActual("SELECT key, value FROM \"" + tableName + "$properties\"").getMaterializedRows().stream()
                .collect(toImmutableMap(row -> (String) row.getField(0), row -> (String) row.getField(1)));
    }

    @Test
    public void testExpireSnapshotsAndRemoveOrphanFilesPreservesLivePositionDeletes()
            throws Exception
    {
        try (TestTable table = newTrinoTable("test_expire_orphan_live_deletes_", "(id integer, val varchar) WITH (format_version = 2)")) {
            String tableName = table.getName();
            assertUpdate("INSERT INTO " + tableName + " VALUES (1, 'a'), (2, 'b'), (3, 'c')", 3);
            assertUpdate("INSERT INTO " + tableName + " VALUES (4, 'd')", 1);
            assertUpdate("DELETE FROM " + tableName + " WHERE id = 2", 1);

            List<String> deleteFiles = computeActual("SELECT file_path FROM \"" + tableName + "$files\" WHERE content = 1")
                    .getOnlyColumn()
                    .map(String.class::cast)
                    .collect(toImmutableList());
            assertThat(deleteFiles).hasSize(1);

            String tableLocation = getTableLocation(tableName);
            String orphanFile = tableLocation + "/data/orphan_file_" + randomNameSuffix();
            createFile(orphanFile);
            assertThat(fileSystem.newInputFile(Location.of(orphanFile)).exists()).isTrue();

            assertUpdate(prepareCleanUpSession(), "ALTER TABLE " + tableName + " EXECUTE expire_snapshots(retention_threshold => '0s')");
            assertUpdate(prepareCleanUpSession(), "ALTER TABLE " + tableName + " EXECUTE remove_orphan_files(retention_threshold => '0s')");

            assertThat(fileSystem.newInputFile(Location.of(orphanFile)).exists()).isFalse();
            assertThat(fileSystem.newInputFile(Location.of(getOnlyElement(deleteFiles))).exists()).isTrue();
            assertQuery("SELECT * FROM " + tableName, "VALUES (1, 'a'), (3, 'c'), (4, 'd')");
        }
    }

    private static List<HiveCompressionCodec> getCompressionCodecs(Optional<HiveCompressionCodec> codecToExclude)
    {
        return Arrays.stream(HiveCompressionCodec.values())
                .filter(codec -> !(codecToExclude.isPresent() && codec.equals(codecToExclude.get())))
                .collect(toImmutableList());
    }

    private static List<IcebergFileFormat> getFileFormats(IcebergFileFormat fileFormatToExclude)
    {
        return Arrays.stream(IcebergFileFormat.values())
                .filter(format -> !format.equals(fileFormatToExclude))
                .collect(toImmutableList());
    }
}
