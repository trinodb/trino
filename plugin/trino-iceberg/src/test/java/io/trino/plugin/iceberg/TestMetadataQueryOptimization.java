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
import io.trino.Session;
import io.trino.metastore.Database;
import io.trino.metastore.HiveMetastore;
import io.trino.metastore.HiveMetastoreFactory;
import io.trino.operator.OutputFactory;
import io.trino.spi.Page;
import io.trino.spi.security.PrincipalType;
import io.trino.spi.type.Type;
import io.trino.sql.ir.Constant;
import io.trino.sql.planner.assertions.BasePushdownPlanTest;
import io.trino.testing.MaterializedResult;
import io.trino.testing.MaterializedRow;
import io.trino.testing.PageConsumerOperator.PageConsumerOutputFactory;
import io.trino.testing.PlanTester;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.io.MoreFiles.deleteRecursively;
import static com.google.common.io.RecursiveDeleteOption.ALLOW_INSECURE;
import static io.trino.SystemSessionProperties.TASK_MAX_WRITER_COUNT;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.sql.planner.assertions.PlanMatchPattern.anyTree;
import static io.trino.sql.planner.assertions.PlanMatchPattern.output;
import static io.trino.sql.planner.assertions.PlanMatchPattern.tableScan;
import static io.trino.sql.planner.assertions.PlanMatchPattern.values;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static java.lang.String.format;
import static org.assertj.core.api.Assertions.assertThat;

public class TestMetadataQueryOptimization
        extends BasePushdownPlanTest
{
    private static final String ICEBERG_CATALOG = "iceberg";
    private static final String SCHEMA_NAME = "test_schema";
    private File baseDir;

    @Override
    protected PlanTester createPlanTester()
    {
        Session session = testSessionBuilder()
                .setCatalog(ICEBERG_CATALOG)
                .setSchema(SCHEMA_NAME)
                // optimize_metadata_queries doesn't work when files are written by different writers
                .setSystemProperty(TASK_MAX_WRITER_COUNT, "1")
                .build();

        try {
            baseDir = Files.createTempDirectory(null).toFile();
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        PlanTester planTester = PlanTester.create(session);
        planTester.installPlugin(new TestingIcebergPlugin(baseDir.toPath()));
        planTester.createCatalog(ICEBERG_CATALOG, "iceberg", ImmutableMap.of());

        HiveMetastore metastore = ((IcebergConnector) planTester.getConnector(ICEBERG_CATALOG)).getInjector()
                .getInstance(HiveMetastoreFactory.class)
                .createMetastore(Optional.empty());

        Database database = Database.builder()
                .setDatabaseName(SCHEMA_NAME)
                .setOwnerName(Optional.of("public"))
                .setOwnerType(Optional.of(PrincipalType.ROLE))
                .build();
        metastore.createDatabase(database);

        return planTester;
    }

    @Test
    public void testOptimization()
    {
        String testTable = "test_metadata_optimization";

        getPlanTester().executeStatement(format(
                "CREATE TABLE %s (a, b, c) WITH (PARTITIONING = ARRAY['b', 'c']) AS VALUES (5, 6, 7), (8, 9, 10)",
                testTable));

        Session session = Session.builder(getPlanTester().getDefaultSession())
                .setSystemProperty("optimize_metadata_queries", "true")
                .build();

        assertPlan(
                format("SELECT DISTINCT b, c FROM %s ORDER BY b", testTable),
                session,
                anyTree(values(
                        ImmutableList.of("b", "c"),
                        ImmutableList.of(
                                ImmutableList.of(new Constant(INTEGER, 9L), new Constant(INTEGER, 10L)),
                                ImmutableList.of(new Constant(INTEGER, 6L), new Constant(INTEGER, 7L))))));

        assertPlan(
                format("SELECT DISTINCT b, c FROM %s LIMIT 10", testTable),
                session,
                anyTree(values(
                        ImmutableList.of("b", "c"),
                        ImmutableList.of(
                                ImmutableList.of(new Constant(INTEGER, 9L), new Constant(INTEGER, 10L)),
                                ImmutableList.of(new Constant(INTEGER, 6L), new Constant(INTEGER, 7L))))));

        assertPlan(
                format("SELECT DISTINCT b, c FROM %s WHERE b > 7", testTable),
                session,
                anyTree(values(
                        ImmutableList.of("b", "c"),
                        ImmutableList.of(ImmutableList.of(new Constant(INTEGER, 9L), new Constant(INTEGER, 10L))))));

        assertPlan(
                format("SELECT DISTINCT b, c FROM %s WHERE b > 7 AND c < 8", testTable),
                session,
                anyTree(
                        values(ImmutableList.of("b", "c"), ImmutableList.of())));
    }

    @Test
    public void testMinMaxConstantFolding()
    {
        String testTable = "test_metadata_min_max";
        getPlanTester().executeStatement(format(
                "CREATE TABLE %s (a, b) WITH (PARTITIONING = ARRAY['b']) AS VALUES (1, 2), (3, 4), (5, CAST(NULL AS INTEGER))",
                testTable));

        Session session = Session.builder(getPlanTester().getDefaultSession())
                .setSystemProperty("optimize_metadata_queries", "true")
                .build();

        assertPlan(
                format("SELECT min(b), max(b) FROM %s", testTable),
                session,
                output(values(
                        ImmutableList.of("min", "max"),
                        ImmutableList.of(ImmutableList.of(new Constant(INTEGER, 2L), new Constant(INTEGER, 4L))))));
        assertPlan(
                format("SELECT min(b), max(b) FROM %s WHERE b > 2", testTable),
                session,
                output(values(
                        ImmutableList.of("min", "max"),
                        ImmutableList.of(ImmutableList.of(new Constant(INTEGER, 4L), new Constant(INTEGER, 4L))))));

        // not only partition columns are used
        assertPlan(
                format("SELECT min(b), max(b) FROM %s WHERE a > 1", testTable),
                session,
                anyTree(tableScan(testTable)));
        assertPlan(
                format("SELECT min(a) FROM %s", testTable),
                session,
                anyTree(tableScan(testTable)));
        assertPlan(
                format("SELECT min(b), count(*) FROM %s", testTable),
                session,
                anyTree(tableScan(testTable)));

        // optimization is disabled
        assertPlan(
                format("SELECT min(b), max(b) FROM %s", testTable),
                Session.builder(session).setSystemProperty("optimize_metadata_queries", "false").build(),
                anyTree(tableScan(testTable)));
    }

    @Test
    public void testOptimizationOnPartitionWithMultipleFiles()
    {
        String testTable = "test_metadata_optimization_on_partition_with_multiple_files";

        getPlanTester().executeStatement(format(
                "CREATE TABLE %s (a, b, c) WITH (PARTITIONING = ARRAY['b', 'c']) AS VALUES (1, 8, 9), (2, 8, 9)",
                testTable));

        Session session = Session.builder(getPlanTester().getDefaultSession())
                .setSystemProperty("optimize_metadata_queries", "true")
                .build();

        // Insert again to generate another file in same partition
        getPlanTester().executeStatement(format(
                "INSERT INTO %s VALUES (3, 8, 9)",
                testTable));

        assertPlan(
                format("SELECT DISTINCT b, c FROM %s ORDER BY b", testTable),
                session,
                anyTree(values(
                        ImmutableList.of("b", "c"),
                        ImmutableList.of(
                                ImmutableList.of(new Constant(INTEGER, 8L), new Constant(INTEGER, 9L))))));
    }

    @Test
    public void testOptimizationWithNullPartitions()
    {
        String testTable = "test_metadata_optimization_with_null_partitions";

        getPlanTester().executeStatement(format(
                "CREATE TABLE %s (a, b, c) WITH (PARTITIONING = ARRAY['b', 'c'])" +
                        "AS VALUES (5, 6, CAST(NULL AS INTEGER)), (8, 9, CAST(NULL AS INTEGER))",
                testTable));

        Session session = Session.builder(getPlanTester().getDefaultSession())
                .setSystemProperty("optimize_metadata_queries", "true")
                .build();

        assertPlan(
                format("SELECT DISTINCT b, c FROM %s ORDER BY b", testTable),
                session,
                anyTree(values(
                        ImmutableList.of("b", "c"),
                        ImmutableList.of(
                                ImmutableList.of(new Constant(INTEGER, 6L), new Constant(INTEGER, null)),
                                ImmutableList.of(new Constant(INTEGER, 9L), new Constant(INTEGER, null))))));
    }

    @Test
    public void testOptimizationWithMetadataColumnPredicate()
    {
        String testTable = "test_metadata_optimization_with_metadata_column_predicate";

        getPlanTester().executeStatement(format(
                "CREATE TABLE %s (a, b, c) WITH (PARTITIONING = ARRAY['b', 'c']) AS VALUES (5, 6, 7), (8, 9, 10)",
                testTable));

        Session session = Session.builder(getPlanTester().getDefaultSession())
                .setSystemProperty("optimize_metadata_queries", "true")
                .build();

        // Metadata column predicates are enforced by the split source, so the scan must not be replaced with partition values
        assertPlan(
                format("SELECT DISTINCT b, c FROM %s WHERE \"$path\" IS NOT NULL", testTable),
                session,
                anyTree(tableScan(testTable)));
    }

    @Test
    public void testOptimizationSkippedWithDeleteFiles()
    {
        String testTable = "test_metadata_optimization_skipped_with_delete_files";

        getPlanTester().executeStatement(format(
                "CREATE TABLE %s (a, b, c) WITH (format_version = 2, PARTITIONING = ARRAY['b', 'c']) AS VALUES (5, 6, 7), (8, 9, 10)",
                testTable));

        Session session = Session.builder(getPlanTester().getDefaultSession())
                .setSystemProperty("optimize_metadata_queries", "true")
                .build();

        // Remove all rows of partition (6, 7) with a row-level delete, which leaves its data file in place
        getPlanTester().executeStatement(format("DELETE FROM %s WHERE a = 5", testTable));

        assertPlan(
                format("SELECT DISTINCT b, c FROM %s", testTable),
                session,
                anyTree(tableScan(testTable)));

        assertPlan(
                format("SELECT max(b) FROM %s", testTable),
                session,
                anyTree(tableScan(testTable)));
    }

    @Test
    public void testOptimizationWithDeleteFilesOutsidePredicate()
    {
        String testTable = "test_metadata_optimization_with_delete_files_outside_predicate";

        getPlanTester().executeStatement(format(
                "CREATE TABLE %s (a, b, c) WITH (format_version = 2, PARTITIONING = ARRAY['b', 'c']) AS VALUES (5, 6, 7), (8, 9, 10)",
                testTable));
        // Row-level delete in partition (6, 7) only
        getPlanTester().executeStatement(format("DELETE FROM %s WHERE a = 5", testTable));

        Session session = Session.builder(getPlanTester().getDefaultSession())
                .setSystemProperty("optimize_metadata_queries", "true")
                .build();

        // The scan only plans partition (9, 10), whose data file has no delete files
        assertPlan(
                format("SELECT DISTINCT b, c FROM %s WHERE b = 9", testTable),
                session,
                anyTree(values(
                        ImmutableList.of("b", "c"),
                        ImmutableList.of(
                                ImmutableList.of(new Constant(INTEGER, 9L), new Constant(INTEGER, 10L))))));
    }

    @Test
    public void testMinMaxMatchesUnoptimizedResults()
    {
        getPlanTester().executeStatement(
                """
                CREATE TABLE test_metadata_min_max_types WITH (partitioning = ARRAY['p_real', 'p_double', 'p_varchar', 'p_decimal']) AS
                SELECT * FROM (VALUES
                    (1, REAL '-1.5', DOUBLE '-Infinity', 'b', DECIMAL '-3.25'),
                    (2, REAL 'NaN', DOUBLE 'NaN', 'a', DECIMAL '7.50'),
                    (3, REAL '7.0', DOUBLE '7.0', 'c', DECIMAL '0.00'),
                    (4, CAST(NULL AS real), CAST(NULL AS double), CAST(NULL AS varchar), CAST(NULL AS decimal(10, 2))))
                    AS t(a, p_real, p_double, p_varchar, p_decimal)
                """);
        getPlanTester().executeStatement("CREATE TABLE test_metadata_min_max_nulls WITH (partitioning = ARRAY['p']) AS SELECT 1 a, CAST(NULL AS bigint) p");
        getPlanTester().executeStatement("CREATE TABLE test_metadata_min_max_empty WITH (partitioning = ARRAY['p']) AS SELECT CAST(1 AS bigint) a, CAST(1 AS bigint) p WHERE false");

        for (String query : ImmutableList.of(
                "SELECT min(p_real), max(p_real), min(p_double), max(p_double), min(p_varchar), max(p_varchar), min(p_decimal), max(p_decimal) FROM test_metadata_min_max_types",
                "SELECT min(p_varchar), max(p_varchar) FROM test_metadata_min_max_types WHERE p_varchar <> 'b'",
                "SELECT min(p), max(p) FROM test_metadata_min_max_nulls",
                "SELECT min(p), max(p) FROM test_metadata_min_max_empty")) {
            assertThat(execute(query, true))
                    .describedAs(query)
                    .isEqualTo(execute(query, false));
        }

        // NaN is not the maximum, and -Infinity is the minimum
        assertThat(execute("SELECT min(p_double), max(p_double) FROM test_metadata_min_max_types", true))
                .containsExactly(ImmutableList.of(Double.NEGATIVE_INFINITY, 7.0));
    }

    private List<List<Object>> execute(String sql, boolean optimizeMetadataQueries)
    {
        return getPlanTester().executePlan(
                session -> getPlanTester().createPlan(
                        session.withProperties(
                                ImmutableMap.<String, String>builder()
                                        .putAll(session.getSystemProperties())
                                        .put("optimize_metadata_queries", String.valueOf(optimizeMetadataQueries))
                                        .buildKeepingLast(),
                                session.getCatalogProperties()),
                        sql),
                new MaterializingOutput());
    }

    private static class MaterializingOutput
            implements PlanTester.Output<List<List<Object>>>
    {
        private final List<Page> pages = new ArrayList<>();
        private List<Type> types = ImmutableList.of();

        @Override
        public OutputFactory outputFactory()
        {
            return new PageConsumerOutputFactory(types -> {
                this.types = ImmutableList.copyOf(types);
                return pages::add;
            });
        }

        @Override
        public List<List<Object>> result(List<String> columnNames)
        {
            return MaterializedResult.resultBuilder(types)
                    .pages(pages)
                    .build()
                    .getMaterializedRows().stream()
                    .map(MaterializedRow::getFields)
                    .collect(toImmutableList());
        }
    }

    @AfterAll
    public void cleanup()
            throws Exception
    {
        if (baseDir != null) {
            deleteRecursively(baseDir.toPath(), ALLOW_INSECURE);
        }
    }
}
