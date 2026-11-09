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
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.math.IntMath;
import io.trino.Session;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.metastore.HiveMetastore;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.statistics.Estimate;
import io.trino.spi.statistics.TableStatistics;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.QueryRunner;
import io.trino.testing.sql.TestTable;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.GenericStatisticsFile;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.OverwriteFiles;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StatisticsFile;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.puffin.Puffin;
import org.apache.iceberg.puffin.PuffinWriter;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.SnapshotUtil;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.OptionalLong;
import java.util.function.Function;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.collect.MoreCollectors.onlyElement;
import static com.google.common.util.concurrent.MoreExecutors.newDirectExecutorService;
import static io.trino.plugin.iceberg.IcebergSessionProperties.COLLECT_EXTENDED_STATISTICS_ON_WRITE;
import static io.trino.plugin.iceberg.IcebergSessionProperties.EXPIRE_SNAPSHOTS_MIN_RETENTION;
import static io.trino.plugin.iceberg.IcebergTestUtils.getFileSystemFactory;
import static io.trino.plugin.iceberg.IcebergTestUtils.getHiveMetastore;
import static io.trino.plugin.iceberg.IcebergTestUtils.loadTable;
import static io.trino.plugin.iceberg.IcebergUtil.getColumnHandle;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.testing.DataProviders.cartesianProduct;
import static io.trino.testing.DataProviders.trueFalse;
import static io.trino.testing.TestingAccessControlManager.TestingPrivilegeType.EXECUTE_TABLE_PROCEDURE;
import static io.trino.testing.TestingAccessControlManager.privilege;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.testing.assertions.Assert.assertEqualsIgnoreOrder;
import static io.trino.tpch.TpchTable.NATION;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static java.lang.String.format;
import static java.math.RoundingMode.UP;
import static java.util.stream.Collectors.joining;
import static org.assertj.core.api.Assertions.assertThat;

public class TestIcebergStatistics
        extends AbstractTestQueryFramework
{
    private HiveMetastore metastore;
    private TrinoFileSystemFactory fileSystemFactory;

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        return IcebergQueryRunner.builder()
                .setInitialTables(NATION)
                .build();
    }

    @BeforeAll
    public void setUp()
    {
        metastore = getHiveMetastore(getQueryRunner());
        fileSystemFactory = getFileSystemFactory(getQueryRunner());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testAnalyze(boolean collectOnStatsOnWrites)
    {
        Session writeSession = withStatsOnWrite(getSession(), collectOnStatsOnWrites);
        String tableName = "test_analyze_" + collectOnStatsOnWrites;

        assertUpdate(writeSession, "CREATE TABLE " + tableName + " AS SELECT * FROM tpch.sf1.nation", 25);
        String goodStatsInitial =
                """
                VALUES
                  ('nationkey', null, 25, 0, null, '0', '24'),
                  ('regionkey', null, 5, 0, null, '0', '4'),
                  ('comment', 2087.0, 25, 0, null, null, null),
                  ('name', 513.0, 25, 0, null, null, null),
                  (null, null, null, null, 25, null, null)""";

        if (collectOnStatsOnWrites) {
            assertQuery("SHOW STATS FOR " + tableName, goodStatsInitial);
        }
        else {
            assertQuery(
                    "SHOW STATS FOR " + tableName,
                    """
                    VALUES
                      ('nationkey', null, null, 0, null, '0', '24'),
                      ('regionkey', null, null, 0, null, '0', '4'),
                      ('comment', 2087.0, null, 0, null, null, null),
                      ('name', 513.0, null, 0, null, null, null),
                      (null, null, null, null, 25, null, null)""");
        }

        assertUpdate("ANALYZE " + tableName);
        assertQuery("SHOW STATS FOR " + tableName, goodStatsInitial);

        // reanalyze data
        assertUpdate("ANALYZE " + tableName);
        assertQuery("SHOW STATS FOR " + tableName, goodStatsInitial);

        // insert one more copy; should not influence stats other than rowcount
        assertUpdate(writeSession, "INSERT INTO " + tableName + " SELECT * FROM tpch.sf1.nation", 25);
        String goodStatsAfterFirstInsert =
                """
                VALUES
                  ('nationkey', null, 25, 0, null, '0', '24'),
                  ('regionkey', null, 5, 0, null, '0', '4'),
                  ('comment', 4174.0, 25, 0, null, null, null),
                  ('name', 1026.0, 25, 0, null, null, null),
                  (null, null, null, null, 50, null, null)""";
        assertUpdate("ANALYZE " + tableName);
        assertQuery("SHOW STATS FOR " + tableName, goodStatsAfterFirstInsert);

        // insert modified rows
        assertUpdate(writeSession, "INSERT INTO " + tableName + " SELECT nationkey + 25, reverse(name), regionkey + 5, reverse(comment) FROM tpch.sf1.nation", 25);
        String goodStatsAfterSecondInsert =
                """
                VALUES
                  ('nationkey', null, 50, 0, null, '0', '49'),
                  ('regionkey', null, 10, 0, null, '0', '9'),
                  ('comment', 6250.0, 50, 0, null, null, null),
                  ('name', 1536.0, 50, 0, null, null, null),
                  (null, null, null, null, 75, null, null)
                """;

        if (collectOnStatsOnWrites) {
            assertQuery("SHOW STATS FOR " + tableName, goodStatsAfterSecondInsert);
        }
        else {
            // without ANALYZE all stats but NDV should be updated
            assertQuery(
                    "SHOW STATS FOR " + tableName,
                    """
                    VALUES
                      ('nationkey', null, 25, 0, null, '0', '49'),
                      ('regionkey', null, 5, 0, null, '0', '9'),
                      ('comment', 6250.0, 25, 0, null, null, null),
                      ('name', 1536.0, 25, 0, null, null, null),
                      (null, null, null, null, 75, null, null)
                    """);
        }

        // with analyze we should get new NDV
        assertUpdate("ANALYZE " + tableName);
        assertQuery("SHOW STATS FOR " + tableName, goodStatsAfterSecondInsert);

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testAnalyzeWithSchemaEvolution()
    {
        String tableName = "test_analyze_with_schema_evolution";
        assertUpdate("CREATE TABLE " + tableName + " AS SELECT * FROM tpch.sf1.nation", 25);

        assertUpdate("ANALYZE " + tableName);

        assertUpdate("ALTER TABLE " + tableName + " ADD COLUMN info varchar");
        assertUpdate("UPDATE " + tableName + " SET info = format('%s %s', name, comment)", 25);
        assertUpdate("ALTER TABLE " + tableName + " DROP COLUMN comment");

        // schema changed, ANALYZE hasn't been re-run yet
        double nameDataSize = (double) computeActual("SHOW STATS FOR " + tableName).getMaterializedRows().stream()
                .filter(row -> "name".equals(row.getField(0)))
                .collect(onlyElement()).getField(1);
        assertThat(nameDataSize).isBetween(1000.0, 3000.0);
        double infoDataSize = (double) computeActual("SHOW STATS FOR " + tableName).getMaterializedRows().stream()
                .filter(row -> "info".equals(row.getField(0)))
                .collect(onlyElement()).getField(1);
        assertThat(infoDataSize).isBetween(2000.0, 5000.0);
        assertQuery(
                "SHOW STATS FOR " + tableName,
                """
                VALUES
                  ('nationkey', null, 25, 0, null, '0', '24'),
                  ('regionkey', null, 5, 0, null, '0', '4'),
                  ('name', %s, 25, 0, null, null, null),
                  ('info', %s, null, 0, null, null, null),
                  (null, null, null, null, 50, null, null)
                """.formatted(nameDataSize, infoDataSize));

        assertUpdate("ANALYZE " + tableName);
        assertQuery(
                "SHOW STATS FOR " + tableName,
                """
                VALUES
                  ('nationkey', null, 25, 0, null, '0', '24'),
                  ('regionkey', null, 5, 0, null, '0', '4'),
                  ('name', %s, 25, 0, null, null, null),
                  ('info', %s, 25, 0, null, null, null),
                  (null, null, null, null, 50, null, null)
                """.formatted(nameDataSize, infoDataSize)); // Row count statistics do not yet account for position deletes

        assertUpdate("DROP TABLE " + tableName);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testAnalyzePartitioned(boolean collectOnStatsOnWrites)
    {
        Session writeSession = withStatsOnWrite(getSession(), collectOnStatsOnWrites);
        String tableName = "test_analyze_partitioned_" + collectOnStatsOnWrites;
        assertUpdate(writeSession, "CREATE TABLE " + tableName + " WITH (partitioning = ARRAY['regionkey']) AS SELECT * FROM tpch.sf1.nation", 25);
        String goodStatsInitial =
                """
                VALUES
                  ('nationkey', null, 25, 0, null, '0', '24'),
                  ('regionkey', null, 5, 0, null, '0', '4'),
                  ('comment', 3639.0, 25, 0, null, null, null),
                  ('name', 1212.0, 25, 0, null, null, null),
                  (null, null, null, null, 25, null, null)
                """;

        if (collectOnStatsOnWrites) {
            assertQuery("SHOW STATS FOR " + tableName, goodStatsInitial);
        }
        else {
            assertQuery(
                    "SHOW STATS FOR " + tableName,
                    """
                    VALUES
                      ('nationkey', null, null, 0, null, '0', '24'),
                      ('regionkey', null, null, 0, null, '0', '4'),
                      ('comment', 3639.0, null, 0, null, null, null),
                      ('name', 1212.0, null, 0, null, null, null),
                      (null, null, null, null, 25, null, null)
                    """);
        }

        assertUpdate("ANALYZE " + tableName);
        assertQuery("SHOW STATS FOR " + tableName, goodStatsInitial);

        // insert one more copy; should not influence stats other than rowcount
        assertUpdate(writeSession, "INSERT INTO " + tableName + " SELECT * FROM tpch.sf1.nation", 25);

        assertUpdate("ANALYZE " + tableName);
        assertQuery(
                "SHOW STATS FOR " + tableName,
                """
                VALUES
                  ('nationkey', null, 25, 0, null, '0', '24'),
                  ('regionkey', null, 5, 0, null, '0', '4'),
                  ('comment', 7279.0, 25, 0, null, null, null),
                  ('name', 2424.0, 25, 0, null, null, null),
                  (null, null, null, null, 50, null, null)
                """);

        // insert modified rows
        assertUpdate(writeSession, "INSERT INTO " + tableName + " SELECT nationkey + 25, reverse(name), regionkey + 5, reverse(comment) FROM tpch.sf1.nation", 25);
        String goodStatsAfterSecondInsert =
                """
                VALUES
                  ('nationkey', null, 50, 0, null, '0', '49'),
                  ('regionkey', null, 10, 0, null, '0', '9'),
                  ('comment', 10889.0, 50, 0, null, null, null),
                  ('name', 3635.9999999999995, 50, 0, null, null, null),
                  (null, null, null, null, 75, null, null)
                """;

        if (collectOnStatsOnWrites) {
            assertQuery("SHOW STATS FOR " + tableName, goodStatsAfterSecondInsert);
        }
        else {
            // without ANALYZE all stats but NDV should be updated
            assertQuery(
                    "SHOW STATS FOR " + tableName,
                    """
                    VALUES
                      ('nationkey', null, 25, 0, null, '0', '49'),
                      ('regionkey', null, 5, 0, null, '0', '9'),
                      ('comment', 10889.0, 25, 0, null, null, null),
                      ('name', 3635.9999999999995, 25, 0, null, null, null),
                      (null, null, null, null, 75, null, null)
                    """);
        }

        // with analyze we should get new NDV
        assertUpdate("ANALYZE " + tableName);
        assertQuery("SHOW STATS FOR " + tableName, goodStatsAfterSecondInsert);

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testAnalyzeEmpty()
    {
        String tableName = "test_analyze_empty";
        Session noStatsOnWrite = withStatsOnWrite(getSession(), false);

        assertUpdate(noStatsOnWrite, "CREATE TABLE " + tableName + " AS SELECT * FROM tpch.sf1.nation WITH NO DATA", 0);

        assertQuery(
                "SHOW STATS FOR " + tableName,
                """
                VALUES
                  ('nationkey', 0, 0, 1, null, null, null),
                  ('regionkey', 0, 0, 1, null, null, null),
                  ('comment', 0, 0, 1, null, null, null),
                  ('name', 0, 0, 1, null, null, null),
                  (null, null, null, null, 0, null, null)
                """);

        assertUpdate("ANALYZE " + tableName);
        assertQuery(
                "SHOW STATS FOR " + tableName,
                """
                VALUES
                  ('nationkey', 0, 0, 1, null, null, null),
                  ('regionkey', 0, 0, 1, null, null, null),
                  ('comment', 0, 0, 1, null, null, null),
                  ('name', 0, 0, 1, null, null, null),
                  (null, null, null, null, 0, null, null)
                """);

        // add some data and reanalyze

        assertUpdate(noStatsOnWrite, "INSERT INTO " + tableName + " SELECT * FROM tpch.sf1.nation", 25);

        assertUpdate("ANALYZE " + tableName);
        assertQuery(
                "SHOW STATS FOR " + tableName,
                """
                VALUES
                  ('nationkey', null, 25, 0, null, '0', '24'),
                  ('regionkey', null, 5, 0, null, '0', '4'),
                  ('comment', 2087.0, 25, 0, null, null, null),
                  ('name', 513.0, 25, 0, null, null, null),
                  (null, null, null, null, 25, null, null)
                """);

        assertUpdate("DROP TABLE " + tableName);
    }

    @ParameterizedTest
    @MethodSource("testCollectStatisticsOnWriteDataProvider")
    public void testCollectStatisticsOnWrite(boolean collectOnStatsOnCreateTable, boolean partitioned)
    {
        String tableName = "test_collect_stats_insert_" + collectOnStatsOnCreateTable + partitioned;

        assertUpdate(
                withStatsOnWrite(getSession(), collectOnStatsOnCreateTable),
                "CREATE TABLE " + tableName + " " +
                        (partitioned ? "WITH (partitioning=ARRAY['regionkey']) " : "") +
                        "AS SELECT * FROM tpch.sf1.nation WHERE nationkey < 12 AND regionkey < 3",
                7);
        assertQuery(
                "SHOW STATS FOR " + tableName,
                collectOnStatsOnCreateTable
                        ?
                        """
                        VALUES
                          ('nationkey', null, 7, 0, null, '0', '9'),
                          ('regionkey', null, 3, 0, null, '0', '2'),
                          ('comment', %s, 7, 0, null, null, null),
                          ('name', %s, 7, 0, null, null, null),
                          (null, null, null, null, 7, null, null)
                        """
                        .formatted(partitioned ? "1360.0" : "963.0000000000001", partitioned ? "496.0" : "275.0")
                        :
                        """
                        VALUES
                          ('nationkey', null, null, 0, null, '0', '9'),
                          ('regionkey', null, null, 0, null, '0', '2'),
                          ('comment', %s, null, 0, null, null, null),
                          ('name', %s, null, 0, null, null, null),
                          (null, null, null, null, 7, null, null)
                        """
                        .formatted(partitioned ? "1360.0" : "963.0000000000001", partitioned ? "496.0" : "275.0"));

        assertUpdate(withStatsOnWrite(getSession(), true), "INSERT INTO " + tableName + " SELECT * FROM tpch.sf1.nation WHERE nationkey >= 12 OR regionkey >= 3", 18);
        assertQuery(
                "SHOW STATS FOR " + tableName,
                collectOnStatsOnCreateTable
                        ?
                        """
                        VALUES
                          ('nationkey', null, 25, 0, null, '0', '24'),
                          ('regionkey', null, 5, 0, null, '0', '4'),
                          ('comment', %s, 25, 0, null, null, null),
                          ('name', %s, 25, 0, null, null, null),
                          (null, null, null, null, 25, null, null)
                        """
                        .formatted(partitioned ? "4241.0" : "2621.0", partitioned ? "1506.0" : "718.0")
                        :
                        """
                        VALUES
                          ('nationkey', null, null, 0, null, '0', '24'),
                          ('regionkey', null, null, 0, null, '0', '4'),
                          ('comment', %s, null, 0, null, null, null),
                          ('name', %s, null, 0, null, null, null),
                          (null, null, null, null, 25, null, null)
                        """
                        .formatted(partitioned ? "4241.0" : "2621.0", partitioned ? "1506.0" : "718.0"));

        assertUpdate("DROP TABLE " + tableName);
    }

    @ParameterizedTest
    @MethodSource("testCollectStatisticsOnWriteDataProvider")
    public void testCollectStatisticsOnWriteToEmptyTable(boolean collectOnStatsOnCreateTable, boolean partitioned)
    {
        String tableName = "test_collect_stats_insert_into_empty_" + collectOnStatsOnCreateTable + partitioned;

        assertUpdate(
                withStatsOnWrite(getSession(), collectOnStatsOnCreateTable),
                "CREATE TABLE " + tableName + " " +
                        (partitioned ? "WITH (partitioning=ARRAY['regionkey']) " : "") +
                        "AS TABLE tpch.sf1.nation WITH NO DATA",
                0);
        assertQuery(
                "SHOW STATS FOR " + tableName,
                """
                VALUES
                  ('nationkey', 0, 0, 1, null, null, null),
                  ('regionkey', 0, 0, 1, null, null, null),
                  ('comment', 0, 0, 1, null, null, null),
                  ('name', 0, 0, 1, null, null, null),
                  (null, null, null, null, 0, null, null)
                """);

        assertUpdate(withStatsOnWrite(getSession(), true), "INSERT INTO " + tableName + " TABLE tpch.sf1.nation", 25);
        assertQuery(
                "SHOW STATS FOR " + tableName,
                """
                VALUES
                  ('nationkey', null, 25, 0, null, '0', '24'),
                  ('regionkey', null, 5, 0, null, '0', '4'),
                  ('comment', %f, 25, 0, null, null, null),
                  ('name', %f, 25, 0, null, null, null),
                  (null, null, null, null, 25, null, null)
                """
                        .formatted(partitioned ? 3639.0 : 2087.0, partitioned ? 1212.0 : 513));

        assertUpdate("DROP TABLE " + tableName);
    }

    private Object[][] testCollectStatisticsOnWriteDataProvider()
    {
        return cartesianProduct(trueFalse(), trueFalse());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testAnalyzeAfterStatsDrift(boolean withOptimize)
    {
        String tableName = "test_analyze_stats_drift_" + withOptimize;
        Session session = withStatsOnWrite(getSession(), true);

        assertUpdate(session, "CREATE TABLE " + tableName + " AS SELECT nationkey, regionkey FROM tpch.sf1.nation", 25);
        assertQuery(
                "SHOW STATS FOR " + tableName,
                """
                VALUES
                  ('nationkey', null, 25, 0, null, '0', '24'),
                  ('regionkey', null, 5, 0, null, '0', '4'),
                  (null, null, null, null, 25, null, null)""");

        // remove two regions in multiple queries
        List<String> idsToRemove = computeActual("SELECT nationkey FROM tpch.sf1.nation WHERE regionkey IN (2, 4)").getOnlyColumn()
                .map(value -> Long.toString((Long) value))
                .collect(toImmutableList());
        for (List<String> ids : Lists.partition(idsToRemove, IntMath.divide(idsToRemove.size(), 2, UP))) {
            String idsLiteral = ids.stream().collect(joining(", ", "(", ")"));
            assertUpdate("DELETE FROM " + tableName + " WHERE nationkey IN " + idsLiteral, ids.size());
        }

        // Stats not updated during deletes
        assertQuery(
                "SHOW STATS FOR " + tableName,
                """
                VALUES
                  ('nationkey', null, 25, 0, null, '0', '24'),
                  ('regionkey', null, 5, 0, null, '0', '4'),
                  (null, null, null, null, 25, null, null)
                """);

        if (withOptimize) {
            assertUpdate("ALTER TABLE " + tableName + " EXECUTE optimize");
            assertQuery(
                    "SHOW STATS FOR " + tableName,
                    """
                    VALUES
                      ('nationkey', null, 15, 0, null, '0', '24'),
                      ('regionkey', null, 4, 0, null, '0', '3'),
                      (null, null, null, null, 15, null, null)
                    """);
        }

        // ANALYZE can be used to update stats and prevent them from drifting over time
        assertUpdate("ANALYZE " + tableName + " WITH(columns=ARRAY['nationkey'])");
        assertQuery(
                "SHOW STATS FOR " + tableName,
                withOptimize
                        ?
                        """
                        VALUES
                          ('nationkey', null, 15, 0, null, '0', '24'),
                          ('regionkey', null, 4, 0, null, '0', '3'), -- not updated yet
                          (null, null, null, null, 15, null, null)
                        """
                        :
                        // TODO row count and min/max values are incorrect as they are taken from manifest file list
                        """
                        VALUES
                          ('nationkey', null, 15, 0, null, '0', '24'),
                          ('regionkey', null, 5, 0, null, '0', '4'), -- not updated yet
                          (null, null, null, null, 25, null, null)
                        """);

        // ANALYZE all columns
        assertUpdate("ANALYZE " + tableName);
        assertQuery(
                "SHOW STATS FOR " + tableName,
                withOptimize
                        ?
                        """
                        VALUES
                          ('nationkey', null, 15, 0, null, '0', '24'),
                          ('regionkey', null, 3, 0, null, '0', '3'),
                          (null, null, null, null, 15, null, null)
                        """
                        :
                        // TODO row count and min/max values are incorrect as they are taken from manifest file list
                        """
                        VALUES
                          ('nationkey', null, 15, 0, null, '0', '24'),
                          ('regionkey', null, 3, 0, null, '0', '4'),
                          (null, null, null, null, 25, null, null)
                        """);

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testAnalyzeSomeColumns()
    {
        String tableName = "test_analyze_some_columns";
        Session noStatsOnWrite = withStatsOnWrite(getSession(), false);
        assertUpdate(noStatsOnWrite, "CREATE TABLE " + tableName + " AS SELECT * FROM tpch.sf1.nation", 25);

        // analyze NULL list of columns
        assertQueryFails("ANALYZE " + tableName + " WITH (columns = NULL)", "\\Qline 1:41: Invalid null value for catalog 'iceberg' analyze property 'columns' from [null]");

        // analyze empty list of columns
        assertQueryFails("ANALYZE " + tableName + " WITH (columns = ARRAY[])", "\\QCannot specify empty list of columns for analysis");

        // specify non-existent column
        assertQueryFails("ANALYZE " + tableName + " WITH (columns = ARRAY['nationkey', 'blah'])", "\\QInvalid columns specified for analysis: [blah]");

        // specify column with wrong case
        assertQueryFails("ANALYZE " + tableName + " WITH (columns = ARRAY['NationKey'])", "\\QInvalid columns specified for analysis: [NationKey]");

        // specify NULL column
        assertQueryFails(
                "ANALYZE " + tableName + " WITH (columns = ARRAY['nationkey', NULL])",
                "\\Qline 1:41: Unable to set catalog 'iceberg' analyze property 'columns' to [ARRAY['nationkey',null]]: Invalid null value in analyze columns property");

        // analyze nationkey and regionkey
        assertUpdate("ANALYZE " + tableName + " WITH (columns = ARRAY['nationkey', 'regionkey'])");
        assertQuery(
                "SHOW STATS FOR " + tableName,
                """
                VALUES
                  ('nationkey', null, 25, 0, null, '0', '24'),
                  ('regionkey', null, 5, 0, null, '0', '4'),
                  ('comment', 2087.0, null, 0, null, null, null),
                  ('name', 513.0, null, 0, null, null, null),
                  (null, null, null, null, 25, null, null)
                """);

        // insert modified rows
        assertUpdate(noStatsOnWrite, "INSERT INTO " + tableName + " SELECT nationkey + 25, concat(name, '1'), regionkey + 5, concat(comment, '21') FROM tpch.sf1.nation", 25);

        // perform one more analyze for nationkey and regionkey
        assertUpdate("ANALYZE " + tableName + " WITH (columns = ARRAY['nationkey', 'regionkey'])");
        assertQuery(
                "SHOW STATS FOR " + tableName,
                """
                VALUES
                  ('nationkey', null, 50, 0, null, '0', '49'),
                  ('regionkey', null, 10, 0, null, '0', '9'),
                  ('comment', 4293.0, null, 0, null, null, null),
                  ('name', 1069.0, null, 0, null, null, null),
                  (null, null, null, null, 50, null, null)
                """);

        // drop stats
        assertUpdate("ALTER TABLE " + tableName + " EXECUTE DROP_EXTENDED_STATS");

        // analyze all columns
        assertUpdate("ANALYZE " + tableName);
        assertQuery(
                "SHOW STATS FOR " + tableName,
                """
                VALUES
                  ('nationkey', null, 50, 0, null, '0', '49'),
                  ('regionkey', null, 10, 0, null, '0', '9'),
                  ('comment', 4293.0, 50, 0, null, null, null),
                  ('name', 1069.0, 50, 0, null, null, null),
                  (null, null, null, null, 50, null, null)
                """);

        // insert modified rows
        assertUpdate(noStatsOnWrite, "INSERT INTO " + tableName + " SELECT nationkey + 50, concat(name, '2'), regionkey + 10, concat(comment, '22') FROM tpch.sf1.nation", 25);

        // without ANALYZE all stats but NDV should be updated
        assertQuery(
                "SHOW STATS FOR " + tableName,
                """
                VALUES
                  ('nationkey', null, 50, 0, null, '0', '74'),
                  ('regionkey', null, 10, 0, null, '0', '14'),
                  ('comment', 6482.0, 50, 0, null, null, null),
                  ('name', 1625.0, 50, 0, null, null, null),
                  (null, null, null, null, 75, null, null)
                """);

        // reanalyze with a subset of columns
        assertUpdate("ANALYZE " + tableName + " WITH (columns = ARRAY['nationkey', 'regionkey'])");
        assertQuery(
                "SHOW STATS FOR " + tableName,
                """
                VALUES
                  ('nationkey', null, 75, 0, null, '0', '74'),
                  ('regionkey', null, 15, 0, null, '0', '14'),
                  ('comment', 6482.0, 50, 0, null, null, null), -- result of previous analyze
                  ('name', 1625.0, 50, 0, null, null, null), -- result of previous analyze
                  (null, null, null, null, 75, null, null)
                """);

        // analyze all columns
        assertUpdate("ANALYZE " + tableName);
        assertQuery(
                "SHOW STATS FOR " + tableName,
                """
                VALUES
                  ('nationkey', null, 75, 0, null, '0', '74'),
                  ('regionkey', null, 15, 0, null, '0', '14'),
                  ('comment', 6482.0, 75, 0, null, null, null),
                  ('name', 1625.0, 75, 0, null, null, null),
                  (null, null, null, null, 75, null, null)
                """);

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testAnalyzeSnapshot()
    {
        String tableName = "test_analyze_snapshot_" + randomNameSuffix();

        assertUpdate("CREATE TABLE " + tableName + " (a) AS VALUES 11", 1);
        long snapshotId = getCurrentSnapshotId(tableName);
        assertUpdate("INSERT INTO " + tableName + " VALUES 22", 1);
        assertThat(query("ANALYZE \"%s@%d\"".formatted(tableName, snapshotId)))
                .failure().hasMessage(format("line 1:1: Table 'iceberg.tpch.\"%s@%s\"' does not exist", tableName, snapshotId));
        assertThat(query("SELECT * FROM " + tableName))
                .matches("VALUES 11, 22");

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testAnalyzeSystemTable()
    {
        assertThat(query("ANALYZE \"nation$files\""))
                // The error message isn't clear to the user, but it doesn't matter
                .nonTrinoExceptionFailure().hasMessage("Cannot record write for catalog not part of transaction");
        assertThat(query("ANALYZE \"nation$snapshots\""))
                // The error message isn't clear to the user, but it doesn't matter
                .nonTrinoExceptionFailure().hasMessage("Cannot record write for catalog not part of transaction");
    }

    @Test
    public void testDropExtendedStats()
    {
        String tableName = "test_drop_extended_stats";
        assertUpdate("CREATE TABLE " + tableName + " AS SELECT * FROM tpch.sf1.nation", 25);

        String baseStats =
                """
                VALUES
                  ('nationkey', null, null, 0, null, '0', '24'),
                  ('regionkey', null, null, 0, null, '0', '4'),
                  ('comment', 2087.0, null, 0, null, null, null),
                  ('name',  513.0, null, 0, null, null, null),
                  (null,  null, null, null, 25, null, null)
                """;
        String extendedStats =
                """
                VALUES
                  ('nationkey', null, 25, 0, null, '0', '24'),
                  ('regionkey', null, 5, 0, null, '0', '4'),
                  ('comment', 2087.0, 25, 0, null, null, null),
                  ('name',  513.0, 25, 0, null, null, null),
                  (null,  null, null, null, 25, null, null)
                """;

        assertQuery("SHOW STATS FOR " + tableName, extendedStats);

        // Dropping extended stats clears distinct count and leaves other stats alone
        assertThat(query("ALTER TABLE " + tableName + " EXECUTE DROP_EXTENDED_STATS"))
                .matches("VALUES (VARCHAR 'removed_statistics_count', BIGINT '1')");
        assertQuery("SHOW STATS FOR " + tableName, baseStats);

        // Re-analyzing should work
        assertUpdate("ANALYZE " + tableName);
        assertQuery("SHOW STATS FOR " + tableName, extendedStats);

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testDropMissingStats()
    {
        String tableName = "test_drop_missing_stats";
        assertUpdate("CREATE TABLE " + tableName + " AS SELECT * FROM tpch.sf1.nation", 25);

        // When there are no extended stats, the procedure should have no effect
        assertUpdate("ALTER TABLE " + tableName + " EXECUTE DROP_EXTENDED_STATS");
        assertQuery(
                "SHOW STATS FOR " + tableName,
                """
                VALUES
                  ('nationkey', null, null, 0, null, '0', '24'),
                  ('regionkey', null, null, 0, null, '0', '4'),
                  ('comment', 2087.0, null, 0, null, null, null),
                  ('name',  513.0, null, 0, null, null, null),
                  (null,  null, null, null, 25, null, null)
                """);

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testDropStatsAccessControl()
    {
        String catalog = getSession().getCatalog().orElseThrow();
        String schema = getSession().getSchema().orElseThrow();
        String tableName = "test_deny_drop_stats";
        assertUpdate("CREATE TABLE " + tableName + " AS SELECT * FROM tpch.sf1.nation", 25);

        assertAccessDenied(
                "ALTER TABLE " + tableName + " EXECUTE DROP_EXTENDED_STATS",
                "Cannot execute table procedure DROP_EXTENDED_STATS on iceberg.tpch.test_deny_drop_stats",
                privilege(format("%s.%s.%s.DROP_EXTENDED_STATS", catalog, schema, tableName), EXECUTE_TABLE_PROCEDURE));

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testDropStatsSnapshot()
    {
        String tableName = "test_drop_stats_snapshot_" + randomNameSuffix();

        assertUpdate("CREATE TABLE " + tableName + " (a) AS VALUES 11", 1);
        long snapshotId = getCurrentSnapshotId(tableName);
        assertUpdate("INSERT INTO " + tableName + " VALUES 22", 1);
        assertThat(query("ALTER TABLE \"%s@%d\" EXECUTE DROP_EXTENDED_STATS".formatted(tableName, snapshotId)))
                .failure().hasMessage(format("line 1:7: Table 'iceberg.tpch.\"%s@%s\"' does not exist", tableName, snapshotId));
        assertThat(query("SELECT * FROM " + tableName))
                .matches("VALUES 11, 22");

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testDropStatsSystemTable()
    {
        assertThat(query("ALTER TABLE \"nation$files\" EXECUTE DROP_EXTENDED_STATS"))
                .failure().hasMessage("This connector does not support table procedures");
        assertThat(query("ALTER TABLE \"nation$snapshots\" EXECUTE DROP_EXTENDED_STATS"))
                .failure().hasMessage("This connector does not support table procedures");
    }

    @Test
    public void testAnalyzeAndRollbackToSnapshot()
    {
        String schema = getSession().getSchema().orElseThrow();
        String tableName = "test_analyze_and_rollback";
        assertUpdate("CREATE TABLE " + tableName + " AS SELECT * FROM tpch.sf1.nation", 25);
        long createSnapshot = getCurrentSnapshotId(tableName);
        assertUpdate("ANALYZE " + tableName);
        long analyzeSnapshot = getCurrentSnapshotId(tableName);
        // ANALYZE currently does not create a new snapshot
        assertThat(analyzeSnapshot).isEqualTo(createSnapshot);

        assertUpdate("INSERT INTO " + tableName + " SELECT * FROM tpch.sf1.nation WHERE nationkey = 1", 1);
        assertThat(getCurrentSnapshotId(tableName))
                .isNotEqualTo(createSnapshot);
        // NDV information present after INSERT
        assertQuery(
                "SHOW STATS FOR " + tableName,
                """
                VALUES
                  ('nationkey', null, 25, 0, null, '0', '24'),
                  ('regionkey', null, 5, 0, null, '0', '4'),
                  ('comment', 2389.0, 25, 0, null, null, null),
                  ('name',  637.0, 25, 0, null, null, null),
                  (null,  null, null, null, 26, null, null)
                """);

        assertUpdate(format("ALTER TABLE %s.%s EXECUTE rollback_to_snapshot(%s)", schema, tableName, createSnapshot));
        // NDV information still present after rollback_to_snapshot
        assertQuery(
                "SHOW STATS FOR " + tableName,
                """
                VALUES
                  ('nationkey', null, 25, 0, null, '0', '24'),
                  ('regionkey', null, 5, 0, null, '0', '4'),
                  ('comment', 2087.0, 25, 0, null, null, null),
                  ('name',  513.0, 25, 0, null, null, null),
                  (null,  null, null, null, 25, null, null)
                """);

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testAnalyzeAndDeleteOrphanFiles()
    {
        String tableName = "test_analyze_and_delete_orphan_files";
        assertUpdate("CREATE TABLE " + tableName + " AS SELECT * FROM tpch.sf1.nation", 25);
        assertUpdate("ANALYZE " + tableName);

        assertQuerySucceeds(
                Session.builder(getSession())
                        .setCatalogSessionProperty("iceberg", "remove_orphan_files_min_retention", "0s")
                        .build(),
                "ALTER TABLE " + tableName + " EXECUTE REMOVE_ORPHAN_FILES (retention_threshold => '0s')");
        // NDV information still present
        assertQuery(
                "SHOW STATS FOR " + tableName,
                """
                VALUES
                  ('nationkey', null, 25, 0, null, '0', '24'),
                  ('regionkey', null, 5, 0, null, '0', '4'),
                  ('comment', 2087.0, 25, 0, null, null, null),
                  ('name',  513.0, 25, 0, null, null, null),
                  (null,  null, null, null, 25, null, null)
                """);

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testEmptyNoScalarColumns()
    {
        // Currently, only scalar columns can be analyzed
        String tableName = "empty_table_without_scalar_columns";

        assertUpdate("CREATE TABLE " + tableName + " (a row(x integer), b row(y varchar))");
        assertQuery(
                "SHOW STATS FOR " + tableName,
                """
                VALUES
                  ('a', 0, 0, 1, null, null, null),
                  ('b', 0, 0, 1, null, null, null),
                  (null,  null, null, null, 0, null, null)
                """);

        // On empty table
        assertQueryFails("ANALYZE " + tableName + " WITH (columns = ARRAY[])", "Cannot specify empty list of columns for analysis");
        assertQueryFails("ANALYZE " + tableName + " WITH (columns = ARRAY['a'])", "Invalid columns specified for analysis: \\[a]");
        assertQueryFails("ANALYZE " + tableName + " WITH (columns = ARRAY['a.x'])", "Invalid columns specified for analysis: \\[a.x]");
        assertQueryFails("ANALYZE " + tableName + " WITH (columns = ARRAY['b'])", "Invalid columns specified for analysis: \\[b]");
        assertUpdate("ANALYZE " + tableName);
        assertQuery(
                "SHOW STATS FOR " + tableName,
                """
                VALUES
                  ('a', 0, 0, 1, null, null, null),
                  ('b', 0, 0, 1, null, null, null),
                  (null,  null, null, null, 0, null, null)
                """);

        // write with stats collection
        assertUpdate(
                withStatsOnWrite(getSession(), true),
                "INSERT INTO " + tableName + " VALUES (ROW(52), ROW('hot')), (ROW(53), ROW('dog'))",
                2);
        assertQuery(
                "SHOW STATS FOR " + tableName,
                """
                VALUES
                  ('a', null, null, null, null, null, null),
                  ('b', null, null, null, null, null, null),
                  (null,  null, null, null, 2, null, null)
                """);

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testNoScalarColumns()
    {
        // Currently, only scalar columns can be analyzed
        String tableName = "table_without_scalar_columns";

        assertUpdate("CREATE TABLE " + tableName + " (a row(x integer), b row(y varchar))");
        assertUpdate(
                withStatsOnWrite(getSession(), false),
                "INSERT INTO " + tableName + " VALUES (ROW(42), ROW('ala')), (ROW(43), ROW('has a cat'))",
                2);
        assertQuery(
                "SHOW STATS FOR " + tableName,
                """
                VALUES
                  ('a', null, null, null, null, null, null),
                  ('b', null, null, null, null, null, null),
                  (null,  null, null, null, 2, null, null)
                """);

        // On non-empty table
        assertQueryFails("ANALYZE " + tableName + " WITH (columns = ARRAY[])", "Cannot specify empty list of columns for analysis");
        assertQueryFails("ANALYZE " + tableName + " WITH (columns = ARRAY['a'])", "Invalid columns specified for analysis: \\[a]");
        assertQueryFails("ANALYZE " + tableName + " WITH (columns = ARRAY['a.x'])", "Invalid columns specified for analysis: \\[a.x]");
        assertQueryFails("ANALYZE " + tableName + " WITH (columns = ARRAY['b'])", "Invalid columns specified for analysis: \\[b]");
        assertUpdate("ANALYZE " + tableName);
        assertQuery(
                "SHOW STATS FOR " + tableName,
                """
                VALUES
                  ('a', null, null, null, null, null, null),
                  ('b', null, null, null, null, null, null),
                  (null,  null, null, null, 2, null, null)
                """);

        // write with stats collection
        assertUpdate(
                withStatsOnWrite(getSession(), true),
                "INSERT INTO " + tableName + " VALUES (ROW(52), ROW('hot')), (ROW(53), ROW('dog'))",
                2);
        assertQuery(
                "SHOW STATS FOR " + tableName,
                """
                VALUES
                  ('a', null, null, null, null, null, null),
                  ('b', null, null, null, null, null, null),
                  (null,  null, null, null, 4, null, null)
                """);

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testShowStatsAsOf()
    {
        Session writeSession = withStatsOnWrite(getSession(), false);
        assertUpdate(writeSession, "CREATE TABLE show_stats_as_of(key integer)");

        assertUpdate(writeSession, "INSERT INTO show_stats_as_of VALUES 3", 1);
        long beforeAnalyzedSnapshot = getCurrentSnapshotId("show_stats_as_of");

        assertUpdate(writeSession, "INSERT INTO show_stats_as_of VALUES 4", 1);
        assertUpdate("ANALYZE show_stats_as_of");
        long analyzedSnapshot = getCurrentSnapshotId("show_stats_as_of");

        assertUpdate(writeSession, "INSERT INTO show_stats_as_of VALUES 5", 1);
        long laterSnapshot = getCurrentSnapshotId("show_stats_as_of");

        assertQuery(
                "SHOW STATS FOR (SELECT * FROM show_stats_as_of FOR VERSION AS OF " + beforeAnalyzedSnapshot + ")",
                """
                VALUES
                  ('key', null, null, 0, null, '3', '3'), -- NDV not present, as ANALYZE was run on a later snapshot
                  (null,  null, null, null, 1, null, null)
                """);

        assertQuery(
                "SHOW STATS FOR (SELECT * FROM show_stats_as_of FOR VERSION AS OF " + analyzedSnapshot + ")",
                """
                VALUES
                  ('key', null, 2, 0, null, '3', '4'), -- NDV present, this is the snapshot ANALYZE was run for
                  (null,  null, null, null, 2, null, null)
                """);

        assertQuery(
                "SHOW STATS FOR (SELECT * FROM show_stats_as_of FOR VERSION AS OF " + laterSnapshot + ")",
                """
                VALUES
                  ('key', null, 2, 0, null, '3', '5'), -- NDV present, stats "inherited" from previous snapshot
                  (null,  null, null, null, 3, null, null)
                """);

        assertUpdate("DROP TABLE show_stats_as_of");
    }

    @Test
    public void testShowStatsAsOfBeforeDropColumn()
    {
        String tableName = "show_stats_as_of_before_drop_column_" + randomNameSuffix();
        Session writeSession = withStatsOnWrite(getSession(), false);
        assertUpdate(writeSession, "CREATE TABLE " + tableName + " (key integer, value integer)");
        assertUpdate(writeSession, "INSERT INTO " + tableName + " VALUES (1, 10), (2, 20)", 2);
        long snapshotId = getCurrentSnapshotId(tableName);
        assertUpdate("ALTER TABLE " + tableName + " DROP COLUMN value");

        // The statistics of a dropped column are still reported for a snapshot taken before the drop
        assertQuery(
                "SHOW STATS FOR (SELECT * FROM " + tableName + " FOR VERSION AS OF " + snapshotId + ")",
                """
                VALUES
                  ('key', null, null, 0, null, '1', '2'),
                  ('value', null, null, 0, null, '10', '20'),
                  (null, null, null, null, 2, null, null)
                """);

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testShowStatsReplaceTable()
    {
        try (TestTable table = newTrinoTable("show_stats_after_replace_table_", "AS SELECT 1 a, 2 b")) {
            assertThat(query("SHOW STATS FOR " + table.getName()))
                    .skippingTypesCheck()
                    .matches(
                            """
                            VALUES
                            ('a', null, 1e0, 0e0, NULL, '1', '1'),
                            ('b', null, 1e0, 0e0, NULL, '2', '2'),
                            (NULL, NULL, NULL, NULL, 1e0, NULL, NULL)
                            """);

            assertUpdate("CREATE OR REPLACE TABLE " + table.getName() + " AS SELECT 3 x, 4 y", 1);
            assertThat(query("SHOW STATS FOR " + table.getName()))
                    .skippingTypesCheck()
                    .matches(
                            """
                            VALUES
                            ('x', null, 1e0, 0e0, NULL, '3', '3'),
                            ('y', null, 1e0, 0e0, NULL, '4', '4'),
                            (NULL, NULL, NULL, NULL, 1e0, NULL, NULL)
                            """);
        }
    }

    @Test
    public void testShowStatsAfterExpiration()
    {
        String catalog = getSession().getCatalog().orElseThrow();
        Session writeSession = withStatsOnWrite(getSession(), false);

        assertUpdate(writeSession, "CREATE TABLE show_stats_after_expiration(key integer)");
        // create several snapshots
        assertUpdate(writeSession, "INSERT INTO show_stats_after_expiration VALUES 1", 1);
        assertUpdate(writeSession, "INSERT INTO show_stats_after_expiration VALUES 2", 1);
        assertUpdate(writeSession, "INSERT INTO show_stats_after_expiration VALUES 3", 1);

        long beforeAnalyzedSnapshot = getCurrentSnapshotId("show_stats_after_expiration");

        assertUpdate(
                Session.builder(getSession())
                        .setCatalogSessionProperty(catalog, EXPIRE_SNAPSHOTS_MIN_RETENTION, "0s")
                        .build(),
                "ALTER TABLE show_stats_after_expiration EXECUTE expire_snapshots(retention_threshold => '0d')");
        assertThat(query("SELECT count(*) FROM \"show_stats_after_expiration$snapshots\""))
                .matches("VALUES BIGINT '1'");

        assertUpdate(writeSession, "INSERT INTO show_stats_after_expiration VALUES 4", 1);
        assertUpdate("ANALYZE show_stats_after_expiration");
        long analyzedSnapshot = getCurrentSnapshotId("show_stats_after_expiration");

        assertUpdate(writeSession, "INSERT INTO show_stats_after_expiration VALUES 5", 1);
        long laterSnapshot = getCurrentSnapshotId("show_stats_after_expiration");

        assertQuery(
                "SHOW STATS FOR (SELECT * FROM show_stats_after_expiration FOR VERSION AS OF " + beforeAnalyzedSnapshot + ")",
                """
                VALUES
                  ('key', null, null, 0, null, '1', '3'), -- NDV not present, as ANALYZE was run on a later snapshot
                  (null,  null, null, null, 3, null, null)
                """);

        assertQuery(
                "SHOW STATS FOR (SELECT * FROM show_stats_after_expiration FOR VERSION AS OF " + analyzedSnapshot + ")",
                """
                VALUES
                  ('key', null, 4, 0, null, '1', '4'), -- NDV present, this is the snapshot ANALYZE was run for
                  (null,  null, null, null, 4, null, null)
                """);

        assertQuery(
                "SHOW STATS FOR (SELECT * FROM show_stats_after_expiration FOR VERSION AS OF " + laterSnapshot + ")",
                """
                VALUES
                  ('key', null, 4, 0, null, '1', '5'), -- NDV present, stats "inherited" from previous snapshot
                  (null,  null, null, null, 5, null, null)
                """);

        // Same as laterSnapshot but implicitly
        assertQuery(
                "SHOW STATS FOR show_stats_after_expiration",
                """
                VALUES
                  ('key', null, 4, 0, null, '1', '5'), -- NDV present, stats "inherited" from previous snapshot
                  (null,  null, null, null, 5, null, null)
                """);

        // Re-analyzing after snapshot expired
        assertUpdate("ANALYZE show_stats_after_expiration");

        assertQuery(
                "SHOW STATS FOR show_stats_after_expiration",
                """
                VALUES
                  ('key', null, 5, 0, null, '1', '5'), -- NDV present, stats "inherited" from previous snapshot
                  (null,  null, null, null, 5, null, null)
                """);

        assertUpdate("DROP TABLE show_stats_after_expiration");
    }

    @Test
    public void testShowStatsAfterOptimize()
    {
        String tableName = "show_stats_after_optimize_" + randomNameSuffix();

        String catalog = getSession().getCatalog().orElseThrow();
        Session writeSession = withStatsOnWrite(getSession(), false);
        Session minimalSnapshotRetentionSession = Session.builder(getSession())
                .setCatalogSessionProperty(catalog, EXPIRE_SNAPSHOTS_MIN_RETENTION, "0s")
                .build();

        String expireSnapshotQuery = "ALTER TABLE " + tableName + " EXECUTE expire_snapshots(retention_threshold => '0d')";

        assertUpdate(writeSession, "CREATE TABLE " + tableName + "(key integer)");
        // create several snapshots
        assertUpdate(writeSession, "INSERT INTO " + tableName + " VALUES 1", 1);
        assertUpdate(writeSession, "INSERT INTO " + tableName + " VALUES 2", 1);
        assertUpdate(writeSession, "INSERT INTO " + tableName + " VALUES 3", 1);

        assertUpdate("ANALYZE " + tableName);
        assertUpdate(writeSession, "INSERT INTO " + tableName + " VALUES 4", 1);

        assertQuery(
                "SHOW STATS FOR " + tableName,
                """
                VALUES
                  ('key', null, 3, 0, null, '1', '4'), -- NDV present, stats "inherited" from previous snapshot
                  (null,  null, null, null, 4, null, null)
                """);

        assertUpdate(minimalSnapshotRetentionSession, expireSnapshotQuery);

        // NDV is retained after expire_snapshot as stats are carried forward from previous snapshot
        assertQuery(
                "SHOW STATS FOR " + tableName,
                """
                VALUES
                  ('key', null, 3, 0, null, '1', '4'), -- NDV retained as stats were carried forward from previous snapshot
                  (null,  null, null, null, 4, null, null)
                """);

        assertUpdate("ANALYZE " + tableName);

        assertQuery(
                "SHOW STATS FOR " + tableName,
                """
                VALUES
                  ('key', null, 4, 0, null, '1', '4'), -- NDV present
                  (null,  null, null, null, 4, null, null)
                """);

        // Optimize should rewrite stats file
        assertUpdate("ALTER TABLE " + tableName + " EXECUTE optimize");
        assertUpdate(minimalSnapshotRetentionSession, expireSnapshotQuery);

        assertQuery(
                "SHOW STATS FOR " + tableName,
                """
                VALUES
                  ('key', null, 4, 0, null, '1', '4'), -- NDV present
                  (null,  null, null, null, 4, null, null)
                """);

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testOptimizeWithoutPreexistingStatistics()
    {
        String tableName = "test_optimize_no_stats_" + randomNameSuffix();
        Session writeSession = withStatsOnWrite(getSession(), false);

        assertUpdate(writeSession, "CREATE TABLE " + tableName + " (key integer)");
        assertUpdate(writeSession, "INSERT INTO " + tableName + " VALUES 1, 2, 3", 3);
        // Delete forces OPTIMIZE to actually rewrite the file (a lone file with no deletions is skipped)
        assertUpdate(writeSession, "DELETE FROM " + tableName + " WHERE key = 1", 1);

        // OPTIMIZE with no prior ANALYZE — must not write a statistics file
        assertUpdate("ALTER TABLE " + tableName + " EXECUTE optimize");

        assertThat(loadIcebergTable(tableName).statisticsFiles()).isEmpty();

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testOptimizeWithEmptyPreexistingStatistics()
            throws Exception
    {
        String tableName = "test_optimize_empty_stats_" + randomNameSuffix();
        Session writeSession = withStatsOnWrite(getSession(), false);

        assertUpdate(writeSession, "CREATE TABLE " + tableName + " (key integer)");
        assertUpdate(writeSession, "INSERT INTO " + tableName + " VALUES 1, 2, 3", 3);
        // Delete forces OPTIMIZE to actually rewrite the file (a lone file with no deletions is skipped)
        assertUpdate(writeSession, "DELETE FROM " + tableName + " WHERE key = 1", 1);

        // Register an empty statistics file (no blobs) for the current snapshot by writing a real Puffin file.
        // Iceberg silently discards GenericStatisticsFile registrations with empty blob lists if no physical file exists.
        BaseTable icebergTable = loadIcebergTable(tableName);
        long snapshotId = icebergTable.currentSnapshot().snapshotId();
        TableOperations ops = icebergTable.operations();
        String statsPath = ops.metadataFileLocation("empty-stats-" + randomNameSuffix() + ".stats");
        try (PuffinWriter writer = Puffin.write(ops.io().newOutputFile(statsPath)).build()) {
            writer.finish();
            StatisticsFile emptyStatsFile = new GenericStatisticsFile(snapshotId, statsPath, writer.fileSize(), writer.footerSize(), ImmutableList.of());
            icebergTable.updateStatistics()
                    .setStatistics(emptyStatsFile)
                    .commit();
        }
        icebergTable.refresh();

        List<StatisticsFile> statisticsFiles = icebergTable.statisticsFiles();
        assertThat(statisticsFiles).hasSize(1);

        // OPTIMIZE with an empty pre-existing statistics file — must not write a new statistics file
        assertUpdate("ALTER TABLE " + tableName + " EXECUTE optimize");

        icebergTable.refresh();
        assertThat(icebergTable.statisticsFiles()).hasSize(1);
        assertEqualsIgnoreOrder(icebergTable.statisticsFiles(), statisticsFiles);

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testStatsAfterDeletingAllRows()
    {
        String tableName = "test_stats_after_deleting_all_rows_";
        assertUpdate("CREATE TABLE " + tableName + " AS SELECT * FROM tpch.sf1.nation", 25);

        assertThat(query("SHOW STATS FOR " + tableName))
                .result()
                .projected("column_name", "distinct_values_count", "row_count")
                .skippingTypesCheck()
                .containsAll("VALUES " +
                        "('nationkey', DOUBLE '25', null), " +
                        "('name', DOUBLE '25', null), " +
                        "('regionkey', DOUBLE '5', null), " +
                        "('comment', DOUBLE '25', null), " +
                        "(null, null, DOUBLE '25')");
        assertUpdate("DELETE FROM " + tableName + " WHERE nationkey < 50", 25);
        assertThat(query("SHOW STATS FOR " + tableName))
                .result()
                .projected("column_name", "distinct_values_count", "row_count")
                .skippingTypesCheck()
                .containsAll("VALUES " +
                        "('nationkey', DOUBLE '25', null), " +
                        "('name', DOUBLE '25', null), " +
                        "('regionkey', DOUBLE '5', null), " +
                        "('comment', DOUBLE '25', null), " +
                        "(null, null, DOUBLE '25')");
    }

    @Test
    public void testShowStatsAfterUpdateAndExpireSnapshots()
    {
        assertStatsRetainedAfterWriteAndExpireSnapshots("UPDATE %s SET comment = 'updated' WHERE nationkey = 1");
    }

    @Test
    public void testShowStatsAfterDeleteAndExpireSnapshots()
    {
        assertStatsRetainedAfterWriteAndExpireSnapshots("DELETE FROM %s WHERE nationkey = 1");
    }

    @Test
    public void testShowStatsAfterMergeAndExpireSnapshots()
    {
        assertStatsRetainedAfterWriteAndExpireSnapshots(
                "MERGE INTO %s t USING (SELECT 1 AS nationkey, 'new comment' AS comment) s " +
                        "ON t.nationkey = s.nationkey " +
                        "WHEN MATCHED THEN UPDATE SET comment = s.comment");
    }

    private void assertStatsRetainedAfterWriteAndExpireSnapshots(String writeStatementTemplate)
    {
        String tableName = "test_stats_expire_" + randomNameSuffix();
        String catalog = getSession().getCatalog().orElseThrow();
        Session minimalSnapshotRetentionSession = Session.builder(getSession())
                .setCatalogSessionProperty(catalog, EXPIRE_SNAPSHOTS_MIN_RETENTION, "0s")
                .build();
        String expireSnapshotQuery = "ALTER TABLE " + tableName + " EXECUTE expire_snapshots(retention_threshold => '0d')";

        assertUpdate("CREATE TABLE " + tableName + " AS SELECT * FROM tpch.sf1.nation", 25);
        assertUpdate(writeStatementTemplate.formatted(tableName), 1);

        assertNationTableDistinctValuesCount(tableName);

        assertUpdate(minimalSnapshotRetentionSession, expireSnapshotQuery);

        assertNationTableDistinctValuesCount(tableName);

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testInsertCollectsNdvAfterExpireSnapshots()
    {
        String tableName = "test_insert_collects_ndv_after_expire_" + randomNameSuffix();
        String catalog = getSession().getCatalog().orElseThrow();
        Session minimalSnapshotRetentionSession = Session.builder(getSession())
                .setCatalogSessionProperty(catalog, EXPIRE_SNAPSHOTS_MIN_RETENTION, "0s")
                .build();
        String expireSnapshotQuery = "ALTER TABLE " + tableName + " EXECUTE expire_snapshots(retention_threshold => '0d')";

        assertUpdate("CREATE TABLE " + tableName + " AS SELECT * FROM tpch.sf1.nation", 25);
        assertUpdate("UPDATE " + tableName + " SET comment = 'changed' WHERE nationkey = 2", 1);
        assertUpdate(minimalSnapshotRetentionSession, expireSnapshotQuery);

        assertUpdate("INSERT INTO " + tableName + " SELECT nationkey + 25, name, regionkey, comment FROM tpch.sf1.nation", 25);

        assertThat(query("SHOW STATS FOR " + tableName))
                .result()
                .projected("column_name", "distinct_values_count")
                .skippingTypesCheck()
                .containsAll("VALUES ('nationkey', DOUBLE '50.0')");

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testShowStatsAfterIntermediateAncestorExpireSnapshots()
    {
        String tableName = "test_stats_expire_intermediate_" + randomNameSuffix();
        String catalog = getSession().getCatalog().orElseThrow();
        Session minimalSnapshotRetentionSession = Session.builder(getSession())
                .setCatalogSessionProperty(catalog, EXPIRE_SNAPSHOTS_MIN_RETENTION, "0s")
                .build();

        assertUpdate("CREATE TABLE " + tableName + " AS SELECT * FROM tpch.sf1.nation", 25);
        BaseTable icebergTable = loadIcebergTable(tableName);
        long initialSnapshotId = icebergTable.currentSnapshot().snapshotId();
        icebergTable.manageSnapshots()
                .createBranch("initial_stats_branch", initialSnapshotId)
                .commit();
        assertUpdate("UPDATE " + tableName + " SET comment = 'updated 1' WHERE nationkey = 1", 1);
        assertUpdate("UPDATE " + tableName + " SET comment = 'updated 2' WHERE nationkey = 2", 1);

        assertUpdate(minimalSnapshotRetentionSession, "ALTER TABLE " + tableName + " EXECUTE expire_snapshots(retention_threshold => '0d')");

        assertNationTableDistinctValuesCount(tableName);

        assertUpdate("DROP TABLE " + tableName);
    }

    private void assertNationTableDistinctValuesCount(String tableName)
    {
        assertThat(query("SHOW STATS FOR " + tableName))
                .result()
                .projected("column_name", "distinct_values_count")
                .skippingTypesCheck()
                .containsAll("VALUES " +
                        "('nationkey', DOUBLE '25.0'), " +
                        "('name', DOUBLE '25.0'), " +
                        "('regionkey', DOUBLE '5.0'), " +
                        "('comment', DOUBLE '25.0'), " +
                        "(null, null)");
    }

    @Test
    public void testNaN()
    {
        String tableName = "test_nan";
        assertUpdate("CREATE TABLE " + tableName + " AS SELECT 1 AS c1, double 'NaN' AS c2", 1);
        assertQuery(
                "SHOW STATS FOR " + tableName,
                """
                VALUES
                  ('c1', null, 1.0, 0.0, null, 1, 1),
                  ('c2', null, 1.0, 0.0, null, null, null),
                  (null, null, null, null, 1.0, null, null)
                """);
    }

    @Test
    public void testNestedColumnDataSize()
    {
        String tableName = "test_nested_column_data_size_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " (id integer, r row(x integer, y varchar), a array(row(k varchar, v bigint)), m map(varchar, varchar))");
        assertUpdate(
                "INSERT INTO " + tableName + " VALUES " +
                        "(1, ROW(1, 'one'), ARRAY[ROW('a', 1)], MAP(ARRAY['k1'], ARRAY['v1'])), " +
                        "(2, ROW(2, 'two'), ARRAY[ROW('b', 2), ROW('c', 3)], MAP(ARRAY['k2', 'k3'], ARRAY['v2', 'v3']))",
                2);

        // Iceberg tracks column sizes only for leaf fields, so the data size of a nested column is derived from them
        assertThat(nestedColumnDataSize(tableName, "r")).isEqualTo(Estimate.of(152));
        assertThat(nestedColumnDataSize(tableName, "a")).isEqualTo(Estimate.of(185));
        assertThat(nestedColumnDataSize(tableName, "m")).isEqualTo(Estimate.of(326));

        // Each INSERT adds a manifest. With enough manifests, they are decoded in parallel and the statistics are merged
        for (int i = 0; i < TableStatisticsReader.INLINE_MANIFEST_DECODE_THRESHOLD; i++) {
            assertUpdate("INSERT INTO " + tableName + " VALUES (3, ROW(3, 'three'), ARRAY[ROW('d', 4)], MAP(ARRAY['k4'], ARRAY['v4']))", 1);
        }
        assertThat(nestedColumnDataSize(tableName, "r")).isEqualTo(Estimate.of(656));
        assertThat(nestedColumnDataSize(tableName, "a")).isEqualTo(Estimate.of(737));
        assertThat(nestedColumnDataSize(tableName, "m")).isEqualTo(Estimate.of(1358));

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testNestedColumnDataSizeWithOrcFiles()
    {
        String tableName = "test_nested_column_data_size_orc_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " (r row(x integer, y varchar)) WITH (format = 'ORC')");
        assertUpdate("INSERT INTO " + tableName + " VALUES ROW(ROW(1, 'one')), ROW(ROW(2, 'two'))", 2);
        assertUpdate("ALTER TABLE " + tableName + " SET PROPERTIES format = 'PARQUET'");
        assertUpdate("INSERT INTO " + tableName + " VALUES ROW(ROW(3, 'three'))", 1);

        // ORC files have no column sizes, so a sum of the Parquet files only would underestimate the size
        assertThat(nestedColumnDataSize(tableName, "r")).isEqualTo(Estimate.unknown());

        // With enough manifests, they are decoded in parallel and the unknown size is kept when the statistics are merged
        for (int i = 0; i < TableStatisticsReader.INLINE_MANIFEST_DECODE_THRESHOLD; i++) {
            assertUpdate("INSERT INTO " + tableName + " VALUES ROW(ROW(4, 'four'))", 1);
        }
        assertThat(nestedColumnDataSize(tableName, "r")).isEqualTo(Estimate.unknown());

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testNestedColumnDataSizeWithMetricsModeNone()
    {
        String tableName = "test_nested_column_data_size_metrics_none_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " (r row(x bigint, y varchar))");
        // Columns beyond the default limit of a wide table also have metrics mode none
        loadIcebergTable(tableName).updateProperties()
                .set("write.metadata.metrics.column.r.x", "none")
                .commit();
        assertUpdate("INSERT INTO " + tableName + " VALUES ROW(ROW(1, 'one')), ROW(ROW(2, 'two'))", 2);

        // Trino's Parquet writer records the metrics of all leaves regardless of the metrics mode
        assertThat(nestedColumnDataSize(tableName, "r")).isEqualTo(Estimate.of(160));

        // Other writers record no metrics for the leaf, and a sum over the other leaves would underestimate the size
        int leafId = loadIcebergTable(tableName).schema().findField("r.x").fieldId();
        replaceDataFileMetrics(tableName, dataFile -> new Metrics(
                dataFile.recordCount(),
                Maps.filterKeys(dataFile.columnSizes(), fieldId -> fieldId != leafId),
                Maps.filterKeys(dataFile.valueCounts(), fieldId -> fieldId != leafId),
                Maps.filterKeys(dataFile.nullValueCounts(), fieldId -> fieldId != leafId),
                dataFile.nanValueCounts(),
                dataFile.lowerBounds(),
                dataFile.upperBounds()));
        assertThat(nestedColumnDataSize(tableName, "r")).isEqualTo(Estimate.unknown());

        // The leaf existed when the file was written, so the size stays unknown after the metrics mode changes
        loadIcebergTable(tableName).updateProperties()
                .remove("write.metadata.metrics.column.r.x")
                .commit();
        assertThat(nestedColumnDataSize(tableName, "r")).isEqualTo(Estimate.unknown());

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testNestedColumnDataSizeWithFileWrittenWithMetricsModeNone()
    {
        String tableName = "test_nested_column_data_size_file_metrics_none_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " (r row(x bigint, y varchar))");
        assertUpdate("INSERT INTO " + tableName + " VALUES ROW(ROW(1, 'one')), ROW(ROW(2, 'two'))", 2);
        assertThat(nestedColumnDataSize(tableName, "r")).isEqualTo(Estimate.of(160));

        // A Parquet file written with metrics mode none for a leaf has its size but no value count, as ParquetUtil.footerMetrics records them.
        int leafId = loadIcebergTable(tableName).schema().findField("r.x").fieldId();
        replaceDataFileMetrics(tableName, dataFile -> new Metrics(
                dataFile.recordCount(),
                dataFile.columnSizes(),
                Maps.filterKeys(dataFile.valueCounts(), fieldId -> fieldId != leafId),
                dataFile.nullValueCounts(),
                dataFile.nanValueCounts(),
                dataFile.lowerBounds(),
                dataFile.upperBounds()));

        // The leaf is counted as 0 values otherwise, which would underestimate the size
        assertThat(nestedColumnDataSize(tableName, "r")).isEqualTo(Estimate.unknown());

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testNestedColumnDataSizeWithoutValueCountsInListOrMap()
    {
        String tableName = "test_nested_column_data_size_list_map_counts_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " (a array(row(k varchar, v bigint)), m map(varchar, varchar))");
        assertUpdate("INSERT INTO " + tableName + " VALUES (ARRAY[ROW('a', 1)], MAP(ARRAY['k1'], ARRAY['v1'])), (ARRAY[ROW('b', 2), ROW('c', 3)], MAP(ARRAY['k2', 'k3'], ARRAY['v2', 'v3']))", 2);

        // Iceberg's Parquet writer records the sizes of fields in lists and maps, but no other metrics
        replaceDataFileMetrics(tableName, dataFile -> new Metrics(
                dataFile.recordCount(),
                dataFile.columnSizes(),
                ImmutableMap.of(),
                ImmutableMap.of(),
                ImmutableMap.of(),
                ImmutableMap.of(),
                ImmutableMap.of()));
        assertThat(nestedColumnDataSize(tableName, "a")).isEqualTo(Estimate.of(201));
        assertThat(nestedColumnDataSize(tableName, "m")).isEqualTo(Estimate.of(296));

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testNestedColumnDataSizeWithoutMetricsInListOrMapOfOrcFile()
    {
        String tableName = "test_nested_column_data_size_orc_list_map_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " (r row(x integer), a array(bigint)) WITH (format = 'ORC')");
        assertUpdate("INSERT INTO " + tableName + " VALUES (ROW(1), ARRAY[1, 2]), (ROW(2), ARRAY[3])", 2);

        // Iceberg's ORC writer records the metrics of other fields, but none for fields in lists and maps
        Schema schema = loadIcebergTable(tableName).schema();
        int leafId = schema.findField("r.x").fieldId();
        replaceDataFileMetrics(tableName, dataFile -> new Metrics(
                dataFile.recordCount(),
                ImmutableMap.of(leafId, 10L),
                ImmutableMap.of(leafId, 2L),
                ImmutableMap.of(leafId, 0L),
                ImmutableMap.of(),
                ImmutableMap.of(),
                ImmutableMap.of()));

        assertThat(nestedColumnDataSize(tableName, "r")).isEqualTo(Estimate.of(2 * (1 + Integer.BYTES)));
        // The elements of the array would otherwise be counted as 0 values
        assertThat(nestedColumnDataSize(tableName, "a")).isEqualTo(Estimate.unknown());

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testNestedColumnDataSizeWithNullAndEmptyLists()
    {
        String tableName = "test_nested_column_data_size_null_empty_lists_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " (a array(bigint))");
        assertUpdate("INSERT INTO " + tableName + " VALUES ARRAY[1, 2], NULL, ARRAY[], NULL", 4);

        // Parquet counts a null value for each null or empty list, which has no element in memory
        assertThat(nestedColumnDataSize(tableName, "a")).isEqualTo(Estimate.of(2 * (1 + Long.BYTES)));

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testNestedColumnDataSizeWithFixedField()
    {
        String tableName = "test_nested_column_data_size_fixed_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " (r row(x integer))");
        loadIcebergTable(tableName).updateSchema()
                .addColumn("r", "f", Types.FixedType.ofLength(16))
                .commit();
        assertUpdate("INSERT INTO " + tableName + " VALUES ROW(ROW(1, X'00112233445566778899aabbccddeeff')), ROW(ROW(2, NULL))", 2);

        // The values of a fixed field have the declared length
        assertThat(nestedColumnDataSize(tableName, "r")).isEqualTo(Estimate.of(2 * (1 + Integer.BYTES) + 2 * (1 + Integer.BYTES) + 16));

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testProjectedNestedFieldDataSize()
    {
        String tableName = "test_projected_nested_field_data_size_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " (r row(x integer, y varchar))");
        assertUpdate("INSERT INTO " + tableName + " VALUES ROW(ROW(1, 'one')), ROW(ROW(2, 'two'))", 2);

        BaseTable table = loadIcebergTable(tableName);
        long snapshotId = getCurrentSnapshotId(tableName);
        IcebergColumnHandle base = getColumnHandle(table.schema().findField("r"), TESTING_TYPE_MANAGER);
        int leafId = table.schema().findField("r.y").fieldId();
        long leafSize = getOnlyElement(table.currentSnapshot().addedDataFiles(table.io())).columnSizes().get(leafId);
        IcebergColumnHandle projected = IcebergColumnHandle.optional(base.getBaseColumnIdentity())
                .fieldType(base.getBaseType(), VARCHAR)
                .path(leafId)
                .build();

        // The size of a projected varchar field is converted as for a top-level varchar column
        assertThat(dataSize(table, snapshotId, projected)).isEqualTo(Estimate.of((long) (leafSize * 2.7)));

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testNestedColumnDataSizeAtOlderSnapshot()
    {
        String tableName = "test_nested_column_data_size_snapshot_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " (r row(x integer, y varchar))");
        assertUpdate("INSERT INTO " + tableName + " VALUES ROW(ROW(1, 'one')), ROW(ROW(2, 'two'))", 2);
        long snapshotId = getCurrentSnapshotId(tableName);
        assertUpdate("ALTER TABLE " + tableName + " DROP COLUMN r.y");

        // With the schema of the snapshot, the leaf dropped after the snapshot is still counted
        assertThat(nestedColumnDataSize(tableName, snapshotId, "r")).isEqualTo(Estimate.of(152));

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testNestedColumnDataSizeWithAddedField()
    {
        String tableName = "test_nested_column_data_size_added_field_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " (r row(x integer, y varchar))");
        assertUpdate("INSERT INTO " + tableName + " VALUES ROW(ROW(1, 'one')), ROW(ROW(2, 'two'))", 2);
        assertUpdate("ALTER TABLE " + tableName + " ADD COLUMN r.z bigint");
        assertUpdate("INSERT INTO " + tableName + " VALUES ROW(ROW(3, 'three', 3))", 1);

        // Older files have no statistics for the added field, which is still counted for the files that have it
        assertThat(nestedColumnDataSize(tableName, "r")).isEqualTo(Estimate.of(287));

        // Rewritten manifests keep the snapshot that added each file, which differs from the snapshot of the manifest
        assertUpdate("ALTER TABLE " + tableName + " EXECUTE optimize_manifests");
        assertThat(nestedColumnDataSize(tableName, "r")).isEqualTo(Estimate.of(287));

        // Once the snapshot that added an older file has expired, a field without statistics may have existed when the file was written
        Session session = Session.builder(getSession())
                .setCatalogSessionProperty(getSession().getCatalog().orElseThrow(), EXPIRE_SNAPSHOTS_MIN_RETENTION, "0s")
                .build();
        assertUpdate(session, "ALTER TABLE " + tableName + " EXECUTE expire_snapshots(retention_threshold => '0d')");
        assertThat(nestedColumnDataSize(tableName, "r")).isEqualTo(Estimate.unknown());

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testNestedColumnDataSizeWithVariant()
    {
        String tableName = "test_nested_column_data_size_variant_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " (r row(v variant, i integer), a array(variant)) WITH (format_version = 3)");
        assertUpdate("INSERT INTO " + tableName + " VALUES (ROW(CAST(1 AS variant), 1), ARRAY[CAST('one' AS variant)]), (ROW(CAST(2 AS variant), 2), ARRAY[CAST('two' AS variant)])", 2);

        // Writers record no size for variant fields
        assertThat(nestedColumnDataSize(tableName, "r")).isEqualTo(Estimate.unknown());
        assertThat(nestedColumnDataSize(tableName, "a")).isEqualTo(Estimate.unknown());

        // ORC writers record a size for a nested field itself, which does not cover its children
        int columnId = loadIcebergTable(tableName).schema().findField("r").fieldId();
        replaceDataFileMetrics(tableName, dataFile -> new Metrics(
                dataFile.recordCount(),
                ImmutableMap.<Integer, Long>builder().putAll(dataFile.columnSizes()).put(columnId, 1L).buildOrThrow(),
                dataFile.valueCounts(),
                dataFile.nullValueCounts(),
                dataFile.nanValueCounts(),
                dataFile.lowerBounds(),
                dataFile.upperBounds()));
        assertThat(nestedColumnDataSize(tableName, "r")).isEqualTo(Estimate.unknown());

        assertUpdate("DROP TABLE " + tableName);
    }

    private Estimate nestedColumnDataSize(String tableName, String columnName)
    {
        return nestedColumnDataSize(tableName, getCurrentSnapshotId(tableName), columnName);
    }

    private Estimate nestedColumnDataSize(String tableName, long snapshotId, String columnName)
    {
        BaseTable table = loadIcebergTable(tableName);
        Schema schema = SnapshotUtil.schemaFor(table, snapshotId);
        return dataSize(table, snapshotId, getColumnHandle(schema.findField(columnName), TESTING_TYPE_MANAGER));
    }

    private static Estimate dataSize(BaseTable table, long snapshotId, IcebergColumnHandle column)
    {
        TableStatistics statistics = TableStatisticsReader.makeTableStatistics(
                TESTING_TYPE_MANAGER,
                table,
                SnapshotUtil.schemaFor(table, snapshotId),
                OptionalLong.of(snapshotId),
                TupleDomain.all(),
                TupleDomain.all(),
                ImmutableSet.of(column),
                newDirectExecutorService());
        return statistics.getColumnStatistics().get(column).getDataSize();
    }

    private void replaceDataFileMetrics(String tableName, Function<DataFile, Metrics> metrics)
    {
        BaseTable table = loadIcebergTable(tableName);
        OverwriteFiles overwrite = table.newOverwrite();
        for (DataFile dataFile : table.currentSnapshot().addedDataFiles(table.io())) {
            overwrite.deleteFile(dataFile);
            overwrite.addFile(DataFiles.builder(table.spec())
                    .copy(dataFile)
                    .withMetrics(metrics.apply(dataFile))
                    .build());
        }
        overwrite.commit();
    }

    private long getCurrentSnapshotId(String tableName)
    {
        return (long) computeActual(format("SELECT snapshot_id FROM \"%s$snapshots\" ORDER BY committed_at DESC FETCH FIRST 1 ROW WITH TIES", tableName))
                .getOnlyValue();
    }

    private static Session withStatsOnWrite(Session session, boolean enabled)
    {
        String catalog = session.getCatalog().orElseThrow();
        return Session.builder(session)
                .setCatalogSessionProperty(catalog, COLLECT_EXTENDED_STATISTICS_ON_WRITE, Boolean.toString(enabled))
                .build();
    }

    private BaseTable loadIcebergTable(String tableName)
    {
        return loadTable(tableName, metastore, fileSystemFactory, "iceberg", "tpch");
    }
}
