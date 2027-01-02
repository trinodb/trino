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
package io.trino.plugin.sqlserver;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import io.trino.plugin.base.mapping.DefaultIdentifierMapping;
import io.trino.plugin.jdbc.BaseJdbcConfig;
import io.trino.plugin.jdbc.DefaultQueryBuilder;
import io.trino.plugin.jdbc.JdbcColumnHandle;
import io.trino.plugin.jdbc.JdbcNamedRelationHandle;
import io.trino.plugin.jdbc.JdbcStatisticsConfig;
import io.trino.plugin.jdbc.JdbcTableHandle;
import io.trino.plugin.jdbc.JdbcTypeHandle;
import io.trino.plugin.jdbc.RemoteTableName;
import io.trino.plugin.jdbc.logging.RemoteQueryModifier;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.statistics.ColumnStatistics;
import io.trino.spi.statistics.Estimate;
import io.trino.spi.statistics.TableStatistics;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.CallableStatement;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Types;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.stream.IntStream;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.testing.TestingConnectorSession.SESSION;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;

public class TestSqlServerClientTableStatistics
{
    private static final String CATALOG = "test_db";
    private static final String SCHEMA = "dbo";
    private static final String TABLE = "test_table";
    private static final String QUALIFIED_TABLE = CATALOG + "." + SCHEMA + "." + TABLE;
    private static final long TABLE_OBJECT_ID = 42_000L;

    @Test
    public void testNineColumnTableStatisticsQueryCount()
    {
        List<JdbcColumnHandle> columns = createColumns(9);
        List<StatisticRow> statisticRows = columns.stream()
                .map(column -> new StatisticRow("stat_" + column.getColumnName(), column.getColumnName()))
                .toList();

        RecordingDatabase database = new RecordingDatabase(Optional.of(new RowCountRow(TABLE_OBJECT_ID, 15_000L)), statisticRows);
        SqlServerClient client = createClient(database);

        TableStatistics statistics = client.getTableStatistics(SESSION, createTableHandle(columns));

        assertThat(statistics.getRowCount()).isEqualTo(Estimate.of(15_000));
        assertThat(statistics.getColumnStatistics()).hasSize(9);
        for (JdbcColumnHandle column : columns) {
            assertThat(statistics.getColumnStatistics().get(column)).isEqualTo(expectedColumnStatistics(15_000));
        }
        assertThat(database.getPreparedQueries()).hasSize(2);
        assertThat(database.getPreparedQueries().get(0)).contains("sys.partitions", "GROUP BY p.object_id");
        assertThat(database.getPreparedQueries().get(1)).contains("LEFT JOIN sys.columns", "GROUP BY s.stats_id, s.name", "HAVING count(*) = 1", "ORDER BY s.name");
        assertThat(database.getDbccStatisticNames()).hasSize(9);
    }

    @Test
    public void testTwentyColumnTableStatisticsQueryCount()
    {
        List<JdbcColumnHandle> columns = createColumns(20);
        List<StatisticRow> statisticRows = columns.stream()
                .map(column -> new StatisticRow("stat_" + column.getColumnName(), column.getColumnName()))
                .toList();

        RecordingDatabase database = new RecordingDatabase(Optional.of(new RowCountRow(TABLE_OBJECT_ID, 50_000L)), statisticRows);
        SqlServerClient client = createClient(database);

        TableStatistics statistics = client.getTableStatistics(SESSION, createTableHandle(columns));

        assertThat(statistics.getRowCount()).isEqualTo(Estimate.of(50_000));
        assertThat(statistics.getColumnStatistics()).hasSize(20);
        assertThat(database.getPreparedQueries()).hasSize(2);
        assertThat(database.getDbccStatisticNames()).hasSize(20);
    }

    @Test
    public void testMissingTableOrRegularViewReturnsEmptyInSingleQuery()
    {
        RecordingDatabase database = new RecordingDatabase(Optional.empty(), List.of());
        SqlServerClient client = createClient(database);

        TableStatistics statistics = client.getTableStatistics(SESSION, createTableHandle(createColumns(9)));

        assertThat(statistics).isEqualTo(TableStatistics.empty());
        assertThat(database.getPreparedQueries()).hasSize(1);
        assertThat(database.getDbccStatisticNames()).isEmpty();
    }

    @Test
    public void testEmptyTableReturnsEmptyInSingleQuery()
    {
        RecordingDatabase database = new RecordingDatabase(Optional.of(new RowCountRow(TABLE_OBJECT_ID, 0L)), List.of());
        SqlServerClient client = createClient(database);

        TableStatistics statistics = client.getTableStatistics(SESSION, createTableHandle(createColumns(9)));

        assertThat(statistics).isEqualTo(TableStatistics.empty());
        assertThat(database.getPreparedQueries()).hasSize(1);
        assertThat(database.getDbccStatisticNames()).isEmpty();
    }

    @Test
    public void testMultipleStatisticsForSameColumnUsesFirstInOrder()
    {
        List<JdbcColumnHandle> columns = createColumns(2);
        List<StatisticRow> statisticRows = List.of(
                new StatisticRow("stat_a", "col_0"),
                new StatisticRow("stat_b", "col_0"),
                new StatisticRow("stat_c", "col_1"));

        RecordingDatabase database = new RecordingDatabase(Optional.of(new RowCountRow(TABLE_OBJECT_ID, 1_000L)), statisticRows);
        SqlServerClient client = createClient(database);

        TableStatistics statistics = client.getTableStatistics(SESSION, createTableHandle(columns));

        assertThat(statistics.getRowCount()).isEqualTo(Estimate.of(1_000));
        assertThat(statistics.getColumnStatistics()).hasSize(2);
        assertThat(database.getPreparedQueries()).hasSize(2);
        assertThat(database.getDbccStatisticNames()).containsExactly("stat_a", "stat_c");
    }

    @Test
    public void testNullColumnNameInStatisticsIsSkipped()
    {
        List<JdbcColumnHandle> columns = createColumns(2);
        List<StatisticRow> statisticRows = List.of(
                new StatisticRow("stat_vanished", null),
                new StatisticRow("stat_valid", "col_0"));

        RecordingDatabase database = new RecordingDatabase(Optional.of(new RowCountRow(TABLE_OBJECT_ID, 1_000L)), statisticRows);
        SqlServerClient client = createClient(database);

        TableStatistics statistics = client.getTableStatistics(SESSION, createTableHandle(columns));

        assertThat(statistics.getRowCount()).isEqualTo(Estimate.of(1_000));
        assertThat(statistics.getColumnStatistics()).containsOnlyKeys(columns.get(0));
        assertThat(database.getPreparedQueries()).hasSize(2);
        assertThat(database.getDbccStatisticNames()).containsExactly("stat_valid");
    }

    private static ColumnStatistics expectedColumnStatistics(long rowCount)
    {
        return ColumnStatistics.builder()
                .setNullsFraction(Estimate.of(0.1))
                .setDistinctValuesCount(Estimate.of(100))
                .setDataSize(Estimate.of(rowCount * 8.0))
                .build();
    }

    private static SqlServerClient createClient(RecordingDatabase database)
    {
        return new SqlServerClient(
                new BaseJdbcConfig(),
                new JdbcStatisticsConfig(),
                _ -> database.createConnection(),
                new DefaultQueryBuilder(RemoteQueryModifier.NONE),
                TESTING_TYPE_MANAGER,
                new DefaultIdentifierMapping(),
                RemoteQueryModifier.NONE);
    }

    private static List<JdbcColumnHandle> createColumns(int count)
    {
        return IntStream.range(0, count)
                .mapToObj(i -> JdbcColumnHandle.builder()
                        .setColumnName("col_" + i)
                        .setColumnType(BIGINT)
                        .setJdbcTypeHandle(new JdbcTypeHandle(Types.BIGINT, Optional.of("bigint"), Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty()))
                        .build())
                .toList();
    }

    private static JdbcTableHandle createTableHandle(List<JdbcColumnHandle> columns)
    {
        return new JdbcTableHandle(
                new JdbcNamedRelationHandle(
                        new SchemaTableName(SCHEMA, TABLE),
                        new RemoteTableName(Optional.of(CATALOG), Optional.of(SCHEMA), TABLE),
                        Optional.empty()),
                TupleDomain.all(),
                ImmutableList.of(),
                Optional.empty(),
                OptionalLong.empty(),
                Optional.of(columns),
                Optional.of(ImmutableSet.of()),
                0,
                Optional.empty(),
                ImmutableList.of());
    }

    private record RowCountRow(long objectId, long rowCount) {}

    private record StatisticRow(String statisticName, String columnName) {}

    private static final class RecordingDatabase
    {
        private final Optional<RowCountRow> rowCountRow;
        private final List<StatisticRow> statisticRows;
        private final List<String> preparedQueries = new ArrayList<>();
        private final List<String> dbccStatisticNames = new ArrayList<>();

        RecordingDatabase(Optional<RowCountRow> rowCountRow, List<StatisticRow> statisticRows)
        {
            this.rowCountRow = requireNonNull(rowCountRow, "rowCountRow is null");
            this.statisticRows = ImmutableList.copyOf(requireNonNull(statisticRows, "statisticRows is null"));
        }

        List<String> getPreparedQueries()
        {
            return ImmutableList.copyOf(preparedQueries);
        }

        List<String> getDbccStatisticNames()
        {
            return ImmutableList.copyOf(dbccStatisticNames);
        }

        Connection createConnection()
        {
            boolean[] closed = {false};
            return proxy(Connection.class, (method, args) -> switch (method.getName()) {
                case "prepareStatement" -> createPreparedStatement((String) args[0]);
                case "prepareCall" -> createCallableStatement((String) args[0]);
                case "close" -> {
                    closed[0] = true;
                    yield null;
                }
                case "isClosed" -> closed[0];
                case "getAutoCommit" -> true;
                case "getWarnings" -> null;
                case "clearWarnings" -> null;
                default -> throw new UnsupportedOperationException("Unexpected Connection method: " + method);
            });
        }

        private PreparedStatement createPreparedStatement(String sql)
        {
            preparedQueries.add(sql);
            Map<Integer, Object> parameters = new HashMap<>();
            ResultSet[] currentResultSet = new ResultSet[1];

            return proxy(PreparedStatement.class, (method, args) -> switch (method.getName()) {
                case "setString", "setLong", "setObject" -> {
                    parameters.put((Integer) args[0], args[1]);
                    yield null;
                }
                case "execute" -> {
                    currentResultSet[0] = executePreparedQuery(sql, parameters);
                    yield true;
                }
                case "executeQuery" -> {
                    currentResultSet[0] = executePreparedQuery(sql, parameters);
                    yield currentResultSet[0];
                }
                case "getResultSet" -> currentResultSet[0];
                case "getUpdateCount" -> -1;
                case "getMoreResults" -> false;
                case "getWarnings" -> null;
                case "clearWarnings", "close" -> null;
                default -> throw new UnsupportedOperationException("Unexpected PreparedStatement method: " + method);
            });
        }

        private ResultSet executePreparedQuery(String sql, Map<Integer, Object> parameters)
        {
            if (sql.contains("sys.partitions")) {
                assertThat(parameters).containsEntry(1, QUALIFIED_TABLE);
                List<Map<String, Object>> rows = rowCountRow
                        .map(row -> List.<Map<String, Object>>of(rowMap("object_id", row.objectId(), "row_count", row.rowCount())))
                        .orElseGet(List::of);
                return createResultSet(rows);
            }
            if (sql.contains("sys.stats")) {
                assertThat(parameters).containsEntry(1, TABLE_OBJECT_ID);
                List<Map<String, Object>> rows = statisticRows.stream()
                        .map(row -> rowMap("statistics_name", row.statisticName(), "column_name", row.columnName()))
                        .toList();
                return createResultSet(rows);
            }
            throw new AssertionError("Unexpected SQL query: " + sql);
        }

        private CallableStatement createCallableStatement(String sql)
        {
            assertThat(sql).isEqualTo("DBCC SHOW_STATISTICS (?, ?)");
            Map<Integer, Object> parameters = new HashMap<>();
            List<ResultSet> resultSets = new ArrayList<>();
            int[] resultSetIndex = {0};

            return proxy(CallableStatement.class, (method, args) -> switch (method.getName()) {
                case "setString" -> {
                    parameters.put((Integer) args[0], args[1]);
                    yield null;
                }
                case "execute" -> {
                    assertThat(parameters).containsEntry(1, QUALIFIED_TABLE);
                    dbccStatisticNames.add((String) parameters.get(2));
                    resultSets.clear();
                    resultSetIndex[0] = 0;
                    // 1st result set: stat header
                    resultSets.add(createResultSet(List.of(rowMap("Average Key Length", 8.0))));
                    // 2nd result set: density vector (closed unused)
                    resultSets.add(createResultSet(List.of()));
                    // 3rd result set: histogram (100 null rows, 900 non-null rows, 100 distinct values)
                    resultSets.add(createResultSet(List.of(
                            rowMap("RANGE_HI_KEY", null, "RANGE_ROWS", 0L, "DISTINCT_RANGE_ROWS", 0L, "EQ_ROWS", 100L),
                            rowMap("RANGE_HI_KEY", 100L, "RANGE_ROWS", 890L, "DISTINCT_RANGE_ROWS", 99L, "EQ_ROWS", 10L))));
                    yield true;
                }
                case "getResultSet" -> resultSets.get(resultSetIndex[0]);
                case "getMoreResults" -> {
                    resultSetIndex[0]++;
                    yield resultSetIndex[0] < resultSets.size();
                }
                case "close" -> null;
                default -> throw new UnsupportedOperationException("Unexpected CallableStatement method: " + method);
            });
        }
    }

    private static Map<String, Object> rowMap(Object... keyValues)
    {
        Map<String, Object> row = new HashMap<>();
        for (int i = 0; i < keyValues.length; i += 2) {
            row.put((String) keyValues[i], keyValues[i + 1]);
        }
        return row;
    }

    private static ResultSet createResultSet(List<Map<String, Object>> rows)
    {
        int[] index = {-1};
        boolean[] lastWasNull = {false};

        return proxy(ResultSet.class, (method, args) -> switch (method.getName()) {
            case "next" -> {
                index[0]++;
                yield index[0] < rows.size();
            }
            case "getLong" -> {
                Object value = rows.get(index[0]).get((String) args[0]);
                lastWasNull[0] = (value == null);
                yield value == null ? 0L : ((Number) value).longValue();
            }
            case "getDouble" -> {
                Object value = rows.get(index[0]).get((String) args[0]);
                lastWasNull[0] = (value == null);
                yield value == null ? 0.0 : ((Number) value).doubleValue();
            }
            case "getString" -> {
                Object value = rows.get(index[0]).get((String) args[0]);
                lastWasNull[0] = (value == null);
                yield (String) value;
            }
            case "getObject" -> {
                Object value = rows.get(index[0]).get((String) args[0]);
                lastWasNull[0] = (value == null);
                yield value;
            }
            case "wasNull" -> lastWasNull[0];
            case "close" -> null;
            default -> throw new UnsupportedOperationException("Unexpected ResultSet method: " + method);
        });
    }

    @SuppressWarnings("unchecked")
    private static <T> T proxy(Class<T> type, Invocation invocation)
    {
        return (T) Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type}, (proxy, method, args) -> {
            if (method.getDeclaringClass() == Object.class) {
                return switch (method.getName()) {
                    case "toString" -> type.getSimpleName() + "Proxy";
                    case "equals" -> proxy == args[0];
                    case "hashCode" -> System.identityHashCode(proxy);
                    default -> throw new UnsupportedOperationException("Unexpected Object method: " + method);
                };
            }
            return invocation.invoke(method, args);
        });
    }

    private interface Invocation
    {
        Object invoke(Method method, Object[] args)
                throws Exception;
    }
}
