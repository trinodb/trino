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
package io.trino.plugin.mariadb;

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

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.testing.TestingConnectorSession.SESSION;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;

public class TestMariaDbClientTableStatistics
{
    private static final String SCHEMA = "test_db";
    private static final String TABLE = "test_table";

    @Test
    public void testIndexedTableStatisticsSingleQuery()
    {
        JdbcColumnHandle idColumn = bigintColumn("id");
        JdbcColumnHandle customerColumn = bigintColumn("customer_id");
        JdbcColumnHandle commentColumn = bigintColumn("comment_id");

        RecordingDatabase database = new RecordingDatabase(List.of(
                tableRow(10_000L),
                indexRow("id", 1L, null, "", 10_000L),
                indexRow("customer_id", 1L, null, "YES", 1_000L)));
        MariaDbClient client = createClient(database);

        TableStatistics statistics = client.getTableStatistics(SESSION, createTableHandle(List.of(idColumn, customerColumn, commentColumn)));

        assertThat(statistics.getRowCount()).isEqualTo(Estimate.of(10_000));
        assertThat(statistics.getColumnStatistics()).containsExactlyInAnyOrderEntriesOf(Map.of(
                idColumn, ColumnStatistics.builder()
                        .setDistinctValuesCount(Estimate.of(10_000))
                        .setNullsFraction(Estimate.zero())
                        .build(),
                customerColumn, ColumnStatistics.builder()
                        .setDistinctValuesCount(Estimate.of(1_000))
                        .build(),
                commentColumn, ColumnStatistics.empty()));

        assertThat(database.getPreparedQueries()).hasSize(1);
        assertThat(database.getPreparedQueries().getFirst())
                .contains("INFORMATION_SCHEMA.TABLES", "INFORMATION_SCHEMA.STATISTICS", "UNION ALL", "is_table_row");
        assertThat(database.getBoundParameters()).containsExactly(Map.of(1, SCHEMA, 2, TABLE, 3, SCHEMA, 4, TABLE));
    }

    @Test
    public void testZeroTableRowsWithZeroIndexCardinality()
    {
        JdbcColumnHandle idColumn = bigintColumn("id");
        RecordingDatabase database = new RecordingDatabase(List.of(
                tableRow(0L),
                indexRow("id", 1L, null, "", 0L)));
        MariaDbClient client = createClient(database);

        TableStatistics statistics = client.getTableStatistics(SESSION, createTableHandle(List.of(idColumn)));

        assertThat(statistics.getRowCount()).isEqualTo(Estimate.of(0));
        assertThat(statistics.getColumnStatistics()).isEmpty();
        assertThat(database.getPreparedQueries()).hasSize(1);
    }

    @Test
    public void testZeroTableRowsWithoutUsableIndexCardinality()
    {
        JdbcColumnHandle idColumn = bigintColumn("id");
        RecordingDatabase database = new RecordingDatabase(List.of(
                tableRow(0L),
                indexRow("id", 1L, null, "", null)));
        MariaDbClient client = createClient(database);

        TableStatistics statistics = client.getTableStatistics(SESSION, createTableHandle(List.of(idColumn)));

        assertThat(statistics).isEqualTo(TableStatistics.empty());
        assertThat(database.getPreparedQueries()).hasSize(1);
    }

    @Test
    public void testCompositeIndexContributesToMaxCardinalityOnly()
    {
        JdbcColumnHandle firstColumn = bigintColumn("first_col");
        JdbcColumnHandle secondColumn = bigintColumn("second_col");
        RecordingDatabase database = new RecordingDatabase(List.of(
                tableRow(100L),
                indexRow("first_col", 1L, null, "", 80L),
                indexRow("second_col", 2L, null, "YES", 500L)));
        MariaDbClient client = createClient(database);

        TableStatistics statistics = client.getTableStatistics(SESSION, createTableHandle(List.of(firstColumn, secondColumn)));

        assertThat(statistics.getRowCount()).isEqualTo(Estimate.of(500));
        assertThat(statistics.getColumnStatistics()).containsExactlyInAnyOrderEntriesOf(Map.of(
                firstColumn, ColumnStatistics.builder()
                        .setDistinctValuesCount(Estimate.of(80))
                        .setNullsFraction(Estimate.zero())
                        .build(),
                secondColumn, ColumnStatistics.empty()));
        assertThat(database.getPreparedQueries()).hasSize(1);
    }

    @Test
    public void testPrefixIndexContributesToMaxCardinalityOnly()
    {
        JdbcColumnHandle prefixedColumn = bigintColumn("prefixed_col");
        RecordingDatabase database = new RecordingDatabase(List.of(
                tableRow(100L),
                indexRow("prefixed_col", 1L, 10L, "YES", 400L)));
        MariaDbClient client = createClient(database);

        TableStatistics statistics = client.getTableStatistics(SESSION, createTableHandle(List.of(prefixedColumn)));

        assertThat(statistics.getRowCount()).isEqualTo(Estimate.of(400));
        assertThat(statistics.getColumnStatistics()).isEmpty();
        assertThat(database.getPreparedQueries()).hasSize(1);
    }

    @Test
    public void testMultipleIndexesOnSameColumnMergeNullabilityAndCardinality()
    {
        JdbcColumnHandle mixedOrderOne = bigintColumn("mixed_a");
        JdbcColumnHandle mixedOrderTwo = bigintColumn("mixed_b");
        JdbcColumnHandle nonNullColumn = bigintColumn("non_null_c");
        RecordingDatabase database = new RecordingDatabase(List.of(
                tableRow(100L),
                indexRow("mixed_a", 1L, null, "", 300L),
                indexRow("mixed_a", 1L, null, "YES", 150L),
                indexRow("mixed_b", 1L, null, "YES", 120L),
                indexRow("mixed_b", 1L, null, "", 450L),
                indexRow("non_null_c", 1L, null, "", 200L),
                indexRow("non_null_c", 1L, null, "", 350L)));
        MariaDbClient client = createClient(database);

        TableStatistics statistics = client.getTableStatistics(SESSION, createTableHandle(List.of(mixedOrderOne, mixedOrderTwo, nonNullColumn)));

        assertThat(statistics.getRowCount()).isEqualTo(Estimate.of(450));
        assertThat(statistics.getColumnStatistics()).containsExactlyInAnyOrderEntriesOf(Map.of(
                mixedOrderOne, ColumnStatistics.builder()
                        .setDistinctValuesCount(Estimate.of(300))
                        .build(),
                mixedOrderTwo, ColumnStatistics.builder()
                        .setDistinctValuesCount(Estimate.of(450))
                        .build(),
                nonNullColumn, ColumnStatistics.builder()
                        .setDistinctValuesCount(Estimate.of(350))
                        .setNullsFraction(Estimate.zero())
                        .build()));
        assertThat(database.getPreparedQueries()).hasSize(1);
    }

    @Test
    public void testMissingTableOrViewReturnsEmptyStatistics()
    {
        JdbcColumnHandle idColumn = bigintColumn("id");
        RecordingDatabase database = new RecordingDatabase(List.of());
        MariaDbClient client = createClient(database);

        TableStatistics statistics = client.getTableStatistics(SESSION, createTableHandle(List.of(idColumn)));

        assertThat(statistics).isEqualTo(TableStatistics.empty());
        assertThat(database.getPreparedQueries()).hasSize(1);
    }

    @Test
    public void testNullColumnNameInIndexStatisticsRow()
    {
        JdbcColumnHandle idColumn = bigintColumn("id");
        RecordingDatabase database = new RecordingDatabase(List.of(
                tableRow(500L),
                indexRow(null, 1L, null, "YES", 250L)));
        MariaDbClient client = createClient(database);

        TableStatistics statistics = client.getTableStatistics(SESSION, createTableHandle(List.of(idColumn)));

        assertThat(statistics.getRowCount()).isEqualTo(Estimate.of(500));
        assertThat(statistics.getColumnStatistics()).isEmpty();
        assertThat(database.getPreparedQueries()).hasSize(1);

        RecordingDatabase higherIndexCardinalityDatabase = new RecordingDatabase(List.of(
                tableRow(50L),
                indexRow(null, 1L, null, "YES", 250L)));
        MariaDbClient secondClient = createClient(higherIndexCardinalityDatabase);

        TableStatistics secondStatistics = secondClient.getTableStatistics(SESSION, createTableHandle(List.of(idColumn)));

        assertThat(secondStatistics.getRowCount()).isEqualTo(Estimate.of(250));
        assertThat(secondStatistics.getColumnStatistics()).isEmpty();
        assertThat(higherIndexCardinalityDatabase.getPreparedQueries()).hasSize(1);
    }

    private static MariaDbClient createClient(RecordingDatabase database)
    {
        return new MariaDbClient(
                new BaseJdbcConfig(),
                new MariaDbConfig(),
                new JdbcStatisticsConfig().setEnabled(true),
                _ -> database.openConnection(),
                new DefaultQueryBuilder(RemoteQueryModifier.NONE),
                new DefaultIdentifierMapping(),
                RemoteQueryModifier.NONE);
    }

    private static JdbcTableHandle createTableHandle(List<JdbcColumnHandle> columns)
    {
        return new JdbcTableHandle(
                new JdbcNamedRelationHandle(
                        new SchemaTableName(SCHEMA, TABLE),
                        new RemoteTableName(Optional.of(SCHEMA), Optional.empty(), TABLE),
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

    private static JdbcColumnHandle bigintColumn(String name)
    {
        return JdbcColumnHandle.builder()
                .setColumnName(name)
                .setColumnType(BIGINT)
                .setJdbcTypeHandle(new JdbcTypeHandle(Types.BIGINT, Optional.of("bigint"), Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty()))
                .build();
    }

    private static Map<String, Object> tableRow(Long tableRows)
    {
        return rowMap(
                "is_table_row",
                1,
                "column_name",
                null,
                "seq_in_index",
                null,
                "sub_part",
                null,
                "nullable",
                null,
                "cardinality",
                tableRows);
    }

    private static Map<String, Object> indexRow(String columnName, Long seqInIndex, Long subPart, String nullable, Long cardinality)
    {
        return rowMap(
                "is_table_row",
                0,
                "column_name",
                columnName,
                "seq_in_index",
                seqInIndex,
                "sub_part",
                subPart,
                "nullable",
                nullable,
                "cardinality",
                cardinality);
    }

    private static Map<String, Object> rowMap(Object... keyValues)
    {
        Map<String, Object> row = new HashMap<>();
        for (int i = 0; i < keyValues.length; i += 2) {
            row.put((String) keyValues[i], keyValues[i + 1]);
        }
        return row;
    }

    private static final class RecordingDatabase
    {
        private final List<Map<String, Object>> rows;
        private final List<String> preparedQueries = new ArrayList<>();
        private final List<Map<Integer, Object>> boundParameters = new ArrayList<>();

        private RecordingDatabase(List<Map<String, Object>> rows)
        {
            this.rows = ImmutableList.copyOf(requireNonNull(rows, "rows is null"));
        }

        public List<String> getPreparedQueries()
        {
            return ImmutableList.copyOf(preparedQueries);
        }

        public List<Map<Integer, Object>> getBoundParameters()
        {
            return ImmutableList.copyOf(boundParameters);
        }

        public Connection openConnection()
        {
            return proxy(Connection.class, (method, args) -> switch (method.getName()) {
                case "prepareStatement" -> {
                    String sql = (String) args[0];
                    preparedQueries.add(sql);
                    yield createPreparedStatement();
                }
                case "getAutoCommit" -> true;
                case "close" -> null;
                case "isClosed" -> false;
                default -> throw new UnsupportedOperationException("Unexpected Connection method: " + method);
            });
        }

        private PreparedStatement createPreparedStatement()
        {
            Map<Integer, Object> parameters = new HashMap<>();
            return proxy(PreparedStatement.class, (method, args) -> switch (method.getName()) {
                case "setString", "setObject" -> {
                    parameters.put((Integer) args[0], args[1]);
                    yield null;
                }
                case "setNull" -> {
                    parameters.put((Integer) args[0], null);
                    yield null;
                }
                case "execute" -> {
                    boundParameters.add(Map.copyOf(parameters));
                    yield true;
                }
                case "executeQuery" -> {
                    boundParameters.add(Map.copyOf(parameters));
                    yield createResultSet(rows);
                }
                case "getResultSet" -> createResultSet(rows);
                case "getUpdateCount" -> -1;
                case "close" -> null;
                default -> throw new UnsupportedOperationException("Unexpected PreparedStatement method: " + method);
            });
        }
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
            case "getInt" -> {
                Object value = rows.get(index[0]).get((String) args[0]);
                lastWasNull[0] = (value == null);
                yield value == null ? 0 : ((Number) value).intValue();
            }
            case "getLong" -> {
                Object value = rows.get(index[0]).get((String) args[0]);
                lastWasNull[0] = (value == null);
                yield value == null ? 0L : ((Number) value).longValue();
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
