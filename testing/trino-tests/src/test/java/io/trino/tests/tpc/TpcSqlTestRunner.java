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
package io.trino.tests.tpc;

import com.google.common.io.Resources;
import io.trino.Session;
import io.trino.plugin.hive.TestingHivePlugin;
import io.trino.spi.Plugin;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.CharType;
import io.trino.spi.type.DateType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.DoubleType;
import io.trino.spi.type.IntegerType;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarcharType;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.MaterializedResult;
import io.trino.testing.MaterializedRow;
import io.trino.testing.QueryRunner;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.file.Path;
import java.sql.JDBCType;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.regex.Pattern;

import static com.google.common.io.Resources.getResource;
import static io.airlift.testing.Closeables.closeAllSuppress;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

final class TpcSqlTestRunner
{
    private static final Pattern QUERY_SPLITTER = Pattern.compile(";[ ]*\\R");
    private static final String DELIMITER = "|";
    private static final double FLOAT_TOLERANCE = 0.000001;

    private TpcSqlTestRunner() {}

    static QueryRunner createHiveTpcQueryRunner(
            String schema,
            Plugin sourcePlugin,
            String sourceCatalog,
            Map<String, String> sourceProperties,
            List<String> tables)
            throws Exception
    {
        DistributedQueryRunner queryRunner = DistributedQueryRunner.builder(testSessionBuilder()
                        .setCatalog("hive")
                        .setSchema(schema)
                        .build())
                .setWorkerCount(1)
                .build();
        try {
            Path hiveDataDir = queryRunner.getCoordinator().getBaseDataDir().resolve("hive_data");
            queryRunner.installPlugin(new TestingHivePlugin(hiveDataDir));
            queryRunner.createCatalog("hive", "hive");

            queryRunner.installPlugin(sourcePlugin);
            queryRunner.createCatalog(sourceCatalog, sourceCatalog, sourceProperties);

            queryRunner.execute("CREATE SCHEMA hive." + schema);
            try (ExecutorService executor = Executors.newFixedThreadPool(2)) {
                List<? extends Future<?>> futures = tables.stream()
                        .map(table -> executor.submit(() -> {
                            long rows = (Long) queryRunner.execute(
                                            "CREATE TABLE hive.%1$s.%2$s WITH (format = 'PARQUET') AS SELECT * FROM %3$s.sf1.%2$s"
                                                    .formatted(schema, table, sourceCatalog))
                                    .getOnlyValue();
                            assertThat(queryRunner.execute("SELECT count(*) FROM hive.%s.%s".formatted(schema, table)).getOnlyValue())
                                    .as("Table is not loaded properly: %s", table)
                                    .isEqualTo(rows)
                                    .isEqualTo(queryRunner.execute("SELECT count(*) FROM %s.sf1.%s".formatted(sourceCatalog, table)).getOnlyValue());
                        }))
                        .toList();
                for (Future<?> future : futures) {
                    future.get();
                }
            }
            return queryRunner;
        }
        catch (Throwable e) {
            closeAllSuppress(e, queryRunner);
            throw e;
        }
    }

    static void run(QueryRunner queryRunner, String testCase)
            throws IOException
    {
        run(queryRunner, queryRunner.getDefaultSession(), testCase);
    }

    static void run(QueryRunner queryRunner, Session session, String testCase)
            throws IOException
    {
        String resourcePrefix = "sql-tests/testcases/" + testCase;
        ResultDescriptor expected = readResultDescriptor(resourcePrefix + ".result");
        List<String> statements = readStatements(testCase);

        for (String statement : statements.subList(0, statements.size() - 1)) {
            queryRunner.execute(session, statement);
        }
        assertResult(testCase, expected, queryRunner.execute(session, statements.getLast()));
    }

    static List<String> readStatements(String testCase)
            throws IOException
    {
        String resource = "sql-tests/testcases/" + testCase + ".sql";
        String query = Resources.toString(getResource(resource), UTF_8);
        List<String> statements = QUERY_SPLITTER.splitAsStream(removeDescriptor(query))
                .map(String::trim)
                .filter(statement -> !statement.isEmpty())
                .toList();
        assertThat(statements).as("SQL statements for %s", resource).isNotEmpty();
        return statements;
    }

    private static String removeDescriptor(String query)
    {
        int firstNewline = query.indexOf('\n');
        if (query.startsWith("--") && firstNewline >= 0) {
            return query.substring(firstNewline + 1);
        }
        return query;
    }

    private static ResultDescriptor readResultDescriptor(String resource)
            throws IOException
    {
        List<String> lines = Resources.readLines(getResource(resource), UTF_8);
        assertThat(lines).as("result descriptor %s", resource).isNotEmpty();

        Map<String, String> properties = parseProperties(lines.getFirst());
        if (properties.containsKey("delimiter")) {
            assertThat(properties.get("delimiter")).as("delimiter for %s", resource).isEqualTo(DELIMITER);
        }
        List<JDBCType> types = Arrays.stream(properties.getOrDefault("types", "").split("\\|"))
                .filter(type -> !type.isEmpty())
                .map(JDBCType::valueOf)
                .toList();
        List<String> rows = lines.stream()
                .skip(1)
                .filter(line -> !line.isBlank())
                .toList();
        return new ResultDescriptor(
                types,
                rows,
                Boolean.parseBoolean(properties.getOrDefault("ignoreOrder", "false")));
    }

    private static Map<String, String> parseProperties(String line)
    {
        assertThat(line).as("result descriptor header").startsWith("--");
        Map<String, String> properties = new LinkedHashMap<>();
        for (String property : line.substring(2).split(";")) {
            if (property.isBlank()) {
                continue;
            }
            String[] parts = property.trim().split(":", 2);
            assertThat(parts).as("result descriptor property %s", property).hasSize(2);
            properties.put(parts[0].trim(), parts[1].trim());
        }
        return properties;
    }

    private static void assertResult(String testCase, ResultDescriptor expected, MaterializedResult actual)
    {
        List<JDBCType> actualTypes = actual.getTypes().stream()
                .map(TpcSqlTestRunner::toJdbcType)
                .toList();
        if (!expected.types().isEmpty()) {
            assertThat(actualTypes).as("column types for test case %s", testCase).isEqualTo(expected.types());
        }

        List<List<Object>> expectedRows = expected.rows().stream()
                .map(line -> parseRow(line, actualTypes))
                .toList();
        List<List<Object>> actualRows = actual.getMaterializedRows().stream()
                .map(MaterializedRow::getFields)
                .toList();
        assertThat(actualRows).as("row count for test case %s", testCase).hasSize(expectedRows.size());

        if (expected.ignoreOrder()) {
            assertRowsInAnyOrder(testCase, actualTypes, expectedRows, actualRows);
            return;
        }

        for (int row = 0; row < expectedRows.size(); row++) {
            assertRow(testCase, row, actualTypes, expectedRows.get(row), actualRows.get(row));
        }
    }

    private static JDBCType toJdbcType(Type type)
    {
        if (type instanceof IntegerType) {
            return JDBCType.INTEGER;
        }
        if (type instanceof BigintType) {
            return JDBCType.BIGINT;
        }
        if (type instanceof DoubleType) {
            return JDBCType.DOUBLE;
        }
        if (type instanceof DecimalType) {
            return JDBCType.DECIMAL;
        }
        if (type instanceof CharType) {
            return JDBCType.CHAR;
        }
        if (type instanceof VarcharType) {
            return JDBCType.VARCHAR;
        }
        if (type instanceof DateType) {
            return JDBCType.DATE;
        }
        throw new IllegalArgumentException("Unsupported type: " + type);
    }

    private static List<Object> parseRow(String line, List<JDBCType> types)
    {
        List<String> fields = new ArrayList<>(Arrays.asList(line.split(Pattern.quote(DELIMITER), -1)));
        if (line.endsWith(DELIMITER)) {
            fields.removeLast();
        }
        assertThat(fields).as("result row %s", line).hasSize(types.size());

        List<Object> values = new ArrayList<>();
        for (int column = 0; column < fields.size(); column++) {
            values.add(parseValue(fields.get(column), types.get(column)));
        }
        return values;
    }

    private static Object parseValue(String value, JDBCType type)
    {
        if (value.equals("null")) {
            return null;
        }
        return switch (type) {
            case INTEGER -> Integer.valueOf(value);
            case BIGINT -> Long.valueOf(value);
            case DOUBLE -> Double.valueOf(value);
            case DECIMAL -> new BigDecimal(value);
            case CHAR, VARCHAR, DATE -> value;
            default -> throw new IllegalArgumentException("Unsupported result type: " + type);
        };
    }

    private static void assertRowsInAnyOrder(
            String testCase,
            List<JDBCType> types,
            List<List<Object>> expectedRows,
            List<List<Object>> actualRows)
    {
        List<List<Object>> remaining = new ArrayList<>(actualRows);
        for (List<Object> expectedRow : expectedRows) {
            int matchingRow = -1;
            for (int index = 0; index < remaining.size(); index++) {
                if (rowsEqual(types, expectedRow, remaining.get(index))) {
                    matchingRow = index;
                    break;
                }
            }
            assertThat(matchingRow)
                    .as("test case %s contains expected row %s; remaining rows: %s", testCase, expectedRow, remaining)
                    .isGreaterThanOrEqualTo(0);
            remaining.remove(matchingRow);
        }
        assertThat(remaining).as("unexpected rows for test case %s", testCase).isEmpty();
    }

    private static void assertRow(
            String testCase,
            int row,
            List<JDBCType> types,
            List<Object> expected,
            List<Object> actual)
    {
        assertThat(actual).as("column count for test case %s row %s", testCase, row).hasSize(expected.size());
        for (int column = 0; column < expected.size(); column++) {
            assertThat(valuesEqual(types.get(column), expected.get(column), actual.get(column)))
                    .as("test case %s row %s column %s expected <%s> but was <%s>", testCase, row, column, expected.get(column), actual.get(column))
                    .isTrue();
        }
    }

    private static boolean rowsEqual(List<JDBCType> types, List<Object> expected, List<Object> actual)
    {
        if (expected.size() != actual.size()) {
            return false;
        }
        for (int column = 0; column < expected.size(); column++) {
            if (!valuesEqual(types.get(column), expected.get(column), actual.get(column))) {
                return false;
            }
        }
        return true;
    }

    private static boolean valuesEqual(JDBCType type, Object expected, Object actual)
    {
        if (expected == null || actual == null) {
            return expected == actual;
        }
        return switch (type) {
            case DOUBLE -> {
                double expectedValue = ((Number) expected).doubleValue();
                double actualValue = ((Number) actual).doubleValue();
                if (Double.compare(expectedValue, actualValue) == 0 || expectedValue == actualValue) {
                    yield true;
                }
                yield Math.abs(actualValue - expectedValue) <= Math.abs(expectedValue) * FLOAT_TOLERANCE;
            }
            case DECIMAL -> ((BigDecimal) expected).compareTo((BigDecimal) actual) == 0;
            case INTEGER, BIGINT -> ((Number) expected).longValue() == ((Number) actual).longValue();
            case DATE -> Objects.toString(actual).equals(expected);
            default -> expected.equals(actual);
        };
    }

    private record ResultDescriptor(
            List<JDBCType> types,
            List<String> rows,
            boolean ignoreOrder) {}
}
