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
package io.trino.plugin.postgresql;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.plugin.base.mapping.DefaultIdentifierMapping;
import io.trino.plugin.jdbc.BaseJdbcConfig;
import io.trino.plugin.jdbc.ColumnMapping;
import io.trino.plugin.jdbc.JdbcClient;
import io.trino.plugin.jdbc.JdbcColumnHandle;
import io.trino.plugin.jdbc.JdbcExpression;
import io.trino.plugin.jdbc.JdbcMetadataConfig;
import io.trino.plugin.jdbc.JdbcMetadataSessionProperties;
import io.trino.plugin.jdbc.JdbcStatisticsConfig;
import io.trino.plugin.jdbc.JdbcTypeHandle;
import io.trino.plugin.jdbc.QueryParameter;
import io.trino.plugin.jdbc.RemoteTableName;
import io.trino.plugin.jdbc.TypeHandlingJdbcConfig;
import io.trino.plugin.jdbc.TypeHandlingJdbcSessionProperties;
import io.trino.plugin.jdbc.expression.ParameterizedExpression;
import io.trino.plugin.jdbc.logging.RemoteQueryModifier;
import io.trino.plugin.postgresql.PostgreSqlConfig.ArrayMapping;
import io.trino.spi.connector.AggregateFunction;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.connector.TableNotFoundException;
import io.trino.spi.expression.ConnectorExpression;
import io.trino.spi.expression.Variable;
import io.trino.spi.function.OperatorType;
import io.trino.spi.session.PropertyMetadata;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.TimeZoneKey;
import io.trino.spi.type.TimestampWithTimeZoneType;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Coalesce;
import io.trino.sql.ir.ComparisonOperator;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.In;
import io.trino.sql.ir.IsNull;
import io.trino.sql.ir.Logical;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.ConnectorExpressionTranslator;
import io.trino.testing.TestingConnectorSession;
import io.trino.type.CharVarcharCoercion;
import org.junit.jupiter.api.Test;
import org.postgresql.core.BaseConnection;
import org.postgresql.core.TypeInfo;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Types;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static com.google.common.reflect.Reflection.newProxy;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.plugin.postgresql.PostgreSqlConfig.ArrayMapping.AS_ARRAY;
import static io.trino.plugin.postgresql.PostgreSqlConfig.ArrayMapping.AS_JSON;
import static io.trino.plugin.postgresql.PostgreSqlSessionProperties.ARRAY_MAPPING;
import static io.trino.spi.function.OperatorType.ADD;
import static io.trino.spi.function.OperatorType.DIVIDE;
import static io.trino.spi.function.OperatorType.MODULO;
import static io.trino.spi.function.OperatorType.MULTIPLY;
import static io.trino.spi.function.OperatorType.SUBTRACT;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.StandardTypes.JSON;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VarcharType.createVarcharType;
import static io.trino.sql.ir.IrExpressions.between;
import static io.trino.sql.ir.IrExpressions.not;
import static io.trino.sql.ir.IrExpressions.nullIf;
import static io.trino.sql.ir.TestingIr.comparison;
import static io.trino.sql.planner.TestingSymbolAllocator.emptySymbolAllocator;
import static java.lang.String.format;
import static java.sql.DatabaseMetaData.columnNoNulls;
import static java.sql.DatabaseMetaData.columnNullable;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestPostgreSqlClient
{
    private static final CharVarcharCoercion CHAR_VARCHAR_COERCION = getCharVarcharCoercion(TEST_SESSION);
    private static final TestingFunctionResolution FUNCTIONS = new TestingFunctionResolution();
    private static final ResolvedFunction NEGATION_BIGINT = FUNCTIONS.resolveOperator(OperatorType.NEGATION, ImmutableList.of(BIGINT));

    private static final JdbcColumnHandle BIGINT_COLUMN =
            JdbcColumnHandle.builder()
                    .setColumnName("c_bigint")
                    .setColumnType(BIGINT)
                    .setJdbcTypeHandle(new JdbcTypeHandle(Types.BIGINT, Optional.of("int8"), Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty()))
                    .build();

    private static final JdbcColumnHandle BIGINT_COLUMN2 =
            JdbcColumnHandle.builder()
                    .setColumnName("c_bigint2")
                    .setColumnType(BIGINT)
                    .setJdbcTypeHandle(new JdbcTypeHandle(Types.BIGINT, Optional.of("int8"), Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty()))
                    .build();

    private static final JdbcColumnHandle DOUBLE_COLUMN =
            JdbcColumnHandle.builder()
                    .setColumnName("c_double")
                    .setColumnType(DOUBLE)
                    .setJdbcTypeHandle(new JdbcTypeHandle(Types.DOUBLE, Optional.of("double"), Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty()))
                    .build();

    private static final JdbcColumnHandle VARCHAR_COLUMN =
            JdbcColumnHandle.builder()
                    .setColumnName("c_varchar")
                    .setColumnType(createVarcharType(10))
                    .setJdbcTypeHandle(new JdbcTypeHandle(Types.VARCHAR, Optional.of("varchar"), Optional.of(10), Optional.empty(), Optional.empty(), Optional.empty()))
                    .build();

    private static final JdbcColumnHandle VARCHAR_COLUMN2 =
            JdbcColumnHandle.builder()
                    .setColumnName("c_varchar2")
                    .setColumnType(createVarcharType(10))
                    .setJdbcTypeHandle(new JdbcTypeHandle(Types.VARCHAR, Optional.of("varchar"), Optional.of(10), Optional.empty(), Optional.empty(), Optional.empty()))
                    .build();

    private static final JdbcClient JDBC_CLIENT = new PostgreSqlClient(
            new BaseJdbcConfig(),
            new PostgreSqlConfig(),
            new JdbcStatisticsConfig(),
            _ -> { throw new UnsupportedOperationException(); },
            new CollationAwareQueryBuilder(RemoteQueryModifier.NONE),
            new TestingPostgreSqlConnectorContext().getTypeManager(),
            new DefaultIdentifierMapping(),
            RemoteQueryModifier.NONE);

    private static final ConnectorSession SESSION = TestingConnectorSession
            .builder()
            .setPropertyMetadata(ImmutableList.<PropertyMetadata<?>>builder()
                    .addAll(new JdbcMetadataSessionProperties(new JdbcMetadataConfig(), Optional.empty()).getSessionProperties())
                    .addAll(new PostgreSqlSessionProperties(new PostgreSqlConfig()).getSessionProperties())
                    .build())
            .build();

    @Test
    public void testImplementCount()
    {
        Variable bigintVariable = new Variable("v_bigint", BIGINT);
        Variable doubleVariable = new Variable("v_double", BIGINT);
        Optional<ConnectorExpression> filter = Optional.of(new Variable("a_filter", BOOLEAN));

        // count(*)
        testImplementAggregation(
                new AggregateFunction("count", BIGINT, List.of(), List.of(), false, Optional.empty()),
                Map.of(),
                Optional.of("count(*)"));

        // count(bigint)
        testImplementAggregation(
                new AggregateFunction("count", BIGINT, List.of(bigintVariable), List.of(), false, Optional.empty()),
                Map.of(bigintVariable.getName(), BIGINT_COLUMN),
                Optional.of("count(\"c_bigint\")"));

        // count(double)
        testImplementAggregation(
                new AggregateFunction("count", BIGINT, List.of(doubleVariable), List.of(), false, Optional.empty()),
                Map.of(doubleVariable.getName(), DOUBLE_COLUMN),
                Optional.of("count(\"c_double\")"));

        // count(DISTINCT bigint)
        testImplementAggregation(
                new AggregateFunction("count", BIGINT, List.of(bigintVariable), List.of(), true, Optional.empty()),
                Map.of(bigintVariable.getName(), BIGINT_COLUMN),
                Optional.of("count(DISTINCT \"c_bigint\")"));

        // count() FILTER (WHERE ...)

        testImplementAggregation(
                new AggregateFunction("count", BIGINT, List.of(), List.of(), false, filter),
                Map.of(),
                Optional.empty());

        // count(bigint) FILTER (WHERE ...)
        testImplementAggregation(
                new AggregateFunction("count", BIGINT, List.of(bigintVariable), List.of(), false, filter),
                Map.of(bigintVariable.getName(), BIGINT_COLUMN),
                Optional.empty());
    }

    @Test
    public void testImplementSum()
    {
        Variable bigintVariable = new Variable("v_bigint", BIGINT);
        Variable doubleVariable = new Variable("v_double", DOUBLE);
        Optional<ConnectorExpression> filter = Optional.of(new Variable("a_filter", BOOLEAN));

        // sum(bigint)
        testImplementAggregation(
                new AggregateFunction("sum", BIGINT, List.of(bigintVariable), List.of(), false, Optional.empty()),
                Map.of(bigintVariable.getName(), BIGINT_COLUMN),
                Optional.of("sum(\"c_bigint\")"));

        // sum(double)
        testImplementAggregation(
                new AggregateFunction("sum", DOUBLE, List.of(doubleVariable), List.of(), false, Optional.empty()),
                Map.of(doubleVariable.getName(), DOUBLE_COLUMN),
                Optional.of("sum(\"c_double\")"));

        // sum(DISTINCT bigint)
        testImplementAggregation(
                new AggregateFunction("sum", BIGINT, List.of(bigintVariable), List.of(), true, Optional.empty()),
                Map.of(bigintVariable.getName(), BIGINT_COLUMN),
                Optional.of("sum(DISTINCT \"c_bigint\")"));

        // sum(DISTINCT double)
        testImplementAggregation(
                new AggregateFunction("sum", DOUBLE, List.of(bigintVariable), List.of(), true, Optional.empty()),
                Map.of(bigintVariable.getName(), DOUBLE_COLUMN),
                Optional.of("sum(DISTINCT \"c_double\")"));

        // sum(bigint) FILTER (WHERE ...)
        testImplementAggregation(
                new AggregateFunction("sum", BIGINT, List.of(bigintVariable), List.of(), false, filter),
                Map.of(bigintVariable.getName(), BIGINT_COLUMN),
                Optional.empty()); // filter not supported
    }

    private static void testImplementAggregation(AggregateFunction aggregateFunction, Map<String, ColumnHandle> assignments, Optional<String> expectedExpression)
    {
        Optional<JdbcExpression> result = JDBC_CLIENT.implementAggregation(SESSION, aggregateFunction, assignments);
        if (expectedExpression.isEmpty()) {
            assertThat(result).isEmpty();
        }
        else {
            assertThat(result).isPresent();
            assertThat(result.get().getExpression()).isEqualTo(expectedExpression.get());
            Optional<ColumnMapping> columnMapping = JDBC_CLIENT.toColumnMapping(SESSION, null, result.get().getJdbcTypeHandle());
            assertThat(columnMapping.isPresent())
                    .describedAs("No mapping for: " + result.get().getJdbcTypeHandle())
                    .isTrue();
            assertThat(columnMapping.get().getType()).isEqualTo(aggregateFunction.getOutputType());
        }
    }

    @Test
    public void testConvertOr()
    {
        ParameterizedExpression converted = JDBC_CLIENT.convertPredicate(
                        SESSION,
                        translateToConnectorExpression(
                                new Logical(
                                        Logical.Operator.OR,
                                        List.of(
                                                comparison(ComparisonOperator.EQUAL, new Reference(BIGINT, "c_bigint_symbol"), new Constant(BIGINT, 42L)),
                                                comparison(ComparisonOperator.EQUAL, new Reference(BIGINT, "c_bigint_symbol_2"), new Constant(BIGINT, 415L))))),
                        Map.of(
                                "c_bigint_symbol", BIGINT_COLUMN,
                                "c_bigint_symbol_2", BIGINT_COLUMN))
                .orElseThrow();
        assertThat(converted.expression()).isEqualTo("((\"c_bigint\") = (?)) OR ((\"c_bigint\") = (?))");
        assertThat(converted.parameters()).isEqualTo(List.of(
                new QueryParameter(BIGINT, Optional.of(42L)),
                new QueryParameter(BIGINT, Optional.of(415L))));
    }

    @Test
    public void testConvertOrWithAnd()
    {
        ParameterizedExpression converted = JDBC_CLIENT.convertPredicate(
                        SESSION,
                        translateToConnectorExpression(
                                new Logical(
                                        Logical.Operator.OR,
                                        List.of(
                                                comparison(ComparisonOperator.EQUAL, new Reference(BIGINT, "c_bigint_symbol"), new Constant(BIGINT, 42L)),
                                                new Logical(
                                                        Logical.Operator.AND,
                                                        List.of(
                                                                comparison(ComparisonOperator.EQUAL, new Reference(BIGINT, "c_bigint_symbol"), new Constant(BIGINT, 43L)),
                                                                comparison(ComparisonOperator.EQUAL, new Reference(BIGINT, "c_bigint_symbol_2"), new Constant(BIGINT, 44L))))))),
                        Map.of(
                                "c_bigint_symbol", BIGINT_COLUMN,
                                "c_bigint_symbol_2", BIGINT_COLUMN))
                .orElseThrow();
        assertThat(converted.expression()).isEqualTo("((\"c_bigint\") = (?)) OR (((\"c_bigint\") = (?)) AND ((\"c_bigint\") = (?)))");
        assertThat(converted.parameters()).isEqualTo(List.of(
                new QueryParameter(BIGINT, Optional.of(42L)),
                new QueryParameter(BIGINT, Optional.of(43L)),
                new QueryParameter(BIGINT, Optional.of(44L))));
    }

    @Test
    public void testConvertComparison()
    {
        for (ComparisonOperator operator : ComparisonOperator.values()) {
            Optional<ParameterizedExpression> converted = JDBC_CLIENT.convertPredicate(
                    SESSION,
                    translateToConnectorExpression(
                            comparison(operator, new Reference(BIGINT, "c_bigint_symbol"), new Constant(BIGINT, 42L))),
                    Map.of("c_bigint_symbol", BIGINT_COLUMN));

            switch (operator) {
                case EQUAL, NOT_EQUAL, LESS_THAN, LESS_THAN_OR_EQUAL -> {
                    assertThat(converted).isPresent();
                    assertThat(converted.get().expression()).isEqualTo(format("(\"c_bigint\") %s (?)", operator.getValue()));
                    assertThat(converted.get().parameters()).isEqualTo(List.of(new QueryParameter(BIGINT, Optional.of(42L))));
                }
                case GREATER_THAN, GREATER_THAN_OR_EQUAL -> {
                    // Greater-than comparisons are canonicalized to less-than with flipped operands.
                    assertThat(converted).isPresent();
                    assertThat(converted.get().expression()).isEqualTo(format("(?) %s (\"c_bigint\")", operator.flip().getValue()));
                    assertThat(converted.get().parameters()).isEqualTo(List.of(new QueryParameter(BIGINT, Optional.of(42L))));
                }
                case IDENTICAL -> {
                    assertThat(converted).isPresent();
                    assertThat(converted.get().expression()).isEqualTo(format("(\"c_bigint\") IS NOT DISTINCT FROM (?)"));
                    assertThat(converted.get().parameters()).isEqualTo(List.of(new QueryParameter(BIGINT, Optional.of(42L))));
                }
            }
        }
    }

    @Test
    public void testConvertArithmeticBinary()
    {
        TestingFunctionResolution resolver = new TestingFunctionResolution();

        for (OperatorType operator : EnumSet.of(ADD, SUBTRACT, MULTIPLY, DIVIDE, MODULO)) {
            ParameterizedExpression converted = JDBC_CLIENT.convertPredicate(
                            SESSION,
                            translateToConnectorExpression(
                                    new Call(resolver.resolveOperator(
                                            operator,
                                            ImmutableList.of(BIGINT, BIGINT)), ImmutableList.of(new Reference(BIGINT, "c_bigint_symbol"), new Constant(BIGINT, 42L)))),
                            Map.of("c_bigint_symbol", BIGINT_COLUMN))
                    .orElseThrow();

            assertThat(converted.parameters()).isEqualTo(List.of(new QueryParameter(BIGINT, Optional.of(42L))));
        }
    }

    @Test
    public void testConvertArithmeticUnaryMinus()
    {
        ParameterizedExpression converted = JDBC_CLIENT.convertPredicate(
                        SESSION,
                        translateToConnectorExpression(
                                new Call(NEGATION_BIGINT, ImmutableList.of(new Reference(BIGINT, "c_bigint_symbol")))),
                        Map.of("c_bigint_symbol", BIGINT_COLUMN))
                .orElseThrow();

        assertThat(converted.expression()).isEqualTo("-(\"c_bigint\")");
        assertThat(converted.parameters()).isEqualTo(List.of());
    }

    @Test
    public void testConvertBetween()
    {
        // -c_bigint BETWEEN 1 AND 10 — a non-trivial value produces the Let-wrapped form, which
        // reaches the connector as a single `$between` and is pushed only for numeric operands
        ParameterizedExpression converted = JDBC_CLIENT.convertPredicate(
                        SESSION,
                        translateToConnectorExpression(
                                between(FUNCTIONS.getMetadata(),
                                        CHAR_VARCHAR_COERCION,
                                        emptySymbolAllocator(),
                                        new Call(NEGATION_BIGINT, ImmutableList.of(new Reference(BIGINT, "c_bigint_symbol"))),
                                        new Constant(BIGINT, 1L),
                                        new Constant(BIGINT, 10L))),
                        Map.of("c_bigint_symbol", BIGINT_COLUMN))
                .orElseThrow();
        assertThat(converted.expression()).isEqualTo("(-(\"c_bigint\")) BETWEEN (?) AND (?)");
        assertThat(converted.parameters()).isEqualTo(List.of(
                new QueryParameter(BIGINT, Optional.of(1L)),
                new QueryParameter(BIGINT, Optional.of(10L))));

        // Ordering comparisons over collatable types must not be pushed down without an explicit
        // collation; the `$between` type gate refuses non-numeric operands
        assertThat(JDBC_CLIENT.convertPredicate(
                SESSION,
                translateToConnectorExpression(
                        between(FUNCTIONS.getMetadata(),
                                CHAR_VARCHAR_COERCION,
                                emptySymbolAllocator(),
                                new Coalesce(
                                        new Reference(VARCHAR, "a_varchar_symbol"),
                                        new Reference(VARCHAR, "b_varchar_symbol")),
                                new Constant(VARCHAR, utf8Slice("A")),
                                new Constant(VARCHAR, utf8Slice("Z")))),
                ImmutableMap.of("a_varchar_symbol", VARCHAR_COLUMN, "b_varchar_symbol", VARCHAR_COLUMN2)))
                .isEmpty();
    }

    @Test
    public void testConvertIsNull()
    {
        // c_varchar IS NULL
        ParameterizedExpression converted = JDBC_CLIENT.convertPredicate(
                        SESSION,
                        translateToConnectorExpression(
                                new IsNull(
                                        new Reference(VARCHAR, "c_varchar_symbol"))),
                        Map.of("c_varchar_symbol", VARCHAR_COLUMN))
                .orElseThrow();
        assertThat(converted.expression()).isEqualTo("(\"c_varchar\") IS NULL");
        assertThat(converted.parameters()).isEqualTo(List.of());
    }

    @Test
    public void testConvertIsNotNull()
    {
        // c_varchar IS NOT NULL
        ParameterizedExpression converted = JDBC_CLIENT.convertPredicate(
                        SESSION,
                        translateToConnectorExpression(
                                not(FUNCTIONS.getMetadata(), CHAR_VARCHAR_COERCION, new IsNull(new Reference(VARCHAR, "c_varchar_symbol")))),
                        Map.of("c_varchar_symbol", VARCHAR_COLUMN))
                .orElseThrow();
        assertThat(converted.expression()).isEqualTo("(\"c_varchar\") IS NOT NULL");
        assertThat(converted.parameters()).isEqualTo(List.of());
    }

    @Test
    public void testConvertNullIf()
    {
        // nullif(a_varchar, b_varchar)
        ParameterizedExpression converted = JDBC_CLIENT.convertPredicate(
                        SESSION,
                        translateToConnectorExpression(
                                nullIf(FUNCTIONS.getMetadata(),
                                        FUNCTIONS.getPlannerContext().getTypeManager(),
                                        CHAR_VARCHAR_COERCION,
                                        emptySymbolAllocator(),
                                        new Reference(VARCHAR, "a_varchar_symbol"),
                                        new Reference(VARCHAR, "b_varchar_symbol"))),
                        ImmutableMap.of("a_varchar_symbol", VARCHAR_COLUMN, "b_varchar_symbol", VARCHAR_COLUMN))
                .orElseThrow();
        assertThat(converted.expression()).isEqualTo("NULLIF((\"c_varchar\"), (\"c_varchar\"))");
        assertThat(converted.parameters()).isEqualTo(List.of());
    }

    @Test
    public void testConvertNotExpression()
    {
        // NOT(expression)
        ParameterizedExpression converted = JDBC_CLIENT.convertPredicate(
                        SESSION,
                        translateToConnectorExpression(
                                not(FUNCTIONS.getMetadata(),
                                        CHAR_VARCHAR_COERCION,
                                        not(FUNCTIONS.getMetadata(), CHAR_VARCHAR_COERCION, new IsNull(new Reference(VARCHAR, "c_varchar_symbol"))))),
                        Map.of("c_varchar_symbol", VARCHAR_COLUMN))
                .orElseThrow();
        assertThat(converted.expression()).isEqualTo("NOT ((\"c_varchar\") IS NOT NULL)");
        assertThat(converted.parameters()).isEqualTo(List.of());
    }

    @Test
    public void testConvertIn()
    {
        ParameterizedExpression converted = JDBC_CLIENT.convertPredicate(
                        SESSION,
                        translateToConnectorExpression(
                                new In(new Reference(createVarcharType(10), "c_varchar"),
                                        List.of(
                                                new Constant(VARCHAR_COLUMN.getColumnType(), utf8Slice("value1")),
                                                new Constant(VARCHAR_COLUMN.getColumnType(), utf8Slice("value2")),
                                                new Reference(createVarcharType(10), "c_varchar2")))),
                        Map.of(VARCHAR_COLUMN.getColumnName(), VARCHAR_COLUMN, VARCHAR_COLUMN2.getColumnName(), VARCHAR_COLUMN2))
                .orElseThrow();
        assertThat(converted.expression()).isEqualTo("(\"c_varchar\") IN (?, ?, \"c_varchar2\")");
        assertThat(converted.parameters()).isEqualTo(List.of(
                new QueryParameter(createVarcharType(10), Optional.of(utf8Slice("value1"))),
                new QueryParameter(createVarcharType(10), Optional.of(utf8Slice("value2")))));
    }

    @Test
    public void testConvertCoalesce()
    {
        // COALESCE(varchar, varchar)
        ParameterizedExpression converted = JDBC_CLIENT.convertPredicate(
                        SESSION,
                        translateToConnectorExpression(
                                new Coalesce(
                                        new Reference(VARCHAR, "c_varchar_symbol"),
                                        new Reference(VARCHAR, "c_varchar_symbol_2"))),
                        Map.of("c_varchar_symbol", VARCHAR_COLUMN, "c_varchar_symbol_2", VARCHAR_COLUMN2))
                .orElseThrow();
        assertThat(converted.expression()).isEqualTo("COALESCE(\"c_varchar\",\"c_varchar2\")");
        assertThat(converted.parameters()).isEqualTo(List.of());

        // COALESCE(bigint, bigint, bigint)
        converted = JDBC_CLIENT.convertPredicate(
                        SESSION,
                        translateToConnectorExpression(
                                new Coalesce(
                                        new Reference(BIGINT, "c_bigint_symbol"),
                                        new Reference(BIGINT, "c_bigint_symbol_2"),
                                        new Constant(BIGINT, 123L))),
                        Map.of("c_bigint_symbol", BIGINT_COLUMN, "c_bigint_symbol_2", BIGINT_COLUMN2))
                .orElseThrow();
        assertThat(converted.expression()).isEqualTo("COALESCE(\"c_bigint\",\"c_bigint2\",?)");
        assertThat(converted.parameters()).isEqualTo(List.of(new QueryParameter(BIGINT, Optional.of(123L))));
    }

    @Test
    public void testGetColumnsSkipsArrayDimensionsQueryForNonArrayTable()
    {
        List<ColumnRow> rows = List.of(
                new ColumnRow("id", Types.INTEGER, "int4", Optional.of(10), Optional.of(0), columnNoNulls, Optional.of("primary key")),
                new ColumnRow("name", Types.VARCHAR, "varchar", Optional.of(20), Optional.empty(), columnNullable, Optional.empty()),
                new ColumnRow("created_at", Types.TIMESTAMP, "timestamptz", Optional.of(35), Optional.of(6), columnNullable, Optional.empty()));
        RecordingMetadataConnection recording = new RecordingMetadataConnection(rows, ImmutableMap.of());
        PostgreSqlClient client = createClient(recording);

        List<JdbcColumnHandle> columns = client.getColumns(
                sessionWithArrayMapping(AS_ARRAY),
                new SchemaTableName("public", "non_array_table"),
                new RemoteTableName(Optional.empty(), Optional.of("public"), "non_array_table"));

        assertThat(columns).containsExactly(
                JdbcColumnHandle.builder()
                        .setColumnName("id")
                        .setJdbcTypeHandle(new JdbcTypeHandle(Types.INTEGER, Optional.of("int4"), Optional.of(10), Optional.of(0), Optional.empty(), Optional.empty()))
                        .setColumnType(INTEGER)
                        .setNullable(false)
                        .setComment(Optional.of("primary key"))
                        .build(),
                JdbcColumnHandle.builder()
                        .setColumnName("name")
                        .setJdbcTypeHandle(new JdbcTypeHandle(Types.VARCHAR, Optional.of("varchar"), Optional.of(20), Optional.empty(), Optional.empty(), Optional.empty()))
                        .setColumnType(createVarcharType(20))
                        .setNullable(true)
                        .setComment(Optional.empty())
                        .build(),
                JdbcColumnHandle.builder()
                        .setColumnName("created_at")
                        .setJdbcTypeHandle(new JdbcTypeHandle(Types.TIMESTAMP, Optional.of("timestamptz"), Optional.of(35), Optional.of(6), Optional.empty(), Optional.empty()))
                        .setColumnType(TimestampWithTimeZoneType.createTimestampWithTimeZoneType(6))
                        .setTimeZone(Optional.of(TimeZoneKey.UTC_KEY))
                        .setNullable(true)
                        .setComment(Optional.empty())
                        .build());
        assertThat(recording.metadataGetColumnsCalls()).isEqualTo(1);
        assertThat(recording.arrayDimensionQueries()).isEqualTo(0);
        assertThat(recording.totalQueries()).isEqualTo(1);
    }

    @Test
    public void testGetColumnsSkipsArrayDimensionsQueryForEmptyTable()
    {
        RecordingMetadataConnection recording = new RecordingMetadataConnection(List.of(), ImmutableMap.of());
        PostgreSqlClient client = createClient(recording);

        assertThatThrownBy(() -> client.getColumns(
                sessionWithArrayMapping(AS_ARRAY),
                new SchemaTableName("public", "empty_table"),
                new RemoteTableName(Optional.empty(), Optional.of("public"), "empty_table")))
                .isInstanceOf(TableNotFoundException.class)
                .hasMessage("Table 'public.empty_table' has no supported columns (all 0 columns are not supported)");
        assertThat(recording.metadataGetColumnsCalls()).isEqualTo(1);
        assertThat(recording.arrayDimensionQueries()).isEqualTo(0);
        assertThat(recording.totalQueries()).isEqualTo(1);
    }

    @Test
    public void testGetColumnsFetchesArrayDimensionsWhenArrayColumnPresent()
    {
        List<ColumnRow> rows = List.of(
                new ColumnRow("id", Types.INTEGER, "int4", Optional.of(10), Optional.of(0), columnNoNulls, Optional.empty()),
                new ColumnRow("matrix", Types.ARRAY, "_int4", Optional.of(10), Optional.of(0), columnNullable, Optional.of("2d int array")));
        RecordingMetadataConnection recording = new RecordingMetadataConnection(rows, ImmutableMap.of("matrix", 2));
        PostgreSqlClient client = createClient(recording);

        List<JdbcColumnHandle> columns = client.getColumns(
                sessionWithArrayMapping(AS_ARRAY),
                new SchemaTableName("public", "array_table"),
                new RemoteTableName(Optional.empty(), Optional.of("public"), "array_table"));

        assertThat(columns).containsExactly(
                JdbcColumnHandle.builder()
                        .setColumnName("id")
                        .setJdbcTypeHandle(new JdbcTypeHandle(Types.INTEGER, Optional.of("int4"), Optional.of(10), Optional.of(0), Optional.empty(), Optional.empty()))
                        .setColumnType(INTEGER)
                        .setNullable(false)
                        .build(),
                JdbcColumnHandle.builder()
                        .setColumnName("matrix")
                        .setJdbcTypeHandle(new JdbcTypeHandle(Types.ARRAY, Optional.of("_int4"), Optional.of(10), Optional.of(0), Optional.of(2), Optional.empty()))
                        .setColumnType(new ArrayType(new ArrayType(INTEGER)))
                        .setNullable(true)
                        .setComment(Optional.of("2d int array"))
                        .build());
        assertThat(recording.metadataGetColumnsCalls()).isEqualTo(1);
        assertThat(recording.arrayDimensionQueries()).isEqualTo(1);
        assertThat(recording.totalQueries()).isEqualTo(2);
        assertThat(recording.arrayDimensionsQueriedAfterColumnsResultSetClosed()).isTrue();
        assertThat(recording.boundParameters()).containsExactly("public", "array_table");
    }

    @Test
    public void testGetColumnsSkipsArrayDimensionsQueryWhenArrayMappingAsJson()
    {
        List<ColumnRow> rows = List.of(
                new ColumnRow("matrix", Types.ARRAY, "_int4", Optional.of(10), Optional.of(0), columnNullable, Optional.empty()));
        RecordingMetadataConnection recording = new RecordingMetadataConnection(rows, ImmutableMap.of("matrix", 2));
        PostgreSqlClient client = createClient(recording);

        List<JdbcColumnHandle> columns = client.getColumns(
                sessionWithArrayMapping(AS_JSON),
                new SchemaTableName("public", "array_table"),
                new RemoteTableName(Optional.empty(), Optional.of("public"), "array_table"));

        assertThat(columns).hasSize(1);
        assertThat(columns.getFirst().getColumnName()).isEqualTo("matrix");
        assertThat(columns.getFirst().getColumnType().getBaseName()).isEqualTo(JSON);
        assertThat(columns.getFirst().getJdbcTypeHandle().arrayDimensions()).isEmpty();
        assertThat(recording.metadataGetColumnsCalls()).isEqualTo(1);
        assertThat(recording.arrayDimensionQueries()).isEqualTo(0);
        assertThat(recording.totalQueries()).isEqualTo(1);
    }

    private static PostgreSqlClient createClient(RecordingMetadataConnection recording)
    {
        return new PostgreSqlClient(
                new BaseJdbcConfig(),
                new PostgreSqlConfig(),
                new JdbcStatisticsConfig(),
                _ -> recording.connection(),
                new CollationAwareQueryBuilder(RemoteQueryModifier.NONE),
                new TestingPostgreSqlConnectorContext().getTypeManager(),
                new DefaultIdentifierMapping(),
                RemoteQueryModifier.NONE);
    }

    private static ConnectorSession sessionWithArrayMapping(ArrayMapping arrayMapping)
    {
        return TestingConnectorSession.builder()
                .setPropertyMetadata(ImmutableList.<PropertyMetadata<?>>builder()
                        .addAll(new JdbcMetadataSessionProperties(new JdbcMetadataConfig(), Optional.empty()).getSessionProperties())
                        .addAll(new TypeHandlingJdbcSessionProperties(new TypeHandlingJdbcConfig()).getSessionProperties())
                        .addAll(new PostgreSqlSessionProperties(new PostgreSqlConfig()).getSessionProperties())
                        .build())
                .setPropertyValues(ImmutableMap.of(ARRAY_MAPPING, arrayMapping.name()))
                .build();
    }

    private record ColumnRow(
            String columnName,
            int dataType,
            String typeName,
            Optional<Integer> columnSize,
            Optional<Integer> decimalDigits,
            int nullable,
            Optional<String> remarks) {}

    private static final class RecordingMetadataConnection
    {
        private static final int INT4_OID = 23;
        private static final int INT4_ARRAY_OID = 1007;

        private final List<ColumnRow> columns;
        private final Map<String, Integer> arrayDimensions;
        private final AtomicInteger metadataGetColumnsCalls = new AtomicInteger();
        private final AtomicInteger arrayDimensionQueries = new AtomicInteger();
        private final AtomicBoolean columnsResultSetClosed = new AtomicBoolean();
        private final AtomicBoolean arrayDimensionsQueriedAfterColumnsResultSetClosed = new AtomicBoolean();
        private final List<String> boundParameters = new ArrayList<>();

        private RecordingMetadataConnection(List<ColumnRow> columns, Map<String, Integer> arrayDimensions)
        {
            this.columns = List.copyOf(columns);
            this.arrayDimensions = ImmutableMap.copyOf(arrayDimensions);
        }

        Connection connection()
        {
            TypeInfo typeInfo = newProxy(TypeInfo.class, (_, method, args) -> switch (method.getName()) {
                case "getPGType" -> {
                    if (args[0] instanceof String typeName) {
                        if ("_int4".equals(typeName)) {
                            yield INT4_ARRAY_OID;
                        }
                        throw new AssertionError("Unexpected PG type name: " + typeName);
                    }
                    int oid = (Integer) args[0];
                    if (oid == INT4_OID) {
                        yield "int4";
                    }
                    throw new AssertionError("Unexpected PG type oid: " + oid);
                }
                case "getPGArrayElement" -> {
                    int oid = (Integer) args[0];
                    if (oid == INT4_ARRAY_OID) {
                        yield INT4_OID;
                    }
                    throw new AssertionError("Unexpected PG array oid: " + oid);
                }
                case "getSQLType" -> {
                    int oid = (Integer) args[0];
                    if (oid == INT4_OID) {
                        yield Types.INTEGER;
                    }
                    throw new AssertionError("Unexpected SQL type oid: " + oid);
                }
                default -> throw new AssertionError("Unexpected TypeInfo method: " + method.getName());
            });

            BaseConnection pgConnection = newProxy(BaseConnection.class, (_, method, _) -> switch (method.getName()) {
                case "getTypeInfo" -> typeInfo;
                default -> throw new AssertionError("Unexpected BaseConnection method: " + method.getName());
            });

            DatabaseMetaData metaData = newProxy(DatabaseMetaData.class, (_, method, _) -> switch (method.getName()) {
                case "getSearchStringEscape" -> "\\";
                case "getColumns" -> {
                    metadataGetColumnsCalls.incrementAndGet();
                    columnsResultSetClosed.set(false);
                    yield createColumnsResultSet(columns, columnsResultSetClosed);
                }
                default -> throw new AssertionError("Unexpected DatabaseMetaData method: " + method.getName());
            });

            return newProxy(Connection.class, (_, method, args) -> switch (method.getName()) {
                case "getMetaData" -> metaData;
                case "prepareStatement" -> {
                    String sql = (String) args[0];
                    assertThat(sql).contains("FROM pg_attribute");
                    arrayDimensionsQueriedAfterColumnsResultSetClosed.set(columnsResultSetClosed.get());
                    yield createArrayDimensionsStatement();
                }
                case "unwrap" -> {
                    assertThat(args[0]).isEqualTo(BaseConnection.class);
                    assertThat(columnsResultSetClosed.get()).isTrue();
                    yield pgConnection;
                }
                case "close" -> null;
                default -> throw new AssertionError("Unexpected Connection method: " + method.getName());
            });
        }

        private PreparedStatement createArrayDimensionsStatement()
        {
            return newProxy(PreparedStatement.class, (_, method, args) -> switch (method.getName()) {
                case "setString" -> {
                    boundParameters.add((String) args[1]);
                    yield null;
                }
                case "executeQuery" -> {
                    arrayDimensionQueries.incrementAndGet();
                    yield createArrayDimensionsResultSet(arrayDimensions);
                }
                case "close" -> null;
                default -> throw new AssertionError("Unexpected PreparedStatement method: " + method.getName());
            });
        }

        private static ResultSet createColumnsResultSet(List<ColumnRow> rows, AtomicBoolean closed)
        {
            int[] index = {-1};
            boolean[] lastWasNull = {false};
            return newProxy(ResultSet.class, (_, method, args) -> switch (method.getName()) {
                case "next" -> {
                    index[0]++;
                    yield index[0] < rows.size();
                }
                case "getString" -> {
                    ColumnRow row = rows.get(index[0]);
                    String value = switch ((String) args[0]) {
                        case "COLUMN_NAME" -> row.columnName();
                        case "TYPE_NAME" -> row.typeName();
                        case "REMARKS" -> row.remarks().orElse(null);
                        default -> throw new AssertionError("Unexpected getString column: " + args[0]);
                    };
                    lastWasNull[0] = (value == null);
                    yield value;
                }
                case "getInt" -> {
                    ColumnRow row = rows.get(index[0]);
                    Optional<Integer> value = switch ((String) args[0]) {
                        case "DATA_TYPE" -> Optional.of(row.dataType());
                        case "COLUMN_SIZE" -> row.columnSize();
                        case "DECIMAL_DIGITS" -> row.decimalDigits();
                        case "NULLABLE" -> Optional.of(row.nullable());
                        default -> throw new AssertionError("Unexpected getInt column: " + args[0]);
                    };
                    lastWasNull[0] = value.isEmpty();
                    yield value.orElse(0);
                }
                case "wasNull" -> lastWasNull[0];
                case "close" -> {
                    closed.set(true);
                    yield null;
                }
                default -> throw new AssertionError("Unexpected ResultSet method: " + method.getName());
            });
        }

        private static ResultSet createArrayDimensionsResultSet(Map<String, Integer> dimensions)
        {
            List<Map.Entry<String, Integer>> entries = List.copyOf(dimensions.entrySet());
            int[] index = {-1};
            return newProxy(ResultSet.class, (_, method, args) -> switch (method.getName()) {
                case "next" -> {
                    index[0]++;
                    yield index[0] < entries.size();
                }
                case "getString" -> {
                    assertThat(args[0]).isEqualTo("attname");
                    yield entries.get(index[0]).getKey();
                }
                case "getInt" -> {
                    assertThat(args[0]).isEqualTo("attndims");
                    yield entries.get(index[0]).getValue();
                }
                case "close" -> null;
                default -> throw new AssertionError("Unexpected ResultSet method: " + method.getName());
            });
        }

        int metadataGetColumnsCalls()
        {
            return metadataGetColumnsCalls.get();
        }

        int arrayDimensionQueries()
        {
            return arrayDimensionQueries.get();
        }

        int totalQueries()
        {
            return metadataGetColumnsCalls.get() + arrayDimensionQueries.get();
        }

        boolean arrayDimensionsQueriedAfterColumnsResultSetClosed()
        {
            return arrayDimensionsQueriedAfterColumnsResultSetClosed.get();
        }

        List<String> boundParameters()
        {
            return List.copyOf(boundParameters);
        }
    }

    private ConnectorExpression translateToConnectorExpression(Expression expression)
    {
        return ConnectorExpressionTranslator.translate(TEST_SESSION, expression)
                .orElseThrow();
    }
}
