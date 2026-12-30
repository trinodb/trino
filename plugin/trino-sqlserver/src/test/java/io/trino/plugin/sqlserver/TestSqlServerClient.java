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

import io.trino.plugin.base.mapping.DefaultIdentifierMapping;
import io.trino.plugin.jdbc.BaseJdbcConfig;
import io.trino.plugin.jdbc.CaseSensitivity;
import io.trino.plugin.jdbc.ColumnMapping;
import io.trino.plugin.jdbc.DefaultQueryBuilder;
import io.trino.plugin.jdbc.JdbcClient;
import io.trino.plugin.jdbc.JdbcColumnHandle;
import io.trino.plugin.jdbc.JdbcExpression;
import io.trino.plugin.jdbc.JdbcJoinCondition;
import io.trino.plugin.jdbc.JdbcStatisticsConfig;
import io.trino.plugin.jdbc.JdbcTypeHandle;
import io.trino.plugin.jdbc.QueryParameter;
import io.trino.plugin.jdbc.expression.ParameterizedExpression;
import io.trino.plugin.jdbc.logging.RemoteQueryModifier;
import io.trino.spi.connector.AggregateFunction;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.expression.Call;
import io.trino.spi.expression.ConnectorExpression;
import io.trino.spi.expression.Constant;
import io.trino.spi.expression.Variable;
import io.trino.spi.type.CharType;
import io.trino.spi.type.Type;
import org.junit.jupiter.api.Test;

import java.sql.Types;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static io.trino.plugin.jdbc.CaseSensitivity.CASE_SENSITIVE;
import static io.trino.spi.connector.JoinCondition.Operator.EQUAL;
import static io.trino.spi.connector.JoinCondition.Operator.NOT_EQUAL;
import static io.trino.spi.expression.StandardFunctions.IDENTICAL_OPERATOR_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.NOT_FUNCTION_NAME;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.CharType.createCharType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.VarcharType.createVarcharType;
import static io.trino.testing.TestingConnectorSession.SESSION;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static org.assertj.core.api.Assertions.assertThat;

public class TestSqlServerClient
{
    private static final JdbcColumnHandle BIGINT_COLUMN =
            JdbcColumnHandle.builder()
                    .setColumnName("c_bigint")
                    .setColumnType(BIGINT)
                    .setJdbcTypeHandle(new JdbcTypeHandle(Types.BIGINT, Optional.of("int8"), Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty()))
                    .build();

    private static final JdbcColumnHandle DOUBLE_COLUMN =
            JdbcColumnHandle.builder()
                    .setColumnName("c_double")
                    .setColumnType(DOUBLE)
                    .setJdbcTypeHandle(new JdbcTypeHandle(Types.DOUBLE, Optional.of("double"), Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty()))
                    .build();

    private static final JdbcClient JDBC_CLIENT = new SqlServerClient(
            new BaseJdbcConfig(),
            new JdbcStatisticsConfig(),
            _ -> {
                throw new UnsupportedOperationException();
            },
            new DefaultQueryBuilder(RemoteQueryModifier.NONE),
            TESTING_TYPE_MANAGER,
            new DefaultIdentifierMapping(),
            RemoteQueryModifier.NONE);

    private static JdbcColumnHandle characterColumn(String name, Type type, CaseSensitivity caseSensitivity)
    {
        return JdbcColumnHandle.builder()
                .setColumnName(name)
                .setColumnType(type)
                .setJdbcTypeHandle(new JdbcTypeHandle(
                        type instanceof CharType ? Types.CHAR : Types.VARCHAR,
                        Optional.of(type instanceof CharType ? "char" : "varchar"),
                        Optional.of(10),
                        Optional.empty(),
                        Optional.empty(),
                        Optional.of(caseSensitivity)))
                .build();
    }

    @Test
    public void testVarcharEqualityJoinPushdownDisabledUnderPadSpace()
    {
        SqlServerClient client = (SqlServerClient) JDBC_CLIENT;
        JdbcColumnHandle varcharColumn = characterColumn("v", createVarcharType(10), CASE_SENSITIVE);

        assertThat(client.isSupportedJoinCondition(SESSION, new JdbcJoinCondition(varcharColumn, EQUAL, varcharColumn))).isFalse();
        assertThat(client.isSupportedJoinCondition(SESSION, new JdbcJoinCondition(varcharColumn, NOT_EQUAL, varcharColumn))).isFalse();
    }

    @Test
    public void testCharEqualityJoinPushdownEnabledUnderCaseSensitiveCollation()
    {
        SqlServerClient client = (SqlServerClient) JDBC_CLIENT;
        JdbcColumnHandle charColumn = characterColumn("c", createCharType(10), CASE_SENSITIVE);

        assertThat(client.isSupportedJoinCondition(SESSION, new JdbcJoinCondition(charColumn, EQUAL, charColumn))).isTrue();
        assertThat(client.isSupportedJoinCondition(SESSION, new JdbcJoinCondition(charColumn, NOT_EQUAL, charColumn))).isTrue();
    }

    @Test
    public void testConvertIdenticalPredicate()
    {
        JdbcColumnHandle otherBigintColumn = JdbcColumnHandle.builder()
                .setColumnName("c_bigint_2")
                .setColumnType(BIGINT)
                .setJdbcTypeHandle(new JdbcTypeHandle(Types.BIGINT, Optional.of("int8"), Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty()))
                .build();
        JdbcColumnHandle varcharColumn = characterColumn("c_varchar", createVarcharType(10), CASE_SENSITIVE);

        Variable left = new Variable("v_left", BIGINT);
        Variable right = new Variable("v_right", BIGINT);

        // Two numeric columns: strictly 2-valued SQL Server rewrite
        Optional<ParameterizedExpression> identicalColumns = JDBC_CLIENT.convertPredicate(
                SESSION,
                new Call(BOOLEAN, IDENTICAL_OPERATOR_FUNCTION_NAME, List.of(left, right)),
                Map.of(left.getName(), BIGINT_COLUMN, right.getName(), otherBigintColumn));
        assertThat(identicalColumns).isPresent();
        assertThat(identicalColumns.get().expression())
                .isEqualTo("(((\"c_bigint\") IS NOT NULL AND (\"c_bigint_2\") IS NOT NULL AND (\"c_bigint\") = (\"c_bigint_2\")) OR ((\"c_bigint\") IS NULL AND (\"c_bigint_2\") IS NULL))");
        assertThat(identicalColumns.get().parameters()).isEmpty();

        // Negated $identical (IS DISTINCT FROM)
        Optional<ParameterizedExpression> distinctColumns = JDBC_CLIENT.convertPredicate(
                SESSION,
                new Call(BOOLEAN, NOT_FUNCTION_NAME, List.of(new Call(BOOLEAN, IDENTICAL_OPERATOR_FUNCTION_NAME, List.of(left, right)))),
                Map.of(left.getName(), BIGINT_COLUMN, right.getName(), otherBigintColumn));
        assertThat(distinctColumns).isPresent();
        assertThat(distinctColumns.get().expression())
                .isEqualTo("NOT ((((\"c_bigint\") IS NOT NULL AND (\"c_bigint_2\") IS NOT NULL AND (\"c_bigint\") = (\"c_bigint_2\")) OR ((\"c_bigint\") IS NULL AND (\"c_bigint_2\") IS NULL)))");
        assertThat(distinctColumns.get().parameters()).isEmpty();

        // Numeric column with constant repeats query parameter in positional order
        Optional<ParameterizedExpression> identicalWithConstant = JDBC_CLIENT.convertPredicate(
                SESSION,
                new Call(BOOLEAN, IDENTICAL_OPERATOR_FUNCTION_NAME, List.of(left, new Constant(42L, BIGINT))),
                Map.of(left.getName(), BIGINT_COLUMN));
        assertThat(identicalWithConstant).isPresent();
        assertThat(identicalWithConstant.get().expression())
                .isEqualTo("(((\"c_bigint\") IS NOT NULL AND (?) IS NOT NULL AND (\"c_bigint\") = (?)) OR ((\"c_bigint\") IS NULL AND (?) IS NULL))");
        assertThat(identicalWithConstant.get().parameters())
                .isEqualTo(List.of(
                        new QueryParameter(BIGINT, Optional.of(42L)),
                        new QueryParameter(BIGINT, Optional.of(42L)),
                        new QueryParameter(BIGINT, Optional.of(42L))));

        // Non-numeric type (varchar) is not converted
        Variable varcharLeft = new Variable("v_varchar_left", createVarcharType(10));
        Variable varcharRight = new Variable("v_varchar_right", createVarcharType(10));
        assertThat(JDBC_CLIENT.convertPredicate(
                SESSION,
                new Call(BOOLEAN, IDENTICAL_OPERATOR_FUNCTION_NAME, List.of(varcharLeft, varcharRight)),
                Map.of(varcharLeft.getName(), varcharColumn, varcharRight.getName(), varcharColumn)))
                .isEmpty();
    }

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
                Optional.of("count_big(*)"));

        // count(bigint)
        testImplementAggregation(
                new AggregateFunction("count", BIGINT, List.of(bigintVariable), List.of(), false, Optional.empty()),
                Map.of(bigintVariable.getName(), BIGINT_COLUMN),
                Optional.of("count_big(\"c_bigint\")"));

        // count(double)
        testImplementAggregation(
                new AggregateFunction("count", BIGINT, List.of(doubleVariable), List.of(), false, Optional.empty()),
                Map.of(doubleVariable.getName(), DOUBLE_COLUMN),
                Optional.of("count_big(\"c_double\")"));

        // count(DISTINCT bigint)
        testImplementAggregation(
                new AggregateFunction("count", BIGINT, List.of(bigintVariable), List.of(), true, Optional.empty()),
                Map.of(bigintVariable.getName(), BIGINT_COLUMN),
                Optional.empty());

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
                new AggregateFunction("sum", DOUBLE, List.of(doubleVariable), List.of(), true, Optional.empty()),
                Map.of(doubleVariable.getName(), DOUBLE_COLUMN),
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
            assertThat(result.get().getExpression())
                    .isEqualTo(expectedExpression.get());
            Optional<ColumnMapping> columnMapping = JDBC_CLIENT.toColumnMapping(SESSION, null, result.get().getJdbcTypeHandle());
            assertThat(columnMapping.isPresent())
                    .describedAs("No mapping for: " + result.get().getJdbcTypeHandle())
                    .isTrue();
            assertThat(columnMapping.get().getType())
                    .isEqualTo(aggregateFunction.getOutputType());
        }
    }
}
