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
package io.trino.plugin.redshift;

import io.trino.plugin.base.mapping.DefaultIdentifierMapping;
import io.trino.plugin.jdbc.BaseJdbcConfig;
import io.trino.plugin.jdbc.ConnectionFactory;
import io.trino.plugin.jdbc.DefaultQueryBuilder;
import io.trino.plugin.jdbc.ForwardingConnection;
import io.trino.plugin.jdbc.JdbcColumnHandle;
import io.trino.plugin.jdbc.JdbcExpression;
import io.trino.plugin.jdbc.JdbcJoinCondition;
import io.trino.plugin.jdbc.JdbcMetadataConfig;
import io.trino.plugin.jdbc.JdbcMetadataSessionProperties;
import io.trino.plugin.jdbc.JdbcSortItem;
import io.trino.plugin.jdbc.JdbcStatisticsConfig;
import io.trino.plugin.jdbc.JdbcTableHandle;
import io.trino.plugin.jdbc.JdbcTypeHandle;
import io.trino.plugin.jdbc.PredicatePushdownController;
import io.trino.plugin.jdbc.PredicatePushdownController.DomainPushdownResult;
import io.trino.plugin.jdbc.RemoteTableName;
import io.trino.plugin.jdbc.expression.ParameterizedExpression;
import io.trino.plugin.jdbc.logging.RemoteQueryModifier;
import io.trino.spi.connector.AggregateFunction;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.JoinCondition;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.connector.SortOrder;
import io.trino.spi.expression.Call;
import io.trino.spi.expression.FunctionName;
import io.trino.spi.expression.Variable;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.type.CharType;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarcharType;
import io.trino.testing.TestingConnectorSession;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Types;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.plugin.jdbc.JdbcMetadataSessionProperties.DOMAIN_COMPACTION_THRESHOLD;
import static io.trino.spi.expression.StandardFunctions.EQUAL_OPERATOR_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.GREATER_THAN_OPERATOR_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.GREATER_THAN_OR_EQUAL_OPERATOR_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.LESS_THAN_OPERATOR_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.LESS_THAN_OR_EQUAL_OPERATOR_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.NOT_EQUAL_OPERATOR_FUNCTION_NAME;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.CharType.createCharType;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MICROS;
import static io.trino.spi.type.VarcharType.createVarcharType;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestRedshiftClient
{
    private static final CharType CHAR_TYPE = createCharType(3);
    private static final VarcharType VARCHAR_TYPE = createVarcharType(3);

    private static final JdbcColumnHandle CHAR_COLUMN = column("c_char", CHAR_TYPE, Types.CHAR, "bpchar", 3);
    private static final JdbcColumnHandle VARCHAR_COLUMN = column("c_varchar", VARCHAR_TYPE, Types.VARCHAR, "varchar", 3);
    private static final JdbcColumnHandle TIMESTAMP_TZ_COLUMN = column("c_timestamptz", TIMESTAMP_TZ_MICROS, Types.TIMESTAMP_WITH_TIMEZONE, "timestamptz", 35);
    private static final JdbcTableHandle TABLE = new JdbcTableHandle(
            new SchemaTableName("test_schema", "test_table"),
            new RemoteTableName(Optional.empty(), Optional.of("test_schema"), "test_table"),
            Optional.empty());

    private static final RedshiftClient CLIENT = createClient(_ -> { throw new UnsupportedOperationException(); });

    private static final ConnectorSession SESSION = session(Map.of());

    @Test
    public void testConvertStringComparison()
    {
        // Redshift ignores trailing spaces, so only equality on CHAR matches Trino
        for (FunctionName equality : List.of(EQUAL_OPERATOR_FUNCTION_NAME, NOT_EQUAL_OPERATOR_FUNCTION_NAME)) {
            assertThat(convertComparison(equality, CHAR_COLUMN)).isPresent();
            assertThat(convertComparison(equality, VARCHAR_COLUMN)).isEmpty();
            assertThat(convertComparison(equality, TIMESTAMP_TZ_COLUMN)).isPresent();
        }
        for (FunctionName ordering : List.of(LESS_THAN_OPERATOR_FUNCTION_NAME, LESS_THAN_OR_EQUAL_OPERATOR_FUNCTION_NAME, GREATER_THAN_OPERATOR_FUNCTION_NAME, GREATER_THAN_OR_EQUAL_OPERATOR_FUNCTION_NAME)) {
            assertThat(convertComparison(ordering, CHAR_COLUMN)).isEmpty();
            assertThat(convertComparison(ordering, VARCHAR_COLUMN)).isEmpty();
            assertThat(convertComparison(ordering, TIMESTAMP_TZ_COLUMN)).isPresent();
        }
    }

    @Test
    public void testStringJoinCondition()
    {
        for (JoinCondition.Operator operator : JoinCondition.Operator.values()) {
            boolean equality = operator == JoinCondition.Operator.EQUAL || operator == JoinCondition.Operator.NOT_EQUAL;
            assertThat(CLIENT.isSupportedJoinCondition(SESSION, new JdbcJoinCondition(CHAR_COLUMN, operator, CHAR_COLUMN)))
                    .as("char %s", operator)
                    .isEqualTo(equality);
            assertThat(CLIENT.isSupportedJoinCondition(SESSION, new JdbcJoinCondition(VARCHAR_COLUMN, operator, VARCHAR_COLUMN)))
                    .as("varchar %s", operator)
                    .isFalse();
            assertThat(CLIENT.isSupportedJoinCondition(SESSION, new JdbcJoinCondition(TIMESTAMP_TZ_COLUMN, operator, TIMESTAMP_TZ_COLUMN)))
                    .as("timestamp with time zone %s", operator)
                    .isEqualTo(operator != JoinCondition.Operator.IDENTICAL);
        }
    }

    @Test
    public void testCharDomainPushdown()
    {
        PredicatePushdownController controller = CLIENT.toColumnMapping(SESSION, null, CHAR_COLUMN.getJdbcTypeHandle()).orElseThrow().getPredicatePushdownController();
        Domain equality = Domain.singleValue(CHAR_TYPE, utf8Slice("a"));
        Domain in = Domain.multipleValues(CHAR_TYPE, List.of(utf8Slice("a"), utf8Slice("b")));
        Domain range = Domain.create(ValueSet.ofRanges(Range.lessThan(CHAR_TYPE, utf8Slice("a"))), false);
        // Not-equal and NOT IN are rendered as NOT (v = ?) and NOT (v IN (...)), so Redshift only checks equality
        Domain notEqual = Domain.create(ValueSet.of(CHAR_TYPE, utf8Slice("a")).complement(), false);
        Domain notIn = Domain.create(ValueSet.of(CHAR_TYPE, utf8Slice("a"), utf8Slice("b")).complement(), false);

        assertFullyPushedDown(controller.apply(SESSION, equality), equality);
        assertFullyPushedDown(controller.apply(SESSION, in), in);
        assertFullyPushedDown(controller.apply(SESSION, notEqual), notEqual);
        assertFullyPushedDown(controller.apply(SESSION, notIn), notIn);
        assertFullyPushedDown(controller.apply(SESSION, Domain.onlyNull(CHAR_TYPE)), Domain.onlyNull(CHAR_TYPE));
        assertNotPushedDown(controller.apply(SESSION, range), range);
        // Domain compaction turns the discrete set, and the ranges around it, into a range
        ConnectorSession compacting = session(Map.of(DOMAIN_COMPACTION_THRESHOLD, 1));
        assertNotPushedDown(controller.apply(compacting, in), in);
        assertNotPushedDown(controller.apply(compacting, notIn), notIn);
    }

    @Test
    public void testVarcharDomainPushdown()
    {
        PredicatePushdownController controller = CLIENT.toColumnMapping(SESSION, null, VARCHAR_COLUMN.getJdbcTypeHandle()).orElseThrow().getPredicatePushdownController();
        Domain in = Domain.multipleValues(VARCHAR_TYPE, List.of(utf8Slice("a"), utf8Slice("b")));
        Domain notEqual = Domain.create(ValueSet.of(VARCHAR_TYPE, utf8Slice("a")).complement(), false);
        Domain range = Domain.create(ValueSet.ofRanges(Range.lessThan(VARCHAR_TYPE, utf8Slice("a"))), false);

        // Redshift also returns values that differ in trailing spaces, so Trino filters the rows again
        DomainPushdownResult result = controller.apply(SESSION, in);
        assertThat(result.getPushedDown()).isEqualTo(in);
        assertThat(result.getRemainingFilter()).isEqualTo(in);
        assertNotPushedDown(controller.apply(SESSION, notEqual), notEqual);
        assertNotPushedDown(controller.apply(SESSION, range), range);
    }

    @Test
    public void testStringAggregation()
    {
        for (JdbcColumnHandle column : List.of(CHAR_COLUMN, VARCHAR_COLUMN)) {
            assertThat(implementAggregation("min", column, false)).isEmpty();
            assertThat(implementAggregation("max", column, false)).isEmpty();
            assertThat(implementAggregation("count", column, false)).isPresent();
        }
        // Grouping and DISTINCT only need equality, which matches Trino on CHAR
        assertThat(implementAggregation("count", CHAR_COLUMN, true)).isPresent();
        assertThat(implementAggregation("count", VARCHAR_COLUMN, true)).isEmpty();
        assertThat(supportsGroupBy(TIMESTAMP_TZ_COLUMN, CHAR_COLUMN)).isTrue();
        assertThat(supportsGroupBy(TIMESTAMP_TZ_COLUMN, VARCHAR_COLUMN)).isFalse();
        assertThat(implementAggregation("min", TIMESTAMP_TZ_COLUMN, false)).isPresent();
        assertThat(implementAggregation("count", TIMESTAMP_TZ_COLUMN, true)).isPresent();
        assertThat(supportsGroupBy(TIMESTAMP_TZ_COLUMN)).isTrue();
    }

    @Test
    public void testStringTopN()
    {
        assertThat(supportsTopN(TIMESTAMP_TZ_COLUMN, CHAR_COLUMN)).isTrue();
        assertThat(supportsTopN(TIMESTAMP_TZ_COLUMN, VARCHAR_COLUMN)).isFalse();
        assertThat(supportsTopN(TIMESTAMP_TZ_COLUMN)).isTrue();
    }

    @Test
    public void testDeleteWithConstraintExpression()
    {
        JdbcTableHandle table = new JdbcTableHandle(
                TABLE.getRelationHandle(),
                TupleDomain.all(),
                List.of(new ParameterizedExpression("\"a\" = \"b\"", List.of())),
                Optional.empty(),
                OptionalLong.empty(),
                Optional.empty(),
                Optional.of(Set.of()),
                0,
                Optional.empty(),
                List.of());
        // The connection fails with the statement it was asked to prepare
        RedshiftClient client = createClient(_ -> new StatementCapturingConnection());

        assertThatThrownBy(() -> client.delete(SESSION, table))
                .hasRootCauseMessage("DELETE FROM \"test_schema\".\"test_table\" WHERE (\"a\" = \"b\")");
    }

    private static RedshiftClient createClient(ConnectionFactory connectionFactory)
    {
        return new RedshiftClient(
                new BaseJdbcConfig(),
                new RedshiftConfig(),
                connectionFactory,
                new JdbcStatisticsConfig(),
                new DefaultQueryBuilder(RemoteQueryModifier.NONE),
                new DefaultIdentifierMapping(),
                RemoteQueryModifier.NONE);
    }

    private static Optional<JdbcExpression> implementAggregation(String function, JdbcColumnHandle column, boolean distinct)
    {
        Type outputType = function.equals("count") ? BIGINT : column.getColumnType();
        return CLIENT.implementAggregation(
                SESSION,
                new AggregateFunction(function, outputType, List.of(new Variable("v", column.getColumnType())), List.of(), distinct, Optional.empty()),
                Map.of("v", column));
    }

    private static boolean supportsGroupBy(JdbcColumnHandle... columns)
    {
        return CLIENT.supportsAggregationPushdown(SESSION, TABLE, List.of(), Map.of(), List.of(List.of(columns)));
    }

    private static boolean supportsTopN(JdbcColumnHandle... columns)
    {
        List<JdbcSortItem> sortOrder = Stream.of(columns)
                .map(column -> new JdbcSortItem(column, SortOrder.ASC_NULLS_LAST))
                .collect(toImmutableList());
        return CLIENT.supportsTopN(SESSION, TABLE, sortOrder);
    }

    private static Optional<ParameterizedExpression> convertComparison(FunctionName function, JdbcColumnHandle column)
    {
        return CLIENT.convertPredicate(
                SESSION,
                new Call(BOOLEAN, function, List.of(new Variable("left", column.getColumnType()), new Variable("right", column.getColumnType()))),
                Map.of("left", column, "right", column));
    }

    private static void assertFullyPushedDown(DomainPushdownResult result, Domain domain)
    {
        assertThat(result.getPushedDown()).isEqualTo(domain);
        assertThat(result.getRemainingFilter()).isEqualTo(Domain.all(domain.getType()));
    }

    private static void assertNotPushedDown(DomainPushdownResult result, Domain domain)
    {
        assertThat(result.getPushedDown()).isEqualTo(Domain.all(domain.getType()));
        assertThat(result.getRemainingFilter()).isEqualTo(domain);
    }

    private static JdbcColumnHandle column(String name, Type type, int jdbcType, String jdbcTypeName, int columnSize)
    {
        return JdbcColumnHandle.builder()
                .setColumnName(name)
                .setColumnType(type)
                .setJdbcTypeHandle(new JdbcTypeHandle(jdbcType, Optional.of(jdbcTypeName), Optional.of(columnSize), Optional.empty(), Optional.empty(), Optional.empty()))
                .build();
    }

    private static ConnectorSession session(Map<String, Object> properties)
    {
        return TestingConnectorSession.builder()
                .setPropertyMetadata(new JdbcMetadataSessionProperties(new JdbcMetadataConfig(), Optional.empty()).getSessionProperties())
                .setPropertyValues(properties)
                .build();
    }

    private static class StatementCapturingConnection
            extends ForwardingConnection
    {
        @Override
        protected Connection delegate()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean getAutoCommit()
        {
            return true;
        }

        @Override
        public void setAutoCommit(boolean autoCommit) {}

        @Override
        public PreparedStatement prepareStatement(String sql)
                throws SQLException
        {
            throw new SQLException(sql);
        }

        @Override
        public void close() {}
    }
}
