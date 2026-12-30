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
import io.trino.plugin.jdbc.DefaultQueryBuilder;
import io.trino.plugin.jdbc.JdbcColumnHandle;
import io.trino.plugin.jdbc.JdbcExpression;
import io.trino.plugin.jdbc.JdbcJoinCondition;
import io.trino.plugin.jdbc.JdbcMetadataConfig;
import io.trino.plugin.jdbc.JdbcMetadataSessionProperties;
import io.trino.plugin.jdbc.JdbcStatisticsConfig;
import io.trino.plugin.jdbc.JdbcTypeHandle;
import io.trino.plugin.jdbc.PredicatePushdownController;
import io.trino.plugin.jdbc.PredicatePushdownController.DomainPushdownResult;
import io.trino.plugin.jdbc.expression.ParameterizedExpression;
import io.trino.plugin.jdbc.logging.RemoteQueryModifier;
import io.trino.spi.connector.AggregateFunction;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.JoinCondition;
import io.trino.spi.expression.Call;
import io.trino.spi.expression.FunctionName;
import io.trino.spi.expression.Variable;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.type.CharType;
import io.trino.spi.type.Type;
import io.trino.testing.TestingConnectorSession;
import org.junit.jupiter.api.Test;

import java.sql.Types;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.plugin.jdbc.JdbcMetadataSessionProperties.DOMAIN_COMPACTION_THRESHOLD;
import static io.trino.plugin.redshift.RedshiftClient.DATE_FORMATTER;
import static io.trino.plugin.redshift.RedshiftClient.DATE_TIME_FORMATTER;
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
import static java.util.Locale.ENGLISH;
import static org.assertj.core.api.Assertions.assertThat;

public class TestRedshiftClient
{
    private static final CharType CHAR_TYPE = createCharType(3);

    private static final JdbcColumnHandle CHAR_COLUMN = column("c_char", CHAR_TYPE, Types.CHAR, "bpchar", 3);
    private static final JdbcColumnHandle VARCHAR_COLUMN = column("c_varchar", createVarcharType(3), Types.VARCHAR, "varchar", 3);
    private static final JdbcColumnHandle TIMESTAMP_TZ_COLUMN = column("c_timestamptz", TIMESTAMP_TZ_MICROS, Types.TIMESTAMP_WITH_TIMEZONE, "timestamptz", 35);

    private static final RedshiftClient CLIENT = new RedshiftClient(
            new BaseJdbcConfig(),
            new RedshiftConfig(),
            _ -> { throw new UnsupportedOperationException(); },
            new JdbcStatisticsConfig(),
            new DefaultQueryBuilder(RemoteQueryModifier.NONE),
            new DefaultIdentifierMapping(),
            RemoteQueryModifier.NONE);

    private static final ConnectorSession SESSION = session(Map.of());

    @Test
    public void testConvertCharOrdering()
    {
        // Redshift compares CHAR values without padding, so only equality on CHAR matches Trino
        for (FunctionName ordering : List.of(LESS_THAN_OPERATOR_FUNCTION_NAME, LESS_THAN_OR_EQUAL_OPERATOR_FUNCTION_NAME, GREATER_THAN_OPERATOR_FUNCTION_NAME, GREATER_THAN_OR_EQUAL_OPERATOR_FUNCTION_NAME)) {
            assertThat(convertComparison(ordering, CHAR_COLUMN)).isEmpty();
            assertThat(convertComparison(ordering, VARCHAR_COLUMN)).isPresent();
            assertThat(convertComparison(ordering, TIMESTAMP_TZ_COLUMN)).isPresent();
        }
        assertThat(convertComparison(EQUAL_OPERATOR_FUNCTION_NAME, CHAR_COLUMN)).isPresent();
        assertThat(convertComparison(NOT_EQUAL_OPERATOR_FUNCTION_NAME, CHAR_COLUMN)).isPresent();
    }

    @Test
    public void testCharJoinCondition()
    {
        for (JoinCondition.Operator operator : JoinCondition.Operator.values()) {
            boolean equality = operator == JoinCondition.Operator.EQUAL || operator == JoinCondition.Operator.NOT_EQUAL;
            assertThat(CLIENT.isSupportedJoinCondition(SESSION, new JdbcJoinCondition(CHAR_COLUMN, operator, CHAR_COLUMN)))
                    .as("char %s", operator)
                    .isEqualTo(equality);
            assertThat(CLIENT.isSupportedJoinCondition(SESSION, new JdbcJoinCondition(VARCHAR_COLUMN, operator, VARCHAR_COLUMN)))
                    .as("varchar %s", operator)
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
    public void testCharMinMax()
    {
        // Redshift compares CHAR values without padding, so CHAR min and max differ from Trino
        for (String function : List.of("min", "max")) {
            assertThat(implementAggregation(function, CHAR_COLUMN)).isEmpty();
            assertThat(implementAggregation(function, VARCHAR_COLUMN)).isPresent();
        }
        assertThat(implementAggregation("count", CHAR_COLUMN)).isPresent();
    }

    private static Optional<JdbcExpression> implementAggregation(String function, JdbcColumnHandle column)
    {
        Type outputType = function.equals("count") ? BIGINT : column.getColumnType();
        return CLIENT.implementAggregation(
                SESSION,
                new AggregateFunction(function, outputType, List.of(new Variable("v", column.getColumnType())), List.of(), false, Optional.empty()),
                Map.of("v", column));
    }

    @Test
    public void testDateTimeFormattersDoNotDependOnDefaultLocale()
    {
        // The era is written as text, and Redshift only understands the English one
        assertThat(DATE_FORMATTER.format(LocalDate.of(2023, 10, 5))).isEqualTo("2023-10-05 AD");
        assertThat(DATE_FORMATTER.format(LocalDate.of(-1, 1, 1))).isEqualTo("002-01-01 BC");
        assertThat(DATE_FORMATTER.getLocale()).isEqualTo(ENGLISH);

        assertThat(DATE_TIME_FORMATTER.format(LocalDateTime.of(2023, 10, 5, 13, 44, 38, 494_000_000))).isEqualTo("2023-10-05 13:44:38.494 AD");
        assertThat(DATE_TIME_FORMATTER.format(LocalDateTime.of(-1, 1, 1, 0, 0))).isEqualTo("002-01-01 00:00:00 BC");
        assertThat(DATE_TIME_FORMATTER.getLocale()).isEqualTo(ENGLISH);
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
}
