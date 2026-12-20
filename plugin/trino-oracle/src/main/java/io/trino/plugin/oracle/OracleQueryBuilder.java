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
package io.trino.plugin.oracle;

import com.google.inject.Inject;
import io.trino.plugin.jdbc.DefaultQueryBuilder;
import io.trino.plugin.jdbc.ForwardingJdbcClient;
import io.trino.plugin.jdbc.JdbcClient;
import io.trino.plugin.jdbc.JdbcColumnHandle;
import io.trino.plugin.jdbc.JdbcJoinCondition;
import io.trino.plugin.jdbc.QueryParameter;
import io.trino.plugin.jdbc.logging.RemoteQueryModifier;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.predicate.FloatingPointValueSet;
import io.trino.spi.predicate.ValueSet;
import oracle.jdbc.OracleTypes;

import java.sql.Connection;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.function.Consumer;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableSet.toImmutableSet;

public class OracleQueryBuilder
        extends DefaultQueryBuilder
{
    @Inject
    public OracleQueryBuilder(RemoteQueryModifier queryModifier)
    {
        super(queryModifier);
    }

    @Override
    protected String formatJoinCondition(JdbcClient client, String leftRelationAlias, String rightRelationAlias, JdbcJoinCondition condition)
    {
        JdbcColumnHandle left = condition.getLeftColumn();
        JdbcColumnHandle right = condition.getRightColumn();
        return formatComparison(
                left,
                leftRelationAlias + "." + buildJoinColumn(client, left),
                condition.getOperator().getValue(),
                right,
                rightRelationAlias + "." + buildJoinColumn(client, right));
    }

    static String formatComparison(JdbcColumnHandle left, String leftExpression, String operator, JdbcColumnHandle right, String rightExpression)
    {
        boolean leftCharacter = isCharacterType(left);
        boolean rightCharacter = isCharacterType(right);
        String comparison = "%s %s %s".formatted(
                leftCharacter ? leftExpression + " COLLATE BINARY" : leftExpression,
                operator,
                rightCharacter ? rightExpression + " COLLATE BINARY" : rightExpression);
        if (operator.equals("=") && leftCharacter && rightCharacter) {
            // Keep the plain equality so Oracle can use an index on either column.
            return "(%s = %s AND %s)".formatted(leftExpression, rightExpression, comparison);
        }
        return comparison;
    }

    static boolean isCharacterType(JdbcColumnHandle column)
    {
        return switch (column.getJdbcTypeHandle().jdbcType()) {
            case OracleTypes.CHAR, OracleTypes.NCHAR, OracleTypes.VARCHAR, OracleTypes.NVARCHAR -> true;
            default -> false;
        };
    }

    @Override
    protected String getGroupBy(JdbcClient client, Optional<List<List<JdbcColumnHandle>>> groupingSets)
    {
        Set<String> characterColumns = groupingSets.stream()
                .flatMap(List::stream)
                .flatMap(List::stream)
                .filter(OracleQueryBuilder::isCharacterType)
                .map(JdbcColumnHandle::getColumnName)
                .collect(toImmutableSet());
        if (characterColumns.isEmpty()) {
            return super.getGroupBy(client, groupingSets);
        }
        // Keep the projected column as a grouping key and split any case-insensitive groups.
        return super.getGroupBy(withColumnExpressions(client, (name, quoted) ->
                characterColumns.contains(name) ? quoted + ", " + quoted + " COLLATE BINARY" : quoted), groupingSets);
    }

    @Override
    protected String toPredicate(JdbcClient client, ConnectorSession session, Connection connection, JdbcColumnHandle column, ValueSet valueSet, Consumer<QueryParameter> accumulator)
    {
        if (isCharacterType(column)) {
            // The base builder renders NOT IN by calling this method with the excluded values.
            if (!valueSet.isDiscreteSet() && valueSet.complement().isDiscreteSet()) {
                return super.toPredicate(client, session, connection, column, valueSet, accumulator);
            }
            JdbcClient binary = withColumnExpressions(client, (_, quoted) -> quoted + " COLLATE BINARY");
            if (valueSet.isDiscreteSet()) {
                // Preserve index access for equality and IN.
                String plain = super.toPredicate(client, session, connection, column, valueSet, accumulator);
                return "(" + plain + " AND " + super.toPredicate(binary, session, connection, column, valueSet, accumulator) + ")";
            }
            return super.toPredicate(binary, session, connection, column, valueSet, accumulator);
        }

        // Oracle FLOAT uses decimal storage. Only BINARY_FLOAT and BINARY_DOUBLE can bind infinities.
        int jdbcType = column.getJdbcTypeHandle().jdbcType();
        if ((jdbcType == OracleTypes.BINARY_FLOAT || jdbcType == OracleTypes.BINARY_DOUBLE) && valueSet instanceof FloatingPointValueSet floatingPoint) {
            checkArgument(!floatingPoint.isNaNAllowed(), "NaN domain must be handled before rendering");
            valueSet = floatingPoint.getOrderedValues();
        }
        return super.toPredicate(client, session, connection, column, valueSet, accumulator);
    }

    private static JdbcClient withColumnExpressions(JdbcClient client, BiFunction<String, String, String> expression)
    {
        return new ForwardingJdbcClient()
        {
            @Override
            protected JdbcClient delegate()
            {
                return client;
            }

            @Override
            public String quoted(String name)
            {
                return expression.apply(name, client.quoted(name));
            }
        };
    }
}
