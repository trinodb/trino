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
package io.trino.plugin.cdata;

import com.google.common.collect.ImmutableSet;
import com.google.inject.Inject;
import io.trino.plugin.base.aggregation.AggregateFunctionRewriter;
import io.trino.plugin.base.mapping.IdentifierMapping;
import io.trino.plugin.jdbc.BaseJdbcClient;
import io.trino.plugin.jdbc.BaseJdbcConfig;
import io.trino.plugin.jdbc.ColumnMapping;
import io.trino.plugin.jdbc.ConnectionFactory;
import io.trino.plugin.jdbc.JdbcExpression;
import io.trino.plugin.jdbc.JdbcTableHandle;
import io.trino.plugin.jdbc.JdbcTypeHandle;
import io.trino.plugin.jdbc.LongReadFunction;
import io.trino.plugin.jdbc.QueryBuilder;
import io.trino.plugin.jdbc.StandardColumnMappings;
import io.trino.plugin.jdbc.WriteMapping;
import io.trino.plugin.jdbc.aggregation.ImplementCountAll;
import io.trino.plugin.jdbc.expression.JdbcConnectorExpressionRewriterBuilder;
import io.trino.plugin.jdbc.expression.ParameterizedExpression;
import io.trino.plugin.jdbc.logging.RemoteQueryModifier;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.AggregateFunction;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.type.Type;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Types;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.BiFunction;

import static io.trino.plugin.jdbc.PredicatePushdownController.DISABLE_PUSHDOWN;
import static io.trino.plugin.jdbc.StandardColumnMappings.bigintColumnMapping;
import static io.trino.plugin.jdbc.StandardColumnMappings.booleanColumnMapping;
import static io.trino.plugin.jdbc.StandardColumnMappings.dateWriteFunctionUsingLocalDate;
import static io.trino.plugin.jdbc.StandardColumnMappings.defaultCharColumnMapping;
import static io.trino.plugin.jdbc.StandardColumnMappings.doubleColumnMapping;
import static io.trino.plugin.jdbc.StandardColumnMappings.integerColumnMapping;
import static io.trino.plugin.jdbc.StandardColumnMappings.realColumnMapping;
import static io.trino.plugin.jdbc.StandardColumnMappings.smallintColumnMapping;
import static io.trino.plugin.jdbc.StandardColumnMappings.timestampWriteFunction;
import static io.trino.plugin.jdbc.StandardColumnMappings.tinyintColumnMapping;
import static io.trino.plugin.jdbc.StandardColumnMappings.toTrinoTimestamp;
import static io.trino.plugin.jdbc.StandardColumnMappings.varbinaryColumnMapping;
import static io.trino.plugin.jdbc.StandardColumnMappings.varcharColumnMapping;
import static io.trino.plugin.jdbc.TypeHandlingJdbcSessionProperties.getUnsupportedTypeHandling;
import static io.trino.plugin.jdbc.UnsupportedTypeHandling.CONVERT_TO_VARCHAR;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.Decimals.MAX_PRECISION;
import static io.trino.spi.type.TimestampType.TIMESTAMP_MILLIS;
import static io.trino.spi.type.VarcharType.MAX_LENGTH;
import static io.trino.spi.type.VarcharType.createUnboundedVarcharType;
import static java.lang.Math.toIntExact;
import static java.util.concurrent.TimeUnit.SECONDS;

/// Read-only client for CData JDBC drivers.
///
/// All CData drivers expose their source through the same SQL-92 dialect and report standard
/// JDBC types, so nothing here is specific to one source.
public class CDataClient
        extends BaseJdbcClient
{
    private final boolean predicatePushdownEnabled;
    private final boolean limitPushdownEnabled;
    private final Optional<Integer> fetchSize;
    private final Optional<Integer> queryTimeoutSeconds;
    private final AggregateFunctionRewriter<JdbcExpression, ParameterizedExpression> aggregateFunctionRewriter;

    @Inject
    public CDataClient(
            BaseJdbcConfig baseConfig,
            CDataConfig config,
            ConnectionFactory connectionFactory,
            QueryBuilder queryBuilder,
            IdentifierMapping identifierMapping,
            RemoteQueryModifier queryModifier)
    {
        super("\"", connectionFactory, queryBuilder, baseConfig.getJdbcTypesMappedToVarchar(), identifierMapping, queryModifier, false);
        this.predicatePushdownEnabled = config.isPredicatePushdownEnabled();
        this.limitPushdownEnabled = config.isLimitPushdownEnabled();
        this.fetchSize = config.getFetchSize();
        this.queryTimeoutSeconds = config.getQueryTimeout().map(timeout -> toIntExact(timeout.roundTo(SECONDS)));
        this.aggregateFunctionRewriter = new AggregateFunctionRewriter<>(
                JdbcConnectorExpressionRewriterBuilder.newBuilder().addStandardRules(this::quoted).build(),
                ImmutableSet.of(new ImplementCountAll(new JdbcTypeHandle(Types.BIGINT, Optional.of("bigint"), Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty()))));
    }

    /// CData documents square brackets as the identifier quote. There is no documented way to
    /// escape a closing bracket.
    @Override
    public String quoted(String name)
    {
        if (name.contains("]")) {
            throw new TrinoException(NOT_SUPPORTED, "Identifiers containing ']' are not supported: " + name);
        }
        return "[" + name + "]";
    }

    @Override
    public Optional<ColumnMapping> toColumnMapping(ConnectorSession session, Connection connection, JdbcTypeHandle typeHandle)
    {
        Optional<ColumnMapping> forcedMapping = getForcedMappingToVarchar(typeHandle);
        if (forcedMapping.isPresent()) {
            return forcedMapping;
        }

        Optional<ColumnMapping> mapping = switch (typeHandle.jdbcType()) {
            case Types.BIT, Types.BOOLEAN -> Optional.of(exactPushdown(booleanColumnMapping()));
            case Types.TINYINT -> Optional.of(exactPushdown(tinyintColumnMapping()));
            case Types.SMALLINT -> Optional.of(exactPushdown(smallintColumnMapping()));
            case Types.INTEGER -> Optional.of(exactPushdown(integerColumnMapping()));
            case Types.BIGINT -> Optional.of(exactPushdown(bigintColumnMapping()));
            // Floating point predicates are not pushed down, NaN and infinity handling of the driver's SQL engine is not documented
            case Types.REAL -> Optional.of(realColumnMapping(DISABLE_PUSHDOWN));
            case Types.FLOAT, Types.DOUBLE -> Optional.of(doubleColumnMapping(DISABLE_PUSHDOWN));
            case Types.NUMERIC, Types.DECIMAL -> decimalColumnMapping(typeHandle);
            // String comparison in the driver's SQL engine is not documented to be case-sensitive, so only
            // equality is pushed down, and Trino applies the predicate again
            case Types.CHAR, Types.NCHAR -> Optional.of(exactPushdown(defaultCharColumnMapping(typeHandle.columnSize().orElse(MAX_LENGTH), false)));
            // The length a CData driver reports is nominal, the API behind it does not enforce it (a Zendesk ticket
            // description declared as VARCHAR(2000) can be longer), so a bounded type would fail the read
            case Types.VARCHAR, Types.NVARCHAR, Types.LONGVARCHAR, Types.LONGNVARCHAR, Types.CLOB, Types.NCLOB -> Optional.of(exactPushdown(varcharColumnMapping(createUnboundedVarcharType(), false)));
            case Types.BINARY, Types.VARBINARY, Types.LONGVARBINARY, Types.BLOB -> Optional.of(varbinaryColumnMapping());
            // Temporal predicates are not pushed down, the driver renders date-time values in the time zone of the machine
            case Types.DATE -> Optional.of(ColumnMapping.longMapping(DATE, dateReadFunction(), dateWriteFunctionUsingLocalDate(), DISABLE_PUSHDOWN));
            case Types.TIMESTAMP -> Optional.of(ColumnMapping.longMapping(TIMESTAMP_MILLIS, timestampReadFunction(), timestampWriteFunction(TIMESTAMP_MILLIS), DISABLE_PUSHDOWN));
            default -> Optional.empty();
        };
        if (mapping.isPresent()) {
            return mapping;
        }

        if (getUnsupportedTypeHandling(session) == CONVERT_TO_VARCHAR) {
            return mapToUnboundedVarchar(typeHandle);
        }
        return Optional.empty();
    }

    private Optional<ColumnMapping> decimalColumnMapping(JdbcTypeHandle typeHandle)
    {
        int precision = typeHandle.columnSize().orElse(0);
        int scale = typeHandle.decimalDigits().orElse(0);
        if (precision <= 0 || precision > MAX_PRECISION || scale < 0 || scale > precision) {
            return Optional.empty();
        }
        return Optional.of(exactPushdown(StandardColumnMappings.decimalColumnMapping(createDecimalType(precision, scale))));
    }

    private ColumnMapping exactPushdown(ColumnMapping mapping)
    {
        if (predicatePushdownEnabled) {
            return mapping;
        }
        return ColumnMapping.mapping(mapping.getType(), mapping.getReadFunction(), mapping.getWriteFunction(), DISABLE_PUSHDOWN);
    }

    // java.sql.Date and java.sql.Timestamp getters are used, since they are implemented by every JDBC driver.
    // The values are read as the wall-clock date and time the driver presents.
    private static LongReadFunction dateReadFunction()
    {
        return (resultSet, columnIndex) -> resultSet.getDate(columnIndex).toLocalDate().toEpochDay();
    }

    private static LongReadFunction timestampReadFunction()
    {
        return (resultSet, columnIndex) -> toTrinoTimestamp(TIMESTAMP_MILLIS, resultSet.getTimestamp(columnIndex).toLocalDateTime());
    }

    @Override
    public WriteMapping toWriteMapping(ConnectorSession session, Type type)
    {
        throw new TrinoException(NOT_SUPPORTED, "This connector does not support writes");
    }

    @Override
    public void execute(ConnectorSession session, String query)
    {
        throw new TrinoException(NOT_SUPPORTED, "This connector does not support executing statements");
    }

    @Override
    protected Optional<BiFunction<String, Long, String>> limitFunction()
    {
        if (!limitPushdownEnabled) {
            return Optional.empty();
        }
        return Optional.of((sql, limit) -> sql + " LIMIT " + limit);
    }

    /// Only `count(*)` is pushed down. A driver can answer it from the API of the source without
    /// reading the rows (Zendesk tickets: one request instead of one per page). Other aggregate
    /// functions are computed by the driver from all rows, which is not faster than in Trino.
    @Override
    public Optional<JdbcExpression> implementAggregation(ConnectorSession session, AggregateFunction aggregate, Map<String, ColumnHandle> assignments)
    {
        return aggregateFunctionRewriter.rewrite(session, aggregate, assignments);
    }

    @Override
    public boolean supportsAggregationPushdown(ConnectorSession session, JdbcTableHandle table, List<AggregateFunction> aggregates, Map<String, ColumnHandle> assignments, List<List<ColumnHandle>> groupingSets)
    {
        // Grouping is left to Trino: the driver groups on its side, and whether it compares strings like Trino is not documented
        return groupingSets.stream().allMatch(List::isEmpty);
    }

    @Override
    public boolean isLimitGuaranteed(ConnectorSession session)
    {
        // Trino keeps its own LIMIT, the pushed down one only bounds the number of rows fetched from the source
        return false;
    }

    @Override
    public PreparedStatement getPreparedStatement(Connection connection, String sql, Optional<Integer> columnCount)
            throws SQLException
    {
        PreparedStatement statement = connection.prepareStatement(sql);
        try {
            if (fetchSize.isPresent()) {
                statement.setFetchSize(fetchSize.get());
            }
            if (queryTimeoutSeconds.isPresent()) {
                statement.setQueryTimeout(queryTimeoutSeconds.get());
            }
        }
        catch (SQLException e) {
            statement.close();
            throw e;
        }
        return statement;
    }
}
