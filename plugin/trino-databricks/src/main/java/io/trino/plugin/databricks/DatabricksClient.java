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
package io.trino.plugin.databricks;

import com.google.common.collect.ImmutableSet;
import com.google.inject.Inject;
import io.airlift.log.Logger;
import io.trino.plugin.base.aggregation.AggregateFunctionRewriter;
import io.trino.plugin.base.aggregation.AggregateFunctionRule;
import io.trino.plugin.base.expression.ConnectorExpressionRewriter;
import io.trino.plugin.base.mapping.IdentifierMapping;
import io.trino.plugin.jdbc.BaseJdbcClient;
import io.trino.plugin.jdbc.BaseJdbcConfig;
import io.trino.plugin.jdbc.ColumnMapping;
import io.trino.plugin.jdbc.ConnectionFactory;
import io.trino.plugin.jdbc.JdbcColumnHandle;
import io.trino.plugin.jdbc.JdbcExpression;
import io.trino.plugin.jdbc.JdbcJoinCondition;
import io.trino.plugin.jdbc.JdbcSortItem;
import io.trino.plugin.jdbc.JdbcStatisticsConfig;
import io.trino.plugin.jdbc.JdbcTableHandle;
import io.trino.plugin.jdbc.JdbcTypeHandle;
import io.trino.plugin.jdbc.LongWriteFunction;
import io.trino.plugin.jdbc.ObjectReadFunction;
import io.trino.plugin.jdbc.ObjectWriteFunction;
import io.trino.plugin.jdbc.QueryBuilder;
import io.trino.plugin.jdbc.WriteMapping;
import io.trino.plugin.jdbc.aggregation.BaseImplementAvgBigint;
import io.trino.plugin.jdbc.aggregation.ImplementAvgDecimal;
import io.trino.plugin.jdbc.aggregation.ImplementAvgFloatingPoint;
import io.trino.plugin.jdbc.aggregation.ImplementCorr;
import io.trino.plugin.jdbc.aggregation.ImplementCount;
import io.trino.plugin.jdbc.aggregation.ImplementCountAll;
import io.trino.plugin.jdbc.aggregation.ImplementCountDistinct;
import io.trino.plugin.jdbc.aggregation.ImplementCovariancePop;
import io.trino.plugin.jdbc.aggregation.ImplementCovarianceSamp;
import io.trino.plugin.jdbc.aggregation.ImplementMinMax;
import io.trino.plugin.jdbc.aggregation.ImplementStddevPop;
import io.trino.plugin.jdbc.aggregation.ImplementStddevSamp;
import io.trino.plugin.jdbc.aggregation.ImplementSum;
import io.trino.plugin.jdbc.aggregation.ImplementVariancePop;
import io.trino.plugin.jdbc.aggregation.ImplementVarianceSamp;
import io.trino.plugin.jdbc.expression.JdbcConnectorExpressionRewriterBuilder;
import io.trino.plugin.jdbc.expression.ParameterizedExpression;
import io.trino.plugin.jdbc.expression.RewriteIn;
import io.trino.plugin.jdbc.logging.RemoteQueryModifier;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.AggregateFunction;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.expression.ConnectorExpression;
import io.trino.spi.expression.Variable;
import io.trino.spi.statistics.Estimate;
import io.trino.spi.statistics.TableStatistics;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.LongTimestampWithTimeZone;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarcharType;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.time.Instant;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.function.LongFunction;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static com.google.common.base.Strings.nullToEmpty;
import static io.trino.plugin.jdbc.StandardColumnMappings.bigintColumnMapping;
import static io.trino.plugin.jdbc.StandardColumnMappings.bigintWriteFunction;
import static io.trino.plugin.jdbc.StandardColumnMappings.booleanColumnMapping;
import static io.trino.plugin.jdbc.StandardColumnMappings.booleanWriteFunction;
import static io.trino.plugin.jdbc.StandardColumnMappings.dateReadFunctionUsingLocalDate;
import static io.trino.plugin.jdbc.StandardColumnMappings.decimalColumnMapping;
import static io.trino.plugin.jdbc.StandardColumnMappings.doubleColumnMapping;
import static io.trino.plugin.jdbc.StandardColumnMappings.doubleWriteFunction;
import static io.trino.plugin.jdbc.StandardColumnMappings.fromTrinoTimestamp;
import static io.trino.plugin.jdbc.StandardColumnMappings.integerColumnMapping;
import static io.trino.plugin.jdbc.StandardColumnMappings.integerWriteFunction;
import static io.trino.plugin.jdbc.StandardColumnMappings.longDecimalWriteFunction;
import static io.trino.plugin.jdbc.StandardColumnMappings.realColumnMapping;
import static io.trino.plugin.jdbc.StandardColumnMappings.realWriteFunction;
import static io.trino.plugin.jdbc.StandardColumnMappings.shortDecimalWriteFunction;
import static io.trino.plugin.jdbc.StandardColumnMappings.smallintColumnMapping;
import static io.trino.plugin.jdbc.StandardColumnMappings.smallintWriteFunction;
import static io.trino.plugin.jdbc.StandardColumnMappings.timestampReadFunction;
import static io.trino.plugin.jdbc.StandardColumnMappings.tinyintColumnMapping;
import static io.trino.plugin.jdbc.StandardColumnMappings.tinyintWriteFunction;
import static io.trino.plugin.jdbc.StandardColumnMappings.varbinaryColumnMapping;
import static io.trino.plugin.jdbc.StandardColumnMappings.varcharColumnMapping;
import static io.trino.plugin.jdbc.StandardColumnMappings.varcharWriteFunction;
import static io.trino.plugin.jdbc.TypeHandlingJdbcSessionProperties.getUnsupportedTypeHandling;
import static io.trino.plugin.jdbc.UnsupportedTypeHandling.CONVERT_TO_VARCHAR;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TimeZoneKey.UTC_KEY;
import static io.trino.spi.type.TimestampType.TIMESTAMP_MICROS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MICROS;
import static io.trino.spi.type.Timestamps.MILLISECONDS_PER_SECOND;
import static io.trino.spi.type.Timestamps.NANOSECONDS_PER_MILLISECOND;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_NANOSECOND;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.lang.Long.parseLong;
import static java.lang.Math.floorDiv;
import static java.lang.Math.floorMod;
import static java.util.Locale.ENGLISH;
import static java.util.stream.Collectors.joining;

public class DatabricksClient
        extends BaseJdbcClient
{
    private static final Logger log = Logger.get(DatabricksClient.class);

    // The driver reports these types as VARCHAR, although they are not strings
    private static final Set<String> NON_STRING_VARCHAR_TYPES = ImmutableSet.of("map", "interval", "void", "null");
    // Types without a Trino counterpart in this connector, which the SQL warehouse returns as text
    private static final Set<Integer> JDBC_TYPES_READ_AS_TEXT = ImmutableSet.of(Types.ARRAY, Types.STRUCT, Types.CHAR);
    private static final Set<String> TYPES_READ_AS_TEXT = ImmutableSet.of("array", "map", "struct", "variant", "interval", "char");
    private static final DateTimeFormatter TIMESTAMP_FORMATTER = DateTimeFormatter.ofPattern("uuuu-MM-dd HH:mm:ss.SSSSSS");
    private static final DateTimeFormatter TIMESTAMP_WITH_OFFSET_FORMATTER = DateTimeFormatter.ofPattern("uuuu-MM-dd HH:mm:ss.SSSSSSxxx");
    // Value of the Statistics row of DESCRIBE TABLE EXTENDED, for example "1109 bytes, 3 rows"
    private static final Pattern ROW_COUNT = Pattern.compile("(\\d+) rows");
    // The parameters of a type name, for example (10,2) of DECIMAL(10,2) or <INT> of ARRAY<INT>
    private static final Pattern TYPE_PARAMETERS = Pattern.compile("[(<].*");

    private final boolean statisticsEnabled;
    private final ConnectorExpressionRewriter<ParameterizedExpression> connectorExpressionRewriter;
    private final AggregateFunctionRewriter<JdbcExpression, ?> aggregateFunctionRewriter;

    @Inject
    public DatabricksClient(
            BaseJdbcConfig config,
            JdbcStatisticsConfig statisticsConfig,
            ConnectionFactory connectionFactory,
            QueryBuilder queryBuilder,
            IdentifierMapping identifierMapping,
            RemoteQueryModifier remoteQueryModifier)
    {
        super("`", connectionFactory, queryBuilder, config.getJdbcTypesMappedToVarchar(), identifierMapping, remoteQueryModifier, false);
        this.statisticsEnabled = statisticsConfig.isEnabled();

        // Comparisons of strings are pushed down, because the default collation of Databricks (UTF8_BINARY)
        // orders and compares strings like Trino does
        this.connectorExpressionRewriter = JdbcConnectorExpressionRewriterBuilder.newBuilder()
                .addStandardRules(this::quoted)
                .add(new RewriteIn())
                .withTypeClass("orderable_type", ImmutableSet.of("tinyint", "smallint", "integer", "bigint", "decimal", "real", "double", "varchar"))
                .map("$equal(left, right)").to("left = right")
                .map("$not_equal(left, right)").to("left <> right")
                .map("$identical(left, right)").to("left IS NOT DISTINCT FROM right")
                .map("$less_than(left: orderable_type, right: orderable_type)").to("left < right")
                .map("$less_than_or_equal(left: orderable_type, right: orderable_type)").to("left <= right")
                .map("$greater_than(left: orderable_type, right: orderable_type)").to("left > right")
                .map("$greater_than_or_equal(left: orderable_type, right: orderable_type)").to("left >= right")
                .map("$not($is_null(value))").to("value IS NOT NULL")
                .map("$not(value: boolean)").to("NOT value")
                .map("$is_null(value)").to("value IS NULL")
                .map("$nullif(first, second)").to("NULLIF(first, second)")
                .build();

        JdbcTypeHandle bigintTypeHandle = new JdbcTypeHandle(Types.BIGINT, Optional.of("bigint"), Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty());
        this.aggregateFunctionRewriter = new AggregateFunctionRewriter<>(
                connectorExpressionRewriter,
                ImmutableSet.<AggregateFunctionRule<JdbcExpression, ParameterizedExpression>>builder()
                        .add(new ImplementCountAll(bigintTypeHandle))
                        .add(new ImplementCount(bigintTypeHandle))
                        .add(new ImplementCountDistinct(bigintTypeHandle, false))
                        .add(new ImplementMinMax(false))
                        .add(new ImplementSum(DatabricksClient::decimalTypeHandle))
                        .add(new ImplementAvgFloatingPoint())
                        .add(new ImplementAvgDecimal())
                        .add(new BaseImplementAvgBigint()
                        {
                            @Override
                            protected String getRewriteFormatExpression()
                            {
                                return "avg(CAST(%s AS double))";
                            }
                        })
                        .add(new ImplementStddevSamp())
                        .add(new ImplementStddevPop())
                        .add(new ImplementVarianceSamp())
                        .add(new ImplementVariancePop())
                        .add(new ImplementCovarianceSamp())
                        .add(new ImplementCovariancePop())
                        .add(new ImplementCorr())
                        .build());
    }

    @Override
    protected Optional<List<String>> getTableTypes()
    {
        // all table types, so that materialized views, streaming tables and foreign tables are listed
        return Optional.empty();
    }

    @Override
    public Optional<ColumnMapping> toColumnMapping(ConnectorSession session, Connection connection, JdbcTypeHandle typeHandle)
    {
        Optional<ColumnMapping> mapping = getForcedMappingToVarchar(typeHandle);
        if (mapping.isPresent()) {
            return mapping;
        }
        mapping = nativeColumnMapping(typeHandle);
        if (mapping.isPresent()) {
            return mapping;
        }
        if (JDBC_TYPES_READ_AS_TEXT.contains(typeHandle.jdbcType()) || TYPES_READ_AS_TEXT.contains(baseTypeName(typeHandle)) || getUnsupportedTypeHandling(session) == CONVERT_TO_VARCHAR) {
            // read-only unbounded varchar, without predicate pushdown
            return mapToUnboundedVarchar(typeHandle);
        }
        return Optional.empty();
    }

    private static Optional<ColumnMapping> nativeColumnMapping(JdbcTypeHandle typeHandle)
    {
        String typeName = baseTypeName(typeHandle);
        return switch (typeHandle.jdbcType()) {
            case Types.BOOLEAN -> Optional.of(booleanColumnMapping());
            case Types.TINYINT -> Optional.of(tinyintColumnMapping());
            case Types.SMALLINT -> Optional.of(smallintColumnMapping());
            case Types.INTEGER -> Optional.of(integerColumnMapping());
            case Types.BIGINT -> Optional.of(bigintColumnMapping());
            // The driver reports the 4 byte FLOAT type of Databricks as Types.FLOAT
            case Types.FLOAT, Types.REAL -> Optional.of(realColumnMapping());
            case Types.DOUBLE -> Optional.of(doubleColumnMapping());
            case Types.DECIMAL, Types.NUMERIC -> Optional.of(decimalColumnMapping(createDecimalType(typeHandle.requiredColumnSize(), typeHandle.requiredDecimalDigits())));
            // STRING has no length, and the column size the driver reports for it is not a limit
            case Types.VARCHAR -> NON_STRING_VARCHAR_TYPES.contains(typeName) ? Optional.empty() : Optional.of(varcharColumnMapping(VARCHAR, true));
            case Types.BINARY, Types.VARBINARY -> Optional.of(varbinaryColumnMapping());
            case Types.DATE -> Optional.of(ColumnMapping.longMapping(
                    DATE,
                    dateReadFunctionUsingLocalDate(),
                    castingWriteFunction("DATE", epochDay -> LocalDate.ofEpochDay(epochDay).toString())));
            case Types.TIMESTAMP -> typeName.equals("timestamp_ntz")
                    ? Optional.of(ColumnMapping.longMapping(
                    TIMESTAMP_MICROS,
                    timestampReadFunction(TIMESTAMP_MICROS),
                    castingWriteFunction("TIMESTAMP_NTZ", epochMicros -> TIMESTAMP_FORMATTER.format(fromTrinoTimestamp(epochMicros)))))
                    // TIMESTAMP of Databricks is a point in time with microsecond precision
                    : Optional.of(ColumnMapping.objectMapping(TIMESTAMP_TZ_MICROS, timestampWithTimeZoneReadFunction(), timestampWithTimeZoneWriteFunction()));
            default -> Optional.empty();
        };
    }

    private static String baseTypeName(JdbcTypeHandle typeHandle)
    {
        // Called for every column of every pushdown decision, so the pattern is compiled once
        return TYPE_PARAMETERS.matcher(typeHandle.jdbcTypeName().orElse("").toLowerCase(ENGLISH)).replaceAll("").trim();
    }

    // The driver has no setters for java.time values, and renders java.sql values in the time zone of the JVM.
    // Text with an explicit cast does not depend on the time zone of the JVM or of the session.
    private static LongWriteFunction castingWriteFunction(String databricksType, LongFunction<String> toText)
    {
        return new LongWriteFunction()
        {
            @Override
            public String getBindExpression()
            {
                return "CAST(? AS " + databricksType + ")";
            }

            @Override
            public void set(PreparedStatement statement, int index, long value)
                    throws SQLException
            {
                statement.setString(index, toText.apply(value));
            }
        };
    }

    private static ObjectReadFunction timestampWithTimeZoneReadFunction()
    {
        return ObjectReadFunction.of(
                LongTimestampWithTimeZone.class,
                (resultSet, columnIndex) -> {
                    OffsetDateTime offsetDateTime = resultSet.getObject(columnIndex, OffsetDateTime.class);
                    return LongTimestampWithTimeZone.fromEpochSecondsAndFraction(
                            offsetDateTime.toEpochSecond(),
                            (long) offsetDateTime.getNano() * PICOSECONDS_PER_NANOSECOND,
                            UTC_KEY);
                });
    }

    private static ObjectWriteFunction timestampWithTimeZoneWriteFunction()
    {
        return new ObjectWriteFunction()
        {
            @Override
            public Class<?> getJavaType()
            {
                return LongTimestampWithTimeZone.class;
            }

            @Override
            public String getBindExpression()
            {
                return "CAST(? AS TIMESTAMP)";
            }

            @Override
            public void set(PreparedStatement statement, int index, Object value)
                    throws SQLException
            {
                LongTimestampWithTimeZone timestamp = (LongTimestampWithTimeZone) value;
                long epochSeconds = floorDiv(timestamp.getEpochMillis(), MILLISECONDS_PER_SECOND);
                long nanosOfSecond = (long) floorMod(timestamp.getEpochMillis(), MILLISECONDS_PER_SECOND) * NANOSECONDS_PER_MILLISECOND + timestamp.getPicosOfMilli() / PICOSECONDS_PER_NANOSECOND;
                statement.setString(index, TIMESTAMP_WITH_OFFSET_FORMATTER.format(Instant.ofEpochSecond(epochSeconds, nanosOfSecond).atOffset(ZoneOffset.UTC)));
            }
        };
    }

    @Override
    public WriteMapping toWriteMapping(ConnectorSession session, Type type)
    {
        // Writes are denied by the access control of the connector. This is how constants of pushed down expressions are bound.
        if (type == BOOLEAN) {
            return WriteMapping.booleanMapping("boolean", booleanWriteFunction());
        }
        if (type == TINYINT) {
            return WriteMapping.longMapping("tinyint", tinyintWriteFunction());
        }
        if (type == SMALLINT) {
            return WriteMapping.longMapping("smallint", smallintWriteFunction());
        }
        if (type == INTEGER) {
            return WriteMapping.longMapping("int", integerWriteFunction());
        }
        if (type == BIGINT) {
            return WriteMapping.longMapping("bigint", bigintWriteFunction());
        }
        if (type == REAL) {
            return WriteMapping.longMapping("float", realWriteFunction());
        }
        if (type == DOUBLE) {
            return WriteMapping.doubleMapping("double", doubleWriteFunction());
        }
        if (type instanceof DecimalType decimalType) {
            String dataType = "decimal(%s, %s)".formatted(decimalType.getPrecision(), decimalType.getScale());
            if (decimalType.isShort()) {
                return WriteMapping.longMapping(dataType, shortDecimalWriteFunction(decimalType));
            }
            return WriteMapping.objectMapping(dataType, longDecimalWriteFunction(decimalType));
        }
        if (type instanceof VarcharType) {
            return WriteMapping.sliceMapping("string", varcharWriteFunction());
        }
        throw new TrinoException(NOT_SUPPORTED, "Unsupported column type: " + type.getDisplayName());
    }

    @Override
    public Optional<ParameterizedExpression> convertPredicate(ConnectorSession session, ConnectorExpression expression, Map<String, ColumnHandle> assignments)
    {
        if (referencesColumnReadAsText(expression, assignments)) {
            return Optional.empty();
        }
        return connectorExpressionRewriter.rewrite(session, expression, assignments);
    }

    @Override
    public Optional<JdbcExpression> implementAggregation(ConnectorSession session, AggregateFunction aggregate, Map<String, ColumnHandle> assignments)
    {
        if (aggregate.getArguments().stream().anyMatch(argument -> referencesColumnReadAsText(argument, assignments))) {
            return Optional.empty();
        }
        return aggregateFunctionRewriter.rewrite(session, aggregate, assignments);
    }

    @Override
    public boolean supportsAggregationPushdown(ConnectorSession session, JdbcTableHandle table, List<AggregateFunction> aggregates, Map<String, ColumnHandle> assignments, List<List<ColumnHandle>> groupingSets)
    {
        return groupingSets.stream()
                .flatMap(List::stream)
                .noneMatch(column -> isReadAsText((JdbcColumnHandle) column));
    }

    @Override
    protected Optional<BiFunction<String, Long, String>> limitFunction()
    {
        return Optional.of((sql, limit) -> sql + " LIMIT " + limit);
    }

    @Override
    public boolean isLimitGuaranteed(ConnectorSession session)
    {
        return true;
    }

    @Override
    public boolean supportsTopN(ConnectorSession session, JdbcTableHandle handle, List<JdbcSortItem> sortOrder)
    {
        return sortOrder.stream().noneMatch(sortItem -> isReadAsText(sortItem.column()));
    }

    @Override
    protected Optional<TopNFunction> topNFunction()
    {
        // Databricks SQL has no OFFSET ... FETCH NEXT clause, which TopNFunction.sqlStandard renders
        return Optional.of((query, sortItems, limit) -> {
            String orderBy = sortItems.stream()
                    .map(sortItem -> "%s %s %s".formatted(
                            quoted(sortItem.column().getColumnName()),
                            sortItem.sortOrder().isAscending() ? "ASC" : "DESC",
                            sortItem.sortOrder().isNullsFirst() ? "NULLS FIRST" : "NULLS LAST"))
                    .collect(joining(", "));
            return "%s ORDER BY %s LIMIT %s".formatted(query, orderBy, limit);
        });
    }

    @Override
    public boolean isTopNGuaranteed(ConnectorSession session)
    {
        return true;
    }

    @Override
    protected boolean isSupportedJoinCondition(ConnectorSession session, JdbcJoinCondition joinCondition)
    {
        return !isReadAsText(joinCondition.getLeftColumn()) && !isReadAsText(joinCondition.getRightColumn());
    }

    @Override
    public TableStatistics getTableStatistics(ConnectorSession session, JdbcTableHandle handle)
    {
        if (!statisticsEnabled || !handle.isNamedRelation()) {
            return TableStatistics.empty();
        }
        // ponytail: row count only, read from the catalog. Column statistics need DESCRIBE EXTENDED per column
        try (Connection connection = connectionFactory.openConnection(session);
                Statement statement = connection.createStatement();
                ResultSet resultSet = statement.executeQuery("DESCRIBE TABLE EXTENDED " + quoted(handle.getRequiredNamedRelation().getRemoteTableName()))) {
            while (resultSet.next()) {
                if ("Statistics".equals(resultSet.getString(1))) {
                    Matcher matcher = ROW_COUNT.matcher(nullToEmpty(resultSet.getString(2)));
                    if (matcher.find()) {
                        return TableStatistics.builder().setRowCount(Estimate.of(parseLong(matcher.group(1)))).build();
                    }
                }
            }
        }
        catch (SQLException e) {
            // statistics are optional: views and tables that were never analyzed have none
            log.debug(e, "Failed fetching statistics for table: %s", handle);
        }
        return TableStatistics.empty();
    }

    private boolean referencesColumnReadAsText(ConnectorExpression expression, Map<String, ColumnHandle> assignments)
    {
        if (expression instanceof Variable variable) {
            return isReadAsText((JdbcColumnHandle) assignments.get(variable.getName()));
        }
        return expression.getChildren().stream().anyMatch(child -> referencesColumnReadAsText(child, assignments));
    }

    // Such a column is a string in Trino but not in Databricks, so operations on it must stay in Trino
    private boolean isReadAsText(JdbcColumnHandle column)
    {
        JdbcTypeHandle typeHandle = column.getJdbcTypeHandle();
        return getForcedMappingToVarchar(typeHandle).isPresent() || nativeColumnMapping(typeHandle).isEmpty();
    }

    private static Optional<JdbcTypeHandle> decimalTypeHandle(DecimalType decimalType)
    {
        return Optional.of(new JdbcTypeHandle(Types.DECIMAL, Optional.of("decimal"), Optional.of(decimalType.getPrecision()), Optional.of(decimalType.getScale()), Optional.empty(), Optional.empty()));
    }
}
