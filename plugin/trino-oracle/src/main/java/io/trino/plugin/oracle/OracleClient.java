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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.inject.Inject;
import io.airlift.slice.Slice;
import io.trino.matching.Captures;
import io.trino.plugin.base.aggregation.AggregateFunctionRewriter;
import io.trino.plugin.base.aggregation.AggregateFunctionRule;
import io.trino.plugin.base.expression.ConnectorExpressionRewriter;
import io.trino.plugin.base.mapping.IdentifierMapping;
import io.trino.plugin.base.projection.ProjectFunctionRewriter;
import io.trino.plugin.base.projection.ProjectFunctionRule;
import io.trino.plugin.jdbc.BaseJdbcClient;
import io.trino.plugin.jdbc.BaseJdbcConfig;
import io.trino.plugin.jdbc.BooleanWriteFunction;
import io.trino.plugin.jdbc.CaseSensitivity;
import io.trino.plugin.jdbc.ColumnMapping;
import io.trino.plugin.jdbc.ConnectionFactory;
import io.trino.plugin.jdbc.DoubleWriteFunction;
import io.trino.plugin.jdbc.JdbcColumnHandle;
import io.trino.plugin.jdbc.JdbcExpression;
import io.trino.plugin.jdbc.JdbcJoinCondition;
import io.trino.plugin.jdbc.JdbcMetadata;
import io.trino.plugin.jdbc.JdbcStatisticsConfig;
import io.trino.plugin.jdbc.JdbcTableHandle;
import io.trino.plugin.jdbc.JdbcTypeHandle;
import io.trino.plugin.jdbc.LongReadFunction;
import io.trino.plugin.jdbc.LongWriteFunction;
import io.trino.plugin.jdbc.ObjectReadFunction;
import io.trino.plugin.jdbc.ObjectWriteFunction;
import io.trino.plugin.jdbc.PredicatePushdownController;
import io.trino.plugin.jdbc.PredicatePushdownController.DomainPushdownResult;
import io.trino.plugin.jdbc.PreparedQuery;
import io.trino.plugin.jdbc.QueryBuilder;
import io.trino.plugin.jdbc.RemoteTableName;
import io.trino.plugin.jdbc.SliceWriteFunction;
import io.trino.plugin.jdbc.WriteMapping;
import io.trino.plugin.jdbc.aggregation.ImplementAvgDecimal;
import io.trino.plugin.jdbc.aggregation.ImplementAvgFloatingPoint;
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
import io.trino.plugin.jdbc.expression.RewriteVariable;
import io.trino.plugin.jdbc.logging.RemoteQueryModifier;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.AggregateFunction;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorTableMetadata;
import io.trino.spi.connector.JoinCondition;
import io.trino.spi.connector.JoinStatistics;
import io.trino.spi.connector.JoinType;
import io.trino.spi.connector.RelationColumnsMetadata;
import io.trino.spi.expression.ConnectorExpression;
import io.trino.spi.expression.Variable;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.statistics.ColumnStatistics;
import io.trino.spi.statistics.Estimate;
import io.trino.spi.statistics.TableStatistics;
import io.trino.spi.type.CharType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Decimals;
import io.trino.spi.type.LongTimestamp;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarcharType;
import oracle.jdbc.OraclePreparedStatement;
import oracle.jdbc.OracleTypes;

import java.math.RoundingMode;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.temporal.ChronoField;
import java.util.Collection;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.Set;
import java.util.Spliterator;
import java.util.Spliterators;
import java.util.function.BiFunction;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Strings.emptyToNull;
import static com.google.common.base.Throwables.throwIfInstanceOf;
import static com.google.common.base.Verify.verify;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.slice.Slices.utf8Slice;
import static io.airlift.slice.Slices.wrappedBuffer;
import static io.trino.plugin.base.expression.ConnectorExpressions.extractVariables;
import static io.trino.plugin.jdbc.CaseSensitivity.CASE_INSENSITIVE;
import static io.trino.plugin.jdbc.CaseSensitivity.CASE_SENSITIVE;
import static io.trino.plugin.jdbc.JdbcErrorCode.JDBC_ERROR;
import static io.trino.plugin.jdbc.JdbcJoinPushdownUtil.implementJoinCostAware;
import static io.trino.plugin.jdbc.JdbcMetadataSessionProperties.getDomainCompactionThreshold;
import static io.trino.plugin.jdbc.PredicatePushdownController.DISABLE_PUSHDOWN;
import static io.trino.plugin.jdbc.PredicatePushdownController.FINITE_FLOATING_POINT_PUSHDOWN;
import static io.trino.plugin.jdbc.PredicatePushdownController.FLOATING_POINT_PUSHDOWN;
import static io.trino.plugin.jdbc.PredicatePushdownController.FULL_PUSHDOWN;
import static io.trino.plugin.jdbc.StandardColumnMappings.bigintColumnMapping;
import static io.trino.plugin.jdbc.StandardColumnMappings.bigintWriteFunction;
import static io.trino.plugin.jdbc.StandardColumnMappings.charReadFunction;
import static io.trino.plugin.jdbc.StandardColumnMappings.decimalColumnMapping;
import static io.trino.plugin.jdbc.StandardColumnMappings.fromLongTrinoTimestamp;
import static io.trino.plugin.jdbc.StandardColumnMappings.fromTrinoTimestamp;
import static io.trino.plugin.jdbc.StandardColumnMappings.integerWriteFunction;
import static io.trino.plugin.jdbc.StandardColumnMappings.longDecimalReadFunction;
import static io.trino.plugin.jdbc.StandardColumnMappings.longDecimalWriteFunction;
import static io.trino.plugin.jdbc.StandardColumnMappings.numberColumnMapping;
import static io.trino.plugin.jdbc.StandardColumnMappings.numberWriteFunction;
import static io.trino.plugin.jdbc.StandardColumnMappings.shortDecimalReadFunction;
import static io.trino.plugin.jdbc.StandardColumnMappings.shortDecimalWriteFunction;
import static io.trino.plugin.jdbc.StandardColumnMappings.smallintWriteFunction;
import static io.trino.plugin.jdbc.StandardColumnMappings.tinyintWriteFunction;
import static io.trino.plugin.jdbc.StandardColumnMappings.toLongTrinoTimestamp;
import static io.trino.plugin.jdbc.StandardColumnMappings.toTrinoTimestamp;
import static io.trino.plugin.jdbc.StandardColumnMappings.varbinaryWriteFunction;
import static io.trino.plugin.jdbc.StandardColumnMappings.varcharWriteFunction;
import static io.trino.plugin.jdbc.TypeHandlingJdbcSessionProperties.getUnsupportedTypeHandling;
import static io.trino.plugin.jdbc.UnsupportedTypeHandling.CONVERT_TO_VARCHAR;
import static io.trino.plugin.oracle.OracleQueryBuilder.isCharacterType;
import static io.trino.plugin.oracle.OracleSessionProperties.getNumberDefaultScale;
import static io.trino.plugin.oracle.OracleSessionProperties.getNumberRoundingMode;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.CharType.createCharType;
import static io.trino.spi.type.DateTimeEncoding.packDateTimeWithZone;
import static io.trino.spi.type.DateTimeEncoding.unpackMillisUtc;
import static io.trino.spi.type.DateTimeEncoding.unpackZoneKey;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.NumberType.NUMBER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TimestampType.MAX_SHORT_PRECISION;
import static io.trino.spi.type.TimestampType.TIMESTAMP_SECONDS;
import static io.trino.spi.type.TimestampType.createTimestampType;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MILLIS;
import static io.trino.spi.type.Timestamps.MICROSECONDS_PER_SECOND;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.createUnboundedVarcharType;
import static io.trino.spi.type.VarcharType.createVarcharType;
import static java.lang.Float.floatToRawIntBits;
import static java.lang.Float.intBitsToFloat;
import static java.lang.Math.clamp;
import static java.lang.Math.floorDiv;
import static java.lang.Math.floorMod;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.lang.Math.toIntExact;
import static java.lang.String.format;
import static java.lang.String.join;
import static java.math.RoundingMode.UNNECESSARY;
import static java.sql.Types.FLOAT;
import static java.util.Locale.ENGLISH;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.DAYS;

public class OracleClient
        extends BaseJdbcClient
{
    public static final int ORACLE_MAX_LIST_EXPRESSIONS = 1000;

    private static final int MAX_ORACLE_TIMESTAMP_PRECISION = 9;
    private static final int MAX_BYTES_PER_CHAR = 4;

    private static final int ORACLE_VARCHAR2_MAX_BYTES = 4000;
    public static final int ORACLE_VARCHAR2_MAX_CHARS = ORACLE_VARCHAR2_MAX_BYTES / MAX_BYTES_PER_CHAR;

    private static final int ORACLE_CHAR_MAX_BYTES = 2000;
    public static final int ORACLE_CHAR_MAX_CHARS = ORACLE_CHAR_MAX_BYTES / MAX_BYTES_PER_CHAR;

    private static final int PRECISION_OF_UNSPECIFIED_NUMBER = 127;
    // Oracle JDBC reports columnSize=0 for NUMBER expressions (e.g. COUNT(*), SUM(), EXTRACT(...)) in passthrough queries
    private static final int EXPRESSION_NUMBER_COLUMN_SIZE = 0;

    private static final int TRINO_BIGINT_TYPE = 832_424_001;
    private static final int MAX_SYNONYM_DEPTH = 10;

    private static final DateTimeFormatter DATE_FORMATTER = DateTimeFormatter.ofPattern("uuuu-MM-dd");
    private static final DateTimeFormatter TIMESTAMP_SECONDS_FORMATTER = DateTimeFormatter.ofPattern("uuuu-MM-dd HH:mm:ss");

    private static final DateTimeFormatter TIMESTAMP_NANO_OPTIONAL_FORMATTER = new DateTimeFormatterBuilder()
            .appendPattern("uuuu-MM-dd HH:mm:ss")
            .optionalStart()
            .appendFraction(ChronoField.NANO_OF_SECOND, 0, 9, true)
            .optionalEnd()
            .toFormatter();

    private static final Set<String> INTERNAL_SCHEMAS = ImmutableSet.<String>builder()
            .add("ctxsys")
            .add("flows_files")
            .add("mdsys")
            .add("outln")
            .add("sys")
            .add("system")
            .add("xdb")
            .add("xs$null")
            .build();

    private static final PredicatePushdownController ROUNDED_NUMBER_PUSHDOWN = (session, domain) -> {
        if (domain.getValues().isAll() || domain.getValues().isNone()) {
            return FULL_PUSHDOWN.apply(session, domain);
        }
        return DISABLE_PUSHDOWN.apply(session, domain);
    };

    private static final PredicatePushdownController TRUNCATED_TIMESTAMP_WITH_TIME_ZONE_PUSHDOWN = (session, domain) -> {
        Domain simplified = domain.simplify(getDomainCompactionThreshold(session));
        if (simplified.getValues().isAll() || simplified.getValues().isNone()) {
            return FULL_PUSHDOWN.apply(session, domain);
        }
        List<Range> ranges = simplified.getValues().getRanges().getOrderedRanges().stream()
                .map(OracleClient::toMillisecondRange)
                .flatMap(Optional::stream)
                .collect(toImmutableList());
        ValueSet values = ValueSet.copyOfRanges(domain.getType(), ranges);
        Domain remainingFilter = simplified.equals(domain) ? Domain.all(domain.getType()) : domain;
        return new DomainPushdownResult(Domain.create(values, simplified.isNullAllowed()), remainingFilter);
    };

    private static final PredicatePushdownController ORACLE_EMPTY_STRING_AWARE_PUSHDOWN = (session, domain) -> {
        if (domain.getValues().getRanges().getOrderedRanges().stream().anyMatch(OracleClient::hasEmptyStringBound)) {
            return DISABLE_PUSHDOWN.apply(session, domain);
        }
        return FULL_PUSHDOWN.apply(session, domain);
    };

    /**
     * Note the type mappings from trino -> oracle types can cause surprises since they are not invertible
     * For example, creating an oracle table in trino with a bigint column will generate an oracle table with a number column
     * Then querying the oracle table with the number column will return a decimal (not a bigint)
     */
    private static final Map<Type, WriteMapping> WRITE_MAPPINGS = ImmutableMap.<Type, WriteMapping>builder()
            .put(BOOLEAN, oracleBooleanWriteMapping())
            .put(BIGINT, WriteMapping.longMapping("number(19)", bigintWriteFunction()))
            .put(INTEGER, WriteMapping.longMapping("number(10)", integerWriteFunction()))
            .put(SMALLINT, WriteMapping.longMapping("number(5)", smallintWriteFunction()))
            .put(TINYINT, WriteMapping.longMapping("number(3)", tinyintWriteFunction()))
            .put(DOUBLE, WriteMapping.doubleMapping("binary_double", oracleDoubleWriteFunction()))
            .put(REAL, WriteMapping.longMapping("binary_float", oracleRealWriteFunction()))
            .put(VARBINARY, WriteMapping.sliceMapping("blob", varbinaryWriteFunction()))
            .put(DATE, WriteMapping.longMapping("date", trinoDateToOracleDateWriteFunction()))
            .put(TIMESTAMP_TZ_MILLIS, WriteMapping.longMapping("timestamp(3) with time zone", oracleTimestampWithTimeZoneWriteFunction()))
            .buildOrThrow();

    private final boolean synonymsEnabled;
    private final boolean statisticsEnabled;
    private final ConnectorExpressionRewriter<ParameterizedExpression> connectorExpressionRewriter;
    private final ProjectFunctionRewriter<JdbcExpression, ParameterizedExpression> projectFunctionRewriter;
    private final AggregateFunctionRewriter<JdbcExpression, ?> aggregateFunctionRewriter;
    private final Optional<Integer> fetchSize;

    @Inject
    public OracleClient(
            BaseJdbcConfig config,
            OracleConfig oracleConfig,
            JdbcStatisticsConfig statisticsConfig,
            ConnectionFactory connectionFactory,
            QueryBuilder queryBuilder,
            IdentifierMapping identifierMapping,
            RemoteQueryModifier queryModifier)
    {
        super("\"", connectionFactory, queryBuilder, config.getJdbcTypesMappedToVarchar(), identifierMapping, queryModifier, true);

        this.synonymsEnabled = oracleConfig.isSynonymsEnabled();
        this.statisticsEnabled = requireNonNull(statisticsConfig, "statisticsConfig is null").isEnabled();

        this.connectorExpressionRewriter = JdbcConnectorExpressionRewriterBuilder.newBuilder()
                .addStandardRules(this::quoted)
                // Oracle treats NaN = NaN as true, so exclude real and double
                .withTypeClass("numeric_type", ImmutableSet.of("tinyint", "smallint", "integer", "bigint", "decimal"))
                .map("$equal(left: numeric_type, right: numeric_type)").to("left = right")
                .map("$not_equal(left: numeric_type, right: numeric_type)").to("left <> right")
                .map("$less_than(left: numeric_type, right: numeric_type)").to("left < right")
                .map("$less_than_or_equal(left: numeric_type, right: numeric_type)").to("left <= right")
                .map("$greater_than(left: numeric_type, right: numeric_type)").to("left > right")
                .map("$greater_than_or_equal(left: numeric_type, right: numeric_type)").to("left >= right")
                .add(new RewriteStringComparison())
                .build();

        this.projectFunctionRewriter = new ProjectFunctionRewriter<>(
                this.connectorExpressionRewriter,
                ImmutableSet.<ProjectFunctionRule<JdbcExpression, ParameterizedExpression>>builder()
                        .add(new RewriteCast((session, type) -> toWriteMapping(session, type).getDataType()))
                        .build());

        JdbcTypeHandle bigintTypeHandle = new JdbcTypeHandle(TRINO_BIGINT_TYPE, Optional.of("NUMBER"), Optional.of(0), Optional.of(0), Optional.empty(), Optional.empty());
        this.aggregateFunctionRewriter = new AggregateFunctionRewriter<>(
                JdbcConnectorExpressionRewriterBuilder.newBuilder()
                        .add(new RewriteVariable(this::quoted)
                        {
                            @Override
                            public Optional<ParameterizedExpression> rewrite(Variable variable, Captures captures, RewriteContext<ParameterizedExpression> context)
                            {
                                JdbcColumnHandle column = (JdbcColumnHandle) context.getAssignment(variable.getName());
                                if (isCharacterType(column)) {
                                    return Optional.of(new ParameterizedExpression(quoted(column.getColumnName()) + " COLLATE BINARY", ImmutableList.of()));
                                }
                                return super.rewrite(variable, captures, context);
                            }
                        })
                        .build(),
                ImmutableSet.<AggregateFunctionRule<JdbcExpression, ParameterizedExpression>>builder()
                        .add(new ImplementCountAll(bigintTypeHandle))
                        .add(new ImplementCount(bigintTypeHandle))
                        .add(new ImplementCountDistinct(bigintTypeHandle, true))
                        .add(new ImplementMinMax(true))
                        .add(new ImplementSum(OracleClient::toTypeHandle))
                        .add(new ImplementAvgFloatingPoint())
                        .add(new ImplementAvgDecimal())
                        .add(new ImplementStddevSamp())
                        .add(new ImplementStddevPop())
                        .add(new ImplementVarianceSamp())
                        .add(new ImplementVariancePop())
                        .add(new ImplementCovarianceSamp())
                        .add(new ImplementCovariancePop())
                        .build());

        this.fetchSize = oracleConfig.getFetchSize();
    }

    @Override
    protected Optional<List<String>> getTableTypes()
    {
        if (synonymsEnabled) {
            return Optional.of(ImmutableList.of("TABLE", "VIEW", "SYNONYM"));
        }
        return Optional.of(ImmutableList.of("TABLE", "VIEW"));
    }

    @Override
    protected boolean filterRemoteSchema(String schemaName)
    {
        if (INTERNAL_SCHEMAS.contains(schemaName.toLowerCase(ENGLISH))) {
            return false;
        }
        return super.filterRemoteSchema(schemaName);
    }

    @Override
    public PreparedStatement getPreparedStatement(Connection connection, String sql, Optional<Integer> columnCount)
            throws SQLException
    {
        PreparedStatement statement = connection.prepareStatement(sql);
        // This is a heuristic, not exact science. A better formula can perhaps be found with measurements.
        // Column count is not known for non-SELECT queries. Not setting fetch size for these.
        Optional<Integer> fetchSize = Optional.ofNullable(this.fetchSize.orElseGet(() ->
                columnCount.map(count -> max(100_000 / count, 1_000))
                        .orElse(null)));
        if (fetchSize.isPresent()) {
            statement.setFetchSize(fetchSize.get());
        }
        return statement;
    }

    @Override
    protected void renameTable(ConnectorSession session, Connection connection, String catalogName, String remoteSchemaName, String remoteTableName, String newRemoteSchemaName, String newRemoteTableName)
            throws SQLException
    {
        if (!remoteSchemaName.equals(newRemoteSchemaName)) {
            throw new TrinoException(NOT_SUPPORTED, "This connector does not support renaming tables across schemas");
        }

        String newTableName = newRemoteTableName.toUpperCase(ENGLISH);
        execute(session, connection, format(
                "ALTER TABLE %s RENAME TO %s",
                quoted(catalogName, remoteSchemaName, remoteTableName),
                quoted(newTableName)));
    }

    @Override
    public void createSchema(ConnectorSession session, String schemaName)
    {
        // ORA-02420: missing schema authorization clause
        throw new TrinoException(NOT_SUPPORTED, "This connector does not support creating schemas");
    }

    @Override
    public void dropSchema(ConnectorSession session, String schemaName, boolean cascade)
    {
        throw new TrinoException(NOT_SUPPORTED, "This connector does not support dropping schemas");
    }

    @Override
    protected void dropTable(ConnectorSession session, RemoteTableName remoteTableName, boolean temporaryTable)
    {
        String quotedTable = quoted(remoteTableName);
        String dropTableSql = "DROP TABLE " + quotedTable;
        try (Connection connection = connectionFactory.openConnection(session)) {
            if (temporaryTable) {
                // Turn off auto-commit so the lock is held until after the DROP
                connection.setAutoCommit(false);
                // By default, when dropping a table, oracle does not wait for the table lock.
                // If another transaction is using the table at the same time, DROP TABLE will throw.
                // The solution is to first lock the table, waiting for other active transactions to complete.
                // In Oracle, DDL automatically commits, so DROP TABLE will release the lock afterwards.
                // NOTE: We can only lock tables owned by trino, hence only doing this for temporary tables.
                execute(session, connection, "LOCK TABLE " + quotedTable + " IN EXCLUSIVE MODE");
                // Oracle puts dropped tables into a recycling bin, which keeps them accessible for a period of time.
                // PURGE will bypass the bin and completely delete the table immediately.
                // We should only PURGE the table if it is a temporary table that trino created,
                // as purging all dropped tables may be unexpected behavior for our clients.
                dropTableSql += " PURGE";
            }
            execute(session, connection, dropTableSql);
            // Commit the transaction (for temporaryTables), or a no-op for regular tables.
            // This is better than connection.commit() because you're not supposed to commit() if autoCommit is true.
            connection.setAutoCommit(true);
        }
        catch (SQLException e) {
            throw new TrinoException(JDBC_ERROR, e);
        }
    }

    @Override
    public void renameSchema(ConnectorSession session, String schemaName, String newSchemaName)
    {
        throw new TrinoException(NOT_SUPPORTED, "This connector does not support renaming schemas");
    }

    @Override
    public OptionalInt getMaxColumnNameLength(ConnectorSession session)
    {
        return getMaxColumnNameLengthFromDatabaseMetaData(session);
    }

    @Override
    public Optional<String> getTableComment(ResultSet resultSet)
            throws SQLException
    {
        return Optional.ofNullable(emptyToNull(resultSet.getString("REMARKS")));
    }

    @Override
    protected List<JdbcColumnHandle> getColumns(ConnectorSession session, Connection connection, ResultSetMetaData metadata)
            throws SQLException
    {
        ImmutableList.Builder<JdbcColumnHandle> columns = ImmutableList.builder();
        for (int column = 1; column <= metadata.getColumnCount(); column++) {
            JdbcTypeHandle jdbcTypeHandle = getJdbcTypeHandle(metadata, column);

            // Use getColumnLabel method because query pass-through table function may contain column aliases
            String name = metadata.getColumnLabel(column);
            Type type = toColumnMapping(session, connection, jdbcTypeHandle)
                    .orElseThrow(() -> new UnsupportedOperationException(format("Unsupported type: %s of column: %s", jdbcTypeHandle, name)))
                    .getType();
            columns.add(new JdbcColumnHandle(name, jdbcTypeHandle, type));
        }
        return columns.build();
    }

    private static JdbcTypeHandle getJdbcTypeHandle(ResultSetMetaData metadata, int column)
            throws SQLException
    {
        int columnType = metadata.getColumnType(column);
        int columnSize = metadata.getPrecision(column);
        int scale = metadata.getScale(column);
        CaseSensitivity caseSensitive = metadata.isCaseSensitive(column) ? CASE_SENSITIVE : CASE_INSENSITIVE;
        if (columnType == OracleTypes.NUMBER) {
            String columnClassName = metadata.getColumnClassName(column);
            // Oracle report both NUMBER and FLOAT column as NUMBER type via `getColumnTypeName` (in table function),
            // so we have to rely on the column class name here, Oracle NUMBER column are expected "java.math.BigDecimal",
            // when the column class name is "java.lang.Double" it means it's actual a FLOAT type in Oracle side
            // and the scale is expected to be -127
            if ("java.lang.Double".equals(columnClassName)) {
                verify(scale == -127, "FLOAT scale is expected to be -127 but got %s", scale);
                return new JdbcTypeHandle(FLOAT, Optional.of("FLOAT"), Optional.of(columnSize), Optional.of(scale), Optional.empty(), Optional.of(caseSensitive));
            }
        }

        return new JdbcTypeHandle(
                columnType,
                Optional.ofNullable(metadata.getColumnTypeName(column)),
                Optional.of(columnSize),
                Optional.of(scale),
                Optional.empty(), // TODO support arrays
                Optional.of(caseSensitive));
    }

    // Iterates over filtered schemas to fetch column details per schema, preventing unnecessary columns for Oracle's internal schemas
    @Override
    public Iterator<RelationColumnsMetadata> getAllTableColumns(ConnectorSession session, Optional<String> schema)
    {
        Collection<String> schemaNames;
        if (schema.isEmpty()) {
            schemaNames = getSchemaNames(session);
        }
        else {
            schemaNames = ImmutableList.of(schema.get());
        }

        return schemaNames.stream()
                .map(schemaName -> super.getAllTableColumns(session, Optional.of(schemaName)))
                .flatMap(iterator -> StreamSupport.stream(
                        Spliterators.spliteratorUnknownSize(iterator, Spliterator.ORDERED), false))
                .iterator();
    }

    @Override
    protected ResultSet getAllTableColumns(Connection connection, Optional<String> remoteSchemaName)
            throws SQLException
    {
        DatabaseMetaData metadata = connection.getMetaData();
        return metadata.getColumns(
                metadata.getConnection().getCatalog(),
                escapeObjectNameForMetadataQuery(remoteSchemaName, metadata.getSearchStringEscape()).orElse(null),
                null,
                null);
    }

    @Override
    protected List<String> createTableSqls(RemoteTableName remoteTableName, List<String> columns, ConnectorTableMetadata tableMetadata)
    {
        checkArgument(tableMetadata.getProperties().isEmpty(), "Unsupported table properties: %s", tableMetadata.getProperties());
        ImmutableList.Builder<String> createTableSqlsBuilder = ImmutableList.builder();
        createTableSqlsBuilder.add(format("CREATE TABLE %s (%s)", quoted(remoteTableName), join(", ", columns)));
        Optional<String> tableComment = tableMetadata.getComment();
        if (tableComment.isPresent()) {
            createTableSqlsBuilder.add(buildTableCommentSql(remoteTableName, tableComment));
        }
        return createTableSqlsBuilder.build();
    }

    @Override
    public void setTableComment(ConnectorSession session, JdbcTableHandle handle, Optional<String> comment)
    {
        execute(session, buildTableCommentSql(handle.asPlainTable().getRemoteTableName(), comment));
    }

    private String buildTableCommentSql(RemoteTableName remoteTableName, Optional<String> comment)
    {
        return format(
                "COMMENT ON TABLE %s IS %s",
                quoted(remoteTableName),
                varcharLiteral(comment.orElse("")));
    }

    @Override
    public Optional<ColumnMapping> toColumnMapping(ConnectorSession session, Connection connection, JdbcTypeHandle typeHandle)
    {
        if (typeHandle.jdbcType() == TRINO_BIGINT_TYPE) {
            // Synthetic column
            return Optional.of(bigintColumnMapping());
        }

        String jdbcTypeName = typeHandle.jdbcTypeName()
                .orElseThrow(() -> new TrinoException(JDBC_ERROR, "Type name is missing: " + typeHandle));

        Optional<ColumnMapping> mappingToVarchar = getForcedMappingToVarchar(typeHandle);
        if (mappingToVarchar.isPresent()) {
            return mappingToVarchar;
        }

        if (jdbcTypeName.equalsIgnoreCase("date")) {
            return Optional.of(ColumnMapping.longMapping(
                    TIMESTAMP_SECONDS,
                    oracleTimestampReadFunction(TIMESTAMP_SECONDS),
                    trinoTimestampToOracleDateWriteFunction(),
                    FULL_PUSHDOWN));
        }

        Optional<ColumnMapping> columnMapping = switch (typeHandle.jdbcType()) {
            case Types.SMALLINT -> Optional.of(ColumnMapping.longMapping(
                    SMALLINT,
                    ResultSet::getShort,
                    smallintWriteFunction(),
                    FULL_PUSHDOWN));
            case OracleTypes.BINARY_FLOAT -> Optional.of(ColumnMapping.longMapping(
                    REAL,
                    (resultSet, columnIndex) -> floatToRawIntBits(resultSet.getFloat(columnIndex)),
                    oracleRealWriteFunction(),
                    FLOATING_POINT_PUSHDOWN));

            case OracleTypes.BINARY_DOUBLE, OracleTypes.FLOAT -> Optional.of(ColumnMapping.doubleMapping(
                    DOUBLE,
                    ResultSet::getDouble,
                    oracleDoubleWriteFunction(),
                    typeHandle.jdbcType() == OracleTypes.FLOAT ? FINITE_FLOATING_POINT_PUSHDOWN : FLOATING_POINT_PUSHDOWN));
            case OracleTypes.NUMBER -> {
                int columnSize = typeHandle.requiredColumnSize();
                int decimalDigits = typeHandle.requiredDecimalDigits();
                if (columnSize != PRECISION_OF_UNSPECIFIED_NUMBER && columnSize != EXPRESSION_NUMBER_COLUMN_SIZE) {
                    int scale = decimalDigits;
                    // Map decimal(p, -s) (negative scale) to decimal(p+s, 0).
                    // Map decimal(p, s) with s>p, to decimal(s, s).
                    int precision = max(numberPrecision(typeHandle), scale);
                    scale = max(scale, 0);
                    if (precision <= Decimals.MAX_PRECISION) {
                        yield Optional.of(decimalColumnMapping(createDecimalType(precision, scale), UNNECESSARY));
                    }
                }
                Optional<Integer> numberDefaultScale = getNumberDefaultScale(session);
                Optional<RoundingMode> configuredRoundingMode = getNumberRoundingMode(session);
                if (configuredRoundingMode.isPresent() || numberDefaultScale.isPresent()) {
                    // TODO remove legacy mode along with associated config and session properties.
                    // Legacy mode. It's unclear why it does things they way it does:
                    //  - it does not support precision < scale: e.g. Oracle number(5, 10) could map to Trino decimal(10, 10). This is now handled above.
                    //  - why it supports all the possible RoundingMode values, with UNNECESSARY doubling as a kill-switch
                    // The code is retained with minimal modifications to reduce a risk.
                    int precision = numberPrecision(typeHandle);
                    int scale = max(decimalDigits, 0);

                    RoundingMode roundingMode = configuredRoundingMode.orElse(UNNECESSARY);
                    if (precision < scale) {
                        if (roundingMode == RoundingMode.UNNECESSARY) {
                            yield Optional.empty();
                        }
                        scale = min(Decimals.MAX_PRECISION, scale);
                        precision = scale;
                    }
                    else if (numberDefaultScale.isPresent() && precision == PRECISION_OF_UNSPECIFIED_NUMBER) {
                        precision = Decimals.MAX_PRECISION;
                        scale = numberDefaultScale.get();
                    }
                    else if (precision > Decimals.MAX_PRECISION || columnSize <= 0) {
                        yield Optional.empty();
                    }
                    DecimalType decimalType = createDecimalType(precision, scale);
                    PredicatePushdownController pushdown = roundingMode == UNNECESSARY ? FULL_PUSHDOWN : ROUNDED_NUMBER_PUSHDOWN;
                    // JDBC driver can return BigDecimal with lower scale than column's scale when there are trailing zeroes
                    if (decimalType.isShort()) {
                        yield Optional.of(ColumnMapping.longMapping(
                                decimalType,
                                shortDecimalReadFunction(decimalType, roundingMode),
                                shortDecimalWriteFunction(decimalType),
                                pushdown));
                    }
                    yield Optional.of(ColumnMapping.objectMapping(
                            decimalType,
                            longDecimalReadFunction(decimalType, roundingMode),
                            longDecimalWriteFunction(decimalType),
                            pushdown));
                }
                yield Optional.of(numberColumnMapping());
            }

            case OracleTypes.CHAR, OracleTypes.NCHAR -> {
                CharType charType = createCharType(typeHandle.requiredColumnSize());
                yield Optional.of(ColumnMapping.sliceMapping(
                        charType,
                        charReadFunction(charType),
                        oracleCharWriteFunction(),
                        ORACLE_EMPTY_STRING_AWARE_PUSHDOWN));
            }

            case OracleTypes.VARCHAR, OracleTypes.NVARCHAR -> Optional.of(ColumnMapping.sliceMapping(
                    createVarcharType(typeHandle.requiredColumnSize()),
                    (varcharResultSet, varcharColumnIndex) -> utf8Slice(varcharResultSet.getString(varcharColumnIndex)),
                    varcharWriteFunction(),
                    ORACLE_EMPTY_STRING_AWARE_PUSHDOWN));

            case OracleTypes.CLOB, OracleTypes.NCLOB -> Optional.of(ColumnMapping.sliceMapping(
                    createUnboundedVarcharType(),
                    (resultSet, columnIndex) -> utf8Slice(resultSet.getString(columnIndex)),
                    varcharWriteFunction(),
                    DISABLE_PUSHDOWN));

            case OracleTypes.VARBINARY, // Oracle's RAW(n)
                 OracleTypes.BLOB -> Optional.of(ColumnMapping.sliceMapping(
                    VARBINARY,
                    (resultSet, columnIndex) -> wrappedBuffer(resultSet.getBytes(columnIndex)),
                    varbinaryWriteFunction(),
                    DISABLE_PUSHDOWN));

            case OracleTypes.TIMESTAMP -> {
                int timestampPrecision = typeHandle.requiredDecimalDigits();
                yield Optional.of(oracleTimestampColumnMapping(createTimestampType(timestampPrecision)));
            }
            case OracleTypes.TIMESTAMPTZ -> Optional.of(oracleTimestampWithTimeZoneColumnMapping(typeHandle));
            default -> Optional.empty();
        };
        if (columnMapping.isPresent()) {
            return columnMapping;
        }
        if (getUnsupportedTypeHandling(session) == CONVERT_TO_VARCHAR) {
            return mapToUnboundedVarchar(typeHandle);
        }
        return Optional.empty();
    }

    private static boolean hasEmptyStringBound(Range range)
    {
        return range.getLowValue().map(Slice.class::cast).filter(value -> value.length() == 0).isPresent() ||
                range.getHighValue().map(Slice.class::cast).filter(value -> value.length() == 0).isPresent();
    }

    private static ColumnMapping oracleTimestampColumnMapping(TimestampType timestampType)
    {
        if (timestampType.isShort()) {
            return ColumnMapping.longMapping(
                    timestampType,
                    oracleTimestampReadFunction(timestampType),
                    oracleTimestampWriteFunction(timestampType),
                    FULL_PUSHDOWN);
        }
        return ColumnMapping.objectMapping(
                timestampType,
                oracleLongTimestampReadFunction(timestampType),
                oracleLongTimestampWriteFunction(timestampType),
                FULL_PUSHDOWN);
    }

    @Override
    public boolean supportsAggregationPushdown(ConnectorSession session, JdbcTableHandle table, List<AggregateFunction> aggregates, Map<String, ColumnHandle> assignments, List<List<ColumnHandle>> groupingSets)
    {
        // Oracle cannot group LOBs. Rounding and truncation can merge distinct Oracle values in Trino.
        Stream<ColumnHandle> distinctColumns = aggregates.stream()
                .filter(AggregateFunction::isDistinct)
                .flatMap(aggregate -> aggregate.getArguments().stream())
                .flatMap(argument -> extractVariables(argument).stream())
                .map(variable -> assignments.get(variable.getName()));
        return Stream.concat(distinctColumns, groupingSets.stream().flatMap(List::stream))
                .map(JdbcColumnHandle.class::cast)
                .noneMatch(column -> isRoundedNumber(session, column)
                        || isTruncatedTimestampWithTimeZone(column.getJdbcTypeHandle())
                        || isLob(column.getJdbcTypeHandle().jdbcType()));
    }

    @Override
    public Optional<JdbcExpression> implementAggregation(ConnectorSession session, AggregateFunction aggregate, Map<String, ColumnHandle> assignments)
    {
        if (aggregate.getArguments().size() == 1 && aggregate.getArguments().getFirst() instanceof Variable variable) {
            JdbcColumnHandle column = (JdbcColumnHandle) assignments.get(variable.getName());
            if (isLob(column.getJdbcTypeHandle().jdbcType())) {
                return Optional.empty();
            }
            // SUM and AVG must round each input before aggregating.
            if ((aggregate.getFunctionName().equals("sum") || aggregate.getFunctionName().equals("avg")) && isRoundedNumber(session, column)) {
                return Optional.empty();
            }
        }
        return aggregateFunctionRewriter.rewrite(session, aggregate, assignments);
    }

    @Override
    public Optional<ParameterizedExpression> convertPredicate(ConnectorSession session, ConnectorExpression expression, Map<String, ColumnHandle> assignments)
    {
        if (referencesRoundedNumber(session, expression, assignments)) {
            return Optional.empty();
        }
        return connectorExpressionRewriter.rewrite(session, expression, assignments);
    }

    @Override
    public Optional<JdbcExpression> convertProjection(ConnectorSession session, JdbcTableHandle handle, ConnectorExpression expression, Map<String, ColumnHandle> assignments)
    {
        if (referencesRoundedNumber(session, expression, assignments)) {
            return Optional.empty();
        }
        return projectFunctionRewriter.rewrite(session, handle, expression, assignments);
    }

    private static boolean referencesRoundedNumber(ConnectorSession session, ConnectorExpression expression, Map<String, ColumnHandle> assignments)
    {
        return extractVariables(expression).stream()
                .map(variable -> (JdbcColumnHandle) assignments.get(variable.getName()))
                .anyMatch(column -> isRoundedNumber(session, column));
    }

    private static Optional<JdbcTypeHandle> toTypeHandle(DecimalType decimalType)
    {
        return Optional.of(new JdbcTypeHandle(OracleTypes.NUMBER, Optional.of("NUMBER"), Optional.of(decimalType.getPrecision()), Optional.of(decimalType.getScale()), Optional.empty(), Optional.empty()));
    }

    @Override
    protected Optional<BiFunction<String, Long, String>> limitFunction()
    {
        return Optional.of((sql, limit) -> format("%s FETCH FIRST %s ROWS ONLY", sql, limit));
    }

    @Override
    public boolean isLimitGuaranteed(ConnectorSession session)
    {
        return true;
    }

    @Override
    public Optional<PreparedQuery> implementJoin(
            ConnectorSession session,
            JoinType joinType,
            PreparedQuery leftSource,
            Map<JdbcColumnHandle, String> leftProjections,
            PreparedQuery rightSource,
            Map<JdbcColumnHandle, String> rightProjections,
            List<ParameterizedExpression> joinConditions,
            JoinStatistics statistics)
    {
        return implementJoinCostAware(
                session,
                joinType,
                leftSource,
                rightSource,
                statistics,
                () -> super.implementJoin(session, joinType, leftSource, leftProjections, rightSource, rightProjections, joinConditions, statistics));
    }

    @Override
    @Deprecated
    public Optional<PreparedQuery> legacyImplementJoin(
            ConnectorSession session,
            JoinType joinType,
            PreparedQuery leftSource,
            PreparedQuery rightSource,
            List<JdbcJoinCondition> joinConditions,
            Map<JdbcColumnHandle, String> rightAssignments,
            Map<JdbcColumnHandle, String> leftAssignments,
            JoinStatistics statistics)
    {
        return implementJoinCostAware(
                session,
                joinType,
                leftSource,
                rightSource,
                statistics,
                () -> super.legacyImplementJoin(session, joinType, leftSource, rightSource, joinConditions, rightAssignments, leftAssignments, statistics));
    }

    @Override
    protected boolean isSupportedJoinCondition(ConnectorSession session, JdbcJoinCondition joinCondition)
    {
        if (joinCondition.getOperator() == JoinCondition.Operator.IDENTICAL) {
            return false;
        }
        // Oracle treats NaN = NaN as true, and LOB columns fail with ORA-22848 on the legacy join path
        return Stream.of(joinCondition.getLeftColumn(), joinCondition.getRightColumn())
                .noneMatch(column -> column.getColumnType() == REAL
                        || column.getColumnType() == DOUBLE
                        || isRoundedNumber(session, column)
                        || isTruncatedTimestampWithTimeZone(column.getJdbcTypeHandle())
                        || isLob(column.getJdbcTypeHandle().jdbcType()));
    }

    private static boolean isRoundedNumber(ConnectorSession session, JdbcColumnHandle column)
    {
        // The legacy NUMBER mapping can round different Oracle values to the same Trino decimal.
        JdbcTypeHandle type = column.getJdbcTypeHandle();
        return type.jdbcType() == OracleTypes.NUMBER
                && column.getColumnType() instanceof DecimalType decimalType
                && getNumberRoundingMode(session).orElse(UNNECESSARY) != UNNECESSARY
                && (numberPrecision(type) == PRECISION_OF_UNSPECIFIED_NUMBER || type.requiredDecimalDigits() > decimalType.getScale());
    }

    private static int numberPrecision(JdbcTypeHandle type)
    {
        return type.requiredColumnSize() + max(-type.requiredDecimalDigits(), 0);
    }

    private static boolean isTruncatedTimestampWithTimeZone(JdbcTypeHandle type)
    {
        return type.jdbcType() == OracleTypes.TIMESTAMPTZ
                && type.decimalDigits().map(precision -> precision > TIMESTAMP_TZ_MILLIS.getPrecision()).orElse(true);
    }

    private static boolean isLob(int jdbcType)
    {
        return jdbcType == OracleTypes.CLOB || jdbcType == OracleTypes.NCLOB || jdbcType == OracleTypes.BLOB;
    }

    public static LongWriteFunction trinoDateToOracleDateWriteFunction()
    {
        return new LongWriteFunction()
        {
            @Override
            public String getBindExpression()
            {
                return "TO_DATE(?, 'SYYYY-MM-DD')";
            }

            @Override
            public void set(PreparedStatement statement, int index, long value)
                    throws SQLException
            {
                long utcMillis = DAYS.toMillis(value);
                LocalDateTime date = LocalDateTime.from(Instant.ofEpochMilli(utcMillis).atZone(ZoneOffset.UTC));
                statement.setString(index, DATE_FORMATTER.format(date));
            }

            @Override
            public void setNull(PreparedStatement statement, int index)
                    throws SQLException
            {
                statement.setNull(index, Types.VARCHAR);
            }
        };
    }

    private static LongWriteFunction trinoTimestampToOracleDateWriteFunction()
    {
        return new LongWriteFunction()
        {
            @Override
            public String getBindExpression()
            {
                // Oracle's DATE stores year, month, day, hour, minute, seconds, but not second fraction
                return "TO_DATE(?, 'SYYYY-MM-DD HH24:MI:SS')";
            }

            @Override
            public void set(PreparedStatement statement, int index, long value)
                    throws SQLException
            {
                long epochSecond = floorDiv(value, MICROSECONDS_PER_SECOND);
                int microsOfSecond = floorMod(value, MICROSECONDS_PER_SECOND);
                verify(microsOfSecond == 0, "Micros of second must be zero: '%s'", value);
                LocalDateTime localDateTime = LocalDateTime.ofEpochSecond(epochSecond, 0, ZoneOffset.UTC);
                statement.setString(index, TIMESTAMP_SECONDS_FORMATTER.format(localDateTime));
            }

            @Override
            public void setNull(PreparedStatement statement, int index)
                    throws SQLException
            {
                statement.setNull(index, Types.VARCHAR);
            }
        };
    }

    private static ObjectWriteFunction oracleLongTimestampWriteFunction(TimestampType timestampType)
    {
        int precision = timestampType.getPrecision();
        verifyLongTimestampPrecision(timestampType);

        return new ObjectWriteFunction()
        {
            @Override
            public Class<?> getJavaType()
            {
                return LongTimestamp.class;
            }

            @Override
            public void set(PreparedStatement statement, int index, Object value)
                    throws SQLException
            {
                LocalDateTime timestamp = fromLongTrinoTimestamp((LongTimestamp) value, precision);
                statement.setString(index, TIMESTAMP_NANO_OPTIONAL_FORMATTER.format(timestamp));
            }

            @Override
            public String getBindExpression()
            {
                return getOracleBindExpression(precision);
            }

            @Override
            public void setNull(PreparedStatement statement, int index)
                    throws SQLException
            {
                statement.setNull(index, Types.VARCHAR);
            }
        };
    }

    private static LongWriteFunction oracleTimestampWriteFunction(TimestampType timestampType)
    {
        return new LongWriteFunction()
        {
            @Override
            public String getBindExpression()
            {
                return getOracleBindExpression(timestampType.getPrecision());
            }

            @Override
            public void set(PreparedStatement statement, int index, long epochMicros)
                    throws SQLException
            {
                LocalDateTime timestamp = fromTrinoTimestamp(epochMicros);
                statement.setString(index, TIMESTAMP_NANO_OPTIONAL_FORMATTER.format(timestamp));
            }

            @Override
            public void setNull(PreparedStatement statement, int index)
                    throws SQLException
            {
                statement.setNull(index, Types.VARCHAR);
            }
        };
    }

    private static String getOracleBindExpression(int precision)
    {
        if (precision == 0) {
            return "TO_TIMESTAMP(?, 'SYYYY-MM-DD HH24:MI:SS')";
        }
        if (precision <= 2) {
            return "TO_TIMESTAMP(?, 'SYYYY-MM-DD HH24:MI:SS.FF')";
        }

        return format("TO_TIMESTAMP(?, 'SYYYY-MM-DD HH24:MI:SS.FF%d')", precision);
    }

    private static LongReadFunction oracleTimestampReadFunction(TimestampType timestampType)
    {
        return (resultSet, columnIndex) -> {
            LocalDateTime timestamp = resultSet.getObject(columnIndex, LocalDateTime.class);
            // Adjust years when the value is B.C. dates because Oracle returns +1 year unless converting to string in their server side
            if (timestamp.getYear() <= 0) {
                timestamp = timestamp.minusYears(1);
            }
            return toTrinoTimestamp(timestampType, timestamp);
        };
    }

    private static ObjectReadFunction oracleLongTimestampReadFunction(TimestampType timestampType)
    {
        verifyLongTimestampPrecision(timestampType);
        return ObjectReadFunction.of(
                LongTimestamp.class,
                (resultSet, columnIndex) -> {
                    LocalDateTime timestamp = resultSet.getObject(columnIndex, LocalDateTime.class);
                    // Adjust years when the value is B.C. dates because Oracle returns +1 year unless converting to string in their server side
                    if (timestamp.getYear() <= 0) {
                        timestamp = timestamp.minusYears(1);
                    }
                    return toLongTrinoTimestamp(timestampType, timestamp);
                });
    }

    private static void verifyLongTimestampPrecision(TimestampType timestampType)
    {
        int precision = timestampType.getPrecision();
        checkArgument(precision > MAX_SHORT_PRECISION && precision <= MAX_ORACLE_TIMESTAMP_PRECISION,
                "Precision is out of range: %s",
                precision);
    }

    private static ColumnMapping oracleTimestampWithTimeZoneColumnMapping(JdbcTypeHandle typeHandle)
    {
        return ColumnMapping.longMapping(
                TIMESTAMP_TZ_MILLIS,
                (resultSet, columnIndex) -> {
                    ZonedDateTime timestamp = resultSet.getObject(columnIndex, ZonedDateTime.class);
                    return packDateTimeWithZone(
                            timestamp.toInstant().toEpochMilli(),
                            timestamp.getZone().getId());
                },
                oracleTimestampWithTimeZoneWriteFunction(),
                isTruncatedTimestampWithTimeZone(typeHandle) ? TRUNCATED_TIMESTAMP_WITH_TIME_ZONE_PUSHDOWN : FULL_PUSHDOWN);
    }

    // Each Trino value represents all Oracle timestamps in the millisecond starting at that value.
    private static Optional<Range> toMillisecondRange(Range range)
    {
        Type type = range.getType();
        Range result = Range.all(type);
        if (!range.isLowUnbounded()) {
            Object low = range.getLowBoundedValue();
            if (!range.isLowInclusive()) {
                Optional<Object> next = type.getNextValue(low);
                if (next.isEmpty()) {
                    return Optional.empty();
                }
                low = next.orElseThrow();
            }
            result = Range.greaterThanOrEqual(type, low);
        }
        Optional<Object> high = range.getHighValue();
        if (range.isHighInclusive()) {
            high = high.flatMap(type::getNextValue);
        }
        if (high.isPresent()) {
            return result.intersect(Range.lessThan(type, high.orElseThrow()));
        }
        return Optional.of(result);
    }

    public static LongWriteFunction oracleTimestampWithTimeZoneWriteFunction()
    {
        return LongWriteFunction.of(OracleTypes.TIMESTAMPTZ, (statement, index, encodedTimeWithZone) -> {
            Instant time = Instant.ofEpochMilli(unpackMillisUtc(encodedTimeWithZone));
            ZoneId zone = unpackZoneKey(encodedTimeWithZone).getZoneId();
            statement.setObject(index, time.atZone(zone));
        });
    }

    private static WriteMapping oracleBooleanWriteMapping()
    {
        return WriteMapping.booleanMapping("number(1)", oracleBooleanWriteFunction());
    }

    private static BooleanWriteFunction oracleBooleanWriteFunction()
    {
        return BooleanWriteFunction.of(Types.TINYINT, (statement, index, value) -> statement.setInt(index, value ? 1 : 0));
    }

    public static LongWriteFunction oracleRealWriteFunction()
    {
        return LongWriteFunction.of(Types.REAL, (statement, index, value) ->
                statement.unwrap(OraclePreparedStatement.class).setBinaryFloat(index, intBitsToFloat(toIntExact(value))));
    }

    public static DoubleWriteFunction oracleDoubleWriteFunction()
    {
        return DoubleWriteFunction.of(Types.DOUBLE, (statement, index, value) ->
                statement.unwrap(OraclePreparedStatement.class).setBinaryDouble(index, value));
    }

    private SliceWriteFunction oracleCharWriteFunction()
    {
        return SliceWriteFunction.of(Types.NCHAR, (statement, index, value) -> statement.unwrap(OraclePreparedStatement.class).setFixedCHAR(index, value.toStringUtf8()));
    }

    @Override
    public WriteMapping toWriteMapping(ConnectorSession session, Type type)
    {
        if (type instanceof VarcharType varcharType) {
            String dataType;
            if (varcharType.isUnbounded() || varcharType.getBoundedLength() > ORACLE_VARCHAR2_MAX_CHARS) {
                dataType = "nclob";
            }
            else {
                dataType = "varchar2(" + varcharType.getBoundedLength() + " CHAR)";
            }
            return WriteMapping.sliceMapping(dataType, varcharWriteFunction());
        }
        if (type instanceof CharType charType) {
            String dataType;
            if (charType.getLength() > ORACLE_CHAR_MAX_CHARS) {
                dataType = "nclob";
            }
            else {
                dataType = "char(" + charType.getLength() + " CHAR)";
            }
            return WriteMapping.sliceMapping(dataType, oracleCharWriteFunction());
        }
        if (type instanceof DecimalType decimalType) {
            String dataType = format("number(%s, %s)", decimalType.getPrecision(), decimalType.getScale());
            if (decimalType.isShort()) {
                return WriteMapping.longMapping(dataType, shortDecimalWriteFunction(decimalType));
            }
            return WriteMapping.objectMapping(dataType, longDecimalWriteFunction(decimalType));
        }
        if (type == NUMBER) {
            return WriteMapping.objectMapping("number", numberWriteFunction());
        }
        if (type instanceof TimestampType timestampType) {
            if (type.equals(TIMESTAMP_SECONDS)) {
                // Specify 'date' instead of 'timestamp(0)' to propagate the type in case of CTAS from date columns
                // Oracle date stores year, month, day, hour, minute, seconds, but not second fraction
                return WriteMapping.longMapping("date", trinoTimestampToOracleDateWriteFunction());
            }
            int precision = min(timestampType.getPrecision(), MAX_ORACLE_TIMESTAMP_PRECISION);
            String dataType = format("timestamp(%d)", precision);
            if (timestampType.isShort()) {
                return WriteMapping.longMapping(dataType, oracleTimestampWriteFunction(timestampType));
            }
            return WriteMapping.objectMapping(dataType, oracleLongTimestampWriteFunction(createTimestampType(precision)));
        }
        WriteMapping writeMapping = WRITE_MAPPINGS.get(type);
        if (writeMapping != null) {
            return writeMapping;
        }
        throw new TrinoException(NOT_SUPPORTED, "Unsupported column type: " + type.getDisplayName());
    }

    @Override
    public void setColumnComment(ConnectorSession session, JdbcTableHandle handle, JdbcColumnHandle column, Optional<String> comment)
    {
        // Oracle doesn't support prepared statement for COMMENT statement
        String sql = format(
                "COMMENT ON COLUMN %s.%s IS %s",
                quoted(handle.asPlainTable().getRemoteTableName()),
                quoted(column.getColumnName()),
                varcharLiteral(comment.orElse("")));
        execute(session, sql);
    }

    @Override
    public void setColumnType(ConnectorSession session, JdbcTableHandle handle, JdbcColumnHandle column, Type type)
    {
        throw new TrinoException(NOT_SUPPORTED, "This connector does not support setting column types");
    }

    @Override
    public void dropNotNullConstraint(ConnectorSession session, JdbcTableHandle handle, JdbcColumnHandle column)
    {
        throw new TrinoException(NOT_SUPPORTED, "This connector does not support dropping a not null constraint");
    }

    @Override
    public TableStatistics getTableStatistics(ConnectorSession session, JdbcTableHandle handle)
    {
        if (!statisticsEnabled) {
            return TableStatistics.empty();
        }
        if (!handle.isNamedRelation()) {
            return TableStatistics.empty();
        }
        try {
            return readTableStatistics(session, handle);
        }
        catch (SQLException | RuntimeException e) {
            throwIfInstanceOf(e, TrinoException.class);
            throw new TrinoException(JDBC_ERROR, "Failed fetching statistics for table: " + handle, e);
        }
    }

    private TableStatistics readTableStatistics(ConnectorSession session, JdbcTableHandle table)
            throws SQLException
    {
        checkArgument(table.isNamedRelation(), "Relation is not a table: %s", table);

        RemoteTableName remoteTableName = table.getRequiredNamedRelation().getRemoteTableName();
        if (remoteTableName.getSchemaName().isEmpty()) {
            return TableStatistics.empty();
        }

        long rowCount;
        Map<String, ColumnStatisticsResult> columnStatistics;
        try (Connection connection = connectionFactory.openConnection(session)) {
            Optional<TableRowCount> resolved = resolveTableRowCount(
                    connection,
                    new OracleObjectName(remoteTableName.getSchemaName().get(), remoteTableName.getTableName()));
            if (resolved.isEmpty() || resolved.orElseThrow().rowCount().isEmpty()) {
                return TableStatistics.empty();
            }

            rowCount = resolved.orElseThrow().rowCount().orElseThrow();
            if (rowCount == 0) {
                return TableStatistics.builder()
                        .setRowCount(Estimate.of(0))
                        .build();
            }

            columnStatistics = readColumnStatistics(connection, resolved.orElseThrow().targetTable());
        }

        TableStatistics.Builder tableStatistics = TableStatistics.builder()
                .setRowCount(Estimate.of(rowCount));

        if (columnStatistics.isEmpty()) {
            return tableStatistics.build();
        }

        for (JdbcColumnHandle column : JdbcMetadata.getColumns(session, this, table)) {
            ColumnStatisticsResult result = columnStatistics.get(column.getColumnName());
            if (result == null) {
                continue;
            }

            ColumnStatistics.Builder statistics = ColumnStatistics.builder();

            Long nullsCount = result.nullsCount();
            Long distinctValuesCount = result.distinctValuesCount();
            Long averageColumnLength = result.averageColumnLength();

            boolean allNulls = nullsCount != null && nullsCount >= rowCount;

            if (nullsCount != null && nullsCount >= 0) {
                double nullsFraction = clamp((double) nullsCount / rowCount, 0.0, 1.0);
                statistics.setNullsFraction(Estimate.of(nullsFraction));
            }

            if (distinctValuesCount != null && distinctValuesCount >= 0) {
                if (allNulls) {
                    statistics.setDistinctValuesCount(Estimate.zero());
                }
                else if (distinctValuesCount > 0) {
                    long maxDistinct = rowCount;
                    if (nullsCount != null && nullsCount >= 0) {
                        maxDistinct = rowCount - nullsCount;
                    }
                    statistics.setDistinctValuesCount(Estimate.of(clamp(distinctValuesCount, 1L, maxDistinct)));
                }
                // Oracle reports NUM_DISTINCT = 0 for LOB columns, where it does not gather NDV
            }

            if (allNulls) {
                statistics.setDataSize(Estimate.zero());
            }
            else if (averageColumnLength != null && averageColumnLength >= 0) {
                statistics.setDataSize(Estimate.of((double) averageColumnLength * rowCount));
            }

            tableStatistics.setColumnStatistics(column, statistics.build());
        }

        return tableStatistics.build();
    }

    private Optional<TableRowCount> resolveTableRowCount(Connection connection, OracleObjectName initialObject)
            throws SQLException
    {
        OracleObjectName current = initialObject;
        for (int depth = 0; depth <= MAX_SYNONYM_DEPTH; depth++) {
            Optional<TableRowCount> tableRowCount = readRowCount(connection, current);
            if (tableRowCount.isPresent()) {
                return tableRowCount;
            }
            if (!synonymsEnabled || depth == MAX_SYNONYM_DEPTH) {
                return Optional.empty();
            }
            Optional<OracleObjectName> synonymTarget = resolveSynonymTarget(connection, current);
            if (synonymTarget.isEmpty()) {
                return Optional.empty();
            }
            current = synonymTarget.get();
        }
        return Optional.empty();
    }

    private static Optional<TableRowCount> readRowCount(Connection connection, OracleObjectName objectName)
            throws SQLException
    {
        String sql =
                """
                SELECT NUM_ROWS
                FROM ALL_TABLES
                WHERE OWNER = ? AND TABLE_NAME = ?
                """;
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, objectName.owner());
            statement.setString(2, objectName.name());
            try (ResultSet resultSet = statement.executeQuery()) {
                if (!resultSet.next()) {
                    return Optional.empty();
                }
                long numRows = resultSet.getLong("NUM_ROWS");
                if (resultSet.wasNull() || numRows < 0) {
                    return Optional.of(new TableRowCount(objectName, OptionalLong.empty()));
                }
                return Optional.of(new TableRowCount(objectName, OptionalLong.of(numRows)));
            }
        }
    }

    private static Optional<OracleObjectName> resolveSynonymTarget(Connection connection, OracleObjectName objectName)
            throws SQLException
    {
        String sql =
                """
                SELECT TABLE_OWNER, TABLE_NAME
                FROM ALL_SYNONYMS
                WHERE OWNER = ? AND SYNONYM_NAME = ? AND DB_LINK IS NULL
                """;
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, objectName.owner());
            statement.setString(2, objectName.name());
            try (ResultSet resultSet = statement.executeQuery()) {
                if (!resultSet.next()) {
                    return Optional.empty();
                }
                String targetOwner = resultSet.getString("TABLE_OWNER");
                String targetTable = resultSet.getString("TABLE_NAME");
                if (targetOwner == null || targetTable == null) {
                    return Optional.empty();
                }
                return Optional.of(new OracleObjectName(targetOwner, targetTable));
            }
        }
    }

    private static Map<String, ColumnStatisticsResult> readColumnStatistics(Connection connection, OracleObjectName objectName)
            throws SQLException
    {
        String sql =
                """
                SELECT COLUMN_NAME, NUM_DISTINCT, NUM_NULLS, AVG_COL_LEN
                FROM ALL_TAB_COLUMNS
                WHERE OWNER = ? AND TABLE_NAME = ?
                """;
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, objectName.owner());
            statement.setString(2, objectName.name());
            try (ResultSet resultSet = statement.executeQuery()) {
                ImmutableMap.Builder<String, ColumnStatisticsResult> columnStatistics = ImmutableMap.builder();
                while (resultSet.next()) {
                    String columnName = resultSet.getString("COLUMN_NAME");
                    columnStatistics.put(columnName, new ColumnStatisticsResult(
                            resultSet.getObject("NUM_NULLS", Long.class),
                            resultSet.getObject("NUM_DISTINCT", Long.class),
                            resultSet.getObject("AVG_COL_LEN", Long.class)));
                }
                return columnStatistics.buildOrThrow();
            }
        }
    }

    private record OracleObjectName(String owner, String name) {}

    private record TableRowCount(OracleObjectName targetTable, OptionalLong rowCount) {}

    private record ColumnStatisticsResult(Long nullsCount, Long distinctValuesCount, Long averageColumnLength) {}
}
