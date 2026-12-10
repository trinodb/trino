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
package io.trino.plugin.clickhouse;

import com.clickhouse.client.ClickHouseVersionUtils;
import com.clickhouse.data.ClickHouseColumn;
import com.clickhouse.data.ClickHouseDataType;
import com.google.common.base.Enums;
import com.google.common.base.Splitter;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.net.InetAddresses;
import com.google.common.primitives.Shorts;
import com.google.inject.Inject;
import io.airlift.slice.Slice;
import io.trino.plugin.base.aggregation.AggregateFunctionRewriter;
import io.trino.plugin.base.aggregation.AggregateFunctionRule;
import io.trino.plugin.base.expression.ConnectorExpressionRewriter;
import io.trino.plugin.base.expression.ConnectorExpressionRule.RewriteContext;
import io.trino.plugin.base.mapping.IdentifierMapping;
import io.trino.plugin.clickhouse.expression.RewriteLike;
import io.trino.plugin.clickhouse.expression.RewriteStringComparison;
import io.trino.plugin.clickhouse.expression.RewriteStringIn;
import io.trino.plugin.jdbc.BaseJdbcClient;
import io.trino.plugin.jdbc.BaseJdbcConfig;
import io.trino.plugin.jdbc.ColumnMapping;
import io.trino.plugin.jdbc.ConnectionFactory;
import io.trino.plugin.jdbc.JdbcColumnHandle;
import io.trino.plugin.jdbc.JdbcExpression;
import io.trino.plugin.jdbc.JdbcSortItem;
import io.trino.plugin.jdbc.JdbcTableHandle;
import io.trino.plugin.jdbc.JdbcTypeHandle;
import io.trino.plugin.jdbc.LongReadFunction;
import io.trino.plugin.jdbc.LongWriteFunction;
import io.trino.plugin.jdbc.ObjectReadFunction;
import io.trino.plugin.jdbc.ObjectWriteFunction;
import io.trino.plugin.jdbc.QueryBuilder;
import io.trino.plugin.jdbc.RemoteTableName;
import io.trino.plugin.jdbc.SliceReadFunction;
import io.trino.plugin.jdbc.SliceWriteFunction;
import io.trino.plugin.jdbc.WriteMapping;
import io.trino.plugin.jdbc.aggregation.ImplementAvgFloatingPoint;
import io.trino.plugin.jdbc.aggregation.ImplementCorr;
import io.trino.plugin.jdbc.aggregation.ImplementCount;
import io.trino.plugin.jdbc.aggregation.ImplementCountAll;
import io.trino.plugin.jdbc.aggregation.ImplementCountDistinct;
import io.trino.plugin.jdbc.aggregation.ImplementCovariancePop;
import io.trino.plugin.jdbc.aggregation.ImplementCovarianceSamp;
import io.trino.plugin.jdbc.aggregation.ImplementMinMax;
import io.trino.plugin.jdbc.aggregation.ImplementSum;
import io.trino.plugin.jdbc.expression.JdbcConnectorExpressionRewriterBuilder;
import io.trino.plugin.jdbc.expression.ParameterizedExpression;
import io.trino.plugin.jdbc.logging.RemoteQueryModifier;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.connector.AggregateFunction;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ColumnPosition;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorTableMetadata;
import io.trino.spi.expression.ConnectorExpression;
import io.trino.spi.expression.Variable;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.CharType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Decimals;
import io.trino.spi.type.Int128;
import io.trino.spi.type.NumberType;
import io.trino.spi.type.StandardTypes;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeDescriptor;
import io.trino.spi.type.TypeManager;
import io.trino.spi.type.VarbinaryType;
import io.trino.spi.type.VarcharType;
import jakarta.annotation.Nullable;

import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.MathContext;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.sql.Array;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.Date;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.TimeZone;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.stream.Collectors;

import static com.clickhouse.data.ClickHouseUtils.escape;
import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Strings.emptyToNull;
import static com.google.common.base.Strings.isNullOrEmpty;
import static com.google.common.base.Verify.verify;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.airlift.slice.Slices.utf8Slice;
import static io.airlift.slice.Slices.wrappedBuffer;
import static io.trino.plugin.clickhouse.ClickHouseSessionProperties.isMapStringAsVarchar;
import static io.trino.plugin.clickhouse.ClickHouseTableProperties.DEFAULT_TABLE_ENGINE;
import static io.trino.plugin.clickhouse.ClickHouseTableProperties.ENGINE_PROPERTY;
import static io.trino.plugin.clickhouse.ClickHouseTableProperties.ORDER_BY_PROPERTY;
import static io.trino.plugin.clickhouse.ClickHouseTableProperties.PARTITION_BY_PROPERTY;
import static io.trino.plugin.clickhouse.ClickHouseTableProperties.PRIMARY_KEY_PROPERTY;
import static io.trino.plugin.clickhouse.ClickHouseTableProperties.SAMPLE_BY_PROPERTY;
import static io.trino.plugin.clickhouse.TrinoToClickHouseWriteChecker.DATETIME;
import static io.trino.plugin.clickhouse.TrinoToClickHouseWriteChecker.UINT16;
import static io.trino.plugin.clickhouse.TrinoToClickHouseWriteChecker.UINT32;
import static io.trino.plugin.clickhouse.TrinoToClickHouseWriteChecker.UINT64;
import static io.trino.plugin.clickhouse.TrinoToClickHouseWriteChecker.UINT8;
import static io.trino.plugin.jdbc.DecimalSessionSessionProperties.getDecimalDefaultScale;
import static io.trino.plugin.jdbc.DecimalSessionSessionProperties.getDecimalRounding;
import static io.trino.plugin.jdbc.DecimalSessionSessionProperties.getDecimalRoundingMode;
import static io.trino.plugin.jdbc.JdbcErrorCode.JDBC_ERROR;
import static io.trino.plugin.jdbc.PredicatePushdownController.DISABLE_PUSHDOWN;
import static io.trino.plugin.jdbc.PredicatePushdownController.FLOATING_POINT_PUSHDOWN;
import static io.trino.plugin.jdbc.PredicatePushdownController.FULL_PUSHDOWN;
import static io.trino.plugin.jdbc.StandardColumnMappings.bigintColumnMapping;
import static io.trino.plugin.jdbc.StandardColumnMappings.bigintWriteFunction;
import static io.trino.plugin.jdbc.StandardColumnMappings.booleanColumnMapping;
import static io.trino.plugin.jdbc.StandardColumnMappings.booleanWriteFunction;
import static io.trino.plugin.jdbc.StandardColumnMappings.dateReadFunctionUsingLocalDate;
import static io.trino.plugin.jdbc.StandardColumnMappings.decimalColumnMapping;
import static io.trino.plugin.jdbc.StandardColumnMappings.doubleColumnMapping;
import static io.trino.plugin.jdbc.StandardColumnMappings.doubleWriteFunction;
import static io.trino.plugin.jdbc.StandardColumnMappings.integerColumnMapping;
import static io.trino.plugin.jdbc.StandardColumnMappings.integerWriteFunction;
import static io.trino.plugin.jdbc.StandardColumnMappings.longDecimalReadFunction;
import static io.trino.plugin.jdbc.StandardColumnMappings.longDecimalWriteFunction;
import static io.trino.plugin.jdbc.StandardColumnMappings.numberReadFunction;
import static io.trino.plugin.jdbc.StandardColumnMappings.numberWriteFunction;
import static io.trino.plugin.jdbc.StandardColumnMappings.realWriteFunction;
import static io.trino.plugin.jdbc.StandardColumnMappings.shortDecimalWriteFunction;
import static io.trino.plugin.jdbc.StandardColumnMappings.smallintColumnMapping;
import static io.trino.plugin.jdbc.StandardColumnMappings.smallintWriteFunction;
import static io.trino.plugin.jdbc.StandardColumnMappings.timestampColumnMapping;
import static io.trino.plugin.jdbc.StandardColumnMappings.tinyintColumnMapping;
import static io.trino.plugin.jdbc.StandardColumnMappings.tinyintWriteFunction;
import static io.trino.plugin.jdbc.StandardColumnMappings.toTrinoTimestamp;
import static io.trino.plugin.jdbc.StandardColumnMappings.varbinaryColumnMapping;
import static io.trino.plugin.jdbc.StandardColumnMappings.varbinaryWriteFunction;
import static io.trino.plugin.jdbc.StandardColumnMappings.varcharReadFunction;
import static io.trino.plugin.jdbc.StandardColumnMappings.varcharWriteFunction;
import static io.trino.plugin.jdbc.TypeHandlingJdbcSessionProperties.getUnsupportedTypeHandling;
import static io.trino.plugin.jdbc.UnsupportedTypeHandling.CONVERT_TO_VARCHAR;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.StandardErrorCode.SCHEMA_NOT_EMPTY;
import static io.trino.spi.connector.ConnectorMetadata.MODIFYING_ROWS_MESSAGE;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DateTimeEncoding.packDateTimeWithZone;
import static io.trino.spi.type.DateTimeEncoding.unpackMillisUtc;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TimestampType.TIMESTAMP_MILLIS;
import static io.trino.spi.type.TimestampType.TIMESTAMP_SECONDS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_SECONDS;
import static io.trino.spi.type.Timestamps.MICROSECONDS_PER_SECOND;
import static io.trino.spi.type.Timestamps.NANOSECONDS_PER_MICROSECOND;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.UuidType.javaUuidToTrinoUuid;
import static io.trino.spi.type.UuidType.trinoUuidToJavaUuid;
import static io.trino.spi.type.VarcharType.createUnboundedVarcharType;
import static java.lang.Float.floatToRawIntBits;
import static java.lang.Float.intBitsToFloat;
import static java.lang.Math.floorDiv;
import static java.lang.Math.floorMod;
import static java.lang.Math.max;
import static java.lang.Math.toIntExact;
import static java.lang.String.format;
import static java.lang.String.join;
import static java.lang.System.arraycopy;
import static java.math.RoundingMode.UNNECESSARY;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.time.ZoneOffset.UTC;
import static java.time.temporal.ChronoField.NANO_OF_SECOND;
import static java.util.Locale.ENGLISH;
import static java.util.Objects.requireNonNull;
import static java.util.stream.Collectors.joining;

public class ClickHouseClient
        extends BaseJdbcClient
{
    private static final Splitter TABLE_PROPERTY_SPLITTER = Splitter.on(',').omitEmptyStrings().trimResults();

    private static final DecimalType UINT64_TYPE = createDecimalType(20, 0);

    // An empty character means that the table doesn't have a comment in ClickHouse
    private static final String NO_COMMENT = "";

    private static final DateTimeFormatter TIMESTAMP_LITERAL_FORMATTER = new DateTimeFormatterBuilder()
            .appendPattern("uuuu-MM-dd HH:mm:ss")
            .appendFraction(NANO_OF_SECOND, 0, 9, true)
            .toFormatter();

    public static final int DEFAULT_DOMAIN_COMPACTION_THRESHOLD = 1_000;

    // ClickHouse has no documented nesting depth limit; this is a Trino-side safety guard to prevent unbounded recursion
    private static final int MAX_ARRAY_NESTING_DEPTH = 10;

    private final ConnectorExpressionRewriter<ParameterizedExpression> connectorExpressionRewriter;
    private final AggregateFunctionRewriter<JdbcExpression, ?> aggregateFunctionRewriter;
    private final Optional<String> clusterName;
    private final Type uuidType;
    private final Type ipAddressType;
    private final AtomicReference<ClickHouseVersionUtils> clickHouseVersion = new AtomicReference<>();

    @Inject
    public ClickHouseClient(
            BaseJdbcConfig config,
            ClickHouseConfig clickHouseConfig,
            ConnectionFactory connectionFactory,
            QueryBuilder queryBuilder,
            TypeManager typeManager,
            IdentifierMapping identifierMapping,
            RemoteQueryModifier queryModifier)
    {
        super("\"", connectionFactory, queryBuilder, config.getJdbcTypesMappedToVarchar(), identifierMapping, queryModifier, false);
        clusterName = clickHouseConfig.getClusterName();
        this.uuidType = typeManager.getType(new TypeDescriptor(StandardTypes.UUID));
        this.ipAddressType = typeManager.getType(new TypeDescriptor(StandardTypes.IPADDRESS));
        JdbcTypeHandle bigintTypeHandle = new JdbcTypeHandle(Types.BIGINT, Optional.of("bigint"), Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty());
        this.connectorExpressionRewriter = JdbcConnectorExpressionRewriterBuilder.newBuilder()
                .addStandardRules(this::quoted)
                .add(new RewriteStringComparison())
                .add(new RewriteStringIn())
                .add(new RewriteLike())
                .map("$not($is_null(value))").to("value IS NOT NULL")
                .map("$not(value: boolean)").to("NOT value")
                .map("$is_null(value)").to("value IS NULL")
                .build();
        this.aggregateFunctionRewriter = new AggregateFunctionRewriter<>(
                this.connectorExpressionRewriter,
                ImmutableSet.<AggregateFunctionRule<JdbcExpression, ParameterizedExpression>>builder()
                        .add(new ImplementCountAll(bigintTypeHandle))
                        .add(new ImplementCount(bigintTypeHandle))
                        .add(new ImplementCountDistinct(bigintTypeHandle, true))
                        .add(new ImplementMinMax(true))
                        .add(new ImplementSum(ClickHouseClient::toTypeHandle))
                        .add(new ImplementAvgFloatingPoint())
                        .add(new ImplementAvgBigint())
                        .add(new ImplementCorr())
                        .add(new ImplementCovarianceSamp())
                        .add(new ImplementCovariancePop())
                        .build());
    }

    @Override
    public Optional<JdbcExpression> implementAggregation(ConnectorSession session, AggregateFunction aggregate, Map<String, ColumnHandle> assignments)
    {
        // TODO support complex ConnectorExpressions
        return aggregateFunctionRewriter.rewrite(session, aggregate, assignments);
    }

    @Override
    public Optional<ParameterizedExpression> convertPredicate(ConnectorSession session, ConnectorExpression expression, Map<String, ColumnHandle> assignments)
    {
        return connectorExpressionRewriter.rewrite(session, expression, assignments);
    }

    @Override
    public boolean supportsTopN(ConnectorSession session, JdbcTableHandle handle, List<JdbcSortItem> sortOrder)
    {
        return true;
    }

    @Override
    protected Optional<TopNFunction> topNFunction()
    {
        return Optional.of((query, sortItems, limit) -> {
            String orderBy = sortItems.stream()
                    .map(sortItem -> {
                        String ordering = sortItem.sortOrder().isAscending() ? "ASC" : "DESC";
                        String nullsHandling = sortItem.sortOrder().isNullsFirst() ? "NULLS FIRST" : "NULLS LAST";
                        return format("%s %s %s", quoted(sortItem.column().getColumnName()), ordering, nullsHandling);
                    })
                    .collect(joining(", "));
            return format("%s ORDER BY %s LIMIT %d", query, orderBy, limit);
        });
    }

    @Override
    public boolean isTopNGuaranteed(ConnectorSession session)
    {
        return true;
    }

    @Override
    public ResultSet getTables(Connection connection, Optional<String> schemaName, Optional<String> tableName)
            throws SQLException
    {
        DatabaseMetaData metadata = connection.getMetaData();
        return metadata.getTables(
                null,
                escapeObjectNameForMetadataQuery(schemaName, metadata.getSearchStringEscape()).orElse(null),
                escapeObjectNameForMetadataQuery(tableName, metadata.getSearchStringEscape()).orElse(null),
                getTableTypes().map(types -> types.toArray(String[]::new)).orElse(null));
    }

    private static Optional<JdbcTypeHandle> toTypeHandle(DecimalType decimalType)
    {
        return Optional.of(new JdbcTypeHandle(Types.DECIMAL, Optional.of("Decimal"), Optional.of(decimalType.getPrecision()), Optional.of(decimalType.getScale()), Optional.empty(), Optional.empty()));
    }

    @Override
    protected String quoted(@Nullable String catalog, @Nullable String schema, String table)
    {
        StringBuilder sb = new StringBuilder();
        if (!isNullOrEmpty(schema)) {
            sb.append(quoted(schema)).append(".");
        }
        else if (!isNullOrEmpty(catalog)) {
            sb.append(quoted(catalog)).append(".");
        }
        sb.append(quoted(table));
        return sb.toString();
    }

    @Override
    protected void copyTableSchema(ConnectorSession session, Connection connection, String catalogName, String schemaName, String tableName, String newTableName, List<String> columnNames)
    {
        // `CREATE TABLE tbl AS tbl2` copies the source table's engine. For a Distributed source that makes the
        // temporary table point at the same underlying tables, so the staged rows are already visible in the target
        // and are inserted a second time, duplicating every row. A replicated MergeTree source fails instead, because
        // the temporary table reuses the source's replica identity (REPLICA_IS_ALREADY_EXIST). Create the temporary
        // table with an explicit engine so that it is independent of the source, which is all that staging requires.
        String sql = format(
                "CREATE TABLE %s%s ENGINE = %s AS SELECT %s FROM %s WHERE 0 = 1",
                quoted(null, schemaName, newTableName),
                onClusterClause(),
                DEFAULT_TABLE_ENGINE.getEngineType(),
                columnNames.stream()
                        .map(this::quoted)
                        .collect(joining(", ")),
                quoted(null, schemaName, tableName));
        try {
            execute(session, connection, sql);
        }
        catch (SQLException e) {
            throw new TrinoException(JDBC_ERROR, e);
        }
    }

    @Override
    protected void dropTable(ConnectorSession session, RemoteTableName remoteTableName, boolean temporaryTable)
    {
        execute(session, "DROP TABLE " + quoted(remoteTableName) + onClusterClause());
    }

    @Override
    public Collection<String> listSchemas(Connection connection)
    {
        try (ResultSet resultSet = connection.getMetaData().getSchemas()) {
            ImmutableSet.Builder<String> schemaNames = ImmutableSet.builder();
            while (resultSet.next()) {
                String schemaName = resultSet.getString("TABLE_SCHEM");
                // skip internal schemas
                if (filterRemoteSchema(schemaName)) {
                    schemaNames.add(schemaName);
                }
            }
            return schemaNames.build();
        }
        catch (SQLException e) {
            throw new TrinoException(JDBC_ERROR, e);
        }
    }

    @Override
    public Optional<String> getTableComment(ResultSet resultSet)
            throws SQLException
    {
        // Empty remarks means that the table doesn't have a comment in ClickHouse
        return Optional.ofNullable(emptyToNull(resultSet.getString("REMARKS")));
    }

    @Override
    protected List<String> createTableSqls(RemoteTableName remoteTableName, List<String> columns, ConnectorTableMetadata tableMetadata)
    {
        ImmutableList.Builder<String> tableOptions = ImmutableList.builder();
        Map<String, Object> tableProperties = tableMetadata.getProperties();
        ClickHouseEngineType engine = ClickHouseTableProperties.getEngine(tableProperties);
        tableOptions.add("ENGINE = " + engine.getEngineType());
        if (engine == ClickHouseEngineType.MERGETREE && formatProperty(ClickHouseTableProperties.getOrderBy(tableProperties)).isEmpty()) {
            // https://clickhouse.com/docs/en/engines/table-engines/mergetree-family/mergetree#order_by
            tableOptions.add("ORDER BY tuple()");
        }
        formatProperty(ClickHouseTableProperties.getOrderBy(tableProperties)).ifPresent(value -> tableOptions.add("ORDER BY " + value));
        formatProperty(ClickHouseTableProperties.getPrimaryKey(tableProperties)).ifPresent(value -> tableOptions.add("PRIMARY KEY " + value));
        formatProperty(ClickHouseTableProperties.getPartitionBy(tableProperties)).ifPresent(value -> tableOptions.add("PARTITION BY " + value));
        ClickHouseTableProperties.getSampleBy(tableProperties).ifPresent(value -> tableOptions.add("SAMPLE BY " + quoted(value)));
        tableMetadata.getComment().ifPresent(comment -> tableOptions.add(format("COMMENT %s", clickhouseVarcharLiteral(comment))));

        return ImmutableList.of(format("CREATE TABLE %s%s (%s) %s", quoted(remoteTableName), onClusterClause(), join(", ", columns), join(" ", tableOptions.build())));
    }

    @Override
    public Map<String, Object> getTableProperties(ConnectorSession session, JdbcTableHandle tableHandle)
    {
        try (Connection connection = connectionFactory.openConnection(session);
                PreparedStatement statement = connection.prepareStatement("" +
                        "SELECT engine, sorting_key, partition_key, primary_key, sampling_key " +
                        "FROM system.tables " +
                        "WHERE database = ? AND name = ?")) {
            statement.setString(1, tableHandle.asPlainTable().getRemoteTableName().getSchemaName().orElse(null));
            statement.setString(2, tableHandle.asPlainTable().getRemoteTableName().getTableName());

            try (ResultSet resultSet = statement.executeQuery()) {
                ImmutableMap.Builder<String, Object> properties = ImmutableMap.builder();
                while (resultSet.next()) {
                    String engine = resultSet.getString("engine");
                    if (!isNullOrEmpty(engine)) {
                        // Don't throw an exception because many table engines aren't supported in ClickHouseEngineType
                        Optional<ClickHouseEngineType> engineType = Enums.getIfPresent(ClickHouseEngineType.class, engine.toUpperCase(ENGLISH)).toJavaUtil();
                        engineType.ifPresent(type -> properties.put(ENGINE_PROPERTY, type));
                    }
                    String sortingKey = resultSet.getString("sorting_key");
                    if (!isNullOrEmpty(sortingKey)) {
                        properties.put(ORDER_BY_PROPERTY, TABLE_PROPERTY_SPLITTER.splitToList(sortingKey));
                    }
                    String partitionKey = resultSet.getString("partition_key");
                    if (!isNullOrEmpty(partitionKey)) {
                        properties.put(PARTITION_BY_PROPERTY, TABLE_PROPERTY_SPLITTER.splitToList(partitionKey));
                    }
                    String primaryKey = resultSet.getString("primary_key");
                    if (!isNullOrEmpty(primaryKey)) {
                        properties.put(PRIMARY_KEY_PROPERTY, TABLE_PROPERTY_SPLITTER.splitToList(primaryKey));
                    }
                    String samplingKey = resultSet.getString("sampling_key");
                    if (!isNullOrEmpty(samplingKey)) {
                        properties.put(SAMPLE_BY_PROPERTY, samplingKey);
                    }
                }
                return properties.buildOrThrow();
            }
        }
        catch (SQLException e) {
            throw new TrinoException(JDBC_ERROR, e);
        }
    }

    @Override
    public void setTableProperties(ConnectorSession session, JdbcTableHandle handle, Map<String, Optional<Object>> nullableProperties)
    {
        // TODO: Support other table properties
        checkArgument(nullableProperties.size() == 1 && nullableProperties.containsKey(SAMPLE_BY_PROPERTY), "Only support setting 'sample_by' property");
        // TODO: Support sampling key removal when we support a newer version of ClickHouse. See https://github.com/ClickHouse/ClickHouse/pull/30180.
        checkArgument(nullableProperties.values().stream().noneMatch(Optional::isEmpty), "Setting a property to null is not supported");

        Map<String, Object> properties = nullableProperties.entrySet().stream()
                .filter(entry -> entry.getValue().isPresent())
                .collect(toImmutableMap(Entry::getKey, entry -> entry.getValue().orElseThrow()));

        ImmutableList.Builder<String> tableOptions = ImmutableList.builder();
        ClickHouseTableProperties.getSampleBy(properties).ifPresent(value -> tableOptions.add("SAMPLE BY " + quoted(value)));

        try (Connection connection = connectionFactory.openConnection(session)) {
            String sql = format(
                    "ALTER TABLE %s%s MODIFY %s",
                    quoted(handle.asPlainTable().getRemoteTableName()),
                    onClusterClause(),
                    join(" ", tableOptions.build()));
            execute(session, connection, sql);
        }
        catch (SQLException e) {
            throw new TrinoException(JDBC_ERROR, e);
        }
    }

    @Override
    protected String getColumnDefinitionSql(ConnectorSession session, ColumnMetadata column, String columnName)
    {
        StringBuilder sb = new StringBuilder()
                .append(quoted(columnName))
                .append(" ");
        if (column.isNullable() && !(column.getType() instanceof ArrayType)) {
            // ClickHouse does not support Nullable(Array(T)); use Array(Nullable(T)) instead
            sb.append("Nullable(").append(toWriteMapping(session, column.getType()).getDataType()).append(")");
        }
        else {
            // By default, the clickhouse column is not allowed to be null
            sb.append(toWriteMapping(session, column.getType()).getDataType());
        }
        column.getComment().ifPresent(comment -> sb.append(format(" COMMENT %s", clickhouseVarcharLiteral(comment))));
        return sb.toString();
    }

    @Override
    protected void createSchema(ConnectorSession session, Connection connection, String remoteSchemaName)
            throws SQLException
    {
        execute(session, connection, "CREATE DATABASE " + quoted(remoteSchemaName) + onClusterClause());
    }

    @Override
    protected void dropSchema(ConnectorSession session, Connection connection, String remoteSchemaName, boolean cascade)
            throws SQLException
    {
        // ClickHouse always deletes all tables inside the database https://clickhouse.com/docs/en/sql-reference/statements/drop
        if (!cascade) {
            try (ResultSet tables = getTables(connection, Optional.of(remoteSchemaName), Optional.empty())) {
                if (tables.next()) {
                    throw new TrinoException(SCHEMA_NOT_EMPTY, "Cannot drop non-empty schema '%s'".formatted(remoteSchemaName));
                }
            }
        }
        execute(session, connection, "DROP DATABASE " + quoted(remoteSchemaName) + onClusterClause());
    }

    @Override
    protected void renameSchema(ConnectorSession session, Connection connection, String remoteSchemaName, String newRemoteSchemaName)
            throws SQLException
    {
        execute(session, connection, "RENAME DATABASE " + quoted(remoteSchemaName) + " TO " + quoted(newRemoteSchemaName) + onClusterClause());
    }

    @Override
    public void addColumn(ConnectorSession session, JdbcTableHandle handle, ColumnMetadata column, ColumnPosition position)
    {
        switch (position) {
            case ColumnPosition.First _ -> throw new TrinoException(NOT_SUPPORTED, "This connector does not support adding columns with FIRST clause");
            case ColumnPosition.After _ -> throw new TrinoException(NOT_SUPPORTED, "This connector does not support adding columns with AFTER clause");
            case ColumnPosition.Last _ -> addColumn(session, handle.asPlainTable().getRemoteTableName(), column);
        }
    }

    private void addColumn(ConnectorSession session, RemoteTableName table, ColumnMetadata column)
    {
        try (Connection connection = connectionFactory.openConnection(session)) {
            String remoteColumnName = getIdentifierMapping().toRemoteColumnName(getRemoteIdentifiers(connection), column.getName());
            String sql = format(
                    "ALTER TABLE %s%s ADD COLUMN %s",
                    quoted(table),
                    onClusterClause(),
                    getColumnDefinitionSql(session, column, remoteColumnName));
            execute(session, connection, sql);
        }
        catch (SQLException e) {
            throw new TrinoException(JDBC_ERROR, e);
        }
    }

    @Override
    protected void renameColumn(ConnectorSession session, Connection connection, RemoteTableName remoteTableName, String remoteColumnName, String newRemoteColumnName)
            throws SQLException
    {
        execute(session, connection, format(
                "ALTER TABLE %s%s RENAME COLUMN %s TO %s",
                quoted(remoteTableName),
                onClusterClause(),
                quoted(remoteColumnName),
                quoted(newRemoteColumnName)));
    }

    @Override
    public void dropColumn(ConnectorSession session, JdbcTableHandle handle, JdbcColumnHandle column)
    {
        verify(handle.getAuthorization().isEmpty(), "Unexpected authorization is required for table: %s", handle);
        try (Connection connection = connectionFactory.openConnection(session)) {
            verify(connection.getAutoCommit());
            String remoteColumnName = getIdentifierMapping().toRemoteColumnName(getRemoteIdentifiers(connection), column.getColumnName());
            String sql = format(
                    "ALTER TABLE %s%s DROP COLUMN %s",
                    quoted(handle.asPlainTable().getRemoteTableName()),
                    onClusterClause(),
                    quoted(remoteColumnName));
            execute(session, connection, sql);
        }
        catch (SQLException e) {
            throw new TrinoException(JDBC_ERROR, e);
        }
    }

    @Override
    public void setTableComment(ConnectorSession session, JdbcTableHandle handle, Optional<String> comment)
    {
        String sql = format(
                "ALTER TABLE %s%s MODIFY COMMENT %s",
                quoted(handle.asPlainTable().getRemoteTableName()),
                onClusterClause(),
                clickhouseVarcharLiteral(comment.orElse(NO_COMMENT)));
        execute(session, sql);
    }

    @Override
    public void setColumnComment(ConnectorSession session, JdbcTableHandle handle, JdbcColumnHandle column, Optional<String> comment)
    {
        String sql = format(
                "ALTER TABLE %s%s COMMENT COLUMN %s %s",
                quoted(handle.asPlainTable().getRemoteTableName()),
                onClusterClause(),
                quoted(column.getColumnName()),
                clickhouseVarcharLiteral(comment.orElse("")));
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

    private static String clickhouseVarcharLiteral(String value)
    {
        requireNonNull(value, "value is null");
        return "'" + escape(value, '\'') + "'";
    }

    @Override
    protected Optional<List<String>> getTableTypes()
    {
        return Optional.empty();
    }

    @Override
    protected void renameTable(ConnectorSession session, Connection connection, String catalogName, String remoteSchemaName, String remoteTableName, String newRemoteSchemaName, String newRemoteTableName)
            throws SQLException
    {
        execute(session, connection, format(
                "RENAME TABLE %s TO %s%s",
                quoted(catalogName, remoteSchemaName, remoteTableName),
                quoted(catalogName, newRemoteSchemaName, newRemoteTableName),
                onClusterClause()));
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
    public OptionalLong delete(ConnectorSession session, JdbcTableHandle handle)
    {
        // ClickHouse does not support DELETE syntax, but is using custom: ALTER TABLE [db.]table [ON CLUSTER cluster] DELETE WHERE filter_expr
        throw new TrinoException(NOT_SUPPORTED, MODIFYING_ROWS_MESSAGE);
    }

    @Override
    public OptionalLong update(ConnectorSession session, JdbcTableHandle handle)
    {
        throw new TrinoException(NOT_SUPPORTED, MODIFYING_ROWS_MESSAGE);
    }

    @Override
    public Optional<ColumnMapping> toColumnMapping(ConnectorSession session, Connection connection, JdbcTypeHandle typeHandle)
    {
        String jdbcTypeName = typeHandle.jdbcTypeName()
                .orElseThrow(() -> new TrinoException(JDBC_ERROR, "Type name is missing: " + typeHandle));

        ClickHouseColumn column = ClickHouseColumn.of("", jdbcTypeName);
        ClickHouseDataType columnDataType = column.getDataType();

        Optional<ColumnMapping> mapping = getForcedMappingToVarchar(typeHandle);
        if (mapping.isPresent()) {
            if (columnDataType == ClickHouseDataType.FixedString) {
                // ResultSet#getString trims the FixedString '\0' padding since driver 0.11.3, so read the bytes to keep it
                ColumnMapping forcedMapping = mapping.get();
                return Optional.of(ColumnMapping.sliceMapping(
                        createUnboundedVarcharType(),
                        fixedStringReadFunction(),
                        (SliceWriteFunction) forcedMapping.getWriteFunction(),
                        forcedMapping.getPredicatePushdownController()));
            }
            return mapping;
        }

        ClickHouseVersionUtils version = getClickHouseServerVersion(session);
        Optional<ColumnMapping> clickHouseDataTypeMapping = switch (columnDataType) {
            case Bool -> Optional.of(booleanColumnMapping());
            case UInt8 -> Optional.of(ColumnMapping.longMapping(SMALLINT, ResultSet::getShort, uInt8WriteFunction(getClickHouseServerVersion(session))));
            case UInt16 -> Optional.of(ColumnMapping.longMapping(INTEGER, ResultSet::getInt, uInt16WriteFunction(getClickHouseServerVersion(session))));
            case UInt32 -> Optional.of(ColumnMapping.longMapping(BIGINT, ResultSet::getLong, uInt32WriteFunction(getClickHouseServerVersion(session))));
            case UInt64 -> Optional.of(ColumnMapping.objectMapping(
                    UINT64_TYPE,
                    longDecimalReadFunction(UINT64_TYPE, UNNECESSARY),
                    uInt64WriteFunction(getClickHouseServerVersion(session))));
            case IPv4, IPv6 -> Optional.of(ipAddressColumnMapping(column.getOriginalTypeName()));
            case Enum8, Enum16 -> Optional.of(ColumnMapping.sliceMapping(
                    createUnboundedVarcharType(),
                    varcharReadFunction(createUnboundedVarcharType()),
                    varcharWriteFunction(),
                    // TODO (https://github.com/trinodb/trino/issues/7100) Currently pushdown would not work and may require a custom bind expression
                    DISABLE_PUSHDOWN));
            case FixedString, String -> {
                if (isMapStringAsVarchar(session)) {
                    yield Optional.of(ColumnMapping.sliceMapping(
                            createUnboundedVarcharType(),
                            columnDataType == ClickHouseDataType.FixedString ? fixedStringReadFunction() : varcharReadFunction(createUnboundedVarcharType()),
                            varcharWriteFunction(),
                            FULL_PUSHDOWN));
                }
                yield Optional.of(varbinaryColumnMapping());
            }
            case UUID -> Optional.of(uuidColumnMapping());
            default -> Optional.empty();
        };
        if (clickHouseDataTypeMapping.isPresent()) {
            return clickHouseDataTypeMapping;
        }

        return switch (typeHandle.jdbcType()) {
            case Types.TINYINT -> Optional.of(tinyintColumnMapping());
            case Types.SMALLINT -> Optional.of(smallintColumnMapping());
            case Types.INTEGER -> Optional.of(integerColumnMapping());
            case Types.BIGINT -> Optional.of(bigintColumnMapping());
            case Types.FLOAT, Types.REAL -> Optional.of(ColumnMapping.longMapping(
                    REAL,
                    (resultSet, columnIndex) -> floatToRawIntBits(resultSet.getFloat(columnIndex)),
                    realWriteFunction(),
                    DISABLE_PUSHDOWN));
            case Types.DOUBLE -> Optional.of(doubleColumnMapping(FLOATING_POINT_PUSHDOWN));
            case Types.DECIMAL -> {
                int decimalDigits = typeHandle.decimalDigits().orElse(0);
                int precision = typeHandle.requiredColumnSize();
                if (precision <= Decimals.MAX_PRECISION) {
                    yield Optional.of(ColumnMapping.mapping(
                            createDecimalType(precision, max(decimalDigits, 0)),
                            decimalColumnMapping(createDecimalType(precision, max(decimalDigits, 0))).getReadFunction(),
                            decimalColumnMapping(createDecimalType(precision, max(decimalDigits, 0))).getWriteFunction(),
                            // TODO (https://github.com/trinodb/trino/issues/7100) fix, enable and test decimal pushdown
                            DISABLE_PUSHDOWN));
                }
                switch (getDecimalRounding(session)) {
                    case MAP_TO_NUMBER -> {
                        yield Optional.of(numberColumnMapping());
                    }
                    case STRICT -> {
                        // skipped (unhandled type)
                    }
                    case ALLOW_OVERFLOW -> {
                        int scale = Math.min(max(decimalDigits, 0), getDecimalDefaultScale(session));
                        yield Optional.of(ColumnMapping.mapping(
                                createDecimalType(Decimals.MAX_PRECISION, scale),
                                decimalColumnMapping(createDecimalType(Decimals.MAX_PRECISION, scale), getDecimalRoundingMode(session)).getReadFunction(),
                                decimalColumnMapping(createDecimalType(Decimals.MAX_PRECISION, scale), getDecimalRoundingMode(session)).getWriteFunction(),
                                // TODO (https://github.com/trinodb/trino/issues/7100) fix, enable and test decimal pushdown
                                DISABLE_PUSHDOWN));
                    }
                }
                if (getUnsupportedTypeHandling(session) == CONVERT_TO_VARCHAR) {
                    yield mapToUnboundedVarchar(typeHandle);
                }
                yield Optional.empty();
            }
            case Types.DATE -> Optional.of(dateColumnMappingUsingLocalDate(version));
            case Types.TIMESTAMP -> {
                if (columnDataType == ClickHouseDataType.DateTime) {
                    // ClickHouse DateTime does not have sub-second precision
                    verify(typeHandle.decimalDigits().isEmpty() || typeHandle.decimalDigits().get() == 0, "Expected 0 as timestamp precision, but got %s", typeHandle.decimalDigits());
                    // The v2 JDBC driver reports DateTime('zone') as Types.TIMESTAMP rather than Types.TIMESTAMP_WITH_TIMEZONE
                    if (column.hasTimeZone()) {
                        yield Optional.of(ColumnMapping.longMapping(
                                TIMESTAMP_TZ_SECONDS,
                                shortTimestampWithTimeZoneReadFunction(),
                                shortTimestampWithTimeZoneWriteFunction(version, column.getTimeZone())));
                    }
                    yield Optional.of(ColumnMapping.longMapping(
                            TIMESTAMP_SECONDS,
                            clickHouseTimestampReadFunction(TIMESTAMP_SECONDS),
                            timestampSecondsWriteFunction(version)));
                }
                // TODO (https://github.com/trinodb/trino/issues/10537) Add support for Datetime64 type
                yield Optional.of(timestampColumnMapping(TIMESTAMP_MILLIS));
            }
            case Types.TIMESTAMP_WITH_TIMEZONE -> {
                if (columnDataType == ClickHouseDataType.DateTime) {
                    // ClickHouse DateTime does not have sub-second precision
                    verify(typeHandle.decimalDigits().isEmpty() || typeHandle.decimalDigits().get() == 0, "Expected 0 as timestamp precision, but got %s", typeHandle.decimalDigits());
                    yield Optional.of(ColumnMapping.longMapping(
                            TIMESTAMP_TZ_SECONDS,
                            shortTimestampWithTimeZoneReadFunction(),
                            shortTimestampWithTimeZoneWriteFunction(version, column.getTimeZone())));
                }
                if (getUnsupportedTypeHandling(session) == CONVERT_TO_VARCHAR) {
                    yield mapToUnboundedVarchar(typeHandle);
                }
                yield Optional.empty();
            }
            case Types.ARRAY -> {
                Optional<ColumnMapping> columnMapping = arrayToTrinoType(session, connection, typeHandle);
                if (columnMapping.isPresent()) {
                    yield columnMapping;
                }
                if (getUnsupportedTypeHandling(session) == CONVERT_TO_VARCHAR) {
                    yield mapToUnboundedVarchar(typeHandle);
                }
                yield Optional.empty();
            }
            default -> {
                if (getUnsupportedTypeHandling(session) == CONVERT_TO_VARCHAR) {
                    yield mapToUnboundedVarchar(typeHandle);
                }
                yield Optional.empty();
            }
        };
    }

    @Override
    public WriteMapping toWriteMapping(ConnectorSession session, Type type)
    {
        if (type == BOOLEAN) {
            return WriteMapping.booleanMapping("Bool", booleanWriteFunction());
        }
        if (type == TINYINT) {
            return WriteMapping.longMapping("Int8", tinyintWriteFunction());
        }
        if (type == SMALLINT) {
            return WriteMapping.longMapping("Int16", smallintWriteFunction());
        }
        if (type == INTEGER) {
            return WriteMapping.longMapping("Int32", integerWriteFunction());
        }
        if (type == BIGINT) {
            return WriteMapping.longMapping("Int64", bigintWriteFunction());
        }
        if (type == REAL) {
            return WriteMapping.longMapping("Float32", realWriteFunction());
        }
        if (type == DOUBLE) {
            return WriteMapping.doubleMapping("Float64", doubleWriteFunction());
        }
        if (type instanceof DecimalType decimalType) {
            String dataType = format("Decimal(%s, %s)", decimalType.getPrecision(), decimalType.getScale());
            if (decimalType.isShort()) {
                return WriteMapping.longMapping(dataType, shortDecimalWriteFunction(decimalType));
            }
            return WriteMapping.objectMapping(dataType, longDecimalWriteFunction(decimalType));
        }
        if (type instanceof CharType || type instanceof VarcharType) {
            // The String type replaces the types VARCHAR, BLOB, CLOB, and others from other DBMSs.
            return WriteMapping.sliceMapping("String", varcharWriteFunction());
        }
        if (type instanceof VarbinaryType) {
            // Strings of an arbitrary length. The length is not limited
            return WriteMapping.sliceMapping("String", varbinaryWriteFunction());
        }
        if (type == DATE) {
            return WriteMapping.longMapping("Date", dateWriteFunctionUsingLocalDate(getClickHouseServerVersion(session)));
        }
        if (type == TIMESTAMP_SECONDS) {
            return WriteMapping.longMapping("DateTime", timestampSecondsWriteFunction(getClickHouseServerVersion(session)));
        }
        if (type.equals(uuidType)) {
            return WriteMapping.sliceMapping("UUID", uuidWriteFunction());
        }
        if (type.equals(ipAddressType)) {
            // Required for array(ipaddress) write: toWriteMapping recurses on element types,
            // and without this mapping, writing Array(IPv6) columns would throw NOT_SUPPORTED
            return WriteMapping.sliceMapping("IPv6", ipAddressWriteFunction("IPv6"));
        }
        if (type instanceof ArrayType arrayType) {
            WriteMapping elementMapping = toWriteMapping(session, arrayType.getElementType());
            String elementDataType = elementMapping.getDataType();
            // ClickHouse does not support Nullable(Array(T)) at column level; nested array elements
            // cannot be Nullable, but scalar elements support Array(Nullable(T))
            boolean isNestedArray = arrayType.getElementType() instanceof ArrayType;
            String columnType;
            String writeElementType;
            if (isNestedArray) {
                columnType = "Array(%s)".formatted(elementDataType);
                writeElementType = elementDataType;
            }
            else {
                // Wrap scalar elements in Nullable so null values are stored correctly;
                // createArrayOf("Float64", [null]) would silently convert null to 0.0
                columnType = "Array(Nullable(%s))".formatted(elementDataType);
                writeElementType = "Nullable(%s)".formatted(elementDataType);
            }
            return WriteMapping.objectMapping(columnType, arrayWriteFunction(arrayType.getElementType(), writeElementType));
        }
        throw new TrinoException(NOT_SUPPORTED, "Unsupported column type: " + type);
    }

    private ClickHouseVersionUtils getClickHouseServerVersion(ConnectorSession session)
    {
        return clickHouseVersion.updateAndGet(current -> {
            if (current != null) {
                return current;
            }

            try (Connection connection = connectionFactory.openConnection(session);
                    PreparedStatement statement = connection.prepareStatement("SELECT version()");
                    ResultSet resultSet = statement.executeQuery()) {
                if (resultSet.next()) {
                    current = ClickHouseVersionUtils.of(resultSet.getString(1));
                }
                return current;
            }
            catch (SQLException e) {
                throw new TrinoException(JDBC_ERROR, e);
            }
        });
    }

    /**
     * format property to match ClickHouse create table statement
     *
     * @param prop property will be formatted
     * @return formatted property
     */
    private Optional<String> formatProperty(List<String> prop)
    {
        if (prop == null || prop.isEmpty()) {
            return Optional.empty();
        }
        if (prop.size() == 1) {
            // only one column
            return Optional.of(quoted(prop.get(0)));
        }
        // include more than one column
        return Optional.of(prop.stream().map(this::quoted).collect(Collectors.joining(",", "(", ")")));
    }

    private static LongWriteFunction uInt8WriteFunction(ClickHouseVersionUtils version)
    {
        return (statement, index, value) -> {
            // ClickHouse stores incorrect results when the values are out of supported range.
            UINT8.validate(version, value);
            statement.setShort(index, Shorts.checkedCast(value));
        };
    }

    private static LongWriteFunction uInt16WriteFunction(ClickHouseVersionUtils version)
    {
        return (statement, index, value) -> {
            // ClickHouse stores incorrect results when the values are out of supported range.
            UINT16.validate(version, value);
            statement.setInt(index, toIntExact(value));
        };
    }

    private static LongWriteFunction uInt32WriteFunction(ClickHouseVersionUtils version)
    {
        return (preparedStatement, parameterIndex, value) -> {
            // ClickHouse stores incorrect results when the values are out of supported range.
            UINT32.validate(version, value);
            preparedStatement.setLong(parameterIndex, value);
        };
    }

    private static ObjectWriteFunction uInt64WriteFunction(ClickHouseVersionUtils version)
    {
        return ObjectWriteFunction.of(
                Int128.class,
                (statement, index, value) -> {
                    BigInteger unscaledValue = value.toBigInteger();
                    BigDecimal bigDecimal = new BigDecimal(unscaledValue, UINT64_TYPE.getScale(), new MathContext(UINT64_TYPE.getPrecision()));
                    // ClickHouse stores incorrect results when the values are out of supported range.
                    UINT64.validate(version, bigDecimal);
                    statement.setBigDecimal(index, bigDecimal);
                });
    }

    private static ColumnMapping numberColumnMapping()
    {
        return ColumnMapping.objectMapping(
                NumberType.NUMBER,
                numberReadFunction(),
                numberWriteFunction(),
                // TODO (https://github.com/trinodb/trino/issues/7100) fix, enable and test decimal pushdown
                DISABLE_PUSHDOWN);
    }

    private static ColumnMapping dateColumnMappingUsingLocalDate(ClickHouseVersionUtils version)
    {
        return ColumnMapping.longMapping(
                DATE,
                dateReadFunctionUsingLocalDate(),
                dateWriteFunctionUsingLocalDate(version));
    }

    private static LongWriteFunction dateWriteFunctionUsingLocalDate(ClickHouseVersionUtils version)
    {
        return (statement, index, value) -> {
            LocalDate date = LocalDate.ofEpochDay(value);
            // Deny unsupported dates eagerly to prevent unexpected results. ClickHouse stores '1970-01-01' when the date is out of supported range.
            TrinoToClickHouseWriteChecker.DATE.validate(version, date);
            statement.setObject(index, date);
        };
    }

    private static LongReadFunction clickHouseTimestampReadFunction(TimestampType timestampType)
    {
        return (resultSet, columnIndex) -> toTrinoTimestamp(timestampType, resultSet.getObject(columnIndex, LocalDateTime.class));
    }

    // The driver trims trailing \0 padding from FixedString in getString, so read the raw bytes to keep the padding
    private static SliceReadFunction fixedStringReadFunction()
    {
        return (resultSet, columnIndex) -> utf8Slice(new String(resultSet.getBytes(columnIndex), UTF_8));
    }

    private static LongWriteFunction timestampSecondsWriteFunction(ClickHouseVersionUtils version)
    {
        return (statement, index, value) -> {
            long epochSecond = floorDiv(value, MICROSECONDS_PER_SECOND);
            int nanoFraction = floorMod(value, MICROSECONDS_PER_SECOND) * NANOSECONDS_PER_MICROSECOND;
            verify(nanoFraction == 0, "Nanos of second must be zero: '%s'", value);
            LocalDateTime timestamp = LocalDateTime.ofEpochSecond(epochSecond, 0, UTC);
            // ClickHouse stores incorrect results when the values are out of supported range.
            DATETIME.validate(version, timestamp);
            // Use a string because java.sql.Timestamp shifts values in the JVM zone's DST gap
            statement.setString(index, TIMESTAMP_LITERAL_FORMATTER.format(timestamp));
        };
    }

    private static LongReadFunction shortTimestampWithTimeZoneReadFunction()
    {
        return (resultSet, columnIndex) -> {
            ZonedDateTime zonedDateTime = resultSet.getObject(columnIndex, ZonedDateTime.class);
            // clickhouse-jdbc 0.10+ returns a named zone (e.g. Asia/Kathmandu); normalize to fixed offset (eg: +05:45) to match Trino's representation
            return packDateTimeWithZone(zonedDateTime.toInstant().toEpochMilli(), zonedDateTime.withFixedOffsetZone().getZone().getId());
        };
    }

    private static LongWriteFunction shortTimestampWithTimeZoneWriteFunction(ClickHouseVersionUtils version, TimeZone columnTimeZone)
    {
        return (statement, index, value) -> {
            long millisUtc = unpackMillisUtc(value);
            // Clickhouse JDBC driver inserts datetime as string value as yyyy-MM-dd HH:mm:ss and zone from the Column metadata would be used.
            Instant instant = Instant.ofEpochMilli(millisUtc);
            // ClickHouse stores incorrect results when the values are out of supported range.
            DATETIME.validate(version, instant.atZone(UTC).toLocalDateTime());
            statement.setObject(index, instant.atZone(columnTimeZone.toZoneId()));
        };
    }

    private ColumnMapping ipAddressColumnMapping(String clickhouseType)
    {
        return ColumnMapping.sliceMapping(
                ipAddressType,
                (resultSet, columnIndex) -> {
                    // copied from IpAddressOperators.castFromVarcharToIpAddress
                    byte[] address = InetAddress.ofLiteral(resultSet.getString(columnIndex)).getAddress();

                    byte[] bytes;
                    if (address.length == 4) {
                        bytes = new byte[16];
                        bytes[10] = (byte) 0xFF;
                        bytes[11] = (byte) 0xFF;
                        arraycopy(address, 0, bytes, 12, 4);
                    }
                    else if (address.length == 16) {
                        bytes = address;
                    }
                    else {
                        throw new TrinoException(GENERIC_INTERNAL_ERROR, "Invalid InetAddress length: " + address.length);
                    }

                    return wrappedBuffer(bytes);
                },
                ipAddressWriteFunction(clickhouseType));
    }

    private static SliceWriteFunction ipAddressWriteFunction(String clickhouseType)
    {
        return new SliceWriteFunction()
        {
            @Override
            public String getBindExpression()
            {
                return format("CAST(? AS %s)", clickhouseType);
            }

            @Override
            public void set(PreparedStatement statement, int index, Slice value)
                    throws SQLException
            {
                try {
                    statement.setObject(index, InetAddresses.toAddrString(InetAddress.getByAddress(value.getBytes())), Types.OTHER);
                }
                catch (UnknownHostException e) {
                    throw new UncheckedIOException(e);
                }
            }
        };
    }

    private ColumnMapping uuidColumnMapping()
    {
        return ColumnMapping.sliceMapping(
                uuidType,
                (resultSet, columnIndex) -> javaUuidToTrinoUuid((UUID) resultSet.getObject(columnIndex)),
                uuidWriteFunction());
    }

    private String onClusterClause()
    {
        return clusterName.map(name -> " ON CLUSTER " + quoted(name)).orElse("");
    }

    private static SliceWriteFunction uuidWriteFunction()
    {
        return (statement, index, value) -> statement.setObject(index, trinoUuidToJavaUuid(value), Types.OTHER);
    }

    private Optional<ColumnMapping> arrayToTrinoType(ConnectorSession session, Connection connection, JdbcTypeHandle typeHandle)
    {
        String typeName = typeHandle.jdbcTypeName()
                .orElseThrow(() -> new TrinoException(JDBC_ERROR, "Type name is missing: " + typeHandle));
        ClickHouseColumn column = ClickHouseColumn.of("", typeName);
        if (!column.isArray()) {
            return Optional.empty();
        }
        ClickHouseColumn baseColumn = column.getArrayBaseColumn();
        if (baseColumn == null) {
            return Optional.empty();
        }
        int arrayLevel = column.getArrayNestedLevel();

        JdbcTypeHandle baseElementTypeHandle = new JdbcTypeHandle(
                clickHouseDataTypeToJdbcType(baseColumn.getDataType()),
                Optional.of(baseColumn.getOriginalTypeName()),
                baseColumn.getPrecision() > 0 ? Optional.of(baseColumn.getPrecision()) : Optional.empty(),
                baseColumn.getPrecision() > 0 ? Optional.of(baseColumn.getScale()) : Optional.empty(),
                Optional.empty(),
                Optional.empty());

        Optional<ColumnMapping> baseElementMapping = toColumnMapping(session, connection, baseElementTypeHandle);
        if (baseElementMapping.isEmpty()) {
            return Optional.empty();
        }

        Type elementType = baseElementMapping.get().getType();
        // Use Nullable element type for createArrayOf so null values are stored correctly;
        // createArrayOf("Float64", null) would silently convert null to 0.0
        String elementWriteTypeName = "Nullable(" + baseColumn.getOriginalTypeName() + ")";
        ArrayType arrayType = new ArrayType(elementType);
        ColumnMapping arrayColumnMapping = arrayColumnMapping(arrayType, elementWriteTypeName);
        for (int i = 1; i < arrayLevel; i++) {
            elementWriteTypeName = "Array(" + elementWriteTypeName + ")";
            arrayType = new ArrayType(arrayType);
            arrayColumnMapping = arrayColumnMapping(arrayType, elementWriteTypeName);
        }
        return Optional.of(arrayColumnMapping);
    }

    private static int clickHouseDataTypeToJdbcType(ClickHouseDataType dataType)
    {
        return switch (dataType) {
            case Int8 -> Types.TINYINT;
            case Int16 -> Types.SMALLINT;
            case Int32 -> Types.INTEGER;
            case Int64 -> Types.BIGINT;
            case Float32 -> Types.REAL;
            case Float64 -> Types.DOUBLE;
            case Decimal, Decimal32, Decimal64, Decimal128, Decimal256 -> Types.DECIMAL;
            case Date, Date32 -> Types.DATE;
            case DateTime, DateTime32, DateTime64 -> Types.TIMESTAMP;
            // Bool, UInt*, IPv4, IPv6, Enum8/16, String, FixedString, UUID are resolved
            // by ClickHouseDataType (via jdbcTypeName) in the first switch of toColumnMapping
            default -> Types.OTHER;
        };
    }

    private ColumnMapping arrayColumnMapping(ArrayType arrayType, String baseElementJdbcTypeName)
    {
        return ColumnMapping.objectMapping(
                arrayType,
                arrayReadFunction(arrayType.getElementType()),
                arrayWriteFunction(arrayType.getElementType(), baseElementJdbcTypeName),
                DISABLE_PUSHDOWN);
    }

    private ObjectReadFunction arrayReadFunction(Type elementType)
    {
        return ObjectReadFunction.of(Block.class, (resultSet, columnIndex) -> {
            Array array = resultSet.getArray(columnIndex);
            if (array == null) {
                return elementType.createBlockBuilder(null, 0).build();
            }
            return buildArrayBlock(elementType, array.getArray(), 0);
        });
    }

    private Block buildArrayBlock(Type elementType, Object javaArray, int depth)
            throws SQLException
    {
        if (depth >= MAX_ARRAY_NESTING_DEPTH) {
            throw new TrinoException(NOT_SUPPORTED, "Array nesting depth exceeds maximum of %d".formatted(MAX_ARRAY_NESTING_DEPTH));
        }
        if (javaArray == null) {
            return elementType.createBlockBuilder(null, 0).build();
        }
        int length;
        try {
            length = java.lang.reflect.Array.getLength(javaArray);
        }
        catch (IllegalArgumentException e) {
            throw new TrinoException(JDBC_ERROR, "Unexpected array value from ClickHouse JDBC: %s".formatted(javaArray.getClass()), e);
        }
        BlockBuilder builder = elementType.createBlockBuilder(null, length);
        for (int i = 0; i < length; i++) {
            appendArrayElement(elementType, builder, java.lang.reflect.Array.get(javaArray, i), depth);
        }
        return builder.build();
    }

    private void appendArrayElement(Type type, BlockBuilder builder, Object value, int depth)
            throws SQLException
    {
        if (value == null) {
            builder.appendNull();
            return;
        }
        if (type instanceof ArrayType arrayType) {
            // ClickHouse JDBC may return nested arrays as java.sql.Array or as Java arrays
            Object innerArray;
            if (value instanceof Array sqlArray) {
                innerArray = sqlArray.getArray();
            }
            else {
                innerArray = value;
            }
            type.writeObject(builder, buildArrayBlock(arrayType.getElementType(), innerArray, depth + 1));
            return;
        }
        if (type.getJavaType() == boolean.class) {
            type.writeBoolean(builder, (Boolean) value);
        }
        else if (type.getJavaType() == long.class) {
            if (value instanceof BigDecimal bigDecimal && type instanceof DecimalType decimalType) {
                // ClickHouse JDBC returns BigDecimal for short Decimal(p,s) array elements
                type.writeLong(builder, bigDecimal.setScale(decimalType.getScale(), UNNECESSARY).unscaledValue().longValueExact());
            }
            else if (value instanceof LocalDate date) {
                type.writeLong(builder, date.toEpochDay());
            }
            else if (value instanceof Date sqlDate) {
                type.writeLong(builder, sqlDate.toLocalDate().toEpochDay());
            }
            else if (value instanceof Float floatValue) {
                type.writeLong(builder, floatToRawIntBits(floatValue));
            }
            else if (value instanceof LocalDateTime dateTime) {
                if (type == TIMESTAMP_TZ_SECONDS) {
                    // DateTime('tz') elements: TIMESTAMP_TZ_SECONDS requires packDateTimeWithZone encoding
                    type.writeLong(builder, packDateTimeWithZone(dateTime.toEpochSecond(UTC) * 1000, "UTC"));
                }
                else {
                    type.writeLong(builder, dateTime.toEpochSecond(UTC) * MICROSECONDS_PER_SECOND + dateTime.getNano() / NANOSECONDS_PER_MICROSECOND);
                }
            }
            else if (value instanceof OffsetDateTime offsetDateTime) {
                // Some JDBC drivers (e.g. Altinity) return OffsetDateTime for DateTime-with-timezone array elements
                type.writeLong(builder, packDateTimeWithZone(offsetDateTime.toInstant().toEpochMilli(), offsetDateTime.getOffset().getId()));
            }
            else if (value instanceof Timestamp timestamp) {
                // jdbc-v2 driver returns java.sql.Timestamp for DateTime array elements.
                // Like LocalDateTime, treat the wall-clock time as UTC.
                long epochSecond = timestamp.toLocalDateTime().toEpochSecond(UTC);
                if (type == TIMESTAMP_TZ_SECONDS) {
                    type.writeLong(builder, packDateTimeWithZone(epochSecond * 1000, "UTC"));
                }
                else {
                    type.writeLong(builder, epochSecond * MICROSECONDS_PER_SECOND);
                }
            }
            else if (value instanceof Byte byteValue) {
                // UInt8 (maps to SMALLINT) returns raw signed bytes; Int8 (maps to TINYINT) is already signed
                type.writeLong(builder, type.equals(SMALLINT) ? Byte.toUnsignedLong(byteValue) : byteValue.longValue());
            }
            else if (value instanceof Short shortValue) {
                // UInt16 (maps to INTEGER) returns raw signed shorts; Int16 (maps to SMALLINT) is already signed
                type.writeLong(builder, type.equals(INTEGER) ? Short.toUnsignedLong(shortValue) : shortValue.longValue());
            }
            else if (value instanceof Integer intValue) {
                // UInt32 (maps to BIGINT) returns raw signed ints; Int32 (maps to INTEGER) is already signed
                type.writeLong(builder, type.equals(BIGINT) ? Integer.toUnsignedLong(intValue) : intValue.longValue());
            }
            else {
                type.writeLong(builder, ((Number) value).longValue());
            }
        }
        else if (type.getJavaType() == double.class) {
            type.writeDouble(builder, ((Number) value).doubleValue());
        }
        else if (type.getJavaType() == Slice.class) {
            if (value instanceof byte[] bytes) {
                type.writeSlice(builder, wrappedBuffer(bytes));
            }
            else if (type.equals(uuidType)) {
                // UUID uses binary encoding in Trino; java.util.UUID from JDBC must be converted
                type.writeSlice(builder, javaUuidToTrinoUuid((UUID) value));
            }
            else if (type.equals(ipAddressType)) {
                // InetAddress.toString() returns "/ip" prefix; use InetAddresses.toAddrString() to avoid it
                String ipStr;
                if (value instanceof InetAddress inetAddress) {
                    ipStr = InetAddresses.toAddrString(inetAddress);
                }
                else {
                    ipStr = value.toString();
                }
                type.writeSlice(builder, wrappedBuffer(ipAddressStringToBytes(ipStr)));
            }
            else {
                type.writeSlice(builder, utf8Slice(value.toString()));
            }
        }
        else if (type instanceof DecimalType decimalType) {
            // Only LongDecimalType (precision > 18) reaches here; ShortDecimalType has getJavaType() == long.class
            // and is handled by the long.class branch above.
            // UInt64 arrays: ClickHouseObjectValue.asObject() returns raw long[] so elements arrive as boxed Long.
            // Long.toUnsignedString() reinterprets the signed bits as unsigned for UInt64 elements.
            BigDecimal bigDecimal;
            if (value instanceof BigDecimal bigDecimalValue) {
                bigDecimal = bigDecimalValue;
            }
            else if (value instanceof Long longValue) {
                bigDecimal = new BigDecimal(Long.toUnsignedString(longValue));
            }
            else {
                bigDecimal = new BigDecimal(value.toString());
            }
            type.writeObject(builder, Decimals.encodeScaledValue(bigDecimal, decimalType.getScale()));
        }
        else {
            type.writeObject(builder, value);
        }
    }

    private static byte[] ipAddressStringToBytes(String ipString)
    {
        byte[] raw = InetAddress.ofLiteral(ipString).getAddress();
        if (raw.length == 4) {
            byte[] bytes16 = new byte[16];
            bytes16[10] = (byte) 0xFF;
            bytes16[11] = (byte) 0xFF;
            arraycopy(raw, 0, bytes16, 12, 4);
            return bytes16;
        }
        return raw;
    }

    private ObjectWriteFunction arrayWriteFunction(Type elementType, String baseElementJdbcTypeName)
    {
        return ObjectWriteFunction.of(Block.class, (statement, index, block) -> {
            Object[] elements = toJdbcObjectArray(elementType, block);
            Array jdbcArray = statement.getConnection().createArrayOf(baseElementJdbcTypeName, elements);
            statement.setArray(index, jdbcArray);
        });
    }

    private Object[] toJdbcObjectArray(Type elementType, Block block)
    {
        int positionCount = block.getPositionCount();
        Object[] values = new Object[positionCount];
        for (int i = 0; i < positionCount; i++) {
            values[i] = toJdbcObjectValue(elementType, block, i);
        }
        return values;
    }

    private Object toJdbcObjectValue(Type type, Block block, int position)
    {
        if (block.isNull(position)) {
            return null;
        }
        if (type == BOOLEAN) {
            return type.getBoolean(block, position);
        }
        if (type == TINYINT) {
            return (byte) type.getLong(block, position);
        }
        if (type == SMALLINT) {
            return Shorts.checkedCast(type.getLong(block, position));
        }
        if (type == INTEGER) {
            return toIntExact(type.getLong(block, position));
        }
        if (type == BIGINT) {
            return type.getLong(block, position);
        }
        if (type == REAL) {
            return intBitsToFloat(toIntExact(type.getLong(block, position)));
        }
        if (type == DOUBLE) {
            return type.getDouble(block, position);
        }
        if (type == DATE) {
            return LocalDate.ofEpochDay(type.getLong(block, position));
        }
        if (type == TIMESTAMP_SECONDS) {
            long epochMicros = type.getLong(block, position);
            return LocalDateTime.ofEpochSecond(floorDiv(epochMicros, MICROSECONDS_PER_SECOND), 0, UTC);
        }
        if (type instanceof DecimalType decimalType) {
            if (decimalType.isShort()) {
                BigInteger unscaled = BigInteger.valueOf(type.getLong(block, position));
                return new BigDecimal(unscaled, decimalType.getScale(), new MathContext(decimalType.getPrecision()));
            }
            BigInteger unscaled = ((Int128) type.getObject(block, position)).toBigInteger();
            return new BigDecimal(unscaled, decimalType.getScale(), new MathContext(decimalType.getPrecision()));
        }
        if (type instanceof VarcharType || type instanceof CharType) {
            return ((Slice) type.getObject(block, position)).toStringUtf8();
        }
        if (type instanceof VarbinaryType) {
            return ((Slice) type.getObject(block, position)).getBytes();
        }
        if (type.equals(uuidType)) {
            return trinoUuidToJavaUuid((Slice) type.getObject(block, position));
        }
        if (type.equals(ipAddressType)) {
            // Convert Trino 16-byte IP representation to dotted-decimal / colon-hex string for ClickHouse
            byte[] bytes = ((Slice) type.getObject(block, position)).getBytes();
            try {
                if (bytes.length == 16 && bytes[10] == (byte) 0xFF && bytes[11] == (byte) 0xFF) {
                    byte[] ipv4 = {bytes[12], bytes[13], bytes[14], bytes[15]};
                    return InetAddresses.toAddrString(InetAddress.getByAddress(ipv4));
                }
                return InetAddresses.toAddrString(InetAddress.getByAddress(bytes));
            }
            catch (UnknownHostException e) {
                throw new UncheckedIOException(e);
            }
        }
        if (type instanceof ArrayType arrayType) {
            return toJdbcObjectArray(arrayType.getElementType(), (Block) type.getObject(block, position));
        }
        throw new TrinoException(NOT_SUPPORTED, "Unsupported element type for ClickHouse array write: %s".formatted(type));
    }

    public static boolean supportsPushdown(Variable variable, RewriteContext<ParameterizedExpression> context)
    {
        JdbcTypeHandle typeHandle = ((JdbcColumnHandle) context.getAssignment(variable.getName()))
                .getJdbcTypeHandle();
        String jdbcTypeName = typeHandle.jdbcTypeName()
                .orElseThrow(() -> new TrinoException(JDBC_ERROR, "Type name is missing: " + typeHandle));
        ClickHouseColumn column = ClickHouseColumn.of("", jdbcTypeName);
        ClickHouseDataType columnDataType = column.getDataType();
        return switch (columnDataType) {
            case FixedString, String -> true;
            default -> false;
        };
    }
}
