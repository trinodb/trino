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
package io.trino.plugin.salesforce;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.inject.Inject;
import io.trino.plugin.salesforce.SalesforceQueryBuilder.PredicateSupport;
import io.trino.plugin.salesforce.SalesforceTableHandle.Sort;
import io.trino.spi.ErrorCode;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.AggregateFunction;
import io.trino.spi.connector.AggregationApplicationResult;
import io.trino.spi.connector.Assignment;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ConnectorMetadata;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.ConnectorTableMetadata;
import io.trino.spi.connector.ConnectorTableVersion;
import io.trino.spi.connector.Constraint;
import io.trino.spi.connector.ConstraintApplicationResult;
import io.trino.spi.connector.LimitApplicationResult;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.connector.SchemaTablePrefix;
import io.trino.spi.connector.SortItem;
import io.trino.spi.connector.TopNApplicationResult;
import io.trino.spi.expression.ConnectorExpression;
import io.trino.spi.expression.Variable;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.type.Type;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;

import static com.google.common.base.Throwables.throwIfUnchecked;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.trino.plugin.salesforce.SalesforceErrorCode.SALESFORCE_API_LIMIT_EXCEEDED;
import static io.trino.plugin.salesforce.SalesforceErrorCode.SALESFORCE_AUTHENTICATION_ERROR;
import static io.trino.plugin.salesforce.SalesforceErrorCode.SALESFORCE_CONNECTION_ERROR;
import static io.trino.plugin.salesforce.SalesforceQueryBuilder.isOrderedExactly;
import static io.trino.plugin.salesforce.SalesforceQueryBuilder.predicateSupport;
import static io.trino.plugin.salesforce.SalesforceQueryBuilder.toPredicate;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static java.util.Objects.requireNonNull;
import static java.util.Objects.requireNonNullElse;
import static java.util.concurrent.Executors.newFixedThreadPool;

public class SalesforceMetadata
        implements ConnectorMetadata
{
    public static final String SCHEMA_NAME = "default";

    private static final String AGGREGATE_ALIAS_PREFIX = "trino_agg_";
    // In a multi-currency organization Salesforce sorts and aggregates converted amounts, not the stored ones
    private static final String CURRENCY = "currency";
    // Below the 20 connections to a server that the HTTP client opens by default, so that scans can go on
    private static final int DESCRIBE_PARALLELISM = 8;
    private static final Set<ErrorCode> UNAVAILABLE = ImmutableSet.of(
            SALESFORCE_API_LIMIT_EXCEEDED.toErrorCode(),
            SALESFORCE_AUTHENTICATION_ERROR.toErrorCode(),
            SALESFORCE_CONNECTION_ERROR.toErrorCode());

    private final SalesforceClient client;
    private final boolean groupByPushdownEnabled;

    @Inject
    public SalesforceMetadata(SalesforceClient client, SalesforceConfig config)
    {
        this.client = requireNonNull(client, "client is null");
        this.groupByPushdownEnabled = config.isGroupByPushdownEnabled();
    }

    @Override
    public List<String> listSchemaNames(ConnectorSession session)
    {
        return ImmutableList.of(SCHEMA_NAME);
    }

    @Override
    public ConnectorTableHandle getTableHandle(
            ConnectorSession session,
            SchemaTableName tableName,
            Optional<ConnectorTableVersion> startVersion,
            Optional<ConnectorTableVersion> endVersion)
    {
        if (startVersion.isPresent() || endVersion.isPresent()) {
            throw new TrinoException(NOT_SUPPORTED, "This connector does not support versioned tables");
        }
        if (!tableName.getSchemaName().equals(SCHEMA_NAME)) {
            return null;
        }
        String objectName = client.objectNames().get(tableName.getTableName());
        if (objectName == null) {
            return null;
        }
        return new SalesforceTableHandle(objectName);
    }

    @Override
    public ConnectorTableMetadata getTableMetadata(ConnectorSession session, ConnectorTableHandle table)
    {
        return tableMetadata(((SalesforceTableHandle) table).objectName());
    }

    private ConnectorTableMetadata tableMetadata(String objectName)
    {
        SalesforceObject object = client.describe(objectName);
        List<ColumnMetadata> columns = columns(object).entrySet().stream()
                .map(entry -> ColumnMetadata.builder()
                        .setName(entry.getKey())
                        .setType(SalesforceTypeMapping.toTrinoType(entry.getValue()).orElseThrow())
                        .setNullable(entry.getValue().nillable())
                        .setComment(Optional.of(comment(entry.getValue())))
                        .setExtraInfo(extraInfo(entry.getValue()))
                        .build())
                .collect(toImmutableList());
        return new ConnectorTableMetadata(
                new SchemaTableName(SCHEMA_NAME, objectName.toLowerCase(Locale.ROOT)),
                columns,
                ImmutableMap.of(),
                Optional.ofNullable(object.label()));
    }

    /// The fields that are exposed as columns, by column name.
    ///
    /// Salesforce field names are unique regardless of case. Should that ever not hold, the first field wins.
    private static Map<String, SalesforceField> columns(SalesforceObject object)
    {
        Map<String, SalesforceField> columns = new LinkedHashMap<>();
        for (SalesforceField field : object.fields()) {
            if (SalesforceColumnHandle.IDENTIFIER.matcher(field.name()).matches() && SalesforceTypeMapping.toTrinoType(field).isPresent()) {
                columns.putIfAbsent(field.name().toLowerCase(Locale.ROOT), field);
            }
        }
        return columns;
    }

    private static String comment(SalesforceField field)
    {
        String label = requireNonNullElse(field.label(), field.name());
        if (field.referenceTo() == null || field.referenceTo().isEmpty()) {
            return label;
        }
        // a lookup or master-detail relationship
        return "%s (references %s, relationship %s)".formatted(label, String.join(", ", field.referenceTo()), field.relationshipName());
    }

    private static Optional<String> extraInfo(SalesforceField field)
    {
        List<String> capabilities = new ArrayList<>();
        if (field.filterable()) {
            capabilities.add("filterable");
        }
        if (field.sortable()) {
            capabilities.add("sortable");
        }
        if (field.groupable()) {
            capabilities.add("groupable");
        }
        if (capabilities.isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(String.join(", ", capabilities));
    }

    @Override
    public List<SchemaTableName> listTables(ConnectorSession session, Optional<String> schemaName)
    {
        if (schemaName.isPresent() && !schemaName.get().equals(SCHEMA_NAME)) {
            return ImmutableList.of();
        }
        return client.objectNames().keySet().stream()
                .map(name -> new SchemaTableName(SCHEMA_NAME, name))
                .collect(toImmutableList());
    }

    @Override
    public Map<String, ColumnHandle> getColumnHandles(ConnectorSession session, ConnectorTableHandle table)
    {
        SalesforceObject object = client.describe(((SalesforceTableHandle) table).objectName());
        return columns(object).entrySet().stream().collect(toImmutableMap(Map.Entry::getKey, entry -> {
            SalesforceField field = entry.getValue();
            return new SalesforceColumnHandle(
                    field.name(),
                    SalesforceTypeMapping.toTrinoType(field).orElseThrow(),
                    field.type(),
                    field.filterable(),
                    field.sortable(),
                    field.groupable(),
                    field.aggregatable(),
                    Optional.empty());
        }));
    }

    @Override
    public ColumnMetadata getColumnMetadata(ConnectorSession session, ConnectorTableHandle table, ColumnHandle column)
    {
        SalesforceColumnHandle handle = (SalesforceColumnHandle) column;
        return new ColumnMetadata(handle.name().toLowerCase(Locale.ROOT), handle.type());
    }

    /// Describes one object per table, on demand. Listing the columns of all tables costs one
    /// API request for each object that is not cached. A few objects are described at a time.
    @Override
    public Map<SchemaTableName, List<ColumnMetadata>> listTableColumns(ConnectorSession session, SchemaTablePrefix prefix)
    {
        if (prefix.getSchema().isPresent() && !prefix.getSchema().get().equals(SCHEMA_NAME)) {
            return ImmutableMap.of();
        }
        Map<String, String> objectNames = client.objectNames();
        if (prefix.getTable().isPresent()) {
            String objectName = objectNames.get(prefix.getTable().get());
            if (objectName == null) {
                return ImmutableMap.of();
            }
            return ImmutableMap.of(prefix.toSchemaTableName(), tableMetadata(objectName).getColumns());
        }

        ImmutableMap.Builder<SchemaTableName, List<ColumnMetadata>> columns = ImmutableMap.builder();
        ExecutorService executor = newFixedThreadPool(DESCRIBE_PARALLELISM, daemonThreadsNamed("salesforce-describe-%s"));
        try {
            Map<String, Future<List<ColumnMetadata>>> futures = new LinkedHashMap<>();
            objectNames.forEach((table, objectName) -> futures.put(table, executor.submit(() -> tableMetadata(objectName).getColumns())));
            for (Map.Entry<String, Future<List<ColumnMetadata>>> entry : futures.entrySet()) {
                try {
                    columns.put(new SchemaTableName(SCHEMA_NAME, entry.getKey()), entry.getValue().get());
                }
                catch (ExecutionException e) {
                    // an object that cannot be described must not hide the others, unless no other can be described either
                    if (!(e.getCause() instanceof TrinoException cause) || UNAVAILABLE.contains(cause.getErrorCode())) {
                        throwIfUnchecked(e.getCause());
                        throw new RuntimeException(e.getCause());
                    }
                }
            }
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new TrinoException(SALESFORCE_CONNECTION_ERROR, "Interrupted while listing the columns of all Salesforce objects");
        }
        finally {
            executor.shutdownNow();
        }
        return columns.buildOrThrow();
    }

    @Override
    public Optional<ConstraintApplicationResult<ConnectorTableHandle>> applyFilter(ConnectorSession session, ConnectorTableHandle table, Constraint constraint)
    {
        SalesforceTableHandle handle = (SalesforceTableHandle) table;
        if (handle.limit().isPresent() || handle.groupBy().isPresent()) {
            return Optional.empty();
        }

        Map<ColumnHandle, Domain> domains = constraint.getSummary().getDomains().orElseThrow(() -> new IllegalArgumentException("constraint summary is NONE"));
        Map<ColumnHandle, Domain> pushed = new HashMap<>();
        Map<ColumnHandle, Domain> remaining = new HashMap<>();
        for (Map.Entry<ColumnHandle, Domain> entry : domains.entrySet()) {
            SalesforceColumnHandle column = (SalesforceColumnHandle) entry.getKey();
            if (toPredicate(column, entry.getValue()).isEmpty()) {
                remaining.put(column, entry.getValue());
                continue;
            }
            pushed.put(column, entry.getValue());
            if (predicateSupport(column) != PredicateSupport.EXACT) {
                // Salesforce returns a superset of the matching records
                remaining.put(column, entry.getValue());
            }
        }

        TupleDomain<ColumnHandle> newConstraint = handle.constraint().intersect(TupleDomain.withColumnDomains(pushed));
        if (newConstraint.equals(handle.constraint()) || !isTranslatable(newConstraint)) {
            return Optional.empty();
        }
        return Optional.of(new ConstraintApplicationResult<>(
                new SalesforceTableHandle(handle.objectName(), newConstraint, handle.sort(), handle.limit(), handle.groupBy()),
                TupleDomain.withColumnDomains(remaining),
                constraint.getExpression(),
                false));
    }

    private static boolean isTranslatable(TupleDomain<ColumnHandle> constraint)
    {
        return constraint.getDomains()
                .map(domains -> domains.entrySet().stream().allMatch(entry -> toPredicate((SalesforceColumnHandle) entry.getKey(), entry.getValue()).isPresent()))
                .orElse(true);
    }

    @Override
    public Optional<LimitApplicationResult<ConnectorTableHandle>> applyLimit(ConnectorSession session, ConnectorTableHandle table, long limit)
    {
        SalesforceTableHandle handle = (SalesforceTableHandle) table;
        // SOQL has no LIMIT for an aggregation without GROUP BY, and none above the range of an int
        if (handle.groupBy().isPresent() || limit > Integer.MAX_VALUE) {
            return Optional.empty();
        }
        if (handle.limit().isPresent() && handle.limit().orElseThrow() <= limit) {
            return Optional.empty();
        }
        return Optional.of(new LimitApplicationResult<>(
                new SalesforceTableHandle(handle.objectName(), handle.constraint(), handle.sort(), OptionalLong.of(limit), handle.groupBy()),
                true,
                false));
    }

    @Override
    public Optional<TopNApplicationResult<ConnectorTableHandle>> applyTopN(
            ConnectorSession session,
            ConnectorTableHandle table,
            long topNCount,
            List<SortItem> sortItems,
            Map<String, ColumnHandle> assignments)
    {
        SalesforceTableHandle handle = (SalesforceTableHandle) table;
        if (handle.limit().isPresent() || !handle.sort().isEmpty() || handle.groupBy().isPresent()) {
            return Optional.empty();
        }
        ImmutableList.Builder<Sort> sort = ImmutableList.builder();
        for (SortItem item : sortItems) {
            SalesforceColumnHandle column = (SalesforceColumnHandle) assignments.get(item.getName());
            if (!column.sortable() || column.aggregate().isPresent() || column.fieldType().equals(CURRENCY) || !isOrderedExactly(column.type())) {
                return Optional.empty();
            }
            sort.add(new Sort(column.name(), item.getSortOrder().isAscending(), item.getSortOrder().isNullsFirst()));
        }
        // Trino sorts the returned records again, so only the choice of the records is delegated
        return Optional.of(new TopNApplicationResult<>(
                new SalesforceTableHandle(handle.objectName(), handle.constraint(), sort.build(), OptionalLong.of(topNCount), handle.groupBy()),
                false,
                false));
    }

    @Override
    public Optional<AggregationApplicationResult<ConnectorTableHandle>> applyAggregation(
            ConnectorSession session,
            ConnectorTableHandle table,
            List<AggregateFunction> aggregates,
            Map<String, ColumnHandle> assignments,
            List<List<ColumnHandle>> groupingSets)
    {
        SalesforceTableHandle handle = (SalesforceTableHandle) table;
        if (handle.limit().isPresent() || !handle.sort().isEmpty() || handle.groupBy().isPresent() || groupingSets.size() != 1) {
            return Optional.empty();
        }

        List<ColumnHandle> grouping = groupingSets.getFirst();
        if (!grouping.isEmpty() && !groupByPushdownEnabled) {
            return Optional.empty();
        }
        // Records are counted with COUNT(Id), which some system objects do not support
        if (client.describe(handle.objectName()).fields().stream().noneMatch(field -> field.name().equals("Id") && field.aggregatable())) {
            return Optional.empty();
        }
        ImmutableList.Builder<String> groupBy = ImmutableList.builder();
        for (ColumnHandle groupingColumn : grouping) {
            SalesforceColumnHandle column = (SalesforceColumnHandle) groupingColumn;
            if (!column.groupable() || column.aggregate().isPresent() || column.fieldType().equals(CURRENCY) || !isGroupedExactly(column)) {
                return Optional.empty();
            }
            groupBy.add(column.name());
        }

        ImmutableList.Builder<ConnectorExpression> projections = ImmutableList.builder();
        ImmutableList.Builder<Assignment> resultAssignments = ImmutableList.builder();
        for (int i = 0; i < aggregates.size(); i++) {
            AggregateFunction aggregate = aggregates.get(i);
            Optional<String> expression = toSoqlAggregate(aggregate, assignments);
            if (expression.isEmpty()) {
                return Optional.empty();
            }
            String alias = AGGREGATE_ALIAS_PREFIX + i;
            SalesforceColumnHandle column = new SalesforceColumnHandle(alias, aggregate.getOutputType(), "aggregate", false, false, false, false, expression);
            projections.add(new Variable(alias, aggregate.getOutputType()));
            resultAssignments.add(new Assignment(alias, column, aggregate.getOutputType()));
        }

        return Optional.of(new AggregationApplicationResult<>(
                new SalesforceTableHandle(handle.objectName(), handle.constraint(), handle.sort(), handle.limit(), Optional.of(groupBy.build())),
                projections.build(),
                resultAssignments.build(),
                ImmutableMap.of(),
                false));
    }

    /// Text is not grouped in Salesforce: whether it groups values that differ in case is not documented
    private static boolean isGroupedExactly(SalesforceColumnHandle column)
    {
        return column.type() == BOOLEAN || isOrderedExactly(column.type()) || column.fieldType().equals("id") || column.fieldType().equals("reference");
    }

    private static Optional<String> toSoqlAggregate(AggregateFunction aggregate, Map<String, ColumnHandle> assignments)
    {
        if (aggregate.getFilter().isPresent() || !aggregate.getSortItems().isEmpty()) {
            return Optional.empty();
        }
        String function = aggregate.getFunctionName();
        if (function.equals("count") && aggregate.getArguments().isEmpty()) {
            // COUNT() cannot be combined with other expressions. Id is never null, so COUNT(Id) counts the records
            return Optional.of("COUNT(Id)").filter(_ -> !aggregate.isDistinct());
        }
        if (aggregate.getArguments().size() != 1 || !(aggregate.getArguments().getFirst() instanceof Variable argument)) {
            return Optional.empty();
        }
        SalesforceColumnHandle column = (SalesforceColumnHandle) assignments.get(argument.getName());
        if (!column.aggregatable() || column.aggregate().isPresent() || column.fieldType().equals(CURRENCY)) {
            return Optional.empty();
        }
        Type type = column.type();
        boolean distinct = aggregate.isDistinct();
        Optional<String> soqlFunction = switch (function) {
            case "count" -> {
                if (!distinct) {
                    yield Optional.of("COUNT");
                }
                // Salesforce compares text regardless of case
                yield Optional.of("COUNT_DISTINCT").filter(_ -> type == BOOLEAN || isOrderedExactly(type));
            }
            case "sum" -> Optional.of("SUM").filter(_ -> !distinct && (type == INTEGER || type == BIGINT || type == DOUBLE));
            case "min" -> Optional.of("MIN").filter(_ -> isOrderedExactly(type));
            case "max" -> Optional.of("MAX").filter(_ -> isOrderedExactly(type));
            case "avg" -> Optional.of("AVG").filter(_ -> !distinct && type == DOUBLE);
            default -> Optional.empty();
        };
        return soqlFunction.map(name -> "%s(%s)".formatted(name, column.name()));
    }
}
