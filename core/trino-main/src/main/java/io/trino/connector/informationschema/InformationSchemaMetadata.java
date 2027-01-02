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
package io.trino.connector.informationschema;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.airlift.slice.Slice;
import io.trino.FullConnectorSession;
import io.trino.Session;
import io.trino.metadata.Metadata;
import io.trino.metadata.QualifiedObjectName;
import io.trino.metadata.QualifiedTablePrefix;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ConnectorExpressionEvaluator;
import io.trino.spi.connector.ConnectorExpressionEvaluator.EvaluationResult;
import io.trino.spi.connector.ConnectorMetadata;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.ConnectorTableMetadata;
import io.trino.spi.connector.ConnectorTableProperties;
import io.trino.spi.connector.ConnectorTableVersion;
import io.trino.spi.connector.Constraint;
import io.trino.spi.connector.ConstraintApplicationResult;
import io.trino.spi.connector.LimitApplicationResult;
import io.trino.spi.connector.RelationColumnsMetadata;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.expression.Constant;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.EquatableValueSet;
import io.trino.spi.predicate.NullableValue;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.SortedRangeSet;
import io.trino.spi.predicate.TupleDomain;

import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.function.UnaryOperator;
import java.util.stream.Stream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Verify.verify;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.connector.informationschema.InformationSchemaTable.COLUMNS;
import static io.trino.connector.informationschema.InformationSchemaTable.INFORMATION_SCHEMA;
import static io.trino.connector.informationschema.InformationSchemaTable.TABLES;
import static io.trino.connector.informationschema.InformationSchemaTable.TABLE_PRIVILEGES;
import static io.trino.connector.informationschema.InformationSchemaTable.VIEWS;
import static io.trino.metadata.MetadataUtil.findColumnMetadata;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.type.VarcharType.createUnboundedVarcharType;
import static io.trino.sql.planner.EngineExpressions.containsEngineExpression;
import static java.util.Arrays.stream;
import static java.util.Collections.emptyIterator;
import static java.util.Locale.ENGLISH;
import static java.util.Objects.requireNonNull;
import static java.util.function.Function.identity;

public class InformationSchemaMetadata
        implements ConnectorMetadata
{
    private static final InformationSchemaColumnHandle CATALOG_COLUMN_HANDLE = new InformationSchemaColumnHandle("table_catalog");
    private static final InformationSchemaColumnHandle SCHEMA_COLUMN_HANDLE = new InformationSchemaColumnHandle("table_schema");
    private static final InformationSchemaColumnHandle TABLE_NAME_COLUMN_HANDLE = new InformationSchemaColumnHandle("table_name");

    private final String catalogName;
    private final Metadata metadata;
    private final int maxPrefetchedInformationSchemaPrefixes;
    private final ConnectorExpressionEvaluator evaluator;

    public InformationSchemaMetadata(String catalogName, Metadata metadata, int maxPrefetchedInformationSchemaPrefixes, ConnectorExpressionEvaluator evaluator)
    {
        this.catalogName = requireNonNull(catalogName, "catalogName is null");
        this.metadata = requireNonNull(metadata, "metadata is null");
        this.maxPrefetchedInformationSchemaPrefixes = maxPrefetchedInformationSchemaPrefixes;
        this.evaluator = requireNonNull(evaluator, "evaluator is null");
    }

    @Override
    public List<String> listSchemaNames(ConnectorSession session)
    {
        return ImmutableList.of(INFORMATION_SCHEMA);
    }

    @Override
    public ConnectorTableHandle getTableHandle(ConnectorSession connectorSession, SchemaTableName tableName, Optional<ConnectorTableVersion> startVersion, Optional<ConnectorTableVersion> endVersion)
    {
        if (startVersion.isPresent() || endVersion.isPresent()) {
            throw new TrinoException(NOT_SUPPORTED, "This connector does not support versioned tables");
        }

        return InformationSchemaTable.of(tableName)
                .map(table -> new InformationSchemaTableHandle(catalogName, table, defaultPrefixes(catalogName), OptionalLong.empty()))
                .orElse(null);
    }

    @Override
    public ConnectorTableMetadata getTableMetadata(ConnectorSession session, ConnectorTableHandle tableHandle)
    {
        InformationSchemaTableHandle informationSchemaTableHandle = (InformationSchemaTableHandle) tableHandle;
        return informationSchemaTableHandle.table().getTableMetadata();
    }

    @Override
    public List<SchemaTableName> listTables(ConnectorSession session, Optional<String> schemaName)
    {
        if (schemaName.isPresent() && !schemaName.get().equals(INFORMATION_SCHEMA)) {
            return ImmutableList.of();
        }
        return stream(InformationSchemaTable.values())
                .map(InformationSchemaTable::getSchemaTableName)
                .collect(toImmutableList());
    }

    @Override
    public ColumnMetadata getColumnMetadata(ConnectorSession session, ConnectorTableHandle tableHandle, ColumnHandle columnHandle)
    {
        InformationSchemaTableHandle informationSchemaTableHandle = (InformationSchemaTableHandle) tableHandle;
        ConnectorTableMetadata tableMetadata = informationSchemaTableHandle.table().getTableMetadata();

        String columnName = ((InformationSchemaColumnHandle) columnHandle).columnName();

        ColumnMetadata columnMetadata = findColumnMetadata(tableMetadata, columnName);
        checkArgument(columnMetadata != null, "Column '%s' on table '%s' does not exist", columnName, tableMetadata.getTable());
        return columnMetadata;
    }

    @Override
    public Map<String, ColumnHandle> getColumnHandles(ConnectorSession session, ConnectorTableHandle tableHandle)
    {
        InformationSchemaTableHandle informationSchemaTableHandle = (InformationSchemaTableHandle) tableHandle;

        ConnectorTableMetadata tableMetadata = informationSchemaTableHandle.table().getTableMetadata();

        return tableMetadata.getColumns().stream()
                .map(ColumnMetadata::getName)
                .collect(toImmutableMap(identity(), InformationSchemaColumnHandle::new));
    }

    @Override
    public Iterator<RelationColumnsMetadata> streamRelationColumns(ConnectorSession session, Optional<String> schemaName, UnaryOperator<Set<SchemaTableName>> relationFilter)
    {
        if (schemaName.isPresent() && !schemaName.get().equals(INFORMATION_SCHEMA)) {
            return emptyIterator();
        }

        Set<SchemaTableName> tables = stream(InformationSchemaTable.values())
                .map(InformationSchemaTable::getSchemaTableName)
                .collect(toImmutableSet());

        return relationFilter.apply(tables)
                .stream()
                .flatMap(name -> InformationSchemaTable.of(name).stream())
                .map(table -> RelationColumnsMetadata.forTable(table.getSchemaTableName(), table.getTableMetadata().getColumns()))
                .iterator();
    }

    @Override
    public ConnectorTableProperties getTableProperties(ConnectorSession session, ConnectorTableHandle table)
    {
        InformationSchemaTableHandle tableHandle = (InformationSchemaTableHandle) table;
        return new ConnectorTableProperties(
                tableHandle.prefixes().isEmpty() ? TupleDomain.none() : TupleDomain.all(),
                Optional.empty(),
                Optional.empty(),
                ImmutableList.of());
    }

    @Override
    public Optional<LimitApplicationResult<ConnectorTableHandle>> applyLimit(ConnectorSession session, ConnectorTableHandle handle, long limit)
    {
        InformationSchemaTableHandle table = (InformationSchemaTableHandle) handle;

        if (table.limit().isPresent() && table.limit().orElseThrow() <= limit) {
            return Optional.empty();
        }

        return Optional.of(new LimitApplicationResult<>(
                new InformationSchemaTableHandle(table.catalogName(), table.table(), table.prefixes(), OptionalLong.of(limit)),
                true,
                false));
    }

    @Override
    public Optional<ConstraintApplicationResult<ConnectorTableHandle>> applyFilter(ConnectorSession session, ConnectorTableHandle handle, Constraint constraint)
    {
        InformationSchemaTableHandle table = (InformationSchemaTableHandle) handle;

        Set<QualifiedTablePrefix> prefixes = table.prefixes();
        if (isTablesEnumeratingTable(table.table()) && table.prefixes().equals(defaultPrefixes(catalogName))) {
            prefixes = getPrefixes(session, table, constraint);
        }

        if (prefixes.equals(table.prefixes())) {
            return Optional.empty();
        }

        table = new InformationSchemaTableHandle(table.catalogName(), table.table(), prefixes, table.limit());
        return Optional.of(new ConstraintApplicationResult<>(table, constraint.getSummary(), constraint.getExpression(), false));
    }

    public static Set<QualifiedTablePrefix> defaultPrefixes(String catalogName)
    {
        return ImmutableSet.of(new QualifiedTablePrefix(catalogName));
    }

    private Set<QualifiedTablePrefix> getPrefixes(ConnectorSession session, InformationSchemaTableHandle table, Constraint constraint)
    {
        if (constraint.getSummary().isNone()) {
            return ImmutableSet.of();
        }

        Domain catalogDomain = constraint.getSummary().getDomains().orElseThrow().get(CATALOG_COLUMN_HANDLE);
        if (catalogDomain != null && !catalogDomain.includesNullableValue(utf8Slice(table.catalogName()))) {
            return ImmutableSet.of();
        }

        ConnectorExpressionEvaluator.Prepared prepared = evaluator.prepare(
                session, constraint.getExpression());
        Set<ColumnHandle> referencedColumns = prepared.getArguments().stream()
                .map(constraint.getAssignments()::get)
                .filter(Objects::nonNull)
                .collect(toImmutableSet());
        if (!Constant.TRUE.equals(constraint.getExpression())
                && (prepared.getArguments().isEmpty() || referencedColumns.contains(CATALOG_COLUMN_HANDLE))
                && prepared.tryEvaluate(catalogAsFixedValues(table.catalogName(), constraint.getAssignments())) instanceof EvaluationResult.Value(var value)
                && !Boolean.TRUE.equals(value)) {
            return ImmutableSet.of();
        }

        InformationSchemaTable informationSchemaTable = table.table();
        Set<QualifiedTablePrefix> schemaPrefixes = calculatePrefixesWithSchemaName(session, constraint, prepared, referencedColumns);
        Set<QualifiedTablePrefix> tablePrefixes = calculatePrefixesWithTableName(informationSchemaTable, session, schemaPrefixes, constraint, prepared, referencedColumns);
        verify(tablePrefixes.size() <= maxPrefetchedInformationSchemaPrefixes, "calculatePrefixesWithTableName returned too many prefixes: %s", tablePrefixes.size());
        return tablePrefixes;
    }

    public static boolean isTablesEnumeratingTable(InformationSchemaTable table)
    {
        return ImmutableSet.of(COLUMNS, VIEWS, TABLES, TABLE_PRIVILEGES).contains(table);
    }

    private Set<QualifiedTablePrefix> calculatePrefixesWithSchemaName(
            ConnectorSession connectorSession,
            Constraint constraint,
            ConnectorExpressionEvaluator.Prepared prepared,
            Set<ColumnHandle> referencedColumns)
    {
        Optional<Set<String>> schemas = filterString(constraint.getSummary(), SCHEMA_COLUMN_HANDLE);
        if (schemas.isPresent()) {
            Set<QualifiedTablePrefix> schemasFromPredicate = schemas.get().stream()
                    .filter(this::isLowerCase)
                    .filter(schema -> switch (prepared.tryEvaluate(schemaAsFixedValues(catalogName, schema, constraint.getAssignments()))) {
                        case EvaluationResult.Value(var value) -> Boolean.TRUE.equals(value);
                        case EvaluationResult.NoResult _ -> true;
                    })
                    .map(schema -> new QualifiedTablePrefix(catalogName, schema))
                    .collect(toImmutableSet());
            if (schemasFromPredicate.size() > maxPrefetchedInformationSchemaPrefixes) {
                return ImmutableSet.of(new QualifiedTablePrefix(catalogName));
            }
            return schemasFromPredicate;
        }

        if (Constant.TRUE.equals(constraint.getExpression())
                || !containsEngineExpression(constraint.getExpression())
                || !referencedColumns.contains(SCHEMA_COLUMN_HANDLE)) {
            return ImmutableSet.of(new QualifiedTablePrefix(catalogName));
        }

        Session session = ((FullConnectorSession) connectorSession).getSession();
        Set<QualifiedTablePrefix> schemaPrefixes = listSchemaNames(session)
                .filter(prefix -> switch (prepared.tryEvaluate(schemaAsFixedValues(catalogName, prefix.getSchemaName().orElseThrow(), constraint.getAssignments()))) {
                    case EvaluationResult.Value(var value) -> Boolean.TRUE.equals(value);
                    case EvaluationResult.NoResult _ -> true;
                })
                .collect(toImmutableSet());
        if (schemaPrefixes.size() > maxPrefetchedInformationSchemaPrefixes) {
            // in case of high number of prefixes it is better to populate all data and then filter
            // TODO this may cause re-running the above filtering upon next applyFilter
            return defaultPrefixes(catalogName);
        }
        return schemaPrefixes;
    }

    private Set<QualifiedTablePrefix> calculatePrefixesWithTableName(
            InformationSchemaTable informationSchemaTable,
            ConnectorSession connectorSession,
            Set<QualifiedTablePrefix> prefixes,
            Constraint constraint,
            ConnectorExpressionEvaluator.Prepared prepared,
            Set<ColumnHandle> referencedColumns)
    {
        Session session = ((FullConnectorSession) connectorSession).getSession();

        Optional<Set<String>> tables = filterString(constraint.getSummary(), TABLE_NAME_COLUMN_HANDLE);
        if (tables.isPresent()) {
            Set<QualifiedTablePrefix> tablePrefixes = prefixes.stream()
                    .peek(prefix -> verify(prefix.asQualifiedObjectName().isEmpty()))
                    .flatMap(prefix -> prefix.getSchemaName()
                            .map(_ -> Stream.of(prefix))
                            .orElseGet(() -> listSchemaNames(session)))
                    .flatMap(prefix -> tables.get().stream()
                            .filter(this::isLowerCase)
                            .map(table -> new QualifiedObjectName(catalogName, prefix.getSchemaName().get(), table)))
                    .filter(objectName -> switch (prepared.tryEvaluate(asFixedValues(objectName, constraint.getAssignments()))) {
                        case EvaluationResult.Value(var value) -> Boolean.TRUE.equals(value);
                        case EvaluationResult.NoResult _ -> true;
                    })
                    .map(QualifiedObjectName::asQualifiedTablePrefix)
                    .distinct()
                    .limit(maxPrefetchedInformationSchemaPrefixes + 1)
                    .collect(toImmutableSet());

            if (tablePrefixes.size() > maxPrefetchedInformationSchemaPrefixes) {
                // in case of high number of prefixes it is better to populate all data and then filter
                // TODO this may cause re-running the above filtering upon next applyFilter
                return prefixes;
            }
            return tablePrefixes;
        }

        if (!isColumnsEnumeratingTable(informationSchemaTable)
                || !containsEngineExpression(constraint.getExpression())
                || !referencedColumns.contains(TABLE_NAME_COLUMN_HANDLE)) {
            return prefixes;
        }

        Set<QualifiedTablePrefix> tablePrefixes = prefixes.stream()
                .flatMap(prefix -> metadata.listTables(session, prefix).stream())
                .filter(objectName -> switch (prepared.tryEvaluate(asFixedValues(objectName, constraint.getAssignments()))) {
                    case EvaluationResult.Value(var value) -> Boolean.TRUE.equals(value);
                    case EvaluationResult.NoResult _ -> true;
                })
                .map(QualifiedObjectName::asQualifiedTablePrefix)
                .distinct()
                .limit(maxPrefetchedInformationSchemaPrefixes + 1)
                .collect(toImmutableSet());
        if (tablePrefixes.size() > maxPrefetchedInformationSchemaPrefixes) {
            // in case of high number of prefixes it is better to populate all data and then filter
            // TODO this may cause re-running the above filtering upon next applyFilter
            return prefixes;
        }
        return tablePrefixes;
    }

    private boolean isColumnsEnumeratingTable(InformationSchemaTable table)
    {
        return COLUMNS == table;
    }

    private Stream<QualifiedTablePrefix> listSchemaNames(Session session)
    {
        return metadata.listSchemaNames(session, catalogName).stream()
                .map(schema -> new QualifiedTablePrefix(catalogName, schema));
    }

    private <T> Optional<Set<String>> filterString(TupleDomain<T> constraint, T column)
    {
        if (constraint.isNone()) {
            return Optional.of(ImmutableSet.of());
        }

        Domain domain = constraint.getDomains().get().get(column);
        if (domain == null) {
            return Optional.empty();
        }

        if (domain.isSingleValue()) {
            return Optional.of(ImmutableSet.of(((Slice) domain.getSingleValue()).toStringUtf8()));
        }
        if (domain.getValues() instanceof EquatableValueSet set) {
            return Optional.of(set.getValues().stream()
                    .map(Slice.class::cast)
                    .map(Slice::toStringUtf8)
                    .collect(toImmutableSet()));
        }
        if (domain.getValues() instanceof SortedRangeSet) {
            ImmutableSet.Builder<String> result = ImmutableSet.builder();
            for (Range range : domain.getValues().getRanges().getOrderedRanges()) {
                if (!range.isSingleValue()) {
                    return Optional.empty();
                }

                result.add(((Slice) range.getSingleValue()).toStringUtf8());
            }

            return Optional.of(result.build());
        }
        return Optional.empty();
    }

    private static Map<String, NullableValue> catalogAsFixedValues(String catalogName, Map<String, ColumnHandle> assignments)
    {
        ImmutableMap.Builder<String, NullableValue> builder = ImmutableMap.builder();
        for (Map.Entry<String, ColumnHandle> entry : assignments.entrySet()) {
            if (CATALOG_COLUMN_HANDLE.equals(entry.getValue())) {
                builder.put(entry.getKey(), new NullableValue(createUnboundedVarcharType(), utf8Slice(catalogName)));
            }
        }
        return builder.buildOrThrow();
    }

    private static Map<String, NullableValue> schemaAsFixedValues(String catalogName, String schema, Map<String, ColumnHandle> assignments)
    {
        ImmutableMap.Builder<String, NullableValue> builder = ImmutableMap.builder();
        for (Map.Entry<String, ColumnHandle> entry : assignments.entrySet()) {
            if (CATALOG_COLUMN_HANDLE.equals(entry.getValue())) {
                builder.put(entry.getKey(), new NullableValue(createUnboundedVarcharType(), utf8Slice(catalogName)));
            }
            else if (SCHEMA_COLUMN_HANDLE.equals(entry.getValue())) {
                builder.put(entry.getKey(), new NullableValue(createUnboundedVarcharType(), utf8Slice(schema)));
            }
        }
        return builder.buildOrThrow();
    }

    private static Map<String, NullableValue> asFixedValues(QualifiedObjectName objectName, Map<String, ColumnHandle> assignments)
    {
        ImmutableMap.Builder<String, NullableValue> builder = ImmutableMap.builder();
        for (Map.Entry<String, ColumnHandle> entry : assignments.entrySet()) {
            if (CATALOG_COLUMN_HANDLE.equals(entry.getValue())) {
                builder.put(entry.getKey(), new NullableValue(createUnboundedVarcharType(), utf8Slice(objectName.catalogName())));
            }
            else if (SCHEMA_COLUMN_HANDLE.equals(entry.getValue())) {
                builder.put(entry.getKey(), new NullableValue(createUnboundedVarcharType(), utf8Slice(objectName.schemaName())));
            }
            else if (TABLE_NAME_COLUMN_HANDLE.equals(entry.getValue())) {
                builder.put(entry.getKey(), new NullableValue(createUnboundedVarcharType(), utf8Slice(objectName.objectName())));
            }
        }
        return builder.buildOrThrow();
    }

    private boolean isLowerCase(String value)
    {
        return value.toLowerCase(ENGLISH).equals(value);
    }
}
