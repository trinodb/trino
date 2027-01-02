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
package io.trino.connector.system.jdbc;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.inject.Inject;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.FullConnectorSession;
import io.trino.Session;
import io.trino.connector.system.SystemSplit;
import io.trino.metadata.Metadata;
import io.trino.metadata.QualifiedTablePrefix;
import io.trino.node.InternalNode;
import io.trino.security.AccessControl;
import io.trino.spi.HostAddress;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorExpressionEvaluator;
import io.trino.spi.connector.ConnectorExpressionEvaluator.EvaluationResult;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorSplit;
import io.trino.spi.connector.ConnectorSplitSource;
import io.trino.spi.connector.ConnectorTableMetadata;
import io.trino.spi.connector.ConnectorTransactionHandle;
import io.trino.spi.connector.Constraint;
import io.trino.spi.connector.FixedSplitSource;
import io.trino.spi.connector.InMemoryRecordSet;
import io.trino.spi.connector.InMemoryRecordSet.Builder;
import io.trino.spi.connector.RecordCursor;
import io.trino.spi.connector.RelationType;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.connector.SystemColumnHandle;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.NullableValue;
import io.trino.spi.predicate.TupleDomain;

import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.Set;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.connector.system.jdbc.FilterUtil.isImpossibleObjectName;
import static io.trino.connector.system.jdbc.FilterUtil.tablePrefix;
import static io.trino.connector.system.jdbc.FilterUtil.tryGetSingleVarcharValue;
import static io.trino.metadata.MetadataListing.getRelationTypes;
import static io.trino.metadata.MetadataListing.listCatalogNames;
import static io.trino.metadata.MetadataListing.listSchemas;
import static io.trino.metadata.MetadataUtil.TableMetadataBuilder.tableMetadataBuilder;
import static io.trino.spi.connector.FixedSplitSource.emptySplitSource;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.planner.EngineExpressions.containsEngineExpression;
import static java.util.Objects.requireNonNull;

public class TableJdbcTable
        extends JdbcTable
{
    public static final SchemaTableName NAME = new SchemaTableName("jdbc", "tables");

    private static final int MAX_DOMAIN_SIZE = 100;

    public static final ConnectorTableMetadata METADATA = tableMetadataBuilder(NAME)
            .column("table_cat", VARCHAR)
            .column("table_schem", VARCHAR)
            .column("table_name", VARCHAR)
            .column("table_type", VARCHAR)
            .column("remarks", VARCHAR)
            .column("type_cat", VARCHAR)
            .column("type_schem", VARCHAR)
            .column("type_name", VARCHAR)
            .column("self_referencing_col_name", VARCHAR)
            .column("ref_generation", VARCHAR)
            .build();

    private static final ColumnHandle CATALOG_COLUMN = new SystemColumnHandle("table_cat");
    private static final ColumnHandle SCHEMA_COLUMN = new SystemColumnHandle("table_schem");
    private static final ColumnHandle TABLE_COLUMN = new SystemColumnHandle("table_name");
    private static final ColumnHandle TYPE_COLUMN = new SystemColumnHandle("table_type");

    private final Metadata metadata;
    private final AccessControl accessControl;
    private final InternalNode currentNode;
    private final ConnectorExpressionEvaluator evaluator;

    @Inject
    public TableJdbcTable(Metadata metadata, AccessControl accessControl, InternalNode currentNode, ConnectorExpressionEvaluator evaluator)
    {
        this.metadata = requireNonNull(metadata, "metadata is null");
        this.accessControl = requireNonNull(accessControl, "accessControl is null");
        this.currentNode = requireNonNull(currentNode, "currentNode is null");
        this.evaluator = requireNonNull(evaluator, "evaluator is null");
    }

    @Override
    public ConnectorTableMetadata getTableMetadata()
    {
        return METADATA;
    }

    @Override
    public TupleDomain<ColumnHandle> applyFilter(ConnectorSession connectorSession, Constraint constraint)
    {
        TupleDomain<ColumnHandle> tupleDomain = constraint.getSummary();
        if (tupleDomain.isNone()) {
            return TupleDomain.none();
        }

        Domain catalogDomain = tupleDomain.getDomain(CATALOG_COLUMN, VARCHAR);
        Domain schemaDomain = tupleDomain.getDomain(SCHEMA_COLUMN, VARCHAR);
        Domain tableDomain = tupleDomain.getDomain(TABLE_COLUMN, VARCHAR);
        Domain typeDomain = tupleDomain.getDomain(TYPE_COLUMN, VARCHAR);

        if (isImpossibleObjectName(catalogDomain) || isImpossibleObjectName(schemaDomain) || isImpossibleObjectName(tableDomain)) {
            return TupleDomain.none();
        }
        if (!typeDomain.includesNullableValue(utf8Slice("TABLE")) && !typeDomain.includesNullableValue(utf8Slice("VIEW"))) {
            return TupleDomain.none();
        }

        if (!containsEngineExpression(constraint.getExpression())) {
            return tupleDomain;
        }

        ConnectorExpressionEvaluator.Prepared prepared = evaluator.prepare(connectorSession, constraint.getExpression());
        Set<String> arguments = prepared.getArguments();
        if (arguments.isEmpty()) {
            return tupleDomain;
        }

        Map<ColumnHandle, String> columnToVariable = constraint.getAssignments().entrySet().stream()
                .collect(toImmutableMap(Entry::getValue, Entry::getKey));
        String catalogVariable = columnToVariable.get(CATALOG_COLUMN);
        String schemaVariable = columnToVariable.get(SCHEMA_COLUMN);
        boolean hasCatalogPredicate = catalogVariable != null && arguments.contains(catalogVariable);
        boolean hasSchemaPredicate = schemaVariable != null && arguments.contains(schemaVariable);
        if (!hasCatalogPredicate && !hasSchemaPredicate) {
            return tupleDomain;
        }

        Session session = ((FullConnectorSession) connectorSession).getSession();
        List<String> allCatalogs = ImmutableList.copyOf(listCatalogNames(session, metadata, accessControl, catalogDomain));
        List<String> catalogs = allCatalogs.stream()
                .filter(catalogName -> {
                    if (!hasCatalogPredicate) {
                        return true;
                    }
                    return matchesPredicate(prepared, ImmutableMap.of(catalogVariable, toNullableValue(catalogName)));
                })
                .collect(toImmutableList());
        if (catalogs.isEmpty()) {
            return TupleDomain.none();
        }

        if (!hasSchemaPredicate) {
            if (catalogs.size() == allCatalogs.size() || catalogs.size() > MAX_DOMAIN_SIZE) {
                return tupleDomain;
            }
            return TupleDomain.withColumnDomains(ImmutableMap.of(CATALOG_COLUMN, toVarcharDomain(catalogs)));
        }

        String activeCatalogVariable = hasCatalogPredicate ? catalogVariable : null;
        if (schemaDomain.isNullableDiscreteSet()) {
            return applyFilterToDiscreteSchemas(tupleDomain, prepared, activeCatalogVariable, schemaVariable, allCatalogs, catalogs, schemaDomain);
        }

        return applyFilterToListedSchemas(session, tupleDomain, prepared, activeCatalogVariable, schemaVariable, allCatalogs, catalogs, schemaDomain);
    }

    private TupleDomain<ColumnHandle> applyFilterToDiscreteSchemas(
            TupleDomain<ColumnHandle> tupleDomain,
            ConnectorExpressionEvaluator.Prepared prepared,
            String catalogVariable,
            String schemaVariable,
            List<String> allCatalogs,
            List<String> catalogs,
            Domain schemaDomain)
    {
        Collection<Object> rawValues = schemaDomain.getNullableDiscreteSet().getNonNullValues();
        List<String> candidateSchemas = rawValues.stream()
                .map(value -> ((Slice) value).toStringUtf8())
                .filter(schema -> !isImpossibleObjectName(schema))
                .collect(toImmutableList());
        if (candidateSchemas.isEmpty()) {
            return TupleDomain.none();
        }

        if (catalogVariable == null) {
            Set<String> matchingSchemas = new LinkedHashSet<>();
            for (String schema : candidateSchemas) {
                if (matchesPredicate(prepared, ImmutableMap.of(schemaVariable, toNullableValue(schema)))) {
                    matchingSchemas.add(schema);
                    if (matchingSchemas.size() > MAX_DOMAIN_SIZE) {
                        return tupleDomain;
                    }
                }
            }
            if (matchingSchemas.isEmpty()) {
                return TupleDomain.none();
            }
            if (matchingSchemas.size() == rawValues.size()) {
                return tupleDomain;
            }
            return TupleDomain.withColumnDomains(ImmutableMap.of(SCHEMA_COLUMN, toVarcharDomain(matchingSchemas)));
        }

        if ((long) catalogs.size() * candidateSchemas.size() > MAX_DOMAIN_SIZE * 10L) {
            if (catalogs.size() < allCatalogs.size() && catalogs.size() <= MAX_DOMAIN_SIZE) {
                return TupleDomain.withColumnDomains(ImmutableMap.of(CATALOG_COLUMN, toVarcharDomain(catalogs)));
            }
            return tupleDomain;
        }

        Set<String> matchingCatalogs = new LinkedHashSet<>();
        Set<String> matchingSchemas = new LinkedHashSet<>();
        for (String catalog : catalogs) {
            for (String schema : candidateSchemas) {
                if (matchesPredicate(prepared, ImmutableMap.of(
                        catalogVariable, toNullableValue(catalog),
                        schemaVariable, toNullableValue(schema)))) {
                    matchingCatalogs.add(catalog);
                    matchingSchemas.add(schema);
                    if (matchingCatalogs.size() > MAX_DOMAIN_SIZE || matchingSchemas.size() > MAX_DOMAIN_SIZE) {
                        return tupleDomain;
                    }
                }
            }
        }

        if (matchingSchemas.isEmpty()) {
            return TupleDomain.none();
        }

        ImmutableMap.Builder<ColumnHandle, Domain> domains = ImmutableMap.builder();
        if (matchingCatalogs.size() < allCatalogs.size()) {
            domains.put(CATALOG_COLUMN, toVarcharDomain(matchingCatalogs));
        }
        if (matchingSchemas.size() < rawValues.size()) {
            domains.put(SCHEMA_COLUMN, toVarcharDomain(matchingSchemas));
        }
        Map<ColumnHandle, Domain> narrowedDomains = domains.buildOrThrow();
        if (narrowedDomains.isEmpty()) {
            return tupleDomain;
        }
        return TupleDomain.withColumnDomains(narrowedDomains);
    }

    private TupleDomain<ColumnHandle> applyFilterToListedSchemas(
            Session session,
            TupleDomain<ColumnHandle> tupleDomain,
            ConnectorExpressionEvaluator.Prepared prepared,
            String catalogVariable,
            String schemaVariable,
            List<String> allCatalogs,
            List<String> catalogs,
            Domain schemaDomain)
    {
        Set<String> matchingCatalogs = new LinkedHashSet<>();
        Set<String> matchingSchemas = new LinkedHashSet<>();
        boolean anySchemaPruned = false;

        for (String catalog : catalogs) {
            for (String schema : listSchemas(session, metadata, accessControl, catalog)) {
                if (!schemaDomain.isAll() && !schemaDomain.includesNullableValue(utf8Slice(schema))) {
                    anySchemaPruned = true;
                    continue;
                }

                ImmutableMap.Builder<String, NullableValue> bindings = ImmutableMap.builder();
                if (catalogVariable != null) {
                    bindings.put(catalogVariable, toNullableValue(catalog));
                }
                bindings.put(schemaVariable, toNullableValue(schema));
                if (!matchesPredicate(prepared, bindings.buildOrThrow())) {
                    anySchemaPruned = true;
                    continue;
                }

                matchingCatalogs.add(catalog);
                matchingSchemas.add(schema);
                if (matchingCatalogs.size() > MAX_DOMAIN_SIZE || matchingSchemas.size() > MAX_DOMAIN_SIZE) {
                    return tupleDomain;
                }
            }
        }

        if (matchingSchemas.isEmpty()) {
            return TupleDomain.none();
        }

        if (!anySchemaPruned && matchingCatalogs.size() == allCatalogs.size()) {
            return tupleDomain;
        }

        return TupleDomain.withColumnDomains(ImmutableMap.of(
                CATALOG_COLUMN, toVarcharDomain(matchingCatalogs),
                SCHEMA_COLUMN, toVarcharDomain(matchingSchemas)));
    }

    @Override
    public RecordCursor cursor(
            ConnectorTransactionHandle transactionHandle,
            ConnectorSession connectorSession,
            TupleDomain<Integer> constraint,
            Set<Integer> requiredColumns,
            ConnectorSplit split)
    {
        Builder table = InMemoryRecordSet.builder(METADATA);
        if (constraint.isNone()) {
            return table.build().cursor();
        }

        Session session = ((FullConnectorSession) connectorSession).getSession();
        SystemSplit systemSplit = (SystemSplit) split;

        Domain catalogDomain = constraint.getDomain(0, VARCHAR);
        Domain schemaDomain = constraint.getDomain(1, VARCHAR);
        Domain tableDomain = constraint.getDomain(2, VARCHAR);
        Domain typeDomain = constraint.getDomain(3, VARCHAR);

        if (isImpossibleObjectName(catalogDomain) || isImpossibleObjectName(schemaDomain) || isImpossibleObjectName(tableDomain)) {
            return table.build().cursor();
        }

        Optional<String> schemaFilter = tryGetSingleVarcharValue(schemaDomain);
        Optional<String> tableFilter = tryGetSingleVarcharValue(tableDomain);

        boolean includeTables = typeDomain.includesNullableValue(utf8Slice("TABLE"));
        boolean includeViews = typeDomain.includesNullableValue(utf8Slice("VIEW"));
        if (!includeTables && !includeViews) {
            return table.build().cursor();
        }

        String catalog = systemSplit.getCatalogName().orElseThrow();
        if (schemaFilter.isPresent()) {
            addRelationRows(table, session, catalog, schemaFilter, tableFilter, includeTables, includeViews);
        }
        else if (schemaDomain.isNullableDiscreteSet()) {
            Collection<Object> discreteSchemas = schemaDomain.getNullableDiscreteSet().getNonNullValues();
            if (catalogDomain.isSingleValue() && discreteSchemas.size() <= MAX_DOMAIN_SIZE) {
                for (Object value : discreteSchemas) {
                    String schema = ((Slice) value).toStringUtf8();
                    if (isImpossibleObjectName(schema)) {
                        continue;
                    }
                    addRelationRows(table, session, catalog, Optional.of(schema), tableFilter, includeTables, includeViews);
                }
            }
            else {
                List<String> matchingSchemas = listSchemas(session, metadata, accessControl, catalog).stream()
                        .filter(schema -> !isImpossibleObjectName(schema))
                        .filter(schema -> schemaDomain.includesNullableValue(utf8Slice(schema)))
                        .collect(toImmutableList());
                if (matchingSchemas.size() <= MAX_DOMAIN_SIZE) {
                    for (String schema : matchingSchemas) {
                        addRelationRows(table, session, catalog, Optional.of(schema), tableFilter, includeTables, includeViews);
                    }
                }
                else {
                    addRelationRows(table, session, catalog, Optional.empty(), tableFilter, includeTables, includeViews);
                }
            }
        }
        else {
            addRelationRows(table, session, catalog, Optional.empty(), tableFilter, includeTables, includeViews);
        }
        return table.build().cursor();
    }

    private void addRelationRows(
            Builder table,
            Session session,
            String catalog,
            Optional<String> schemaFilter,
            Optional<String> tableFilter,
            boolean includeTables,
            boolean includeViews)
    {
        QualifiedTablePrefix prefix = tablePrefix(catalog, schemaFilter, tableFilter);

        getRelationTypes(session, metadata, accessControl, prefix).forEach((name, type) -> {
            boolean isView = type == RelationType.VIEW;
            if ((includeTables && !isView) || (includeViews && isView)) {
                table.addRow(tableRow(catalog, name, isView ? "VIEW" : "TABLE"));
            }
        });
    }

    @Override
    public Optional<ConnectorSplitSource> splitSource(ConnectorSession connectorSession, TupleDomain<ColumnHandle> constraint)
    {
        if (constraint.isNone()) {
            return Optional.of(emptySplitSource());
        }

        Domain catalogDomain = constraint.getDomain(CATALOG_COLUMN, VARCHAR);
        if (isImpossibleObjectName(catalogDomain)) {
            return Optional.of(emptySplitSource());
        }

        Session session = ((FullConnectorSession) connectorSession).getSession();
        // This is an implementation of SINGLE_COORDINATOR distribution for this table.
        HostAddress address = currentNode.getHostAndPort();
        List<SystemSplit> splits = listCatalogNames(session, metadata, accessControl, catalogDomain).stream()
                .map(catalog -> new SystemSplit(address, constraint, Optional.of(catalog)))
                .collect(toImmutableList());
        return Optional.of(new FixedSplitSource(splits));
    }

    private static boolean matchesPredicate(ConnectorExpressionEvaluator.Prepared prepared, Map<String, NullableValue> bindings)
    {
        return switch (prepared.tryEvaluate(bindings)) {
            case EvaluationResult.Value(var value) -> Boolean.TRUE.equals(value);
            case EvaluationResult.NoResult _ -> true;
        };
    }

    private static NullableValue toNullableValue(String varcharValue)
    {
        return NullableValue.of(VARCHAR, utf8Slice(varcharValue));
    }

    private static Domain toVarcharDomain(Collection<String> values)
    {
        if (values.isEmpty()) {
            return Domain.none(VARCHAR);
        }
        return Domain.multipleValues(VARCHAR, values.stream()
                .map(Slices::utf8Slice)
                .collect(toImmutableList()));
    }

    private static Object[] tableRow(String catalog, SchemaTableName name, String type)
    {
        return new Object[] {
                catalog, name.getSchemaName(), name.getTableName(), type,
                null, null, null, null, null, null,
        };
    }
}
