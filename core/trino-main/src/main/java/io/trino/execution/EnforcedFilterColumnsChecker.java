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
package io.trino.execution;

import com.google.common.collect.ImmutableSet;
import io.trino.Session;
import io.trino.metadata.QualifiedObjectName;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.CatalogSchemaTableName;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.SchemaTableName;
import io.trino.sql.PlannerContext;
import io.trino.sql.analyzer.Analysis;
import io.trino.sql.analyzer.Field;
import io.trino.sql.analyzer.RelationType;
import io.trino.sql.analyzer.ResolvedField;
import io.trino.sql.planner.SimplePlanVisitor;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.tree.Expression;
import io.trino.sql.tree.NodeRef;
import io.trino.sql.tree.QualifiedName;
import io.trino.sql.tree.Query;
import io.trino.sql.tree.QuerySpecification;
import io.trino.sql.tree.Statement;
import io.trino.sql.tree.Table;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.trino.spi.StandardErrorCode.PERMISSION_DENIED;
import static io.trino.sql.util.AstUtils.preOrder;
import static java.lang.String.format;
import static java.util.Locale.ENGLISH;
import static java.util.Objects.requireNonNull;

public class EnforcedFilterColumnsChecker
{
    private final EnforcedFilterColumnsConfig config;

    public EnforcedFilterColumnsChecker(EnforcedFilterColumnsConfig config)
    {
        this.config = requireNonNull(config, "config is null");
    }

    public void validate(Analysis analysis, PlanNode plan, Session session, PlannerContext plannerContext)
    {
        if (config.getEnforcedFilterColumns().isEmpty()) {
            return;
        }

        Set<TableColumn> columnsReferencedInWhere = extractColumnsReferencedInWhere(analysis);
        plan.accept(new SimplePlanVisitor<Void>()
        {
            @Override
            public Void visitTableScan(TableScanNode node, Void context)
            {
                CatalogSchemaTableName tableName = plannerContext.getMetadata().getTableName(session, node.getTable());
                SchemaTableName schemaTableName = tableName.getSchemaTableName();
                String catalogName = tableName.getCatalogName();
                String schemaName = schemaTableName.getSchemaName();
                String table = schemaTableName.getTableName();

                Set<String> enforcedFilterColumns = config.getEnforcedFilterColumnsForTable(catalogName, schemaName, table);
                if (enforcedFilterColumns.isEmpty()) {
                    return null;
                }

                Map<String, ColumnHandle> columnHandlesByLowerCase = plannerContext.getMetadata().getColumnHandles(session, node.getTable()).entrySet().stream()
                        .collect(toImmutableMap(
                                entry -> entry.getKey().toLowerCase(ENGLISH),
                                Map.Entry::getValue,
                                (first, _) -> first));
                // Columns that are already constrained by predicates that were pushed into the table scan
                // are considered as referenced, even if the user's query does not filter on them directly.
                Set<ColumnHandle> enforcedColumnHandles = node.getEnforcedConstraint().getDomains()
                        .map(Map::keySet)
                        .orElse(ImmutableSet.of());

                List<String> missingColumns = new ArrayList<>();
                for (String enforcedColumn : enforcedFilterColumns) {
                    String normalizedColumn = enforcedColumn.toLowerCase(ENGLISH);
                    ColumnHandle columnHandle = columnHandlesByLowerCase.get(normalizedColumn);
                    if (columnHandle == null) {
                        // The configured column does not exist in this table, so it cannot be required for this scan.
                        continue;
                    }

                    boolean referencedInWhere = columnsReferencedInWhere.contains(new TableColumn(catalogName, schemaName, table, normalizedColumn));
                    if (!referencedInWhere && !enforcedColumnHandles.contains(columnHandle)) {
                        missingColumns.add(format("%s.%s.%s.%s", catalogName, schemaName, table, enforcedColumn));
                    }
                }

                if (!missingColumns.isEmpty()) {
                    throw new TrinoException(
                            PERMISSION_DENIED,
                            format(
                                    "Enforced columns %s must be referenced in the WHERE clause when querying table %s",
                                    missingColumns,
                                    tableName));
                }
                return null;
            }
        }, null);
    }

    private static Set<TableColumn> extractColumnsReferencedInWhere(Analysis analysis)
    {
        Statement statement = analysis.getStatement();
        if (statement == null) {
            return ImmutableSet.of();
        }

        Map<NodeRef<Expression>, ResolvedField> columnReferences = analysis.getColumnReferenceFields();
        Map<String, Query> viewQueries = collectExpandedViewQueries(analysis, statement);

        ImmutableSet.Builder<TableColumn> columns = ImmutableSet.builder();
        Set<String> resolvingViews = new HashSet<>();
        collectWhereClauseColumns(analysis, columnReferences, viewQueries, statement, columns, resolvingViews);
        for (Query viewQuery : viewQueries.values()) {
            collectWhereClauseColumns(analysis, columnReferences, viewQueries, viewQuery, columns, resolvingViews);
        }
        return columns.build();
    }

    private static void collectWhereClauseColumns(
            Analysis analysis,
            Map<NodeRef<Expression>, ResolvedField> columnReferences,
            Map<String, Query> viewQueries,
            Statement node,
            ImmutableSet.Builder<TableColumn> columns,
            Set<String> resolvingViews)
    {
        preOrder(node)
                .filter(QuerySpecification.class::isInstance)
                .map(QuerySpecification.class::cast)
                .forEach(querySpecification -> {
                    Expression where = analysis.getWhere(querySpecification);
                    if (where == null) {
                        return;
                    }

                    preOrder(where)
                            .filter(Expression.class::isInstance)
                            .map(Expression.class::cast)
                            .forEach(expression -> {
                                ResolvedField resolvedField = columnReferences.get(NodeRef.of(expression));
                                if (resolvedField == null) {
                                    return;
                                }
                                resolveFieldToTableColumns(analysis, viewQueries, resolvedField.getField(), columns, resolvingViews);
                            });
                });
    }

    private static void resolveFieldToTableColumns(
            Analysis analysis,
            Map<String, Query> viewQueries,
            Field field,
            ImmutableSet.Builder<TableColumn> columns,
            Set<String> resolvingViews)
    {
        Optional<QualifiedObjectName> originTable = field.getOriginTable();
        Optional<String> originColumn = field.getOriginColumnName();
        if (originTable.isEmpty() || originColumn.isEmpty()) {
            return;
        }

        QualifiedObjectName table = originTable.get();
        String viewKey = viewKey(table.catalogName(), table.schemaName(), table.objectName());
        Query viewQuery = viewQueries.get(viewKey);
        if (viewQuery == null || !resolvingViews.add(viewKey)) {
            columns.add(new TableColumn(table.catalogName(), table.schemaName(), table.objectName(), originColumn.get()));
            return;
        }

        try {
            // The column originates from a view: resolve it to the columns of the underlying tables
            RelationType viewOutput = analysis.getOutputDescriptor(viewQuery);
            viewOutput.getVisibleFields().stream()
                    .filter(viewField -> viewField.getName().filter(originColumn.get()::equalsIgnoreCase).isPresent())
                    .forEach(viewField -> resolveFieldToTableColumns(analysis, viewQueries, viewField, columns, resolvingViews));
        }
        finally {
            resolvingViews.remove(viewKey);
        }
    }

    private static Map<String, Query> collectExpandedViewQueries(Analysis analysis, Statement statement)
    {
        Map<String, Query> viewQueries = new LinkedHashMap<>();
        Set<NodeRef<Statement>> processed = new HashSet<>();
        List<Statement> toProcess = new ArrayList<>();
        toProcess.add(statement);

        while (!toProcess.isEmpty()) {
            Statement current = toProcess.removeLast();
            if (!processed.add(NodeRef.of(current))) {
                continue;
            }

            preOrder(current)
                    .filter(Table.class::isInstance)
                    .map(Table.class::cast)
                    .forEach(table -> {
                        Query viewQuery = analysis.getNamedQuery(table);
                        if (viewQuery == null) {
                            return;
                        }
                        // Only stored views are registered with a fully qualified relation name;
                        // common table expressions are registered with their plain name.
                        QualifiedName relationName = analysis.getRelationName(table);
                        if (relationName == null || relationName.getParts().size() != 3) {
                            return;
                        }
                        String key = viewKey(relationName.getParts().get(0), relationName.getParts().get(1), relationName.getParts().get(2));
                        if (viewQueries.putIfAbsent(key, viewQuery) == null) {
                            toProcess.add(viewQuery);
                        }
                    });
        }
        return viewQueries;
    }

    private static String viewKey(String catalogName, String schemaName, String objectName)
    {
        return catalogName.toLowerCase(ENGLISH) + "." + schemaName.toLowerCase(ENGLISH) + "." + objectName.toLowerCase(ENGLISH);
    }

    private record TableColumn(String catalogName, String schemaName, String tableName, String columnName)
    {
        private TableColumn
        {
            catalogName = catalogName.toLowerCase(ENGLISH);
            schemaName = schemaName.toLowerCase(ENGLISH);
            tableName = tableName.toLowerCase(ENGLISH);
            columnName = columnName.toLowerCase(ENGLISH);
        }
    }
}
