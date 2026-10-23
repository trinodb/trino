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
package io.trino.metadata;

import com.google.errorprone.annotations.ThreadSafe;
import io.trino.Session;
import io.trino.connector.CatalogHandle;
import io.trino.spi.connector.CatalogSchemaTableName;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConcurrentConnectorMetadata;
import io.trino.spi.connector.ConnectorMaterializedViewDefinition;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.ConnectorTableSchema;
import io.trino.spi.connector.ConnectorViewDefinition;
import io.trino.spi.connector.ReferencingView;
import io.trino.spi.connector.SchemaTableName;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;

import static java.util.Objects.requireNonNullElseGet;

/**
 * Connector metadata of the relations of a query, looked up concurrently before the analysis
 * of the query needs it. Results are kept per session, since the connector results depend on the
 * identity and properties of the session, and a view is analyzed in a session of its own.
 */
@ThreadSafe
final class PrefetchedMetadata
{
    private final Set<RelationKey> requestedRelations = ConcurrentHashMap.newKeySet();
    private final Map<RelationKey, Optional<ConnectorMaterializedViewDefinition>> materializedViews = new ConcurrentHashMap<>();
    private final Map<RelationKey, Optional<CatalogSchemaTableName>> redirections = new ConcurrentHashMap<>();
    private final Map<ReferencedRelationKey, Optional<ConnectorViewDefinition>> views = new ConcurrentHashMap<>();
    private final Map<ReferencedRelationKey, Optional<ConnectorTableHandle>> tableHandles = new ConcurrentHashMap<>();
    private final Map<TableKey, ConnectorTableSchema> tableSchemas = new ConcurrentHashMap<>();
    private final Map<TableKey, Map<String, ColumnHandle>> columnHandles = new ConcurrentHashMap<>();

    public boolean isRequested(Session session, CatalogHandle catalogHandle, SchemaTableName name)
    {
        return requestedRelations.contains(new RelationKey(session, catalogHandle, name));
    }

    /**
     * Calls the connector the way the analysis resolves a relation: a materialized view, else a
     * view unless the name is redirected, else a table with its schema and columns. The lookup
     * stops at the first failure, so the analysis repeats the failed call and reports its failure.
     */
    public void prefetchRelation(Session session, CatalogHandle catalogHandle, ConcurrentConnectorMetadata metadata, SchemaTableName name, List<ReferencingView> referencingViews)
    {
        RelationKey key = new RelationKey(session, catalogHandle, name);
        if (!requestedRelations.add(key)) {
            return;
        }
        ConnectorSession connectorSession = session.toConnectorSession(catalogHandle);

        Optional<ConnectorMaterializedViewDefinition> materializedView = metadata.getMaterializedView(connectorSession, name);
        materializedViews.put(key, materializedView);
        if (materializedView.isPresent()) {
            return;
        }

        Optional<CatalogSchemaTableName> redirection = metadata.redirectTable(connectorSession, name);
        redirections.put(key, redirection);
        if (redirection.isPresent()) {
            // the redirection target may be in another catalog, which must be registered with the query first
            return;
        }

        Optional<ConnectorViewDefinition> view = metadata.getView(connectorSession, name, referencingViews);
        views.put(new ReferencedRelationKey(key, referencingViews), view);
        if (view.isPresent()) {
            return;
        }

        ConnectorTableHandle tableHandle = metadata.getTableHandle(connectorSession, name, Optional.empty(), Optional.empty(), referencingViews);
        tableHandles.put(new ReferencedRelationKey(key, referencingViews), Optional.ofNullable(tableHandle));
        if (tableHandle == null) {
            return;
        }

        TableKey tableKey = new TableKey(session, catalogHandle, tableHandle);
        tableSchemas.put(tableKey, metadata.getTableSchema(connectorSession, tableHandle));
        columnHandles.put(tableKey, metadata.getColumnHandles(connectorSession, tableHandle));
    }

    public Optional<ConnectorMaterializedViewDefinition> getMaterializedView(Session session, CatalogHandle catalogHandle, SchemaTableName name, Supplier<Optional<ConnectorMaterializedViewDefinition>> loader)
    {
        return requireNonNullElseGet(materializedViews.get(new RelationKey(session, catalogHandle, name)), loader);
    }

    public Optional<CatalogSchemaTableName> redirectTable(Session session, CatalogHandle catalogHandle, SchemaTableName name, Supplier<Optional<CatalogSchemaTableName>> loader)
    {
        return requireNonNullElseGet(redirections.get(new RelationKey(session, catalogHandle, name)), loader);
    }

    public Optional<ConnectorViewDefinition> getView(Session session, CatalogHandle catalogHandle, SchemaTableName name, List<ReferencingView> referencingViews, Supplier<Optional<ConnectorViewDefinition>> loader)
    {
        return requireNonNullElseGet(views.get(new ReferencedRelationKey(new RelationKey(session, catalogHandle, name), referencingViews)), loader);
    }

    public Optional<ConnectorTableHandle> getTableHandle(Session session, CatalogHandle catalogHandle, SchemaTableName name, List<ReferencingView> referencingViews, Supplier<Optional<ConnectorTableHandle>> loader)
    {
        return requireNonNullElseGet(tableHandles.get(new ReferencedRelationKey(new RelationKey(session, catalogHandle, name), referencingViews)), loader);
    }

    public ConnectorTableSchema getTableSchema(Session session, CatalogHandle catalogHandle, ConnectorTableHandle tableHandle, Supplier<ConnectorTableSchema> loader)
    {
        return requireNonNullElseGet(tableSchemas.get(new TableKey(session, catalogHandle, tableHandle)), loader);
    }

    public Map<String, ColumnHandle> getColumnHandles(Session session, CatalogHandle catalogHandle, ConnectorTableHandle tableHandle, Supplier<Map<String, ColumnHandle>> loader)
    {
        return requireNonNullElseGet(columnHandles.get(new TableKey(session, catalogHandle, tableHandle)), loader);
    }

    // Session does not override equals, so results are only shared by lookups in the same session
    private record RelationKey(Session session, CatalogHandle catalogHandle, SchemaTableName name) {}

    // connectors may answer view and table lookups differently depending on the referencing views
    private record ReferencedRelationKey(RelationKey relation, List<ReferencingView> referencingViews) {}

    private record TableKey(Session session, CatalogHandle catalogHandle, ConnectorTableHandle tableHandle) {}
}
