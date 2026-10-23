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
package io.trino.spi.connector;

import io.trino.spi.Unstable;
import io.trino.spi.statistics.TableStatistics;
import jakarta.annotation.Nullable;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Read-only methods of a {@link ConnectorMetadata} that the engine may call from several threads at
 * once, to look up the tables of a query and their statistics concurrently. See
 * {@link ConnectorMetadata#getConcurrentMetadata()}.
 * <p>
 * Each lookup method must return what the method of the same name on the {@link ConnectorMetadata}
 * returns, because the engine uses the result in place of calling that method, possibly for several
 * calls with the same arguments in the same query. Any combination of the lookup methods may run
 * concurrently, including several calls for the same table.
 */
@Unstable
public interface ConcurrentConnectorMetadata
{
    /**
     * @see ConnectorMetadata#getMaterializedView(ConnectorSession, SchemaTableName)
     */
    Optional<ConnectorMaterializedViewDefinition> getMaterializedView(ConnectorSession session, SchemaTableName viewName);

    /**
     * @see ConnectorMetadata#redirectTable(ConnectorSession, SchemaTableName)
     */
    Optional<CatalogSchemaTableName> redirectTable(ConnectorSession session, SchemaTableName tableName);

    /**
     * @see ConnectorMetadata#getView(ConnectorSession, SchemaTableName)
     */
    Optional<ConnectorViewDefinition> getView(ConnectorSession session, SchemaTableName viewName);

    /**
     * @see ConnectorMetadata#getView(ConnectorSession, SchemaTableName, List)
     */
    default Optional<ConnectorViewDefinition> getView(ConnectorSession session, SchemaTableName viewName, List<ReferencingView> referencingViews)
    {
        return getView(session, viewName);
    }

    /**
     * @see ConnectorMetadata#getTableHandle(ConnectorSession, SchemaTableName, Optional, Optional)
     */
    @Nullable
    ConnectorTableHandle getTableHandle(ConnectorSession session, SchemaTableName tableName, Optional<ConnectorTableVersion> startVersion, Optional<ConnectorTableVersion> endVersion);

    /**
     * @see ConnectorMetadata#getTableHandle(ConnectorSession, SchemaTableName, Optional, Optional, List)
     */
    @Nullable
    default ConnectorTableHandle getTableHandle(ConnectorSession session, SchemaTableName tableName, Optional<ConnectorTableVersion> startVersion, Optional<ConnectorTableVersion> endVersion, List<ReferencingView> referencingViews)
    {
        return getTableHandle(session, tableName, startVersion, endVersion);
    }

    /**
     * @see ConnectorMetadata#getTableSchema(ConnectorSession, ConnectorTableHandle)
     */
    ConnectorTableSchema getTableSchema(ConnectorSession session, ConnectorTableHandle table);

    /**
     * @see ConnectorMetadata#getColumnHandles(ConnectorSession, ConnectorTableHandle)
     */
    Map<String, ColumnHandle> getColumnHandles(ConnectorSession session, ConnectorTableHandle tableHandle);

    /**
     * Called with all the tables whose statistics the engine is about to fetch, before it calls
     * {@link #getTableStatistics} for each of them concurrently. The connector can use it to share
     * work between those calls, for example to read the statistics a table's handles need in one
     * pass. Unlike the lookup methods, it is never called concurrently with another method.
     */
    default void prepareTableStatistics(ConnectorSession session, Collection<ConnectorTableHandle> tableHandles) {}

    /**
     * @see ConnectorMetadata#getTableStatistics(ConnectorSession, ConnectorTableHandle)
     */
    TableStatistics getTableStatistics(ConnectorSession session, ConnectorTableHandle tableHandle);
}
