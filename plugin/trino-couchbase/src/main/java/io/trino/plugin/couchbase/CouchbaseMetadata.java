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
package io.trino.plugin.couchbase;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ConnectorMetadata;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.ConnectorTableMetadata;
import io.trino.spi.connector.ConnectorTableVersion;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.connector.TableNotFoundException;
import jakarta.annotation.Nullable;
import jakarta.inject.Inject;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static java.util.Locale.ENGLISH;
import static java.util.Objects.requireNonNull;

public class CouchbaseMetadata
        implements ConnectorMetadata
{
    private final String schemaName;
    private final CouchbaseSchemaProvider schemaProvider;

    @Inject
    public CouchbaseMetadata(CouchbaseConfig config, CouchbaseSchemaProvider schemaProvider)
    {
        // a catalog exposes the single configured scope as its only schema
        this.schemaName = requireNonNull(config, "config is null").getScope().toLowerCase(ENGLISH);
        this.schemaProvider = requireNonNull(schemaProvider, "schemaProvider is null");
    }

    @Override
    public List<String> listSchemaNames(ConnectorSession session)
    {
        return ImmutableList.of(schemaName);
    }

    @Override
    public boolean schemaExists(ConnectorSession session, String schemaName)
    {
        return this.schemaName.equals(schemaName);
    }

    @Override
    public List<SchemaTableName> listTables(ConnectorSession session, Optional<String> schemaName)
    {
        if (schemaName.isPresent() && !schemaExists(session, schemaName.get())) {
            return ImmutableList.of();
        }
        return schemaProvider.listCollections().stream()
                .map(collection -> new SchemaTableName(this.schemaName, collection.toLowerCase(ENGLISH)))
                .collect(toImmutableList());
    }

    @Nullable
    @Override
    public ConnectorTableHandle getTableHandle(ConnectorSession session, SchemaTableName tableName, Optional<ConnectorTableVersion> startVersion, Optional<ConnectorTableVersion> endVersion)
    {
        if (startVersion.isPresent() || endVersion.isPresent()) {
            throw new TrinoException(NOT_SUPPORTED, "This connector does not support versioned tables");
        }
        if (!schemaExists(session, tableName.getSchemaName())) {
            return null;
        }
        return schemaProvider.findCollection(tableName.getTableName())
                .map(collection -> new CouchbaseTableHandle(tableName, collection))
                .orElse(null);
    }

    @Override
    public ConnectorTableMetadata getTableMetadata(ConnectorSession session, ConnectorTableHandle table)
    {
        CouchbaseTableHandle handle = (CouchbaseTableHandle) table;
        return new ConnectorTableMetadata(handle.schemaTableName(), columnHandles(handle).stream()
                .map(CouchbaseColumnHandle::columnMetadata)
                .collect(toImmutableList()));
    }

    @Override
    public Map<String, ColumnHandle> getColumnHandles(ConnectorSession session, ConnectorTableHandle tableHandle)
    {
        ImmutableMap.Builder<String, ColumnHandle> columns = ImmutableMap.builder();
        for (CouchbaseColumnHandle column : columnHandles((CouchbaseTableHandle) tableHandle)) {
            columns.put(column.name().toLowerCase(ENGLISH), column);
        }
        return columns.buildOrThrow();
    }

    @Override
    public ColumnMetadata getColumnMetadata(ConnectorSession session, ConnectorTableHandle tableHandle, ColumnHandle columnHandle)
    {
        return ((CouchbaseColumnHandle) columnHandle).columnMetadata();
    }

    private List<CouchbaseColumnHandle> columnHandles(CouchbaseTableHandle handle)
    {
        if (schemaProvider.findCollection(handle.schemaTableName().getTableName()).isEmpty()) {
            throw new TableNotFoundException(handle.schemaTableName());
        }
        return schemaProvider.getSchema(handle.collection()).columns().stream()
                .map(CouchbaseTableSchema.Column::toColumnHandle)
                .collect(toImmutableList());
    }
}
