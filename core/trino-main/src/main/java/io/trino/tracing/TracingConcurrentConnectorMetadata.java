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
package io.trino.tracing;

import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.Tracer;
import io.trino.spi.connector.CatalogSchemaTableName;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConcurrentConnectorMetadata;
import io.trino.spi.connector.ConnectorMaterializedViewDefinition;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.ConnectorTableSchema;
import io.trino.spi.connector.ConnectorTableVersion;
import io.trino.spi.connector.ConnectorViewDefinition;
import io.trino.spi.connector.ReferencingView;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.statistics.TableStatistics;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static io.trino.tracing.ScopedSpan.scopedSpan;
import static java.util.Objects.requireNonNull;

public class TracingConcurrentConnectorMetadata
        implements ConcurrentConnectorMetadata
{
    private final Tracer tracer;
    private final String catalogName;
    private final ConcurrentConnectorMetadata delegate;

    public TracingConcurrentConnectorMetadata(Tracer tracer, String catalogName, ConcurrentConnectorMetadata delegate)
    {
        this.tracer = requireNonNull(tracer, "tracer is null");
        this.catalogName = requireNonNull(catalogName, "catalogName is null");
        this.delegate = requireNonNull(delegate, "delegate is null");
    }

    @Override
    public Optional<ConnectorMaterializedViewDefinition> getMaterializedView(ConnectorSession session, SchemaTableName viewName)
    {
        Span span = startSpan("getMaterializedView", viewName);
        try (var _ = scopedSpan(span)) {
            return delegate.getMaterializedView(session, viewName);
        }
    }

    @Override
    public Optional<CatalogSchemaTableName> redirectTable(ConnectorSession session, SchemaTableName tableName)
    {
        Span span = startSpan("redirectTable", tableName);
        try (var _ = scopedSpan(span)) {
            return delegate.redirectTable(session, tableName);
        }
    }

    @Override
    public Optional<ConnectorViewDefinition> getView(ConnectorSession session, SchemaTableName viewName)
    {
        Span span = startSpan("getView", viewName);
        try (var _ = scopedSpan(span)) {
            return delegate.getView(session, viewName);
        }
    }

    @Override
    public Optional<ConnectorViewDefinition> getView(ConnectorSession session, SchemaTableName viewName, List<ReferencingView> referencingViews)
    {
        Span span = startSpan("getView", viewName);
        try (var _ = scopedSpan(span)) {
            return delegate.getView(session, viewName, referencingViews);
        }
    }

    @Override
    public ConnectorTableHandle getTableHandle(ConnectorSession session, SchemaTableName tableName, Optional<ConnectorTableVersion> startVersion, Optional<ConnectorTableVersion> endVersion)
    {
        Span span = startSpan("getTableHandle", tableName);
        try (var _ = scopedSpan(span)) {
            return delegate.getTableHandle(session, tableName, startVersion, endVersion);
        }
    }

    @Override
    public ConnectorTableHandle getTableHandle(ConnectorSession session, SchemaTableName tableName, Optional<ConnectorTableVersion> startVersion, Optional<ConnectorTableVersion> endVersion, List<ReferencingView> referencingViews)
    {
        Span span = startSpan("getTableHandle", tableName);
        try (var _ = scopedSpan(span)) {
            return delegate.getTableHandle(session, tableName, startVersion, endVersion, referencingViews);
        }
    }

    @Override
    public ConnectorTableSchema getTableSchema(ConnectorSession session, ConnectorTableHandle table)
    {
        Span span = startSpan("getTableSchema", table);
        try (var _ = scopedSpan(span)) {
            return delegate.getTableSchema(session, table);
        }
    }

    @Override
    public Map<String, ColumnHandle> getColumnHandles(ConnectorSession session, ConnectorTableHandle tableHandle)
    {
        Span span = startSpan("getColumnHandles", tableHandle);
        try (var _ = scopedSpan(span)) {
            return delegate.getColumnHandles(session, tableHandle);
        }
    }

    @Override
    public void prepareTableStatistics(ConnectorSession session, Collection<ConnectorTableHandle> tableHandles)
    {
        Span span = tracer.spanBuilder("ConcurrentConnectorMetadata.prepareTableStatistics")
                .setAttribute(TrinoAttributes.CATALOG, catalogName)
                .startSpan();
        try (var _ = scopedSpan(span)) {
            delegate.prepareTableStatistics(session, tableHandles);
        }
    }

    @Override
    public TableStatistics getTableStatistics(ConnectorSession session, ConnectorTableHandle tableHandle)
    {
        Span span = startSpan("getTableStatistics", tableHandle);
        try (var _ = scopedSpan(span)) {
            return delegate.getTableStatistics(session, tableHandle);
        }
    }

    private Span startSpan(String methodName, SchemaTableName table)
    {
        return tracer.spanBuilder("ConcurrentConnectorMetadata." + methodName)
                .setAttribute(TrinoAttributes.CATALOG, catalogName)
                .setAttribute(TrinoAttributes.SCHEMA, table.getSchemaName())
                .setAttribute(TrinoAttributes.TABLE, table.getTableName())
                .startSpan();
    }

    private Span startSpan(String methodName, ConnectorTableHandle handle)
    {
        Span span = tracer.spanBuilder("ConcurrentConnectorMetadata." + methodName)
                .setAttribute(TrinoAttributes.CATALOG, catalogName)
                .startSpan();
        if (span.isRecording()) {
            span.setAttribute(TrinoAttributes.HANDLE, handle.toString());
        }
        return span;
    }
}
