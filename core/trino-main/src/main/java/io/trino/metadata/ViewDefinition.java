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

import com.google.common.hash.Hasher;
import com.google.common.hash.Hashing;
import io.trino.spi.connector.CatalogSchemaName;
import io.trino.spi.connector.ConnectorViewDefinition;
import io.trino.spi.connector.MaterializedViewFreshness.SourceView;
import io.trino.spi.security.Identity;
import io.trino.sql.tree.LongLiteral;
import io.trino.sql.tree.NodeLocation;
import io.trino.sql.tree.Query;
import io.trino.sql.tree.QueryPeriod;

import java.util.List;
import java.util.Optional;

import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.sql.util.AstUtils.preOrder;
import static java.util.Objects.requireNonNull;

public class ViewDefinition
{
    private final String originalSql;
    private final Optional<String> catalog;
    private final Optional<String> schema;
    private final List<ViewColumn> columns;
    private final Optional<String> comment;
    private final Optional<Identity> runAsIdentity;
    private final List<CatalogSchemaName> path;

    public ViewDefinition(
            String originalSql,
            Optional<String> catalog,
            Optional<String> schema,
            List<ViewColumn> columns,
            Optional<String> comment,
            Optional<Identity> runAsIdentity,
            List<CatalogSchemaName> path)
    {
        this.originalSql = requireNonNull(originalSql, "originalSql is null");
        this.catalog = requireNonNull(catalog, "catalog is null");
        this.schema = requireNonNull(schema, "schema is null");
        this.columns = List.copyOf(requireNonNull(columns, "columns is null"));
        this.comment = requireNonNull(comment, "comment is null");
        this.runAsIdentity = requireNonNull(runAsIdentity, "runAsIdentity is null");
        this.path = requireNonNull(path, "path is null");
        checkArgument(schema.isEmpty() || catalog.isPresent(), "catalog must be present if schema is present");
        checkArgument(!columns.isEmpty(), "columns list is empty");
    }

    public String getOriginalSql()
    {
        return originalSql;
    }

    public Optional<String> getCatalog()
    {
        return catalog;
    }

    public Optional<String> getSchema()
    {
        return schema;
    }

    public List<ViewColumn> getColumns()
    {
        return columns;
    }

    public Optional<String> getComment()
    {
        return comment;
    }

    public boolean isRunAsInvoker()
    {
        return runAsIdentity.isEmpty();
    }

    public Optional<Identity> getRunAsIdentity()
    {
        return runAsIdentity;
    }

    public List<CatalogSchemaName> getPath()
    {
        return path;
    }

    public SourceView sourceView(QualifiedObjectName name, Optional<Query> query)
    {
        return new SourceView(name.asCatalogSchemaTableName(), this instanceof MaterializedViewDefinition, fingerprint(), query.flatMap(this::fingerprintWithoutVersion));
    }

    public String fingerprint()
    {
        Hasher hasher = definitionHasher();
        hashString(hasher, originalSql);
        return hasher.hash().toString();
    }

    private Optional<String> fingerprintWithoutVersion(Query query)
    {
        // Only the version of a single table can be accounted for by an incremental scan.
        List<QueryPeriod> periods = preOrder(query)
                .filter(QueryPeriod.class::isInstance)
                .map(QueryPeriod.class::cast)
                .toList();
        if (periods.size() != 1 || periods.getFirst().getRangeType() != QueryPeriod.RangeType.VERSION ||
                !(periods.getFirst().getEnd().orElseThrow() instanceof LongLiteral version)) {
            return Optional.empty();
        }

        // Use the parsed literal's location, not a textual replacement that could also match a filter or a string.
        NodeLocation location = version.getLocation().orElseThrow();
        int lineStart = 0;
        for (int line = 1; line < location.line(); line++) {
            lineStart = originalSql.indexOf('\n', lineStart) + 1;
        }
        int start = originalSql.offsetByCodePoints(lineStart, location.column() - 1);
        if (!originalSql.startsWith(version.getValue(), start)) {
            return Optional.empty();
        }
        Hasher hasher = definitionHasher();
        hashString(hasher, originalSql.substring(0, start));
        hashString(hasher, originalSql.substring(start + version.getValue().length()));
        return Optional.of(hasher.hash().toString());
    }

    private Hasher definitionHasher()
    {
        Hasher hasher = Hashing.sha256().newHasher();
        hashString(hasher, catalog.orElse(""));
        hashString(hasher, schema.orElse(""));
        hashString(hasher, runAsIdentity.map(Identity::getUser).orElse(""));
        hasher.putInt(path.size());
        for (CatalogSchemaName element : path) {
            hashString(hasher, element.getCatalogName());
            hashString(hasher, element.getSchemaName());
        }
        hasher.putInt(columns.size());
        for (ViewColumn column : columns) {
            hashString(hasher, column.name());
            hashString(hasher, column.type().getId());
        }
        return hasher;
    }

    private static void hashString(Hasher hasher, String value)
    {
        hasher.putInt(value.length()).putUnencodedChars(value);
    }

    public ConnectorViewDefinition toConnectorViewDefinition()
    {
        return new ConnectorViewDefinition(
                originalSql,
                catalog,
                schema,
                columns.stream()
                        .map(column -> new ConnectorViewDefinition.ViewColumn(column.name(), column.type(), column.comment()))
                        .collect(toImmutableList()),
                comment,
                runAsIdentity.map(Identity::getUser),
                runAsIdentity.isEmpty(),
                path);
    }

    @Override
    public String toString()
    {
        return toStringHelper(this).omitNullValues()
                .add("originalSql", originalSql)
                .add("catalog", catalog.orElse(null))
                .add("schema", schema.orElse(null))
                .add("columns", columns)
                .add("comment", comment.orElse(null))
                .add("runAsIdentity", runAsIdentity.orElse(null))
                .add("path", path)
                .toString();
    }
}
