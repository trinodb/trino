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

import com.google.common.base.Suppliers;
import com.google.common.collect.ImmutableList;
import io.trino.Session;
import io.trino.metadata.Metadata;
import io.trino.metadata.QualifiedTablePrefix;
import io.trino.metadata.ViewInfo;
import io.trino.security.AccessControl;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.connector.RelationType;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.security.AccessDeniedException;
import io.trino.spi.security.GrantInfo;
import io.trino.spi.security.RoleGrant;
import io.trino.spi.security.TrinoPrincipal;
import io.trino.spi.type.Collation;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarcharType;

import java.util.ArrayDeque;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Queue;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.IntStream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.connector.informationschema.InformationSchemaMetadata.defaultPrefixes;
import static io.trino.connector.informationschema.InformationSchemaMetadata.isTablesEnumeratingTable;
import static io.trino.metadata.MetadataListing.getRelationTypes;
import static io.trino.metadata.MetadataListing.getViews;
import static io.trino.metadata.MetadataListing.listSchemas;
import static io.trino.metadata.MetadataListing.listTableColumns;
import static io.trino.metadata.MetadataListing.listTablePrivileges;
import static io.trino.metadata.MetadataListing.listTables;
import static io.trino.spi.security.PrincipalType.USER;
import static io.trino.spi.type.Collation.UCS_BASIC;
import static io.trino.spi.type.TypeUtils.writeNativeValue;
import static io.trino.type.collation.CollationRegistry.collationRegistry;
import static java.util.Objects.requireNonNull;

public class InformationSchemaPageSource
        implements ConnectorPageSource
{
    // the SQL name of the character set of character strings
    private static final String CHARACTER_SET = "UTF8";

    private final Session session;
    private final Metadata metadata;
    private final AccessControl accessControl;

    private final String catalogName;
    private final InformationSchemaTable table;
    private final Set<String> requiredColumns;
    private final Supplier<Iterator<QualifiedTablePrefix>> prefixIterator;
    private final OptionalLong limit;

    private final List<Type> types;
    private final Queue<Page> pages = new ArrayDeque<>();
    private final PageBuilder pageBuilder;
    private final Function<Page, Page> projection;
    private final MemoryContext memoryContext;

    private long recordCount;
    private long completedBytes;
    private long pagesMemoryUsageBytes;
    private boolean closed;

    public InformationSchemaPageSource(
            Session session,
            Metadata metadata,
            AccessControl accessControl,
            InformationSchemaTableHandle tableHandle,
            List<ColumnHandle> columns,
            MemoryContext memoryContext)
    {
        this.session = requireNonNull(session, "session is null");
        this.metadata = requireNonNull(metadata, "metadata is null");
        this.accessControl = requireNonNull(accessControl, "accessControl is null");
        requireNonNull(tableHandle, "tableHandle is null");
        requireNonNull(columns, "columns is null");

        requiredColumns = columns.stream()
                .map(columnHandle -> (InformationSchemaColumnHandle) columnHandle)
                .map(InformationSchemaColumnHandle::columnName)
                .collect(toImmutableSet());

        catalogName = tableHandle.catalogName();
        table = tableHandle.table();
        prefixIterator = Suppliers.memoize(() -> {
            Set<QualifiedTablePrefix> prefixes = tableHandle.prefixes();
            if (tableHandle.limit().isEmpty()) {
                // no limit is used, therefore it doesn't make sense to split information schema query into smaller ones
                return prefixes.iterator();
            }

            if (isTablesEnumeratingTable(table)) {
                if (prefixes.equals(defaultPrefixes(catalogName))) {
                    prefixes = metadata.listSchemaNames(session, catalogName).stream()
                            .map(schema -> new QualifiedTablePrefix(catalogName, schema))
                            .collect(toImmutableSet());
                }
            }
            else {
                checkArgument(prefixes.equals(defaultPrefixes(catalogName)), "Catalog-wise tables have prefixes other than the default one");
            }
            return prefixes.iterator();
        });
        limit = tableHandle.limit();

        List<ColumnMetadata> columnMetadata = table.getTableMetadata().getColumns();

        types = columnMetadata.stream()
                .map(ColumnMetadata::getType)
                .collect(toImmutableList());

        pageBuilder = new PageBuilder(types);

        Map<String, Integer> columnNameToChannel = IntStream.range(0, columnMetadata.size())
                .boxed()
                .collect(toImmutableMap(i -> columnMetadata.get(i).getName(), Function.identity()));

        int[] channels = columns.stream()
                .map(columnHandle -> (InformationSchemaColumnHandle) columnHandle)
                .mapToInt(columnHandle -> columnNameToChannel.get(columnHandle.columnName()))
                .toArray();

        projection = page -> page.getColumns(channels);

        this.memoryContext = requireNonNull(memoryContext, "memoryContext is null");
        updateMemoryUsage();
    }

    @Override
    public long getCompletedBytes()
    {
        return completedBytes;
    }

    @Override
    public long getReadTimeNanos()
    {
        return 0;
    }

    @Override
    public boolean isFinished()
    {
        return closed ||
                (pages.isEmpty() && (!prefixIterator.get().hasNext() || isLimitExhausted()));
    }

    @Override
    public SourcePage getNextSourcePage()
    {
        if (isFinished()) {
            return null;
        }

        if (pages.isEmpty()) {
            buildPages();
        }

        Page page = pages.poll();

        if (page == null) {
            updateMemoryUsage();
            return null;
        }

        pagesMemoryUsageBytes -= page.getRetainedSizeInBytes();
        updateMemoryUsage();
        Page outputPage = projection.apply(page);
        completedBytes += outputPage.getSizeInBytes();
        return SourcePage.create(outputPage);
    }

    @Override
    public void close()
    {
        closed = true;
        pages.clear();
        pagesMemoryUsageBytes = 0;
        // The page builder remains retained; its reservation is released by the context's owner.
        updateMemoryUsage();
    }

    private void buildPages()
    {
        while (pages.isEmpty() && prefixIterator.get().hasNext() && !closed && !isLimitExhausted()) {
            QualifiedTablePrefix prefix = prefixIterator.get().next();
            switch (table) {
                case COLUMNS -> addColumnsRecords(prefix);
                case TABLES -> addTablesRecords(prefix);
                case VIEWS -> addViewsRecords(prefix);
                case SCHEMATA -> addSchemataRecords();
                case TABLE_PRIVILEGES -> addTablePrivilegesRecords(prefix);
                case ROLES -> addRolesRecords();
                case APPLICABLE_ROLES -> addApplicableRolesRecords();
                case ENABLED_ROLES -> addEnabledRolesRecords();
                case COLLATIONS -> addCollationsRecords();
                case CHARACTER_SETS -> addCharacterSetsRecords();
                case COLLATION_CHARACTER_SET_APPLICABILITY -> addCollationCharacterSetApplicabilityRecords();
            }
        }
        if (!prefixIterator.get().hasNext() || isLimitExhausted()) {
            flushPageBuilder();
        }
    }

    // The collation of a character string column, including the default collation, or null for
    // other types; collations are not schema objects, so their catalog and schema are null
    private static String collationName(Type type)
    {
        if (type instanceof VarcharType varcharType) {
            return varcharType.getCollation().name();
        }
        return null;
    }

    private void addColumnsRecords(QualifiedTablePrefix prefix)
    {
        for (Entry<SchemaTableName, List<ColumnMetadata>> entry : listTableColumns(session, metadata, accessControl, prefix).entrySet()) {
            SchemaTableName tableName = entry.getKey();
            long ordinalPosition = 1;

            for (ColumnMetadata column : entry.getValue()) {
                if (column.isHidden()) {
                    continue;
                }
                addRecord(
                        prefix.getCatalogName(),
                        tableName.getSchemaName(),
                        tableName.getTableName(),
                        column.getName(),
                        ordinalPosition,
                        column.getDefaultValue().orElse(null),
                        column.isNullable() ? "YES" : "NO",
                        column.getType().getDisplayName(),
                        null,
                        null,
                        collationName(column.getType()),
                        column.getComment().orElse(null),
                        column.getExtraInfo().orElse(null),
                        column.getComment().orElse(null));
                ordinalPosition++;
                if (isLimitExhausted()) {
                    return;
                }
            }
        }
    }

    private void addTablesRecords(QualifiedTablePrefix prefix)
    {
        boolean needsTableType = requiredColumns.contains("table_type");
        Set<SchemaTableName> relations;
        Set<SchemaTableName> views;
        if (needsTableType) {
            Map<SchemaTableName, RelationType> relationTypes = getRelationTypes(session, metadata, accessControl, prefix);
            relations = relationTypes.keySet();
            views = relationTypes.entrySet().stream()
                    .filter(entry -> entry.getValue() == RelationType.VIEW)
                    .map(Entry::getKey)
                    .collect(toImmutableSet());
        }
        else {
            relations = listTables(session, metadata, accessControl, prefix);
            views = Set.of();
        }
        // TODO (https://github.com/trinodb/trino/issues/8207) define a type for materialized views

        for (SchemaTableName name : relations) {
            String type = null;
            if (needsTableType) {
                // if table and view names overlap, the view wins
                type = views.contains(name) ? "VIEW" : "BASE TABLE";
            }
            addRecord(
                    prefix.getCatalogName(),
                    name.getSchemaName(),
                    name.getTableName(),
                    type,
                    null);
            if (isLimitExhausted()) {
                return;
            }
        }
    }

    private void addViewsRecords(QualifiedTablePrefix prefix)
    {
        for (Entry<SchemaTableName, ViewInfo> entry : getViews(session, metadata, accessControl, prefix).entrySet()) {
            addRecord(
                    prefix.getCatalogName(),
                    entry.getKey().getSchemaName(),
                    entry.getKey().getTableName(),
                    entry.getValue().getOriginalSql());
            if (isLimitExhausted()) {
                return;
            }
        }
    }

    private void addSchemataRecords()
    {
        for (String schema : listSchemas(session, metadata, accessControl, catalogName)) {
            addRecord(catalogName, schema);
            if (isLimitExhausted()) {
                return;
            }
        }
    }

    private void addTablePrivilegesRecords(QualifiedTablePrefix prefix)
    {
        List<GrantInfo> grants = ImmutableList.copyOf(listTablePrivileges(session, metadata, accessControl, prefix));
        for (GrantInfo grant : grants) {
            addRecord(
                    grant.getGrantor().map(TrinoPrincipal::getPrincipalName).orElse(null),
                    grant.getGrantor().map(principal -> principal.getType().toString()).orElse(null),
                    grant.getGrantee().getPrincipalName(),
                    grant.getGrantee().getType().toString(),
                    prefix.getCatalogName(),
                    grant.getSchemaTableName().getSchemaName(),
                    grant.getSchemaTableName().getTableName(),
                    grant.getPrivilegeInfo().getPrivilege().name(),
                    grant.getPrivilegeInfo().isGrantOption() ? "YES" : "NO",
                    grant.getWithHierarchy().map(withHierarchy -> withHierarchy ? "YES" : "NO").orElse(null));
            if (isLimitExhausted()) {
                return;
            }
        }
    }

    private void addRolesRecords()
    {
        Optional<String> catalogName = metadata.isCatalogManagedSecurity(session, this.catalogName) ? Optional.of(this.catalogName) : Optional.empty();
        try {
            accessControl.checkCanShowRoles(session.toSecurityContext(), catalogName);
        }
        catch (AccessDeniedException exception) {
            return;
        }

        for (String role : metadata.listRoles(session, catalogName)) {
            addRecord(role);
            if (isLimitExhausted()) {
                return;
            }
        }
    }

    private void addApplicableRolesRecords()
    {
        Optional<String> catalogName = metadata.isCatalogManagedSecurity(session, this.catalogName) ? Optional.of(this.catalogName) : Optional.empty();
        for (RoleGrant grant : metadata.listApplicableRoles(session, new TrinoPrincipal(USER, session.getUser()), catalogName)) {
            addRecord(
                    grant.getGrantee().getPrincipalName(),
                    grant.getGrantee().getType().toString(),
                    grant.getRoleName(),
                    grant.isGrantable() ? "YES" : "NO");
            if (isLimitExhausted()) {
                return;
            }
        }
    }

    // Collations and the character set are not schema objects, so their catalog and schema are null
    private void addCollationsRecords()
    {
        for (String name : collationRegistry().collationNames()) {
            addRecord(null, null, name, collationRegistry().isPadSpace(Collation.of(name)) ? "PAD SPACE" : "NO PAD");
            if (isLimitExhausted()) {
                return;
            }
        }
    }

    // Character strings have one character set: Unicode, encoded as UTF-8
    private void addCharacterSetsRecords()
    {
        addRecord(null, null, CHARACTER_SET, "UCS", CHARACTER_SET, null, null, UCS_BASIC.name());
    }

    private void addCollationCharacterSetApplicabilityRecords()
    {
        for (String name : collationRegistry().collationNames()) {
            addRecord(null, null, name, null, null, CHARACTER_SET);
            if (isLimitExhausted()) {
                return;
            }
        }
    }

    private void addEnabledRolesRecords()
    {
        for (String role : metadata.listEnabledRoles(session, catalogName)) {
            addRecord(role);
            if (isLimitExhausted()) {
                return;
            }
        }
    }

    private void addRecord(Object... values)
    {
        pageBuilder.declarePosition();
        for (int i = 0; i < types.size(); i++) {
            writeNativeValue(types.get(i), pageBuilder.getBlockBuilder(i), values[i] instanceof String string ? utf8Slice(string) : values[i]);
        }
        if (pageBuilder.isFull()) {
            flushPageBuilder();
        }
        recordCount++;
    }

    private void flushPageBuilder()
    {
        if (!pageBuilder.isEmpty()) {
            Page page = pageBuilder.build();
            pages.add(page);
            pagesMemoryUsageBytes += page.getRetainedSizeInBytes();
            pageBuilder.reset();
            updateMemoryUsage();
        }
    }

    private void updateMemoryUsage()
    {
        memoryContext.setBytes(pagesMemoryUsageBytes + pageBuilder.getRetainedSizeInBytes());
    }

    private boolean isLimitExhausted()
    {
        return limit.isPresent() && recordCount >= limit.orElseThrow();
    }
}
