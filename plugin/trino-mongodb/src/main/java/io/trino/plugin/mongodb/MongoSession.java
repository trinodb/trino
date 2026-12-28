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
package io.trino.plugin.mongodb;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Supplier;
import com.google.common.base.Suppliers;
import com.google.common.cache.Cache;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import com.google.common.collect.Ordering;
import com.google.common.collect.Streams;
import com.google.common.primitives.Primitives;
import com.google.common.primitives.Shorts;
import com.google.common.primitives.SignedBytes;
import com.google.common.util.concurrent.UncheckedExecutionException;
import com.mongodb.DBRef;
import com.mongodb.MongoCommandException;
import com.mongodb.MongoNamespace;
import com.mongodb.client.FindIterable;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoCursor;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.MongoIterable;
import com.mongodb.client.model.Collation;
import com.mongodb.client.model.DeleteOptions;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.IndexOptions;
import com.mongodb.client.model.Updates;
import com.mongodb.client.result.DeleteResult;
import io.airlift.log.Logger;
import io.airlift.slice.Slice;
import io.trino.cache.EvictableCacheBuilder;
import io.trino.spi.HostAddress;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.RelationColumnsMetadata;
import io.trino.spi.connector.RelationCommentMetadata;
import io.trino.spi.connector.SchemaNotFoundException;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.connector.TableNotFoundException;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.CharType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Decimals;
import io.trino.spi.type.Int128;
import io.trino.spi.type.IntegerType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeManager;
import io.trino.spi.type.VarcharType;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.bson.types.Binary;
import org.bson.types.Decimal128;
import org.bson.types.ObjectId;

import java.io.Closeable;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.Date;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.function.UnaryOperator;
import java.util.stream.IntStream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Throwables.throwIfInstanceOf;
import static com.google.common.base.Verify.verify;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.mongodb.client.model.Projections.excludeId;
import static com.mongodb.client.model.Projections.fields;
import static com.mongodb.client.model.Projections.include;
import static io.trino.plugin.mongodb.MongoErrorCode.MONGODB_CLUSTER_ERROR;
import static io.trino.plugin.mongodb.MongoNetworkErrorTranslator.translateNetworkErrors;
import static io.trino.plugin.mongodb.ObjectIdType.OBJECT_ID;
import static io.trino.plugin.mongodb.ptf.Query.parseFilter;
import static io.trino.spi.HostAddress.fromParts;
import static io.trino.spi.StandardErrorCode.SCHEMA_NOT_EMPTY;
import static io.trino.spi.predicate.FloatingPointValueSet.boundedRanges;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.Chars.padSpaces;
import static io.trino.spi.type.DateTimeEncoding.unpackMillisUtc;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TimeType.TIME_MILLIS;
import static io.trino.spi.type.TimestampType.TIMESTAMP_MILLIS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MILLIS;
import static io.trino.spi.type.Timestamps.MICROSECONDS_PER_SECOND;
import static io.trino.spi.type.Timestamps.NANOSECONDS_PER_MICROSECOND;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_NANOSECOND;
import static io.trino.spi.type.Timestamps.roundDiv;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VarcharType.createUnboundedVarcharType;
import static java.lang.Float.intBitsToFloat;
import static java.lang.Math.floorDiv;
import static java.lang.Math.floorMod;
import static java.lang.Math.toIntExact;
import static java.lang.String.format;
import static java.time.ZoneOffset.UTC;
import static java.util.Locale.ENGLISH;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.stream.Collectors.toList;
import static java.util.stream.Collectors.toSet;

public class MongoSession
        implements Closeable
{
    private static final Logger log = Logger.get(MongoSession.class);
    private static final Set<String> SYSTEM_DATABASES = Set.of("admin", "local", "config");
    private static final List<String> SYSTEM_TABLES = Arrays.asList("system.indexes", "system.users", "system.version", "system.views");

    private static final String TABLE_NAME_KEY = "table";
    private static final String COMMENT_KEY = "comment";
    private static final String FIELDS_KEY = "fields";
    private static final String FIELDS_NAME_KEY = "name";
    private static final String FIELDS_TYPE_KEY = "type";
    private static final String FIELDS_HIDDEN_KEY = "hidden";

    private static final Document EMPTY_DOCUMENT = new Document();

    private static final String AND_OP = "$and";
    private static final String OR_OP = "$or";

    private static final String EQ_OP = "$eq";
    private static final String NOT_EQ_OP = "$ne";
    private static final String GTE_OP = "$gte";
    private static final String GT_OP = "$gt";
    private static final String LT_OP = "$lt";
    private static final String LTE_OP = "$lte";
    private static final String IN_OP = "$in";

    public static final String DATABASE_NAME = "databaseName";
    public static final String COLLECTION_NAME = "collectionName";
    public static final String ID = "id";

    // The 'simple' locale is the default collection in MongoDB. The locale doesn't allow specifying other fields (e.g. numericOrdering)
    // https://www.mongodb.com/docs/manual/reference/collation/
    private static final Collation SIMPLE_COLLATION = Collation.builder().locale("simple").build();
    private static final Map<String, Object> AUTHORIZED_LIST_COLLECTIONS_COMMAND = ImmutableMap.<String, Object>builder()
            .put("listCollections", 1.0)
            .put("nameOnly", true)
            .put("authorizedCollections", true)
            .buildOrThrow();

    private static final Ordering<MongoColumnHandle> COLUMN_HANDLE_ORDERING = Ordering
            .from(Comparator.comparingInt(columnHandle -> columnHandle.dereferenceNames().size()));

    private final TypeManager typeManager;
    private final Supplier<MongoClient> client;

    private final String schemaCollection;
    private final boolean caseInsensitiveNameMatching;
    private final int cursorBatchSize;

    private final Cache<SchemaTableName, MongoTable> tableCache;
    private final String implicitPrefix;

    public MongoSession(TypeManager typeManager, Supplier<MongoClient> client, MongoClientConfig config)
    {
        this.typeManager = requireNonNull(typeManager, "typeManager is null");
        requireNonNull(client, "client is null");
        this.client = Suppliers.memoize(() -> translateNetworkErrors(client.get()));
        this.schemaCollection = requireNonNull(config.getSchemaCollection(), "config.getSchemaCollection() is null");
        this.caseInsensitiveNameMatching = config.isCaseInsensitiveNameMatching();
        this.cursorBatchSize = config.getCursorBatchSize();
        this.implicitPrefix = requireNonNull(config.getImplicitRowFieldPrefix(), "config.getImplicitRowFieldPrefix() is null");

        this.tableCache = EvictableCacheBuilder.newBuilder()
                .expireAfterWrite(1, MINUTES)  // TODO: Configure
                .build();
    }

    @Override
    public void close()
    {
        // Close the shared MongoClient instance that was created lazily
        getClient().close();
    }

    public List<HostAddress> getAddresses()
    {
        return getClient().getClusterDescription().getServerDescriptions().stream()
                .map(description -> fromParts(description.getAddress().getHost(), description.getAddress().getPort()))
                .collect(toImmutableList());
    }

    public List<String> getAllSchemas()
    {
        return Streams.stream(listDatabaseNames())
                .filter(schema -> !SYSTEM_DATABASES.contains(schema))
                .map(schema -> schema.toLowerCase(ENGLISH))
                .collect(toImmutableList());
    }

    public void createSchema(String schemaName)
    {
        // Put an empty schema collection because MongoDB doesn't support a database without collections
        getClient().getDatabase(schemaName).createCollection(schemaCollection);
    }

    public void dropSchema(String schemaName, boolean cascade)
    {
        MongoDatabase database = getClient().getDatabase(toRemoteSchemaName(schemaName));
        if (!cascade) {
            try (MongoCursor<String> collections = database.listCollectionNames().cursor()) {
                while (collections.hasNext()) {
                    if (collections.next().equals(schemaCollection)) {
                        continue;
                    }
                    throw new TrinoException(SCHEMA_NOT_EMPTY, "Cannot drop non-empty schema '%s'".formatted(schemaName));
                }
            }
        }
        database.drop();
    }

    public Set<String> getAllTables(String schema)
            throws SchemaNotFoundException
    {
        String schemaName = toRemoteSchemaName(schema);
        ImmutableSet.Builder<String> builder = ImmutableSet.builder();

        builder.addAll(ImmutableList.copyOf(listCollectionNames(schemaName)).stream()
                .filter(name -> !name.equals(schemaCollection))
                .filter(name -> !SYSTEM_TABLES.contains(name))
                .collect(toSet()));
        builder.addAll(getTableMetadataNames(schemaName));

        return builder.build().stream()
                .map(name -> name.toLowerCase(ENGLISH))
                .collect(toImmutableSet());
    }

    public List<RelationColumnsMetadata> listRelationColumns(Optional<String> schemaName, UnaryOperator<Set<SchemaTableName>> relationFilter)
    {
        try {
            return doListRelationColumns(schemaName, relationFilter);
        }
        catch (MongoCommandException e) {
            throw new TrinoException(MONGODB_CLUSTER_ERROR, e);
        }
    }

    private List<RelationColumnsMetadata> doListRelationColumns(Optional<String> schemaName, UnaryOperator<Set<SchemaTableName>> relationFilter)
    {
        Map<String, SchemaTableMetadata> schemas = loadSchemaTableMetadata(
                schemaName,
                fields(include(TABLE_NAME_KEY, FIELDS_KEY), excludeId()));
        Set<SchemaTableName> allowedTables = relationFilter.apply(collectCandidateTables(schemas));

        ImmutableList.Builder<RelationColumnsMetadata> relationColumns = ImmutableList.builder();
        for (SchemaTableName tableName : allowedTables) {
            SchemaTableMetadata schemaMetadata = schemas.get(tableName.getSchemaName());
            if (schemaMetadata == null) {
                continue;
            }
            String remoteTableName = schemaMetadata.resolveRemoteTableName(tableName.getTableName());
            Document tableMeta = schemaMetadata.schemaDocuments().get(remoteTableName);
            if (tableMeta != null) {
                relationColumns.add(RelationColumnsMetadata.forTable(tableName, buildColumnMetadata(tableMeta)));
                continue;
            }
            if (!schemaMetadata.collectionNames().contains(remoteTableName)) {
                continue;
            }
            try {
                Document introspected = getTableMetadata(schemaMetadata.remoteSchemaName(), remoteTableName);
                relationColumns.add(RelationColumnsMetadata.forTable(tableName, buildColumnMetadata(introspected)));
            }
            catch (TableNotFoundException _) {
                // table disappeared during listing operation
            }
        }
        return relationColumns.build();
    }

    public List<RelationCommentMetadata> listRelationComments(Optional<String> schemaName, UnaryOperator<Set<SchemaTableName>> relationFilter)
    {
        try {
            return doListRelationComments(schemaName, relationFilter);
        }
        catch (MongoCommandException e) {
            throw new TrinoException(MONGODB_CLUSTER_ERROR, e);
        }
    }

    private List<RelationCommentMetadata> doListRelationComments(Optional<String> schemaName, UnaryOperator<Set<SchemaTableName>> relationFilter)
    {
        Map<String, SchemaTableMetadata> schemas = loadSchemaTableMetadata(
                schemaName,
                fields(include(TABLE_NAME_KEY, COMMENT_KEY), excludeId()));
        Set<SchemaTableName> allowedTables = relationFilter.apply(collectCandidateTables(schemas));

        ImmutableList.Builder<RelationCommentMetadata> relationComments = ImmutableList.builder();
        for (SchemaTableName tableName : allowedTables) {
            SchemaTableMetadata schemaMetadata = schemas.get(tableName.getSchemaName());
            if (schemaMetadata == null) {
                continue;
            }
            String remoteTableName = schemaMetadata.resolveRemoteTableName(tableName.getTableName());
            Document tableMeta = schemaMetadata.schemaDocuments().get(remoteTableName);
            if (tableMeta != null) {
                relationComments.add(RelationCommentMetadata.forRelation(tableName, getComment(tableMeta)));
            }
            else if (schemaMetadata.collectionNames().contains(remoteTableName)) {
                relationComments.add(RelationCommentMetadata.forRelation(tableName, Optional.empty()));
            }
        }
        return relationComments.build();
    }

    private Map<String, SchemaTableMetadata> loadSchemaTableMetadata(Optional<String> schemaName, Bson projection)
    {
        Map<String, String> remoteSchemas = resolveSchemas(schemaName);
        ImmutableMap.Builder<String, SchemaTableMetadata> schemas = ImmutableMap.builderWithExpectedSize(remoteSchemas.size());
        for (Entry<String, String> entry : remoteSchemas.entrySet()) {
            String trinoSchemaName = entry.getKey();
            String remoteSchemaName = entry.getValue();
            List<String> allCollections = listCollectionNames(remoteSchemaName);
            Map<String, Document> schemaDocuments = readTableMetadataDocuments(remoteSchemaName, projection);

            Set<String> collectionNames = ImmutableSet.copyOf(allCollections);
            ImmutableSet.Builder<String> candidateTableNames = ImmutableSet.builder();
            for (String collectionName : allCollections) {
                if (!collectionName.equals(schemaCollection) && !SYSTEM_TABLES.contains(collectionName)) {
                    candidateTableNames.add(collectionName.toLowerCase(ENGLISH));
                }
            }
            for (String tableName : schemaDocuments.keySet()) {
                candidateTableNames.add(tableName.toLowerCase(ENGLISH));
            }

            Map<String, String> remoteTableNamesByLowerCase = new HashMap<>();
            if (caseInsensitiveNameMatching) {
                for (String collectionName : allCollections) {
                    remoteTableNamesByLowerCase.putIfAbsent(collectionName.toLowerCase(ENGLISH), collectionName);
                }
            }

            schemas.put(trinoSchemaName, new SchemaTableMetadata(
                    remoteSchemaName,
                    collectionNames,
                    candidateTableNames.build(),
                    ImmutableMap.copyOf(remoteTableNamesByLowerCase),
                    schemaDocuments));
        }
        return schemas.buildOrThrow();
    }

    private Map<String, String> resolveSchemas(Optional<String> schemaName)
    {
        if (schemaName.isPresent()) {
            String trinoSchemaName = schemaName.get();
            return ImmutableMap.of(trinoSchemaName, toRemoteSchemaName(trinoSchemaName));
        }

        Map<String, String> schemas = new LinkedHashMap<>();
        for (String remoteSchemaName : listDatabaseNames()) {
            if (SYSTEM_DATABASES.contains(remoteSchemaName)) {
                continue;
            }
            String trinoSchemaName = remoteSchemaName.toLowerCase(ENGLISH);
            if (caseInsensitiveNameMatching) {
                String resolvedRemoteSchemaName = SYSTEM_DATABASES.contains(trinoSchemaName) ? trinoSchemaName : remoteSchemaName;
                schemas.putIfAbsent(trinoSchemaName, resolvedRemoteSchemaName);
            }
            else if (remoteSchemaName.equals(trinoSchemaName)) {
                schemas.putIfAbsent(trinoSchemaName, remoteSchemaName);
            }
        }
        return ImmutableMap.copyOf(schemas);
    }

    private static Set<SchemaTableName> collectCandidateTables(Map<String, SchemaTableMetadata> schemas)
    {
        ImmutableSet.Builder<SchemaTableName> candidates = ImmutableSet.builder();
        for (Entry<String, SchemaTableMetadata> entry : schemas.entrySet()) {
            String trinoSchemaName = entry.getKey();
            for (String tableName : entry.getValue().candidateTableNames()) {
                candidates.add(new SchemaTableName(trinoSchemaName, tableName));
            }
        }
        return candidates.build();
    }

    private List<ColumnMetadata> buildColumnMetadata(Document tableMeta)
    {
        return getColumnMetadata(tableMeta).stream()
                .map(columnMetadata -> buildColumnHandle(columnMetadata).toColumnMetadata())
                .collect(toImmutableList());
    }

    public MongoTable getTable(SchemaTableName tableName)
            throws TableNotFoundException
    {
        try {
            return tableCache.get(tableName, () -> loadTableSchema(tableName));
        }
        catch (ExecutionException | UncheckedExecutionException e) {
            Throwable cause = e.getCause();
            if (cause != null) {
                throwIfInstanceOf(cause, TrinoException.class);
                if (cause instanceof MongoCommandException) {
                    throw new TrinoException(MONGODB_CLUSTER_ERROR, cause);
                }
            }
            throw new RuntimeException(e);
        }
    }

    public void createTable(RemoteTableName name, List<MongoColumnHandle> columns, Optional<String> comment)
    {
        if (getAllSchemas().stream().noneMatch(schemaName -> schemaName.equalsIgnoreCase(name.databaseName()))) {
            throw new SchemaNotFoundException(name.databaseName());
        }
        createTableMetadata(name, columns, comment);
        getClient().getDatabase(name.databaseName()).createCollection(name.collectionName());
    }

    public void dropTable(RemoteTableName remoteTableName)
    {
        deleteTableMetadata(remoteTableName);
        getCollection(remoteTableName).drop();

        tableCache.invalidate(new SchemaTableName(remoteTableName.databaseName(), remoteTableName.collectionName()));
    }

    public void setTableComment(MongoTableHandle table, Optional<String> comment)
    {
        String remoteSchemaName = table.remoteTableName().databaseName();
        String remoteTableName = table.remoteTableName().collectionName();

        Document metadata = getTableMetadata(remoteSchemaName, remoteTableName);
        metadata.append(COMMENT_KEY, comment.orElse(null));

        getClient().getDatabase(remoteSchemaName).getCollection(schemaCollection)
                .findOneAndReplace(new Document(TABLE_NAME_KEY, remoteTableName), metadata);

        tableCache.invalidate(table.schemaTableName());
    }

    public void setColumnComment(MongoTableHandle table, String columnName, Optional<String> comment)
    {
        String remoteSchemaName = table.remoteTableName().databaseName();
        String remoteTableName = table.remoteTableName().collectionName();

        Document metadata = getTableMetadata(remoteSchemaName, remoteTableName);

        ImmutableList.Builder<Document> columns = ImmutableList.builder();
        for (Document column : getColumnMetadata(metadata)) {
            if (column.getString(FIELDS_NAME_KEY).equals(columnName)) {
                column.append(COMMENT_KEY, comment.orElse(null));
            }
            columns.add(column);
        }

        metadata.append(FIELDS_KEY, columns.build());

        getClient().getDatabase(remoteSchemaName).getCollection(schemaCollection)
                .findOneAndReplace(new Document(TABLE_NAME_KEY, remoteTableName), metadata);

        tableCache.invalidate(table.schemaTableName());
    }

    public void renameTable(MongoTableHandle table, SchemaTableName newName)
    {
        String oldSchemaName = table.remoteTableName().databaseName();
        String oldTableName = table.remoteTableName().collectionName();
        String newSchemaName = toRemoteSchemaName(newName.getSchemaName());

        // Schema collection should always have the source table definition
        MongoCollection<Document> oldSchema = getClient().getDatabase(oldSchemaName).getCollection(schemaCollection);
        Document tableDefinition = oldSchema.findOneAndDelete(new Document(TABLE_NAME_KEY, oldTableName));
        requireNonNull(tableDefinition, "Table definition not found in schema collection: " + oldTableName);

        MongoCollection<Document> newSchema = getClient().getDatabase(newSchemaName).getCollection(schemaCollection);
        tableDefinition.append(TABLE_NAME_KEY, newName.getTableName());
        newSchema.insertOne(tableDefinition);

        // Need to check explicitly because the old collection may not exist when it doesn't have any data
        if (collectionExists(getClient().getDatabase(oldSchemaName), oldTableName)) {
            getCollection(table.remoteTableName()).renameCollection(new MongoNamespace(newSchemaName, newName.getTableName()));
        }

        tableCache.invalidate(table.schemaTableName());
    }

    public void addColumn(MongoTableHandle table, ColumnMetadata columnMetadata)
    {
        String remoteSchemaName = table.remoteTableName().databaseName();
        String remoteTableName = table.remoteTableName().collectionName();

        Document metadata = getTableMetadata(remoteSchemaName, remoteTableName);

        List<Document> columns = new ArrayList<>(getColumnMetadata(metadata));

        Document newColumn = new Document();
        newColumn.append(FIELDS_NAME_KEY, columnMetadata.getName());
        newColumn.append(FIELDS_TYPE_KEY, columnMetadata.getType().getDisplayName());
        columnMetadata.getComment()
                .ifPresent(comment -> newColumn.append(COMMENT_KEY, comment));
        newColumn.append(FIELDS_HIDDEN_KEY, false);
        columns.add(newColumn);

        metadata.append(FIELDS_KEY, columns);

        MongoDatabase db = getClient().getDatabase(remoteSchemaName);
        MongoCollection<Document> schema = db.getCollection(schemaCollection);
        schema.findOneAndReplace(new Document(TABLE_NAME_KEY, remoteTableName), metadata);

        tableCache.invalidate(table.schemaTableName());
    }

    public void renameColumn(MongoTableHandle table, String source, String target)
    {
        String remoteSchemaName = table.remoteTableName().databaseName();
        String remoteTableName = table.remoteTableName().collectionName();

        Document metadata = getTableMetadata(remoteSchemaName, remoteTableName);

        List<Document> columns = getColumnMetadata(metadata).stream()
                .map(document -> {
                    if (document.getString(FIELDS_NAME_KEY).equals(source)) {
                        document.put(FIELDS_NAME_KEY, target);
                    }
                    return document;
                })
                .collect(toImmutableList());

        metadata.append(FIELDS_KEY, columns);

        MongoDatabase database = getClient().getDatabase(remoteSchemaName);
        MongoCollection<Document> schema = database.getCollection(schemaCollection);
        schema.findOneAndReplace(new Document(TABLE_NAME_KEY, remoteTableName), metadata);

        database.getCollection(remoteTableName)
                .updateMany(Filters.empty(), Updates.rename(source, target));

        tableCache.invalidate(table.schemaTableName());
    }

    public void dropColumn(MongoTableHandle table, String columnName)
    {
        String remoteSchemaName = table.remoteTableName().databaseName();
        String remoteTableName = table.remoteTableName().collectionName();

        Document metadata = getTableMetadata(remoteSchemaName, remoteTableName);

        List<Document> columns = getColumnMetadata(metadata).stream()
                .filter(document -> !document.getString(FIELDS_NAME_KEY).equals(columnName))
                .collect(toImmutableList());

        metadata.append(FIELDS_KEY, columns);

        MongoDatabase database = getClient().getDatabase(remoteSchemaName);
        MongoCollection<Document> schema = database.getCollection(schemaCollection);
        schema.findOneAndReplace(new Document(TABLE_NAME_KEY, remoteTableName), metadata);

        database.getCollection(remoteTableName)
                .updateMany(Filters.empty(), Updates.unset(columnName));

        tableCache.invalidate(table.schemaTableName());
    }

    public void setColumnType(MongoTableHandle table, String columnName, Type type)
    {
        String remoteSchemaName = table.remoteTableName().databaseName();
        String remoteTableName = table.remoteTableName().collectionName();

        Document metadata = getTableMetadata(remoteSchemaName, remoteTableName);

        List<Document> columns = getColumnMetadata(metadata).stream()
                .map(document -> {
                    if (document.getString(FIELDS_NAME_KEY).equals(columnName)) {
                        document.put(FIELDS_TYPE_KEY, type.getDisplayName());
                        return document;
                    }
                    return document;
                })
                .collect(toImmutableList());

        metadata.replace(FIELDS_KEY, columns);

        getClient().getDatabase(remoteSchemaName).getCollection(schemaCollection)
                .findOneAndReplace(new Document(TABLE_NAME_KEY, remoteTableName), metadata);

        tableCache.invalidate(table.schemaTableName());
    }

    private MongoTable loadTableSchema(SchemaTableName schemaTableName)
            throws TableNotFoundException
    {
        RemoteTableName remoteSchemaTableName = toRemoteSchemaTableName(schemaTableName);
        String remoteSchemaName = remoteSchemaTableName.databaseName();
        String remoteTableName = remoteSchemaTableName.collectionName();

        Document tableMeta = getTableMetadata(remoteSchemaName, remoteTableName);

        ImmutableList.Builder<MongoColumnHandle> columnHandles = ImmutableList.builder();

        for (Document columnMetadata : getColumnMetadata(tableMeta)) {
            MongoColumnHandle columnHandle = buildColumnHandle(columnMetadata);
            columnHandles.add(columnHandle);
        }

        MongoTableHandle tableHandle = new MongoTableHandle(schemaTableName, remoteSchemaTableName, Optional.empty());
        return new MongoTable(tableHandle, columnHandles.build(), getIndexes(remoteSchemaName, remoteTableName), getComment(tableMeta));
    }

    private MongoColumnHandle buildColumnHandle(Document columnMeta)
    {
        String name = columnMeta.getString(FIELDS_NAME_KEY);
        String typeString = columnMeta.getString(FIELDS_TYPE_KEY);
        boolean hidden = columnMeta.getBoolean(FIELDS_HIDDEN_KEY, false);
        String comment = columnMeta.getString(COMMENT_KEY);

        Type type = typeManager.fromSqlType(typeString);

        return new MongoColumnHandle(name, ImmutableList.of(), type, hidden, false, Optional.ofNullable(comment));
    }

    private List<Document> getColumnMetadata(Document doc)
    {
        if (!doc.containsKey(FIELDS_KEY)) {
            return ImmutableList.of();
        }

        return (List<Document>) doc.get(FIELDS_KEY);
    }

    private static Optional<String> getComment(Document doc)
    {
        return Optional.ofNullable(doc.getString(COMMENT_KEY));
    }

    public MongoCollection<Document> getCollection(RemoteTableName remoteTableName)
    {
        return getClient().getDatabase(remoteTableName.databaseName()).getCollection(remoteTableName.collectionName());
    }

    public List<MongoIndex> getIndexes(String schemaName, String tableName)
    {
        if (isView(schemaName, tableName)) {
            return ImmutableList.of();
        }
        MongoCollection<Document> collection = getClient().getDatabase(schemaName).getCollection(tableName);
        return MongoIndex.parse(collection.listIndexes());
    }

    public long deleteDocuments(RemoteTableName remoteTableName, TupleDomain<ColumnHandle> constraint)
    {
        Document filter = buildQuery(constraint);
        log.debug("Delete documents: collection: %s, filter: %s", remoteTableName, filter);

        DeleteResult result = getCollection(remoteTableName).deleteMany(filter, new DeleteOptions().collation(SIMPLE_COLLATION));
        return result.getDeletedCount();
    }

    public MongoCursor<Document> execute(MongoTableHandle tableHandle, List<MongoColumnHandle> columns)
    {
        Set<MongoColumnHandle> projectedColumns = tableHandle.projectedColumns();
        checkArgument(projectedColumns.isEmpty() || projectedColumns.containsAll(columns), "projectedColumns must be empty or equal to columns");

        Document projection = buildProjection(columns, implicitPrefix);

        MongoCollection<Document> collection = getCollection(tableHandle.remoteTableName());
        Document filter = buildFilter(tableHandle);
        FindIterable<Document> iterable = collection.find(filter).projection(projection).collation(SIMPLE_COLLATION);
        tableHandle.limit().ifPresent(iterable::limit);
        log.debug("Find documents: collection: %s, filter: %s, projection: %s", tableHandle.schemaTableName(), filter, projection);

        if (cursorBatchSize != 0) {
            iterable.batchSize(cursorBatchSize);
        }

        return iterable.iterator();
    }

    @VisibleForTesting
    static Document buildProjection(List<MongoColumnHandle> columns, String implicitPrefix)
    {
        Document output = new Document();

        // _id is always projected by mongodb unless its explicitly excluded.
        // We exclude it explicitly at the start and later include it if its present within columns list.
        // https://www.mongodb.com/docs/drivers/java/sync/current/fundamentals/builders/projections/#exclusion-of-_id
        output.append("_id", 0);

        // Starting in MongoDB 4.4, it is illegal to project an embedded document with any of the embedded document's fields
        // (https://www.mongodb.com/docs/manual/reference/limits/#mongodb-limit-Projection-Restrictions). So, Project only sufficient columns.
        for (MongoColumnHandle column : projectSufficientColumns(columns)) {
            if (column.dereferenceNames().stream().anyMatch(columnName -> TypeUtils.isImplicitRowField(columnName, implicitPrefix))) {
                // Add parent field for implicit column
                output.append(column.baseName(), 1);
            }
            else {
                output.append(column.getQualifiedName(), 1);
            }
        }

        return output;
    }

    /**
     * Creates a set of sufficient columns for the input projected columns. For example,
     * if input {@param columns} include columns "a.b" and "a.b.c", then they will be projected from a single column "a.b".
     */
    public static List<MongoColumnHandle> projectSufficientColumns(List<MongoColumnHandle> columnHandles)
    {
        List<MongoColumnHandle> sortedColumnHandles = COLUMN_HANDLE_ORDERING.sortedCopy(columnHandles);
        List<MongoColumnHandle> sufficientColumns = new ArrayList<>();
        for (MongoColumnHandle column : sortedColumnHandles) {
            if (!parentColumnExists(sufficientColumns, column)) {
                sufficientColumns.add(column);
            }
        }
        return sufficientColumns;
    }

    private static boolean parentColumnExists(List<MongoColumnHandle> existingColumns, MongoColumnHandle column)
    {
        for (MongoColumnHandle existingColumn : existingColumns) {
            List<String> existingColumnDereferenceNames = existingColumn.dereferenceNames();
            verify(column.dereferenceNames().size() >= existingColumnDereferenceNames.size(),
                    "Selected column's dereference size must be greater than or equal to the existing column's dereference size");
            if (existingColumn.baseName().equals(column.baseName())
                    && column.dereferenceNames().subList(0, existingColumnDereferenceNames.size()).equals(existingColumnDereferenceNames)) {
                return true;
            }
        }
        return false;
    }

    static Document buildFilter(MongoTableHandle table)
    {
        // Use $and operator because Document.putAll method overwrites existing entries where the key already exists
        ImmutableList.Builder<Document> filter = ImmutableList.builder();
        table.filter().ifPresent(json -> filter.add(parseFilter(json)));
        filter.add(buildQuery(table.constraint()));
        return andPredicate(filter.build());
    }

    @VisibleForTesting
    static Document buildQuery(TupleDomain<ColumnHandle> tupleDomain)
    {
        ImmutableList.Builder<Document> queryBuilder = ImmutableList.builder();
        if (tupleDomain.getDomains().isPresent()) {
            for (Entry<ColumnHandle, Domain> entry : tupleDomain.getDomains().get().entrySet()) {
                MongoColumnHandle column = (MongoColumnHandle) entry.getKey();
                Optional<Document> predicate = buildPredicate(column, entry.getValue());
                predicate.ifPresent(queryBuilder::add);
            }
        }

        List<Document> query = queryBuilder.build();
        return query.isEmpty() ? EMPTY_DOCUMENT : andPredicate(query);
    }

    private static Optional<Document> buildPredicate(MongoColumnHandle column, Domain domain)
    {
        String name = column.getQualifiedName();
        Type type = column.type();
        if (domain.getValues().isNone() && domain.isNullAllowed()) {
            return Optional.of(documentOf(name, isNullPredicate()));
        }
        if (domain.getValues().isAll() && !domain.isNullAllowed()) {
            return Optional.of(documentOf(name, isNotNullPredicate()));
        }

        List<Object> singleValues = new ArrayList<>();
        List<Document> disjuncts = new ArrayList<>();
        // BSON accepts infinities. Keep the lower infinity bound because MongoDB orders NaN before numbers.
        for (Range range : boundedRanges(domain.getValues()).getOrderedRanges()) {
            if (range.isSingleValue()) {
                Optional<Object> translated = translateValue(range.getSingleValue(), type);
                if (translated.isEmpty()) {
                    return Optional.empty();
                }
                singleValues.add(translated.get());
            }
            else {
                Document rangeConjuncts = new Document();
                if (!range.isLowUnbounded()) {
                    Optional<Object> translated = translateValue(range.getLowBoundedValue(), type);
                    if (translated.isEmpty()) {
                        return Optional.empty();
                    }
                    rangeConjuncts.put(range.isLowInclusive() ? GTE_OP : GT_OP, translated.get());
                }
                if (!range.isHighUnbounded()) {
                    Optional<Object> translated = translateValue(range.getHighBoundedValue(), type);
                    if (translated.isEmpty()) {
                        return Optional.empty();
                    }
                    rangeConjuncts.put(range.isHighInclusive() ? LTE_OP : LT_OP, translated.get());
                }
                // If rangeConjuncts is null, then the range was ALL, which should already have been checked for
                verify(!rangeConjuncts.isEmpty());
                disjuncts.add(rangeConjuncts);
            }
        }

        // Add back all of the possible single values either as an equality or an IN predicate
        if (singleValues.size() == 1) {
            disjuncts.add(documentOf(EQ_OP, singleValues.get(0)));
        }
        else if (singleValues.size() > 1) {
            disjuncts.add(documentOf(IN_OP, singleValues));
        }

        if (domain.isNullAllowed()) {
            disjuncts.add(isNullPredicate());
        }

        return Optional.of(orPredicate(disjuncts.stream()
                .map(disjunct -> new Document(name, disjunct))
                .collect(toImmutableList())));
    }

    private static Optional<Object> translateValue(Object trinoNativeValue, Type type)
    {
        requireNonNull(trinoNativeValue, "trinoNativeValue is null");
        requireNonNull(type, "type is null");
        checkArgument(Primitives.wrap(type.getJavaType()).isInstance(trinoNativeValue), "%s (%s) is not a valid representation for %s", trinoNativeValue, trinoNativeValue.getClass(), type);

        if (type == BOOLEAN) {
            return Optional.of(trinoNativeValue);
        }

        if (type == TINYINT) {
            return Optional.of((long) SignedBytes.checkedCast(((Long) trinoNativeValue)));
        }

        if (type == SMALLINT) {
            return Optional.of((long) Shorts.checkedCast(((Long) trinoNativeValue)));
        }

        if (type == IntegerType.INTEGER) {
            return Optional.of((long) toIntExact(((Long) trinoNativeValue)));
        }

        if (type == BIGINT) {
            return Optional.of(trinoNativeValue);
        }

        if (type == REAL) {
            return Optional.of(intBitsToFloat(toIntExact((long) trinoNativeValue)));
        }

        if (type == DOUBLE) {
            return Optional.of(trinoNativeValue);
        }

        if (type instanceof DecimalType decimalType) {
            if (decimalType.isShort()) {
                return Optional.of(Decimal128.parse(Decimals.toString((long) trinoNativeValue, decimalType.getScale())));
            }
            return Optional.of(Decimal128.parse(Decimals.toString((Int128) trinoNativeValue, decimalType.getScale())));
        }

        if (type instanceof ObjectIdType) {
            return Optional.of(new ObjectId(((Slice) trinoNativeValue).getBytes()));
        }

        if (type instanceof CharType charType) {
            Slice slice = padSpaces(((Slice) trinoNativeValue), charType);
            return Optional.of(slice.toStringUtf8());
        }

        if (type instanceof VarcharType) {
            return Optional.of(((Slice) trinoNativeValue).toStringUtf8());
        }

        if (type == DATE) {
            long days = (long) trinoNativeValue;
            return Optional.of(LocalDate.ofEpochDay(days));
        }

        if (type == TIME_MILLIS) {
            long picos = (long) trinoNativeValue;
            return Optional.of(LocalTime.ofNanoOfDay(roundDiv(picos, PICOSECONDS_PER_NANOSECOND)));
        }

        if (type == TIMESTAMP_MILLIS) {
            long epochMicros = (long) trinoNativeValue;
            long epochSecond = floorDiv(epochMicros, MICROSECONDS_PER_SECOND);
            int nanoFraction = floorMod(epochMicros, MICROSECONDS_PER_SECOND) * NANOSECONDS_PER_MICROSECOND;
            Instant instant = Instant.ofEpochSecond(epochSecond, nanoFraction);
            return Optional.of(LocalDateTime.ofInstant(instant, UTC));
        }

        if (type == TIMESTAMP_TZ_MILLIS) {
            long millisUtc = unpackMillisUtc((long) trinoNativeValue);
            Instant instant = Instant.ofEpochMilli(millisUtc);
            return Optional.of(LocalDateTime.ofInstant(instant, UTC));
        }

        return Optional.empty();
    }

    private static Document documentOf(String key, Object value)
    {
        return new Document(key, value);
    }

    private static Document orPredicate(List<Document> values)
    {
        checkState(!values.isEmpty());
        if (values.size() == 1) {
            return values.get(0);
        }
        return new Document(OR_OP, values);
    }

    private static Document andPredicate(List<Document> values)
    {
        checkState(!values.isEmpty());
        if (values.size() == 1) {
            return values.get(0);
        }
        return new Document(AND_OP, values);
    }

    private static Document isNullPredicate()
    {
        return documentOf(EQ_OP, null);
    }

    private static Document isNotNullPredicate()
    {
        return documentOf(NOT_EQ_OP, null);
    }

    // Internal Schema management
    private Document getTableMetadata(String schemaName, String tableName)
            throws TableNotFoundException
    {
        MongoDatabase db = getClient().getDatabase(schemaName);
        MongoCollection<Document> schema = db.getCollection(schemaCollection);

        Document doc = schema
                .find(new Document(TABLE_NAME_KEY, tableName)).first();

        if (doc == null) {
            if (!collectionExists(db, tableName)) {
                throw new TableNotFoundException(new SchemaTableName(schemaName, tableName), format("Table '%s.%s' not found", schemaName, tableName), null);
            }
            Document metadata = new Document(TABLE_NAME_KEY, tableName);
            List<Document> fields = guessTableFields(schemaName, tableName);
            metadata.append(FIELDS_KEY, fields);
            if (!indexExists(schema)) {
                schema.createIndex(new Document(TABLE_NAME_KEY, 1), new IndexOptions().unique(true));
            }

            if (!fields.isEmpty()) {
                schema.insertOne(metadata);
            }

            return metadata;
        }

        return doc;
    }

    public boolean collectionExists(MongoDatabase db, String collectionName)
    {
        for (String name : listCollectionNames(db.getName())) {
            if (name.equals(collectionName)) {
                return true;
            }
        }
        return false;
    }

    private boolean indexExists(MongoCollection<Document> schemaCollection)
    {
        return MongoIndex.parse(schemaCollection.listIndexes()).stream()
                .anyMatch(index -> index.keys().size() == 1 && TABLE_NAME_KEY.equals(index.keys().get(0).name()));
    }

    private Set<String> getTableMetadataNames(String schemaName)
    {
        try (MongoCursor<Document> cursor = getClient().getDatabase(schemaName).getCollection(schemaCollection)
                .find().projection(new Document(TABLE_NAME_KEY, true)).iterator()) {
            return Streams.stream(cursor)
                    .map(document -> document.getString(TABLE_NAME_KEY))
                    .collect(toImmutableSet());
        }
    }

    private Map<String, Document> readTableMetadataDocuments(String schemaName, Bson projection)
    {
        Map<String, Document> documents = new LinkedHashMap<>();
        try (MongoCursor<Document> cursor = getClient().getDatabase(schemaName).getCollection(schemaCollection)
                .find()
                .projection(projection)
                .iterator()) {
            while (cursor.hasNext()) {
                Document document = cursor.next();
                String tableName = document.getString(TABLE_NAME_KEY);
                if (tableName != null) {
                    documents.putIfAbsent(tableName, document);
                }
            }
        }
        return ImmutableMap.copyOf(documents);
    }

    private void createTableMetadata(RemoteTableName remoteSchemaTableName, List<MongoColumnHandle> columns, Optional<String> tableComment)
    {
        String remoteSchemaName = remoteSchemaTableName.databaseName();
        String remoteTableName = remoteSchemaTableName.collectionName();

        MongoDatabase db = getClient().getDatabase(remoteSchemaName);
        Document metadata = new Document(TABLE_NAME_KEY, remoteTableName);

        ArrayList<Document> fields = new ArrayList<>();
        if (!columns.stream().anyMatch(c -> c.baseName().equals("_id"))) {
            fields.add(new MongoColumnHandle("_id", ImmutableList.of(), OBJECT_ID, true, false, Optional.empty()).getDocument());
        }

        fields.addAll(columns.stream()
                .map(MongoColumnHandle::getDocument)
                .collect(toList()));

        metadata.append(FIELDS_KEY, fields);
        tableComment.ifPresent(comment -> metadata.append(COMMENT_KEY, comment));

        MongoCollection<Document> schema = db.getCollection(schemaCollection);
        if (!indexExists(schema)) {
            schema.createIndex(new Document(TABLE_NAME_KEY, 1), new IndexOptions().unique(true));
        }

        schema.insertOne(metadata);
    }

    private boolean deleteTableMetadata(RemoteTableName remoteTableName)
    {
        MongoDatabase db = getClient().getDatabase(remoteTableName.databaseName());
        if (!collectionExists(db, remoteTableName.collectionName()) &&
                db.getCollection(schemaCollection).find(new Document(TABLE_NAME_KEY, remoteTableName.collectionName())).first().isEmpty()) {
            return false;
        }

        DeleteResult result = db.getCollection(schemaCollection)
                .deleteOne(new Document(TABLE_NAME_KEY, remoteTableName.collectionName()));

        return result.getDeletedCount() == 1;
    }

    private List<Document> guessTableFields(String schemaName, String tableName)
    {
        MongoDatabase db = getClient().getDatabase(schemaName);
        Document doc = db.getCollection(tableName).find().first();
        if (doc == null || doc.isEmpty()) {
            // no records at the collection
            return ImmutableList.of();
        }

        ImmutableList.Builder<Document> builder = ImmutableList.builder();

        for (String key : doc.keySet()) {
            Object value = doc.get(key);
            Optional<Type> fieldType = guessFieldType(value);
            if (fieldType.isPresent()) {
                Document metadata = new Document();
                metadata.append(FIELDS_NAME_KEY, key);
                metadata.append(FIELDS_TYPE_KEY, fieldType.get().getDisplayName());
                metadata.append(
                        FIELDS_HIDDEN_KEY,
                        key.equals("_id") && fieldType.get().equals(OBJECT_ID));

                builder.add(metadata);
            }
            else {
                log.debug("Unable to guess field type from %s : %s", value == null ? "null" : value.getClass().getName(), value);
            }
        }

        return builder.build();
    }

    private Optional<Type> guessFieldType(Object value)
    {
        if (value == null) {
            return Optional.empty();
        }

        Type type = null;
        if (value instanceof String) {
            type = createUnboundedVarcharType();
        }
        if (value instanceof Binary) {
            type = VARBINARY;
        }
        else if (value instanceof Integer || value instanceof Long) {
            type = BIGINT;
        }
        else if (value instanceof Boolean) {
            type = BOOLEAN;
        }
        else if (value instanceof Float || value instanceof Double) {
            type = DOUBLE;
        }
        else if (value instanceof Decimal128 decimal128) {
            BigDecimal decimal;
            try {
                decimal = decimal128.bigDecimalValue();
            }
            catch (ArithmeticException e) {
                return Optional.empty();
            }
            // Java's BigDecimal.precision() returns precision for the unscaled value, so it skips leading zeros for values lower than 1.
            // Trino's (SQL) decimal precision must include leading zeros in values less than 1, and can never be lower than scale.
            int precision = Math.max(decimal.precision(), decimal.scale());
            type = createDecimalType(precision, decimal.scale());
        }
        else if (value instanceof Date) {
            type = TIMESTAMP_MILLIS;
        }
        else if (value instanceof ObjectId) {
            type = OBJECT_ID;
        }
        else if (value instanceof List<?> list) {
            List<Optional<Type>> subTypes = list.stream()
                    .map(this::guessFieldType)
                    .collect(toList());

            if (subTypes.isEmpty() || subTypes.stream().anyMatch(Optional::isEmpty)) {
                return Optional.empty();
            }

            Set<Type> types = subTypes.stream().map(Optional::get).collect(toSet());
            if (types.size() == 1) {
                type = new ArrayType(Iterables.getOnlyElement(types));
            }
            else {
                // TODO: client doesn't handle empty field name row type yet
                type = RowType.from(IntStream.range(0, subTypes.size())
                        .mapToObj(idx -> RowType.field(
                                format("%s%d", implicitPrefix, idx + 1),
                                subTypes.get(idx).get()))
                        .toList());
            }
        }
        else if (value instanceof Document document) {
            List<RowType.Field> fields = new ArrayList<>();

            for (String key : document.keySet()) {
                Optional<Type> fieldType = guessFieldType(document.get(key));
                if (fieldType.isPresent()) {
                    fields.add(RowType.field(key, fieldType.get()));
                }
            }
            if (!fields.isEmpty()) {
                type = RowType.from(fields);
            }
        }
        else if (value instanceof DBRef dbRef) {
            Type idFieldType = guessFieldType(dbRef.getId())
                    .orElseThrow(() -> new UnsupportedOperationException("Unable to guess $id field type of DBRef from: " + dbRef.getId()));

            type = RowType.from(ImmutableList.of(
                    RowType.field(DATABASE_NAME, VARCHAR),
                    RowType.field(COLLECTION_NAME, VARCHAR),
                    RowType.field(ID, idFieldType)));
        }

        return Optional.ofNullable(type);
    }

    public RemoteTableName toRemoteSchemaTableName(SchemaTableName schemaTableName)
    {
        String remoteSchemaName = toRemoteSchemaName(schemaTableName.getSchemaName());
        String remoteTableName = toRemoteTableName(remoteSchemaName, schemaTableName.getTableName());
        return new RemoteTableName(remoteSchemaName, remoteTableName);
    }

    private String toRemoteSchemaName(String schemaName)
    {
        verify(schemaName.equals(schemaName.toLowerCase(ENGLISH)), "schemaName not in lower-case: %s", schemaName);
        if (!caseInsensitiveNameMatching) {
            return schemaName;
        }
        if (SYSTEM_DATABASES.contains(schemaName)) {
            return schemaName;
        }
        for (String remoteSchemaName : listDatabaseNames()) {
            if (schemaName.equals(remoteSchemaName.toLowerCase(ENGLISH))) {
                return remoteSchemaName;
            }
        }
        return schemaName;
    }

    private MongoIterable<String> listDatabaseNames()
    {
        return getClient().listDatabases()
                .nameOnly(true)
                .authorizedDatabasesOnly(true)
                .map(result -> result.getString("name"));
    }

    private String toRemoteTableName(String schemaName, String tableName)
    {
        verify(tableName.equals(tableName.toLowerCase(ENGLISH)), "tableName not in lower-case: %s", tableName);
        if (!caseInsensitiveNameMatching) {
            return tableName;
        }
        for (String remoteTableName : listCollectionNames(schemaName)) {
            if (tableName.equals(remoteTableName.toLowerCase(ENGLISH))) {
                return remoteTableName;
            }
        }
        return tableName;
    }

    private List<String> listCollectionNames(String databaseName)
    {
        MongoDatabase database = getClient().getDatabase(databaseName);
        Document cursor = database.runCommand(new Document(AUTHORIZED_LIST_COLLECTIONS_COMMAND)).get("cursor", Document.class);

        List<Document> firstBatch = cursor.get("firstBatch", List.class);
        return firstBatch.stream()
                .map(document -> document.getString("name"))
                .collect(toImmutableList());
    }

    private boolean isView(String schemaName, String tableName)
    {
        Document listCollectionsCommand = new Document(ImmutableMap.<String, Object>builder()
                .put("listCollections", 1.0)
                .put("filter", documentOf("name", tableName))
                .put("nameOnly", true)
                .put("authorizedCollections", true)
                .buildOrThrow());
        Document cursor = getClient().getDatabase(schemaName).runCommand(listCollectionsCommand).get("cursor", Document.class);
        List<Document> firstBatch = cursor.get("firstBatch", List.class);
        if (firstBatch.isEmpty()) {
            return false;
        }
        String type = firstBatch.get(0).getString("type");
        return "view".equals(type);
    }

    private MongoClient getClient()
    {
        return client.get();
    }

    private record SchemaTableMetadata(
            String remoteSchemaName,
            Set<String> collectionNames,
            Set<String> candidateTableNames,
            Map<String, String> remoteTableNamesByLowerCase,
            Map<String, Document> schemaDocuments)
    {
        public String resolveRemoteTableName(String tableName)
        {
            return remoteTableNamesByLowerCase.getOrDefault(tableName, tableName);
        }
    }
}
