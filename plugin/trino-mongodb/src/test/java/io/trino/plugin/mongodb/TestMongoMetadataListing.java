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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.mongodb.MongoClientSettings;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import com.mongodb.event.CommandListener;
import com.mongodb.event.CommandStartedEvent;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.RelationColumnsMetadata;
import io.trino.spi.connector.RelationCommentMetadata;
import io.trino.spi.connector.SchemaTableName;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.QueryRunner;
import org.bson.Document;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.plugin.mongodb.MongoQueryRunner.createMongoClient;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.testing.TestingConnectorSession.SESSION;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static java.util.Locale.ENGLISH;
import static java.util.function.UnaryOperator.identity;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.groups.Tuple.tuple;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.SAME_THREAD;

@TestInstance(PER_CLASS)
@Execution(SAME_THREAD)
public class TestMongoMetadataListing
        extends AbstractTestQueryFramework
{
    private MongoServer server;
    private MongoClient client;

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        server = new MongoServer();
        client = createMongoClient(server);
        return MongoQueryRunner.builder(server).build();
    }

    @AfterAll
    public final void destroy()
    {
        if (client != null) {
            client.close();
            client = null;
        }
        if (server != null) {
            server.close();
            server = null;
        }
    }

    @Test
    public void testBatchedStreamRelationColumnsAndComments()
    {
        int tableCount = 20;
        String schema = "test_batch_" + randomNameSuffix();
        MongoDatabase db = client.getDatabase(schema);
        try {
            List<Document> schemaDocs = IntStream.range(0, tableCount)
                    .mapToObj(i -> {
                        String tableName = "table_" + i;
                        db.createCollection(tableName);
                        if (i == 0) {
                            db.getCollection(tableName).createIndex(new Document("id", 1));
                        }
                        Document doc = new Document("table", tableName)
                                .append("fields", ImmutableList.of(
                                        new Document("name", "_id").append("type", "ObjectId").append("hidden", true),
                                        new Document("name", "id").append("type", "bigint").append("hidden", false),
                                        new Document("name", "name").append("type", "varchar").append("hidden", false).append("comment", "col comment " + i)));
                        if (i % 2 == 0) {
                            doc.append("comment", "table comment " + i);
                        }
                        return doc;
                    })
                    .collect(toImmutableList());
            db.getCollection("_schema").insertMany(schemaDocs);

            RecordingCommandListener listener = new RecordingCommandListener();
            try (MongoSession session = createSession(false, listener)) {
                MongoMetadata metadata = new MongoMetadata(session);

                listener.clear();
                List<RelationColumnsMetadata> columns = ImmutableList.copyOf(
                        metadata.streamRelationColumns(SESSION, Optional.of(schema), identity()));
                List<String> columnCommands = listener.getCommandNames();

                assertThat(columns).hasSize(tableCount);
                Map<String, List<ColumnMetadata>> columnsByTable = columns.stream()
                        .collect(toImmutableMap(
                                relation -> relation.name().getTableName(),
                                relation -> relation.tableColumns().orElseThrow()));
                for (int i = 0; i < tableCount; i++) {
                    assertThat(columnsByTable.get("table_" + i))
                            .extracting(ColumnMetadata::getName, ColumnMetadata::getType, ColumnMetadata::isHidden, ColumnMetadata::getComment)
                            .containsExactly(
                                    tuple("_id", ObjectIdType.OBJECT_ID, true, Optional.empty()),
                                    tuple("id", BIGINT, false, Optional.empty()),
                                    tuple("name", VARCHAR, false, Optional.of("col comment " + i)));
                }
                assertThat(columnCommands).containsExactly("listCollections", "find");

                // Verify tableCache was not poisoned with empty indexes
                MongoTable table0 = session.getTable(new SchemaTableName(schema, "table_0"));
                assertThat(table0.indexes())
                        .flatExtracting(MongoIndex::keys)
                        .extracting(MongoIndex.MongodbIndexKey::name)
                        .contains("id");

                listener.clear();
                List<RelationCommentMetadata> comments = ImmutableList.copyOf(
                        metadata.streamRelationComments(SESSION, Optional.of(schema), identity()));
                List<String> commentCommands = listener.getCommandNames();

                assertThat(comments).hasSize(tableCount);
                Map<String, Optional<String>> commentsByTable = comments.stream()
                        .collect(toImmutableMap(
                                relation -> relation.name().getTableName(),
                                RelationCommentMetadata::comment));
                for (int i = 0; i < tableCount; i++) {
                    Optional<String> expected = i % 2 == 0 ? Optional.of("table comment " + i) : Optional.empty();
                    assertThat(commentsByTable.get("table_" + i)).isEqualTo(expected);
                }
                assertThat(commentCommands).containsExactly("listCollections", "find");
            }
        }
        finally {
            db.drop();
        }
    }

    @Test
    public void testStreamRelationCommentsDoesNotWriteToSchemaCollection()
    {
        int tableCount = 20;
        String schema = "test_comments_readonly_" + randomNameSuffix();
        MongoDatabase db = client.getDatabase(schema);
        try {
            for (int i = 0; i < tableCount; i++) {
                db.getCollection("raw_table_" + i).insertOne(new Document("value", i));
            }

            RecordingCommandListener listener = new RecordingCommandListener();
            try (MongoSession session = createSession(false, listener)) {
                MongoMetadata metadata = new MongoMetadata(session);

                listener.clear();
                List<RelationCommentMetadata> comments = ImmutableList.copyOf(
                        metadata.streamRelationComments(SESSION, Optional.of(schema), identity()));
                List<String> commands = listener.getCommandNames();

                assertThat(comments).hasSize(tableCount);
                assertThat(comments).allSatisfy(comment -> assertThat(comment.comment()).isEmpty());
                assertThat(commands).containsExactly("listCollections", "find");
                assertThat(db.getCollection("_schema").countDocuments()).isZero();
            }

            // Verify end-to-end via system.metadata.table_comments
            assertQuery(
                    "SELECT count(*), count(comment) FROM system.metadata.table_comments WHERE catalog_name = 'mongodb' AND schema_name = '" + schema + "'",
                    "VALUES (" + tableCount + ", 0)");
            assertThat(db.getCollection("_schema").countDocuments()).isZero();
        }
        finally {
            db.drop();
        }
    }

    @Test
    public void testCaseInsensitiveBatchedListing()
    {
        int tableCount = 20;
        String remoteSchema = "Test_Case_Insensitive_" + randomNameSuffix();
        String trinoSchema = remoteSchema.toLowerCase(ENGLISH);
        MongoDatabase db = client.getDatabase(remoteSchema);
        try {
            List<Document> schemaDocs = IntStream.range(0, tableCount)
                    .mapToObj(i -> {
                        String remoteTable = "MixedTable_" + i;
                        db.createCollection(remoteTable);
                        return new Document("table", remoteTable)
                                .append("fields", ImmutableList.of(
                                        new Document("name", "id").append("type", "bigint").append("hidden", false)))
                                .append("comment", "comment " + i);
                    })
                    .collect(toImmutableList());
            db.getCollection("_schema").insertMany(schemaDocs);

            RecordingCommandListener listener = new RecordingCommandListener();
            try (MongoSession session = createSession(true, listener)) {
                MongoMetadata metadata = new MongoMetadata(session);

                listener.clear();
                List<RelationColumnsMetadata> columns = ImmutableList.copyOf(
                        metadata.streamRelationColumns(SESSION, Optional.of(trinoSchema), identity()));
                assertThat(columns).hasSize(tableCount);
                assertThat(listener.getCommandNames()).containsExactly("listDatabases", "listCollections", "find");

                listener.clear();
                List<RelationCommentMetadata> comments = ImmutableList.copyOf(
                        metadata.streamRelationComments(SESSION, Optional.of(trinoSchema), identity()));
                assertThat(comments).hasSize(tableCount);
                assertThat(comments)
                        .extracting(comment -> comment.name().getTableName(), RelationCommentMetadata::comment)
                        .contains(tuple("mixedtable_0", Optional.of("comment 0")));
                assertThat(listener.getCommandNames()).containsExactly("listDatabases", "listCollections", "find");

                // All-schemas listing resolves database names in a single listDatabases call and filters system databases
                listener.clear();
                List<RelationCommentMetadata> allComments = ImmutableList.copyOf(
                        metadata.streamRelationComments(SESSION, Optional.empty(), identity()));
                assertThat(listener.getCommandNames().stream().filter("listDatabases"::equals).count()).isEqualTo(1);
                assertThat(allComments)
                        .extracting(comment -> comment.name().getSchemaName())
                        .contains(trinoSchema)
                        .doesNotContain("admin", "local", "config");
            }
        }
        finally {
            db.drop();
        }
    }

    @Test
    public void testCaseSensitiveMixedCaseNamesAreNotMatchedOrPersisted()
    {
        String lowercaseSchema = "test_case_sensitive_" + randomNameSuffix();
        String mixedCaseSchema = "Test_Mixed_Schema_" + randomNameSuffix();
        MongoDatabase lowercaseDb = client.getDatabase(lowercaseSchema);
        MongoDatabase mixedCaseDb = client.getDatabase(mixedCaseSchema);
        try {
            lowercaseDb.getCollection("UPPER_ONLY").insertOne(new Document("x", 1));
            lowercaseDb.getCollection("_schema").insertOne(new Document("table", "UPPER_SCHEMA_ONLY")
                    .append("fields", ImmutableList.of(new Document("name", "a").append("type", "bigint").append("hidden", false)))
                    .append("comment", "should not match"));
            mixedCaseDb.getCollection("lower_table").insertOne(new Document("x", 1));
            mixedCaseDb.getCollection("_schema").insertOne(new Document("table", "lower_table")
                    .append("fields", ImmutableList.of(new Document("name", "x").append("type", "bigint").append("hidden", false)))
                    .append("comment", "mixed db comment"));

            try (MongoSession session = createSession(false, new RecordingCommandListener())) {
                MongoMetadata metadata = new MongoMetadata(session);

                assertThat(ImmutableList.copyOf(metadata.streamRelationColumns(SESSION, Optional.of(lowercaseSchema), identity())))
                        .isEmpty();
                assertThat(ImmutableList.copyOf(metadata.streamRelationComments(SESSION, Optional.of(lowercaseSchema), identity())))
                        .isEmpty();
                assertThat(lowercaseDb.getCollection("_schema").find(new Document("table", "upper_only")).first()).isNull();
                assertThat(lowercaseDb.getCollection("_schema").find(new Document("table", "upper_schema_only")).first()).isNull();

                // Mixed-case database must not be queried under caseInsensitiveNameMatching = false
                List<RelationColumnsMetadata> allColumns = ImmutableList.copyOf(
                        metadata.streamRelationColumns(SESSION, Optional.empty(), identity()));
                assertThat(allColumns)
                        .extracting(relation -> relation.name().getSchemaName())
                        .doesNotContain(mixedCaseSchema.toLowerCase(ENGLISH), mixedCaseSchema);

                List<RelationCommentMetadata> allComments = ImmutableList.copyOf(
                        metadata.streamRelationComments(SESSION, Optional.empty(), identity()));
                assertThat(allComments)
                        .extracting(relation -> relation.name().getSchemaName())
                        .doesNotContain(mixedCaseSchema.toLowerCase(ENGLISH), mixedCaseSchema);
            }
        }
        finally {
            lowercaseDb.drop();
            mixedCaseDb.drop();
        }
    }

    @Test
    public void testRelationFilterEmptyCollectionAndStaleSchemaDocs()
    {
        String schema = "test_edge_cases_" + randomNameSuffix();
        MongoDatabase db = client.getDatabase(schema);
        try {
            // Un-introspected collections for relationFilter check
            db.getCollection("visible_table").insertOne(new Document("x", 1));
            db.getCollection("hidden_table").insertOne(new Document("x", 1));
            // Empty un-introspected collection
            db.createCollection("empty_table");
            // Stale _schema doc (collection dropped)
            db.getCollection("_schema").insertOne(new Document("table", "stale_table")
                    .append("fields", ImmutableList.of(new Document("name", "a").append("type", "bigint").append("hidden", false)))
                    .append("comment", "stale comment"));

            try (MongoSession session = createSession(false, new RecordingCommandListener())) {
                MongoMetadata metadata = new MongoMetadata(session);

                // First check streamRelationComments with filter denying hidden_table: 0 writes to _schema
                List<RelationCommentMetadata> comments = ImmutableList.copyOf(
                        metadata.streamRelationComments(
                                SESSION,
                                Optional.of(schema),
                                tables -> filterOut(tables, "hidden_table")));
                Map<String, Optional<String>> commentsByTable = comments.stream()
                        .collect(toImmutableMap(relation -> relation.name().getTableName(), RelationCommentMetadata::comment));
                assertThat(commentsByTable).isEqualTo(ImmutableMap.of(
                        "visible_table", Optional.empty(),
                        "empty_table", Optional.empty(),
                        "stale_table", Optional.of("stale comment")));
                assertThat(db.getCollection("_schema").find(new Document("table", "visible_table")).first()).isNull();
                assertThat(db.getCollection("_schema").find(new Document("table", "hidden_table")).first()).isNull();
                assertThat(db.getCollection("_schema").find(new Document("table", "empty_table")).first()).isNull();

                // Now check streamRelationColumns with filter denying hidden_table
                List<RelationColumnsMetadata> columns = ImmutableList.copyOf(
                        metadata.streamRelationColumns(
                                SESSION,
                                Optional.of(schema),
                                tables -> filterOut(tables, "hidden_table")));
                Map<String, List<String>> columnNamesByTable = columns.stream()
                        .collect(toImmutableMap(
                                relation -> relation.name().getTableName(),
                                relation -> relation.tableColumns().orElseThrow().stream()
                                        .filter(column -> !column.isHidden())
                                        .map(ColumnMetadata::getName)
                                        .collect(toImmutableList())));
                assertThat(columnNamesByTable).isEqualTo(ImmutableMap.of(
                        "visible_table", ImmutableList.of("x"),
                        "empty_table", ImmutableList.of(),
                        "stale_table", ImmutableList.of("a")));
                assertThat(db.getCollection("_schema").find(new Document("table", "visible_table")).first()).isNotNull();
                assertThat(db.getCollection("_schema").find(new Document("table", "hidden_table")).first()).isNull();
                assertThat(db.getCollection("_schema").find(new Document("table", "empty_table")).first()).isNull();
            }
        }
        finally {
            db.drop();
        }
    }

    @Test
    public void testDuplicateSchemaDocumentsKeepFirst()
    {
        String schema = "test_duplicate_schema_" + randomNameSuffix();
        MongoDatabase db = client.getDatabase(schema);
        try {
            db.getCollection("_schema").insertMany(ImmutableList.of(
                    new Document("table", "dup_table")
                            .append("fields", ImmutableList.of(new Document("name", "first_col").append("type", "bigint").append("hidden", false)))
                            .append("comment", "first comment"),
                    new Document("table", "dup_table")
                            .append("fields", ImmutableList.of(new Document("name", "second_col").append("type", "varchar").append("hidden", false)))
                            .append("comment", "second comment")));

            try (MongoSession session = createSession(false, new RecordingCommandListener())) {
                MongoMetadata metadata = new MongoMetadata(session);

                List<RelationColumnsMetadata> columns = ImmutableList.copyOf(
                        metadata.streamRelationColumns(SESSION, Optional.of(schema), identity()));
                assertThat(columns).hasSize(1);
                assertThat(columns.getFirst().tableColumns().orElseThrow())
                        .extracting(ColumnMetadata::getName)
                        .containsExactly("first_col");

                List<RelationCommentMetadata> comments = ImmutableList.copyOf(
                        metadata.streamRelationComments(SESSION, Optional.of(schema), identity()));
                assertThat(comments)
                        .containsExactly(RelationCommentMetadata.forRelation(
                                new SchemaTableName(schema, "dup_table"),
                                Optional.of("first comment")));
            }
        }
        finally {
            db.drop();
        }
    }

    @Test
    public void testExplicitSystemDatabaseIsNotFiltered()
    {
        RecordingCommandListener listener = new RecordingCommandListener();
        try (MongoSession session = createSession(false, listener)) {
            MongoMetadata metadata = new MongoMetadata(session);
            listener.clear();
            List<RelationCommentMetadata> comments = ImmutableList.copyOf(
                    metadata.streamRelationComments(SESSION, Optional.of("local"), identity()));
            assertThat(listener.getCommandNames()).containsExactly("listCollections", "find");
            assertThat(comments)
                    .isNotEmpty()
                    .extracting(relation -> relation.name().getSchemaName())
                    .containsOnly("local");
        }
    }

    @Test
    public void testTableCommentsSqlEndToEnd()
    {
        String schema = "test_comments_sql_" + randomNameSuffix();
        MongoDatabase db = client.getDatabase(schema);
        try {
            assertUpdate("CREATE SCHEMA " + schema);
            assertUpdate("CREATE TABLE " + schema + ".commented_table (id bigint) COMMENT 'my table comment'");
            assertUpdate("CREATE TABLE " + schema + ".uncommented_table (id bigint)");
            db.getCollection("raw_collection").insertOne(new Document("value", 42));

            assertQuery(
                    "SELECT table_name, comment FROM system.metadata.table_comments WHERE catalog_name = 'mongodb' AND schema_name = '" + schema + "'",
                    "VALUES ('commented_table', 'my table comment'), ('uncommented_table', NULL), ('raw_collection', NULL)");
            assertThat(db.getCollection("_schema").find(new Document("table", "raw_collection")).first())
                    .as("Reading system.metadata.table_comments must not persist un-introspected collections to _schema")
                    .isNull();
        }
        finally {
            db.drop();
        }
    }

    private static Set<SchemaTableName> filterOut(Set<SchemaTableName> tables, String excludedTableName)
    {
        return tables.stream()
                .filter(table -> !table.getTableName().equals(excludedTableName))
                .collect(toImmutableSet());
    }

    private MongoSession createSession(boolean caseInsensitiveNameMatching, CommandListener listener)
    {
        MongoClientConfig config = new MongoClientConfig()
                .setConnectionUrl(server.getConnectionString().toString())
                .setCaseInsensitiveNameMatching(caseInsensitiveNameMatching);
        MongoClientSettings settings = MongoClientSettings.builder()
                .applyConnectionString(server.getConnectionString())
                .addCommandListener(listener)
                .build();
        return new MongoSession(getQueryRunner().getPlannerContext().getTypeManager(), () -> MongoClients.create(settings), config);
    }

    private static final class RecordingCommandListener
            implements CommandListener
    {
        private final List<String> commandNames = new CopyOnWriteArrayList<>();

        @Override
        public void commandStarted(CommandStartedEvent event)
        {
            commandNames.add(event.getCommandName());
        }

        public List<String> getCommandNames()
        {
            return ImmutableList.copyOf(commandNames);
        }

        public void clear()
        {
            commandNames.clear();
        }
    }
}
