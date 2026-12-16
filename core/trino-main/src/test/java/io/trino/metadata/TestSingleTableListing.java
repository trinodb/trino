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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.Session;
import io.trino.connector.MockConnectorFactory;
import io.trino.connector.MockConnectorTableHandle;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.RelationType;
import io.trino.spi.connector.SchemaTableName;
import io.trino.testing.PlanTester;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static io.trino.spi.StandardErrorCode.UNSUPPORTED_TABLE_TYPE;
import static io.trino.spi.connector.RelationType.TABLE;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.entry;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.SAME_THREAD;

/**
 * Listing of a single table, which information_schema does for each schema when it is filtered on the table name only.
 */
@TestInstance(PER_CLASS)
@Execution(SAME_THREAD)
final class TestSingleTableListing
{
    private static final String CATALOG = "mock";
    private static final String SCHEMA = "schema";

    private static final SchemaTableName EXISTING_TABLE = new SchemaTableName(SCHEMA, "existing_table");
    private static final SchemaTableName UNRESOLVABLE_TABLE = new SchemaTableName(SCHEMA, "unresolvable_table");
    private static final SchemaTableName UNLISTED_TABLE = new SchemaTableName(SCHEMA, "unlisted_table");
    private static final SchemaTableName LISTED_TABLE_WITHOUT_HANDLE = new SchemaTableName(SCHEMA, "listed_table_without_handle");
    private static final SchemaTableName UNLISTED_TABLE_WITHOUT_HANDLE = new SchemaTableName(SCHEMA, "unlisted_table_without_handle");
    private static final SchemaTableName MISSING_TABLE = new SchemaTableName(SCHEMA, "missing_table");

    private static final Session SESSION = testSessionBuilder()
            .setCatalog(CATALOG)
            .setSchema(SCHEMA)
            .build();

    private final AtomicInteger schemaListings = new AtomicInteger();

    private PlanTester planTester;
    private Metadata metadata;

    @BeforeAll
    void setUp()
    {
        planTester = PlanTester.create(SESSION);
        metadata = planTester.getPlannerContext().getMetadata();

        planTester.createCatalog(
                CATALOG,
                MockConnectorFactory.builder()
                        .withListSchemaNames(_ -> ImmutableList.of(SCHEMA))
                        .withListTables((_, _) -> {
                            schemaListings.incrementAndGet();
                            return ImmutableList.of(EXISTING_TABLE.getTableName(), UNRESOLVABLE_TABLE.getTableName(), LISTED_TABLE_WITHOUT_HANDLE.getTableName());
                        })
                        .withGetTableHandle((_, table) -> {
                            if (table.equals(EXISTING_TABLE)) {
                                return new MockConnectorTableHandle(table);
                            }
                            if (table.equals(UNRESOLVABLE_TABLE) || table.equals(UNLISTED_TABLE)) {
                                // Like the Hive connector does for a Delta Lake table when it does not redirect such tables
                                throw new TrinoException(UNSUPPORTED_TABLE_TYPE, "Cannot query Delta Lake table '%s'".formatted(table));
                            }
                            return null;
                        })
                        // Like the Hive connector does for a materialized view of a shared metastore, which it lists but does not resolve
                        .withMayListUnresolvedRelation((_, table) -> table.equals(LISTED_TABLE_WITHOUT_HANDLE) || table.equals(UNLISTED_TABLE_WITHOUT_HANDLE))
                        .build(),
                ImmutableMap.of());
    }

    @AfterAll
    void tearDown()
    {
        planTester.close();
        planTester = null;
        metadata = null;
    }

    @Test
    void testListingExistingTable()
    {
        assertThat(listTable(EXISTING_TABLE)).containsExactly(EXISTING_TABLE);
        assertThat(schemaListings).hasValue(0);

        assertThat(getRelationType(EXISTING_TABLE)).containsExactly(entry(EXISTING_TABLE, TABLE));
        assertThat(schemaListings).hasValue(0);
    }

    @Test
    void testListingMissingTableDoesNotListSchema()
    {
        assertThat(listTable(MISSING_TABLE)).isEmpty();
        assertThat(schemaListings).hasValue(0);

        assertThat(getRelationType(MISSING_TABLE)).isEmpty();
        assertThat(schemaListings).hasValue(0);
    }

    @Test
    void testListingUnresolvableTableListsSchema()
    {
        // The table cannot be resolved by name, so the schema is listed to keep the table in the listing, as in the listing of the whole schema
        assertThat(listTable(UNRESOLVABLE_TABLE)).containsExactly(UNRESOLVABLE_TABLE);
        assertThat(schemaListings).hasValue(1);

        assertThat(getRelationType(UNRESOLVABLE_TABLE)).containsExactly(entry(UNRESOLVABLE_TABLE, TABLE));
        assertThat(schemaListings).hasValue(1);
    }

    @Test
    void testUnresolvableTableAbsentFromSchemaListing()
    {
        assertThat(listTable(UNLISTED_TABLE)).isEmpty();
        assertThat(schemaListings).hasValue(1);

        assertThat(getRelationType(UNLISTED_TABLE)).isEmpty();
        assertThat(schemaListings).hasValue(1);
    }

    @Test
    void testListingTableWithoutHandleListsSchema()
    {
        assertThat(listTable(LISTED_TABLE_WITHOUT_HANDLE)).containsExactly(LISTED_TABLE_WITHOUT_HANDLE);
        assertThat(schemaListings).hasValue(1);

        assertThat(getRelationType(LISTED_TABLE_WITHOUT_HANDLE)).containsExactly(entry(LISTED_TABLE_WITHOUT_HANDLE, TABLE));
        assertThat(schemaListings).hasValue(1);
    }

    @Test
    void testTableWithoutHandleAbsentFromSchemaListing()
    {
        assertThat(listTable(UNLISTED_TABLE_WITHOUT_HANDLE)).isEmpty();
        assertThat(schemaListings).hasValue(1);

        assertThat(getRelationType(UNLISTED_TABLE_WITHOUT_HANDLE)).isEmpty();
        assertThat(schemaListings).hasValue(1);
    }

    private Set<SchemaTableName> listTable(SchemaTableName table)
    {
        schemaListings.set(0);
        QualifiedTablePrefix prefix = new QualifiedTablePrefix(CATALOG, table.getSchemaName(), table.getTableName());
        return planTester.inTransaction(SESSION, session -> MetadataListing.listTables(session, metadata, planTester.getAccessControl(), prefix));
    }

    /**
     * The listing information_schema.tables does when table_type is selected.
     */
    private Map<SchemaTableName, RelationType> getRelationType(SchemaTableName table)
    {
        schemaListings.set(0);
        QualifiedTablePrefix prefix = new QualifiedTablePrefix(CATALOG, table.getSchemaName(), table.getTableName());
        return planTester.inTransaction(SESSION, session -> MetadataListing.getRelationTypes(session, metadata, planTester.getAccessControl(), prefix));
    }
}
