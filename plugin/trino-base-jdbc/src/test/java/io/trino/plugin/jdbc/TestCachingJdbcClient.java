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
package io.trino.plugin.jdbc;

import com.google.common.base.Ticker;
import com.google.common.cache.CacheStats;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.util.concurrent.Futures;
import io.airlift.testing.TestingTicker;
import io.airlift.units.Duration;
import io.trino.plugin.base.cache.identity.IdentityCacheMapping;
import io.trino.plugin.base.cache.identity.SingletonIdentityCacheMapping;
import io.trino.plugin.base.session.SessionPropertiesProvider;
import io.trino.plugin.jdbc.JdbcProcedureHandle.ProcedureQuery;
import io.trino.plugin.jdbc.credential.ExtraCredentialConfig;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ColumnPosition;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorTableMetadata;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.connector.TableNotFoundException;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.security.ConnectorIdentity;
import io.trino.spi.session.PropertyMetadata;
import io.trino.spi.statistics.Estimate;
import io.trino.spi.statistics.TableStatistics;
import io.trino.testing.TestingConnectorSession;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.Timeout;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.MoreCollectors.onlyElement;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.units.Duration.ZERO;
import static io.trino.plugin.jdbc.JdbcMetadata.getColumns;
import static io.trino.spi.session.PropertyMetadata.stringProperty;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.testing.InterfaceTestUtils.assertAllMethodsOverridden;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static java.lang.String.format;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.TimeUnit.DAYS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static java.util.function.Function.identity;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_METHOD;

@TestInstance(PER_METHOD)
public class TestCachingJdbcClient
{
    private static final Duration FOREVER = new Duration(1, DAYS);

    private static final List<PropertyMetadata<?>> PROPERTY_METADATA = ImmutableList.of(
            stringProperty(
                    "session_name",
                    "Session name",
                    null,
                    false));

    private static final Set<SessionPropertiesProvider> SESSION_PROPERTIES_PROVIDERS = Set.of(() -> PROPERTY_METADATA);

    private static final ConnectorSession SESSION = TestingConnectorSession.builder()
            .setPropertyMetadata(PROPERTY_METADATA)
            .build();

    private static final TableStatistics NON_EMPTY_STATS = TableStatistics.builder()
            .setRowCount(Estimate.zero())
            .build();

    private TestingDatabase database;
    private JdbcClient jdbcClient;
    private String schema;
    private ExecutorService executor;

    @BeforeEach
    public void setUp()
            throws Exception
    {
        database = new TestingDatabase();
        jdbcClient = database.getJdbcClient();
        schema = jdbcClient.getSchemaNames(SESSION).iterator().next();
        executor = newCachedThreadPool(daemonThreadsNamed("TestCachingJdbcClient-%s"));
    }

    @AfterEach
    public void tearDown()
            throws Exception
    {
        executor.shutdownNow();
        executor = null;
        database.close();
        database = null;
    }

    @Test
    public void testSchemaNamesCached()
    {
        CachingJdbcClient cachingJdbcClient = createCachingJdbcClient();
        String phantomSchema = "phantom_schema";

        jdbcClient.createSchema(SESSION, phantomSchema);
        assertSchemaNamesCache(cachingJdbcClient)
                .misses(1)
                .loads(1)
                .afterRunning(() -> {
                    assertThat(cachingJdbcClient.getSchemaNames(SESSION)).contains(phantomSchema);
                });
        jdbcClient.dropSchema(SESSION, phantomSchema, false);

        assertThat(jdbcClient.getSchemaNames(SESSION)).doesNotContain(phantomSchema);
        assertSchemaNamesCache(cachingJdbcClient)
                .hits(1)
                .afterRunning(() -> {
                    assertThat(cachingJdbcClient.getSchemaNames(SESSION)).contains(phantomSchema);
                });
    }

    @Test
    public void testTableNamesCached()
    {
        CachingJdbcClient cachingJdbcClient = createCachingJdbcClient();
        SchemaTableName phantomTable = new SchemaTableName(schema, "phantom_table");

        createTable(phantomTable);
        assertTableNamesCache(cachingJdbcClient)
                .misses(1)
                .loads(1)
                .afterRunning(() -> {
                    assertThat(cachingJdbcClient.getTableNames(SESSION, Optional.of(schema))).contains(phantomTable);
                });
        dropTable(phantomTable);

        assertThat(jdbcClient.getTableNames(SESSION, Optional.of(schema))).doesNotContain(phantomTable);
        assertTableNamesCache(cachingJdbcClient)
                .hits(1)
                .afterRunning(() -> {
                    assertThat(cachingJdbcClient.getTableNames(SESSION, Optional.of(schema))).contains(phantomTable);
                });
    }

    @Test
    public void testTableHandleCached()
    {
        CachingJdbcClient cachingJdbcClient = createCachingJdbcClient();
        SchemaTableName phantomTable = new SchemaTableName(schema, "phantom_table");

        createTable(phantomTable);
        Optional<JdbcTableHandle> cachedTable = cachingJdbcClient.getTableHandle(SESSION, phantomTable);
        dropTable(phantomTable);

        assertThat(jdbcClient.getTableHandle(SESSION, phantomTable)).isEmpty();
        assertThat(cachingJdbcClient.getTableHandle(SESSION, phantomTable)).isEqualTo(cachedTable);
    }

    @Test
    public void testTableHandleOfQueryCached()
            throws Exception
    {
        CachingJdbcClient cachingJdbcClient = cachingClientBuilder()
                .delegate(jdbcClientWithTableStats())
                .build();
        SchemaTableName phantomTable = new SchemaTableName(schema, "phantom_table");

        createTable(phantomTable);
        PreparedQuery query = new PreparedQuery(format("SELECT * FROM %s.phantom_table", schema), ImmutableList.of());
        JdbcTableHandle cachedTable = assertTableHandleByQueryCache(cachingJdbcClient)
                .misses(1)
                .loads(1)
                .calling(() -> cachingJdbcClient.getTableHandle(SESSION, query));
        assertCacheStats(cachingJdbcClient)
                // cache is not used, as the table handle has the columns list embedded
                .afterRunning(() -> {
                    getColumns(SESSION, cachingJdbcClient, cachedTable);
                });
        assertStatisticsCacheStats(cachingJdbcClient)
                .misses(1)
                .loads(1)
                .afterRunning(() -> {
                    cachingJdbcClient.getTableStatistics(SESSION, cachedTable);
                });
        dropTable(phantomTable); // not via CachingJdbcClient

        assertThatThrownBy(() -> jdbcClient.getTableHandle(SESSION, query))
                .hasMessageContaining("Failed to get table handle for prepared query");

        assertTableHandleByQueryCache(cachingJdbcClient)
                .hits(1)
                .afterRunning(() -> {
                    assertThat(cachingJdbcClient.getTableHandle(SESSION, query))
                            .isEqualTo(cachedTable);
                    assertThat(getColumns(SESSION, cachingJdbcClient, cachedTable))
                            .isEmpty(); // phantom_table has no columns
                });
        assertCacheStats(cachingJdbcClient)
                // cache is not used, as the table handle has the columns list embedded
                .afterRunning(() -> {
                    assertThat(getColumns(SESSION, cachingJdbcClient, cachedTable))
                            .isEmpty(); // phantom_table has no columns
                });
        assertStatisticsCacheStats(cachingJdbcClient)
                .hits(1)
                .afterRunning(() -> {
                    cachingJdbcClient.getTableStatistics(SESSION, cachedTable);
                });

        cachingJdbcClient.createTable(SESSION, new ConnectorTableMetadata(phantomTable, ImmutableList.of()));

        assertTableHandleByQueryCache(cachingJdbcClient)
                .misses(1)
                .loads(1)
                .afterRunning(() -> {
                    assertThat(cachingJdbcClient.getTableHandle(SESSION, query))
                            .isEqualTo(cachedTable);
                    assertThat(getColumns(SESSION, cachingJdbcClient, cachedTable))
                            .isEmpty(); // phantom_table has no columns
                });
        assertCacheStats(cachingJdbcClient)
                // cache is not used, as the table handle has the columns list embedded
                .afterRunning(() -> {
                    assertThat(getColumns(SESSION, cachingJdbcClient, cachedTable))
                            .isEmpty(); // phantom_table has no columns
                });
        assertStatisticsCacheStats(cachingJdbcClient)
                .misses(1)
                .loads(1)
                .afterRunning(() -> {
                    cachingJdbcClient.getTableStatistics(SESSION, cachedTable);
                });

        cachingJdbcClient.onDataChanged(phantomTable);

        assertTableHandleByQueryCache(cachingJdbcClient)
                .hits(1)
                .afterRunning(() -> {
                    assertThat(cachingJdbcClient.getTableHandle(SESSION, query))
                            .isEqualTo(cachedTable);
                    assertThat(getColumns(SESSION, cachingJdbcClient, cachedTable))
                            .isEmpty(); // phantom_table has no columns
                });
        assertCacheStats(cachingJdbcClient)
                // cache is not used, as the table handle has the columns list embedded
                .afterRunning(() -> {
                    assertThat(getColumns(SESSION, cachingJdbcClient, cachedTable))
                            .isEmpty(); // phantom_table has no columns
                });
        assertStatisticsCacheStats(cachingJdbcClient)
                .misses(1)
                .loads(1)
                .afterRunning(() -> {
                    cachingJdbcClient.getTableStatistics(SESSION, cachedTable);
                });

        dropTable(phantomTable);
    }

    @Test
    public void testProcedureHandleCached()
            throws Exception
    {
        CachingJdbcClient cachingJdbcClient = createCachingJdbcClient();
        SchemaTableName phantomTable = new SchemaTableName(schema, "phantom_table");

        createTable(phantomTable);
        createProcedure("test_procedure");

        ProcedureQuery query = new ProcedureQuery("CALL %s.test_procedure ('%s')".formatted(schema, phantomTable));
        JdbcProcedureHandle cachedProcedure = assertProcedureHandleByQueryCache(cachingJdbcClient)
                .misses(1)
                .loads(1)
                .calling(() -> cachingJdbcClient.getProcedureHandle(SESSION, query));
        assertThat(cachedProcedure.getColumns().orElseThrow())
                .isEmpty();

        dropProcedure("test_procedure");

        assertThatThrownBy(() -> jdbcClient.getProcedureHandle(SESSION, query))
                .hasMessageContaining("Failed to get table handle for procedure query");

        assertProcedureHandleByQueryCache(cachingJdbcClient)
                .hits(1)
                .afterRunning(() -> assertThat(cachingJdbcClient.getProcedureHandle(SESSION, query))
                        .isEqualTo(cachedProcedure));

        dropTable(phantomTable);
    }

    @Test
    public void testTableHandleInvalidatedOnColumnsModifications()
    {
        CachingJdbcClient cachingJdbcClient = createCachingJdbcClient();
        JdbcTableHandle table = createTable(new SchemaTableName(schema, "a_table"));
        JdbcColumnHandle existingColumn = addColumn(table, "a_column");

        // warm-up cache
        assertTableHandlesByNameCacheIsInvalidated(cachingJdbcClient, table);
        JdbcColumnHandle newColumn = addColumn(cachingJdbcClient, table, "new_column");
        assertTableHandlesByNameCacheIsInvalidated(cachingJdbcClient, table);
        cachingJdbcClient.setColumnComment(SESSION, table, newColumn, Optional.empty());
        assertTableHandlesByNameCacheIsInvalidated(cachingJdbcClient, table);
        cachingJdbcClient.renameColumn(SESSION, table, newColumn, "new_column_name");
        assertTableHandlesByNameCacheIsInvalidated(cachingJdbcClient, table);
        cachingJdbcClient.dropColumn(SESSION, table, existingColumn);
        assertTableHandlesByNameCacheIsInvalidated(cachingJdbcClient, table);

        dropTable(table);
    }

    private void assertTableHandlesByNameCacheIsInvalidated(CachingJdbcClient cachingJdbcClient, JdbcTableHandle table)
    {
        SchemaTableName tableName = table.asPlainTable().getSchemaTableName();

        assertTableHandleByNameCache(cachingJdbcClient).misses(1).loads(1).afterRunning(() -> {
            assertThat(cachingJdbcClient.getTableHandle(SESSION, tableName).orElseThrow()).isEqualTo(table);
        });
        assertTableHandleByNameCache(cachingJdbcClient).hits(1).afterRunning(() -> {
            assertThat(cachingJdbcClient.getTableHandle(SESSION, tableName).orElseThrow()).isEqualTo(table);
        });
    }

    @Test
    public void testEmptyTableHandleIsCachedWhenCacheMissingIsTrue()
    {
        CachingJdbcClient cachingJdbcClient = cachingClientBuilder()
                .config(enableCache().setCacheMissing(true))
                .build();
        SchemaTableName phantomTable = new SchemaTableName(schema, "phantom_table");

        assertThat(cachingJdbcClient.getTableHandle(SESSION, phantomTable)).isEmpty();

        createTable(phantomTable);
        assertThat(cachingJdbcClient.getTableHandle(SESSION, phantomTable)).isEmpty();
        dropTable(phantomTable);
    }

    @Test
    public void testEmptyTableHandleNotCachedWhenCacheMissingIsFalse()
    {
        CachingJdbcClient cachingJdbcClient = cachingClientBuilder()
                .config(enableCache().setCacheMissing(false))
                .build();
        SchemaTableName phantomTable = new SchemaTableName(schema, "phantom_table");

        assertThat(cachingJdbcClient.getTableHandle(SESSION, phantomTable)).isEmpty();

        createTable(phantomTable);
        assertThat(cachingJdbcClient.getTableHandle(SESSION, phantomTable)).isPresent();
        dropTable(phantomTable);
    }

    private JdbcTableHandle createTable(SchemaTableName phantomTable)
    {
        jdbcClient.createTable(SESSION, new ConnectorTableMetadata(phantomTable, ImmutableList.of()));
        return jdbcClient.getTableHandle(SESSION, phantomTable).orElseThrow();
    }

    private void createProcedure(String procedureName)
            throws SQLException
    {
        try (Statement statement = database.getConnection().createStatement()) {
            statement.execute("CREATE ALIAS %s.%s FOR \"io.trino.plugin.jdbc.TestCachingJdbcClient.generateData\"".formatted(schema, procedureName));
        }
    }

    private void dropProcedure(String procedureName)
            throws SQLException
    {
        try (Statement statement = database.getConnection().createStatement()) {
            statement.execute("DROP ALIAS %s.%s".formatted(schema, procedureName));
        }
    }

    // Used by H2 for executing Stored Procedure
    public static ResultSet generateData(Connection connection, String table)
            throws SQLException
    {
        return connection.createStatement().executeQuery("SELECT * FROM " + table);
    }

    private void dropTable(JdbcTableHandle tableHandle)
    {
        jdbcClient.dropTable(SESSION, tableHandle);
    }

    private void dropTable(SchemaTableName phantomTable)
    {
        JdbcTableHandle tableHandle = jdbcClient.getTableHandle(SESSION, phantomTable).orElseThrow();
        jdbcClient.dropTable(SESSION, tableHandle);
    }

    @Test
    public void testColumnsCached()
    {
        CachingJdbcClient cachingJdbcClient = createCachingJdbcClient();
        JdbcTableHandle table = getAnyTable(schema);
        JdbcColumnHandle phantomColumn = addColumn(table);

        SchemaTableName schemaTableName = table.getRequiredNamedRelation().getSchemaTableName();
        RemoteTableName remoteTableName = table.getRequiredNamedRelation().getRemoteTableName();

        // Read column into cache
        assertColumnCacheStats(cachingJdbcClient).loads(1).misses(1).afterRunning(() -> {
            assertThat(cachingJdbcClient.getColumns(SESSION, schemaTableName, remoteTableName)).contains(phantomColumn);
        });

        jdbcClient.dropColumn(SESSION, table, phantomColumn);

        // Load column from cache
        assertThat(jdbcClient.getColumns(SESSION, schemaTableName, remoteTableName)).doesNotContain(phantomColumn);

        assertColumnCacheStats(cachingJdbcClient).hits(1).afterRunning(() -> {
            assertThat(cachingJdbcClient.getColumns(SESSION, schemaTableName, remoteTableName)).contains(phantomColumn);
        });
    }

    @Test
    public void testColumnsCachedPerSession()
    {
        CachingJdbcClient cachingJdbcClient = createCachingJdbcClient();
        ConnectorSession firstSession = createSession("first");
        ConnectorSession secondSession = createSession("second");
        JdbcTableHandle table = getAnyTable(schema);
        JdbcColumnHandle phantomColumn = addColumn(table);

        SchemaTableName schemaTableName = table.getRequiredNamedRelation().getSchemaTableName();
        RemoteTableName remoteTableName = table.getRequiredNamedRelation().getRemoteTableName();

        // Load columns in first session scope
        assertColumnCacheStats(cachingJdbcClient).loads(1).misses(1).afterRunning(() -> {
            assertThat(cachingJdbcClient.getColumns(firstSession, schemaTableName, remoteTableName))
                    .contains(phantomColumn);
        });

        // Load columns in second session scope
        assertColumnCacheStats(cachingJdbcClient).loads(1).misses(1).afterRunning(() -> {
            assertThat(cachingJdbcClient.getColumns(secondSession, schemaTableName, remoteTableName))
                    .contains(phantomColumn);
        });

        // Check that columns are cached
        assertColumnCacheStats(cachingJdbcClient).hits(1).afterRunning(() -> {
            assertThat(cachingJdbcClient.getColumns(secondSession, schemaTableName, remoteTableName))
                    .contains(phantomColumn);
        });

        // Drop first column and invalidate cache for all sessions
        cachingJdbcClient.dropColumn(firstSession, table, phantomColumn);
        assertThat(cachingJdbcClient.getColumns(SESSION, schemaTableName, remoteTableName)).doesNotContain(phantomColumn);

        // Load columns into cache in both sessions scope
        assertColumnCacheStats(cachingJdbcClient).loads(2).misses(2).afterRunning(() -> {
            assertThat(cachingJdbcClient.getColumns(firstSession, schemaTableName, remoteTableName)).doesNotContain(phantomColumn);
            assertThat(cachingJdbcClient.getColumns(secondSession, schemaTableName, remoteTableName)).doesNotContain(phantomColumn);
        });

        // Read columns from cache
        assertColumnCacheStats(cachingJdbcClient).hits(2).afterRunning(() -> {
            assertThat(cachingJdbcClient.getColumns(firstSession, schemaTableName, remoteTableName)).doesNotContain(phantomColumn);
            assertThat(cachingJdbcClient.getColumns(secondSession, schemaTableName, remoteTableName)).doesNotContain(phantomColumn);
        });
    }

    @Test
    public void testColumnsCacheInvalidationOnTableDrop()
    {
        CachingJdbcClient cachingJdbcClient = createCachingJdbcClient();
        ConnectorSession firstSession = createSession("first");
        ConnectorSession secondSession = createSession("second");
        JdbcTableHandle firstTable = createTable(new SchemaTableName(schema, "first_table"));
        JdbcTableHandle secondTable = createTable(new SchemaTableName(schema, "second_table"));

        SchemaTableName firstSchemaTableName = firstTable.getRequiredNamedRelation().getSchemaTableName();
        RemoteTableName firstRemoteTableName = firstTable.getRequiredNamedRelation().getRemoteTableName();
        SchemaTableName secondSchemaTableName = secondTable.getRequiredNamedRelation().getSchemaTableName();
        RemoteTableName secondRemoteTableName = secondTable.getRequiredNamedRelation().getRemoteTableName();

        JdbcColumnHandle firstColumn = addColumn(firstTable, "first_column");
        JdbcColumnHandle secondColumn = addColumn(secondTable, "second_column");

        // Load columns for both tables into cache and assert cache loads (sessions x tables)
        assertColumnCacheStats(cachingJdbcClient).loads(4).misses(4).afterRunning(() -> {
            assertThat(cachingJdbcClient.getColumns(firstSession, firstSchemaTableName, firstRemoteTableName)).contains(firstColumn);
            assertThat(cachingJdbcClient.getColumns(firstSession, secondSchemaTableName, secondRemoteTableName)).contains(secondColumn);
            assertThat(cachingJdbcClient.getColumns(secondSession, firstSchemaTableName, firstRemoteTableName)).contains(firstColumn);
            assertThat(cachingJdbcClient.getColumns(secondSession, secondSchemaTableName, secondRemoteTableName)).contains(secondColumn);
        });

        // Load columns from cache
        assertColumnCacheStats(cachingJdbcClient).hits(2).afterRunning(() -> {
            assertThat(cachingJdbcClient.getColumns(firstSession, firstSchemaTableName, firstRemoteTableName)).contains(firstColumn);
            assertThat(cachingJdbcClient.getColumns(secondSession, secondSchemaTableName, secondRemoteTableName)).contains(secondColumn);
        });

        // Rename column
        cachingJdbcClient.renameColumn(firstSession, firstTable, firstColumn, "another_column");

        assertColumnCacheStats(cachingJdbcClient).loads(1).misses(1).afterRunning(() -> {
            assertThat(cachingJdbcClient.getColumns(secondSession, firstSchemaTableName, firstRemoteTableName))
                    .doesNotContain(firstColumn)
                    .containsAll(jdbcClient.getColumns(SESSION, firstSchemaTableName, firstRemoteTableName));
        });

        // Drop columns and caches for first table
        cachingJdbcClient.dropTable(secondSession, firstTable);

        assertColumnCacheStats(cachingJdbcClient).loads(2).misses(2).afterRunning(() -> {
            assertThatThrownBy(() -> cachingJdbcClient.getColumns(firstSession, firstSchemaTableName, firstRemoteTableName)).isInstanceOf(TableNotFoundException.class);
            assertThatThrownBy(() -> cachingJdbcClient.getColumns(secondSession, firstSchemaTableName, firstRemoteTableName)).isInstanceOf(TableNotFoundException.class);
        });

        // Check if second table is still cached
        assertColumnCacheStats(cachingJdbcClient).hits(2).afterRunning(() -> {
            assertThat(cachingJdbcClient.getColumns(firstSession, secondSchemaTableName, secondRemoteTableName)).contains(secondColumn);
            assertThat(cachingJdbcClient.getColumns(secondSession, secondSchemaTableName, secondRemoteTableName)).contains(secondColumn);
        });

        cachingJdbcClient.dropTable(secondSession, secondTable);
    }

    @Test
    public void testColumnsNotCachedWhenCacheDisabled()
    {
        CachingJdbcClient cachingJdbcClient = cachingClientBuilder()
                .config(new BaseJdbcConfig().setMetadataCacheTtl(ZERO))
                .build();
        ConnectorSession firstSession = createSession("first");
        ConnectorSession secondSession = createSession("second");

        JdbcTableHandle firstTable = createTable(new SchemaTableName(schema, "first_table"));
        JdbcTableHandle secondTable = createTable(new SchemaTableName(schema, "second_table"));
        JdbcColumnHandle firstColumn = addColumn(firstTable, "first_column");
        JdbcColumnHandle secondColumn = addColumn(secondTable, "second_column");

        SchemaTableName firstSchemaTableName = firstTable.getRequiredNamedRelation().getSchemaTableName();
        RemoteTableName firstRemoteTableName = firstTable.getRequiredNamedRelation().getRemoteTableName();
        SchemaTableName secondSchemaTableName = secondTable.getRequiredNamedRelation().getSchemaTableName();
        RemoteTableName secondRemoteTableName = secondTable.getRequiredNamedRelation().getRemoteTableName();

        assertColumnCacheStats(cachingJdbcClient).loads(4).misses(4).afterRunning(() -> {
            assertThat(cachingJdbcClient.getColumns(firstSession, firstSchemaTableName, firstRemoteTableName)).containsExactly(firstColumn);
            assertThat(cachingJdbcClient.getColumns(secondSession, firstSchemaTableName, firstRemoteTableName)).containsExactly(firstColumn);
            assertThat(cachingJdbcClient.getColumns(firstSession, secondSchemaTableName, secondRemoteTableName)).containsExactly(secondColumn);
            assertThat(cachingJdbcClient.getColumns(secondSession, secondSchemaTableName, secondRemoteTableName)).containsExactly(secondColumn);
        });

        assertColumnCacheStats(cachingJdbcClient).loads(4).misses(4).afterRunning(() -> {
            assertThat(cachingJdbcClient.getColumns(firstSession, firstSchemaTableName, firstRemoteTableName)).containsExactly(firstColumn);
            assertThat(cachingJdbcClient.getColumns(secondSession, firstSchemaTableName, firstRemoteTableName)).containsExactly(firstColumn);
            assertThat(cachingJdbcClient.getColumns(firstSession, secondSchemaTableName, secondRemoteTableName)).containsExactly(secondColumn);
            assertThat(cachingJdbcClient.getColumns(secondSession, secondSchemaTableName, secondRemoteTableName)).containsExactly(secondColumn);
        });

        // Drop tables by not using caching jdbc client
        jdbcClient.dropTable(SESSION, firstTable);
        jdbcClient.dropTable(SESSION, secondTable);

        // Columns are loaded bypassing a cache
        assertColumnCacheStats(cachingJdbcClient).loads(2).misses(2).afterRunning(() -> {
            assertThatThrownBy(() -> cachingJdbcClient.getColumns(firstSession, firstSchemaTableName, firstRemoteTableName)).isInstanceOf(TableNotFoundException.class);
            assertThatThrownBy(() -> cachingJdbcClient.getColumns(firstSession, secondSchemaTableName, secondRemoteTableName)).isInstanceOf(TableNotFoundException.class);
        });
    }

    @Test
    public void testGetTableStatistics()
    {
        CachingJdbcClient cachingJdbcClient = cachingClientBuilder()
                .delegate(jdbcClientWithTableStats())
                .build();
        ConnectorSession session = createSession("first");

        JdbcTableHandle first = createTable(new SchemaTableName(schema, "first"));
        JdbcTableHandle second = createTable(new SchemaTableName(schema, "second"));

        // load first
        assertStatisticsCacheStats(cachingJdbcClient).loads(1).misses(1).afterRunning(() -> {
            assertThat(cachingJdbcClient.getTableStatistics(session, first)).isEqualTo(NON_EMPTY_STATS);
        });

        // read first from cache
        assertStatisticsCacheStats(cachingJdbcClient).hits(1).afterRunning(() -> {
            assertThat(cachingJdbcClient.getTableStatistics(session, first)).isEqualTo(NON_EMPTY_STATS);
        });

        // load second
        assertStatisticsCacheStats(cachingJdbcClient).loads(1).misses(1).afterRunning(() -> {
            assertThat(cachingJdbcClient.getTableStatistics(session, second)).isEqualTo(NON_EMPTY_STATS);
        });

        // read first from cache
        assertStatisticsCacheStats(cachingJdbcClient).hits(1).afterRunning(() -> {
            assertThat(cachingJdbcClient.getTableStatistics(session, first)).isEqualTo(NON_EMPTY_STATS);
        });

        // invalidate first
        cachingJdbcClient.dropTable(SESSION, first);
        JdbcTableHandle secondFirst = createTable(new SchemaTableName(schema, "first"));

        // load first again
        assertStatisticsCacheStats(cachingJdbcClient).loads(1).misses(1).afterRunning(() -> {
            assertThat(cachingJdbcClient.getTableStatistics(session, secondFirst)).isEqualTo(NON_EMPTY_STATS);
        });

        // read first from cache
        assertStatisticsCacheStats(cachingJdbcClient).hits(1).afterRunning(() -> {
            assertThat(cachingJdbcClient.getTableStatistics(session, secondFirst)).isEqualTo(NON_EMPTY_STATS);
        });

        // cleanup
        this.jdbcClient.dropTable(SESSION, first);
        this.jdbcClient.dropTable(SESSION, second);
    }

    @Test
    public void testCacheGetTableStatisticsWithQueryRelationHandle()
    {
        CachingJdbcClient cachingJdbcClient = cachingClientBuilder()
                .delegate(jdbcClientWithTableStats())
                .build();
        ConnectorSession session = createSession("some test session name");

        JdbcTableHandle first = createTable(new SchemaTableName(schema, "first"));
        JdbcTableHandle second = createTable(new SchemaTableName(schema, "second"));
        JdbcTableHandle queryOnFirst = new JdbcTableHandle(
                new JdbcQueryRelationHandle(new PreparedQuery("SELECT * FROM first", List.of())),
                TupleDomain.all(),
                ImmutableList.of(),
                Optional.empty(),
                OptionalLong.empty(),
                Optional.empty(),
                Optional.of(Set.of(new SchemaTableName(schema, "first"))),
                0,
                Optional.empty(),
                ImmutableList.of());

        // load
        assertStatisticsCacheStats(cachingJdbcClient).loads(1).misses(1).afterRunning(() -> {
            assertThat(cachingJdbcClient.getTableStatistics(session, queryOnFirst)).isEqualTo(NON_EMPTY_STATS);
        });

        // read from cache
        assertStatisticsCacheStats(cachingJdbcClient).hits(1).afterRunning(() -> {
            assertThat(cachingJdbcClient.getTableStatistics(session, queryOnFirst)).isEqualTo(NON_EMPTY_STATS);
        });

        // invalidate 'second'
        cachingJdbcClient.dropTable(SESSION, second);

        // read from cache again (no invalidation)
        assertStatisticsCacheStats(cachingJdbcClient).hits(1).afterRunning(() -> {
            assertThat(cachingJdbcClient.getTableStatistics(session, queryOnFirst)).isEqualTo(NON_EMPTY_STATS);
        });

        // invalidate 'first'
        cachingJdbcClient.dropTable(SESSION, first);

        // load again
        assertStatisticsCacheStats(cachingJdbcClient).loads(1).misses(1).afterRunning(() -> {
            assertThat(cachingJdbcClient.getTableStatistics(session, queryOnFirst)).isEqualTo(NON_EMPTY_STATS);
        });
    }

    @Test
    public void testTruncateTable()
    {
        CachingJdbcClient cachingJdbcClient = cachingClientBuilder()
                .delegate(jdbcClientWithTableStats())
                .build();
        ConnectorSession session = createSession("table");

        JdbcTableHandle table = createTable(new SchemaTableName(schema, "table"));

        // load
        assertStatisticsCacheStats(cachingJdbcClient).loads(1).misses(1).afterRunning(() -> {
            assertThat(cachingJdbcClient.getTableStatistics(session, table)).isEqualTo(NON_EMPTY_STATS);
        });

        // read from cache
        assertStatisticsCacheStats(cachingJdbcClient).hits(1).afterRunning(() -> {
            assertThat(cachingJdbcClient.getTableStatistics(session, table)).isEqualTo(NON_EMPTY_STATS);
        });

        // invalidate
        cachingJdbcClient.truncateTable(SESSION, table);

        // load again
        assertStatisticsCacheStats(cachingJdbcClient).loads(1).misses(1).afterRunning(() -> {
            assertThat(cachingJdbcClient.getTableStatistics(session, table)).isEqualTo(NON_EMPTY_STATS);
        });

        // read from cache
        assertStatisticsCacheStats(cachingJdbcClient).hits(1).afterRunning(() -> {
            assertThat(cachingJdbcClient.getTableStatistics(session, table)).isEqualTo(NON_EMPTY_STATS);
        });

        // cleanup
        this.jdbcClient.dropTable(SESSION, table);
    }

    @Test
    public void testCacheEmptyStatistics()
    {
        CachingJdbcClient cachingJdbcClient = cachingClientBuilder()
                .config(enableCache().setCacheMissing(true))
                .build();
        ConnectorSession session = createSession("table");
        JdbcTableHandle table = createTable(new SchemaTableName(schema, "table"));

        assertStatisticsCacheStats(cachingJdbcClient).loads(1).misses(1).afterRunning(() -> {
            assertThat(cachingJdbcClient.getTableStatistics(session, table)).isEqualTo(TableStatistics.empty());
        });

        assertStatisticsCacheStats(cachingJdbcClient).hits(1).afterRunning(() -> {
            assertThat(cachingJdbcClient.getTableStatistics(session, table)).isEqualTo(TableStatistics.empty());
        });

        // cleanup
        this.jdbcClient.dropTable(SESSION, table);
    }

    @Test
    public void testGetTableStatisticsDoNotCacheEmptyWhenCachingMissingIsDisabled()
    {
        CachingJdbcClient cachingJdbcClient = cachingClientBuilder()
                .config(enableCache().setCacheMissing(false))
                .build();
        ConnectorSession session = createSession("table");
        JdbcTableHandle table = createTable(new SchemaTableName(schema, "table"));

        assertStatisticsCacheStats(cachingJdbcClient).loads(1).misses(1).afterRunning(() -> {
            assertThat(cachingJdbcClient.getTableStatistics(session, table)).isEqualTo(TableStatistics.empty());
        });

        assertStatisticsCacheStats(cachingJdbcClient).loads(1).hits(1).misses(1).afterRunning(() -> {
            assertThat(cachingJdbcClient.getTableStatistics(session, table)).isEqualTo(TableStatistics.empty());
        });

        // cleanup
        this.jdbcClient.dropTable(SESSION, table);
    }

    @Test
    public void testDifferentIdentityKeys()
    {
        CachingJdbcClient cachingJdbcClient = cachingClientBuilder()
                .identityCacheMapping(new ExtraCredentialsBasedIdentityCacheMapping(new ExtraCredentialConfig()
                        .setUserCredentialName("user")
                        .setPasswordCredentialName("password")))
                .build();
        ConnectorSession alice = createUserSession("alice");
        ConnectorSession bob = createUserSession("bob");

        JdbcTableHandle table = createTable(new SchemaTableName(schema, "table"));

        assertTableNamesCache(cachingJdbcClient).loads(2).misses(2).afterRunning(() -> {
            assertThat(cachingJdbcClient.getTableNames(alice, Optional.empty())).contains(table.getRequiredNamedRelation().getSchemaTableName());
            assertThat(cachingJdbcClient.getTableNames(bob, Optional.empty())).contains(table.getRequiredNamedRelation().getSchemaTableName());
        });

        assertTableNamesCache(cachingJdbcClient).hits(2).afterRunning(() -> {
            assertThat(cachingJdbcClient.getTableNames(alice, Optional.empty())).contains(table.getRequiredNamedRelation().getSchemaTableName());
            assertThat(cachingJdbcClient.getTableNames(bob, Optional.empty())).contains(table.getRequiredNamedRelation().getSchemaTableName());
        });

        // Drop tables by not using caching jdbc client
        jdbcClient.dropTable(SESSION, table);
    }

    @Test
    public void testTablePropertiesCached()
    {
        AtomicInteger uncachedDelegateCalls = new AtomicInteger();
        AtomicInteger cachedDelegateCalls = new AtomicInteger();
        AtomicReference<Map<String, Object>> currentProperties = new AtomicReference<>(ImmutableMap.of("prop", "v1"));

        JdbcClient uncachedDelegate = jdbcClientWithTableProperties((_, _) -> {
            uncachedDelegateCalls.incrementAndGet();
            return currentProperties.get();
        });
        CachingJdbcClient uncachedClient = cachingClientBuilder()
                .delegate(uncachedDelegate)
                .config(new BaseJdbcConfig().setMetadataCacheTtl(ZERO))
                .build();

        JdbcClient cachedDelegate = jdbcClientWithTableProperties((_, _) -> {
            cachedDelegateCalls.incrementAndGet();
            return currentProperties.get();
        });
        CachingJdbcClient cachingJdbcClient = cachingClientBuilder()
                .delegate(cachedDelegate)
                .build();

        JdbcTableHandle table = createTable(new SchemaTableName(schema, "table_properties_cached"));

        // Baseline without caching: 5 calls -> 5 delegate invocations
        assertTablePropertiesCacheStats(uncachedClient).loads(5).misses(5).afterRunning(() -> {
            for (int i = 0; i < 5; i++) {
                assertThat(uncachedClient.getTableProperties(SESSION, table)).containsExactlyEntriesOf(ImmutableMap.of("prop", "v1"));
            }
        });
        assertThat(uncachedDelegateCalls.get()).isEqualTo(5);

        // With caching: 5 calls -> 1 delegate invocation (1 miss/load, 4 hits)
        assertTablePropertiesCacheStats(cachingJdbcClient).loads(1).misses(1).hits(4).afterRunning(() -> {
            assertThat(cachingJdbcClient.getTableProperties(SESSION, table)).containsExactlyEntriesOf(ImmutableMap.of("prop", "v1"));
            currentProperties.set(ImmutableMap.of("prop", "v2"));
            for (int i = 0; i < 4; i++) {
                assertThat(cachingJdbcClient.getTableProperties(SESSION, table)).containsExactlyEntriesOf(ImmutableMap.of("prop", "v1"));
            }
        });
        assertThat(cachedDelegateCalls.get()).isEqualTo(1);

        dropTable(table);
    }

    @Test
    public void testTablePropertiesCachedPerSessionAndIdentity()
    {
        AtomicInteger delegateCalls = new AtomicInteger();
        CachingJdbcClient cachingJdbcClient = cachingClientBuilder()
                .delegate(jdbcClientWithTableProperties((session, _) -> {
                    delegateCalls.incrementAndGet();
                    String sessionName = session.getProperty("session_name", String.class);
                    return ImmutableMap.of(
                            "user", session.getUser(),
                            "session", sessionName == null ? "default" : sessionName);
                }))
                .identityCacheMapping(new ExtraCredentialsBasedIdentityCacheMapping(new ExtraCredentialConfig()
                        .setUserCredentialName("user")
                        .setPasswordCredentialName("password")))
                .build();

        ConnectorSession aliceFirst = TestingConnectorSession.builder()
                .setIdentity(ConnectorIdentity.forUser("alice")
                        .withExtraCredentials(ImmutableMap.of("user", "alice"))
                        .build())
                .setPropertyMetadata(PROPERTY_METADATA)
                .setPropertyValues(ImmutableMap.of("session_name", "first"))
                .build();
        ConnectorSession aliceSecond = TestingConnectorSession.builder()
                .setIdentity(ConnectorIdentity.forUser("alice")
                        .withExtraCredentials(ImmutableMap.of("user", "alice"))
                        .build())
                .setPropertyMetadata(PROPERTY_METADATA)
                .setPropertyValues(ImmutableMap.of("session_name", "second"))
                .build();
        ConnectorSession bobFirst = TestingConnectorSession.builder()
                .setIdentity(ConnectorIdentity.forUser("bob")
                        .withExtraCredentials(ImmutableMap.of("user", "bob"))
                        .build())
                .setPropertyMetadata(PROPERTY_METADATA)
                .setPropertyValues(ImmutableMap.of("session_name", "first"))
                .build();

        JdbcTableHandle table = createTable(new SchemaTableName(schema, "table_properties_scoped"));

        assertTablePropertiesCacheStats(cachingJdbcClient).loads(3).misses(3).afterRunning(() -> {
            assertThat(cachingJdbcClient.getTableProperties(aliceFirst, table))
                    .containsExactlyEntriesOf(ImmutableMap.of("user", "alice", "session", "first"));
            assertThat(cachingJdbcClient.getTableProperties(aliceSecond, table))
                    .containsExactlyEntriesOf(ImmutableMap.of("user", "alice", "session", "second"));
            assertThat(cachingJdbcClient.getTableProperties(bobFirst, table))
                    .containsExactlyEntriesOf(ImmutableMap.of("user", "bob", "session", "first"));
        });
        assertThat(delegateCalls.get()).isEqualTo(3);

        assertTablePropertiesCacheStats(cachingJdbcClient).hits(3).afterRunning(() -> {
            assertThat(cachingJdbcClient.getTableProperties(aliceFirst, table))
                    .containsExactlyEntriesOf(ImmutableMap.of("user", "alice", "session", "first"));
            assertThat(cachingJdbcClient.getTableProperties(aliceSecond, table))
                    .containsExactlyEntriesOf(ImmutableMap.of("user", "alice", "session", "second"));
            assertThat(cachingJdbcClient.getTableProperties(bobFirst, table))
                    .containsExactlyEntriesOf(ImmutableMap.of("user", "bob", "session", "first"));
        });
        assertThat(delegateCalls.get()).isEqualTo(3);

        dropTable(table);
    }

    @Test
    public void testTablePropertiesSyntheticHandleBypassesCache()
    {
        AtomicInteger delegateCalls = new AtomicInteger();
        CachingJdbcClient cachingJdbcClient = cachingClientBuilder()
                .delegate(jdbcClientWithTableProperties((_, _) -> {
                    delegateCalls.incrementAndGet();
                    return ImmutableMap.of("calls", delegateCalls.get());
                }))
                .build();

        JdbcTableHandle plainTable = createTable(new SchemaTableName(schema, "table_properties_synthetic"));
        JdbcTableHandle constrainedTable = plainTable.intersectedWithConstraint(TupleDomain.none());
        JdbcTableHandle queryTable = new JdbcTableHandle(
                new JdbcQueryRelationHandle(new PreparedQuery("SELECT * FROM table_properties_synthetic", List.of())),
                TupleDomain.all(),
                ImmutableList.of(),
                Optional.empty(),
                OptionalLong.empty(),
                Optional.empty(),
                Optional.of(Set.of(plainTable.asPlainTable().getSchemaTableName())),
                0,
                Optional.empty(),
                ImmutableList.of());

        assertThat(constrainedTable.isSynthetic()).isTrue();
        assertThat(queryTable.isSynthetic()).isTrue();

        assertCacheStats(cachingJdbcClient).afterRunning(() -> {
            assertThat(cachingJdbcClient.getTableProperties(SESSION, constrainedTable)).containsExactlyEntriesOf(ImmutableMap.of("calls", 1));
            assertThat(cachingJdbcClient.getTableProperties(SESSION, constrainedTable)).containsExactlyEntriesOf(ImmutableMap.of("calls", 2));
            assertThat(cachingJdbcClient.getTableProperties(SESSION, queryTable)).containsExactlyEntriesOf(ImmutableMap.of("calls", 3));
            assertThat(cachingJdbcClient.getTableProperties(SESSION, queryTable)).containsExactlyEntriesOf(ImmutableMap.of("calls", 4));
        });
        assertThat(delegateCalls.get()).isEqualTo(4);

        dropTable(plainTable);
    }

    @Test
    public void testTablePropertiesCacheInvalidation()
    {
        AtomicInteger version = new AtomicInteger(1);
        CachingJdbcClient cachingJdbcClient = cachingClientBuilder()
                .delegate(jdbcClientWithTableProperties((_, handle) -> ImmutableMap.of(
                        "table", handle.asPlainTable().getSchemaTableName().getTableName(),
                        "version", version.get())))
                .build();
        ConnectorSession firstSession = createSession("first");
        ConnectorSession secondSession = createSession("second");

        JdbcTableHandle firstTable = createTable(new SchemaTableName(schema, "first_props_table"));
        JdbcTableHandle secondTable = createTable(new SchemaTableName(schema, "second_props_table"));

        // Populate cache for both tables across both sessions
        assertTablePropertiesCacheStats(cachingJdbcClient).loads(4).misses(4).afterRunning(() -> {
            assertThat(cachingJdbcClient.getTableProperties(firstSession, firstTable))
                    .containsExactlyEntriesOf(ImmutableMap.of("table", "first_props_table", "version", 1));
            assertThat(cachingJdbcClient.getTableProperties(secondSession, firstTable))
                    .containsExactlyEntriesOf(ImmutableMap.of("table", "first_props_table", "version", 1));
            assertThat(cachingJdbcClient.getTableProperties(firstSession, secondTable))
                    .containsExactlyEntriesOf(ImmutableMap.of("table", "second_props_table", "version", 1));
            assertThat(cachingJdbcClient.getTableProperties(secondSession, secondTable))
                    .containsExactlyEntriesOf(ImmutableMap.of("table", "second_props_table", "version", 1));
        });

        version.set(2);
        // setTableProperties invalidates only firstTable for all sessions
        cachingJdbcClient.setTableProperties(firstSession, firstTable, ImmutableMap.of());

        assertTablePropertiesCacheStats(cachingJdbcClient).loads(2).misses(2).afterRunning(() -> {
            assertThat(cachingJdbcClient.getTableProperties(firstSession, firstTable))
                    .containsExactlyEntriesOf(ImmutableMap.of("table", "first_props_table", "version", 2));
            assertThat(cachingJdbcClient.getTableProperties(secondSession, firstTable))
                    .containsExactlyEntriesOf(ImmutableMap.of("table", "first_props_table", "version", 2));
        });

        // secondTable remains cached
        assertTablePropertiesCacheStats(cachingJdbcClient).hits(2).afterRunning(() -> {
            assertThat(cachingJdbcClient.getTableProperties(firstSession, secondTable))
                    .containsExactlyEntriesOf(ImmutableMap.of("table", "second_props_table", "version", 1));
            assertThat(cachingJdbcClient.getTableProperties(secondSession, secondTable))
                    .containsExactlyEntriesOf(ImmutableMap.of("table", "second_props_table", "version", 1));
        });

        version.set(3);
        // dropTable invalidates firstTable while secondTable remains cached
        cachingJdbcClient.dropTable(firstSession, firstTable);
        JdbcTableHandle recreatedFirstTable = createTable(new SchemaTableName(schema, "first_props_table"));

        assertTablePropertiesCacheStats(cachingJdbcClient).loads(1).misses(1).hits(1).afterRunning(() -> {
            assertThat(cachingJdbcClient.getTableProperties(firstSession, recreatedFirstTable))
                    .containsExactlyEntriesOf(ImmutableMap.of("table", "first_props_table", "version", 3));
            assertThat(cachingJdbcClient.getTableProperties(firstSession, secondTable))
                    .containsExactlyEntriesOf(ImmutableMap.of("table", "second_props_table", "version", 1));
        });

        dropTable(recreatedFirstTable);
        dropTable(secondTable);
    }

    @Test
    public void testTablePrimaryKeysCacheInvalidation()
    {
        AtomicInteger primaryKeyCalls = new AtomicInteger();
        JdbcColumnHandle pkColumn = JdbcColumnHandle.builder()
                .setColumnName("id")
                .setJdbcTypeHandle(new JdbcTypeHandle(Types.INTEGER, Optional.of("integer"), Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty()))
                .setColumnType(INTEGER)
                .build();
        CachingJdbcClient cachingJdbcClient = cachingClientBuilder()
                .delegate(new ForwardingJdbcClient()
                {
                    @Override
                    protected JdbcClient delegate()
                    {
                        return database.getJdbcClient();
                    }

                    @Override
                    public List<JdbcColumnHandle> getPrimaryKeys(ConnectorSession session, RemoteTableName remoteTableName)
                    {
                        primaryKeyCalls.incrementAndGet();
                        return ImmutableList.of(pkColumn);
                    }
                })
                .build();

        JdbcTableHandle table = createTable(new SchemaTableName(schema, "pk_invalidation_table"));
        // MySQL-style RemoteTableName with catalogName set and schemaName empty (must not call RemoteTableName.getSchemaTableName())
        RemoteTableName mysqlStyleRemoteTableName = new RemoteTableName(Optional.of("my_catalog"), Optional.empty(), "PK_INVALIDATION_TABLE");

        assertTablePrimaryKeysCacheStats(cachingJdbcClient).loads(1).misses(1).afterRunning(() -> {
            assertThat(cachingJdbcClient.getPrimaryKeys(SESSION, mysqlStyleRemoteTableName)).containsExactly(pkColumn);
        });
        assertTablePrimaryKeysCacheStats(cachingJdbcClient).hits(1).afterRunning(() -> {
            assertThat(cachingJdbcClient.getPrimaryKeys(SESSION, mysqlStyleRemoteTableName)).containsExactly(pkColumn);
        });
        assertThat(primaryKeyCalls.get()).isEqualTo(1);

        // invalidateTableCaches via dropTable must evict tablePrimaryKeysCache without throwing NoSuchElementException
        cachingJdbcClient.dropTable(SESSION, table);

        assertTablePrimaryKeysCacheStats(cachingJdbcClient).loads(1).misses(1).afterRunning(() -> {
            assertThat(cachingJdbcClient.getPrimaryKeys(SESSION, mysqlStyleRemoteTableName)).containsExactly(pkColumn);
        });
        assertThat(primaryKeyCalls.get()).isEqualTo(2);

        // flushCache must also evict tablePrimaryKeysCache
        cachingJdbcClient.flushCache();

        assertTablePrimaryKeysCacheStats(cachingJdbcClient).loads(1).misses(1).afterRunning(() -> {
            assertThat(cachingJdbcClient.getPrimaryKeys(SESSION, mysqlStyleRemoteTableName)).containsExactly(pkColumn);
        });
        assertThat(primaryKeyCalls.get()).isEqualTo(3);
    }

    @Test
    public void testFlushCache()
            throws Exception
    {
        AtomicInteger tablePropertiesCalls = new AtomicInteger();
        AtomicInteger primaryKeysCalls = new AtomicInteger();
        JdbcColumnHandle pkColumn = JdbcColumnHandle.builder()
                .setColumnName("id")
                .setJdbcTypeHandle(new JdbcTypeHandle(Types.INTEGER, Optional.of("integer"), Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty()))
                .setColumnType(INTEGER)
                .build();
        CachingJdbcClient cachingJdbcClient = cachingClientBuilder()
                .delegate(new ForwardingJdbcClient()
                {
                    @Override
                    protected JdbcClient delegate()
                    {
                        return database.getJdbcClient();
                    }

                    @Override
                    public TableStatistics getTableStatistics(ConnectorSession session, JdbcTableHandle handle)
                    {
                        return NON_EMPTY_STATS;
                    }

                    @Override
                    public Map<String, Object> getTableProperties(ConnectorSession session, JdbcTableHandle tableHandle)
                    {
                        tablePropertiesCalls.incrementAndGet();
                        return ImmutableMap.of("calls", tablePropertiesCalls.get());
                    }

                    @Override
                    public List<JdbcColumnHandle> getPrimaryKeys(ConnectorSession session, RemoteTableName remoteTableName)
                    {
                        primaryKeysCalls.incrementAndGet();
                        return ImmutableList.of(pkColumn);
                    }
                })
                .build();
        ConnectorSession session = createSession("asession");

        SchemaTableName tableName = new SchemaTableName(schema, "atable");
        JdbcTableHandle first = createTable(tableName);
        createProcedure("flush_test_procedure");
        ProcedureQuery procedureQuery = new ProcedureQuery("CALL %s.flush_test_procedure ('%s')".formatted(schema, tableName));
        RemoteTableName mysqlStyleRemoteTableName = new RemoteTableName(Optional.of("my_catalog"), Optional.empty(), "ATABLE");

        // load all caches
        assertStatisticsCacheStats(cachingJdbcClient).loads(1).misses(1).afterRunning(() -> {
            assertThat(cachingJdbcClient.getTableStatistics(session, first)).isEqualTo(NON_EMPTY_STATS);
        });
        assertTablePropertiesCacheStats(cachingJdbcClient).loads(1).misses(1).afterRunning(() -> {
            assertThat(cachingJdbcClient.getTableProperties(session, first)).containsExactlyEntriesOf(ImmutableMap.of("calls", 1));
        });
        assertTablePrimaryKeysCacheStats(cachingJdbcClient).loads(1).misses(1).afterRunning(() -> {
            assertThat(cachingJdbcClient.getPrimaryKeys(session, mysqlStyleRemoteTableName)).containsExactly(pkColumn);
        });
        JdbcProcedureHandle cachedProcedure = assertProcedureHandleByQueryCache(cachingJdbcClient)
                .loads(1)
                .misses(1)
                .calling(() -> cachingJdbcClient.getProcedureHandle(session, procedureQuery));

        // read from caches
        assertStatisticsCacheStats(cachingJdbcClient).hits(1).afterRunning(() -> {
            assertThat(cachingJdbcClient.getTableStatistics(session, first)).isEqualTo(NON_EMPTY_STATS);
        });
        assertTablePropertiesCacheStats(cachingJdbcClient).hits(1).afterRunning(() -> {
            assertThat(cachingJdbcClient.getTableProperties(session, first)).containsExactlyEntriesOf(ImmutableMap.of("calls", 1));
        });
        assertTablePrimaryKeysCacheStats(cachingJdbcClient).hits(1).afterRunning(() -> {
            assertThat(cachingJdbcClient.getPrimaryKeys(session, mysqlStyleRemoteTableName)).containsExactly(pkColumn);
        });
        assertProcedureHandleByQueryCache(cachingJdbcClient).hits(1).afterRunning(() -> {
            assertThat(cachingJdbcClient.getProcedureHandle(session, procedureQuery)).isSameAs(cachedProcedure);
        });

        // flush cache
        cachingJdbcClient.flushCache();

        // all caches reload after flush
        assertStatisticsCacheStats(cachingJdbcClient).loads(1).misses(1).afterRunning(() -> {
            assertThat(cachingJdbcClient.getTableStatistics(session, first)).isEqualTo(NON_EMPTY_STATS);
        });
        assertTablePropertiesCacheStats(cachingJdbcClient).loads(1).misses(1).afterRunning(() -> {
            assertThat(cachingJdbcClient.getTableProperties(session, first)).containsExactlyEntriesOf(ImmutableMap.of("calls", 2));
        });
        assertTablePrimaryKeysCacheStats(cachingJdbcClient).loads(1).misses(1).afterRunning(() -> {
            assertThat(cachingJdbcClient.getPrimaryKeys(session, mysqlStyleRemoteTableName)).containsExactly(pkColumn);
        });
        JdbcProcedureHandle reloadedProcedure = assertProcedureHandleByQueryCache(cachingJdbcClient)
                .loads(1)
                .misses(1)
                .calling(() -> cachingJdbcClient.getProcedureHandle(session, procedureQuery));
        assertThat(reloadedProcedure).isNotSameAs(cachedProcedure);
        assertThat(reloadedProcedure.getProcedureQuery()).isEqualTo(procedureQuery);
        assertThat(tablePropertiesCalls.get()).isEqualTo(2);
        assertThat(primaryKeysCalls.get()).isEqualTo(2);

        // read from caches again
        assertStatisticsCacheStats(cachingJdbcClient).hits(1).afterRunning(() -> {
            assertThat(cachingJdbcClient.getTableStatistics(session, first)).isEqualTo(NON_EMPTY_STATS);
        });
        assertTablePropertiesCacheStats(cachingJdbcClient).hits(1).afterRunning(() -> {
            assertThat(cachingJdbcClient.getTableProperties(session, first)).containsExactlyEntriesOf(ImmutableMap.of("calls", 2));
        });
        assertTablePrimaryKeysCacheStats(cachingJdbcClient).hits(1).afterRunning(() -> {
            assertThat(cachingJdbcClient.getPrimaryKeys(session, mysqlStyleRemoteTableName)).containsExactly(pkColumn);
        });
        assertProcedureHandleByQueryCache(cachingJdbcClient).hits(1).afterRunning(() -> {
            assertThat(cachingJdbcClient.getProcedureHandle(session, procedureQuery)).isSameAs(reloadedProcedure);
        });

        // cleanup
        dropProcedure("flush_test_procedure");
        jdbcClient.dropTable(SESSION, first);
    }

    @Test
    @Timeout(60)
    public void testConcurrentSchemaCreateAndDrop()
    {
        CachingJdbcClient cachingJdbcClient = cachingClientBuilder()
                .delegate(jdbcClientWithTableStats())
                .build();
        ConnectorSession session = createSession("asession");
        List<Future<?>> futures = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            futures.add(executor.submit(() -> {
                String schemaName = "schema_" + randomNameSuffix();
                assertThat(cachingJdbcClient.getSchemaNames(session)).doesNotContain(schemaName);
                cachingJdbcClient.createSchema(session, schemaName);
                assertThat(cachingJdbcClient.getSchemaNames(session)).contains(schemaName);
                cachingJdbcClient.dropSchema(session, schemaName, false);
                assertThat(cachingJdbcClient.getSchemaNames(session)).doesNotContain(schemaName);
                return null;
            }));
        }

        futures.forEach(Futures::getUnchecked);
    }

    @Test
    @Timeout(60)
    public void testLoadFailureNotSharedWhenDisabled()
            throws Exception
    {
        AtomicBoolean first = new AtomicBoolean(true);
        CyclicBarrier barrier = new CyclicBarrier(2);

        CachingJdbcClient cachingJdbcClient = cachingClientBuilder()
                .delegate(new ForwardingJdbcClient()
                {
                    private final JdbcClient delegate = database.getJdbcClient();

                    @Override
                    protected JdbcClient delegate()
                    {
                        return delegate;
                    }

                    @Override
                    public Optional<JdbcTableHandle> getTableHandle(ConnectorSession session, SchemaTableName schemaTableName)
                    {
                        if (first.compareAndSet(true, false)) {
                            // first
                            try {
                                // increase chances that second thread calls cache.get before we return
                                Thread.sleep(5);
                            }
                            catch (InterruptedException e1) {
                                throw new RuntimeException(e1);
                            }
                            throw new RuntimeException("first attempt is poised to fail");
                        }
                        return super.getTableHandle(session, schemaTableName);
                    }
                })
                // ttl is 0, cache is disabled
                .config(new BaseJdbcConfig().setMetadataCacheTtl(ZERO))
                .build();

        SchemaTableName tableName = new SchemaTableName(schema, "test_load_failure_not_shared");
        createTable(tableName);
        ConnectorSession session = createSession("session");

        List<Future<JdbcTableHandle>> futures = new ArrayList<>();
        for (int i = 0; i < 2; i++) {
            futures.add(executor.submit(() -> {
                barrier.await(10, SECONDS);
                return cachingJdbcClient.getTableHandle(session, tableName).orElseThrow();
            }));
        }

        List<String> results = new ArrayList<>();
        for (Future<JdbcTableHandle> future : futures) {
            try {
                results.add(future.get().toString());
            }
            catch (ExecutionException e) {
                results.add(e.getCause().toString());
            }
        }

        assertThat(results)
                .containsExactlyInAnyOrder(
                        "example.test_load_failure_not_shared " + database.getDatabaseName() + ".EXAMPLE.TEST_LOAD_FAILURE_NOT_SHARED",
                        "com.google.common.util.concurrent.UncheckedExecutionException: java.lang.RuntimeException: first attempt is poised to fail");
    }

    @Test
    public void testSpecificSchemaAndTableCaches()
    {
        TestingTicker ticker = new TestingTicker();
        CachingJdbcClient cachingJdbcClient = cachingClientBuilder()
                .ticker(ticker)
                .config(new BaseJdbcConfig()
                        .setMetadataCacheTtl(FOREVER)
                        .setSchemaNamesCacheTtl(new Duration(30, SECONDS))
                        .setTableNamesCacheTtl(new Duration(20, SECONDS))
                        // decreased ttl for schema and table names mostly makes sense with cacheMissing == false
                        .setCacheMissing(false))
                .build();
        String secondSchema = schema + "_two";
        SchemaTableName firstName = new SchemaTableName(schema, "first_table");
        SchemaTableName secondName = new SchemaTableName(secondSchema, "second_table");

        ConnectorSession session = createSession("asession");
        JdbcTableHandle first = createTable(firstName);

        // load schema names, tables names, table handles
        assertSchemaNamesCache(cachingJdbcClient).loads(1).misses(1).afterRunning(() -> {
            assertThat(cachingJdbcClient.getSchemaNames(session))
                    .contains(schema)
                    .doesNotContain(secondSchema);
        });
        assertTableNamesCache(cachingJdbcClient).loads(1).misses(1).afterRunning(() -> {
            assertThat(cachingJdbcClient.getTableNames(session, Optional.empty()))
                    .contains(firstName)
                    .doesNotContain(secondName);
        });
        assertTableHandleByNameCache(cachingJdbcClient).misses(1).loads(1).afterRunning(() -> {
            assertThat(cachingJdbcClient.getTableHandle(session, firstName)).isNotEmpty();
        });
        assertTableHandleByNameCache(cachingJdbcClient).misses(1).loads(1).afterRunning(() -> {
            assertThat(cachingJdbcClient.getTableHandle(session, secondName)).isEmpty();
        });

        jdbcClient.createSchema(SESSION, secondSchema);
        JdbcTableHandle second = createTable(secondName);

        // cached schema names, table names, table handles
        assertSchemaNamesCache(cachingJdbcClient).hits(1).afterRunning(() -> {
            assertThat(cachingJdbcClient.getSchemaNames(session))
                    .contains(schema)
                    .doesNotContain(secondSchema);
        });
        assertTableNamesCache(cachingJdbcClient).hits(1).afterRunning(() -> {
            assertThat(cachingJdbcClient.getTableNames(session, Optional.empty()))
                    .contains(firstName)
                    .doesNotContain(secondName);
        });
        assertTableHandleByNameCache(cachingJdbcClient).hits(1).afterRunning(() -> {
            assertThat(cachingJdbcClient.getTableHandle(session, firstName)).isNotEmpty();
        });
        assertTableHandleByNameCache(cachingJdbcClient).hits(1).misses(1).loads(1).afterRunning(() -> {
            assertThat(cachingJdbcClient.getTableHandle(session, secondName)).isNotEmpty();
        });

        // reloads table names, retains schema names and table handles
        ticker.increment(25, SECONDS);
        assertSchemaNamesCache(cachingJdbcClient).hits(1).afterRunning(() -> {
            assertThat(cachingJdbcClient.getSchemaNames(session))
                    .contains(schema)
                    .doesNotContain(secondSchema);
        });
        assertTableNamesCache(cachingJdbcClient).loads(1).misses(1).afterRunning(() -> {
            assertThat(cachingJdbcClient.getTableNames(session, Optional.empty()))
                    .contains(firstName, secondName);
        });
        assertTableHandleByNameCache(cachingJdbcClient).hits(1).afterRunning(() -> {
            assertThat(cachingJdbcClient.getTableHandle(session, firstName)).isNotEmpty();
        });
        assertTableHandleByNameCache(cachingJdbcClient).hits(1).afterRunning(() -> {
            assertThat(cachingJdbcClient.getTableHandle(session, secondName)).isNotEmpty();
        });

        // reloads tables names and schema names, but retains table handles
        ticker.increment(35, SECONDS);
        assertSchemaNamesCache(cachingJdbcClient).loads(1).misses(1).afterRunning(() -> {
            assertThat(cachingJdbcClient.getSchemaNames(session))
                    .contains(schema, secondSchema);
        });
        assertTableNamesCache(cachingJdbcClient).loads(1).misses(1).afterRunning(() -> {
            assertThat(cachingJdbcClient.getTableNames(session, Optional.empty()))
                    .contains(firstName, secondName);
        });
        assertTableHandleByNameCache(cachingJdbcClient).hits(1).afterRunning(() -> {
            assertThat(cachingJdbcClient.getTableHandle(session, firstName)).isNotEmpty();
        });
        assertTableHandleByNameCache(cachingJdbcClient).hits(1).afterRunning(() -> {
            assertThat(cachingJdbcClient.getTableHandle(session, secondName)).isNotEmpty();
        });

        jdbcClient.dropTable(SESSION, first);
        jdbcClient.dropTable(SESSION, second);
        jdbcClient.dropSchema(SESSION, secondSchema, false);
    }

    @Test
    public void testCacheOnlyStatistics()
            throws Exception
    {
        CachingJdbcClient cachingJdbcClient = cachingClientBuilder()
                .delegate(jdbcClientWithTableStats())
                .config(new BaseJdbcConfig()
                        .setMetadataCacheTtl(ZERO)
                        .setStatisticsCacheTtl(FOREVER))
                .build();
        SchemaTableName phantomTable = new SchemaTableName(schema, "phantom_table");

        createTable(phantomTable);

        JdbcTableHandle firstHandle = assertTableHandleByNameCache(cachingJdbcClient)
                .misses(2)
                .loads(1)
                .calling(() -> cachingJdbcClient.getTableHandle(SESSION, phantomTable)).orElseThrow();

        assertStatisticsCacheStats(cachingJdbcClient)
                .misses(1)
                .loads(1)
                .calling(() -> cachingJdbcClient.getTableStatistics(SESSION, firstHandle));

        // Handle is afresh, not cached
        JdbcTableHandle secondHandle = assertTableHandleByNameCache(cachingJdbcClient)
                .misses(2)
                .loads(1)
                .calling(() -> cachingJdbcClient.getTableHandle(SESSION, phantomTable)).orElseThrow();

        // Stats come from the cache
        assertStatisticsCacheStats(cachingJdbcClient)
                .hits(1)
                .calling(() -> cachingJdbcClient.getTableStatistics(SESSION, secondHandle));

        dropTable(phantomTable);
    }

    private JdbcTableHandle getAnyTable(String schema)
    {
        SchemaTableName tableName = jdbcClient.getTableNames(SESSION, Optional.of(schema))
                .stream()
                .filter(schemaTableName -> !"public".equals(schemaTableName.getTableName()))
                .findAny()
                .orElseThrow();
        return jdbcClient.getTableHandle(SESSION, tableName).orElseThrow();
    }

    private JdbcColumnHandle addColumn(JdbcTableHandle tableHandle)
    {
        return addColumn(tableHandle, "phantom_column");
    }

    private JdbcColumnHandle addColumn(JdbcTableHandle tableHandle, String columnName)
    {
        return addColumn(jdbcClient, tableHandle, columnName);
    }

    private JdbcColumnHandle addColumn(JdbcClient client, JdbcTableHandle tableHandle, String columnName)
    {
        ColumnMetadata columnMetadata = new ColumnMetadata(columnName, INTEGER);
        client.addColumn(SESSION, tableHandle, columnMetadata, new ColumnPosition.Last());
        return getColumns(SESSION, client, tableHandle)
                .stream()
                .filter(jdbcColumnHandle -> jdbcColumnHandle.getColumnMetadata().equals(columnMetadata))
                .collect(onlyElement());
    }

    private static ConnectorSession createSession(String sessionName)
    {
        return TestingConnectorSession.builder()
                .setPropertyMetadata(PROPERTY_METADATA)
                .setPropertyValues(ImmutableMap.of("session_name", sessionName))
                .build();
    }

    private static ConnectorSession createUserSession(String userName)
    {
        return TestingConnectorSession.builder()
                .setIdentity(ConnectorIdentity.forUser(userName)
                        .withExtraCredentials(ImmutableMap.of("user", userName))
                        .build())
                .build();
    }

    @Test
    public void testEverythingImplemented()
    {
        assertAllMethodsOverridden(JdbcClient.class, CachingJdbcClient.class);
    }

    private CachingJdbcClient createCachingJdbcClient()
    {
        return cachingClientBuilder().build();
    }

    private CachingJdbcClientBuilder cachingClientBuilder()
    {
        return new CachingJdbcClientBuilder()
                .ticker(Ticker.systemTicker())
                .delegate(database.getJdbcClient())
                .sessionPropertiesProviders(SESSION_PROPERTIES_PROVIDERS)
                .identityCacheMapping(new SingletonIdentityCacheMapping())
                .config(enableCache());
    }

    private static class CachingJdbcClientBuilder
    {
        private Ticker ticker;
        private JdbcClient delegate;
        private Set<SessionPropertiesProvider> sessionPropertiesProviders;
        private IdentityCacheMapping identityCacheMapping;
        private BaseJdbcConfig config;

        public CachingJdbcClientBuilder ticker(Ticker ticker)
        {
            this.ticker = ticker;
            return this;
        }

        public CachingJdbcClientBuilder delegate(JdbcClient delegate)
        {
            this.delegate = delegate;
            return this;
        }

        public CachingJdbcClientBuilder sessionPropertiesProviders(Set<SessionPropertiesProvider> sessionPropertiesProviders)
        {
            this.sessionPropertiesProviders = sessionPropertiesProviders;
            return this;
        }

        public CachingJdbcClientBuilder identityCacheMapping(IdentityCacheMapping identityCacheMapping)
        {
            this.identityCacheMapping = identityCacheMapping;
            return this;
        }

        public CachingJdbcClientBuilder config(BaseJdbcConfig config)
        {
            this.config = config;
            return this;
        }

        CachingJdbcClient build()
        {
            return new CachingJdbcClient(
                    ticker,
                    delegate,
                    sessionPropertiesProviders,
                    identityCacheMapping,
                    config.getMetadataCacheTtl(),
                    config.getSchemaNamesCacheTtl(),
                    config.getTableNamesCacheTtl(),
                    config.getStatisticsCacheTtl(),
                    config.isCacheMissing(),
                    config.getCacheMaximumSize());
        }
    }

    private JdbcClient jdbcClientWithTableProperties(BiFunction<ConnectorSession, JdbcTableHandle, Map<String, Object>> tablePropertiesProvider)
    {
        return new ForwardingJdbcClient()
        {
            @Override
            protected JdbcClient delegate()
            {
                return database.getJdbcClient();
            }

            @Override
            public Map<String, Object> getTableProperties(ConnectorSession session, JdbcTableHandle tableHandle)
            {
                return tablePropertiesProvider.apply(session, tableHandle);
            }

            @Override
            public void setTableProperties(ConnectorSession session, JdbcTableHandle handle, Map<String, Optional<Object>> properties) {}
        };
    }

    private JdbcClient jdbcClientWithTableStats()
    {
        return new ForwardingJdbcClient()
        {
            @Override
            protected JdbcClient delegate()
            {
                return database.getJdbcClient();
            }

            @Override
            public TableStatistics getTableStatistics(ConnectorSession session, JdbcTableHandle handle)
            {
                return NON_EMPTY_STATS;
            }
        };
    }

    private static BaseJdbcConfig enableCache()
    {
        return new BaseJdbcConfig().setMetadataCacheTtl(FOREVER);
    }

    private static SingleJdbcCacheStatsAssertions assertSchemaNamesCache(CachingJdbcClient client)
    {
        return assertCacheStats(client, CachingJdbcCache.SCHEMA_NAMES_CACHE);
    }

    private static SingleJdbcCacheStatsAssertions assertTableNamesCache(CachingJdbcClient client)
    {
        return assertCacheStats(client, CachingJdbcCache.TABLE_NAMES_CACHE);
    }

    private static SingleJdbcCacheStatsAssertions assertTableHandleByNameCache(CachingJdbcClient client)
    {
        return assertCacheStats(client, CachingJdbcCache.TABLE_HANDLES_BY_NAME_CACHE);
    }

    private static SingleJdbcCacheStatsAssertions assertTableHandleByQueryCache(CachingJdbcClient client)
    {
        return assertCacheStats(client, CachingJdbcCache.TABLE_HANDLES_BY_QUERY_CACHE);
    }

    private static SingleJdbcCacheStatsAssertions assertProcedureHandleByQueryCache(CachingJdbcClient client)
    {
        return assertCacheStats(client, CachingJdbcCache.PROCEDURE_HANDLES_BY_QUERY_CACHE);
    }

    private static SingleJdbcCacheStatsAssertions assertColumnCacheStats(CachingJdbcClient client)
    {
        return assertCacheStats(client, CachingJdbcCache.COLUMNS_CACHE);
    }

    private static SingleJdbcCacheStatsAssertions assertTablePropertiesCacheStats(CachingJdbcClient client)
    {
        return assertCacheStats(client, CachingJdbcCache.TABLE_PROPERTIES_CACHE);
    }

    private static SingleJdbcCacheStatsAssertions assertStatisticsCacheStats(CachingJdbcClient client)
    {
        return assertCacheStats(client, CachingJdbcCache.STATISTICS_CACHE);
    }

    private static SingleJdbcCacheStatsAssertions assertTablePrimaryKeysCacheStats(CachingJdbcClient client)
    {
        return assertCacheStats(client, CachingJdbcCache.TABLE_PRIMARY_KEYS_CACHE);
    }

    private static SingleJdbcCacheStatsAssertions assertCacheStats(CachingJdbcClient client, CachingJdbcCache cache)
    {
        return new SingleJdbcCacheStatsAssertions(client, cache);
    }

    private static JdbcCacheStatsAssertions assertCacheStats(CachingJdbcClient client)
    {
        return new JdbcCacheStatsAssertions(client);
    }

    private static class SingleJdbcCacheStatsAssertions
    {
        private CachingJdbcCache chosenCache;
        private JdbcCacheStatsAssertions delegate;

        private SingleJdbcCacheStatsAssertions(CachingJdbcClient jdbcClient, CachingJdbcCache chosenCache)
        {
            this.chosenCache = requireNonNull(chosenCache, "chosenCache is null");
            delegate = new JdbcCacheStatsAssertions(jdbcClient);
        }

        public SingleJdbcCacheStatsAssertions loads(long value)
        {
            delegate.loads(chosenCache, value);
            return this;
        }

        public SingleJdbcCacheStatsAssertions hits(long value)
        {
            delegate.hits(chosenCache, value);
            return this;
        }

        public SingleJdbcCacheStatsAssertions misses(long value)
        {
            delegate.misses(chosenCache, value);
            return this;
        }

        public void afterRunning(Runnable runnable)
        {
            delegate.afterRunning(runnable);
        }

        public <T> T calling(Callable<T> callable)
                throws Exception
        {
            return delegate.calling(callable);
        }
    }

    private static class JdbcCacheStatsAssertions
    {
        private final CachingJdbcClient jdbcClient;

        private final Map<CachingJdbcCache, Long> loads = new HashMap<>();
        private final Map<CachingJdbcCache, Long> hits = new HashMap<>();
        private final Map<CachingJdbcCache, Long> misses = new HashMap<>();

        public JdbcCacheStatsAssertions(CachingJdbcClient jdbcClient)
        {
            this.jdbcClient = requireNonNull(jdbcClient, "jdbcClient is null");
        }

        public JdbcCacheStatsAssertions loads(CachingJdbcCache cache, long value)
        {
            loads.put(cache, value);
            return this;
        }

        public JdbcCacheStatsAssertions hits(CachingJdbcCache cache, long value)
        {
            hits.put(cache, value);
            return this;
        }

        public JdbcCacheStatsAssertions misses(CachingJdbcCache cache, long value)
        {
            misses.put(cache, value);
            return this;
        }

        public void afterRunning(Runnable runnable)
        {
            try {
                calling(() -> {
                    runnable.run();
                    return null;
                });
            }
            catch (Exception e) {
                throw new RuntimeException(e);
            }
        }

        public <T> T calling(Callable<T> callable)
                throws Exception
        {
            Map<CachingJdbcCache, CacheStats> beforeStats = Stream.of(CachingJdbcCache.values())
                    .collect(toImmutableMap(identity(), cache -> cache.statsGetter.apply(jdbcClient)));
            T value = callable.call();
            Map<CachingJdbcCache, CacheStats> afterStats = Stream.of(CachingJdbcCache.values())
                    .collect(toImmutableMap(identity(), cache -> cache.statsGetter.apply(jdbcClient)));

            for (CachingJdbcCache cache : CachingJdbcCache.values()) {
                long loadDelta = afterStats.get(cache).loadCount() - beforeStats.get(cache).loadCount();
                long missesDelta = afterStats.get(cache).missCount() - beforeStats.get(cache).missCount();
                long hitsDelta = afterStats.get(cache).hitCount() - beforeStats.get(cache).hitCount();

                assertThat(loadDelta).as(cache + " loads (delta)").isEqualTo(loads.getOrDefault(cache, 0L));
                assertThat(hitsDelta).as(cache + " hits (delta)").isEqualTo(hits.getOrDefault(cache, 0L));
                assertThat(missesDelta).as(cache + " misses (delta)").isEqualTo(misses.getOrDefault(cache, 0L));
            }

            return value;
        }
    }

    enum CachingJdbcCache
    {
        SCHEMA_NAMES_CACHE(CachingJdbcClient::getSchemaNamesCacheStats),
        TABLE_NAMES_CACHE(CachingJdbcClient::getTableNamesCacheStats),
        TABLE_HANDLES_BY_NAME_CACHE(CachingJdbcClient::getTableHandlesByNameCacheStats),
        TABLE_HANDLES_BY_QUERY_CACHE(CachingJdbcClient::getTableHandlesByQueryCacheStats),
        PROCEDURE_HANDLES_BY_QUERY_CACHE(CachingJdbcClient::getProcedureHandlesByQueryCacheStats),
        COLUMNS_CACHE(CachingJdbcClient::getColumnsCacheStats),
        TABLE_PROPERTIES_CACHE(CachingJdbcClient::getTablePropertiesCacheStats),
        STATISTICS_CACHE(CachingJdbcClient::getStatisticsCacheStats),
        TABLE_PRIMARY_KEYS_CACHE(CachingJdbcClient::getTablePrimaryKeysCacheStats),
        /**/;

        private final Function<CachingJdbcClient, CacheStats> statsGetter;

        CachingJdbcCache(Function<CachingJdbcClient, CacheStats> statsGetter)
        {
            this.statsGetter = requireNonNull(statsGetter, "statsGetter is null");
        }
    }
}
