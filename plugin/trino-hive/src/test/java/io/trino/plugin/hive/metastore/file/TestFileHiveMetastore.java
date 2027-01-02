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
package io.trino.plugin.hive.metastore.file;

import com.google.common.collect.ImmutableMap;
import com.google.common.io.Resources;
import io.trino.filesystem.ForwardingTrinoFileSystem;
import io.trino.filesystem.ForwardingTrinoInputFile;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.filesystem.TrinoInputFile;
import io.trino.filesystem.TrinoInputStream;
import io.trino.filesystem.VersionedContent;
import io.trino.filesystem.local.LocalFileSystemFactory;
import io.trino.metastore.Column;
import io.trino.metastore.Database;
import io.trino.metastore.HiveMetastore;
import io.trino.metastore.HivePrincipal;
import io.trino.metastore.StorageFormat;
import io.trino.metastore.Table;
import io.trino.plugin.hive.metastore.AbstractTestHiveMetastore;
import io.trino.spi.NodeVersion;
import io.trino.spi.security.ConnectorIdentity;
import io.trino.spi.security.RoleGrant;
import io.trino.spi.security.TrinoPrincipal;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static com.google.common.hash.Hashing.sha256;
import static com.google.common.io.MoreFiles.deleteRecursively;
import static com.google.common.io.RecursiveDeleteOption.ALLOW_INSECURE;
import static io.trino.hive.formats.HiveClassNames.HUDI_PARQUET_INPUT_FORMAT;
import static io.trino.hive.formats.HiveClassNames.MAPRED_PARQUET_OUTPUT_FORMAT_CLASS;
import static io.trino.hive.formats.HiveClassNames.PARQUET_HIVE_SERDE_CLASS;
import static io.trino.metastore.HiveType.HIVE_INT;
import static io.trino.metastore.PrincipalPrivileges.NO_PRIVILEGES;
import static io.trino.plugin.hive.HiveMetadata.TRINO_QUERY_ID_NAME;
import static io.trino.plugin.hive.TableType.EXTERNAL_TABLE;
import static io.trino.spi.security.PrincipalType.USER;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static java.nio.file.Files.createTempDirectory;
import static org.assertj.core.api.Assertions.assertThat;

final class TestFileHiveMetastore
        extends AbstractTestHiveMetastore
{
    private final Path tempDir;
    private final HiveMetastore metastore;

    TestFileHiveMetastore()
            throws IOException
    {
        tempDir = createTempDirectory("test");
        metastore = createMetastore(tempDir);
    }

    private static HiveMetastore createMetastore(Path directory)
    {
        return createMetastore(new LocalFileSystemFactory(directory));
    }

    private static HiveMetastore createMetastore(TrinoFileSystemFactory fileSystemFactory)
    {
        return new FileHiveMetastore(
                new NodeVersion("testversion"),
                fileSystemFactory,
                false,
                new FileHiveMetastoreConfig()
                        .setCatalogDirectory("local:///")
                        .setMetastoreUser("test")
                        .setDisableLocationChecks(true));
    }

    @AfterAll
    void tearDown()
            throws IOException
    {
        deleteRecursively(tempDir, ALLOW_INSECURE);
    }

    @Override
    protected HiveMetastore getMetastore()
    {
        return metastore;
    }

    @Test
    void testReadRoleGrantsFile()
            throws IOException
    {
        Path directory = createTempDirectory("test");
        try {
            try (InputStream roleGrants = Resources.getResource(getClass(), "role_grants.json").openStream()) {
                Files.copy(roleGrants, directory.resolve(".roleGrants"));
            }

            assertThat(createMetastore(directory).listRoleGrants(new HivePrincipal(USER, "alice")))
                    .containsExactlyInAnyOrder(
                            new RoleGrant(new TrinoPrincipal(USER, "alice"), "public", false),
                            new RoleGrant(new TrinoPrincipal(USER, "alice"), "admin", true));
        }
        finally {
            deleteRecursively(directory, ALLOW_INSECURE);
        }
    }

    @Test
    void testUnchangedTableIsNotReadAgain()
    {
        VersionedFileSystem fileSystem = new VersionedFileSystem(new LocalFileSystemFactory(tempDir).create(ConnectorIdentity.ofUser("test")));
        HiveMetastore metastore = createMetastore(_ -> fileSystem);
        HiveMetastore otherCluster = createMetastore(_ -> fileSystem);
        otherCluster.createDatabase(Database.builder()
                .setDatabaseName("versioned_database")
                .setOwnerName(Optional.empty())
                .setOwnerType(Optional.empty())
                .build());
        otherCluster.createTable(
                Table.builder()
                        .setDatabaseName("versioned_database")
                        .setTableName("table")
                        .setTableType(EXTERNAL_TABLE.name())
                        .setOwner(Optional.of("public"))
                        .withStorage(storage -> storage
                                .setStorageFormat(StorageFormat.NULL_STORAGE_FORMAT)
                                .setLocation("file:///dev/null"))
                        .build(),
                NO_PRIVILEGES);

        Table table = metastore.getTable("versioned_database", "table").orElseThrow();
        int fullReads = fileSystem.fullReads.get();
        assertThat(metastore.getTable("versioned_database", "table")).contains(table);
        assertThat(fileSystem.fullReads).hasValue(fullReads);

        // A change made by another cluster is visible to the next lookup
        otherCluster.commentTable("versioned_database", "table", Optional.of("changed"));
        assertThat(metastore.getTable("versioned_database", "table").orElseThrow().getParameters()).containsEntry("comment", "changed");
        fullReads = fileSystem.fullReads.get();
        assertThat(metastore.getTable("versioned_database", "table").orElseThrow().getParameters()).containsEntry("comment", "changed");
        assertThat(fileSystem.fullReads).hasValue(fullReads);

        otherCluster.dropTable("versioned_database", "table", false);
        assertThat(metastore.getTable("versioned_database", "table")).isEmpty();

        otherCluster.dropDatabase("versioned_database", false);
    }

    @Test
    public void testPreserveHudiInputFormat()
    {
        String databaseName = "test_database_" + randomNameSuffix();
        Database.Builder database = Database.builder()
                .setDatabaseName(databaseName)
                .setParameters(Map.of(TRINO_QUERY_ID_NAME, "query_id"))
                .setOwnerName(Optional.empty())
                .setOwnerType(Optional.empty());
        getMetastore().createDatabase(database.build());

        StorageFormat storageFormat = StorageFormat.create(PARQUET_HIVE_SERDE_CLASS, HUDI_PARQUET_INPUT_FORMAT, MAPRED_PARQUET_OUTPUT_FORMAT_CLASS);

        String tableName = "some_table_name" + randomNameSuffix();
        Table table = Table.builder()
                .setDatabaseName(databaseName)
                .setTableName(tableName)
                .setTableType(EXTERNAL_TABLE.name())
                .setOwner(Optional.of("public"))
                .addDataColumn(new Column("foo", HIVE_INT, Optional.empty(), Map.of()))
                .setParameters(ImmutableMap.of("serialization.format", "1", "EXTERNAL", "TRUE"))
                .withStorage(storageBuilder -> storageBuilder
                        .setStorageFormat(storageFormat)
                        .setLocation("file:///dev/null"))
                .build();

        metastore.createTable(table, NO_PRIVILEGES);

        Table saved = metastore.getTable(databaseName, tableName).orElseThrow();

        assertThat(saved.getStorage())
                .isEqualTo(table.getStorage());

        metastore.dropTable(databaseName, tableName, false);

        getMetastore().dropDatabase(databaseName, false);
    }

    /**
     * Identifies the content of files by its hash, as S3 does.
     */
    private static class VersionedFileSystem
            extends ForwardingTrinoFileSystem
    {
        private final AtomicInteger fullReads = new AtomicInteger();

        public VersionedFileSystem(TrinoFileSystem delegate)
        {
            super(delegate);
        }

        @Override
        public TrinoInputFile newInputFile(Location location)
        {
            TrinoInputFile delegate = super.newInputFile(location);
            return new ForwardingTrinoInputFile(delegate)
            {
                @Override
                public TrinoInputStream newStream()
                        throws IOException
                {
                    fullReads.incrementAndGet();
                    return delegate.newStream();
                }

                @Override
                public VersionedContent readIfChanged(Optional<String> knownVersion)
                        throws IOException
                {
                    byte[] data = delegate.readIfChanged(Optional.empty()).data().orElseThrow();
                    Optional<String> version = Optional.of(sha256().hashBytes(data).toString());
                    if (version.equals(knownVersion)) {
                        return new VersionedContent(version, Optional.empty());
                    }
                    fullReads.incrementAndGet();
                    return new VersionedContent(version, Optional.of(data));
                }
            };
        }
    }
}
