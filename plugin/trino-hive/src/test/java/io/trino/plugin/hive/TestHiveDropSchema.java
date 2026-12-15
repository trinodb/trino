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
package io.trino.plugin.hive;

import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.plugin.hive.metastore.file.FileHiveMetastoreConfig;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.QueryRunner;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.UUID;

import static io.trino.plugin.hive.TestingHiveUtils.getConnectorService;
import static io.trino.plugin.hive.TestingHiveUtils.getTrinoFileSystem;
import static io.trino.plugin.hive.TestingHiveUtils.writeFile;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestHiveDropSchema
        extends AbstractTestQueryFramework
{
    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        return HiveQueryRunner.builder().build();
    }

    @Test
    void testDropEmptySchemaDefaultLocation()
            throws Exception
    {
        TrinoFileSystem fileSystem = getTrinoFileSystem(getQueryRunner());
        Location catalogDir = getCatalogDirectory();
        String defaultLocationSchema = "test_drop_default_loc_" + randomNameSuffix();
        try {
            assertUpdate("CREATE SCHEMA " + defaultLocationSchema);
            assertThat(fileSystem.directoryExists(catalogDir.appendPath(defaultLocationSchema)).orElse(false)).isTrue();
            assertUpdate("CREATE TABLE %s.t (col1 int)".formatted(defaultLocationSchema));
            assertQueryFails("DROP SCHEMA " + defaultLocationSchema, ".*Cannot drop non-empty schema '%s'".formatted(defaultLocationSchema));
            assertUpdate("DROP TABLE %s.t".formatted(defaultLocationSchema));
            assertUpdate("DROP SCHEMA " + defaultLocationSchema);
            assertThat(fileSystem.directoryExists(catalogDir.appendPath(defaultLocationSchema)).orElse(false)).isFalse();
        }
        finally {
            assertUpdate("DROP SCHEMA IF EXISTS %s CASCADE".formatted(defaultLocationSchema));
        }
    }

    @Test
    void testDropEmptySchemaExplicitLocation()
            throws Exception
    {
        TrinoFileSystem fileSystem = getTrinoFileSystem(getQueryRunner());
        Location catalogDir = getCatalogDirectory();
        Location tempDir = Location.of("local:///temp_drop_empty_" + UUID.randomUUID());
        Location externalTableDir = tempDir.appendPath("external_table");
        String emptySchema = "test_drop_empty_" + randomNameSuffix();
        Location emptyDir = tempDir.appendPath(emptySchema);
        try {
            fileSystem.createDirectory(externalTableDir);
            fileSystem.createDirectory(emptyDir);
            assertUpdate("CREATE SCHEMA %s WITH (location = '%s')".formatted(emptySchema, emptyDir));
            assertThat(fileSystem.directoryExists(catalogDir.appendPath(emptySchema)).orElse(false)).isTrue();
            assertUpdate("CREATE TABLE %s.t (col1 int) WITH (external_location = '%s')".formatted(emptySchema, externalTableDir));
            assertQueryFails("DROP SCHEMA " + emptySchema, ".*Cannot drop non-empty schema '%s'".formatted(emptySchema));
            assertUpdate("DROP TABLE %s.t".formatted(emptySchema));
            assertUpdate("DROP SCHEMA " + emptySchema);
            assertThat(fileSystem.directoryExists(catalogDir.appendPath(emptySchema)).orElse(false)).isFalse();
        }
        finally {
            assertUpdate("DROP SCHEMA IF EXISTS %s CASCADE".formatted(emptySchema));
            fileSystem.deleteDirectory(tempDir);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"external-file", "subdir/external-file"})
    void testDropSchemaPreservesExternalFile(String relativePath)
            throws Exception
    {
        TrinoFileSystem fileSystem = getTrinoFileSystem(getQueryRunner());
        Location catalogDir = getCatalogDirectory();
        String externalFileSchema = "test_drop_ext_file_" + randomNameSuffix();
        Location schemaDir = catalogDir.appendPath(externalFileSchema);
        Location externalFile = schemaDir.appendPath(relativePath);
        try {
            assertUpdate("CREATE SCHEMA " + externalFileSchema);
            writeEmptyFile(fileSystem, externalFile);
            assertUpdate("DROP SCHEMA " + externalFileSchema);
            // FileHiveMetastore keeps the default schema directory and its file only when HiveMetadata passes deleteData=false
            assertThat(fileSystem.directoryExists(schemaDir).orElse(false)).isTrue();
            assertThat(fileSystem.newInputFile(externalFile).exists()).isTrue();
        }
        finally {
            assertUpdate("DROP SCHEMA IF EXISTS %s CASCADE".formatted(externalFileSchema));
            fileSystem.deleteDirectory(schemaDir);
        }
    }

    @Test
    void testDropSchemaPreservesExternalSubdirectory()
            throws Exception
    {
        TrinoFileSystem fileSystem = getTrinoFileSystem(getQueryRunner());
        Location catalogDir = getCatalogDirectory();
        String externalDirSchema = "test_drop_ext_dir_" + randomNameSuffix();
        Location schemaDir = catalogDir.appendPath(externalDirSchema);
        Location externalSubdir = schemaDir.appendPath("external-subdir");
        try {
            assertUpdate("CREATE SCHEMA " + externalDirSchema);
            fileSystem.createDirectory(externalSubdir);
            assertUpdate("DROP SCHEMA " + externalDirSchema);
            assertThat(fileSystem.directoryExists(schemaDir).orElse(false)).isTrue();
            assertThat(fileSystem.directoryExists(externalSubdir).orElse(false)).isTrue();
        }
        finally {
            assertUpdate("DROP SCHEMA IF EXISTS %s CASCADE".formatted(externalDirSchema));
            fileSystem.deleteDirectory(schemaDir);
        }
    }

    @Test
    void testDropEmptySchemaInTransaction()
            throws Exception
    {
        TrinoFileSystem fileSystem = getTrinoFileSystem(getQueryRunner());
        Location catalogDir = getCatalogDirectory();
        Location tempDir = Location.of("local:///temp_drop_tx_empty_" + UUID.randomUUID());
        Location externalTableDir = tempDir.appendPath("external_table");
        String transactionEmptySchema = "test_drop_tx_empty_" + randomNameSuffix();
        Location transactionEmptyDir = tempDir.appendPath(transactionEmptySchema);
        try {
            fileSystem.createDirectory(externalTableDir);
            fileSystem.createDirectory(transactionEmptyDir);
            assertUpdate("CREATE SCHEMA %s WITH (location = '%s')".formatted(transactionEmptySchema, transactionEmptyDir));
            assertThatThrownBy(() -> inTransaction(transactionSession -> {
                assertUpdate(transactionSession, "DROP SCHEMA " + transactionEmptySchema);
                throw new RuntimeException("force rollback");
            })).hasMessage("force rollback");
            assertThat(fileSystem.directoryExists(catalogDir.appendPath(transactionEmptySchema)).orElse(false)).isTrue();
            assertUpdate("CREATE TABLE %s.check_table (i int) WITH (external_location = '%s')".formatted(transactionEmptySchema, externalTableDir));
            assertUpdate("DROP TABLE %s.check_table".formatted(transactionEmptySchema));
            inTransaction(transactionSession -> assertUpdate(transactionSession, "DROP SCHEMA " + transactionEmptySchema));
            assertThat(fileSystem.directoryExists(catalogDir.appendPath(transactionEmptySchema)).orElse(false)).isFalse();
        }
        finally {
            assertUpdate("DROP SCHEMA IF EXISTS %s CASCADE".formatted(transactionEmptySchema));
            fileSystem.deleteDirectory(tempDir);
        }
    }

    @Test
    void testDropSchemaWithExternalFileInTransaction()
            throws Exception
    {
        TrinoFileSystem fileSystem = getTrinoFileSystem(getQueryRunner());
        Location catalogDir = getCatalogDirectory();
        Location tempDir = Location.of("local:///temp_drop_tx_ext_" + UUID.randomUUID());
        Location externalTableDir = tempDir.appendPath("external_table");
        String transactionExternalSchema = "test_drop_tx_ext_" + randomNameSuffix();
        Location schemaDir = catalogDir.appendPath(transactionExternalSchema);
        Location transactionExternalFile = schemaDir.appendPath("external-file");
        try {
            fileSystem.createDirectory(externalTableDir);
            assertUpdate("CREATE SCHEMA " + transactionExternalSchema);
            writeEmptyFile(fileSystem, transactionExternalFile);
            assertThatThrownBy(() -> inTransaction(transactionSession -> {
                assertUpdate(transactionSession, "DROP SCHEMA " + transactionExternalSchema);
                throw new RuntimeException("force rollback");
            })).hasMessage("force rollback");
            assertThat(fileSystem.newInputFile(transactionExternalFile).exists()).isTrue();
            assertUpdate("CREATE TABLE %s.check_table (i int) WITH (external_location = '%s')".formatted(transactionExternalSchema, externalTableDir));
            assertUpdate("DROP TABLE %s.check_table".formatted(transactionExternalSchema));
            inTransaction(transactionSession -> assertUpdate(transactionSession, "DROP SCHEMA " + transactionExternalSchema));
            assertThat(fileSystem.directoryExists(schemaDir).orElse(false)).isTrue();
            assertThat(fileSystem.newInputFile(transactionExternalFile).exists()).isTrue();
        }
        finally {
            assertUpdate("DROP SCHEMA IF EXISTS %s CASCADE".formatted(transactionExternalSchema));
            fileSystem.deleteDirectory(schemaDir);
            fileSystem.deleteDirectory(tempDir);
        }
    }

    private Location getCatalogDirectory()
    {
        return Location.of(getConnectorService(getQueryRunner(), FileHiveMetastoreConfig.class).getCatalogDirectory());
    }

    private static void writeEmptyFile(TrinoFileSystem fileSystem, Location file)
            throws Exception
    {
        writeFile(fileSystem, file, new byte[0]);
    }
}
