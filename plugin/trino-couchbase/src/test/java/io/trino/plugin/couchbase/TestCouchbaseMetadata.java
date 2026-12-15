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

import io.trino.spi.TrinoException;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorTableMetadata;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.VarcharType;
import io.trino.testing.TestingConnectorSession;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;

final class TestCouchbaseMetadata
{
    @Test
    void testMetadata(@TempDir Path folder)
            throws Exception
    {
        Files.writeString(folder.resolve("People.json"),
                """
                {"columns": [{"name": "id", "type": "varchar"}, {"name": "Age", "type": "BIGINT"}]}
                """);
        Files.writeString(folder.resolve("notes.txt"), "ignored");

        CouchbaseConfig config = new CouchbaseConfig()
                .setScope("Sales")
                .setSchemaFolder(folder.toString());
        CouchbaseMetadata metadata = new CouchbaseMetadata(config, new CouchbaseSchemaProvider(config));
        var session = TestingConnectorSession.SESSION;

        assertThat(metadata.listSchemaNames(session)).containsExactly("sales");
        assertThat(metadata.schemaExists(session, "sales")).isTrue();
        assertThat(metadata.schemaExists(session, "other")).isFalse();
        assertThat(metadata.listTables(session, Optional.empty())).containsExactly(new SchemaTableName("sales", "people"));
        assertThat(metadata.listTables(session, Optional.of("other"))).isEmpty();

        SchemaTableName name = new SchemaTableName("sales", "people");
        CouchbaseTableHandle handle = (CouchbaseTableHandle) metadata.getTableHandle(session, name, Optional.empty(), Optional.empty());
        assertThat(handle.collection()).isEqualTo("People");
        assertThat(metadata.getTableHandle(session, new SchemaTableName("sales", "missing"), Optional.empty(), Optional.empty())).isNull();
        assertThat(metadata.getTableHandle(session, new SchemaTableName("other", "people"), Optional.empty(), Optional.empty())).isNull();

        ConnectorTableMetadata tableMetadata = metadata.getTableMetadata(session, handle);
        assertThat(tableMetadata.getColumns()).extracting("name", "type")
                .containsExactly(
                        tuple("id", VarcharType.VARCHAR),
                        tuple("age", BigintType.BIGINT));

        // column names are lower-cased by Trino, the handle keeps the document field name
        ColumnHandle age = metadata.getColumnHandles(session, handle).get("age");
        assertThat(age).isEqualTo(new CouchbaseColumnHandle("Age", BigintType.BIGINT));
    }

    @Test
    void testUnsupportedColumnType(@TempDir Path folder)
            throws Exception
    {
        Files.writeString(folder.resolve("t.json"),
                """
                {"columns": [{"name": "c", "type": "array(varchar)"}]}
                """);
        CouchbaseConfig config = new CouchbaseConfig().setSchemaFolder(folder.toString());
        CouchbaseMetadata metadata = new CouchbaseMetadata(config, new CouchbaseSchemaProvider(config));
        var session = TestingConnectorSession.SESSION;
        Object handle = metadata.getTableHandle(session, new SchemaTableName("_default", "t"), Optional.empty(), Optional.empty());

        assertThatThrownBy(() -> metadata.getColumnHandles(session, (CouchbaseTableHandle) handle))
                .isInstanceOf(TrinoException.class)
                .hasMessage("Unsupported Couchbase column type: array(varchar)");
    }

    @Test
    void testMissingSchemaFolder()
    {
        CouchbaseConfig config = new CouchbaseConfig().setSchemaFolder("/nonexistent/folder");
        assertThat(new CouchbaseSchemaProvider(config).listCollections()).isEmpty();
    }
}
