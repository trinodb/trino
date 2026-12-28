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
package io.trino.plugin.hive.parquet;

import com.google.common.io.Resources;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.plugin.hive.HiveQueryRunner;
import io.trino.spi.security.ConnectorIdentity;
import io.trino.sql.query.QueryAssertions;
import io.trino.testing.QueryRunner;
import org.junit.jupiter.api.Test;

import java.io.OutputStream;
import java.util.List;
import java.util.UUID;

import static io.trino.plugin.hive.TestingHiveUtils.getConnectorService;
import static org.assertj.core.api.Assertions.assertThat;

public class TestReadingUnknownLogicalAnnotation
{
    @Test
    public void testReadingUnknownLogicalAnnotationAsAnyType()
            throws Exception
    {
        try (QueryRunner queryRunner = HiveQueryRunner.builder().build();
                QueryAssertions assertions = new QueryAssertions(queryRunner)) {
            // pyarrow writes columns of null type as INT32 annotated with the UNKNOWN logical type
            TrinoFileSystem fileSystem = getConnectorService(queryRunner, TrinoFileSystemFactory.class)
                    .create(ConnectorIdentity.ofUser("test"));
            Location tempDir = Location.of("local:///temp_" + UUID.randomUUID());
            fileSystem.createDirectory(tempDir);
            try (OutputStream out = fileSystem.newOutputFile(tempDir.appendPath("data.parquet")).create()) {
                Resources.copy(Resources.getResource("parquet_file_with_unknown_logical_annotation/null-columns.parquet"), out);
            }

            for (String type : List.of("boolean", "integer", "bigint", "double", "decimal(20, 2)", "date", "timestamp(3)", "varchar", "varbinary")) {
                queryRunner.execute(
                        """
                        CREATE TABLE test_unknown_logical_annotation (id bigint, all_null %s)
                        WITH (external_location = '%s', format = 'PARQUET')
                        """.formatted(type, tempDir));

                assertThat(assertions.query("SELECT id, all_null FROM test_unknown_logical_annotation"))
                        .matches("VALUES (BIGINT '1', CAST(NULL AS %1$s)), (2, CAST(NULL AS %1$s)), (3, CAST(NULL AS %1$s))".formatted(type));
                assertThat(assertions.query("SELECT id FROM test_unknown_logical_annotation WHERE all_null IS NULL"))
                        .matches("VALUES BIGINT '1', 2, 3");
                assertThat(assertions.query("SELECT id FROM test_unknown_logical_annotation WHERE all_null IS NOT NULL"))
                        .returnsEmptyResult();

                queryRunner.execute("DROP TABLE test_unknown_logical_annotation");
            }
        }
    }
}
