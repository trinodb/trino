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
package io.trino.tests.product.hive;

import io.trino.testing.containers.environment.ProductTest;
import io.trino.testing.containers.environment.RequiresEnvironment;
import io.trino.tests.product.TestGroup;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;

import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.tests.product.utils.ParquetPageIndexTestUtils.assertPageIndexReads;

@ProductTest
@RequiresEnvironment(MultinodeHive4Environment.class)
@TestGroup.Hive4
class TestHive4ParquetPageIndexes
{
    @Test
    void testReadTrinoParquetPageIndexes(MultinodeHive4Environment env)
            throws SQLException
    {
        String tableName = "test_page_indexes_" + randomNameSuffix();
        try (Connection connection = env.createHiveConnection();
                Statement reader = connection.createStatement()) {
            reader.execute("SET hive.vectorized.execution.enabled=false");
            reader.execute("SET hive.optimize.index.filter=true");
            assertPageIndexReads(env, reader, "hive", tableName, "format = 'PARQUET'");
        }
    }
}
