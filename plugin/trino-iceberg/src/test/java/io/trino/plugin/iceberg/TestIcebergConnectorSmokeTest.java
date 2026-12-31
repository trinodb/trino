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
package io.trino.plugin.iceberg;

import com.google.common.collect.ImmutableMap;
import com.google.common.io.Resources;
import io.trino.Session;
import io.trino.filesystem.Location;
import io.trino.metastore.HiveMetastore;
import io.trino.testing.QueryRunner;
import io.trino.testing.sql.TestTable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.io.Resources.getResource;
import static io.trino.plugin.iceberg.IcebergTestUtils.getHiveMetastore;
import static io.trino.tpch.TpchTable.NATION;
import static io.trino.tpch.TpchTable.ORDERS;
import static io.trino.tpch.TpchTable.REGION;
import static java.lang.String.format;
import static org.apache.iceberg.FileFormat.ORC;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

// Exercises BaseConnectorSmokeTest and ORC-specific behavior on Iceberg.
@TestInstance(PER_CLASS)
public class TestIcebergConnectorSmokeTest
        extends BaseIcebergConnectorSmokeTest
{
    private HiveMetastore metastore;

    public TestIcebergConnectorSmokeTest()
    {
        super(ORC);
    }

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        QueryRunner queryRunner = IcebergQueryRunner.builder()
                .setInitialTables(NATION, ORDERS, REGION)
                .setIcebergProperties(ImmutableMap.of(
                        "iceberg.file-format", format.name(),
                        "iceberg.register-table-procedure.enabled", "true",
                        "iceberg.writer-sort-buffer-size", "1MB"))
                .build();
        metastore = getHiveMetastore(queryRunner);
        return queryRunner;
    }

    @Override
    protected void dropTableFromCatalog(String tableName)
    {
        metastore.dropTable(getSession().getSchema().orElseThrow(), tableName, false);
        assertThat(metastore.getTable(getSession().getSchema().orElseThrow(), tableName)).as("Table in metastore should be dropped").isEmpty();
    }

    @Override
    protected String getMetadataLocation(String tableName)
    {
        return metastore
                .getTable(getSession().getSchema().orElseThrow(), tableName).orElseThrow()
                .getParameters().get("metadata_location");
    }

    @Override
    protected String schemaPath()
    {
        return "local:///%s".formatted(getSession().getSchema().orElseThrow());
    }

    @Override
    protected boolean locationExists(String location)
    {
        try {
            return fileSystem.newInputFile(Location.of(location)).exists();
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    protected void deleteDirectory(String location)
    {
        try {
            fileSystem.deleteDirectory(Location.of(location));
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Test
    public void testRowConstructorColumnLimitForMergeQuery()
    {
        String[] colNames = {"orderkey", "custkey", "orderstatus", "totalprice", "orderpriority", "clerk", "shippriority", "comment", "orderdate"};
        String[] colTypes = {"bigint", "bigint", "varchar", "decimal(12,2)", "varchar", "varchar", "int", "varchar", "date"};
        String tableDefinition = "(";
        String columns = "(";
        String selectQuery = "select ";
        String notMatchedClause = "";
        String matchedClause = "";
        // Creating merge query with 325 columns
        for (int i = 0; i < 36; i++) {
            for (int j = 0; j < 9; j++) {
                String columnName = colNames[j];
                String columnType = colTypes[j];
                tableDefinition += columnName + "_" + i + " " + columnType + ",";
                selectQuery += columnName + " " + columnName + "_" + i + ",";
                columns += columnName + "_" + i + ",";
                notMatchedClause += "s." + columnName + "_" + i + ",";
                matchedClause += columnName + "_" + i + " = s." + columnName + "_" + i + ",";
            }
        }
        tableDefinition += "orderkey bigint, custkey bigint,  orderstatus varchar, totalprice decimal(12,2), orderpriority varchar) ";
        selectQuery += "orderkey, custkey,  orderstatus, totalprice, orderpriority from orders limit 1 ";
        columns += "orderkey, custkey,  orderstatus, totalprice, orderpriority) ";
        notMatchedClause += "s.orderkey, s.custkey,  s.orderstatus, s.totalprice, s.orderpriority ";
        matchedClause += "orderkey = s.orderkey, custkey = s.custkey,  orderstatus = s.orderstatus, totalprice = t.totalprice, orderpriority = s.orderpriority ";
        TestTable table = newTrinoTable("test_merge_", tableDefinition);
        assertUpdate("INSERT INTO " + table.getName() + " " + columns + " " + selectQuery, 1);
        TestTable mergeTable = newTrinoTable("test_table_", tableDefinition);
        assertUpdate("INSERT INTO " + mergeTable.getName() + " " + columns + " " + selectQuery, 1);
        assertUpdate(
                """
                MERGE INTO %s t
                USING (select * from %s ) s
                ON (t.orderkey = s.orderkey)
                WHEN MATCHED THEN UPDATE SET %s
                WHEN NOT MATCHED THEN INSERT VALUES (%s)
                """.formatted(mergeTable.getName(), table.getName(), matchedClause, notMatchedClause),
                1);
    }

    @Test
    public void testTinyintType()
            throws Exception
    {
        testReadSingleIntegerColumnOrcFile("single-tinyint-column.orc", 127);
    }

    @Test
    public void testSmallintType()
            throws Exception
    {
        testReadSingleIntegerColumnOrcFile("single-smallint-column.orc", 32767);
    }

    private void testReadSingleIntegerColumnOrcFile(String orcFileResourceName, int expectedValue)
            throws Exception
    {
        checkArgument(expectedValue != 0);
        try (TestTable table = newTrinoTable("test_read_as_integer", "(\"_col0\") AS VALUES 0, NULL")) {
            String orcFilePath = (String) computeScalar(format("SELECT DISTINCT file_path FROM \"%s$files\"", table.getName()));
            byte[] orcFileData = Resources.toByteArray(getResource(orcFileResourceName));
            fileSystem.newOutputFile(Location.of(orcFilePath)).createOrOverwrite(orcFileData);
            fileSystem.deleteFiles(List.of(Location.of(orcFilePath.replaceAll("/([^/]*)$", ".$1.crc"))));

            Session ignoreFileSizeFromMetadata = Session.builder(getSession())
                    // The replaced and replacing file sizes may be different
                    .setCatalogSessionProperty(getSession().getCatalog().orElseThrow(), "use_file_size_from_metadata", "false")
                    .build();
            assertThat(query(ignoreFileSizeFromMetadata, "TABLE " + table.getName()))
                    .matches("VALUES NULL, " + expectedValue);
        }
    }

    @Test
    public void testTimeType()
    {
        // Regression test for https://github.com/trinodb/trino/issues/15603
        try (TestTable table = newTrinoTable("test_time", "(col time(6))")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (TIME '13:30:00'), (TIME '14:30:00'), (NULL)", 3);
            assertQuery("SELECT * FROM " + table.getName(), "VALUES '13:30:00', '14:30:00', NULL");
            assertQuery(
                    "SHOW STATS FOR " + table.getName(),
                    """
                    VALUES
                    ('col', null, 2.0, 0.33333333333, null, null, null),
                    (null, null, null, null, 3, null, null)
                    """);
        }
    }
}
