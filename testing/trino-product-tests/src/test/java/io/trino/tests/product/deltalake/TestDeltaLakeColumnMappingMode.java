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
package io.trino.tests.product.deltalake;

import com.google.common.collect.ImmutableList;
import io.trino.testing.containers.environment.ProductTest;
import io.trino.testing.containers.environment.RequiresEnvironment;
import io.trino.testing.containers.environment.Row;
import io.trino.tests.product.TestGroup;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;

import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.testing.containers.environment.QueryResultAssert.assertThat;
import static io.trino.testing.containers.environment.Row.row;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@ProductTest
@RequiresEnvironment(DeltaLakeOssEnvironment.class)
@TestGroup.DeltaLakeOss
class TestDeltaLakeColumnMappingMode
{
    @ParameterizedTest
    @ValueSource(strings = {"name", "id"})
    void testColumnMappingModeCompatibility(String columnMappingMode, DeltaLakeOssEnvironment env)
    {
        String tableName = "test_dl_column_mapping_mode_" + columnMappingMode + "_" + randomNameSuffix();

        env.executeSparkUpdate("" +
                "CREATE TABLE default." + tableName +
                " (a_number INT, array_col ARRAY<STRUCT<array_struct_element: STRING>>, nested STRUCT<field1: STRING>, a_string STRING, part STRING)" +
                " USING delta " +
                " PARTITIONED BY (part)" +
                " LOCATION 's3://" + env.getBucketName() + "/databricks-compatibility-test-" + tableName + "'" +
                " TBLPROPERTIES (" +
                " 'delta.columnMapping.mode'='" + columnMappingMode + "'," +
                " 'delta.minReaderVersion'='2'," +
                " 'delta.minWriterVersion'='5')");

        try {
            env.executeSparkUpdate("" +
                    "INSERT INTO default." + tableName + " VALUES " +
                    "(1, array(struct('nested 1')), struct('databricks 1'), 'ala', 'part1')");
            env.executeTrinoUpdate("" +
                    "INSERT INTO delta.default." + tableName + " VALUES " +
                    "(2, ARRAY[ROW('nested 2')], ROW('databricks 2'), 'kota', 'part2')");

            List<Row> expectedRows = ImmutableList.of(
                    row(1, "nested 1", "databricks 1", "ala", "part1"),
                    row(2, "nested 2", "databricks 2", "kota", "part2"));

            assertThat(env.executeSpark("SELECT a_number, array_col[0].array_struct_element, nested.field1, a_string, part FROM default." + tableName))
                    .containsOnly(expectedRows);
            assertThat(env.executeTrino("SELECT a_number, array_col[1].array_struct_element, nested.field1, a_string, part FROM delta.default." + tableName))
                    .containsOnly(expectedRows);

            env.executeSparkUpdate("ALTER TABLE default." + tableName + " RENAME COLUMN a_number TO new_a_column");
            env.executeSparkUpdate("ALTER TABLE default." + tableName + " RENAME COLUMN nested.field1 TO field2");
            env.executeTrinoUpdate("ALTER TABLE delta.default." + tableName + " RENAME COLUMN part TO new_part");
            env.executeTrinoUpdate("COMMENT ON TABLE delta.default." + tableName + " IS 'trino table comment'");
            env.executeTrinoUpdate("COMMENT ON COLUMN delta.default." + tableName + ".a_string IS 'trino column comment'");

            assertThat(env.executeSpark("SELECT new_a_column, array_col[0].array_struct_element, nested.field2, a_string, new_part FROM default." + tableName))
                    .containsOnly(expectedRows);
            assertThat(env.executeTrino("SELECT new_a_column, array_col[1].array_struct_element, nested.field2, a_string, new_part FROM delta.default." + tableName))
                    .containsOnly(expectedRows);

            // Verify Trino preserves protocol versions/properties and writes comments readable by Spark
            assertThat(env.executeSpark("SHOW TBLPROPERTIES default." + tableName))
                    .contains(
                            row("delta.minReaderVersion", "2"),
                            row("delta.minWriterVersion", "5"),
                            row("delta.columnMapping.mode", columnMappingMode));
            assertThat(env.executeSpark("DESCRIBE EXTENDED default." + tableName))
                    .contains(
                            row("a_string", "string", "trino column comment"),
                            row("Comment", "trino table comment", ""));

            // Spark DML after column renames read back by Trino
            env.executeSparkUpdate("UPDATE default." + tableName + " SET a_string = 'updated' WHERE new_a_column = 1");
            assertThat(env.executeTrino("SELECT new_a_column, a_string FROM delta.default." + tableName))
                    .containsOnly(row(1, "updated"), row(2, "kota"));

            // Mixed-case data & partition column renames with comment and NOT NULL preservation under column mapping
            String mixedMappedTable = "test_dl_mixed_mapped_" + columnMappingMode + "_" + randomNameSuffix();
            env.executeSparkUpdate("" +
                    "CREATE TABLE default." + mixedMappedTable +
                    " (UPPER_COL INT NOT NULL COMMENT 'test comment', UPPER_PART INT)" +
                    " USING delta" +
                    " PARTITIONED BY (UPPER_PART)" +
                    " LOCATION 's3://" + env.getBucketName() + "/databricks-compatibility-test-" + mixedMappedTable + "'" +
                    " TBLPROPERTIES ('delta.columnMapping.mode' = '" + columnMappingMode + "')");
            try {
                env.executeTrinoUpdate("INSERT INTO delta.default." + mixedMappedTable + " VALUES (1, 2)");
                assertThat(env.executeSpark("DESCRIBE default." + mixedMappedTable))
                        .contains(row("UPPER_COL", "int", "test comment"), row("UPPER_PART", "int", null));

                env.executeTrinoUpdate("ALTER TABLE delta.default." + mixedMappedTable + " RENAME COLUMN upper_col TO new_col");
                assertThat(env.executeSpark("DESCRIBE default." + mixedMappedTable))
                        .contains(row("new_col", "int", "test comment"), row("UPPER_PART", "int", null));
                assertThatThrownBy(() -> env.executeTrinoUpdate("INSERT INTO delta.default." + mixedMappedTable + " (new_col) VALUES NULL"))
                        .hasMessageContaining("NULL value not allowed for NOT NULL column: new_col");

                env.executeTrinoUpdate("ALTER TABLE delta.default." + mixedMappedTable + " RENAME COLUMN upper_part TO new_part");
                assertThat(env.executeSpark("DESCRIBE default." + mixedMappedTable))
                        .contains(row("new_col", "int", "test comment"), row("new_part", "int", null));
                assertThat(env.executeSpark("SELECT new_col, new_part FROM default." + mixedMappedTable))
                        .containsOnly(row(1, 2));
                assertThat(env.executeTrino("SELECT new_col, new_part FROM delta.default." + mixedMappedTable))
                        .containsOnly(row(1, 2));
            }
            finally {
                env.executeSparkUpdate("DROP TABLE IF EXISTS default." + mixedMappedTable);
            }
        }
        finally {
            env.executeSparkUpdate("DROP TABLE IF EXISTS default." + tableName);
        }
    }

    @Test
    void testTrinoCreatedColumnMappingAndMixedCaseCompatibility(DeltaLakeOssEnvironment env)
    {
        String trinoNameModeTable = "test_dl_trino_col_mapping_name_" + randomNameSuffix();
        String trinoIdModeTable = "test_dl_trino_col_mapping_id_" + randomNameSuffix();
        String mixedCaseTable = "test_dl_mixed_case_" + randomNameSuffix();

        try {
            // Trino-created column_mapping_mode = 'name' table interoperability with Spark
            env.executeTrinoUpdate("" +
                    "CREATE TABLE delta.default." + trinoNameModeTable +
                    " (a_number INT, a_string VARCHAR)" +
                    " WITH (" +
                    " location = 's3://" + env.getBucketName() + "/databricks-compatibility-test-" + trinoNameModeTable + "'," +
                    " column_mapping_mode = 'name'" +
                    ")");
            env.executeTrinoUpdate("INSERT INTO delta.default." + trinoNameModeTable + " VALUES (1, 'trino')");
            env.executeSparkUpdate("INSERT INTO default." + trinoNameModeTable + " VALUES (2, 'spark')");
            env.executeSparkUpdate("ALTER TABLE default." + trinoNameModeTable + " RENAME COLUMN a_string TO renamed_string");
            List<Row> mappedExpected = ImmutableList.of(row(1, "trino"), row(2, "spark"));
            assertThat(env.executeSpark("SELECT a_number, renamed_string FROM default." + trinoNameModeTable)).containsOnly(mappedExpected);
            assertThat(env.executeTrino("SELECT a_number, renamed_string FROM delta.default." + trinoNameModeTable)).containsOnly(mappedExpected);

            // Trino-created column_mapping_mode = 'id' table after Trino ADD and DROP COLUMN read by Spark
            env.executeTrinoUpdate("" +
                    "CREATE TABLE delta.default." + trinoIdModeTable +
                    " (a_number INT, drop_me VARCHAR)" +
                    " WITH (" +
                    " location = 's3://" + env.getBucketName() + "/databricks-compatibility-test-" + trinoIdModeTable + "'," +
                    " column_mapping_mode = 'id'" +
                    ")");
            env.executeTrinoUpdate("INSERT INTO delta.default." + trinoIdModeTable + " VALUES (1, 'old')");
            env.executeTrinoUpdate("ALTER TABLE delta.default." + trinoIdModeTable + " ADD COLUMN added_col VARCHAR");
            env.executeTrinoUpdate("ALTER TABLE delta.default." + trinoIdModeTable + " DROP COLUMN drop_me");
            env.executeTrinoUpdate("INSERT INTO delta.default." + trinoIdModeTable + " VALUES (2, 'new')");
            List<Row> idModeExpected = ImmutableList.of(row(1, null), row(2, "new"));
            assertThat(env.executeSpark("SELECT a_number, added_col FROM default." + trinoIdModeTable)).containsOnly(idModeExpected);
            assertThat(env.executeTrino("SELECT a_number, added_col FROM delta.default." + trinoIdModeTable)).containsOnly(idModeExpected);

            // Mixed-case columns, nested struct fields, and column comments interoperability
            env.executeSparkUpdate("" +
                    "CREATE TABLE default." + mixedCaseTable +
                    " (UPPER_CASE_INT INT COMMENT 'test column comment', Mixed_Case STRUCT<Mixed_Field: STRING>, PART INT)" +
                    " USING delta" +
                    " PARTITIONED BY (PART)" +
                    " LOCATION 's3://" + env.getBucketName() + "/databricks-compatibility-test-" + mixedCaseTable + "'");
            env.executeSparkUpdate("INSERT INTO default." + mixedCaseTable + " VALUES (1, struct('spark mixed'), 10)");
            env.executeTrinoUpdate("INSERT INTO delta.default." + mixedCaseTable + " VALUES (2, ROW('trino mixed'), 20)");
            List<Row> mixedExpected = ImmutableList.of(row(1, "spark mixed", 10), row(2, "trino mixed", 20));
            assertThat(env.executeSpark("SELECT UPPER_CASE_INT, Mixed_Case.Mixed_Field, PART FROM default." + mixedCaseTable))
                    .containsOnly(mixedExpected);
            assertThat(env.executeTrino("SELECT upper_case_int, mixed_case.mixed_field, part FROM delta.default." + mixedCaseTable))
                    .containsOnly(mixedExpected);
            assertThat(env.executeTrino("SELECT upper_case_int FROM delta.default." + mixedCaseTable + " WHERE mixed_case.mixed_field = 'trino mixed'"))
                    .containsOnly(row(2));
            assertThat(env.executeTrino("SELECT comment FROM delta.information_schema.columns WHERE table_schema = 'default' AND table_name = '" + mixedCaseTable + "' AND column_name = 'upper_case_int'").getOnlyValue())
                    .isEqualTo("test column comment");
            env.executeTrinoUpdate("COMMENT ON COLUMN delta.default." + mixedCaseTable + ".upper_case_int IS 'updated from trino'");
            assertThat(env.executeSpark("DESCRIBE default." + mixedCaseTable))
                    .contains(row("UPPER_CASE_INT", "int", "updated from trino"));
        }
        finally {
            env.executeSparkUpdate("DROP TABLE IF EXISTS default." + trinoNameModeTable);
            env.executeSparkUpdate("DROP TABLE IF EXISTS default." + trinoIdModeTable);
            env.executeSparkUpdate("DROP TABLE IF EXISTS default." + mixedCaseTable);
        }
    }
}
