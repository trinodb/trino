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
package io.trino.jdbc;

import io.airlift.log.Logging;
import io.trino.plugin.memory.MemoryPlugin;
import io.trino.server.testing.TestingTrinoServer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ParameterMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.ArrayList;
import java.util.List;

import static io.trino.testing.TestingNames.randomNameSuffix;
import static java.lang.String.format;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

/// Collated columns through the JDBC driver: parameters yield like literals in both prepare
/// modes, and clients see a collated type without its collation.
@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestJdbcCollations
{
    private TestingTrinoServer server;

    @BeforeAll
    public void setup()
    {
        Logging.initialize();
        server = TestingTrinoServer.create();
        server.installPlugin(new MemoryPlugin());
        server.createCatalog("memory", "memory");
    }

    @AfterAll
    public void tearDown()
            throws Exception
    {
        server.close();
        server = null;
    }

    @Test
    public void testParametersYield()
            throws Exception
    {
        testParametersYield(false);
        testParametersYield(true);
    }

    private void testParametersYield(boolean explicitPrepare)
            throws Exception
    {
        String table = "test_collated_parameters_" + randomNameSuffix();
        try (Connection connection = createConnection(explicitPrepare);
                Statement statement = connection.createStatement()) {
            statement.execute(format("CREATE TABLE %s (name varchar COLLATE unicode_ci)", table));
            statement.execute(format("INSERT INTO %s VALUES 'alice', 'Bob'", table));
            try (PreparedStatement query = connection.prepareStatement(format("SELECT count(*) FROM %s WHERE name = ?", table))) {
                // a null string, which the driver sends as CAST(NULL AS varchar), compares to NULL
                query.setString(1, null);
                assertThat(count(query)).isEqualTo(0);
                query.setNull(1, Types.VARCHAR);
                assertThat(count(query)).isEqualTo(0);
                // a string compares under the column's collation
                query.setString(1, "ALICE");
                assertThat(count(query)).isEqualTo(1);
            }
            statement.execute(format("CREATE TABLE %s_pad (code varchar COLLATE ucs_basic_pad)", table));
            statement.execute(format("INSERT INTO %s_pad VALUES 'a  '", table));
            try (PreparedStatement query = connection.prepareStatement(format("SELECT count(*) FROM %s_pad WHERE code = ?", table))) {
                // a PAD SPACE column matches a bind that differs only in trailing spaces
                query.setString(1, "a");
                assertThat(count(query)).isEqualTo(1);
                query.setNull(1, Types.VARCHAR);
                assertThat(count(query)).isEqualTo(0);
            }
        }
        finally {
            drop(table);
            drop(table + "_pad");
        }
    }

    @Test
    public void testCollationForParameter()
            throws Exception
    {
        testCollationForParameter(false);
        testCollationForParameter(true);
    }

    private void testCollationForParameter(boolean explicitPrepare)
            throws Exception
    {
        try (Connection connection = createConnection(explicitPrepare);
                PreparedStatement statement = connection.prepareStatement("SELECT COLLATION FOR (?)")) {
            // an unbound parameter is described as a string, before execution
            ParameterMetaData parameters = statement.getParameterMetaData();
            assertThat(parameters.getParameterCount()).isEqualTo(1);
            assertThat(parameters.getParameterTypeName(1)).isEqualTo("varchar");
            ResultSetMetaData result = statement.getMetaData();
            assertThat(result.getColumnTypeName(1)).isEqualTo("varchar");
            // and a bound string has the default collation, as a literal does
            statement.setString(1, "a");
            try (ResultSet rs = statement.executeQuery()) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getString(1)).isEqualTo("ucs_basic");
            }
        }
    }

    @Test
    public void testTypeNamesOmitCollation()
            throws Exception
    {
        String table = "test_collated_type_names_" + randomNameSuffix();
        try (Connection connection = createConnection(false);
                Statement statement = connection.createStatement()) {
            statement.execute(format(
                    "CREATE TABLE %s (name varchar(10) COLLATE unicode_ci, names array(varchar COLLATE unicode_ci), codes row(code varchar COLLATE ucs_basic_pad), " +
                            "pair row(x varchar COLLATE unicode_ci, y bigint), plain_pair row(x varchar, y bigint), " +
                            "lookup map(varchar COLLATE unicode, array(varchar)), plain_lookup map(varchar, array(varchar)))",
                    table));
            // clients parse type names, so result and catalog metadata omit the collation, and spell a
            // collated type as they spell the same type without a collation
            List<String> resultTypes = new ArrayList<>();
            try (ResultSet rs = statement.executeQuery("SELECT * FROM " + table)) {
                ResultSetMetaData metadata = rs.getMetaData();
                for (int i = 1; i <= metadata.getColumnCount(); i++) {
                    resultTypes.add(metadata.getColumnTypeName(i));
                }
            }
            List<String> catalogTypes = new ArrayList<>();
            try (ResultSet rs = connection.getMetaData().getColumns("memory", "default", table, null)) {
                while (rs.next()) {
                    catalogTypes.add(rs.getString("TYPE_NAME"));
                }
            }
            // DESCRIBE OUTPUT spells the types as the protocol does
            List<String> describedTypes = new ArrayList<>();
            try (ResultSet rs = statement.executeQuery("DESCRIBE OUTPUT (SELECT * FROM " + table + ")")) {
                while (rs.next()) {
                    describedTypes.add(rs.getString("Type"));
                }
            }
            for (List<String> types : List.of(resultTypes, catalogTypes, describedTypes)) {
                assertThat(types).hasSize(7);
                assertThat(types.get(0)).isEqualTo("varchar(10)");
                assertThat(types.get(1)).isEqualTo("array(varchar)");
                assertThat(types.get(2)).startsWith("row(").doesNotContain("COLLATE").doesNotContain("PAD");
                // pair and lookup read as the plain_pair and plain_lookup declared without collations
                assertThat(types.get(3)).isEqualTo(types.get(4));
                assertThat(types.get(5)).isEqualTo(types.get(6));
            }
            // while SQL keeps the declaration
            try (ResultSet rs = statement.executeQuery("SHOW CREATE TABLE " + table)) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getString(1))
                        .contains("varchar(10) COLLATE unicode_ci")
                        .contains("array(varchar COLLATE unicode_ci)")
                        .contains("varchar COLLATE ucs_basic_pad)");
            }
        }
        finally {
            drop(table);
        }
    }

    private static long count(PreparedStatement statement)
            throws SQLException
    {
        try (ResultSet rs = statement.executeQuery()) {
            assertThat(rs.next()).isTrue();
            return rs.getLong(1);
        }
    }

    private void drop(String table)
            throws SQLException
    {
        try (Connection connection = createConnection(false);
                Statement statement = connection.createStatement()) {
            statement.execute("DROP TABLE IF EXISTS " + table);
        }
    }

    private Connection createConnection(boolean explicitPrepare)
            throws SQLException
    {
        String url = format("jdbc:trino://%s/memory/default?explicitPrepare=%s", server.getAddress(), explicitPrepare);
        return DriverManager.getConnection(url, "test", null);
    }
}
