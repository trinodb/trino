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
import java.sql.DatabaseMetaData;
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
import static java.util.Locale.ENGLISH;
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
    public void testPreparedStatementKeepsSessionCollation()
            throws Exception
    {
        testPreparedStatementKeepsSessionCollation(false);
        testPreparedStatementKeepsSessionCollation(true);
    }

    private void testPreparedStatementKeepsSessionCollation(boolean explicitPrepare)
            throws Exception
    {
        String table = "test_prepared_session_collation_" + randomNameSuffix();
        try (Connection connection = createConnection(explicitPrepare);
                Statement statement = connection.createStatement()) {
            statement.execute(format("CREATE TABLE %s (id integer, name varchar)", table));
            statement.execute("SET COLLATION unicode_ci");
            // any statement can be prepared under the session collation
            try (PreparedStatement insert = connection.prepareStatement(format("INSERT INTO %s VALUES (?, ?)", table))) {
                insert.setInt(1, 1);
                insert.setString(2, "alice");
                assertThat(insert.executeUpdate()).isEqualTo(1);
            }
            try (PreparedStatement query = connection.prepareStatement(format("SELECT count(*) FROM %s WHERE name = ?", table))) {
                query.setString(1, "ALICE");
                assertThat(count(query)).isEqualTo(1);
                statement.execute("SET NO COLLATION");
                // a statement the driver prepared keeps the collation it was prepared in, as does
                // its metadata; one it executes at once uses the current one
                assertThat(count(query)).isEqualTo(explicitPrepare ? 1 : 0);
                assertThat(query.getMetaData().getColumnCount()).isEqualTo(1);
                assertThat(query.getParameterMetaData().getParameterCount()).isEqualTo(1);
            }
        }
        finally {
            drop(table);
        }
    }

    @Test
    public void testMetadataIgnoresSessionCollation()
            throws Exception
    {
        String table = "test_metadata_collation_" + randomNameSuffix();
        try (Connection connection = createConnection(false);
                Statement statement = connection.createStatement()) {
            statement.execute(format("CREATE TABLE %s (name varchar)", table));
            statement.execute("SET COLLATION unicode_ci");
            // the metadata calls match names as stored, with patterns and exact names
            DatabaseMetaData metaData = connection.getMetaData();
            try (ResultSet tables = metaData.getTables("memory", "default", table.substring(0, 20) + "%", null)) {
                assertThat(tables.next()).isTrue();
                assertThat(tables.getString("TABLE_NAME")).isEqualTo(table);
            }
            try (ResultSet tables = metaData.getTables("memory", "default", table.toUpperCase(ENGLISH), null)) {
                assertThat(tables.next()).isFalse();
            }
            try (ResultSet columns = metaData.getColumns("memory", "default", table, "NAME")) {
                assertThat(columns.next()).isFalse();
            }
            try (ResultSet columns = metaData.getColumns("memory", "default", table, "name")) {
                assertThat(columns.next()).isTrue();
            }
            // a query over the metadata tables uses the session collation
            try (ResultSet tables = statement.executeQuery(format("SELECT count(*) FROM system.jdbc.tables WHERE table_cat = 'memory' AND table_name = '%s'", table.toUpperCase(ENGLISH)))) {
                assertThat(tables.next()).isTrue();
                assertThat(tables.getLong(1)).isEqualTo(1);
            }
            // and the connection keeps it
            try (ResultSet result = statement.executeQuery("SELECT 'a' = 'A'")) {
                assertThat(result.next()).isTrue();
                assertThat(result.getBoolean(1)).isTrue();
            }
        }
        finally {
            drop(table);
        }
    }

    @Test
    public void testSessionCollationInUrl()
            throws Exception
    {
        // the collation connection property sets the initial SQL-session collation, as an
        // unquoted, case-insensitive collation name with an optional pad attribute
        String url = format("jdbc:trino://%s/memory/default?collation=UNICODE_CI_PAD", server.getAddress());
        try (Connection connection = DriverManager.getConnection(url, "test", null);
                Statement statement = connection.createStatement();
                ResultSet result = statement.executeQuery("SELECT 'a' = 'A  '")) {
            assertThat(result.next()).isTrue();
            assertThat(result.getBoolean(1)).isTrue();
        }
    }

    @Test
    public void testSetCollationParameter()
            throws Exception
    {
        testSetCollationParameter(false);
        testSetCollationParameter(true);
    }

    private void testSetCollationParameter(boolean explicitPrepare)
            throws Exception
    {
        try (Connection connection = createConnection(explicitPrepare);
                Statement statement = connection.createStatement()) {
            // the collation name can be bound, as a character string value
            try (PreparedStatement setCollation = connection.prepareStatement("SET COLLATION ?")) {
                // and is described as a string, before it is bound
                assertThat(setCollation.getParameterMetaData().getParameterCount()).isEqualTo(1);
                assertThat(setCollation.getParameterMetaData().getParameterTypeName(1)).isEqualTo("varchar");
                setCollation.setString(1, "unicode_ci");
                setCollation.execute();
            }
            try (ResultSet rs = statement.executeQuery("SELECT 'a' = 'A'")) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getBoolean(1)).isTrue();
            }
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
