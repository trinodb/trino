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
package io.trino.cli;

import io.trino.jdbc.Row;
import org.h2.api.JavaObjectSerializer;
import org.junit.jupiter.api.Test;

import javax.sql.rowset.serial.SerialBlob;
import javax.sql.rowset.serial.SerialClob;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.Statement;
import java.sql.Struct;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;

import static io.trino.cli.JdbcUtils.withFallback;
import static io.trino.cli.StatementExecution.formatUpdateStatus;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestStatementExecution
{
    @Test
    public void testUpdateStatus()
    {
        assertThat(formatUpdateStatus(Optional.empty(), OptionalLong.empty())).isEqualTo("OK");
        assertThat(formatUpdateStatus(Optional.of("CREATE TABLE"), OptionalLong.empty())).isEqualTo("CREATE TABLE");
        assertThat(formatUpdateStatus(Optional.empty(), OptionalLong.of(0))).isEqualTo("0 rows");
        assertThat(formatUpdateStatus(Optional.of("DELETE"), OptionalLong.of(1))).isEqualTo("DELETE: 1 row");
        assertThat(formatUpdateStatus(Optional.of("INSERT"), OptionalLong.of(2))).isEqualTo("INSERT: 2 rows");
    }

    @Test
    public void testUnsupportedJdbcOperations()
            throws SQLException
    {
        try (Connection connection = DriverManager.getConnection("jdbc:h2:mem:");
                Statement statement = connection.createStatement()) {
            statement.execute("CREATE TABLE test (id BIGINT)");
            statement.execute("INSERT INTO test VALUES 1, 2");
            assertThat(withFallback(() -> {
                throw new SQLFeatureNotSupportedException();
            }, statement::getUpdateCount)).isEqualTo(2);
            assertThat(withFallback(() -> {
                throw new AbstractMethodError();
            }, statement::getUpdateCount)).isEqualTo(2);
            assertThat(withFallback(() -> {
                throw new UnsupportedOperationException();
            }, () -> false)).isFalse();
            assertThatThrownBy(() -> withFallback(() -> {
                throw new SQLException("driver failed");
            }, () -> false)).isInstanceOf(SQLException.class).hasMessage("driver failed");
        }
    }

    @Test
    public void testNestedValues()
            throws SQLException
    {
        SerialClob clob = new SerialClob("text".toCharArray());
        byte[] binary = {1, 2};
        SerialBlob blob = new SerialBlob(binary);
        StatementExecution execution = readObject(new Object[] {new int[] {1, 2}, binary, new TestStruct(clob, blob, null)});
        assertThat(execution.getFailure()).isEmpty();
        Row row = Row.builder()
                .addUnnamedField("text")
                .addUnnamedField(binary)
                .addUnnamedField(null)
                .build();
        assertThat(execution.getRows().remove().get(0)).usingRecursiveComparison().isEqualTo(Arrays.asList(Arrays.asList(1, 2), binary, row));
        assertThatThrownBy(clob::length).isInstanceOf(SQLException.class);
        assertThatThrownBy(blob::length).isInstanceOf(SQLException.class);
    }

    @Test
    public void testReleaseAfterReadFailure()
            throws SQLException
    {
        // SerialBlob rejects a read starting at position 1 on an empty blob.
        SerialBlob blob = new SerialBlob(new byte[0]);
        StatementExecution execution = readObject(new Object[] {blob});
        assertThat(execution.getFailure()).hasValueSatisfying(error -> assertThat(error).isInstanceOf(SQLException.class));
        assertThatThrownBy(blob::length).isInstanceOf(SQLException.class);
    }

    private static StatementExecution readObject(Object value)
            throws SQLException
    {
        // Store objects by reference so we can inspect the LOBs the driver returned after the result set closes.
        try (Connection connection = DriverManager.getConnection("jdbc:h2:mem:");
                Statement statement = connection.createStatement()) {
            statement.execute("SET JAVA_OBJECT_SERIALIZER '" + ObjectStore.class.getName() + "'");
            statement.execute("CREATE TABLE test (v JAVA_OBJECT)");
            try (var insert = connection.prepareStatement("INSERT INTO test VALUES (?)")) {
                insert.setObject(1, value, Types.JAVA_OBJECT);
                insert.executeUpdate();
            }
            StatementExecution execution = new StatementExecution(statement, "SELECT v FROM test", 2);
            execution.start(Runnable::run);
            return execution;
        }
    }

    private static final class TestStruct
            implements Struct
    {
        private final Object[] attributes;

        private TestStruct(Object... attributes)
        {
            this.attributes = attributes;
        }

        @Override
        public String getSQLTypeName()
        {
            return "test_struct";
        }

        @Override
        public Object[] getAttributes()
        {
            return attributes.clone();
        }

        @Override
        public Object[] getAttributes(Map<String, Class<?>> map)
        {
            return getAttributes();
        }
    }

    public static final class ObjectStore
            implements JavaObjectSerializer
    {
        private final List<Object> objects = new ArrayList<>();

        @Override
        public byte[] serialize(Object value)
        {
            objects.add(value);
            return new byte[] {(byte) (objects.size() - 1)};
        }

        @Override
        public Object deserialize(byte[] bytes)
        {
            return objects.get(bytes[0]);
        }
    }
}
