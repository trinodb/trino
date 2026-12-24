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
package io.trino.plugin.databricks;

import com.google.common.collect.ImmutableList;
import io.trino.plugin.base.mapping.DefaultIdentifierMapping;
import io.trino.plugin.jdbc.BaseJdbcConfig;
import io.trino.plugin.jdbc.ColumnMapping;
import io.trino.plugin.jdbc.DefaultQueryBuilder;
import io.trino.plugin.jdbc.JdbcColumnHandle;
import io.trino.plugin.jdbc.JdbcSortItem;
import io.trino.plugin.jdbc.JdbcStatisticsConfig;
import io.trino.plugin.jdbc.JdbcTypeHandle;
import io.trino.plugin.jdbc.TypeHandlingJdbcConfig;
import io.trino.plugin.jdbc.TypeHandlingJdbcSessionProperties;
import io.trino.plugin.jdbc.UnsupportedTypeHandling;
import io.trino.plugin.jdbc.logging.RemoteQueryModifier;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.SortOrder;
import io.trino.spi.type.Type;
import io.trino.testing.TestingConnectorSession;
import org.junit.jupiter.api.Test;

import java.sql.Types;
import java.util.Optional;

import static io.trino.plugin.jdbc.UnsupportedTypeHandling.CONVERT_TO_VARCHAR;
import static io.trino.plugin.jdbc.UnsupportedTypeHandling.IGNORE;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TimestampType.TIMESTAMP_MICROS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MICROS;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static org.assertj.core.api.Assertions.assertThat;

// Type codes and names are the ones the Databricks JDBC driver reports, see DatabricksTypeUtil of the driver
final class TestDatabricksClient
{
    private static final DatabricksClient CLIENT = new DatabricksClient(
            new BaseJdbcConfig(),
            new JdbcStatisticsConfig(),
            _ -> {
                throw new UnsupportedOperationException();
            },
            new DefaultQueryBuilder(RemoteQueryModifier.NONE),
            new DefaultIdentifierMapping(),
            RemoteQueryModifier.NONE);

    @Test
    void testTypeMapping()
    {
        assertMapping(Types.BOOLEAN, "BOOLEAN", BOOLEAN);
        assertMapping(Types.TINYINT, "TINYINT", TINYINT);
        assertMapping(Types.SMALLINT, "SMALLINT", SMALLINT);
        assertMapping(Types.INTEGER, "INT", INTEGER);
        assertMapping(Types.BIGINT, "BIGINT", BIGINT);
        assertMapping(Types.FLOAT, "FLOAT", REAL);
        assertMapping(Types.DOUBLE, "DOUBLE", DOUBLE);
        assertMapping(Types.DECIMAL, "DECIMAL", Optional.of(38), Optional.of(10), createDecimalType(38, 10));
        assertMapping(Types.DECIMAL, "DECIMAL(10,2)", Optional.of(10), Optional.of(2), createDecimalType(10, 2));
        // the column size of STRING is not a length limit
        assertMapping(Types.VARCHAR, "STRING", Optional.of(255), Optional.empty(), VARCHAR);
        assertMapping(Types.BINARY, "BINARY", VARBINARY);
        assertMapping(Types.DATE, "DATE", DATE);
        assertMapping(Types.TIMESTAMP, "TIMESTAMP", TIMESTAMP_TZ_MICROS);
        assertMapping(Types.TIMESTAMP, "TIMESTAMP_NTZ", TIMESTAMP_MICROS);
    }

    @Test
    void testTypesReadAsText()
    {
        assertReadAsText(Types.ARRAY, "ARRAY<INT>");
        assertReadAsText(Types.ARRAY, "ARRAY");
        assertReadAsText(Types.VARCHAR, "MAP<STRING,INT>");
        assertReadAsText(Types.STRUCT, "STRUCT<a:INT>");
        assertReadAsText(Types.OTHER, "VARIANT");
        assertReadAsText(Types.VARCHAR, "INTERVAL DAY TO SECOND");
        assertReadAsText(Types.CHAR, "CHAR");
        // by JDBC type code alone, whatever name the driver reports
        assertReadAsText(Types.CHAR, "CHARACTER");
        assertReadAsText(Types.STRUCT, "");
    }

    @Test
    void testUnsupportedTypes()
    {
        for (String typeName : new String[] {"GEOGRAPHY", "GEOMETRY", "VOID"}) {
            assertThat(CLIENT.toColumnMapping(session(IGNORE), null, typeHandle(Types.OTHER, typeName, Optional.empty(), Optional.empty()))).isEmpty();
            assertThat(CLIENT.toColumnMapping(session(CONVERT_TO_VARCHAR), null, typeHandle(Types.OTHER, typeName, Optional.empty(), Optional.empty())).orElseThrow().getType()).isEqualTo(VARCHAR);
        }
        assertThat(CLIENT.toColumnMapping(session(IGNORE), null, typeHandle(Types.TIME, "TIME", Optional.empty(), Optional.empty()))).isEmpty();
    }

    @Test
    void testTemporalValuesAreBoundAsCastText()
    {
        assertThat(mapping(Types.DATE, "DATE").getWriteFunction().getBindExpression()).isEqualTo("CAST(? AS DATE)");
        assertThat(mapping(Types.TIMESTAMP, "TIMESTAMP").getWriteFunction().getBindExpression()).isEqualTo("CAST(? AS TIMESTAMP)");
        assertThat(mapping(Types.TIMESTAMP, "TIMESTAMP_NTZ").getWriteFunction().getBindExpression()).isEqualTo("CAST(? AS TIMESTAMP_NTZ)");
    }

    @Test
    void testIdentifierQuoting()
    {
        assertThat(CLIENT.quoted("order")).isEqualTo("`order`");
        assertThat(CLIENT.quoted("a`b")).isEqualTo("`a``b`");
    }

    private static void assertMapping(int jdbcType, String typeName, Type expected)
    {
        assertMapping(jdbcType, typeName, Optional.empty(), Optional.empty(), expected);
    }

    private static void assertMapping(int jdbcType, String typeName, Optional<Integer> columnSize, Optional<Integer> decimalDigits, Type expected)
    {
        ColumnMapping mapping = CLIENT.toColumnMapping(session(IGNORE), null, typeHandle(jdbcType, typeName, columnSize, decimalDigits)).orElseThrow();
        assertThat(mapping.getType()).isEqualTo(expected);
    }

    private static void assertReadAsText(int jdbcType, String typeName)
    {
        // that operations on such columns stay in Trino is verified by TestDatabricksPushdown
        assertThat(mapping(jdbcType, typeName).getType()).isEqualTo(VARCHAR);
    }

    @Test
    void testTopNIsRenderedWithLimit()
    {
        // Databricks SQL rejects the OFFSET ... FETCH NEXT clause of the SQL standard
        JdbcTypeHandle bigint = typeHandle(Types.BIGINT, "BIGINT", Optional.empty(), Optional.empty());
        String sql = CLIENT.topNFunction().orElseThrow().apply(
                "SELECT * FROM t",
                ImmutableList.of(
                        new JdbcSortItem(new JdbcColumnHandle("a`b", bigint, BIGINT), SortOrder.ASC_NULLS_LAST),
                        new JdbcSortItem(new JdbcColumnHandle("c", bigint, BIGINT), SortOrder.DESC_NULLS_FIRST)),
                5);
        assertThat(sql).isEqualTo("SELECT * FROM t ORDER BY `a``b` ASC NULLS LAST, `c` DESC NULLS FIRST LIMIT 5");
    }

    private static ColumnMapping mapping(int jdbcType, String typeName)
    {
        return CLIENT.toColumnMapping(session(IGNORE), null, typeHandle(jdbcType, typeName, Optional.empty(), Optional.empty())).orElseThrow();
    }

    private static JdbcTypeHandle typeHandle(int jdbcType, String typeName, Optional<Integer> columnSize, Optional<Integer> decimalDigits)
    {
        return new JdbcTypeHandle(jdbcType, Optional.of(typeName), columnSize, decimalDigits, Optional.empty(), Optional.empty());
    }

    private static ConnectorSession session(UnsupportedTypeHandling unsupportedTypeHandling)
    {
        return TestingConnectorSession.builder()
                .setPropertyMetadata(new TypeHandlingJdbcSessionProperties(new TypeHandlingJdbcConfig().setUnsupportedTypeHandling(unsupportedTypeHandling)).getSessionProperties())
                .build();
    }
}
