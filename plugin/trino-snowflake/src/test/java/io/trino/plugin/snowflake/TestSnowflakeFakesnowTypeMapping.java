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
package io.trino.plugin.snowflake;

import io.trino.Session;
import io.trino.testing.QueryRunner;
import io.trino.testing.datatype.SqlDataTypeTest;
import io.trino.testing.sql.SqlExecutor;
import org.junit.jupiter.api.Test;

import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.TimeZoneKey.getTimeZoneKey;
import static io.trino.spi.type.VarcharType.createVarcharType;
import static java.time.ZoneOffset.UTC;
import static org.junit.jupiter.api.Assumptions.abort;

public class TestSnowflakeFakesnowTypeMapping
        extends BaseSnowflakeTypeMapping
{
    private TestingFakesnowServer fakesnowServer;

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        fakesnowServer = closeAfterClass(new TestingFakesnowServer());
        return SnowflakeQueryRunner.builder(fakesnowServer)
                .addConnectorProperty("jdbc-types-mapped-to-varchar", "ARRAY")
                .build();
    }

    @Override
    protected SqlExecutor onRemoteDatabase()
    {
        return fakesnowServer::execute;
    }

    @Test
    @Override
    public void testInteger()
    {
        abort("TODO: fakesnow maps NUMBER(38,0) and integer aliases to INT64 instead of DECIMAL(38,0)");
    }

    @Test
    @Override
    public void testDecimal()
    {
        // Subset of BaseSnowflakeTypeMapping.testDecimal excluding decimal(38, 0) which fakesnow maps to INT64
        SqlDataTypeTest.create()
                .addRoundTrip("decimal(3, 1)", "CAST('10.0' AS decimal(3, 1))", createDecimalType(3, 1), "CAST('10.0' AS decimal(3, 1))")
                .addRoundTrip("decimal(3, 1)", "CAST('10.1' AS decimal(3, 1))", createDecimalType(3, 1), "CAST('10.1' AS decimal(3, 1))")
                .addRoundTrip("decimal(3, 1)", "CAST('-10.1' AS decimal(3, 1))", createDecimalType(3, 1), "CAST('-10.1' AS decimal(3, 1))")
                .addRoundTrip("decimal(4, 2)", "CAST('2' AS decimal(4, 2))", createDecimalType(4, 2), "CAST('2' AS decimal(4, 2))")
                .addRoundTrip("decimal(4, 2)", "CAST('2.3' AS decimal(4, 2))", createDecimalType(4, 2), "CAST('2.3' AS decimal(4, 2))")
                .addRoundTrip("decimal(24, 2)", "CAST('2' AS decimal(24, 2))", createDecimalType(24, 2), "CAST('2' AS decimal(24, 2))")
                .addRoundTrip("decimal(24, 2)", "CAST('2.3' AS decimal(24, 2))", createDecimalType(24, 2), "CAST('2.3' AS decimal(24, 2))")
                .addRoundTrip("decimal(24, 2)", "CAST('123456789.3' AS decimal(24, 2))", createDecimalType(24, 2), "CAST('123456789.3' AS decimal(24, 2))")
                .addRoundTrip("decimal(24, 4)", "CAST('12345678901234567890.31' AS decimal(24, 4))", createDecimalType(24, 4), "CAST('12345678901234567890.31' AS decimal(24, 4))")
                .addRoundTrip("decimal(30, 5)", "CAST('3141592653589793238462643.38327' AS decimal(30, 5))", createDecimalType(30, 5), "CAST('3141592653589793238462643.38327' AS decimal(30, 5))")
                .addRoundTrip("decimal(30, 5)", "CAST('-3141592653589793238462643.38327' AS decimal(30, 5))", createDecimalType(30, 5), "CAST('-3141592653589793238462643.38327' AS decimal(30, 5))")
                .execute(getQueryRunner(), snowflakeCreateAndInsert("tpch.test_decimal"))
                .execute(getQueryRunner(), trinoCreateAsSelect("test_decimal"))
                .execute(getQueryRunner(), trinoCreateAndInsert("test_decimal"));
    }

    @Test
    @Override
    public void testSnowflakeCreatedParameterizedVarcharUnicode()
    {
        abort("TODO: fakesnow does not support Snowflake COLLATE syntax");
    }

    @Test
    @Override
    public void testParameterizedChar()
    {
        SqlDataTypeTest.create()
                .addRoundTrip("char", "''", createVarcharType(1), "CAST(' ' AS varchar(1))")
                .addRoundTrip("char", "'a'", createVarcharType(1), "CAST('a' AS varchar(1))")
                .addRoundTrip("char(1)", "''", createVarcharType(1), "CAST(' ' AS varchar(1))")
                .addRoundTrip("char(1)", "'a'", createVarcharType(1), "CAST('a' AS varchar(1))")
                .addRoundTrip("char(8)", "'abc'", createVarcharType(8), "CAST('abc     ' AS varchar(8))")
                .addRoundTrip("char(8)", "'12345678'", createVarcharType(8), "CAST('12345678' AS varchar(8))")
                .execute(getQueryRunner(), trinoCreateAsSelect("snowflake_test_parameterized_char"));

        SqlDataTypeTest.create()
                .addRoundTrip("char", "''", createVarcharType(1), "CAST('' AS varchar(1))")
                .addRoundTrip("char", "'a'", createVarcharType(1), "CAST('a' AS varchar(1))")
                .addRoundTrip("char(1)", "''", createVarcharType(1), "CAST('' AS varchar(1))")
                .addRoundTrip("char(1)", "'a'", createVarcharType(1), "CAST('a' AS varchar(1))")
                .addRoundTrip("char(8)", "'abc'", createVarcharType(8), "CAST('abc' AS varchar(8))")
                .addRoundTrip("char(8)", "'12345678'", createVarcharType(8), "CAST('12345678' AS varchar(8))")
                .execute(getQueryRunner(), trinoCreateAndInsert("snowflake_test_parameterized_char"));
    }

    @Test
    @Override
    public void testSnowflakeParameterizedCharUnicode()
    {
        abort("TODO: fakesnow does not support Snowflake COLLATE syntax");
    }

    @Test
    @Override
    public void testBinary()
    {
        abort("TODO: fakesnow translates BINARY(n) to invalid DuckDB BLOB(n)");
    }

    @Test
    @Override
    public void testDate()
    {
        // Subset of BaseSnowflakeTypeMapping.testDate within DuckDB supported date range
        Session session = Session.builder(getSession())
                .setTimeZoneKey(getTimeZoneKey(UTC.getId()))
                .build();

        SqlDataTypeTest.create()
                .addRoundTrip("date", "NULL", DATE, "CAST(NULL AS DATE)")
                .addRoundTrip("date", "DATE '0001-01-01'", DATE, "DATE '0001-01-01'")
                .addRoundTrip("date", "DATE '1582-10-05'", DATE, "DATE '1582-10-05'")
                .addRoundTrip("date", "DATE '1582-10-14'", DATE, "DATE '1582-10-14'")
                .addRoundTrip("date", "DATE '1983-04-01'", DATE, "DATE '1983-04-01'")
                .addRoundTrip("date", "DATE '1983-10-01'", DATE, "DATE '1983-10-01'")
                .addRoundTrip("date", "DATE '2017-07-01'", DATE, "DATE '2017-07-01'")
                .addRoundTrip("date", "DATE '2017-01-01'", DATE, "DATE '2017-01-01'")
                .execute(getQueryRunner(), session, trinoCreateAsSelect("test_date"))
                .execute(getQueryRunner(), session, snowflakeCreateAndInsert("tpch.test_date"));
    }

    @Test
    @Override
    public void testTime()
    {
        abort("TODO: fakesnow does not echo TIME_OUTPUT_FORMAT and hardcodes time scale=9");
    }

    @Test
    @Override
    public void testTimestamp()
    {
        abort("TODO: fakesnow does not map TIMESTAMP_MS/TIMESTAMP_S and hardcodes timestamp scale=9");
    }

    @Test
    @Override
    public void testForcedMappingToVarchar()
    {
        abort("TODO: fakesnow maps ARRAY_CONSTRUCT to VARIANT rather than ARRAY");
    }

    @Test
    @Override
    public void testUnsupportedDataType()
    {
        abort("TODO: fakesnow does not support GEOMETRY column type");
    }
}
