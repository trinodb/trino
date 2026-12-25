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
package io.trino.plugin.salesforce;

import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.type.SqlTimestampWithTimeZone;
import io.trino.spi.type.Type;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static io.trino.plugin.salesforce.SalesforceQueryRunner.field;
import static io.trino.plugin.salesforce.SalesforceTypeMapping.toTrinoType;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.TimeType.TIME_MILLIS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MILLIS;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VarcharType.createVarcharType;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestSalesforceTypeMapping
{
    @Test
    void testTypes()
    {
        assertThat(type("id")).contains(createVarcharType(18));
        assertThat(type("reference")).contains(createVarcharType(18));
        for (String text : new String[] {"string", "picklist", "multipicklist", "combobox", "textarea", "email", "phone", "url", "encryptedstring", "address", "location", "anyType", "somethingNew"}) {
            assertThat(type(text)).contains(VARCHAR);
        }
        assertThat(type("boolean")).contains(BOOLEAN);
        assertThat(type("int")).contains(INTEGER);
        assertThat(type("long")).contains(BIGINT);
        assertThat(type("date")).contains(DATE);
        assertThat(type("datetime")).contains(TIMESTAMP_TZ_MILLIS);
        assertThat(type("time")).contains(TIME_MILLIS);
        assertThat(type("base64")).isEmpty();

        // the declared scale does not limit the digits of a value
        for (String number : new String[] {"double", "currency", "percent"}) {
            assertThat(type(number)).contains(DOUBLE);
        }
    }

    @Test
    void testValues()
    {
        assertThat(read(VARCHAR, "text")).isEqualTo("text");
        assertThat(read(VARCHAR, null)).isNull();
        assertThat(read(BOOLEAN, "true")).isEqualTo(true);
        assertThat(read(INTEGER, "42")).isEqualTo(42);
        assertThat(read(BIGINT, "42.0")).isEqualTo(42L);
        assertThat(read(DOUBLE, "1.5")).isEqualTo(1.5);
        assertThat(read(DOUBLE, "1.2345678901234568E+17")).isEqualTo(1.2345678901234568e17);
        assertThat(read(DATE, "2024-01-15").toString()).isEqualTo("2024-01-15");
        // the REST API and the Bulk API write the offset differently
        assertThat(((SqlTimestampWithTimeZone) read(TIMESTAMP_TZ_MILLIS, "2024-01-15T10:30:00.000+0000")).getEpochMillis()).isEqualTo(1705314600000L);
        assertThat(((SqlTimestampWithTimeZone) read(TIMESTAMP_TZ_MILLIS, "2024-01-15T10:30:00.123Z")).getEpochMillis()).isEqualTo(1705314600123L);
        assertThat(read(TIME_MILLIS, "10:30:00.250Z").toString()).isEqualTo("10:30:00.250");
    }

    @Test
    void testValuesThatDoNotFit()
    {
        // failing is preferred to rounding or truncating
        assertThatThrownBy(() -> read(INTEGER, "3000000000"))
                .isInstanceOf(TrinoException.class)
                .hasMessage("Value '3000000000' of Salesforce field field cannot be represented as integer");
        assertThatThrownBy(() -> read(INTEGER, "1.5")).isInstanceOf(TrinoException.class);
        assertThatThrownBy(() -> read(BOOLEAN, "yes")).isInstanceOf(TrinoException.class);
        assertThatThrownBy(() -> read(DATE, "15/01/2024")).isInstanceOf(TrinoException.class);
    }

    private static Optional<Type> type(String salesforceType)
    {
        return toTrinoType(field("Field", salesforceType, true, true, true, true));
    }

    private static Object read(Type type, String value)
    {
        BlockBuilder builder = type.createBlockBuilder(null, 1);
        SalesforceTypeMapping.writeValue(builder, type, "field", value);
        Block block = builder.build();
        return type.getObjectValue(block, 0);
    }
}
