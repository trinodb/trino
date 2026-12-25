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
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarcharType;

import java.math.BigDecimal;
import java.time.DateTimeException;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Optional;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.plugin.salesforce.SalesforceErrorCode.SALESFORCE_INVALID_RESPONSE;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DateTimeEncoding.packDateTimeWithZone;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.TimeType.TIME_MILLIS;
import static io.trino.spi.type.TimeZoneKey.UTC_KEY;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MILLIS;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VarcharType.createVarcharType;

public final class SalesforceTypeMapping
{
    private static final long PICOSECONDS_PER_NANOSECOND = 1000;
    // REST returns 2024-01-15T10:30:00.000+0000 and the Bulk API returns 2024-01-15T10:30:00.000Z
    private static final DateTimeFormatter DATE_TIME = DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH:mm:ss[.SSS][XXX][XX]");

    private SalesforceTypeMapping() {}

    /// @return empty for a field that the connector does not expose
    public static Optional<Type> toTrinoType(SalesforceField field)
    {
        return switch (field.type()) {
            case "id", "reference" -> Optional.of(createVarcharType(18));
            case "boolean" -> Optional.of(BOOLEAN);
            case "int" -> Optional.of(INTEGER);
            case "long" -> Optional.of(BIGINT);
            // Salesforce stores every number as a double. The declared scale only limits what its pages show,
            // so a value can have more digits than that, and a decimal type could not hold it
            case "double", "currency", "percent" -> Optional.of(DOUBLE);
            case "date" -> Optional.of(DATE);
            case "datetime" -> Optional.of(TIMESTAMP_TZ_MILLIS);
            case "time" -> Optional.of(TIME_MILLIS);
            // A query returns a URL of the content instead of the content
            case "base64" -> Optional.empty();
            // Text types. Also address and location, which are returned as JSON objects,
            // multipicklist, which is returned as values separated by a semicolon, and any type added to Salesforce later
            default -> Optional.of(VARCHAR);
        };
    }

    /// Appends a value in the text form of the REST or the Bulk API.
    /// A value that the type cannot hold fails the query instead of being rounded or truncated.
    public static void writeValue(BlockBuilder output, Type type, String name, String value)
    {
        if (value == null) {
            output.appendNull();
            return;
        }
        try {
            if (type instanceof VarcharType) {
                type.writeSlice(output, utf8Slice(value));
            }
            else if (type == BOOLEAN) {
                type.writeBoolean(output, parseBoolean(value));
            }
            else if (type == INTEGER) {
                type.writeLong(output, new BigDecimal(value).intValueExact());
            }
            else if (type == BIGINT) {
                type.writeLong(output, new BigDecimal(value).longValueExact());
            }
            else if (type == DOUBLE) {
                type.writeDouble(output, Double.parseDouble(value));
            }
            else if (type == DATE) {
                type.writeLong(output, LocalDate.parse(value).toEpochDay());
            }
            else if (type == TIMESTAMP_TZ_MILLIS) {
                type.writeLong(output, packDateTimeWithZone(OffsetDateTime.parse(value, DATE_TIME).toInstant().toEpochMilli(), UTC_KEY));
            }
            else if (type == TIME_MILLIS) {
                String time = value;
                if (time.endsWith("Z")) {
                    time = time.substring(0, time.length() - 1);
                }
                type.writeLong(output, LocalTime.parse(time).toNanoOfDay() * PICOSECONDS_PER_NANOSECOND);
            }
            else {
                throw new IllegalArgumentException("Unsupported type: " + type);
            }
        }
        catch (ArithmeticException | DateTimeException | NumberFormatException e) {
            throw new TrinoException(SALESFORCE_INVALID_RESPONSE, "Value '%s' of Salesforce field %s cannot be represented as %s".formatted(value, name, type));
        }
    }

    private static boolean parseBoolean(String value)
    {
        if (value.equalsIgnoreCase("true")) {
            return true;
        }
        if (value.equalsIgnoreCase("false")) {
            return false;
        }
        throw new NumberFormatException("not a boolean");
    }
}
