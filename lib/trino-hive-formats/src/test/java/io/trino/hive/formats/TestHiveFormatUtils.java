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
package io.trino.hive.formats;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.plugin.base.type.DecodedTimestamp;
import org.junit.jupiter.api.Test;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.format.DateTimeParseException;

import static io.trino.hive.formats.HiveFormatUtils.TIMESTAMP_FORMATS_KEY;
import static io.trino.hive.formats.HiveFormatUtils.getTimestampFormatsSchemaProperty;
import static io.trino.hive.formats.HiveFormatUtils.parseHiveDate;
import static io.trino.hive.formats.HiveFormatUtils.parseHiveTimestamp;
import static io.trino.hive.formats.HiveFormatsErrorCode.HIVE_INVALID_METADATA;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static java.time.ZoneOffset.UTC;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestHiveFormatUtils
{
    @Test
    public void test()
    {
        assertThat(parseHiveTimestamp("2024-11-28 21:04:54.982 ")).isEqualTo(new DecodedTimestamp(1732827894, 982000000));
        assertThat(parseHiveDate("5881580-07-11")).isEqualTo(LocalDate.of(5881580, 7, 11));
        assertThat(parseHiveDate("+5881580-07-11")).isEqualTo(LocalDate.of(5881580, 7, 11));
        assertThat(parseHiveDate("-5877641-06-23")).isEqualTo(LocalDate.of(-5877641, 6, 23));
        assertThat(parseHiveDate("1986-01-33")).isEqualTo(LocalDate.of(1986, 2, 2));
    }

    @Test
    public void testParseHiveDate()
    {
        assertThat(parseHiveDate("2024-02-29")).isEqualTo(LocalDate.of(2024, 2, 29));
        assertThat(parseHiveDate("0000-12-31")).isEqualTo(LocalDate.of(0, 12, 31));
        assertThat(parseHiveDate(" 2024-01-31 12:34:56 ")).isEqualTo(LocalDate.of(2024, 1, 31));

        // shapes other than yyyy-MM-dd
        assertThat(parseHiveDate("2024-1-2")).isEqualTo(LocalDate.of(2024, 1, 2));
        assertThat(parseHiveDate("12024-1-31")).isEqualTo(LocalDate.of(12024, 1, 31));
        assertThat(parseHiveDate("-024-01-31")).isEqualTo(LocalDate.of(-24, 1, 31));
        assertThat(parseHiveDate("2024-01-031")).isEqualTo(LocalDate.of(2024, 1, 31));

        // out of range fields roll over
        assertThat(parseHiveDate("2023-02-29")).isEqualTo(LocalDate.of(2023, 3, 1));
        assertThat(parseHiveDate("2024-04-31")).isEqualTo(LocalDate.of(2024, 5, 1));
        assertThat(parseHiveDate("2024-01-00")).isEqualTo(LocalDate.of(2023, 12, 31));
        assertThat(parseHiveDate("2024-00-01")).isEqualTo(LocalDate.of(2023, 12, 1));
        assertThat(parseHiveDate("2024-13-01")).isEqualTo(LocalDate.of(2025, 1, 1));

        for (String value : ImmutableList.of("2024/01-02", "2024-01/02", "2024-01-0a", "2024-01-0:", "2024-01-1/", "202a-01-02", "2024-01-02T")) {
            assertThatThrownBy(() -> parseHiveDate(value))
                    .isInstanceOf(DateTimeParseException.class);
        }
    }

    @Test
    public void testParseHiveTimestamp()
    {
        assertHiveTimestamp("2024-02-29 23:59:59", LocalDateTime.of(2024, 2, 29, 23, 59, 59));
        assertHiveTimestamp("1969-12-31 00:00:00.5", LocalDateTime.of(1969, 12, 31, 0, 0, 0, 500_000_000));
        assertHiveTimestamp("2024-11-28 21:04:54.000001", LocalDateTime.of(2024, 11, 28, 21, 4, 54, 1000));
        assertHiveTimestamp("2024-11-28 21:04:54.123456789", LocalDateTime.of(2024, 11, 28, 21, 4, 54, 123_456_789));
        assertHiveTimestamp("2024-11-28 21:04:54.", LocalDateTime.of(2024, 11, 28, 21, 4, 54));
        assertHiveTimestamp("2024-11-28T21:04:54", LocalDateTime.of(2024, 11, 28, 21, 4, 54));
        assertHiveTimestamp("2024-11-28T21:04:54.982", LocalDateTime.of(2024, 11, 28, 21, 4, 54, 982_000_000));

        // other shapes
        assertHiveTimestamp("2024-1-2 3:4:5.6", LocalDateTime.of(2024, 1, 2, 3, 4, 5, 600_000_000));
        assertHiveTimestamp("2024-11-28t21:04:54", LocalDateTime.of(2024, 11, 28, 21, 4, 54));
        assertHiveTimestamp("2024-11-28T21:04", LocalDateTime.of(2024, 11, 28, 21, 4));
        assertHiveTimestamp("12024-11-28 21:04:54", LocalDateTime.of(12024, 11, 28, 21, 4, 54));
        assertHiveTimestamp("2024-11-28 21:04:054", LocalDateTime.of(2024, 11, 28, 21, 4, 54));

        // out of range fields roll over
        assertHiveTimestamp("2023-02-29 21:04:54", LocalDateTime.of(2023, 3, 1, 21, 4, 54));
        assertHiveTimestamp("2024-11-28 24:00:00", LocalDateTime.of(2024, 11, 29, 0, 0));
        assertHiveTimestamp("2024-11-28 21:60:00", LocalDateTime.of(2024, 11, 28, 22, 0));
        assertHiveTimestamp("2024-11-28T21:04:60", LocalDateTime.of(2024, 11, 28, 21, 5));

        for (String value : ImmutableList.of(
                "2024-11-28",
                "2024-11-28_21:04:54",
                "2024-11-28 21-04:54",
                "2024-11-28 21:04-54",
                "2024-11-28 2a:04:54",
                "2024-11-28 21:0a:54",
                "2024-11-28 21:04:5a",
                "2024-11-28 21:04:54,982",
                "2024-11-28 21:04:54.98a",
                "2024-11-28 21:04:54.1234567890")) {
            assertThatThrownBy(() -> parseHiveTimestamp(value))
                    .isInstanceOf(DateTimeParseException.class);
        }
    }

    private static void assertHiveTimestamp(String value, LocalDateTime expected)
    {
        assertThat(parseHiveTimestamp(value)).isEqualTo(new DecodedTimestamp(expected.toEpochSecond(UTC), expected.getNano()));
    }

    @Test
    public void testTimestampFormatEscaping()
    {
        assertTrinoExceptionThrownBy(() -> getTimestampFormatsSchemaProperty(ImmutableMap.of(TIMESTAMP_FORMATS_KEY, "\\")))
                .hasErrorCode(HIVE_INVALID_METADATA)
                .hasMessageContaining("unterminated escape");
        assertTrinoExceptionThrownBy(() -> getTimestampFormatsSchemaProperty(ImmutableMap.of(TIMESTAMP_FORMATS_KEY, "\\neither backslash nor comma")))
                .hasErrorCode(HIVE_INVALID_METADATA)
                .hasMessageContaining("Illegal escaped character");
        assertThat(getTimestampFormatsSchemaProperty(ImmutableMap.of(TIMESTAMP_FORMATS_KEY, "\\\\"))).isEqualTo(ImmutableList.of("\\"));
        assertThat(getTimestampFormatsSchemaProperty(ImmutableMap.of(TIMESTAMP_FORMATS_KEY, "xx\\\\"))).isEqualTo(ImmutableList.of("xx\\"));
        assertThat(getTimestampFormatsSchemaProperty(ImmutableMap.of(TIMESTAMP_FORMATS_KEY, "\\\\yy"))).isEqualTo(ImmutableList.of("\\yy"));
        assertThat(getTimestampFormatsSchemaProperty(ImmutableMap.of(TIMESTAMP_FORMATS_KEY, "xx\\\\yy"))).isEqualTo(ImmutableList.of("xx\\yy"));
        assertThat(getTimestampFormatsSchemaProperty(ImmutableMap.of(TIMESTAMP_FORMATS_KEY, "\\,"))).isEqualTo(ImmutableList.of(","));
        assertThat(getTimestampFormatsSchemaProperty(ImmutableMap.of(TIMESTAMP_FORMATS_KEY, "aa\\,"))).isEqualTo(ImmutableList.of("aa,"));
        assertThat(getTimestampFormatsSchemaProperty(ImmutableMap.of(TIMESTAMP_FORMATS_KEY, "\\,bb"))).isEqualTo(ImmutableList.of(",bb"));
        assertThat(getTimestampFormatsSchemaProperty(ImmutableMap.of(TIMESTAMP_FORMATS_KEY, "aa\\,bb"))).isEqualTo(ImmutableList.of("aa,bb"));
    }
}
