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

import com.google.common.collect.ImmutableMap;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;

import static io.trino.plugin.snowflake.SnowflakeVariantParser.parseVariant;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestSnowflakeVariantParser
{
    @Test
    void testScalars()
    {
        assertParsed("null", null);
        assertParsed("true", true);
        assertParsed("false", false);
        assertParsed("\"abc\"", "abc");
        assertParsed("\"\"", "");
        assertParsed("\"a\\\"b\\\\c\\/d\\n\\t\\u00e9\"", "a\"b\\c/d\n\té");
        assertParsed("\"2024-01-02 03:04:05.678\"", "2024-01-02 03:04:05.678");
    }

    @Test
    void testNumbers()
    {
        assertParsed("0", 0);
        assertParsed("-42", -42);
        assertParsed("2147483648", 2147483648L);
        assertParsed("-9223372036854775808", Long.MIN_VALUE);
        assertParsed("9223372036854775808", new BigDecimal("9223372036854775808"));
        assertParsed("99999999999999999999999999999999999999", new BigDecimal("99999999999999999999999999999999999999"));
        assertParsed("1.50", new BigDecimal("1.50"));
        assertParsed("-0.001", new BigDecimal("-0.001"));
        // Snowflake prints doubles with an exponent
        assertParsed("1.820120000000000e+03", 1820.12);
        assertParsed("-1.500000000000000e-01", -0.15);
        assertParsed("1E2", 100.0);
        assertParsed("NaN", Double.NaN);
        assertParsed("Infinity", Double.POSITIVE_INFINITY);
        assertParsed("-Infinity", Double.NEGATIVE_INFINITY);
        // more digits than a variant decimal can hold
        assertParsed("1234567890.12345678901234567890123456789", Double.parseDouble("1234567890.12345678901234567890123456789"));
    }

    @Test
    void testUndefined()
    {
        assertParsed("undefined", null);
        assertParsed("[1,2,null,4,undefined,6,undefined,8]", Arrays.asList(1, 2, null, 4, null, 6, null, 8));
        Map<String, Object> expected = new HashMap<>();
        expected.put("a", 1);
        expected.put("b", null);
        expected.put("c", null);
        assertParsed("{\"a\":1,\"b\":null,\"c\":undefined}", expected);
    }

    @Test
    void testArraysAndObjects()
    {
        assertParsed("[]", Arrays.asList());
        assertParsed("{}", ImmutableMap.of());
        assertParsed(
                """
                {
                  "coordinates": [
                    1.820120000000000e+03,
                    8.905599999999999e+02
                  ],
                  "type": "Point"
                }
                """,
                ImmutableMap.of("coordinates", Arrays.asList(1820.12, Double.parseDouble("8.905599999999999e+02")), "type", "Point"));
        assertParsed(
                "{\"a\": [1, \"x\", {\"b\": [true, false]}], \"c\": {\"d\": {}}, \"e\": []}",
                ImmutableMap.of(
                        "a", Arrays.asList(1, "x", ImmutableMap.of("b", Arrays.asList(true, false))),
                        "c", ImmutableMap.of("d", ImmutableMap.of()),
                        "e", Arrays.asList()));
    }

    @Test
    void testEmptyArrayElements()
    {
        assertParsed("[ ]", Arrays.asList());
        assertParsed("[,]", Arrays.asList(null, null));
        assertParsed("[1,]", Arrays.asList(1, null));
        assertParsed("[,1]", Arrays.asList(null, 1));
        assertParsed("[1, ,77]", Arrays.asList(1, null, 77));
        assertParsed("[1,2,,,,3,,,]", Arrays.asList(1, 2, null, null, null, 3, null, null, null));
        assertParsed("[ 1, 2, null, 4, undefined, 6, , 8 ]", Arrays.asList(1, 2, null, 4, null, 6, null, 8));
        assertParsed("[[,],{\"a\":[1,]}]", Arrays.asList(Arrays.asList(null, null), ImmutableMap.of("a", Arrays.asList(1, null))));
    }

    @Test
    void testInvalid()
    {
        assertInvalid("", "line 1:0: ");
        assertInvalid("  ", "line 1:2: ");
        assertInvalid("[1 2]", "line 1:3: ");
        assertInvalid("{\"a\" 1}", "line 1:5: ");
        assertInvalid("{a: 1}", "line 1:1: ");
        assertInvalid("{\"a\": 1,}", "line 1:8: ");
        assertInvalid("{\"a\": 1, \"a\": 2}", "line 1:9: Duplicate field name: a");
        assertInvalid("\"abc", "line 1:0: ");
        assertInvalid("\"\\x\"", "line 1:0: ");
        assertInvalid("\"\\u12\"", "line 1:0: ");
        assertInvalid("tru", "line 1:0: ");
        assertInvalid("1 2", "line 1:2: ");
        assertInvalid("-", "line 1:0: ");
        assertInvalid("[1,\n 2 3]", "line 2:3: ");
    }

    @Test
    void testDeepNesting()
    {
        assertThatThrownBy(() -> parseVariant("[".repeat(100_000)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static void assertParsed(String text, Object expected)
    {
        assertThat(parseVariant(text).toObject()).isEqualTo(expected);
    }

    private static void assertInvalid(String text, String message)
    {
        assertThatThrownBy(() -> parseVariant(text))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageStartingWith("Invalid Snowflake VARIANT value at " + message);
    }
}
