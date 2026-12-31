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
package io.trino.parquet.spark;

import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.Test;

import java.time.ZoneOffset;

import static java.time.ZoneOffset.UTC;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestVariant
{
    @Test
    void testVariantToJson()
    {
        assertVariantToJson(new byte[] {2, 1, 0, 0, 2, 12, 1}, new byte[] {1, 1, 0, 3, 99, 111, 108}, "{\"col\":1}");
        assertVariantToJson(new byte[] {2, 1, 0, 0, 2, 12, 2}, new byte[] {1, 1, 0, 5, 97, 114, 114, 97, 121}, "{\"array\":2}");
        assertVariantToJson(new byte[] {2, 1, 0, 0, 2, 12, 3}, new byte[] {1, 1, 0, 3, 109, 97, 112}, "{\"map\":3}");
        assertVariantToJson(new byte[] {2, 1, 0, 0, 2, 12, 4}, new byte[] {1, 1, 0, 6, 115, 116, 114, 117, 99, 116}, "{\"struct\":4}");

        assertVariantToJson(new byte[] {12, 1}, new byte[] {1, 0, 0}, "1");
        assertVariantToJson(new byte[] {12, 2}, new byte[] {1, 0, 0}, "2");
        assertVariantToJson(new byte[] {12, 3}, new byte[] {1, 0, 0}, "3");
        assertVariantToJson(new byte[] {12, 4}, new byte[] {1, 0, 0}, "4");
    }

    @Test
    void testVariantToJsonAllTypes()
    {
        assertVariantToJson(new byte[] {4}, new byte[] {1, 0, 0}, "true");
        assertVariantToJson(new byte[] {8}, new byte[] {1, 0, 0}, "false");
        assertVariantToJson(new byte[] {12, 1}, new byte[] {1, 0, 0}, "1");
        assertVariantToJson(new byte[] {16, 2, 1}, new byte[] {1, 0, 0}, "258");
        assertVariantToJson(new byte[] {20, 1, 0, 1, 0}, new byte[] {1, 0, 0}, "65537");
        assertVariantToJson(new byte[] {24, 0, 0, 0, 0, 1, 0, 0, 0}, new byte[] {1, 0, 0}, "4294967296");
        assertVariantToJson(new byte[] {56, -51, -52, 76, 62}, new byte[] {1, 0, 0}, "0.2");
        assertVariantToJson(new byte[] {28, 51, 51, 51, 51, 51, 51, -45, 63}, new byte[] {1, 0, 0}, "0.3");
        assertVariantToJson(new byte[] {32, 1, 4, 0, 0, 0}, new byte[] {1, 0, 0}, "0.4");
        assertVariantToJson(new byte[] {36, 2, 57, 48, 0, 0, 0, 0, 0, 0}, new byte[] {1, 0, 0}, "123.45");
        assertVariantToJson(new byte[] {40, 3, 57, 48, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0}, new byte[] {1, 0, 0}, "12.345");
        assertVariantToJson(new byte[] {37, 116, 101, 115, 116, 32, 100, 97, 116, 97}, new byte[] {1, 0, 0}, "\"test data\"");
        assertVariantToJson(new byte[] {64, 3, 0, 0, 0, 97, 98, 99}, new byte[] {1, 0, 0}, "\"abc\"");
        assertVariantToJson(new byte[] {60, 3, 0, 0, 0, 101, 104, 63}, new byte[] {1, 0, 0}, "\"ZWg/\"");
        assertVariantToJson(new byte[] {44, -27, 72, 0, 0}, new byte[] {1, 0, 0}, "\"2021-02-03\"");
        assertVariantToJson(new byte[] {48, -88, -34, 22, -20, 19, -116, 3, 0}, new byte[] {1, 0, 0}, "\"2001-08-22 01:02:03.321+00:00\"");
        assertVariantToJson(new byte[] {52, 64, -34, -104, 21, -22, -73, 5, 0}, new byte[] {1, 0, 0}, "\"2021-01-02 12:34:56.123456\"");
        assertVariantToJson(new byte[] {3, 1, 0, 2, 12, 1}, new byte[] {1, 0, 0}, "[1]");
        assertVariantToJson(new byte[] {3, 0, 0}, new byte[] {1, 0, 0}, "[]");
        assertVariantToJson(new byte[] {2, 0, 0}, new byte[] {1, 0, 0}, "{}");
        assertVariantToJson(new byte[] {2, 2, 0, 1, 0, 2, 4, 12, 1, 12, 2}, new byte[] {1, 2, 0, 4, 8, 107, 101, 121, 49, 107, 101, 121, 50}, "{\"key1\":1,\"key2\":2}");
        assertVariantToJson(new byte[] {2, 1, 0, 0, 2, 12, 1}, new byte[] {1, 1, 0, 1, 120}, "{\"x\":1}");
    }

    @Test
    void testVariantToJsonTimestamp()
    {
        assertThat(new Variant(new byte[] {48, -88, -34, 22, -20, 19, -116, 3, 0}, new byte[] {1, 0, 0}).toJson(ZoneOffset.ofHours(-18)))
                .isEqualTo("\"2001-08-21 07:02:03.321-18:00\"");
        assertThat(new Variant(new byte[] {48, -88, -34, 22, -20, 19, -116, 3, 0}, new byte[] {1, 0, 0}).toJson(ZoneOffset.ofHours(-1)))
                .isEqualTo("\"2001-08-22 00:02:03.321-01:00\"");
        assertThat(new Variant(new byte[] {48, -88, -34, 22, -20, 19, -116, 3, 0}, new byte[] {1, 0, 0}).toJson(UTC))
                .isEqualTo("\"2001-08-22 01:02:03.321+00:00\"");
        assertThat(new Variant(new byte[] {48, -88, -34, 22, -20, 19, -116, 3, 0}, new byte[] {1, 0, 0}).toJson(ZoneOffset.ofHours(1)))
                .isEqualTo("\"2001-08-22 02:02:03.321+01:00\"");
        assertThat(new Variant(new byte[] {48, -88, -34, 22, -20, 19, -116, 3, 0}, new byte[] {1, 0, 0}).toJson(ZoneOffset.ofHours(18)))
                .isEqualTo("\"2001-08-22 19:02:03.321+18:00\"");
    }

    @Test
    void testVariantToJsonNullValue()
    {
        assertVariantToJson(new byte[] {2, 1, 0, 0, 1, 0}, new byte[] {1, 1, 0, 3, 99, 111, 108}, "{\"col\":null}");
        assertVariantToJson(new byte[] {2, 1, 0, 0, 1, 0}, new byte[] {1, 1, 0, 5, 97, 114, 114, 97, 121}, "{\"array\":null}");
        assertVariantToJson(new byte[] {2, 1, 0, 0, 1, 0}, new byte[] {1, 1, 0, 3, 109, 97, 112}, "{\"map\":null}");
        assertVariantToJson(new byte[] {2, 1, 0, 0, 1, 0}, new byte[] {1, 1, 0, 6, 115, 116, 114, 117, 99, 116}, "{\"struct\":null}");
    }

    @Test
    void testVariantToJsonNestedObjectWithValuesOutOfOrder()
    {
        // The fields are listed in key order, but the value of "b" is stored before the value of "a"
        assertVariantToJson(
                new byte[] {2, 2, 0, 1, 7, 0, 16, 2, 1, 2, 0, 2, 12, 3, 3, 2, 0, 2, 4, 12, 1, 12, 2},
                new byte[] {1, 3, 0, 1, 2, 3, 97, 98, 99},
                "{\"a\":[1,2],\"b\":{\"c\":3}}");
    }

    @Test
    void testVariantToJsonCorruptArray()
    {
        byte[] metadata = {1, 0, 0};
        // elements share one value
        assertMalformedVariant(new byte[] {3, 2, 0, 0, 1, 0}, metadata, "array element 0 has offsets 0 to 0, values size 1");
        // the first element is larger than its slot
        assertMalformedVariant(new byte[] {3, 2, 0, 1, 3, 12, 1, 0}, metadata, "array element 0 of size 2 exceeds its slot of 1 bytes");
        // the values size exceeds the value
        assertMalformedVariant(new byte[] {3, 1, 0, 5, 0}, metadata, "array values end 9 exceeds value length 5");
        // the values size wraps the int end of an empty array
        assertMalformedVariant(new byte[] {15, 0, -1, -1, -1, 127}, metadata, "array values end 2147483653 exceeds value length 6");
        // the element count overflows the header size computation
        assertMalformedVariant(new byte[] {31, -1, -1, -1, 63, 0, 0, 0, 0, 0, 0, 0, 0}, metadata, "array header end 4294967301 exceeds value length 13");
    }

    @Test
    void testVariantToJsonCorruptObject()
    {
        // fields share one value
        assertMalformedVariant(new byte[] {2, 2, 0, 1, 0, 0, 1, 0}, new byte[] {1, 2, 0, 1, 2, 97, 98}, "object field 1 of size 1 exceeds the remaining values size 0");
        // the field offset is at the end of the values
        assertMalformedVariant(new byte[] {2, 1, 0, 1, 1, 0, 0}, new byte[] {1, 1, 0, 1, 97}, "object field offset 1 is not before values size 1");
        // the field is larger than the values
        assertMalformedVariant(new byte[] {2, 1, 0, 0, 1, 12, 1}, new byte[] {1, 1, 0, 1, 97}, "object field at offset 0 of size 2 exceeds values size 1");
        // the field count overflows the header size computation
        assertMalformedVariant(new byte[] {126, -1, -1, -1, 63, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0}, new byte[] {1, 1, 0, 1, 97}, "object header end 8589934593 exceeds value length 21");
        // the metadata dictionary size overflows the key position computation
        assertMalformedVariant(new byte[] {2, 1, 0, 0, 1, 0}, new byte[] {-63, 0, 0, 0, 64, 0, 0, 0, 0, 3, 0, 0, 0, 0, 0, 0, 0}, "metadata header end 4294967305 exceeds metadata length 17");
        // the metadata key ends past the metadata
        assertMalformedVariant(new byte[] {2, 1, 0, 0, 1, 0}, new byte[] {1, 1, 0, 5, 97}, "metadata key 0 end 9 exceeds metadata length 5");
    }

    @Test
    void testVariantToJsonTruncatedValue()
    {
        // a decimal header without its scale and digits
        assertMalformedVariant(new byte[] {32}, new byte[] {1, 0, 0}, "value at 0 of size 6 exceeds value length 1");
        // a time without its eight bytes
        assertMalformedVariant(new byte[] {68}, new byte[] {1, 0, 0}, "value at 0 of size 9 exceeds value length 1");
        // a long string whose length does not fit in the value
        assertMalformedVariant(new byte[] {64, -1, -1, -1, 127}, new byte[] {1, 0, 0}, "value at 0 of size 2147483652 exceeds value length 5");
    }

    private static void assertVariantToJson(byte[] value, byte[] metadata, @Language("JSON") String expectedJson)
    {
        assertThat(new Variant(value, metadata).toJson(UTC))
                .isEqualTo(expectedJson);
    }

    private static void assertMalformedVariant(byte[] value, byte[] metadata, String expectedMessage)
    {
        assertThatThrownBy(() -> new Variant(value, metadata).toJson(UTC))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Malformed variant: " + expectedMessage);
    }
}
