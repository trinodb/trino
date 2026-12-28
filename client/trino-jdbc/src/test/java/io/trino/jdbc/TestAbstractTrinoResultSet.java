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

import io.trino.client.ClientTypeSignature;
import io.trino.client.EncodedVariant;
import org.junit.jupiter.api.Test;

import java.sql.SQLException;
import java.util.List;
import java.util.Map;

import static io.trino.jdbc.AbstractTrinoResultSet.DEFAULT_OBJECT_REPRESENTATION;
import static io.trino.jdbc.AbstractTrinoResultSet.TYPE_CONVERSIONS;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Fail.fail;

public class TestAbstractTrinoResultSet
{
    @Test
    public void testRepresentationImplemented()
    {
        DEFAULT_OBJECT_REPRESENTATION.forEach((sourceRawType, target) -> {
            if (target == Object.class) {
                return;
            }
            if (!TYPE_CONVERSIONS.hasConversion(sourceRawType, target)) {
                fail(String.format("No conversion registered from %s to %s", sourceRawType, target));
            }
        });
    }

    @Test
    public void testMalformedVariantFromServer()
    {
        ClientTypeSignature variantType = new ClientTypeSignature("variant");

        // metadata with an unsupported version is rejected when the value is decoded
        EncodedVariant badMetadata = EncodedVariant.fromBytes(new byte[] {2, 0, 0}, new byte[] {0});
        assertThatThrownBy(() -> TYPE_CONVERSIONS.convert(variantType, badMetadata, Variant.class))
                .isInstanceOf(SQLException.class)
                .hasMessage("Invalid VARIANT value from server")
                .hasRootCauseInstanceOf(IllegalArgumentException.class)
                .hasRootCauseMessage("Unsupported metadata version: 2");

        // an array whose first element ends past the values size is rejected when the element is converted
        EncodedVariant badElement = EncodedVariant.fromBytes(new byte[0], new byte[] {0x03, 0x02, 0x00, 0x03, 0x02, 0x00, 0x00});
        for (Class<?> target : new Class<?>[] {Object.class, String.class, List.class}) {
            assertThatThrownBy(() -> TYPE_CONVERSIONS.convert(variantType, badElement, target))
                    .isInstanceOf(SQLException.class)
                    .hasMessage("Invalid VARIANT value from server")
                    .hasRootCauseInstanceOf(IllegalArgumentException.class)
                    .hasRootCauseMessage("Invalid array element end 3: exceeds values size 2");
        }

        // an object whose fields "a" and "b" share one INT8 is rejected when the fields are converted
        EncodedVariant badField = EncodedVariant.fromBytes(new byte[] {0x01, 0x02, 0x00, 0x01, 0x02, 'a', 'b'}, new byte[] {0x02, 0x02, 0x00, 0x01, 0x00, 0x00, 0x02, 0x0C, 0x07});
        for (Class<?> target : new Class<?>[] {Object.class, String.class, Map.class}) {
            assertThatThrownBy(() -> TYPE_CONVERSIONS.convert(variantType, badField, target))
                    .isInstanceOf(SQLException.class)
                    .hasMessage("Invalid VARIANT value from server")
                    .hasRootCauseInstanceOf(IllegalArgumentException.class)
                    .hasRootCauseMessage("Invalid object field size 2: exceeds remaining values size 0");
        }
    }

    @Test
    public void testVariantTooDeeplyNestedForJson()
    {
        ClientTypeSignature variantType = new ClientTypeSignature("variant");

        // 1,001 nested single-element arrays around a NULL, each with 2-byte offsets
        byte[] value = {0x00};
        for (int i = 0; i < 1_001; i++) {
            byte[] array = new byte[value.length + 6];
            array[0] = 0x07;
            array[1] = 1;
            array[4] = (byte) value.length;
            array[5] = (byte) (value.length >>> 8);
            System.arraycopy(value, 0, array, 6, value.length);
            value = array;
        }
        EncodedVariant deep = EncodedVariant.fromBytes(new byte[0], value);

        // a deeply nested value that can't be rendered as JSON
        assertThatThrownBy(() -> TYPE_CONVERSIONS.convert(variantType, deep, String.class))
                .isInstanceOf(SQLException.class)
                .hasMessage("Invalid VARIANT value from server")
                .cause()
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("VARIANT nesting depth exceeds 1000");
    }
}
