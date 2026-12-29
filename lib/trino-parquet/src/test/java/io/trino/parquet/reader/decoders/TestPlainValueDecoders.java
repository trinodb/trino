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
package io.trino.parquet.reader.decoders;

import com.google.common.primitives.Bytes;
import io.airlift.slice.Slices;
import io.trino.parquet.PrimitiveField;
import io.trino.parquet.reader.SimpleSliceInputStream;
import io.trino.parquet.reader.decoders.PlainByteArrayDecoders.BinaryPlainValueDecoder;
import io.trino.parquet.reader.decoders.PlainValueDecoders.Int96TimestampPlainValueDecoder;
import io.trino.parquet.reader.decoders.PlainValueDecoders.IntToBytePlainValueDecoder;
import io.trino.parquet.reader.decoders.PlainValueDecoders.IntToShortPlainValueDecoder;
import io.trino.parquet.reader.decoders.PlainValueDecoders.ShortDecimalFixedLengthByteArrayDecoder;
import io.trino.parquet.reader.flat.BinaryBuffer;
import org.apache.parquet.io.ParquetDecodingException;
import org.junit.jupiter.api.Test;

import java.util.OptionalInt;

import static io.trino.parquet.reader.decoders.AbstractValueDecodersTest.createField;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static java.lang.Math.min;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestPlainValueDecoders
{
    @Test
    void testTruncatedPage()
    {
        assertTruncatedPage(new BinaryPlainValueDecoder(), new BinaryBuffer(4), new byte[] {3, 0, 0, 0, 'a', 'b', 'c'});
        assertTruncatedPage(new IntToShortPlainValueDecoder(), new short[4], new byte[] {1, 0, 0, 0});
        assertTruncatedPage(new IntToBytePlainValueDecoder(), new byte[4], new byte[] {1, 0, 0, 0});
        assertTruncatedPage(new Int96TimestampPlainValueDecoder(), new int[12], new byte[12]);
        for (int width = 1; width <= 16; width++) {
            PrimitiveField field = createField(FIXED_LEN_BYTE_ARRAY, OptionalInt.of(width), createDecimalType(min(2 * width, 18)));
            assertTruncatedPage(new ShortDecimalFixedLengthByteArrayDecoder(field.getDescriptor()), new long[4], new byte[width]);
        }
    }

    private static <T> void assertTruncatedPage(ValueDecoder<T> decoder, T values, byte[] value)
    {
        byte[] page = Bytes.concat(value, value, value, value);
        int truncatedLength = page.length - 1;
        // Zeros, which every decoder accepts as the end of a value, follow the truncated page in the same buffer
        byte[] columnChunk = new byte[page.length + Long.BYTES];
        System.arraycopy(page, 0, columnChunk, 0, truncatedLength);
        decoder.init(new SimpleSliceInputStream(Slices.wrappedBuffer(columnChunk, 0, truncatedLength)));

        assertThatThrownBy(() -> decoder.read(values, 0, 4), "%s with values of %s bytes", decoder.getClass().getSimpleName(), value.length)
                .isInstanceOf(ParquetDecodingException.class)
                .hasMessage("Corrupted Parquet file: values need %s bytes, but the page has only %s bytes left".formatted(page.length, truncatedLength));
    }
}
