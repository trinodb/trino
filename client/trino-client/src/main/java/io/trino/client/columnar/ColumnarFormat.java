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
package io.trino.client.columnar;

/**
 * The layout of the columnar row encoding, shared by the server and the client.
 * <p>
 * Encoded rows are a sequence of batches. All numbers are little-endian, and every buffer starts at a multiple of
 * eight bytes from the start of the encoded rows:
 * <pre>
 * batch  := rowCount:int32 columnCount:int32 vector{columnCount}
 * vector := encoding:int8 flags:int8 reserved:int16 size:int32 [validity] body
 * </pre>
 * The validity bitmap is present when {@link #HAS_VALIDITY} is set. It has one bit per position, lowest bit first,
 * and a set bit means the value is not null. The values of null positions are unspecified.
 * <p>
 * The encoding describes only the bytes. What they mean follows from the type of the column: {@link #INT64} holds
 * the unscaled value of a short decimal and the epoch microseconds of a timestamp. The buffers of the fixed width,
 * {@link #BYTES}, {@link #ARRAY}, {@link #MAP} and {@link #ROW} vectors have the same layout as in Apache Arrow.
 */
public final class ColumnarFormat
{
    public static final String COLUMNAR = "columnar";

    public static final int ALIGNMENT = 8;

    public static final byte HAS_VALIDITY = 1;

    /**
     * One bit per position, lowest bit first.
     */
    public static final byte BITS = 1;
    public static final byte INT8 = 2;
    public static final byte INT16 = 3;
    public static final byte INT32 = 4;
    public static final byte INT64 = 5;
    public static final byte FLOAT32 = 6;
    public static final byte FLOAT64 = 7;
    /**
     * Two's complement, low eight bytes first.
     */
    public static final byte INT128 = 8;
    /**
     * Sixteen opaque bytes per position.
     */
    public static final byte BYTES16 = 9;
    /**
     * {@code positions + 1} int32 offsets, then {@code size} bytes.
     */
    public static final byte BYTES = 10;
    /**
     * {@code positions + 1} int32 offsets, then a vector of {@code size} elements.
     */
    public static final byte ARRAY = 11;
    /**
     * {@code positions + 1} int32 offsets, then a vector of {@code size} keys and a vector of {@code size} values.
     */
    public static final byte MAP = 12;
    /**
     * {@code size} vectors, each with as many positions as the row vector.
     */
    public static final byte ROW = 13;
    /**
     * An int32 index per position, then a vector of {@code size} distinct values. Has no validity.
     */
    public static final byte DICTIONARY = 14;
    /**
     * A vector with one position, whose value every position has. Has no validity.
     */
    public static final byte CONSTANT = 15;
    /**
     * A JSON array of {@code size} bytes, holding every value as the JSON protocol would send it. This carries any
     * type, and any client capability, that has no encoding of its own. Has no validity: the array holds the nulls.
     */
    public static final byte JSON = 16;

    private ColumnarFormat() {}
}
