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

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import io.trino.client.ClientTypeSignature;
import io.trino.client.ClientTypeSignatureParameter;
import io.trino.client.EncodedVariant;
import io.trino.client.JsonDecodingUtils.TypeDecoder;
import io.trino.client.Row;
import io.trino.client.columnar.Vector.ComputedVector;
import io.trino.client.columnar.Vector.ConstantVector;
import io.trino.client.columnar.Vector.DictionaryVector;
import io.trino.client.columnar.Vector.ObjectVector;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.function.IntFunction;

import static com.google.common.base.Verify.verify;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.client.ClientStandardTypes.ARRAY;
import static io.trino.client.ClientStandardTypes.CHAR;
import static io.trino.client.ClientStandardTypes.DATE;
import static io.trino.client.ClientStandardTypes.DECIMAL;
import static io.trino.client.ClientStandardTypes.JSON;
import static io.trino.client.ClientStandardTypes.MAP;
import static io.trino.client.ClientStandardTypes.ROW;
import static io.trino.client.ClientStandardTypes.TIME;
import static io.trino.client.ClientStandardTypes.TIMESTAMP;
import static io.trino.client.ClientStandardTypes.TIMESTAMP_WITH_TIME_ZONE;
import static io.trino.client.ClientStandardTypes.VARBINARY;
import static io.trino.client.ClientStandardTypes.VARCHAR;
import static io.trino.client.ClientStandardTypes.VARIANT;
import static io.trino.client.JsonDecodingUtils.createTypeDecoder;
import static io.trino.client.JsonIterators.createJsonFactory;
import static io.trino.client.columnar.ColumnarInput.getInt;
import static io.trino.client.columnar.ColumnarInput.getLong;
import static io.trino.client.columnar.ColumnarInput.getShort;
import static io.trino.client.columnar.ValueFormatter.formatDecimal;
import static io.trino.client.columnar.ValueFormatter.formatTime;
import static java.lang.Math.floorDiv;
import static java.lang.Math.floorMod;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Collections.unmodifiableList;
import static java.util.Collections.unmodifiableMap;

/**
 * Reads the vectors of one type.
 */
final class VectorReader
{
    private static final JsonFactory JSON_FACTORY = createJsonFactory();
    private static final int HEADER_SIZE = 8;
    private static final int NO_VALIDITY = -1;
    private static final long MICROS_PER_SECOND = 1_000_000;
    private static final long PICOS_PER_MICRO = 1_000_000;
    private static final long MILLIS_PER_SECOND = 1_000;
    private static final long PICOS_PER_MILLI = 1_000_000_000;

    private static final VectorReader BINARY_READER = new VectorReader(new ClientTypeSignature(VARBINARY), true, new ValueFormatter());

    private final String type;
    private final int precision;
    private final int scale;
    private final List<VectorReader> children;
    private final List<Optional<String>> fieldNames;
    private final TypeDecoder jsonDecoder;
    private final ValueFormatter formatter;

    VectorReader(ClientTypeSignature signature, boolean supportsVariantBinary, ValueFormatter formatter)
    {
        this.type = signature.getRawType();
        this.formatter = formatter;
        this.jsonDecoder = createTypeDecoder(signature, supportsVariantBinary);

        List<ClientTypeSignatureParameter> arguments = signature.getArguments();
        this.precision = integerArgument(arguments, 0);
        this.scale = integerArgument(arguments, 1);
        switch (type) {
            case ARRAY:
            case MAP:
                this.children = signature.getArgumentsAsTypeSignatures().stream()
                        .map(child -> new VectorReader(child, supportsVariantBinary, formatter))
                        .collect(toImmutableList());
                this.fieldNames = null;
                break;
            case ROW:
                this.children = arguments.stream()
                        .map(field -> new VectorReader(field.getTypeSignature(), supportsVariantBinary, formatter))
                        .collect(toImmutableList());
                this.fieldNames = arguments.stream()
                        .map(ClientTypeSignatureParameter::getName)
                        .collect(toImmutableList());
                break;
            default:
                this.children = null;
                this.fieldNames = null;
        }
    }

    private static int integerArgument(List<ClientTypeSignatureParameter> arguments, int index)
    {
        if (arguments.size() <= index || arguments.get(index).getKind() != ClientTypeSignatureParameter.ParameterKind.LONG) {
            return 0;
        }
        return arguments.get(index).getLongLiteral().intValue();
    }

    public Vector read(ColumnarInput input, int positions)
    {
        byte[] data = input.data();
        int header = input.skip(HEADER_SIZE);
        byte encoding = data[header];
        boolean hasValidity = (data[header + 1] & ColumnarFormat.HAS_VALIDITY) != 0;
        int size = getInt(data, header + 4);
        int validity = hasValidity ? input.skip((positions + 7) / 8) : NO_VALIDITY;

        switch (encoding) {
            case ColumnarFormat.CONSTANT:
                return new ConstantVector(read(input, 1).get(0));
            case ColumnarFormat.DICTIONARY:
                int[] ids = input.readInts(positions);
                return new DictionaryVector(read(input, size), size, ids);
            case ColumnarFormat.JSON:
                return new ObjectVector(readJson(data, input.skip(size), size, positions));
            case ColumnarFormat.BITS:
                int bits = input.skip((positions + 7) / 8);
                return new ComputedVector(data, validity, position -> (data[bits + (position >> 3)] & (1 << (position & 7))) != 0);
            case ColumnarFormat.INT8:
                int bytes = input.skip(positions);
                return new ComputedVector(data, validity, position -> data[bytes + position]);
            case ColumnarFormat.INT16:
                int shorts = input.skip((long) positions * Short.BYTES);
                return new ComputedVector(data, validity, position -> getShort(data, shorts + position * Short.BYTES));
            case ColumnarFormat.INT32:
                int ints = input.skip((long) positions * Integer.BYTES);
                return type.equals(DATE) ? new DateVector(data, validity, ints, formatter) : new IntVector(data, validity, ints);
            case ColumnarFormat.FLOAT32:
                int floats = input.skip((long) positions * Float.BYTES);
                return new ComputedVector(data, validity, position -> Float.intBitsToFloat(getInt(data, floats + position * Float.BYTES)));
            case ColumnarFormat.INT64:
                return readLongs(data, validity, input.skip((long) positions * Long.BYTES));
            case ColumnarFormat.FLOAT64:
                return new DoubleVector(data, validity, input.skip((long) positions * Double.BYTES));
            case ColumnarFormat.INT128:
                return new LongDecimalVector(data, validity, input.skip((long) positions * 2 * Long.BYTES), scale);
            case ColumnarFormat.BYTES16:
                int uuids = input.skip((long) positions * 2 * Long.BYTES);
                return new ComputedVector(data, validity, position -> new UUID(
                        Long.reverseBytes(getLong(data, uuids + position * 2 * Long.BYTES)),
                        Long.reverseBytes(getLong(data, uuids + position * 2 * Long.BYTES + Long.BYTES))).toString());
            case ColumnarFormat.BYTES:
                int offsets = input.skip((positions + 1L) * Integer.BYTES);
                int values = input.skip(size);
                return isText() ? new StringVector(data, validity, offsets, values) : new BinaryVector(data, validity, offsets, values);
            case ColumnarFormat.ARRAY:
                return readArrays(input, validity, positions, size);
            case ColumnarFormat.MAP:
                return readMaps(input, validity, positions, size);
            case ColumnarFormat.ROW:
                return readRows(input, validity, positions, size);
            default:
                throw new IllegalArgumentException("Unknown encoding " + encoding + " for type " + type);
        }
    }

    private boolean isText()
    {
        return type.equals(VARCHAR) || type.equals(CHAR) || type.equals(JSON);
    }

    private Vector readLongs(byte[] data, int validity, int longs)
    {
        switch (type) {
            case DECIMAL:
                return new ShortDecimalVector(data, validity, longs, scale);
            case TIMESTAMP:
                return new TimestampVector(data, validity, longs, precision, formatter);
            case TIME:
                return new ComputedVector(data, validity, position -> formatTime(precision, getLong(data, longs + position * Long.BYTES)));
            default:
                return new LongVector(data, validity, longs);
        }
    }

    private List<Object> readJson(byte[] data, int offset, int length, int positions)
    {
        List<Object> values = new ArrayList<>(positions); // nulls allowed
        try (JsonParser parser = JSON_FACTORY.createParser(data, offset, length)) {
            verify(parser.nextToken() == JsonToken.START_ARRAY, "Expected start of an array, but got %s", parser.currentToken());
            for (int i = 0; i < positions; i++) {
                values.add(parser.nextToken() == JsonToken.VALUE_NULL ? null : jsonDecoder.decode(parser));
            }
            verify(parser.nextToken() == JsonToken.END_ARRAY, "Expected end of an array, but got %s", parser.currentToken());
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return values;
    }

    private Vector readArrays(ColumnarInput input, int validity, int positions, int size)
    {
        int[] offsets = input.readInts(positions + 1);
        Vector elements = children.get(0).read(input, size);
        return new ComputedVector(input.data(), validity, position -> {
            Object[] values = new Object[offsets[position + 1] - offsets[position]];
            for (int i = 0; i < values.length; i++) {
                values[i] = elements.get(offsets[position] + i);
            }
            return unmodifiableList(Arrays.asList(values));
        });
    }

    private Vector readMaps(ColumnarInput input, int validity, int positions, int size)
    {
        int[] offsets = input.readInts(positions + 1);
        Vector keys = children.get(0).read(input, size);
        Vector values = children.get(1).read(input, size);
        return new ComputedVector(input.data(), validity, position -> {
            Map<Object, Object> map = new HashMap<>();
            for (int i = offsets[position]; i < offsets[position + 1]; i++) {
                map.put(keys.get(i), values.get(i)); // nulls allowed
            }
            return unmodifiableMap(map);
        });
    }

    private Vector readRows(ColumnarInput input, int validity, int positions, int size)
    {
        byte[] data = input.data();
        switch (type) {
            case TIMESTAMP:
                return readLongTimestamps(input, validity, positions);
            case TIMESTAMP_WITH_TIME_ZONE:
                return new ComputedVector(data, validity, readTimestampsWithTimeZone(input, positions, size));
            case VARIANT:
                Vector metadata = readBinary(input, positions);
                Vector value = readBinary(input, positions);
                return new ComputedVector(data, validity, position -> EncodedVariant.fromBytes((byte[]) metadata.get(position), (byte[]) value.get(position)));
        }
        verify(size == children.size(), "Expected %s fields, but got %s", children.size(), size);
        Vector[] fields = new Vector[size];
        for (int i = 0; i < size; i++) {
            fields[i] = children.get(i).read(input, positions);
        }
        return new ComputedVector(data, validity, position -> {
            Row.Builder row = Row.builderWithExpectedSize(fields.length);
            for (int i = 0; i < fields.length; i++) {
                row.addField(fieldNames.get(i), fields[i].get(position));
            }
            return row.build();
        });
    }

    /**
     * Epoch microseconds, and the picoseconds within the microsecond.
     */
    private Vector readLongTimestamps(ColumnarInput input, int validity, int positions)
    {
        byte[] data = input.data();
        int micros = skipFixedWidth(input, ColumnarFormat.INT64, positions, Long.BYTES);
        int picos = skipFixedWidth(input, ColumnarFormat.INT32, positions, Integer.BYTES);
        return new ComputedVector(data, validity, position -> {
            long epochMicros = getLong(data, micros + position * Long.BYTES);
            long picosOfSecond = floorMod(epochMicros, MICROS_PER_SECOND) * PICOS_PER_MICRO + getInt(data, picos + position * Integer.BYTES);
            return formatter.formatTimestamp(precision, floorDiv(epochMicros, MICROS_PER_SECOND), picosOfSecond);
        });
    }

    /**
     * Epoch milliseconds, the offset of the time zone in seconds, the name of the time zone, and above millisecond
     * precision the picoseconds within the millisecond. The offset spares the client from knowing the zone.
     */
    private IntFunction<Object> readTimestampsWithTimeZone(ColumnarInput input, int positions, int size)
    {
        byte[] data = input.data();
        int millis = skipFixedWidth(input, ColumnarFormat.INT64, positions, Long.BYTES);
        int zoneOffsets = skipFixedWidth(input, ColumnarFormat.INT32, positions, Integer.BYTES);
        Vector zones = readBinary(input, positions);
        int picos = size > 3 ? skipFixedWidth(input, ColumnarFormat.INT32, positions, Integer.BYTES) : -1;
        return position -> {
            long epochMillis = getLong(data, millis + position * Long.BYTES);
            long picosOfSecond = floorMod(epochMillis, MILLIS_PER_SECOND) * PICOS_PER_MILLI;
            if (picos >= 0) {
                picosOfSecond += getInt(data, picos + position * Integer.BYTES);
            }
            long localSecond = floorDiv(epochMillis, MILLIS_PER_SECOND) + getInt(data, zoneOffsets + position * Integer.BYTES);
            return formatter.formatTimestampWithTimeZone(precision, localSecond, picosOfSecond, (byte[]) zones.get(position));
        };
    }

    /**
     * Skips the part of a type that the format splits into several vectors, and returns where its values start.
     */
    private static int skipFixedWidth(ColumnarInput input, byte expectedEncoding, int positions, int width)
    {
        int header = input.skip(HEADER_SIZE);
        byte encoding = input.data()[header];
        verify(encoding == expectedEncoding && input.data()[header + 1] == 0, "Expected encoding %s, but got %s", expectedEncoding, encoding);
        return input.skip((long) positions * width);
    }

    private static Vector readBinary(ColumnarInput input, int positions)
    {
        return BINARY_READER.read(input, positions);
    }

    private static final class IntVector
            extends Vector
    {
        private final int values;

        private IntVector(byte[] data, int validity, int values)
        {
            super(data, validity);
            this.values = values;
        }

        @Override
        protected Object value(int position)
        {
            return getInt(data, values + position * Integer.BYTES);
        }

        @Override
        public void copyTo(Object[][] rows, int rowCount, int column, int start)
        {
            for (int i = 0; i < rowCount; i++) {
                rows[i][column] = isNull(start + i) ? null : value(start + i);
            }
        }
    }

    private static final class LongVector
            extends Vector
    {
        private final int values;

        private LongVector(byte[] data, int validity, int values)
        {
            super(data, validity);
            this.values = values;
        }

        @Override
        protected Object value(int position)
        {
            return getLong(data, values + position * Long.BYTES);
        }

        @Override
        public void copyTo(Object[][] rows, int rowCount, int column, int start)
        {
            for (int i = 0; i < rowCount; i++) {
                rows[i][column] = isNull(start + i) ? null : value(start + i);
            }
        }
    }

    private static final class DoubleVector
            extends Vector
    {
        private final int values;

        private DoubleVector(byte[] data, int validity, int values)
        {
            super(data, validity);
            this.values = values;
        }

        @Override
        protected Object value(int position)
        {
            return Double.longBitsToDouble(getLong(data, values + position * Double.BYTES));
        }

        @Override
        public void copyTo(Object[][] rows, int rowCount, int column, int start)
        {
            for (int i = 0; i < rowCount; i++) {
                rows[i][column] = isNull(start + i) ? null : value(start + i);
            }
        }
    }

    private static final class DateVector
            extends Vector
    {
        private final int values;
        private final ValueFormatter formatter;

        private DateVector(byte[] data, int validity, int values, ValueFormatter formatter)
        {
            super(data, validity);
            this.values = values;
            this.formatter = formatter;
        }

        @Override
        protected Object value(int position)
        {
            return formatter.formatDate(getInt(data, values + position * Integer.BYTES));
        }

        @Override
        public void copyTo(Object[][] rows, int rowCount, int column, int start)
        {
            for (int i = 0; i < rowCount; i++) {
                rows[i][column] = isNull(start + i) ? null : value(start + i);
            }
        }
    }

    private static final class TimestampVector
            extends Vector
    {
        private final int values;
        private final int precision;
        private final ValueFormatter formatter;

        private TimestampVector(byte[] data, int validity, int values, int precision, ValueFormatter formatter)
        {
            super(data, validity);
            this.values = values;
            this.precision = precision;
            this.formatter = formatter;
        }

        @Override
        protected Object value(int position)
        {
            long epochMicros = getLong(data, values + position * Long.BYTES);
            return formatter.formatTimestamp(precision, floorDiv(epochMicros, MICROS_PER_SECOND), floorMod(epochMicros, MICROS_PER_SECOND) * PICOS_PER_MICRO);
        }

        @Override
        public void copyTo(Object[][] rows, int rowCount, int column, int start)
        {
            for (int i = 0; i < rowCount; i++) {
                rows[i][column] = isNull(start + i) ? null : value(start + i);
            }
        }
    }

    private static final class ShortDecimalVector
            extends Vector
    {
        private final int values;
        private final int scale;

        private ShortDecimalVector(byte[] data, int validity, int values, int scale)
        {
            super(data, validity);
            this.values = values;
            this.scale = scale;
        }

        @Override
        protected Object value(int position)
        {
            return formatDecimal(getLong(data, values + position * Long.BYTES), scale);
        }

        @Override
        public void copyTo(Object[][] rows, int rowCount, int column, int start)
        {
            for (int i = 0; i < rowCount; i++) {
                rows[i][column] = isNull(start + i) ? null : value(start + i);
            }
        }
    }

    private static final class LongDecimalVector
            extends Vector
    {
        private final int values;
        private final int scale;

        private LongDecimalVector(byte[] data, int validity, int values, int scale)
        {
            super(data, validity);
            this.values = values;
            this.scale = scale;
        }

        @Override
        protected Object value(int position)
        {
            int offset = values + position * 2 * Long.BYTES;
            return formatDecimal(getLong(data, offset + Long.BYTES), getLong(data, offset), scale);
        }

        @Override
        public void copyTo(Object[][] rows, int rowCount, int column, int start)
        {
            for (int i = 0; i < rowCount; i++) {
                rows[i][column] = isNull(start + i) ? null : value(start + i);
            }
        }
    }

    private static final class StringVector
            extends Vector
    {
        private final int offsets;
        private final int bytes;

        private StringVector(byte[] data, int validity, int offsets, int bytes)
        {
            super(data, validity);
            this.offsets = offsets;
            this.bytes = bytes;
        }

        @Override
        protected Object value(int position)
        {
            int start = getInt(data, offsets + position * Integer.BYTES);
            int end = getInt(data, offsets + (position + 1) * Integer.BYTES);
            return new String(data, bytes + start, end - start, UTF_8);
        }

        @Override
        public void copyTo(Object[][] rows, int rowCount, int column, int start)
        {
            for (int i = 0; i < rowCount; i++) {
                rows[i][column] = isNull(start + i) ? null : value(start + i);
            }
        }
    }

    private static final class BinaryVector
            extends Vector
    {
        private final int offsets;
        private final int bytes;

        private BinaryVector(byte[] data, int validity, int offsets, int bytes)
        {
            super(data, validity);
            this.offsets = offsets;
            this.bytes = bytes;
        }

        @Override
        protected Object value(int position)
        {
            int start = getInt(data, offsets + position * Integer.BYTES);
            int end = getInt(data, offsets + (position + 1) * Integer.BYTES);
            return Arrays.copyOfRange(data, bytes + start, bytes + end);
        }
    }
}
