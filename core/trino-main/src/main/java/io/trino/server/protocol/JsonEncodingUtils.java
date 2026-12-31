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
package io.trino.server.protocol;

import io.airlift.slice.DynamicSliceOutput;
import io.airlift.slice.Slice;
import io.trino.Session;
import io.trino.client.ClientCapabilities;
import io.trino.json.JsonBlock;
import io.trino.json.JsonItemEncoding;
import io.trino.json.JsonItems;
import io.trino.spi.Page;
import io.trino.spi.TrinoException;
import io.trino.spi.block.ArrayBlock;
import io.trino.spi.block.BitArrayBlock;
import io.trino.spi.block.Block;
import io.trino.spi.block.ByteArrayBlock;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.Fixed12Block;
import io.trino.spi.block.Int128ArrayBlock;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.MapBlock;
import io.trino.spi.block.RowBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ShortArrayBlock;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.BooleanType;
import io.trino.spi.type.CharType;
import io.trino.spi.type.DateType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.DoubleType;
import io.trino.spi.type.IntegerType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RealType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.SmallintType;
import io.trino.spi.type.SqlNumber;
import io.trino.spi.type.SqlVarbinary;
import io.trino.spi.type.TimeType;
import io.trino.spi.type.TimeWithTimeZoneType;
import io.trino.spi.type.TimeZoneKey;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.TimestampWithTimeZoneType;
import io.trino.spi.type.TinyintType;
import io.trino.spi.type.Type;
import io.trino.spi.type.UuidType;
import io.trino.spi.type.VarbinaryType;
import io.trino.spi.type.VarcharType;
import io.trino.spi.type.VariantType;
import io.trino.spi.variant.Variant;
import io.trino.type.IntervalDayTimeType;
import io.trino.type.JsonType;
import io.trino.type.SqlIntervalDayTime;
import io.trino.type.SqlIntervalYearMonth;
import io.trino.util.variant.VariantUtil;
import tools.jackson.core.JsonGenerator;
import tools.jackson.core.ObjectWriteContext;
import tools.jackson.core.SerializableString;
import tools.jackson.core.StreamWriteConstraints;
import tools.jackson.core.io.SerializedString;
import tools.jackson.core.json.JsonFactory;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.time.ZoneId;
import java.time.zone.ZoneOffsetTransition;
import java.time.zone.ZoneRules;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;

import static com.google.common.base.Verify.verify;
import static io.airlift.slice.SliceUtf8.countCodePoints;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.StandardErrorCode.SERIALIZATION_ERROR;
import static io.trino.spi.type.DateTimeEncoding.unpackMillisUtc;
import static io.trino.spi.type.DateTimeEncoding.unpackOffsetMinutes;
import static io.trino.spi.type.DateTimeEncoding.unpackTimeNanos;
import static io.trino.spi.type.DateTimeEncoding.unpackZoneKey;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.TimestampType.MAX_PRECISION;
import static io.trino.spi.type.Timestamps.MICROSECONDS_PER_SECOND;
import static io.trino.spi.type.Timestamps.MILLISECONDS_PER_SECOND;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_DAY;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_MICROSECOND;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_MILLISECOND;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_NANOSECOND;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_SECOND;
import static io.trino.spi.type.Timestamps.SECONDS_PER_DAY;
import static io.trino.spi.type.Timestamps.round;
import static io.trino.spi.type.VariantType.VARIANT;
import static java.lang.Double.longBitsToDouble;
import static java.lang.Float.intBitsToFloat;
import static java.lang.Long.reverseBytes;
import static java.lang.Math.floorDiv;
import static java.lang.Math.floorMod;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;
import static java.util.stream.Collectors.joining;

public final class JsonEncodingUtils
{
    private JsonEncodingUtils() {}

    private static final boolean VALIDATE_VALUES = JsonEncodingUtils.class.desiredAssertionStatus();

    private static final byte[] EMPTY_BYTES = new byte[0];
    private static final RawUtf8SerializableString NULL_RAW_VALUE = new RawUtf8SerializableString("null".getBytes(UTF_8));
    private static final SerializedString VARIANT_METADATA_NAME = new SerializedString("metadata");
    private static final SerializedString VARIANT_VALUE_NAME = new SerializedString("value");
    private static final byte[] MIN_INT128_MAGNITUDE = "170141183460469231731687303715884105728".getBytes(UTF_8);
    private static final int DECIMAL_BUFFER_END = 48;
    private static final int MIN_CACHE_REUSE_FACTOR = 4;

    private static final long[] POWERS_OF_TEN = {
            1L,
            10L,
            100L,
            1_000L,
            10_000L,
            100_000L,
            1_000_000L,
            10_000_000L,
            100_000_000L,
            1_000_000_000L,
            10_000_000_000L,
            100_000_000_000L,
            1_000_000_000_000L,
    };

    private static final byte[] TWO_DIGITS = new byte[200];
    private static final byte[] HEX_PAIRS = new byte[512];

    static {
        for (int i = 0; i < 100; i++) {
            TWO_DIGITS[i * 2] = (byte) ('0' + (i / 10));
            TWO_DIGITS[i * 2 + 1] = (byte) ('0' + (i % 10));
        }
        byte[] hex = "0123456789abcdef".getBytes(UTF_8);
        for (int i = 0; i < 256; i++) {
            HEX_PAIRS[i * 2] = hex[(i >>> 4) & 0xF];
            HEX_PAIRS[i * 2 + 1] = hex[i & 0xF];
        }
    }

    private static final JsonFactory TYPED_JSON_FACTORY = JsonFactory.builder()
            .streamWriteConstraints(StreamWriteConstraints.builder()
                    .maxNestingDepth(JsonItems.MAX_NESTING_DEPTH)
                    .build())
            .build();

    // Immutable per-zone metadata (ZoneRules and UTF-8 zone ID bytes) cached across all threads.
    private static final ConcurrentHashMap<TimeZoneKey, ZoneInfo> ZONE_INFO_CACHE = new ConcurrentHashMap<>();

    private static final BigintEncoder BIGINT_ENCODER = new BigintEncoder();
    private static final BooleanEncoder BOOLEAN_ENCODER = new BooleanEncoder();
    private static final IntegerEncoder INTEGER_ENCODER = new IntegerEncoder();
    private static final SmallintEncoder SMALLINT_ENCODER = new SmallintEncoder();
    private static final DoubleEncoder DOUBLE_ENCODER = new DoubleEncoder();
    private static final RealEncoder REAL_ENCODER = new RealEncoder();
    private static final TinyintEncoder TINYINT_ENCODER = new TinyintEncoder();
    private static final VarcharEncoder VARCHAR_ENCODER = new VarcharEncoder();
    private static final VarbinaryEncoder VARBINARY_ENCODER = new VarbinaryEncoder();
    private static final JsonEncoder JSON_ENCODER = new JsonEncoder();
    private static final DateEncoder DATE_ENCODER = new DateEncoder();
    private static final UuidEncoder UUID_ENCODER = new UuidEncoder();

    private static final ColumnWriter NULL_COLUMN_WRITER = (generator, _, _) -> generator.writeNull();

    public static TypeEncoder[] createTypeEncoders(Session session, List<Type> types)
    {
        verify(!types.isEmpty(), "Columns must not be empty");

        Set<String> clientCapabilities = session.getClientCapabilities();
        boolean supportsParametricDateTime = clientCapabilities.contains(ClientCapabilities.PARAMETRIC_DATETIME.toString());
        boolean supportsParametricInterval = clientCapabilities.contains(ClientCapabilities.PARAMETRIC_INTERVAL.toString());
        boolean supportsVariant = clientCapabilities.contains(ClientCapabilities.VARIANT.toString());
        boolean supportsVariantBinary = clientCapabilities.contains(ClientCapabilities.VARIANT_BINARY.toString());

        return types.stream()
                .map(type -> createTypeEncoder(type, supportsParametricDateTime, supportsParametricInterval, supportsVariant, supportsVariantBinary))
                .toArray(TypeEncoder[]::new);
    }

    public static TypeEncoder createTypeEncoder(Type type, boolean supportsParametricDateTime, boolean supportsParametricInterval, boolean supportsVariant, boolean supportsVariantBinary)
    {
        return switch (type) {
            case BigintType _ -> BIGINT_ENCODER;
            case BooleanType _ -> BOOLEAN_ENCODER;
            case IntegerType _ -> INTEGER_ENCODER;
            case SmallintType _ -> SMALLINT_ENCODER;
            case DoubleType _ -> DOUBLE_ENCODER;
            case RealType _ -> REAL_ENCODER;
            case TinyintType _ -> TINYINT_ENCODER;
            case VarcharType _ -> VARCHAR_ENCODER;
            case VarbinaryType _ -> VARBINARY_ENCODER;
            case JsonType _ -> JSON_ENCODER;
            case UuidType _ -> UUID_ENCODER;
            case CharType charType -> new CharEncoder(charType.getLength());
            case VariantType _ -> new VariantEncoder(supportsVariant, supportsVariantBinary);
            case DecimalType decimalType -> decimalType.isShort() ? new ShortDecimalEncoder(decimalType) : new LongDecimalEncoder(decimalType);
            case DateType _ -> DATE_ENCODER;
            case TimeType timeType -> new TimeEncoder(timeType, supportsParametricDateTime);
            case TimeWithTimeZoneType timeType -> new TimeWithTimeZoneEncoder(timeType, supportsParametricDateTime);
            case TimestampType timestampType -> new TimestampEncoder(timestampType, supportsParametricDateTime);
            case TimestampWithTimeZoneType timestampType -> new TimestampWithTimeZoneEncoder(timestampType, supportsParametricDateTime);
            case ArrayType arrayType -> new ArrayEncoder(createTypeEncoder(arrayType.getElementType(), supportsParametricDateTime, supportsParametricInterval, supportsVariant, supportsVariantBinary));
            case MapType mapType -> new MapEncoder(mapType, supportsParametricInterval, createTypeEncoder(mapType.getValueType(), supportsParametricDateTime, supportsParametricInterval, supportsVariant, supportsVariantBinary));
            case RowType rowType -> new RowEncoder(rowType.getFieldTypes()
                    .stream()
                    .map(elementType -> createTypeEncoder(elementType, supportsParametricDateTime, supportsParametricInterval, supportsVariant, supportsVariantBinary))
                    .toArray(TypeEncoder[]::new));
            case Type _ -> new TypeObjectValueEncoder(type, supportsParametricInterval);
        };
    }

    public static void writePagesToJsonGenerator(Consumer<TrinoException> throwableConsumer, JsonGenerator generator, TypeEncoder[] typeEncoders, int[] sourcePageChannels, List<Page> pages)
    {
        verify(typeEncoders.length == sourcePageChannels.length, "Source page channels and type encoders must have the same length");
        int columnCount = typeEncoders.length;
        ColumnWriter[] columnWriters = new ColumnWriter[columnCount];
        EncodingScratch scratch = new EncodingScratch(columnCount);
        try {
            generator.writeStartArray();

            for (Page page : pages) {
                int positionCount = page.getPositionCount();
                if (positionCount == 0) {
                    continue;
                }
                for (int column = 0; column < columnCount; column++) {
                    columnWriters[column] = prepareColumnWriter(typeEncoders[column], page.getBlock(sourcePageChannels[column]), positionCount);
                }
                for (int position = 0; position < positionCount; position++) {
                    generator.writeStartArray();
                    for (int column = 0; column < columnCount; column++) {
                        scratch.selectColumn(column);
                        columnWriters[column].write(generator, position, scratch);
                    }
                    generator.writeEndArray();
                }
            }
            generator.writeEndArray();
            generator.flush(); // final flush to have the data written to the output stream
        }
        catch (TrinoException e) {
            throwableConsumer.accept(e);
        }
        catch (Exception e) {
            throwableConsumer.accept(new TrinoException(SERIALIZATION_ERROR, "Could not serialize data to JSON", e));
        }
    }

    private static ColumnWriter prepareColumnWriter(TypeEncoder encoder, Block block, int positionCount)
    {
        return switch (block) {
            case RunLengthEncodedBlock rleBlock -> {
                ValueBlock valueBlock = rleBlock.getValue();
                if (valueBlock.isNull(0)) {
                    yield NULL_COLUMN_WRITER;
                }
                if (encoder.shouldCacheDictionaryValues() && positionCount >= MIN_CACHE_REUSE_FACTOR) {
                    yield new RleColumnWriter(encoder, valueBlock);
                }
                yield (generator, _, scratch) -> encoder.encodeValue(generator, valueBlock, 0, scratch);
            }
            case DictionaryBlock dictionaryBlock -> {
                ValueBlock dictionary = dictionaryBlock.getDictionary();
                int[] rawIds = dictionaryBlock.getRawIds();
                int idsOffset = dictionaryBlock.getRawIdsOffset();
                boolean mayHaveNull = dictionary.mayHaveNull();

                if (encoder.shouldCacheDictionaryValues() && positionCount >= (long) dictionary.getPositionCount() * MIN_CACHE_REUSE_FACTOR) {
                    yield new CachedDictionaryColumnWriter(encoder, dictionary, rawIds, idsOffset, mayHaveNull);
                }

                if (!mayHaveNull) {
                    yield (generator, position, scratch) -> encoder.encodeValue(generator, dictionary, rawIds[idsOffset + position], scratch);
                }
                yield (generator, position, scratch) -> {
                    int dictId = rawIds[idsOffset + position];
                    if (dictionary.isNull(dictId)) {
                        generator.writeNull();
                        return;
                    }
                    encoder.encodeValue(generator, dictionary, dictId, scratch);
                };
            }
            case ValueBlock valueBlock -> {
                if (!valueBlock.mayHaveNull()) {
                    yield (generator, position, scratch) -> encoder.encodeValue(generator, valueBlock, position, scratch);
                }
                yield (generator, position, scratch) -> {
                    if (valueBlock.isNull(position)) {
                        generator.writeNull();
                        return;
                    }
                    encoder.encodeValue(generator, valueBlock, position, scratch);
                };
            }
        };
    }

    private static RawUtf8SerializableString encodeToRawUtf8(
            TypeEncoder encoder,
            ValueBlock valueBlock,
            int valuePosition,
            ObjectWriteContext writeContext,
            EncodingScratch scratch)
            throws IOException
    {
        DynamicSliceOutput rawBuffer = scratch.rawValueBuffer();
        rawBuffer.reset();
        try {
            try (JsonGenerator rawGenerator = writeContext.createGenerator(rawBuffer)) {
                encoder.encodeValue(rawGenerator, valueBlock, valuePosition, scratch);
            }
            return new RawUtf8SerializableString(rawBuffer.slice().getBytes());
        }
        finally {
            rawBuffer.reset();
        }
    }

    @FunctionalInterface
    private interface ColumnWriter
    {
        void write(JsonGenerator generator, int position, EncodingScratch scratch)
                throws IOException;
    }

    private static final class RleColumnWriter
            implements ColumnWriter
    {
        private final TypeEncoder encoder;
        private final ValueBlock valueBlock;
        private RawUtf8SerializableString encoded;

        private RleColumnWriter(TypeEncoder encoder, ValueBlock valueBlock)
        {
            this.encoder = encoder;
            this.valueBlock = valueBlock;
        }

        @Override
        public void write(JsonGenerator generator, int position, EncodingScratch scratch)
                throws IOException
        {
            RawUtf8SerializableString value = encoded;
            if (value == null) {
                value = encodeToRawUtf8(encoder, valueBlock, 0, generator.objectWriteContext(), scratch);
                encoded = value;
            }
            generator.writeRawValue(value);
        }
    }

    private static final class CachedDictionaryColumnWriter
            implements ColumnWriter
    {
        private final TypeEncoder encoder;
        private final ValueBlock dictionary;
        private final int[] rawIds;
        private final int idsOffset;
        private final boolean mayHaveNull;
        private final RawUtf8SerializableString[] cache;

        private CachedDictionaryColumnWriter(TypeEncoder encoder, ValueBlock dictionary, int[] rawIds, int idsOffset, boolean mayHaveNull)
        {
            this.encoder = encoder;
            this.dictionary = dictionary;
            this.rawIds = rawIds;
            this.idsOffset = idsOffset;
            this.mayHaveNull = mayHaveNull;
            this.cache = new RawUtf8SerializableString[dictionary.getPositionCount()];
        }

        @Override
        public void write(JsonGenerator generator, int position, EncodingScratch scratch)
                throws IOException
        {
            int dictId = rawIds[idsOffset + position];
            RawUtf8SerializableString cached = cache[dictId];
            if (cached != null) {
                generator.writeRawValue(cached);
                return;
            }
            if (mayHaveNull && dictionary.isNull(dictId)) {
                cache[dictId] = NULL_RAW_VALUE;
                generator.writeNull();
                return;
            }
            RawUtf8SerializableString encoded = encodeToRawUtf8(encoder, dictionary, dictId, generator.objectWriteContext(), scratch);
            cache[dictId] = encoded;
            generator.writeRawValue(encoded);
        }
    }

    public sealed interface TypeEncoder
    {
        default void encode(JsonGenerator generator, Block block, int position)
                throws IOException
        {
            encode(generator, block, position, new EncodingScratch());
        }

        default void encode(JsonGenerator generator, Block block, int position, EncodingScratch scratch)
                throws IOException
        {
            ValueBlock valueBlock = block.getUnderlyingValueBlock();
            int valuePosition = block.getUnderlyingValuePosition(position);
            if (valueBlock.isNull(valuePosition)) {
                generator.writeNull();
                return;
            }
            encodeValue(generator, valueBlock, valuePosition, scratch);
        }

        void encodeValue(JsonGenerator generator, ValueBlock valueBlock, int valuePosition, EncodingScratch scratch)
                throws IOException;

        default boolean shouldCacheDictionaryValues()
        {
            return true;
        }
    }

    private static final class BigintEncoder
            implements TypeEncoder
    {
        @Override
        public void encodeValue(JsonGenerator generator, ValueBlock valueBlock, int valuePosition, EncodingScratch scratch)
                throws IOException
        {
            generator.writeNumber(((LongArrayBlock) valueBlock).getLong(valuePosition));
        }

        @Override
        public boolean shouldCacheDictionaryValues()
        {
            return false;
        }
    }

    private static final class IntegerEncoder
            implements TypeEncoder
    {
        @Override
        public void encodeValue(JsonGenerator generator, ValueBlock valueBlock, int valuePosition, EncodingScratch scratch)
                throws IOException
        {
            generator.writeNumber(((IntArrayBlock) valueBlock).getInt(valuePosition));
        }

        @Override
        public boolean shouldCacheDictionaryValues()
        {
            return false;
        }
    }

    private static final class BooleanEncoder
            implements TypeEncoder
    {
        @Override
        public void encodeValue(JsonGenerator generator, ValueBlock valueBlock, int valuePosition, EncodingScratch scratch)
                throws IOException
        {
            generator.writeBoolean(((BitArrayBlock) valueBlock).getBoolean(valuePosition));
        }

        @Override
        public boolean shouldCacheDictionaryValues()
        {
            return false;
        }
    }

    private static final class SmallintEncoder
            implements TypeEncoder
    {
        @Override
        public void encodeValue(JsonGenerator generator, ValueBlock valueBlock, int valuePosition, EncodingScratch scratch)
                throws IOException
        {
            generator.writeNumber(((ShortArrayBlock) valueBlock).getShort(valuePosition));
        }

        @Override
        public boolean shouldCacheDictionaryValues()
        {
            return false;
        }
    }

    private static final class TinyintEncoder
            implements TypeEncoder
    {
        @Override
        public void encodeValue(JsonGenerator generator, ValueBlock valueBlock, int valuePosition, EncodingScratch scratch)
                throws IOException
        {
            generator.writeNumber(((ByteArrayBlock) valueBlock).getByte(valuePosition));
        }

        @Override
        public boolean shouldCacheDictionaryValues()
        {
            return false;
        }
    }

    private static final class DoubleEncoder
            implements TypeEncoder
    {
        @Override
        public void encodeValue(JsonGenerator generator, ValueBlock valueBlock, int valuePosition, EncodingScratch scratch)
                throws IOException
        {
            generator.writeNumber(longBitsToDouble(((LongArrayBlock) valueBlock).getLong(valuePosition)));
        }

        @Override
        public boolean shouldCacheDictionaryValues()
        {
            return false;
        }
    }

    private static final class RealEncoder
            implements TypeEncoder
    {
        @Override
        public void encodeValue(JsonGenerator generator, ValueBlock valueBlock, int valuePosition, EncodingScratch scratch)
                throws IOException
        {
            generator.writeNumber(intBitsToFloat(((IntArrayBlock) valueBlock).getInt(valuePosition)));
        }

        @Override
        public boolean shouldCacheDictionaryValues()
        {
            return false;
        }
    }

    private static final class VarcharEncoder
            implements TypeEncoder
    {
        @Override
        public void encodeValue(JsonGenerator generator, ValueBlock valueBlock, int valuePosition, EncodingScratch scratch)
                throws IOException
        {
            VariableWidthBlock variableWidthBlock = (VariableWidthBlock) valueBlock;
            int length = variableWidthBlock.getSliceLength(valuePosition);
            if (length == 0) {
                generator.writeRawUTF8String(EMPTY_BYTES, 0, 0);
                return;
            }
            Slice rawSlice = variableWidthBlock.getRawSlice();
            int offset = rawSlice.byteArrayOffset() + variableWidthBlock.getRawSliceOffset(valuePosition);
            generator.writeUTF8String(rawSlice.byteArray(), offset, length);
        }
    }

    private static final class CharEncoder
            implements TypeEncoder
    {
        private final int length;

        private CharEncoder(int length)
        {
            this.length = length;
        }

        @Override
        public void encodeValue(JsonGenerator generator, ValueBlock valueBlock, int valuePosition, EncodingScratch scratch)
                throws IOException
        {
            VariableWidthBlock variableWidthBlock = (VariableWidthBlock) valueBlock;
            int sliceLength = variableWidthBlock.getSliceLength(valuePosition);
            Slice rawSlice = variableWidthBlock.getRawSlice();
            byte[] bytes = rawSlice.byteArray();
            int offset = rawSlice.byteArrayOffset() + variableWidthBlock.getRawSliceOffset(valuePosition);

            int codePointCount = countCodePoints(bytes, offset, sliceLength);
            if (codePointCount > length) {
                throw new IllegalArgumentException("pad length is smaller than slice length");
            }
            int spacesToPad = length - codePointCount;
            if (spacesToPad == 0) {
                generator.writeUTF8String(bytes, offset, sliceLength);
                return;
            }

            int totalBytes = sliceLength + spacesToPad;
            byte[] buffer = scratch.borrowByteBuffer(totalBytes);
            System.arraycopy(bytes, offset, buffer, 0, sliceLength);
            Arrays.fill(buffer, sliceLength, totalBytes, (byte) ' ');
            generator.writeUTF8String(buffer, 0, totalBytes);
        }
    }

    private static final class VarbinaryEncoder
            implements TypeEncoder
    {
        @Override
        public void encodeValue(JsonGenerator generator, ValueBlock valueBlock, int valuePosition, EncodingScratch scratch)
                throws IOException
        {
            VariableWidthBlock variableWidthBlock = (VariableWidthBlock) valueBlock;
            int length = variableWidthBlock.getSliceLength(valuePosition);
            if (length == 0) {
                generator.writeRawUTF8String(EMPTY_BYTES, 0, 0);
                return;
            }
            Slice rawSlice = variableWidthBlock.getRawSlice();
            int offset = rawSlice.byteArrayOffset() + variableWidthBlock.getRawSliceOffset(valuePosition);
            generator.writeBinary(rawSlice.byteArray(), offset, length);
        }
    }

    private static final class VariantEncoder
            implements TypeEncoder
    {
        private final boolean supportsVariant;
        private final boolean supportsVariantBinary;

        public VariantEncoder(boolean supportsVariant, boolean supportsVariantBinary)
        {
            this.supportsVariant = supportsVariant;
            this.supportsVariantBinary = supportsVariantBinary;
        }

        @Override
        public void encodeValue(JsonGenerator generator, ValueBlock valueBlock, int valuePosition, EncodingScratch scratch)
                throws IOException
        {
            Variant variant = VARIANT.getObject(valueBlock, valuePosition);
            if (supportsVariantBinary) {
                generator.writeStartObject();
                generator.writeName(VARIANT_METADATA_NAME);
                Slice metadata = variant.metadata().toSlice();
                generator.writeBinary(metadata.byteArray(), metadata.byteArrayOffset(), metadata.length());
                generator.writeName(VARIANT_VALUE_NAME);
                Slice data = variant.data();
                generator.writeBinary(data.byteArray(), data.byteArrayOffset(), data.length());
                generator.writeEndObject();
            }
            else {
                Slice jsonSlice = VariantUtil.asJson(variant);
                if (supportsVariant) {
                    generator.writeRawValue(new RawUtf8SerializableString(
                            jsonSlice.byteArray(),
                            jsonSlice.byteArrayOffset(),
                            jsonSlice.length()));
                }
                else {
                    generator.writeUTF8String(jsonSlice.byteArray(), jsonSlice.byteArrayOffset(), jsonSlice.length());
                }
            }
        }
    }

    private static final class JsonEncoder
            implements TypeEncoder
    {
        @Override
        public void encodeValue(JsonGenerator generator, ValueBlock valueBlock, int valuePosition, EncodingScratch scratch)
                throws IOException
        {
            // Legacy text-only wire form. The typed-envelope variant (and the
            // JSON_PARSED_ITEM_ENCODING capability that gates it) lives in the
            // follow-on client-protocol commit.
            JsonBlock jsonBlock = (JsonBlock) valueBlock;
            Slice rawSlice = jsonBlock.getRawSlice();
            int[] offsets = jsonBlock.getRawOffsets();
            int index = valuePosition + jsonBlock.getArrayOffset();
            int start = offsets[index];
            int length = offsets[index + 1] - start;

            // Fast path: raw-text JSON bytes stored directly in JsonBlock without Json/String allocation.
            if (length == 0) {
                generator.writeRawUTF8String(EMPTY_BYTES, 0, 0);
                return;
            }
            if (rawSlice.getByte(start) != JsonItemEncoding.VERSION) {
                generator.writeUTF8String(rawSlice.byteArray(), rawSlice.byteArrayOffset() + start, length);
                return;
            }

            // Typed SQL/JSON encoding: render directly to UTF-8 bytes without StringWriter/utf8Slice/toStringUtf8.
            DynamicSliceOutput typedBuffer = scratch.typedJsonBuffer();
            typedBuffer.reset();
            try {
                try (JsonGenerator innerGenerator = TYPED_JSON_FACTORY.createGenerator(ObjectWriteContext.empty(), (OutputStream) typedBuffer)) {
                    JsonItemEncoding.writeJson(rawSlice, start + Byte.BYTES, innerGenerator);
                }
                generator.writeUTF8String(typedBuffer.getUnderlyingSlice().byteArray(), 0, typedBuffer.size());
            }
            finally {
                typedBuffer.reset();
            }
        }
    }

    private static final class UuidEncoder
            implements TypeEncoder
    {
        @Override
        public void encodeValue(JsonGenerator generator, ValueBlock valueBlock, int valuePosition, EncodingScratch scratch)
                throws IOException
        {
            Int128ArrayBlock int128Block = (Int128ArrayBlock) valueBlock;
            long msb = reverseBytes(int128Block.getInt128High(valuePosition));
            long lsb = reverseBytes(int128Block.getInt128Low(valuePosition));
            byte[] buf = scratch.byteBuffer;

            writeHexByte(buf, 0, (int) (msb >>> 56));
            writeHexByte(buf, 2, (int) (msb >>> 48));
            writeHexByte(buf, 4, (int) (msb >>> 40));
            writeHexByte(buf, 6, (int) (msb >>> 32));
            buf[8] = '-';
            writeHexByte(buf, 9, (int) (msb >>> 24));
            writeHexByte(buf, 11, (int) (msb >>> 16));
            buf[13] = '-';
            writeHexByte(buf, 14, (int) (msb >>> 8));
            writeHexByte(buf, 16, (int) msb);
            buf[18] = '-';
            writeHexByte(buf, 19, (int) (lsb >>> 56));
            writeHexByte(buf, 21, (int) (lsb >>> 48));
            buf[23] = '-';
            writeHexByte(buf, 24, (int) (lsb >>> 40));
            writeHexByte(buf, 26, (int) (lsb >>> 32));
            writeHexByte(buf, 28, (int) (lsb >>> 24));
            writeHexByte(buf, 30, (int) (lsb >>> 16));
            writeHexByte(buf, 32, (int) (lsb >>> 8));
            writeHexByte(buf, 34, (int) lsb);

            generator.writeRawUTF8String(buf, 0, 36);
        }

        private static void writeHexByte(byte[] buf, int offset, int value)
        {
            int index = (value & 0xFF) << 1;
            buf[offset] = HEX_PAIRS[index];
            buf[offset + 1] = HEX_PAIRS[index + 1];
        }
    }

    private static final class ArrayEncoder
            implements TypeEncoder
    {
        private final TypeEncoder elementEncoder;

        public ArrayEncoder(TypeEncoder elementEncoder)
        {
            this.elementEncoder = requireNonNull(elementEncoder, "elementEncoder is null");
        }

        @Override
        public void encodeValue(JsonGenerator generator, ValueBlock valueBlock, int valuePosition, EncodingScratch scratch)
                throws IOException
        {
            ArrayBlock arrayBlock = (ArrayBlock) valueBlock;
            int offsetIndex = valuePosition + arrayBlock.getOffsetBase();
            int[] offsets = arrayBlock.getRawOffsets();
            int start = offsets[offsetIndex];
            int end = offsets[offsetIndex + 1];
            Block elementBlock = arrayBlock.getRawElementBlock();

            generator.writeStartArray();
            if (start < end) {
                ValueBlock elementValueBlock = elementBlock.getUnderlyingValueBlock();
                boolean mayHaveNull = elementValueBlock.mayHaveNull();
                if (elementBlock instanceof ValueBlock) {
                    if (!mayHaveNull) {
                        for (int i = start; i < end; i++) {
                            elementEncoder.encodeValue(generator, elementValueBlock, i, scratch);
                        }
                    }
                    else {
                        for (int i = start; i < end; i++) {
                            if (elementValueBlock.isNull(i)) {
                                generator.writeNull();
                            }
                            else {
                                elementEncoder.encodeValue(generator, elementValueBlock, i, scratch);
                            }
                        }
                    }
                }
                else {
                    for (int i = start; i < end; i++) {
                        int elementPosition = elementBlock.getUnderlyingValuePosition(i);
                        if (mayHaveNull && elementValueBlock.isNull(elementPosition)) {
                            generator.writeNull();
                        }
                        else {
                            elementEncoder.encodeValue(generator, elementValueBlock, elementPosition, scratch);
                        }
                    }
                }
            }
            generator.writeEndArray();
        }
    }

    private static final class MapEncoder
            implements TypeEncoder
    {
        private final Type keyType;
        private final boolean roundIntervalKeys;
        private final KeyKind keyKind;
        private final TypeEncoder valueEncoder;

        private enum KeyKind
        {
            VARCHAR,
            BIGINT,
            INTEGER,
            GENERIC,
        }

        public MapEncoder(MapType mapType, boolean supportsParametricInterval, TypeEncoder valueEncoder)
        {
            requireNonNull(mapType, "mapType is null");
            this.keyType = mapType.getKeyType();
            this.roundIntervalKeys = !supportsParametricInterval && containsDayTimeInterval(keyType);
            this.valueEncoder = requireNonNull(valueEncoder, "valueEncoder is null");
            if (!roundIntervalKeys && keyType instanceof VarcharType) {
                this.keyKind = KeyKind.VARCHAR;
            }
            else if (!roundIntervalKeys && keyType instanceof BigintType) {
                this.keyKind = KeyKind.BIGINT;
            }
            else if (!roundIntervalKeys && keyType instanceof IntegerType) {
                this.keyKind = KeyKind.INTEGER;
            }
            else {
                this.keyKind = KeyKind.GENERIC;
            }
        }

        @Override
        public void encodeValue(JsonGenerator generator, ValueBlock valueBlock, int valuePosition, EncodingScratch scratch)
                throws IOException
        {
            MapBlock mapBlock = (MapBlock) valueBlock;
            int offsetIndex = valuePosition + mapBlock.getOffsetBase();
            int[] offsets = mapBlock.getRawOffsets();
            int start = offsets[offsetIndex];
            int end = offsets[offsetIndex + 1];
            Block keyBlock = mapBlock.getRawKeyBlock();
            Block rawValueBlock = mapBlock.getRawValueBlock();

            verify(keyBlock.getPositionCount() == rawValueBlock.getPositionCount(), "Key and value blocks have different number of positions");

            generator.writeStartObject();
            if (start < end) {
                ValueBlock valueUnderlying = rawValueBlock.getUnderlyingValueBlock();
                boolean valueMayHaveNull = valueUnderlying.mayHaveNull();
                boolean valueIsDirect = rawValueBlock instanceof ValueBlock;

                switch (keyKind) {
                    case VARCHAR -> {
                        ValueBlock keyUnderlying = keyBlock.getUnderlyingValueBlock();
                        VariableWidthBlock varKeyBlock = (VariableWidthBlock) keyUnderlying;
                        Slice rawKeySlice = varKeyBlock.getRawSlice();
                        byte[] keyBytes = rawKeySlice.byteArray();
                        int baseOffset = rawKeySlice.byteArrayOffset();
                        boolean keyIsDirect = keyBlock instanceof ValueBlock;
                        for (int i = start; i < end; i++) {
                            int keyPos = keyIsDirect ? i : keyBlock.getUnderlyingValuePosition(i);
                            int keyLen = varKeyBlock.getSliceLength(keyPos);
                            int keyOff = baseOffset + varKeyBlock.getRawSliceOffset(keyPos);
                            generator.writeName(new String(keyBytes, keyOff, keyLen, UTF_8));
                            encodeMapEntryValue(generator, rawValueBlock, valueUnderlying, valueIsDirect, valueMayHaveNull, i, scratch);
                        }
                    }
                    case BIGINT -> {
                        LongArrayBlock longKeyBlock = (LongArrayBlock) keyBlock.getUnderlyingValueBlock();
                        boolean keyIsDirect = keyBlock instanceof ValueBlock;
                        for (int i = start; i < end; i++) {
                            int keyPos = keyIsDirect ? i : keyBlock.getUnderlyingValuePosition(i);
                            generator.writeName(Long.toString(longKeyBlock.getLong(keyPos)));
                            encodeMapEntryValue(generator, rawValueBlock, valueUnderlying, valueIsDirect, valueMayHaveNull, i, scratch);
                        }
                    }
                    case INTEGER -> {
                        IntArrayBlock intKeyBlock = (IntArrayBlock) keyBlock.getUnderlyingValueBlock();
                        boolean keyIsDirect = keyBlock instanceof ValueBlock;
                        for (int i = start; i < end; i++) {
                            int keyPos = keyIsDirect ? i : keyBlock.getUnderlyingValuePosition(i);
                            generator.writeName(Integer.toString(intKeyBlock.getInt(keyPos)));
                            encodeMapEntryValue(generator, rawValueBlock, valueUnderlying, valueIsDirect, valueMayHaveNull, i, scratch);
                        }
                    }
                    case GENERIC -> {
                        Set<String> legacyIntervalKeys = roundIntervalKeys ? new HashSet<>() : Set.of();
                        for (int i = start; i < end; i++) {
                            // Map keys are always serialized as strings for backward compatibility with existing clients.
                            // Map values are always properly encoded using their types.
                            // TODO: improve in v2 JSON format
                            Object key = keyType.getObjectValue(keyBlock, i);
                            String encodedKey = roundIntervalKeys ? formatLegacyMapKey(key) : key.toString();
                            if (roundIntervalKeys && !legacyIntervalKeys.add(encodedKey)) {
                                throw new TrinoException(NOT_SUPPORTED, "Interval map keys collide at millisecond precision; use a client supporting PARAMETRIC_INTERVAL");
                            }
                            generator.writeName(encodedKey);
                            encodeMapEntryValue(generator, rawValueBlock, valueUnderlying, valueIsDirect, valueMayHaveNull, i, scratch);
                        }
                    }
                }
            }
            generator.writeEndObject();
        }

        private void encodeMapEntryValue(
                JsonGenerator generator,
                Block rawValueBlock,
                ValueBlock valueUnderlying,
                boolean valueIsDirect,
                boolean valueMayHaveNull,
                int index,
                EncodingScratch scratch)
                throws IOException
        {
            int valPos = valueIsDirect ? index : rawValueBlock.getUnderlyingValuePosition(index);
            if (valueMayHaveNull && valueUnderlying.isNull(valPos)) {
                generator.writeNull();
                return;
            }
            valueEncoder.encodeValue(generator, valueUnderlying, valPos, scratch);
        }
    }

    private static boolean containsDayTimeInterval(Type type)
    {
        return type instanceof IntervalDayTimeType || type.getTypeParameters().stream().anyMatch(JsonEncodingUtils::containsDayTimeInterval);
    }

    private static String formatLegacyMapKey(Object key)
    {
        return switch (key) {
            case null -> "null";
            case SqlIntervalDayTime interval -> interval.formatLegacy();
            case List<?> values -> values.stream().map(JsonEncodingUtils::formatLegacyMapKey).collect(joining(", ", "[", "]"));
            case Map<?, ?> values -> values.entrySet().stream()
                    .map(entry -> formatLegacyMapKey(entry.getKey()) + "=" + formatLegacyMapKey(entry.getValue()))
                    .collect(joining(", ", "{", "}"));
            default -> key.toString();
        };
    }

    private static final class RowEncoder
            implements TypeEncoder
    {
        private final TypeEncoder[] fieldEncoders;

        public RowEncoder(TypeEncoder[] fieldEncoders)
        {
            this.fieldEncoders = requireNonNull(fieldEncoders, "fieldEncoders is null");
        }

        @Override
        public void encodeValue(JsonGenerator generator, ValueBlock valueBlock, int valuePosition, EncodingScratch scratch)
                throws IOException
        {
            RowBlock rowBlock = (RowBlock) valueBlock;
            int rawIndex = valuePosition + rowBlock.getOffsetBase();
            Block[] fieldBlocks = rowBlock.getRawFieldBlocks();
            generator.writeStartArray();
            for (int i = 0; i < fieldEncoders.length; i++) {
                fieldEncoders[i].encode(generator, fieldBlocks[i], rawIndex, scratch);
            }
            generator.writeEndArray();
        }
    }

    private static void validateValue(Type type, Block block, int position)
    {
        // Keep getObjectValue's range/precision checks in tests without allocating SQL wrappers in production.
        if (VALIDATE_VALUES) {
            type.getObjectValue(block, position);
        }
    }

    private record ShortDecimalEncoder(DecimalType type, int scale)
            implements TypeEncoder
    {
        private ShortDecimalEncoder(DecimalType type)
        {
            this(type, type.getScale());
        }

        @Override
        public void encodeValue(JsonGenerator generator, ValueBlock valueBlock, int valuePosition, EncodingScratch scratch)
                throws IOException
        {
            validateValue(type, valueBlock, valuePosition);
            byte[] buffer = scratch.byteBuffer;
            int start = formatShortDecimal(((LongArrayBlock) valueBlock).getLong(valuePosition), scale, buffer);
            generator.writeRawUTF8String(buffer, start, DECIMAL_BUFFER_END - start);
        }
    }

    private record LongDecimalEncoder(DecimalType type, int scale)
            implements TypeEncoder
    {
        private LongDecimalEncoder(DecimalType type)
        {
            this(type, type.getScale());
        }

        @Override
        public void encodeValue(JsonGenerator generator, ValueBlock valueBlock, int valuePosition, EncodingScratch scratch)
                throws IOException
        {
            validateValue(type, valueBlock, valuePosition);
            Int128ArrayBlock int128Block = (Int128ArrayBlock) valueBlock;
            byte[] buffer = scratch.byteBuffer;
            int start = formatLongDecimal(
                    int128Block.getInt128High(valuePosition),
                    int128Block.getInt128Low(valuePosition),
                    scale,
                    buffer,
                    scratch.decimalQuotient);
            generator.writeRawUTF8String(buffer, start, DECIMAL_BUFFER_END - start);
        }
    }

    // TODO https://github.com/trinodb/trino/issues/33466 share byte-buffer formatters in trino-spi Decimals and Timestamps
    private static int formatShortDecimal(long unscaledValue, int scale, byte[] buffer)
    {
        boolean negative = unscaledValue < 0;
        // Use a negative magnitude so Long.MIN_VALUE is representable without overflow.
        long value = unscaledValue > 0 ? -unscaledValue : unscaledValue;
        int start = DECIMAL_BUFFER_END;
        while (value <= -100) {
            long q = value / 100;
            int r = (int) (q * 100 - value);
            start -= 2;
            buffer[start] = TWO_DIGITS[r * 2];
            buffer[start + 1] = TWO_DIGITS[r * 2 + 1];
            value = q;
        }
        int last = (int) -value;
        if (last >= 10) {
            start -= 2;
            buffer[start] = TWO_DIGITS[last * 2];
            buffer[start + 1] = TWO_DIGITS[last * 2 + 1];
        }
        else {
            buffer[--start] = (byte) ('0' + last);
        }
        return finishDecimal(buffer, start, scale, negative);
    }

    private static int formatLongDecimal(long high, long low, int scale, byte[] buffer, long[] quotient)
    {
        boolean negative = high < 0;
        int start = DECIMAL_BUFFER_END;
        if (high == Long.MIN_VALUE && low == 0) {
            start -= MIN_INT128_MAGNITUDE.length;
            System.arraycopy(MIN_INT128_MAGNITUDE, 0, buffer, start, MIN_INT128_MAGNITUDE.length);
            return finishDecimal(buffer, start, scale, true);
        }
        if (negative) {
            high = ~high + (low == 0 ? 1 : 0);
            low = -low;
        }
        do {
            int digits = dividePositivesByBillion(high, low, quotient);
            high = quotient[0];
            low = quotient[1];
            boolean hasMore = high != 0 || low != 0;
            if (hasMore) {
                int targetStart = start - 9;
                while (digits >= 100) {
                    int q = digits / 100;
                    int r = digits - q * 100;
                    start -= 2;
                    buffer[start] = TWO_DIGITS[r * 2];
                    buffer[start + 1] = TWO_DIGITS[r * 2 + 1];
                    digits = q;
                }
                if (digits >= 10) {
                    start -= 2;
                    buffer[start] = TWO_DIGITS[digits * 2];
                    buffer[start + 1] = TWO_DIGITS[digits * 2 + 1];
                }
                else {
                    buffer[--start] = (byte) ('0' + digits);
                }
                while (start > targetStart) {
                    buffer[--start] = '0';
                }
            }
            else {
                while (digits >= 100) {
                    int q = digits / 100;
                    int r = digits - q * 100;
                    start -= 2;
                    buffer[start] = TWO_DIGITS[r * 2];
                    buffer[start + 1] = TWO_DIGITS[r * 2 + 1];
                    digits = q;
                }
                if (digits >= 10) {
                    start -= 2;
                    buffer[start] = TWO_DIGITS[digits * 2];
                    buffer[start + 1] = TWO_DIGITS[digits * 2 + 1];
                }
                else {
                    buffer[--start] = (byte) ('0' + digits);
                }
            }
        }
        while (high != 0 || low != 0);
        return finishDecimal(buffer, start, scale, negative);
    }

    private static int dividePositivesByBillion(long dividendHigh, long dividendLow, long[] quotient)
    {
        long remainder = dividendHigh;
        long high = remainder / 1_000_000_000L;
        remainder -= high * 1_000_000_000L;

        remainder = (dividendLow >>> 32) + (remainder << 32);
        long z1 = remainder / 1_000_000_000L;
        remainder -= z1 * 1_000_000_000L;

        remainder = (dividendLow & 0xFFFFFFFFL) + (remainder << 32);
        long z0 = remainder / 1_000_000_000L;
        remainder -= z0 * 1_000_000_000L;

        quotient[0] = high;
        quotient[1] = (z1 << 32) | (z0 & 0xFFFFFFFFL);
        return (int) remainder;
    }

    private static int finishDecimal(byte[] buffer, int start, int scale, boolean negative)
    {
        while (DECIMAL_BUFFER_END - start <= scale) {
            buffer[--start] = '0';
        }
        if (scale > 0) {
            int integralDigits = DECIMAL_BUFFER_END - start - scale;
            System.arraycopy(buffer, start, buffer, start - 1, integralDigits);
            start--;
            buffer[DECIMAL_BUFFER_END - scale - 1] = '.';
        }
        if (negative) {
            buffer[--start] = '-';
        }
        return start;
    }

    private static final class DateEncoder
            implements TypeEncoder
    {
        @Override
        public void encodeValue(JsonGenerator generator, ValueBlock valueBlock, int valuePosition, EncodingScratch scratch)
                throws IOException
        {
            validateValue(DATE, valueBlock, valuePosition);
            int epochDay = ((IntArrayBlock) valueBlock).getInt(valuePosition);
            DateZoneCache cache = scratch.dateZoneCache();
            if (epochDay != cache.cachedEpochDay) {
                cache.formatCachedDate(epochDay);
            }
            generator.writeRawUTF8String(cache.cachedDateBytes, 0, cache.cachedDateLength);
        }
    }

    private record TimeEncoder(TimeType type, int effectivePrecision, boolean supportsParametricDateTime)
            implements TypeEncoder
    {
        private TimeEncoder(TimeType type, boolean supportsParametricDateTime)
        {
            this(type, supportsParametricDateTime ? type.getPrecision() : 3, supportsParametricDateTime);
        }

        @Override
        public void encodeValue(JsonGenerator generator, ValueBlock valueBlock, int valuePosition, EncodingScratch scratch)
                throws IOException
        {
            validateValue(type, valueBlock, valuePosition);
            long picos = ((LongArrayBlock) valueBlock).getLong(valuePosition);
            if (!supportsParametricDateTime) {
                picos = round(picos, 9) % PICOSECONDS_PER_DAY;
            }
            byte[] buf = scratch.byteBuffer;
            int length = writeTimeFromPicos(buf, 0, effectivePrecision, picos);
            generator.writeRawUTF8String(buf, 0, length);
        }
    }

    private record TimeWithTimeZoneEncoder(TimeWithTimeZoneType type, boolean isShort, int effectivePrecision, boolean supportsParametricDateTime)
            implements TypeEncoder
    {
        private TimeWithTimeZoneEncoder(TimeWithTimeZoneType type, boolean supportsParametricDateTime)
        {
            this(type, type.isShort(), supportsParametricDateTime ? type.getPrecision() : 3, supportsParametricDateTime);
        }

        @Override
        public void encodeValue(JsonGenerator generator, ValueBlock valueBlock, int valuePosition, EncodingScratch scratch)
                throws IOException
        {
            validateValue(type, valueBlock, valuePosition);
            long picos;
            int offsetMinutes;
            if (isShort) {
                long packed = ((LongArrayBlock) valueBlock).getLong(valuePosition);
                picos = unpackTimeNanos(packed) * PICOSECONDS_PER_NANOSECOND;
                offsetMinutes = unpackOffsetMinutes(packed);
            }
            else {
                Fixed12Block fixed12Block = (Fixed12Block) valueBlock;
                picos = fixed12Block.getFixed12First(valuePosition);
                offsetMinutes = fixed12Block.getFixed12Second(valuePosition);
            }
            if (!supportsParametricDateTime) {
                picos = round(picos, 9) % PICOSECONDS_PER_DAY;
            }
            byte[] buf = scratch.byteBuffer;
            int offset = writeTimeFromPicos(buf, 0, effectivePrecision, picos);
            int absOffset = Math.abs(offsetMinutes);
            int offsetHours = absOffset / 60;
            int offsetMins = absOffset - offsetHours * 60;
            buf[offset++] = (byte) (offsetMinutes >= 0 ? '+' : '-');
            buf[offset++] = TWO_DIGITS[offsetHours * 2];
            buf[offset++] = TWO_DIGITS[offsetHours * 2 + 1];
            buf[offset++] = ':';
            buf[offset++] = TWO_DIGITS[offsetMins * 2];
            buf[offset++] = TWO_DIGITS[offsetMins * 2 + 1];
            generator.writeRawUTF8String(buf, 0, offset);
        }
    }

    private record TimestampEncoder(TimestampType type, boolean isShort, int effectivePrecision, boolean supportsParametricDateTime)
            implements TypeEncoder
    {
        private TimestampEncoder(TimestampType type, boolean supportsParametricDateTime)
        {
            this(type, type.isShort(), supportsParametricDateTime ? type.getPrecision() : 3, supportsParametricDateTime);
        }

        @Override
        public void encodeValue(JsonGenerator generator, ValueBlock valueBlock, int valuePosition, EncodingScratch scratch)
                throws IOException
        {
            validateValue(type, valueBlock, valuePosition);
            long epochMicros;
            int picosOfMicro;
            if (isShort) {
                epochMicros = ((LongArrayBlock) valueBlock).getLong(valuePosition);
                picosOfMicro = 0;
            }
            else {
                Fixed12Block fixed12Block = (Fixed12Block) valueBlock;
                epochMicros = fixed12Block.getFixed12First(valuePosition);
                picosOfMicro = fixed12Block.getFixed12Second(valuePosition);
            }
            if (!supportsParametricDateTime) {
                epochMicros = round(epochMicros, 3);
                picosOfMicro = 0;
            }

            long epochSecond = floorDiv(epochMicros, MICROSECONDS_PER_SECOND);
            long epochDay = floorDiv(epochSecond, SECONDS_PER_DAY);
            int secondOfDay = (int) (epochSecond - epochDay * SECONDS_PER_DAY);
            long picoFraction = ((long) floorMod(epochMicros, MICROSECONDS_PER_SECOND)) * PICOSECONDS_PER_MICROSECOND + picosOfMicro;

            byte[] buf = scratch.byteBuffer;
            int offset = scratch.dateZoneCache().copyFormattedDate(epochDay, buf);
            buf[offset++] = ' ';
            offset = writeTimeFromSecondsAndPicos(buf, offset, effectivePrecision, secondOfDay, picoFraction);
            generator.writeRawUTF8String(buf, 0, offset);
        }
    }

    private record TimestampWithTimeZoneEncoder(TimestampWithTimeZoneType type, boolean isShort, int effectivePrecision, boolean supportsParametricDateTime)
            implements TypeEncoder
    {
        private TimestampWithTimeZoneEncoder(TimestampWithTimeZoneType type, boolean supportsParametricDateTime)
        {
            this(type, type.isShort(), supportsParametricDateTime ? type.getPrecision() : 3, supportsParametricDateTime);
        }

        @Override
        public void encodeValue(JsonGenerator generator, ValueBlock valueBlock, int valuePosition, EncodingScratch scratch)
                throws IOException
        {
            validateValue(type, valueBlock, valuePosition);
            long packedEpochMillis;
            int picosOfMilli;
            if (isShort) {
                packedEpochMillis = ((LongArrayBlock) valueBlock).getLong(valuePosition);
                picosOfMilli = 0;
            }
            else {
                Fixed12Block fixed12Block = (Fixed12Block) valueBlock;
                packedEpochMillis = fixed12Block.getFixed12First(valuePosition);
                picosOfMilli = fixed12Block.getFixed12Second(valuePosition);
            }
            long epochMillis = unpackMillisUtc(packedEpochMillis);
            if (!supportsParametricDateTime) {
                if (round(picosOfMilli, 9) == PICOSECONDS_PER_MILLISECOND) {
                    epochMillis++;
                }
                picosOfMilli = 0;
            }

            TimeZoneKey zoneKey = unpackZoneKey(packedEpochMillis);
            long epochSecond = floorDiv(epochMillis, MILLISECONDS_PER_SECOND);
            DateZoneCache cache = scratch.dateZoneCache();
            int offsetSeconds = cache.resolveZoneOffsetSeconds(zoneKey, epochSecond);
            long localSecond = epochSecond + offsetSeconds;
            long epochDay = floorDiv(localSecond, SECONDS_PER_DAY);
            int secondOfDay = (int) (localSecond - epochDay * SECONDS_PER_DAY);
            long picoFraction = (long) floorMod(epochMillis, MILLISECONDS_PER_SECOND) * PICOSECONDS_PER_MILLISECOND + picosOfMilli;

            byte[] zoneIdBytes = cache.cachedZoneInfo.idBytes();
            byte[] buf = scratch.borrowByteBuffer(40 + zoneIdBytes.length);
            int offset = cache.copyFormattedDate(epochDay, buf);
            buf[offset++] = ' ';
            offset = writeTimeFromSecondsAndPicos(buf, offset, effectivePrecision, secondOfDay, picoFraction);
            buf[offset++] = ' ';
            System.arraycopy(zoneIdBytes, 0, buf, offset, zoneIdBytes.length);
            offset += zoneIdBytes.length;
            generator.writeRawUTF8String(buf, 0, offset);
        }
    }

    private static int writeTimeFromPicos(byte[] buf, int offset, int precision, long picos)
    {
        int secondOfDay = (int) (picos / PICOSECONDS_PER_SECOND);
        long picoFraction = picos - secondOfDay * PICOSECONDS_PER_SECOND;
        return writeTimeFromSecondsAndPicos(buf, offset, precision, secondOfDay, picoFraction);
    }

    private static int writeTimeFromSecondsAndPicos(byte[] buf, int offset, int precision, int secondOfDay, long picoFraction)
    {
        int hour = secondOfDay / 3600;
        int rem = secondOfDay - hour * 3600;
        int minute = rem / 60;
        int second = rem - minute * 60;
        buf[offset] = TWO_DIGITS[hour * 2];
        buf[offset + 1] = TWO_DIGITS[hour * 2 + 1];
        buf[offset + 2] = ':';
        buf[offset + 3] = TWO_DIGITS[minute * 2];
        buf[offset + 4] = TWO_DIGITS[minute * 2 + 1];
        buf[offset + 5] = ':';
        buf[offset + 6] = TWO_DIGITS[second * 2];
        buf[offset + 7] = TWO_DIGITS[second * 2 + 1];
        offset += 8;
        if (precision > 0) {
            buf[offset++] = '.';
            long fraction = picoFraction / POWERS_OF_TEN[MAX_PRECISION - precision];
            offset = writeFixedDigits(buf, offset, fraction, precision);
        }
        return offset;
    }

    private static int writeFixedDigits(byte[] buf, int offset, long value, int digits)
    {
        int end = offset + digits;
        int index = end;
        while (index - offset >= 2) {
            long q = value / 100;
            int r = (int) (value - q * 100);
            index -= 2;
            buf[index] = TWO_DIGITS[r * 2];
            buf[index + 1] = TWO_DIGITS[r * 2 + 1];
            value = q;
        }
        if (index > offset) {
            buf[offset] = (byte) ('0' + value);
        }
        return end;
    }

    private static final class TypeObjectValueEncoder
            implements TypeEncoder
    {
        private final Type type;
        private final boolean supportsParametricInterval;

        public TypeObjectValueEncoder(Type type, boolean supportsParametricInterval)
        {
            this.type = requireNonNull(type, "type is null");
            this.supportsParametricInterval = supportsParametricInterval;
        }

        @Override
        public void encodeValue(JsonGenerator generator, ValueBlock valueBlock, int valuePosition, EncodingScratch scratch)
                throws IOException
        {
            Object value = type.getObjectValue(valueBlock, valuePosition);

            switch (value) {
                case String stringValue -> generator.writeString(stringValue);
                // When client does not have NUMBER capability, NUMBER values are sent as varchar (strings).
                // When it has the capability, they are also sent as strings.
                case SqlNumber number -> generator.writeString(number.toString());
                case SqlIntervalDayTime intervalValue -> generator.writeString(supportsParametricInterval ? intervalValue.toString() : intervalValue.formatLegacy());
                case SqlIntervalYearMonth intervalValue -> generator.writeString(intervalValue.toString());
                case SqlVarbinary sqlVarbinary -> {
                    byte[] bytes = sqlVarbinary.getBytes();
                    if (bytes.length == 0) {
                        generator.writeRawUTF8String(EMPTY_BYTES, 0, 0);
                    }
                    else {
                        generator.writeBinary(bytes, 0, bytes.length);
                    }
                }
                default -> generator.writePOJO(value);
            }
        }
    }

    private record ZoneInfo(ZoneRules rules, byte[] idBytes, boolean fixedOffset, int fixedOffsetSeconds) {}

    private static ZoneInfo getZoneInfo(TimeZoneKey zoneKey)
    {
        ZoneInfo cached = ZONE_INFO_CACHE.get(zoneKey);
        if (cached != null) {
            return cached;
        }
        return ZONE_INFO_CACHE.computeIfAbsent(zoneKey, key -> {
            ZoneId zoneId = key.getZoneId();
            ZoneRules rules = zoneId.getRules();
            boolean fixedOffset = rules.isFixedOffset();
            int fixedOffsetSeconds = fixedOffset ? rules.getOffset(Instant.EPOCH).getTotalSeconds() : 0;
            return new ZoneInfo(rules, zoneId.getId().getBytes(UTF_8), fixedOffset, fixedOffsetSeconds);
        });
    }

    static final class EncodingScratch
    {
        byte[] byteBuffer = new byte[256];
        final long[] decimalQuotient = new long[2];
        private DynamicSliceOutput typedJsonBuffer;
        private DynamicSliceOutput rawValueBuffer;
        private final DateZoneCache[] dateZoneCaches;
        private int currentColumn;

        EncodingScratch()
        {
            this(1);
        }

        EncodingScratch(int columnCount)
        {
            this.dateZoneCaches = new DateZoneCache[columnCount];
        }

        void selectColumn(int column)
        {
            this.currentColumn = column;
        }

        DateZoneCache dateZoneCache()
        {
            DateZoneCache cache = dateZoneCaches[currentColumn];
            if (cache == null) {
                cache = new DateZoneCache();
                dateZoneCaches[currentColumn] = cache;
            }
            return cache;
        }

        DynamicSliceOutput typedJsonBuffer()
        {
            if (typedJsonBuffer == null) {
                typedJsonBuffer = new DynamicSliceOutput(256);
            }
            return typedJsonBuffer;
        }

        DynamicSliceOutput rawValueBuffer()
        {
            if (rawValueBuffer == null) {
                rawValueBuffer = new DynamicSliceOutput(256);
            }
            return rawValueBuffer;
        }

        byte[] borrowByteBuffer(int requiredSize)
        {
            if (requiredSize <= byteBuffer.length) {
                return byteBuffer;
            }
            byteBuffer = new byte[Math.max(requiredSize, byteBuffer.length << 1)];
            return byteBuffer;
        }
    }

    private static final class DateZoneCache
    {
        // Last-epoch-day formatted date cache ("yyyy-MM-dd" / "+yyyyy-MM-dd" / "-yyyy-MM-dd")
        long cachedEpochDay = Long.MIN_VALUE;
        final byte[] cachedDateBytes = new byte[20];
        int cachedDateLength;

        // Last time zone & DST transition window cache
        TimeZoneKey cachedZoneKey;
        ZoneInfo cachedZoneInfo;
        boolean hasTransitionWindow;
        long cachedTransitionStart = Long.MAX_VALUE;
        long cachedTransitionEnd = Long.MIN_VALUE;
        int cachedOffsetSeconds;

        int copyFormattedDate(long epochDay, byte[] dest)
        {
            if (epochDay != cachedEpochDay) {
                formatCachedDate(epochDay);
            }
            System.arraycopy(cachedDateBytes, 0, dest, 0, cachedDateLength);
            return cachedDateLength;
        }

        // TODO https://github.com/trinodb/trino/issues/33466 share byte-buffer formatters in trino-spi Decimals and Timestamps
        void formatCachedDate(long epochDay)
        {
            // Howard Hinnant's civil_from_days algorithm using 64-bit arithmetic to handle full int epochDay range
            long z = epochDay + 719_468L;
            long era = (z >= 0 ? z : z - 146_096L) / 146_097L;
            long doe = z - era * 146_097L;
            long yoe = (doe - doe / 1460L + doe / 36_524L - doe / 146_096L) / 365L;
            long year = yoe + era * 400L;
            long doy = doe - (365L * yoe + yoe / 4L - yoe / 100L);
            long mp = (5L * doy + 2L) / 153L;
            int day = (int) (doy - (153L * mp + 2L) / 5L + 1L);
            int month = (int) (mp < 10L ? mp + 3L : mp - 9L);
            if (month <= 2) {
                year++;
            }

            byte[] buf = cachedDateBytes;
            int offset = 0;
            if (year >= 0 && year <= 9999) {
                int y = (int) year;
                int century = y / 100;
                int yearOfCentury = y - century * 100;
                buf[0] = TWO_DIGITS[century * 2];
                buf[1] = TWO_DIGITS[century * 2 + 1];
                buf[2] = TWO_DIGITS[yearOfCentury * 2];
                buf[3] = TWO_DIGITS[yearOfCentury * 2 + 1];
                offset = 4;
            }
            else {
                long absYear;
                if (year < 0) {
                    buf[offset++] = '-';
                    absYear = -year;
                }
                else {
                    buf[offset++] = '+';
                    absYear = year;
                }
                int yearDigits = 4;
                for (long remaining = absYear / 10_000L; remaining != 0; remaining /= 10) {
                    yearDigits++;
                }
                offset = writeFixedDigits(buf, offset, absYear, yearDigits);
            }
            buf[offset++] = '-';
            buf[offset++] = TWO_DIGITS[month * 2];
            buf[offset++] = TWO_DIGITS[month * 2 + 1];
            buf[offset++] = '-';
            buf[offset++] = TWO_DIGITS[day * 2];
            buf[offset++] = TWO_DIGITS[day * 2 + 1];

            cachedEpochDay = epochDay;
            cachedDateLength = offset;
        }

        int resolveZoneOffsetSeconds(TimeZoneKey zoneKey, long epochSecond)
        {
            if (zoneKey != cachedZoneKey) {
                ZoneInfo info = getZoneInfo(zoneKey);
                cachedZoneKey = zoneKey;
                cachedZoneInfo = info;
                if (info.fixedOffset()) {
                    hasTransitionWindow = true;
                    cachedTransitionStart = Long.MIN_VALUE;
                    cachedTransitionEnd = Long.MAX_VALUE;
                    cachedOffsetSeconds = info.fixedOffsetSeconds();
                    return cachedOffsetSeconds;
                }
                // First value after switching zones: compute offset only (1 lookup instead of 3).
                hasTransitionWindow = false;
                cachedOffsetSeconds = info.rules().getOffset(Instant.ofEpochSecond(epochSecond)).getTotalSeconds();
                return cachedOffsetSeconds;
            }

            if (!hasTransitionWindow || epochSecond < cachedTransitionStart || epochSecond >= cachedTransitionEnd) {
                Instant instant = Instant.ofEpochSecond(epochSecond);
                ZoneRules rules = cachedZoneInfo.rules();
                cachedOffsetSeconds = rules.getOffset(instant).getTotalSeconds();
                ZoneOffsetTransition prev = epochSecond < Long.MAX_VALUE
                        ? rules.previousTransition(Instant.ofEpochSecond(epochSecond + 1))
                        : rules.previousTransition(instant);
                ZoneOffsetTransition next = rules.nextTransition(instant);
                cachedTransitionStart = prev == null ? Long.MIN_VALUE : prev.toEpochSecond();
                cachedTransitionEnd = next == null ? Long.MAX_VALUE : next.toEpochSecond();
                hasTransitionWindow = true;
            }
            return cachedOffsetSeconds;
        }
    }

    /**
     * Lightweight {@link SerializableString} wrapping pre-encoded raw UTF-8 JSON bytes
     * so {@link tools.jackson.core.json.UTF8JsonGenerator#writeRawValue(SerializableString)}
     * copies directly into its output buffer without char decoding or escaping.
     */
    private static final class RawUtf8SerializableString
            implements SerializableString
    {
        private final byte[] bytes;
        private final int offset;
        private final int length;
        private String value;

        private RawUtf8SerializableString(byte[] bytes)
        {
            this(bytes, 0, bytes.length);
        }

        private RawUtf8SerializableString(byte[] bytes, int offset, int length)
        {
            this.bytes = bytes;
            this.offset = offset;
            this.length = length;
        }

        @Override
        public String getValue()
        {
            String current = value;
            if (current == null) {
                current = new String(bytes, offset, length, UTF_8);
                value = current;
            }
            return current;
        }

        @Override
        public int charLength()
        {
            return getValue().length();
        }

        @Override
        public char[] asQuotedChars()
        {
            return getValue().toCharArray();
        }

        @Override
        public byte[] asUnquotedUTF8()
        {
            if (offset == 0 && length == bytes.length) {
                return bytes;
            }
            return Arrays.copyOfRange(bytes, offset, offset + length);
        }

        @Override
        public byte[] asQuotedUTF8()
        {
            return asUnquotedUTF8();
        }

        @Override
        public int appendQuotedUTF8(byte[] buffer, int offset)
        {
            return appendUnquotedUTF8(buffer, offset);
        }

        @Override
        public int appendQuoted(char[] buffer, int offset)
        {
            return appendUnquoted(buffer, offset);
        }

        @Override
        public int appendUnquotedUTF8(byte[] buffer, int offset)
        {
            if (offset + length > buffer.length) {
                return -1;
            }
            System.arraycopy(bytes, this.offset, buffer, offset, length);
            return length;
        }

        @Override
        public int appendUnquoted(char[] buffer, int offset)
        {
            String str = getValue();
            int len = str.length();
            if (offset + len > buffer.length) {
                return -1;
            }
            str.getChars(0, len, buffer, offset);
            return len;
        }

        @Override
        public int writeQuotedUTF8(OutputStream out)
                throws IOException
        {
            return writeUnquotedUTF8(out);
        }

        @Override
        public int writeUnquotedUTF8(OutputStream out)
                throws IOException
        {
            out.write(bytes, offset, length);
            return length;
        }

        @Override
        public int putQuotedUTF8(ByteBuffer buffer)
        {
            return putUnquotedUTF8(buffer);
        }

        @Override
        public int putUnquotedUTF8(ByteBuffer buffer)
        {
            if (length > buffer.remaining()) {
                return -1;
            }
            buffer.put(bytes, offset, length);
            return length;
        }
    }
}
