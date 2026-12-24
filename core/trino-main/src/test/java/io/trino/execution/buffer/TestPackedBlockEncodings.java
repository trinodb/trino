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
package io.trino.execution.buffer;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.compress.v3.MalformedInputException;
import io.airlift.compress.v3.lz4.Lz4Compressor;
import io.airlift.slice.DynamicSliceOutput;
import io.airlift.slice.Slice;
import io.airlift.slice.SliceOutput;
import io.trino.FeaturesConfig;
import io.trino.Session;
import io.trino.SystemSessionProperties;
import io.trino.execution.DynamicFilterConfig;
import io.trino.execution.QueryManagerConfig;
import io.trino.execution.TaskManagerConfig;
import io.trino.execution.scheduler.NodeSchedulerConfig;
import io.trino.json.JsonBlock;
import io.trino.memory.MemoryManagerConfig;
import io.trino.memory.NodeMemoryConfig;
import io.trino.metadata.InternalBlockEncodingSerde;
import io.trino.metadata.SessionPropertyManager;
import io.trino.plugin.base.metrics.LongCount;
import io.trino.server.protocol.spooling.SpoolingEnabledConfig;
import io.trino.spi.Page;
import io.trino.spi.block.ArrayBlock;
import io.trino.spi.block.BitArrayBlockEncoding;
import io.trino.spi.block.Bitmap;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.ByteArrayBlock;
import io.trino.spi.block.ByteArrayBlockEncoding;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.Int128ArrayBlock;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.MapBlockEncoding;
import io.trino.spi.block.RowBlock;
import io.trino.spi.block.RowBlockEncoding;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ShortArrayBlock;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.metrics.Metric;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.LongTimestampWithTimeZone;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.spi.variant.Variant;
import io.trino.sql.planner.OptimizerConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import javax.crypto.SecretKey;

import java.lang.foreign.MemorySegment;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.IntFunction;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.block.BlockAssertions.assertBlockEquals;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createRandomBlockForType;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.execution.buffer.PackedBlockFormat.LZ4_MAX_INPUT_BYTES;
import static io.trino.execution.buffer.PackedBlockFormat.MAX_ARRAY_SIZE;
import static io.trino.execution.buffer.PackedBlockFormat.MINI_BLOCK_RAW;
import static io.trino.execution.buffer.PackedBlockFormat.MINI_BLOCK_SIZE;
import static io.trino.execution.buffer.PackedBlockFormat.NATIVE_LZ4;
import static io.trino.execution.buffer.PackedBlockFormat.NATIVE_STORED;
import static io.trino.execution.buffer.PackedBlockFormat.VALIDITY_ALL_VALID;
import static io.trino.execution.buffer.PackedBlockFormat.VALIDITY_BITMAP;
import static io.trino.execution.buffer.PackedBlockFormat.VALUES_PACKED;
import static io.trino.execution.buffer.PackedBlockFormat.VALUES_RAW;
import static io.trino.execution.buffer.PackedBlockFormat.lowBits;
import static io.trino.execution.buffer.PackedBlockFormat.maxPackedBitWidth;
import static io.trino.execution.buffer.PackedValueWriter.MAX_RETAINED_SCRATCH_BYTES;
import static io.trino.execution.buffer.PagesSerdeUtil.SERIALIZED_PAGE_HEADER_SIZE;
import static io.trino.execution.buffer.PagesSerdeUtil.getSerializedPageUncompressedSizeInBytes;
import static io.trino.execution.buffer.PagesSerdeUtil.readRawPage;
import static io.trino.execution.buffer.PagesSerdeUtil.writeRawPage;
import static io.trino.execution.buffer.PagesSerdes.createExchangePagesSerdeFactory;
import static io.trino.metadata.InternalBlockEncodingSerde.TESTING_BLOCK_ENCODING_SERDE;
import static io.trino.operator.PageAssertions.assertPageEquals;
import static io.trino.spi.block.Bitmap.allocateWords;
import static io.trino.spi.block.Bitmap.wordsForBits;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TimeZoneKey.UTC_KEY;
import static io.trino.spi.type.TimestampType.createTimestampType;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MICROS;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.UuidType.UUID;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VariantType.VARIANT;
import static io.trino.testing.PlanTester.TESTING_BLOCK_ENCODING_MANAGER;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.type.JsonType.JSON;
import static io.trino.util.Ciphers.createRandomAesEncryptionKey;
import static io.trino.util.StructuralTestUtil.mapType;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestPackedBlockEncodings
{
    private static final MapType VARCHAR_BIGINT_MAP = mapType(VARCHAR, BIGINT);

    @Test
    public void testBlockShapes()
    {
        List<Codec> codecs = packedCodecs();
        // each type with the encoding its blocks are written with: the packed one if the block class has one, and the
        // default one otherwise
        Map<Type, String> flatTypes = ImmutableMap.<Type, String>builder()
                .put(BOOLEAN, BitArrayBlockEncoding.NAME)
                .put(TINYINT, ByteArrayBlockEncoding.NAME)
                .put(SMALLINT, PackedShortArrayBlockEncoding.NAME)
                .put(INTEGER, PackedIntArrayBlockEncoding.NAME)
                .put(BIGINT, PackedLongArrayBlockEncoding.NAME)
                .put(REAL, PackedIntArrayBlockEncoding.NAME)
                .put(DOUBLE, PackedLongArrayBlockEncoding.NAME)
                .put(createDecimalType(18, 2), PackedLongArrayBlockEncoding.NAME)
                .put(createDecimalType(38, 2), PackedInt128ArrayBlockEncoding.NAME)
                .put(createTimestampType(9), PackedFixed12BlockEncoding.NAME)
                .put(UUID, PackedInt128ArrayBlockEncoding.NAME)
                .put(VARCHAR, PackedVariableWidthBlockEncoding.NAME)
                .put(VARBINARY, PackedVariableWidthBlockEncoding.NAME)
                .buildOrThrow();
        Set<Class<?>> sweptBlockClasses = new HashSet<>();
        for (Map.Entry<Type, String> entry : flatTypes.entrySet()) {
            Type type = entry.getKey();
            ValueBlock sample = createRandomBlockForType(type, 100, 0.1f);
            assertThat(encodingName(sample)).as("encoding of %s", type).isEqualTo(entry.getValue());
            // the encodings see blocks, not types, so the sweep runs once per block class
            if (!sweptBlockClasses.add(sample.getClass())) {
                continue;
            }
            for (float nullRate : ImmutableList.of(0.0f, 0.01f, 0.2f, 0.5f, 0.99f, 1.0f)) {
                for (int positionCount : ImmutableList.of(0, 1, 7, 64, 65, 1024, 1025, 4096)) {
                    // large enough for every rate to produce at least one null; offsets move the validity off word boundaries
                    ValueBlock source = createRandomBlockForType(type, positionCount + 200, nullRate);
                    for (int offset : ImmutableList.of(0, 1, 37, 65)) {
                        assertRoundTrip(codecs, ImmutableList.of(type), new Page(source.getRegion(offset, positionCount)));
                    }
                }
            }
        }

        Map<Type, String> nestedTypes = ImmutableMap.<Type, String>builder()
                .put(new ArrayType(BIGINT), PackedArrayBlockEncoding.NAME)
                .put(new ArrayType(new ArrayType(INTEGER)), PackedArrayBlockEncoding.NAME)
                .put(VARCHAR_BIGINT_MAP, PackedMapBlockEncoding.NAME)
                .put(mapType(BIGINT, new ArrayType(VARCHAR)), PackedMapBlockEncoding.NAME)
                .put(RowType.anonymous(ImmutableList.of(BIGINT, VARCHAR, DOUBLE)), RowBlockEncoding.NAME)
                .put(RowType.anonymous(ImmutableList.of(new ArrayType(SMALLINT), mapType(INTEGER, createDecimalType(38, 0)))), RowBlockEncoding.NAME)
                .buildOrThrow();
        for (Map.Entry<Type, String> entry : nestedTypes.entrySet()) {
            Type type = entry.getKey();
            assertThat(encodingName(createRandomBlockForType(type, 100, 0.1f))).as("encoding of %s", type).isEqualTo(entry.getValue());
            for (float nullRate : ImmutableList.of(0.0f, 0.2f, 0.99f)) {
                for (int positionCount : ImmutableList.of(0, 1, 65, 1025)) {
                    ValueBlock source = createRandomBlockForType(type, positionCount + 70, nullRate);
                    for (int offset : ImmutableList.of(0, 37, 65)) {
                        assertRoundTrip(codecs, ImmutableList.of(type), new Page(source.getRegion(offset, positionCount)));
                    }
                }
            }
        }
    }

    @Test
    public void testIntegerBitWidthsAndExtremes()
    {
        List<Codec> codecs = packedCodecs();

        // integer extremes, every packed bit width and the first raw one over partial, full and one more than full
        // mini-blocks; the INTEGER and SMALLINT columns take the low bits
        List<long[]> integerRuns = new ArrayList<>(ImmutableList.of(
                new long[] {Long.MIN_VALUE, Long.MAX_VALUE},
                new long[] {Long.MIN_VALUE, Long.MIN_VALUE + 1, -1, 0, 1},
                alternating(1500, Long.MIN_VALUE, Long.MAX_VALUE),
                alternating(2049, Long.MIN_VALUE, 0),
                alternating(1500, Integer.MIN_VALUE, Integer.MAX_VALUE),
                alternating(1500, Short.MIN_VALUE, Short.MAX_VALUE)));
        Random random = new Random(17);
        for (int bitWidth = 0; bitWidth <= maxPackedBitWidth(Long.BYTES) + 1; bitWidth++) {
            long mask = lowBits(bitWidth);
            for (int positionCount : ImmutableList.of(MINI_BLOCK_SIZE - 1, MINI_BLOCK_SIZE, MINI_BLOCK_SIZE + 1)) {
                long[] values = new long[positionCount];
                Arrays.setAll(values, _ -> -1000 + (random.nextLong() & mask));
                // each mini-block holds the minimum and the maximum, so it takes exactly this width
                for (int start = 0; start + 1 < positionCount; start += MINI_BLOCK_SIZE) {
                    values[start] = -1000;
                    values[start + 1] = -1000 + mask;
                }
                integerRuns.add(values);
            }
        }
        for (long[] values : integerRuns) {
            int[] ints = new int[values.length];
            short[] shorts = new short[values.length];
            for (int position = 0; position < values.length; position++) {
                ints[position] = (int) values[position];
                shorts[position] = (short) values[position];
            }
            assertRoundTrip(codecs, ImmutableList.of(BIGINT, INTEGER, SMALLINT), new Page(
                    new LongArrayBlock(values.length, Optional.empty(), values),
                    new IntArrayBlock(values.length, Optional.empty(), ints),
                    new ShortArrayBlock(values.length, Optional.empty(), shorts)));
        }

        // doubles keep their raw bits, including NaN payloads and the sign of zero
        long[] doubleBits = {Double.doubleToRawLongBits(Double.NaN), 0x7FF8_0000_0000_0001L, Double.doubleToRawLongBits(-0.0)};
        // BIGINT compares the raw bits, since DOUBLE equality treats every NaN payload as equal
        Block doubles = new LongArrayBlock(doubleBits.length, Optional.empty(), doubleBits);
        assertRoundTrip(codecs, ImmutableList.of(BIGINT, DOUBLE), new Page(doubles, doubles));
    }

    @Test
    public void testDecimalsAndTimestamps()
    {
        List<Codec> codecs = packedCodecs();

        // decimals whose high words sign extend the low words, then one that does not, with and without nulls
        long[] lowWords = new long[1024];
        Arrays.setAll(lowWords, position -> (position % 2 == 0) ? position * 1000L : -position * 1000L);
        lowWords[1] = Long.MIN_VALUE;
        long[] decimals = signExtendedDecimals(lowWords);
        long[] wideDecimals = decimals.clone();
        wideDecimals[100] = 1;
        long[] everyThirdNull = allocateWords(1024, true);
        for (int position = 0; position < 1024; position += 3) {
            Bitmap.clear(everyThirdNull, 0, position);
        }
        for (long[] values : ImmutableList.of(decimals, wideDecimals)) {
            for (Optional<long[]> valid : ImmutableList.of(Optional.<long[]>empty(), Optional.of(everyThirdNull))) {
                assertRoundTrip(codecs, ImmutableList.of(createDecimalType(38, 0)), new Page(new Int128ArrayBlock(1024, valid, values)));
            }
        }

        assertRoundTrip(codecs, ImmutableList.of(TIMESTAMP_TZ_MICROS), new Page(timestampsWithTimeZone(4096, 7)));
    }

    @Test
    public void testTextAndJson()
    {
        List<Codec> codecs = packedCodecs();

        // empty, multibyte, null and long values
        List<String> strings = new ArrayList<>(ImmutableList.of("", "héllo_世界_🚀", "x".repeat(100_000)));
        strings.add(null);
        strings.addAll(iterate(2000, value -> "value_" + value));
        Block text = createStringsBlock(strings);
        BlockBuilder json = JSON.createBlockBuilder(null, strings.size());
        for (int position = 0; position < strings.size(); position++) {
            if (position % 11 == 0) {
                json.appendNull();
            }
            else {
                JSON.writeString(json, "{\"id\":" + position + ",\"tags\":[\"a\",\"b\"]}");
            }
        }
        Page textPage = new Page(text, text, json.build());
        assertThat(encodingName(textPage.getBlock(2))).isEqualTo(PackedJsonBlockEncoding.NAME);
        List<Type> textTypes = ImmutableList.of(VARCHAR, VARBINARY, JSON);
        assertRoundTrip(codecs, textTypes, textPage);
        assertRoundTrip(codecs, textTypes, textPage.getRegion(3, 1));
        assertRoundTrip(codecs, textTypes, textPage.getRegion(2, 1001));
    }

    @Test
    public void testDictionariesAndRunLength()
    {
        List<Codec> codecs = packedCodecs();

        // unused entries, a region, a constant mini-block, identity ids, ids wider than 16 bits, and nested dictionaries
        Block dictionary = createStringsBlock("apple", "banana", null, "cherry", "date", "elderberry", "fig");
        int[] ids = new int[4096];
        Arrays.setAll(ids, position -> position < 1024 ? 1 : position % 3);
        Block largeDictionary = createStringsBlock(iterate(70_000, value -> "entry_" + value));
        int[] largeIds = new int[100_000];
        Random random = new Random(17);
        Arrays.setAll(largeIds, _ -> random.nextInt(70_000));
        Type rowType = RowType.anonymous(ImmutableList.of(BIGINT, VARCHAR));
        Type arrayType = new ArrayType(BIGINT);
        int[] nestedIds = new int[1000];
        Arrays.setAll(nestedIds, position -> (position * 7) % 50);
        assertThat(encodingName(DictionaryBlock.create(ids.length, dictionary, ids))).isEqualTo(PackedDictionaryBlockEncoding.NAME);
        assertRoundTrip(codecs, ImmutableList.of(VARCHAR), new Page(DictionaryBlock.create(ids.length, dictionary, ids)));
        assertRoundTrip(codecs, ImmutableList.of(VARCHAR), new Page(DictionaryBlock.create(ids.length, dictionary, ids).getRegion(37, 1025)));
        assertRoundTrip(codecs, ImmutableList.of(VARCHAR), new Page(DictionaryBlock.create(7, dictionary, new int[] {0, 1, 2, 3, 4, 5, 6})));
        assertRoundTrip(codecs, ImmutableList.of(VARCHAR), new Page(DictionaryBlock.create(largeIds.length, largeDictionary, largeIds)));
        assertRoundTrip(codecs, ImmutableList.of(rowType, arrayType), new Page(
                DictionaryBlock.create(nestedIds.length, createRandomBlockForType(rowType, 50, 0.1f), nestedIds),
                DictionaryBlock.create(nestedIds.length, createRandomBlockForType(arrayType, 50, 0.1f), nestedIds)));

        // run length blocks, including one of a null and one of a map, and a page without channels
        Block map = createRandomBlockForType(VARCHAR_BIGINT_MAP, 1, 0.0f);
        for (int positionCount : ImmutableList.of(0, 1, 5000)) {
            assertRoundTrip(codecs, ImmutableList.of(BIGINT, VARCHAR, VARCHAR_BIGINT_MAP), new Page(
                    positionCount,
                    RunLengthEncodedBlock.create(createLongsBlock(9876543210123L), positionCount),
                    RunLengthEncodedBlock.create(createStringsBlock((String) null), positionCount),
                    RunLengthEncodedBlock.create(map, positionCount)));
        }
        assertRoundTrip(codecs, ImmutableList.of(), new Page(100));

        // run length blocks hold one value whatever their position count
        int hugeCount = 1_000_000_000;
        for (Codec codec : codecs) {
            RunLengthEncodedBlock actual = (RunLengthEncodedBlock) codec.roundTrip(new Page(hugeCount, RunLengthEncodedBlock.create(createLongsBlock(7L), hugeCount))).getBlock(0);
            assertThat(actual.getPositionCount()).isEqualTo(hugeCount);
            assertBlockEquals(BIGINT, actual.getValue(), createLongsBlock(7L));
        }
    }

    @Test
    public void testNestedContainersAndNullMaps()
    {
        List<Codec> codecs = packedCodecs();

        // dictionaries and run length blocks below arrays, maps and rows
        int[] offsets = new int[201];
        Arrays.setAll(offsets, array -> array * 5);
        Block dictionaryElements = DictionaryBlock.create(1000, createLongSequenceBlock(0, 10), IntStream.range(0, 1000).map(position -> position % 10).toArray());
        Block runLengthValues = RunLengthEncodedBlock.create(createLongsBlock(42L), 1000);
        assertRoundTrip(codecs, ImmutableList.of(new ArrayType(BIGINT), VARCHAR_BIGINT_MAP, RowType.anonymous(ImmutableList.of(BIGINT, BIGINT))), new Page(
                ArrayBlock.fromElementBlock(200, Optional.empty(), offsets, dictionaryElements),
                VARCHAR_BIGINT_MAP.createBlockFromKeyValue(Optional.empty(), offsets, createStringsBlock(iterate(1000, entry -> "key_" + entry)), runLengthValues),
                RowBlock.fromFieldBlocks(200, new Block[] {dictionaryElements.getRegion(0, 200), runLengthValues.getRegion(0, 200)})));

        // a null map that owns entries is written without them
        long[] firstNull = allocateWords(2, true);
        Bitmap.clear(firstNull, 0, 0);
        Block nullMapWithEntries = VARCHAR_BIGINT_MAP.createBlockFromKeyValue(Optional.of(firstNull), new int[] {0, 2, 3}, createStringsBlock("a", "b", "c"), createLongsBlock(1L, 2L, 3L));
        assertRoundTrip(codecs, ImmutableList.of(VARCHAR_BIGINT_MAP), new Page(nullMapWithEntries));

        // null text that owns bytes is written without them
        Block nullTextWithBytes = new VariableWidthBlock(2, utf8Slice("abc"), new int[] {0, 2, 3}, Optional.of(firstNull));
        Block nullJsonWithBytes = new JsonBlock(2, Optional.of(firstNull), new int[] {0, 2, 3}, utf8Slice("[]1"));
        assertRoundTrip(codecs, ImmutableList.of(VARCHAR, JSON), new Page(nullTextWithBytes, nullJsonWithBytes));

        // ROW(ARRAY(MAP(VARCHAR, ROW(BIGINT, VARIANT))))
        MapType variantMapType = mapType(VARCHAR, RowType.anonymous(ImmutableList.of(BIGINT, VARIANT)));
        BlockBuilder variants = VARIANT.createBlockBuilder(null, 300);
        for (int entry = 0; entry < 300; entry++) {
            switch (entry % 4) {
                case 0 -> VARIANT.writeObject(variants, Variant.ofLong(entry * 1_000_003L));
                case 1 -> VARIANT.writeObject(variants, Variant.ofString("value_" + entry));
                case 2 -> VARIANT.writeObject(variants, Variant.ofDouble(entry / 7.0));
                default -> variants.appendNull();
            }
        }
        int[] mapOffsets = new int[101];
        Arrays.setAll(mapOffsets, mapIndex -> mapIndex * 3);
        Block maps = variantMapType.createBlockFromKeyValue(
                Optional.empty(),
                mapOffsets,
                createStringsBlock(iterate(300, entry -> "key_" + entry)),
                RowBlock.fromFieldBlocks(300, new Block[] {createLongSequenceBlock(0, 300), variants.build()}));
        int[] arrayOffsets = new int[41];
        Arrays.setAll(arrayOffsets, array -> array * 2 + array / 2);
        Block rows = RowBlock.fromFieldBlocks(40, new Block[] {ArrayBlock.fromElementBlock(40, Optional.empty(), arrayOffsets, maps.getRegion(0, arrayOffsets[40]))});
        List<Type> rowTypes = ImmutableList.of(RowType.anonymous(ImmutableList.of(new ArrayType(variantMapType))));
        assertRoundTrip(codecs, rowTypes, new Page(rows));
        assertRoundTrip(codecs, rowTypes, new Page(rows.getRegion(7, 21)));
    }

    @Test
    public void testInteroperability()
    {
        // nodes read each other's pages whatever their exchange.packed-block-encodings.enabled setting
        List<Type> types = ImmutableList.of(BIGINT, INTEGER, createDecimalType(38, 0), VARCHAR, new ArrayType(INTEGER), VARCHAR_BIGINT_MAP, VARCHAR);
        Page page = new Page(
                createLongSequenceBlock(0, 3000),
                createRandomBlockForType(INTEGER, 3000, 0.1f),
                createRandomBlockForType(createDecimalType(38, 0), 3000, 0.1f),
                createStringsBlock(iterate(3000, value -> "{\"event\":\"page_view\",\"slot\":" + (value % 16) + "}")),
                createRandomBlockForType(new ArrayType(INTEGER), 3000, 0.1f),
                createRandomBlockForType(VARCHAR_BIGINT_MAP, 3000, 0.1f),
                DictionaryBlock.create(3000, createStringsBlock("a", "b", "c"), IntStream.range(0, 3000).map(position -> position % 3).toArray()));
        // before a round trip builds the map hash tables, which the default map encoding writes
        int stockUncompressedSize = getSerializedPageUncompressedSizeInBytes(new PagesSerdeFactory(TESTING_BLOCK_ENCODING_SERDE, CompressionCodec.NONE, false).createSerializer(Optional.empty()).serialize(page));
        for (CompressionCodec compressionCodec : CompressionCodec.values()) {
            for (Optional<SecretKey> key : ImmutableList.of(Optional.<SecretKey>empty(), Optional.of(createRandomAesEncryptionKey()))) {
                PagesSerdeFactory packed = new PagesSerdeFactory(TESTING_BLOCK_ENCODING_SERDE, compressionCodec, true);
                PagesSerdeFactory stock = new PagesSerdeFactory(TESTING_BLOCK_ENCODING_SERDE, compressionCodec, false);
                PageSerializer packedSerializer = packed.createSerializer(key);
                // the page reports the size of its values at native width and uncompressed, as with the default
                // encodings, which fault tolerant execution sizes tasks by
                assertThat(getSerializedPageUncompressedSizeInBytes(packedSerializer.serialize(page))).isBetween(stockUncompressedSize, stockUncompressedSize + stockUncompressedSize / 50);
                assertRoundTrip(ImmutableList.of(new Codec(packedSerializer, stock.createDeserializer(key))), types, page);
                assertRoundTrip(ImmutableList.of(new Codec(stock.createSerializer(key), packed.createDeserializer(key))), types, page);
                assertThat(packedBlocks(packedSerializer)).isGreaterThanOrEqualTo(types.size());
            }
        }
    }

    @Test
    public void testConfigPropertySelectsPackedEncodings()
    {
        for (boolean enabled : ImmutableList.of(true, false)) {
            Session session = testSessionBuilder(new SessionPropertyManager(new SystemSessionProperties(
                    new QueryManagerConfig(),
                    new SpoolingEnabledConfig(),
                    new TaskManagerConfig(),
                    new MemoryManagerConfig(),
                    new FeaturesConfig().setExchangePackedBlockEncodingsEnabled(enabled),
                    new OptimizerConfig(),
                    new NodeMemoryConfig(),
                    new DynamicFilterConfig(),
                    new NodeSchedulerConfig()))).build();
            PageSerializer serializer = createExchangePagesSerdeFactory(TESTING_BLOCK_ENCODING_SERDE, session).createSerializer(Optional.empty());
            serializer.serialize(new Page(createLongSequenceBlock(0, 100)));
            Metric<?> packedBlocks = serializer.getMetrics().getMetrics().get("exchangeSerializerPackedBlocks");
            if (enabled) {
                assertThat(packedBlocks).isInstanceOfSatisfying(LongCount.class, count -> assertThat(count.getTotal()).isEqualTo(1));
            }
            else {
                assertThat(packedBlocks).isNull();
            }
        }
    }

    @Test
    public void testValuesArePacked()
    {
        int positionCount = 4096;

        // ten bits per value, and an outlier widens only its own mini-block to native width
        long[] values = new long[positionCount];
        Arrays.setAll(values, position -> 1_000_000 + position);
        int smallSize = packedSize(new LongArrayBlock(positionCount, Optional.empty(), values.clone()));
        values[1500] = Long.MAX_VALUE;
        int outlierSize = packedSize(new LongArrayBlock(positionCount, Optional.empty(), values));
        assertThat(smallSize).isLessThan(positionCount * 10 / 8 + 100);
        assertThat(outlierSize - smallSize).isBetween(MINI_BLOCK_SIZE * 6, MINI_BLOCK_SIZE * Long.BYTES);

        // decimals that fit in 64 bits send only their low words
        long[] decimals = signExtendedDecimals(LongStream.range(0, positionCount).map(position -> -position).toArray());
        assertThat(packedSize(new Int128ArrayBlock(positionCount, Optional.empty(), decimals))).isLessThan(positionCount * 10 / 8 + 100);

        // clustered instants pack, and only the picoseconds of the millisecond are sent at native width
        assertThat(packedSize(timestampsWithTimeZone(positionCount, 5))).isLessThan(positionCount * 9);

        // three bits per dictionary id
        int[] ids = new int[positionCount];
        Arrays.setAll(ids, position -> (position * 5) % 7);
        assertThat(packedSize(DictionaryBlock.create(positionCount, createStringsBlock(iterate(7, value -> "value_" + value)), ids))).isLessThan(positionCount * 3 / 8 + 200);

        // a null costs only its validity bit, whether the values pack or not
        List<Block> blocks = new ArrayList<>();
        for (Type type : ImmutableList.of(SMALLINT, INTEGER, BIGINT, DOUBLE, createDecimalType(38, 2), createTimestampType(9), UUID, VARCHAR)) {
            for (float nullRate : ImmutableList.of(0.01f, 0.2f, 0.9f)) {
                blocks.add(createRandomBlockForType(type, positionCount, nullRate));
            }
        }
        long[] sparseNulls = allocateWords(positionCount, true);
        long[] denseNulls = allocateWords(positionCount, true);
        for (int position = 0; position < positionCount; position += 2) {
            Bitmap.clear(denseNulls, 0, position);
            if (position % 100 == 0) {
                Bitmap.clear(sparseNulls, 0, position);
            }
        }
        // the null at position 0 holds a value that does not fit in 64 bits
        decimals[0] = 1;
        blocks.add(new LongArrayBlock(positionCount, Optional.of(sparseNulls), sequence(positionCount)));
        blocks.add(new Int128ArrayBlock(positionCount, Optional.of(denseNulls), decimals));
        for (Block block : blocks) {
            int[] nonNullPositions = IntStream.range(0, positionCount).filter(position -> !block.isNull(position)).toArray();
            assertThat(packedSize(block))
                    .as("packed size of %s with %s nulls", block.getClass().getSimpleName(), positionCount - nonNullPositions.length)
                    .isEqualTo(packedSize(block.copyPositions(nonNullPositions, 0, nonNullPositions.length)) + wordsForBits(positionCount) * Long.BYTES);
        }
    }

    @Test
    public void testCompressionBacksOff()
    {
        List<String> compressibleValues = iterate(2000, value -> "{\"event\":\"page_view\",\"region\":\"us-west-2\",\"slot\":" + (value % 16) + "}");
        Block compressible = createStringsBlock(compressibleValues);
        Random random = new Random(7);
        Block incompressible = createStringsBlock(iterate(2000, _ -> new java.util.UUID(random.nextLong(), random.nextLong()).toString()));
        int textBytes = compressibleValues.stream().mapToInt(value -> utf8Slice(value).length()).sum();
        PageSerializer serializer = new PagesSerdeFactory(TESTING_BLOCK_ENCODING_SERDE, CompressionCodec.NONE, true).createSerializer(Optional.empty());

        // a rejected column skips the next 8 attempts, then 8 again after a success, and 16 after a second rejection
        for (int skippedAttempts : ImmutableList.of(8, 8)) {
            serializer.serialize(new Page(incompressible));
            for (int page = 0; page < skippedAttempts; page++) {
                assertThat(serializer.serialize(new Page(compressible)).length()).isGreaterThan(textBytes);
            }
            assertThat(serializer.serialize(new Page(compressible)).length()).isLessThan(textBytes / 3);
        }
        for (int page = 0; page < 1 + 8 + 1; page++) {
            serializer.serialize(new Page(incompressible));
        }
        for (int page = 0; page < 16; page++) {
            assertThat(serializer.serialize(new Page(compressible)).length()).isGreaterThan(textBytes);
        }
        assertThat(serializer.serialize(new Page(compressible)).length()).isLessThan(textBytes / 3);

        // each column backs off on its own
        PageSerializer twoColumns = new PagesSerdeFactory(TESTING_BLOCK_ENCODING_SERDE, CompressionCodec.NONE, true).createSerializer(Optional.empty());
        int incompressibleSize = twoColumns.serialize(new Page(incompressible)).length();
        for (int page = 0; page < 3; page++) {
            assertThat(twoColumns.serialize(new Page(incompressible, compressible)).length()).isLessThan(incompressibleSize + textBytes / 3);
        }
    }

    @Test
    public void testPageCompression()
    {
        // under LZ4 the page is still compressed where the encodings leave values uncompressed, as with a default
        // encoding or values too short to sample, so such pages are as small as with the default encodings, apart from
        // the longer packed encoding names and markers
        byte[] sparseOnes = new byte[65_536];
        for (int position = 0; position < sparseOnes.length; position += 50) {
            sparseOnes[position] = 1;
        }
        long[] doubles = new long[64];
        Arrays.setAll(doubles, position -> Double.doubleToLongBits(position % 11 / 100.0));
        for (Block block : ImmutableList.of(new ByteArrayBlock(sparseOnes.length, Optional.empty(), sparseOnes), new LongArrayBlock(doubles.length, Optional.empty(), doubles))) {
            Page page = new Page(block);
            assertThat(serializedSize(CompressionCodec.LZ4, true, page))
                    .as("packed LZ4 page of %s", block.getClass().getSimpleName())
                    .isLessThanOrEqualTo(serializedSize(CompressionCodec.LZ4, false, page) + 16);
        }

        // under ZSTD the encodings only pack, and ZSTD compresses the whole page: values already LZ4 compressed by the
        // encodings would leave it little to find
        Random random = new Random(7);
        Page text = new Page(createStringsBlock(iterate(4096, _ -> "order " + random.nextInt(1000) + " shipped to region " + random.nextInt(50))));
        assertThat(serializedSize(CompressionCodec.ZSTD, true, text)).isLessThan(serializedSize(CompressionCodec.LZ4, true, text) * 2 / 3);
    }

    @Test
    public void testMalformedBlocks()
    {
        // bit widths wider than the writer packs that are not the raw marker
        for (String encoding : ImmutableList.of(PackedLongArrayBlockEncoding.NAME, PackedIntArrayBlockEncoding.NAME, PackedShortArrayBlockEncoding.NAME)) {
            int nativeBytes = switch (encoding) {
                case PackedLongArrayBlockEncoding.NAME -> Long.BYTES;
                case PackedIntArrayBlockEncoding.NAME -> Integer.BYTES;
                default -> Short.BYTES;
            };
            for (int bitWidth : ImmutableList.of(maxPackedBitWidth(nativeBytes) + 1, 64, MINI_BLOCK_RAW - 1)) {
                assertCorrupt(encoding, "invalid bit width", output -> {
                    output.writeInt(4);
                    output.writeByte(VALIDITY_ALL_VALID);
                    output.writeByte(VALUES_PACKED);
                    output.writeByte(bitWidth);
                    output.writeLong(0);
                    output.writeLongs(new long[64]);
                });
            }
        }

        // counts past the largest array, also of the values or offsets they derive, fail before anything is allocated
        for (int positionCount : ImmutableList.of(-1, Integer.MAX_VALUE)) {
            assertCorrupt(PackedLongArrayBlockEncoding.NAME, "exceeds the maximum array size", output -> output.writeInt(positionCount));
        }
        assertCorrupt(PackedFixed12BlockEncoding.NAME, "exceeds the maximum array size", output -> output.writeInt(MAX_ARRAY_SIZE / 3 + 1));
        assertCorrupt(PackedInt128ArrayBlockEncoding.NAME, "exceeds the maximum array size", output -> output.writeInt(MAX_ARRAY_SIZE / 2 + 1));
        for (String encoding : ImmutableList.of(PackedVariableWidthBlockEncoding.NAME, PackedJsonBlockEncoding.NAME, PackedArrayBlockEncoding.NAME, PackedMapBlockEncoding.NAME)) {
            assertCorrupt(encoding, "exceeds the maximum array size", output -> output.writeInt(MAX_ARRAY_SIZE));
        }
        // counts that fit, without the headers after them, fail on reading the headers before the values are allocated
        assertThatThrownBy(() -> readBlock(PackedInt128ArrayBlockEncoding.NAME, output -> output.writeInt(MAX_ARRAY_SIZE / 2)))
                .isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> readBlock(PackedVariableWidthBlockEncoding.NAME, output -> {
            output.writeInt(MAX_ARRAY_SIZE - 1);
            output.writeByte(VALIDITY_ALL_VALID);
        })).isInstanceOf(IndexOutOfBoundsException.class);
        // LZ4 values and text past the LZ4 limit fail before the values are allocated
        assertCorrupt(PackedLongArrayBlockEncoding.NAME, "exceed the LZ4 limit", output -> writeLz4Longs(output, LZ4_MAX_INPUT_BYTES / Long.BYTES + 1, 0, new byte[0]));
        assertCorrupt(PackedVariableWidthBlockEncoding.NAME, "exceed the LZ4 limit", output -> {
            output.writeInt(1);
            output.writeByte(VALIDITY_ALL_VALID);
            output.writeByte(VALUES_RAW);
            output.writeByte(NATIVE_STORED);
            output.writeInt(LZ4_MAX_INPUT_BYTES + 1);
            output.writeByte(NATIVE_LZ4);
        });
        assertCorrupt(PackedInt128ArrayBlockEncoding.NAME, "unknown Int128 encoding", output -> {
            output.writeInt(MAX_ARRAY_SIZE / 2);
            output.writeByte(VALIDITY_ALL_VALID);
            output.writeByte(2);
        });
        // an empty packed map holds an empty default map block
        assertCorrupt(PackedMapBlockEncoding.NAME, "empty map block has 3 positions", output -> {
            output.writeInt(0);
            new MapBlockEncoding().writeBlock(TESTING_BLOCK_ENCODING_SERDE, output, createRandomBlockForType(VARCHAR_BIGINT_MAP, 3, 0.0f));
        });

        // dictionary ids out of range
        for (int badId : ImmutableList.of(-1, 2)) {
            assertCorrupt(PackedDictionaryBlockEncoding.NAME, "out of range", output -> {
                output.writeInt(4);
                TESTING_BLOCK_ENCODING_SERDE.writeBlock(output, createLongsBlock(7L, 8L));
                output.writeByte(VALUES_RAW);
                output.writeByte(NATIVE_STORED);
                output.writeInts(new int[] {0, 1, badId, 1});
            });
        }

        // negative text length, and text past the largest array
        for (int[] lengths : ImmutableList.of(new int[] {1, -1}, new int[] {Integer.MAX_VALUE, Integer.MAX_VALUE})) {
            assertCorrupt(PackedVariableWidthBlockEncoding.NAME, "invalid length", output -> {
                output.writeInt(2);
                output.writeByte(VALIDITY_BITMAP);
                output.writeLong(-1);
                output.writeByte(VALUES_RAW);
                output.writeByte(NATIVE_STORED);
                output.writeInts(lengths);
            });
        }

        // LZ4 values: compressed length out of range, decompressed length that differs from the count, and invalid data
        for (int compressedLength : ImmutableList.of(-1, 1024 * Long.BYTES * 2)) {
            assertCorrupt(PackedLongArrayBlockEncoding.NAME, "invalid compressed length", output -> writeLz4Longs(output, 1024, compressedLength, new byte[0]));
        }
        byte[] halfLength = lz4(new byte[512 * Long.BYTES]);
        assertCorrupt(PackedLongArrayBlockEncoding.NAME, "does not match", output -> writeLz4Longs(output, 1024, halfLength.length, halfLength));
        byte[] invalid = new byte[100];
        Arrays.fill(invalid, (byte) 0xFF);
        assertThatThrownBy(() -> readBlock(PackedLongArrayBlockEncoding.NAME, output -> writeLz4Longs(output, 1024, invalid.length, invalid)))
                .isInstanceOf(MalformedInputException.class);

        // a null map with entries
        assertCorrupt(PackedMapBlockEncoding.NAME, "null map has entries", output -> {
            output.writeInt(1);
            TESTING_BLOCK_ENCODING_SERDE.writeType(output, VARCHAR_BIGINT_MAP);
            output.writeByte(VALIDITY_BITMAP);
            output.writeLong(0);
            output.writeByte(VALUES_RAW);
            output.writeByte(NATIVE_STORED);
            output.writeInt(1);
            TESTING_BLOCK_ENCODING_SERDE.writeBlock(output, createStringsBlock("key"));
            TESTING_BLOCK_ENCODING_SERDE.writeBlock(output, createLongsBlock(1L));
        });
    }

    @Test
    public void testCorruptPages()
    {
        // pages of one block, so bytes a corruption shifts are read only as values; in a longer page they would be read
        // as the name length of the next block, which the engine serde allocates, as the default encodings do
        long[] decimals = signExtendedDecimals(LongStream.range(0, 300).map(position -> -position * 1000L).toArray());
        List<Block> blocks = ImmutableList.of(
                createRandomBlockForType(BIGINT, 300, 0.1f),
                nullableSequence(300),
                createRandomBlockForType(INTEGER, 300, 0.1f),
                createRandomBlockForType(SMALLINT, 300, 0.1f),
                createRandomBlockForType(createDecimalType(38, 2), 300, 0.1f),
                new Int128ArrayBlock(300, Optional.empty(), decimals),
                timestampsWithTimeZone(300, 3),
                createStringsBlock(iterate(300, value -> "{\"event\":\"page_view\",\"slot\":" + (value % 16) + "}")),
                DictionaryBlock.create(300, createStringsBlock("a", "b", "c"), IntStream.range(0, 300).map(position -> position % 3).toArray()));
        for (Block block : blocks) {
            DynamicSliceOutput output = new DynamicSliceOutput(1024);
            writeRawPage(new Page(block), output, ((InternalBlockEncodingSerde) TESTING_BLOCK_ENCODING_SERDE).createPackedWriteSerde(true));
            Slice page = output.slice();
            for (int length = 0; length < page.length(); length++) {
                assertThat(readsCorruptPage(page.slice(0, length), block.getPositionCount()))
                        .as("%s truncated to %s of %s bytes", block.getClass().getSimpleName(), length, page.length())
                        .isFalse();
            }
            // a flipped low bit turns each marker into another and widens or narrows a bit width, and grows a count by
            // at most 2^24, which bounds what the readers allocate
            for (int index = 0; index < page.length(); index++) {
                Slice flipped = page.copy();
                flipped.setByte(index, flipped.getByte(index) ^ 1);
                readsCorruptPage(flipped, block.getPositionCount());
            }
        }
    }

    @Test
    public void testMemoryAccounting()
    {
        PageSerializer serializer = new PagesSerdeFactory(TESTING_BLOCK_ENCODING_SERDE, CompressionCodec.LZ4, true).createSerializer(Optional.empty());
        serializer.serialize(new Page(createRandomBlockForType(BIGINT, 1000, 0.1f), createRandomBlockForType(VARCHAR, 1000, 0.1f)));
        long baseline = serializer.getRetainedSizeInBytes();

        // nullable values are gathered in scratch, which the retained size reports, and which is released once it grows
        // past the retention limit
        int retainedCount = MAX_RETAINED_SCRATCH_BYTES / Long.BYTES * 3 / 4;
        serializer.serialize(new Page(nullableSequence(retainedCount)));
        long retained = serializer.getRetainedSizeInBytes();
        assertThat(retained).isGreaterThan(baseline + (long) retainedCount * Long.BYTES / 2);
        serializer.serialize(new Page(nullableSequence(MAX_RETAINED_SCRATCH_BYTES / Long.BYTES * 2)));
        assertThat(serializer.getRetainedSizeInBytes()).isLessThan(retained - (long) retainedCount * Long.BYTES / 2);
    }

    /// Reads a corrupt page, and returns whether its blocks read, in which case they must be consistent enough for the
    /// default encodings to write them again. Like the default encodings, the readers may fail with any runtime
    /// exception, but they check the arrays they index.
    private static boolean readsCorruptPage(Slice page, int positionCount)
    {
        Page read;
        try {
            read = readRawPage(positionCount, page.getInput(), TESTING_BLOCK_ENCODING_SERDE);
        }
        catch (RuntimeException e) {
            assertThat(e).isNotInstanceOf(ArrayIndexOutOfBoundsException.class);
            return false;
        }
        writeRawPage(read, new DynamicSliceOutput(1024), TESTING_BLOCK_ENCODING_SERDE);
        return true;
    }

    private static Block nullableSequence(int positionCount)
    {
        long[] valid = allocateWords(positionCount, true);
        Bitmap.clear(valid, 0, 0);
        return new LongArrayBlock(positionCount, Optional.of(valid), sequence(positionCount));
    }

    private static long[] sequence(int count)
    {
        long[] values = new long[count];
        Arrays.setAll(values, position -> position);
        return values;
    }

    private static Block timestampsWithTimeZone(int positionCount, long seed)
    {
        Random random = new Random(seed);
        BlockBuilder builder = TIMESTAMP_TZ_MICROS.createBlockBuilder(null, positionCount);
        for (int position = 0; position < positionCount; position++) {
            if (position % 7 == 3) {
                builder.appendNull();
                continue;
            }
            long epochMillis = 1_700_000_000_000L + position * 1000L + random.nextInt(1000);
            TIMESTAMP_TZ_MICROS.writeObject(builder, LongTimestampWithTimeZone.fromEpochMillisAndFraction(epochMillis, random.nextInt(1000) * 1_000_000, UTC_KEY));
        }
        return builder.build();
    }

    /// Returns decimals of the given low words, whose high words sign extend them.
    private static long[] signExtendedDecimals(long[] lowWords)
    {
        long[] decimals = new long[lowWords.length * 2];
        for (int position = 0; position < lowWords.length; position++) {
            decimals[position * 2] = lowWords[position] >> 63;
            decimals[position * 2 + 1] = lowWords[position];
        }
        return decimals;
    }

    private static long[] alternating(int count, long first, long second)
    {
        long[] values = new long[count];
        Arrays.setAll(values, position -> (position % 2 == 0) ? first : second);
        return values;
    }

    private static List<String> iterate(int count, IntFunction<String> value)
    {
        return IntStream.range(0, count).mapToObj(value).toList();
    }

    /// Returns the size of the block written by its packed encoding alone, which does not compress.
    private static int packedSize(Block block)
    {
        DynamicSliceOutput output = new DynamicSliceOutput(1024);
        TESTING_BLOCK_ENCODING_MANAGER.getPackedBlockEncodingByBlockClass(block.getClass()).writeBlock(TESTING_BLOCK_ENCODING_SERDE, output, block);
        return output.size();
    }

    private static int serializedSize(CompressionCodec compressionCodec, boolean packedBlockEncodings, Page page)
    {
        return new PagesSerdeFactory(TESTING_BLOCK_ENCODING_SERDE, compressionCodec, packedBlockEncodings).createSerializer(Optional.empty()).serialize(page).length();
    }

    /// Returns the name of the encoding a packed serializer writes the block with, which follows the page header and
    /// the channel count.
    private static String encodingName(Block block)
    {
        Slice page = new PagesSerdeFactory(TESTING_BLOCK_ENCODING_SERDE, CompressionCodec.NONE, true).createSerializer(Optional.empty()).serialize(new Page(block));
        int nameLengthOffset = SERIALIZED_PAGE_HEADER_SIZE + Integer.BYTES;
        return page.slice(nameLengthOffset + Integer.BYTES, page.getInt(nameLengthOffset)).toStringUtf8();
    }

    private static long packedBlocks(PageSerializer serializer)
    {
        return ((LongCount) serializer.getMetrics().getMetrics().get("exchangeSerializerPackedBlocks")).getTotal();
    }

    private static byte[] lz4(byte[] input)
    {
        Lz4Compressor compressor = Lz4Compressor.create();
        byte[] output = new byte[compressor.maxCompressedLength(input.length)];
        int length = compressor.compress(MemorySegment.ofArray(input), MemorySegment.ofArray(output));
        return Arrays.copyOf(output, length);
    }

    private static void writeLz4Longs(SliceOutput output, int positionCount, int compressedLength, byte[] compressed)
    {
        output.writeInt(positionCount);
        output.writeByte(VALIDITY_ALL_VALID);
        output.writeByte(VALUES_RAW);
        output.writeByte(NATIVE_LZ4);
        output.writeInt(compressedLength);
        output.writeBytes(compressed);
    }

    private static void assertCorrupt(String encoding, String message, Consumer<SliceOutput> block)
    {
        assertThatThrownBy(() -> readBlock(encoding, block))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Corrupt packed block")
                .hasMessageContaining(message);
    }

    private static Block readBlock(String encoding, Consumer<SliceOutput> block)
    {
        DynamicSliceOutput output = new DynamicSliceOutput(256);
        Slice name = utf8Slice(encoding);
        output.writeInt(name.length());
        output.writeBytes(name);
        block.accept(output);
        return TESTING_BLOCK_ENCODING_SERDE.readBlock(output.slice().getInput());
    }

    /// Serializers with packed block encodings for each compression codec, each read by a deserializer of a node with
    /// them off.
    private static List<Codec> packedCodecs()
    {
        return Arrays.stream(CompressionCodec.values())
                .map(codec -> new Codec(
                        new PagesSerdeFactory(TESTING_BLOCK_ENCODING_SERDE, codec, true).createSerializer(Optional.empty()),
                        new PagesSerdeFactory(TESTING_BLOCK_ENCODING_SERDE, codec, false).createDeserializer(Optional.empty())))
                .toList();
    }

    private static void assertRoundTrip(List<Codec> codecs, List<Type> types, Page page)
    {
        for (Codec codec : codecs) {
            assertPageEquals(types, codec.roundTrip(page), page);
        }
    }

    private record Codec(PageSerializer serializer, PageDeserializer deserializer)
    {
        Page roundTrip(Page page)
        {
            return deserializer.deserialize(serializer.serialize(page));
        }
    }
}
