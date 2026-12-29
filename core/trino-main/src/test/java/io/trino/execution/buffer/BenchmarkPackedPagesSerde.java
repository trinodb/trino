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
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.VariableWidthBlockBuilder;
import io.trino.spi.type.LongTimestampWithTimeZone;
import io.trino.spi.type.Type;
import org.junit.jupiter.api.Test;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.runner.RunnerException;

import java.util.List;
import java.util.Optional;
import java.util.Random;
import java.util.UUID;

import static io.trino.execution.buffer.CompressionCodec.LZ4;
import static io.trino.execution.buffer.CompressionCodec.NONE;
import static io.trino.execution.buffer.CompressionCodec.ZSTD;
import static io.trino.jmh.Benchmarks.benchmark;
import static io.trino.metadata.InternalBlockEncodingSerde.TESTING_BLOCK_ENCODING_SERDE;
import static io.trino.operator.PageAssertions.assertPageEquals;
import static io.trino.spi.block.Bitmap.allocateWords;
import static io.trino.spi.block.Bitmap.clear;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.TimeZoneKey.UTC_KEY;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MICROS;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.util.concurrent.TimeUnit.MICROSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;

/// Compares the exchange serde with the default block encodings to the serde with packed block encodings, both under
/// each compression codec, on one 4096-row page of each shape.
@State(Scope.Thread)
@OutputTimeUnit(MICROSECONDS)
@BenchmarkMode(Mode.AverageTime)
@Fork(value = 1, jvmArgsAppend = {"--add-modules=jdk.incubator.vector", "-Xms2g", "-Xmx2g"})
@Warmup(iterations = 5, time = 1, timeUnit = SECONDS)
@Measurement(iterations = 5, time = 1, timeUnit = SECONDS)
public class BenchmarkPackedPagesSerde
{
    private static final int ROWS = 4096;
    // pages serialized before measuring, so the compression backoff of the packed encodings and of adaptive compression
    // reaches its steady state
    private static final int WARMUP_PAGES = 200;

    public enum Serde
    {
        STOCK_NONE(NONE, false, false),
        STOCK_LZ4(LZ4, false, false),
        STOCK_LZ4_ADAPTIVE(LZ4, false, true),
        STOCK_ZSTD(ZSTD, false, false),
        STOCK_ZSTD_ADAPTIVE(ZSTD, false, true),
        PACKED_NONE(NONE, true, false),
        PACKED_LZ4(LZ4, true, false),
        PACKED_LZ4_ADAPTIVE(LZ4, true, true),
        PACKED_ZSTD(ZSTD, true, false),
        PACKED_ZSTD_ADAPTIVE(ZSTD, true, true);

        private final PagesSerdeFactory factory;

        Serde(CompressionCodec compressionCodec, boolean packedBlockEncodings, boolean adaptiveCompression)
        {
            factory = new PagesSerdeFactory(TESTING_BLOCK_ENCODING_SERDE, compressionCodec, packedBlockEncodings, adaptiveCompression);
        }
    }

    public enum Shape
    {
        BIGINT_RANDOM,
        BIGINT_SMALL,
        TPCH_LINEITEM_MIX,
        DICT_VARCHAR,
        WIDE_TEXT_COMPRESSIBLE,
        NULLABLE_INTS_LONGS,
        INCOMPRESSIBLE_VARCHAR,
        RANDOM_VARBINARY,
        MIXED_RANDOM_AND_TEXT,
        DOUBLE_LOW_CARDINALITY,
        DOUBLE_PRICES,
        SPARSE_NULL_BIGINT_SMALL,
        TIMESTAMP_MICROS_WITH_TIME_ZONE,
    }

    @Param
    private Shape shape = Shape.TPCH_LINEITEM_MIX;

    @Param
    private Serde serde = Serde.PACKED_LZ4;

    private Page page;
    private Slice serializedPage;
    private PageSerializer serializer;
    private PageDeserializer deserializer;

    @Setup
    public void setup()
    {
        setup(WARMUP_PAGES);
    }

    private void setup(int warmupPages)
    {
        ShapedPage shapedPage = createPage(shape, ROWS, 42);
        page = shapedPage.page();
        serializer = serde.factory.createSerializer(Optional.empty());
        deserializer = serde.factory.createDeserializer(Optional.empty());
        for (int warmupPage = 0; warmupPage < warmupPages; warmupPage++) {
            serializedPage = serializer.serialize(page);
        }
        assertPageEquals(shapedPage.types(), deserializer.deserialize(serializedPage), page);
    }

    @Benchmark
    public Slice serialize()
    {
        return serializer.serialize(page);
    }

    @Benchmark
    public Page deserialize()
    {
        return deserializer.deserialize(serializedPage);
    }

    @Test
    public void testBenchmarkData()
    {
        for (Shape shape : Shape.values()) {
            for (Serde serde : Serde.values()) {
                this.shape = shape;
                this.serde = serde;
                setup(1);
            }
        }
    }

    private record ShapedPage(List<Type> types, Page page) {}

    private static ShapedPage createPage(Shape shape, int rows, long seed)
    {
        Random random = new Random(seed);
        return switch (shape) {
            case BIGINT_RANDOM -> {
                Block[] blocks = new Block[4];
                for (int column = 0; column < blocks.length; column++) {
                    long[] values = new long[rows];
                    for (int row = 0; row < rows; row++) {
                        values[row] = random.nextLong();
                    }
                    blocks[column] = new LongArrayBlock(rows, Optional.empty(), values);
                }
                yield new ShapedPage(ImmutableList.of(BIGINT, BIGINT, BIGINT, BIGINT), new Page(rows, blocks));
            }
            case BIGINT_SMALL -> {
                long[] key1 = new long[rows];
                long[] key2 = new long[rows];
                long[] timestamp1 = new long[rows];
                long[] timestamp2 = new long[rows];
                for (int row = 0; row < rows; row++) {
                    key1[row] = random.nextInt(100_000);
                    key2[row] = random.nextInt(100_000);
                    timestamp1[row] = 1_700_000_000_000L + row * 1000L + random.nextInt(500);
                    timestamp2[row] = 1_735_000_000_000L + row * 250L + random.nextInt(100);
                }
                yield new ShapedPage(
                        ImmutableList.of(BIGINT, BIGINT, BIGINT, BIGINT),
                        new Page(rows, longs(key1), longs(key2), longs(timestamp1), longs(timestamp2)));
            }
            case TPCH_LINEITEM_MIX -> {
                long[] orderKey = new long[rows];
                long[] partKey = new long[rows];
                int[] supplierKey = new int[rows];
                long[] extendedPrice = new long[rows];
                int[] shipDate = new int[rows];
                for (int row = 0; row < rows; row++) {
                    orderKey[row] = 1_000_000L + (row / 4) * 4L + random.nextInt(4);
                    partKey[row] = 1 + random.nextInt(200_000);
                    supplierKey[row] = 1 + random.nextInt(10_000);
                    extendedPrice[row] = Double.doubleToRawLongBits(900.0 + random.nextInt(100_000) * 1.03);
                    shipDate[row] = 8035 + random.nextInt(2557);
                }
                Block shipMode = dictionary(new String[] {"TRUCK", "MAIL", "REG AIR", "AIR", "FOB", "RAIL", "SHIP"}, rows, random);
                Block shipInstructions = dictionary(new String[] {
                        "DELIVER IN PERSON", "COLLECT COD", "NONE", "TAKE BACK RETURN", "EXPRESS AIR", "OVERNIGHT PRIORITY", "STANDARD GROUND", "FREIGHT PALLET",
                        "SIGNATURE REQUIRED", "HOLD AT DEPOT", "INSURED COURIER", "DROP SHIP", "WHITE GLOVE", "COLD CHAIN", "HAZMAT CLASS 3", "BONDED WAREHOUSE",
                }, rows, random);
                String[] words = {
                        "furiously", "regular", "packages", "blithely", "express", "accounts", "sleep", "across", "the", "carefully", "ironic", "ideas", "haggle",
                        "slyly", "final", "deposits", "above", "special", "requests", "wake", "quickly", "unusual", "asymptotes", "braid", "bold", "instructions",
                };
                VariableWidthBlockBuilder comments = new VariableWidthBlockBuilder(null, rows, rows * 32);
                StringBuilder comment = new StringBuilder(64);
                for (int row = 0; row < rows; row++) {
                    comment.setLength(0);
                    int wordCount = 3 + random.nextInt(4);
                    for (int word = 0; word < wordCount; word++) {
                        if (word > 0) {
                            comment.append(' ');
                        }
                        comment.append(words[random.nextInt(words.length)]);
                    }
                    VARCHAR.writeSlice(comments, Slices.utf8Slice(comment.toString()));
                }
                yield new ShapedPage(
                        ImmutableList.of(BIGINT, BIGINT, INTEGER, DOUBLE, DATE, VARCHAR, VARCHAR, VARCHAR),
                        new Page(
                                rows,
                                longs(orderKey),
                                longs(partKey),
                                new IntArrayBlock(rows, Optional.empty(), supplierKey),
                                longs(extendedPrice),
                                new IntArrayBlock(rows, Optional.empty(), shipDate),
                                shipMode,
                                shipInstructions,
                                comments.build()));
            }
            case DICT_VARCHAR -> {
                Block[] blocks = new Block[4];
                for (int column = 0; column < blocks.length; column++) {
                    String[] values = new String[100];
                    for (int value = 0; value < values.length; value++) {
                        values[value] = "parquet_col%s_category_%03d_region_us_west".formatted(column, value);
                    }
                    blocks[column] = dictionary(values, rows, random);
                }
                yield new ShapedPage(ImmutableList.of(VARCHAR, VARCHAR, VARCHAR, VARCHAR), new Page(rows, blocks));
            }
            case WIDE_TEXT_COMPRESSIBLE -> {
                String[] regions = {"us-east-1", "us-west-2", "eu-central-1", "ap-northeast-1"};
                String[] events = {"page_view", "add_to_cart", "checkout_start", "purchase_complete", "search_query"};
                String[] agents = {"Chrome/131.0", "Safari/18.1", "Firefox/133.0", "Edge/131.0"};
                Block[] blocks = new Block[4];
                for (int column = 0; column < blocks.length; column++) {
                    VariableWidthBlockBuilder builder = new VariableWidthBlockBuilder(null, rows, rows * 96);
                    for (int row = 0; row < rows; row++) {
                        String payload = "{\"col\":" + column +
                                ",\"event\":\"" + events[random.nextInt(events.length)] +
                                "\",\"region\":\"" + regions[random.nextInt(regions.length)] +
                                "\",\"ua\":\"" + agents[random.nextInt(agents.length)] +
                                "\",\"url\":\"https://api.example.com/v2/catalog/items/" + (10000 + random.nextInt(9000)) +
                                "?ref=home&slot=" + (row & 15) + "\"}";
                        VARCHAR.writeSlice(builder, Slices.utf8Slice(payload));
                    }
                    blocks[column] = builder.build();
                }
                yield new ShapedPage(ImmutableList.of(VARCHAR, VARCHAR, VARCHAR, VARCHAR), new Page(rows, blocks));
            }
            case INCOMPRESSIBLE_VARCHAR -> {
                // hashes and UUIDs: the LZ4 sample rejects them and the column backs off
                Block[] blocks = new Block[2];
                for (int column = 0; column < blocks.length; column++) {
                    VariableWidthBlockBuilder builder = new VariableWidthBlockBuilder(null, rows, rows * 64);
                    for (int row = 0; row < rows; row++) {
                        String value = column == 0
                                ? new UUID(random.nextLong(), random.nextLong()).toString()
                                : Long.toHexString(random.nextLong()) + Long.toHexString(random.nextLong()) + Long.toHexString(random.nextLong()) + Long.toHexString(random.nextLong());
                        VARCHAR.writeSlice(builder, Slices.utf8Slice(value));
                    }
                    blocks[column] = builder.build();
                }
                yield new ShapedPage(ImmutableList.of(VARCHAR, VARCHAR), new Page(rows, blocks));
            }
            case RANDOM_VARBINARY -> {
                // hashes or encrypted values, which no codec compresses
                VariableWidthBlockBuilder builder = new VariableWidthBlockBuilder(null, rows, rows * 64);
                byte[] value = new byte[64];
                for (int row = 0; row < rows; row++) {
                    random.nextBytes(value);
                    VARBINARY.writeSlice(builder, Slices.wrappedBuffer(value));
                }
                yield new ShapedPage(ImmutableList.of(VARBINARY), new Page(builder.build()));
            }
            case MIXED_RANDOM_AND_TEXT -> {
                // random values fill the first block of the page, and compressible text the next ones
                Block randomValues = createPage(Shape.RANDOM_VARBINARY, rows, seed).page().getBlock(0);
                Block text = createPage(Shape.WIDE_TEXT_COMPRESSIBLE, rows, seed).page().getBlock(0);
                yield new ShapedPage(ImmutableList.of(VARBINARY, VARCHAR), new Page(rows, randomValues, text));
            }
            case DOUBLE_LOW_CARDINALITY -> {
                // like the TPC-H discount: 0.00 to 0.10
                long[] values = new long[rows];
                for (int row = 0; row < rows; row++) {
                    values[row] = Double.doubleToLongBits(random.nextInt(11) / 100.0);
                }
                yield new ShapedPage(ImmutableList.of(DOUBLE), new Page(rows, longs(values)));
            }
            case DOUBLE_PRICES -> {
                // like the TPC-H extended price: cents between 900 and 105000
                long[] values = new long[rows];
                for (int row = 0; row < rows; row++) {
                    values[row] = Double.doubleToLongBits(Math.round((900 + random.nextDouble() * (105_000 - 900)) * 100) / 100.0);
                }
                yield new ShapedPage(ImmutableList.of(DOUBLE), new Page(rows, longs(values)));
            }
            case NULLABLE_INTS_LONGS -> {
                Block[] blocks = new Block[4];
                for (int column = 0; column < 2; column++) {
                    long[] values = new long[rows];
                    long[] valid = allocateWords(rows, true);
                    for (int row = 0; row < rows; row++) {
                        if (random.nextInt(5) == 0) {
                            clear(valid, 0, row);
                        }
                        else {
                            values[row] = random.nextLong();
                        }
                    }
                    blocks[column] = new LongArrayBlock(rows, Optional.of(valid), values);
                }
                for (int column = 2; column < 4; column++) {
                    int[] values = new int[rows];
                    long[] valid = allocateWords(rows, true);
                    for (int row = 0; row < rows; row++) {
                        if (random.nextInt(5) == 0) {
                            clear(valid, 0, row);
                        }
                        else {
                            values[row] = random.nextInt();
                        }
                    }
                    blocks[column] = new IntArrayBlock(rows, Optional.of(valid), values);
                }
                yield new ShapedPage(ImmutableList.of(BIGINT, BIGINT, INTEGER, INTEGER), new Page(rows, blocks));
            }
            case SPARSE_NULL_BIGINT_SMALL -> {
                // keys and timestamps like BIGINT_SMALL, with 1% nulls
                Block[] blocks = new Block[4];
                for (int column = 0; column < blocks.length; column++) {
                    long[] values = new long[rows];
                    long[] valid = allocateWords(rows, true);
                    for (int row = 0; row < rows; row++) {
                        if (random.nextInt(100) == 0) {
                            clear(valid, 0, row);
                        }
                        else if (column < 2) {
                            values[row] = random.nextInt(100_000);
                        }
                        else {
                            values[row] = 1_700_000_000_000L + row * 1000L + random.nextInt(500);
                        }
                    }
                    blocks[column] = new LongArrayBlock(rows, Optional.of(valid), values);
                }
                yield new ShapedPage(ImmutableList.of(BIGINT, BIGINT, BIGINT, BIGINT), new Page(rows, blocks));
            }
            case TIMESTAMP_MICROS_WITH_TIME_ZONE -> {
                // timestamp(6) with time zone: clustered instants with a microsecond fraction
                BlockBuilder builder = TIMESTAMP_TZ_MICROS.createBlockBuilder(null, rows);
                for (int row = 0; row < rows; row++) {
                    long epochMillis = 1_700_000_000_000L + row * 1000L + random.nextInt(1000);
                    TIMESTAMP_TZ_MICROS.writeObject(builder, LongTimestampWithTimeZone.fromEpochMillisAndFraction(epochMillis, random.nextInt(1000) * 1_000_000, UTC_KEY));
                }
                yield new ShapedPage(ImmutableList.of(TIMESTAMP_TZ_MICROS), new Page(builder.build()));
            }
        };
    }

    private static Block longs(long[] values)
    {
        return new LongArrayBlock(values.length, Optional.empty(), values);
    }

    private static Block dictionary(String[] values, int rows, Random random)
    {
        VariableWidthBlockBuilder builder = new VariableWidthBlockBuilder(null, values.length, values.length * 32);
        for (String value : values) {
            VARCHAR.writeSlice(builder, Slices.utf8Slice(value));
        }
        int[] ids = new int[rows];
        for (int row = 0; row < rows; row++) {
            ids[row] = random.nextInt(values.length);
        }
        return DictionaryBlock.create(rows, builder.build(), ids);
    }

    /// Returns the serialized size of the page of every shape, after the warmup pages, with each serde.
    private static String serializedSizes()
    {
        StringBuilder sizes = new StringBuilder("%-32s %10s".formatted("shape", "logical"));
        for (Serde serde : Serde.values()) {
            sizes.append(" %20s".formatted(serde));
        }
        sizes.append("\n");
        for (Shape shape : Shape.values()) {
            Page page = createPage(shape, ROWS, 42).page();
            sizes.append("%-32s %10d".formatted(shape, page.getSizeInBytes()));
            for (Serde serde : Serde.values()) {
                PageSerializer serializer = serde.factory.createSerializer(Optional.empty());
                for (int warmupPage = 0; warmupPage < WARMUP_PAGES; warmupPage++) {
                    serializer.serialize(page);
                }
                sizes.append(" %20d".formatted(serializer.serialize(page).length()));
            }
            sizes.append("\n");
        }
        return sizes.toString();
    }

    static void main()
            throws RunnerException
    {
        System.out.println("Serialized page size in bytes (4096 rows):");
        System.out.print(serializedSizes());

        benchmark(BenchmarkPackedPagesSerde.class).run();
    }
}
