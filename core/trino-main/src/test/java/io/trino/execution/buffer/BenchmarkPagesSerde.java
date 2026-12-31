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
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.BlockBuilder;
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
import org.openjdk.jmh.infra.Blackhole;
import org.openjdk.jmh.runner.RunnerException;

import javax.crypto.SecretKey;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.execution.buffer.CompressionCodec.LZ4;
import static io.trino.execution.buffer.CompressionCodec.NONE;
import static io.trino.execution.buffer.TestingPagesSerdes.createTestingPagesSerdeFactory;
import static io.trino.jmh.Benchmarks.benchmark;
import static io.trino.operator.PageAssertions.assertPageEquals;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.util.Ciphers.createRandomAesEncryptionKey;
import static java.nio.charset.StandardCharsets.ISO_8859_1;
import static java.util.concurrent.TimeUnit.SECONDS;

@State(Scope.Thread)
@OutputTimeUnit(SECONDS)
@Fork(1)
@Warmup(iterations = 12, time = 1, timeUnit = SECONDS)
@Measurement(iterations = 10, time = 1, timeUnit = SECONDS)
@BenchmarkMode(Mode.Throughput)
public class BenchmarkPagesSerde
{
    @Benchmark
    public void serialize(BenchmarkData data, Blackhole blackhole)
    {
        Page[] pages = data.dataPages;
        PageSerializer serializer = data.serializer;
        for (int i = 0; i < pages.length; i++) {
            blackhole.consume(serializer.serialize(pages[i]));
        }
    }

    @Benchmark
    public void deserialize(BenchmarkData data, Blackhole blackhole)
    {
        Slice[] serializedPages = data.serializedPages;
        PageDeserializer deserializer = data.deserializer;
        for (int i = 0; i < serializedPages.length; i++) {
            blackhole.consume(deserializer.deserialize(serializedPages[i]));
        }
    }

    @Test
    public void testBenchmarkData()
    {
        for (boolean lowCardinality : ImmutableList.of(false, true)) {
            BenchmarkData data = new BenchmarkData();
            data.compressionCodec = LZ4;
            data.lowCardinality = lowCardinality;
            data.initialize();
            Slice[] serializedPages = data.serializedPages;
            PageDeserializer deserializer = data.deserializer;
            // Sanity test by deserializing and checking against the original pages
            for (int i = 0; i < serializedPages.length; i++) {
                assertPageEquals(BenchmarkData.TYPES, deserializer.deserialize(serializedPages[i]), data.dataPages[i]);
            }
        }
    }

    @State(Scope.Thread)
    public static class BenchmarkData
    {
        private static final List<Type> TYPES = ImmutableList.of(VARCHAR);
        @Param({"true", "false"})
        private boolean encrypted;
        @Param({"LZ4", "NONE"})
        private CompressionCodec compressionCodec = NONE;
        // draw values from a small set, so pages compress well
        @Param({"false", "true"})
        private boolean lowCardinality;
        @Param({"SMALL", "LARGE"})
        private PageSize pageSize = PageSize.SMALL;
        @Param("1000")
        private int randomSeed = 1000;

        private PageSerializer serializer;
        private PageDeserializer deserializer;
        private Page[] dataPages;
        private Slice[] serializedPages;

        @Setup
        public void initialize()
        {
            PagesSerdeFactory serdeFactory = createTestingPagesSerdeFactory(compressionCodec);
            Optional<SecretKey> encryptionKey = encrypted ? Optional.of(createRandomAesEncryptionKey()) : Optional.empty();
            serializer = serdeFactory.createSerializer(encryptionKey);
            deserializer = serdeFactory.createDeserializer(encryptionKey);
            dataPages = createPages();
            serializedPages = createSerializedPages();
        }

        private Slice[] createSerializedPages()
        {
            Slice[] result = new Slice[dataPages.length];
            for (int i = 0; i < result.length; i++) {
                result[i] = serializer.serialize(dataPages[i]);
            }
            return result;
        }

        private Page[] createPages()
        {
            Random random = new Random(randomSeed);
            List<String> values = ImmutableList.of();
            if (lowCardinality) {
                values = Stream.generate(() -> randomValue(random)).limit(16).collect(toImmutableList());
            }
            List<Page> pages = new ArrayList<>();
            int remainingRows = pageSize.rowCount;
            PageBuilder pageBuilder = new PageBuilder(TYPES);
            while (remainingRows > 0) {
                int rows = pageSize.minRowsPerPage + random.nextInt(pageSize.maxRowsPerPage - pageSize.minRowsPerPage);
                BlockBuilder blockBuilder = pageBuilder.getBlockBuilder(0);
                String previousValue = null;
                for (int i = 0; i < rows; i++) {
                    String value;
                    int mode = random.nextInt(4); // 25% null, 25% repeat previous value
                    if (mode == 0) {
                        value = null;
                    }
                    else if (i > 0 && mode == 1) {
                        // Repeat values to make compression more interesting
                        value = previousValue;
                    }
                    else if (!values.isEmpty()) {
                        value = values.get(random.nextInt(values.size()));
                    }
                    else {
                        value = randomValue(random);
                    }
                    if (value == null) {
                        blockBuilder.appendNull();
                    }
                    else {
                        VARCHAR.writeString(blockBuilder, value);
                    }
                    previousValue = value;
                }
                remainingRows -= rows;
                pageBuilder.declarePositions(rows);
                pages.add(pageBuilder.build());
                pageBuilder.reset();
            }
            return pages.toArray(Page[]::new);
        }

        private static String randomValue(Random random)
        {
            byte[] data = new byte[random.nextInt(256)];
            random.nextBytes(data);
            return new String(data, ISO_8859_1);
        }

        public enum PageSize
        {
            // pages of about 15 to 150 KB, within one encryption chunk
            SMALL(15_000, 100, 1000),
            // pages of about 1 MB, spanning several encryption chunks
            LARGE(150_000, 8000, 12000);

            private final int rowCount;
            private final int minRowsPerPage;
            private final int maxRowsPerPage;

            PageSize(int rowCount, int minRowsPerPage, int maxRowsPerPage)
            {
                this.rowCount = rowCount;
                this.minRowsPerPage = minRowsPerPage;
                this.maxRowsPerPage = maxRowsPerPage;
            }
        }
    }

    static void main()
            throws RunnerException
    {
        BenchmarkData data = new BenchmarkData();
        data.compressionCodec = LZ4; // Get usable stats on compressibility
        data.initialize();
        System.out.println("Page Size Avg: " + Arrays.stream(data.dataPages).mapToLong(Page::getSizeInBytes).average().orElseThrow());
        System.out.println("Page Size Min: " + Arrays.stream(data.dataPages).mapToLong(Page::getSizeInBytes).min().orElseThrow());
        System.out.println("Page Size Max: " + Arrays.stream(data.dataPages).mapToLong(Page::getSizeInBytes).max().orElseThrow());
        System.out.println("Page Size Sum: " + Arrays.stream(data.dataPages).mapToLong(Page::getSizeInBytes).sum());
        System.out.println("Page count: " + data.dataPages.length);

        benchmark(BenchmarkPagesSerde.class)
                .withOptions(optionsBuilder -> optionsBuilder.jvmArgs("-Xms4g", "-Xmx4g"))
                .run();
    }
}
