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
package io.trino.parquet.reader;

import com.google.common.collect.ImmutableList;
import io.trino.parquet.ParquetEncoding;
import io.trino.parquet.reader.TestingColumnReader.DataPageVersion;
import org.junit.jupiter.api.Test;

import java.io.IOException;

import static io.trino.parquet.ParquetEncoding.BYTE_STREAM_SPLIT;
import static io.trino.parquet.ParquetEncoding.DELTA_BINARY_PACKED;
import static io.trino.parquet.ParquetEncoding.DELTA_BYTE_ARRAY;
import static io.trino.parquet.ParquetEncoding.PLAIN;
import static io.trino.parquet.ParquetEncoding.RLE;

public class TestColumnReaderBenchmark
{
    @Test
    public void testBooleanColumnReaderBenchmark()
            throws IOException
    {
        for (ParquetEncoding encoding : ImmutableList.of(PLAIN, RLE)) {
            for (BenchmarkBooleanColumnReader.DataGenerator dataGenerator : BenchmarkBooleanColumnReader.DataGenerator.values()) {
                BenchmarkBooleanColumnReader benchmark = new BenchmarkBooleanColumnReader();
                benchmark.encoding = encoding;
                benchmark.dataGenerator = dataGenerator;
                benchmark.setup();
                benchmark.read();
            }
        }
    }

    @Test
    public void testByteColumnReaderBenchmark()
            throws IOException
    {
        for (int bitWidth = 0; bitWidth <= 8; bitWidth++) {
            for (ParquetEncoding encoding : ImmutableList.of(PLAIN, DELTA_BINARY_PACKED)) {
                runByteColumnReaderBenchmark(encoding, bitWidth);
            }
        }
        // BYTE_STREAM_SPLIT reads every bit width the same way
        runByteColumnReaderBenchmark(BYTE_STREAM_SPLIT, 8);
    }

    private static void runByteColumnReaderBenchmark(ParquetEncoding encoding, int bitWidth)
            throws IOException
    {
        BenchmarkByteColumnReader benchmark = new BenchmarkByteColumnReader();
        benchmark.encoding = encoding;
        benchmark.bitWidth = bitWidth;
        benchmark.setup();
        benchmark.read();
    }

    @Test
    public void testShortColumnReaderBenchmark()
            throws IOException
    {
        for (int bitWidth = 0; bitWidth <= 16; bitWidth++) {
            for (ParquetEncoding encoding : ImmutableList.of(PLAIN, DELTA_BINARY_PACKED)) {
                runShortColumnReaderBenchmark(encoding, bitWidth);
            }
        }
        // BYTE_STREAM_SPLIT reads every bit width the same way
        runShortColumnReaderBenchmark(BYTE_STREAM_SPLIT, 16);
    }

    private static void runShortColumnReaderBenchmark(ParquetEncoding encoding, int bitWidth)
            throws IOException
    {
        BenchmarkShortColumnReader benchmark = new BenchmarkShortColumnReader();
        benchmark.encoding = encoding;
        benchmark.bitWidth = bitWidth;
        benchmark.setup();
        benchmark.read();
    }

    @Test
    public void testNullableDictionaryColumnReaderBenchmark()
            throws IOException
    {
        BenchmarkNullableDictionaryColumnReader benchmark = new BenchmarkNullableDictionaryColumnReader();
        benchmark.columnTypes = "ALL";
        benchmark.nullPercentage = 10;
        benchmark.nullRunLength = 1;
        benchmark.dictionarySize = 100;
        benchmark.setup();
        benchmark.read();
    }

    @Test
    public void testNestedColumnReaderBenchmark()
            throws IOException
    {
        for (BenchmarkNestedColumnReader.Shape shape : BenchmarkNestedColumnReader.Shape.values()) {
            for (double nullFraction : new double[] {0.0, 0.1}) {
                for (DataPageVersion pageVersion : DataPageVersion.values()) {
                    BenchmarkNestedColumnReader benchmark = new BenchmarkNestedColumnReader();
                    benchmark.shape = shape;
                    benchmark.nullFraction = nullFraction;
                    benchmark.pageVersion = pageVersion;
                    benchmark.setup();
                    benchmark.read();
                }
            }
        }
    }

    @Test
    public void testIntColumnReaderBenchmark()
            throws IOException
    {
        for (int bitWidth = 0; bitWidth <= 32; bitWidth++) {
            for (ParquetEncoding encoding : ImmutableList.of(PLAIN, DELTA_BINARY_PACKED)) {
                runIntColumnReaderBenchmark(encoding, bitWidth);
            }
        }
        // BYTE_STREAM_SPLIT reads every bit width the same way
        runIntColumnReaderBenchmark(BYTE_STREAM_SPLIT, 32);
    }

    private static void runIntColumnReaderBenchmark(ParquetEncoding encoding, int bitWidth)
            throws IOException
    {
        BenchmarkIntColumnReader benchmark = new BenchmarkIntColumnReader();
        benchmark.encoding = encoding;
        benchmark.bitWidth = bitWidth;
        benchmark.setup();
        benchmark.read();
    }

    @Test
    public void testInt32ToLongColumnReaderBenchmark()
            throws IOException
    {
        for (ParquetEncoding encoding : ImmutableList.of(PLAIN, DELTA_BINARY_PACKED, BYTE_STREAM_SPLIT)) {
            BenchmarkInt32ToLongColumnReader benchmark = new BenchmarkInt32ToLongColumnReader();
            benchmark.encoding = encoding;
            benchmark.setup();
            benchmark.read();
        }
    }

    @Test
    public void testLongColumnReaderBenchmark()
            throws IOException
    {
        for (int bitWidth = 0; bitWidth <= 64; bitWidth++) {
            for (ParquetEncoding encoding : ImmutableList.of(PLAIN, DELTA_BINARY_PACKED)) {
                runLongColumnReaderBenchmark(encoding, bitWidth);
            }
        }
        // BYTE_STREAM_SPLIT reads every bit width the same way
        runLongColumnReaderBenchmark(BYTE_STREAM_SPLIT, 64);
    }

    private static void runLongColumnReaderBenchmark(ParquetEncoding encoding, int bitWidth)
            throws IOException
    {
        BenchmarkLongColumnReader benchmark = new BenchmarkLongColumnReader();
        benchmark.encoding = encoding;
        benchmark.bitWidth = bitWidth;
        benchmark.setup();
        benchmark.read();
    }

    @Test
    public void testFloatColumnReaderBenchmark()
            throws IOException
    {
        for (ParquetEncoding encoding : ImmutableList.of(PLAIN, BYTE_STREAM_SPLIT)) {
            BenchmarkFloatColumnReader benchmark = new BenchmarkFloatColumnReader();
            benchmark.encoding = encoding;
            benchmark.setup();
            benchmark.read();
        }
    }

    @Test
    public void testDoubleColumnReaderBenchmark()
            throws IOException
    {
        for (ParquetEncoding encoding : ImmutableList.of(PLAIN, BYTE_STREAM_SPLIT)) {
            BenchmarkDoubleColumnReader benchmark = new BenchmarkDoubleColumnReader();
            benchmark.encoding = encoding;
            benchmark.setup();
            benchmark.read();
        }
    }

    @Test
    public void testLongDecimalColumnReaderBenchmark()
            throws IOException
    {
        for (ParquetEncoding encoding : ImmutableList.of(PLAIN, DELTA_BYTE_ARRAY, BYTE_STREAM_SPLIT)) {
            BenchmarkLongDecimalColumnReader benchmark = new BenchmarkLongDecimalColumnReader();
            benchmark.encoding = encoding;
            benchmark.setup();
            benchmark.read();
        }
    }

    @Test
    public void testUuidColumnReaderBenchmark()
            throws IOException
    {
        for (ParquetEncoding encoding : ImmutableList.of(PLAIN, DELTA_BYTE_ARRAY, BYTE_STREAM_SPLIT)) {
            BenchmarkUuidColumnReader benchmark = new BenchmarkUuidColumnReader();
            benchmark.encoding = encoding;
            benchmark.setup();
            benchmark.read();
        }
    }

    @Test
    public void testInt96ColumnReaderBenchmark()
            throws IOException
    {
        BenchmarkFixed12ColumnReader benchmark = new BenchmarkFixed12ColumnReader();
        benchmark.setup();
        benchmark.read();
    }
}
