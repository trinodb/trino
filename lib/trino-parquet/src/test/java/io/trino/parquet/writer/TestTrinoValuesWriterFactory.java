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
package io.trino.parquet.writer;

import com.google.common.collect.ImmutableSet;
import io.airlift.units.DataSize;
import io.trino.parquet.writer.valuewriter.BloomFilterValuesWriter;
import io.trino.parquet.writer.valuewriter.DeltaLengthByteArrayValuesWriter;
import io.trino.parquet.writer.valuewriter.DictionaryFallbackValuesWriter;
import io.trino.parquet.writer.valuewriter.DictionaryValuesWriter.PlainBinaryDictionaryValuesWriter;
import io.trino.parquet.writer.valuewriter.DictionaryValuesWriter.PlainDoubleDictionaryValuesWriter;
import io.trino.parquet.writer.valuewriter.DictionaryValuesWriter.PlainFixedLenArrayDictionaryValuesWriter;
import io.trino.parquet.writer.valuewriter.DictionaryValuesWriter.PlainFloatDictionaryValuesWriter;
import io.trino.parquet.writer.valuewriter.DictionaryValuesWriter.PlainIntegerDictionaryValuesWriter;
import io.trino.parquet.writer.valuewriter.DictionaryValuesWriter.PlainLongDictionaryValuesWriter;
import io.trino.parquet.writer.valuewriter.FixedLenByteArrayPlainValuesWriter;
import io.trino.parquet.writer.valuewriter.PlainValuesWriter;
import io.trino.parquet.writer.valuewriter.TrinoBooleanPlainValuesWriter;
import io.trino.parquet.writer.valuewriter.TrinoValuesWriterFactory;
import io.trino.parquet.writer.valuewriter.ValuesWriter;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.values.bloomfilter.BlockSplitBloomFilter;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static java.util.Locale.ENGLISH;
import static org.apache.parquet.schema.Types.required;
import static org.assertj.core.api.Assertions.assertThat;

public class TestTrinoValuesWriterFactory
{
    @Test
    public void testBoolean()
    {
        testValueWriter(PrimitiveTypeName.BOOLEAN, TrinoBooleanPlainValuesWriter.class);
    }

    @Test
    public void testFixedLenByteArray()
    {
        testValueWriter(PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY, FixedLenByteArrayPlainValuesWriter.class);
    }

    @Test
    public void testBinaryWithoutDeltaLengthEncoding()
    {
        testValueWriter(
                PrimitiveTypeName.BINARY,
                false,
                PlainBinaryDictionaryValuesWriter.class,
                PlainValuesWriter.class);
    }

    @Test
    public void testBinaryWithDeltaLengthEncoding()
    {
        testValueWriter(
                PrimitiveTypeName.BINARY,
                true,
                PlainBinaryDictionaryValuesWriter.class,
                DeltaLengthByteArrayValuesWriter.class);
    }

    @Test
    public void testBinaryBloomFilterWithoutDeltaLengthEncoding()
    {
        testValueWriterBloomFilter(
                PrimitiveTypeName.BINARY,
                false,
                PlainBinaryDictionaryValuesWriter.class,
                PlainValuesWriter.class);
    }

    @Test
    public void testBinaryBloomFilterWithDeltaLengthEncoding()
    {
        testValueWriterBloomFilter(
                PrimitiveTypeName.BINARY,
                true,
                PlainBinaryDictionaryValuesWriter.class,
                DeltaLengthByteArrayValuesWriter.class);
    }

    @Test
    public void testBinaryWithDictionaryDisabled()
    {
        ColumnDescriptor path = createColumnDescriptor(PrimitiveTypeName.BINARY, "plain");
        TrinoValuesWriterFactory factory = new TrinoValuesWriterFactory(
                ParquetWriterOptions.builder()
                        .setMaxPageSize(DataSize.ofBytes(1024))
                        .setMaxDictionaryPageSize(DataSize.ofBytes(1024))
                        .setDictionaryDisabledColumns(ImmutableSet.of("plain"))
                        .build());

        validateWriterType(factory.newValuesWriter(path, Optional.empty()), DeltaLengthByteArrayValuesWriter.class);
    }

    @Test
    public void testInt32()
    {
        testValueWriter(
                PrimitiveTypeName.INT32,
                false,
                PlainIntegerDictionaryValuesWriter.class,
                PlainValuesWriter.class);
    }

    @Test
    public void testInt64()
    {
        testValueWriter(
                PrimitiveTypeName.INT64,
                false,
                PlainLongDictionaryValuesWriter.class,
                PlainValuesWriter.class);
    }

    @Test
    public void testInt64BloomFilter()
    {
        testValueWriterBloomFilter(
                PrimitiveTypeName.INT64,
                false,
                PlainLongDictionaryValuesWriter.class,
                PlainValuesWriter.class);
    }

    @Test
    public void testInt96()
    {
        testValueWriter(
                PrimitiveTypeName.INT96,
                false,
                PlainFixedLenArrayDictionaryValuesWriter.class,
                FixedLenByteArrayPlainValuesWriter.class);
    }

    @Test
    public void testDouble()
    {
        testValueWriter(
                PrimitiveTypeName.DOUBLE,
                false,
                PlainDoubleDictionaryValuesWriter.class,
                PlainValuesWriter.class);
    }

    @Test
    public void testFloat()
    {
        testValueWriter(
                PrimitiveTypeName.FLOAT,
                false,
                PlainFloatDictionaryValuesWriter.class,
                PlainValuesWriter.class);
    }

    private void testValueWriter(PrimitiveTypeName typeName, Class<?> expectedValueWriterClass)
    {
        ColumnDescriptor mockPath = createColumnDescriptor(typeName);
        TrinoValuesWriterFactory factory = createFactory(false);
        ValuesWriter writer = factory.newValuesWriter(mockPath, Optional.empty());

        validateWriterType(writer, expectedValueWriterClass);
    }

    private void testValueWriter(
            PrimitiveTypeName typeName,
            boolean useDeltaLengthByteArrayEncoding,
            Class<?> initialValueWriterClass,
            Class<?> fallbackValueWriterClass)
    {
        ColumnDescriptor mockPath = createColumnDescriptor(typeName);
        TrinoValuesWriterFactory factory = createFactory(useDeltaLengthByteArrayEncoding);
        ValuesWriter writer = factory.newValuesWriter(mockPath, Optional.empty());

        validateFallbackWriter(writer, initialValueWriterClass, fallbackValueWriterClass);
    }

    private void testValueWriterBloomFilter(
            PrimitiveTypeName typeName,
            boolean useDeltaLengthByteArrayEncoding,
            Class<?> initialValueWriterClass,
            Class<?> fallbackValueWriterClass)
    {
        ColumnDescriptor mockPath = createColumnDescriptor(typeName);
        TrinoValuesWriterFactory factory = createFactory(useDeltaLengthByteArrayEncoding);
        ValuesWriter writer = factory.newValuesWriter(mockPath, Optional.of(new BlockSplitBloomFilter(1024, 1024)));

        validateFallbackWriterBloomFilter(writer, initialValueWriterClass, fallbackValueWriterClass);
    }

    private static TrinoValuesWriterFactory createFactory(boolean useDeltaLengthByteArrayEncoding)
    {
        return new TrinoValuesWriterFactory(
                ParquetWriterOptions.builder()
                        .setMaxPageSize(DataSize.ofBytes(1024))
                        .setMaxDictionaryPageSize(DataSize.ofBytes(1024))
                        .setUseDeltaLengthByteArrayEncoding(useDeltaLengthByteArrayEncoding)
                        .build());
    }

    private ColumnDescriptor createColumnDescriptor(PrimitiveTypeName typeName)
    {
        return createColumnDescriptor(typeName, "fake_" + typeName.name().toLowerCase(ENGLISH) + "_col");
    }

    private ColumnDescriptor createColumnDescriptor(PrimitiveTypeName typeName, String name)
    {
        return new ColumnDescriptor(new String[] {name}, required(typeName).length(1).named(name), 0, 0);
    }

    private void validateWriterType(Object writer, Class<?> valuesWriterClass)
    {
        assertThat(writer).isInstanceOf(valuesWriterClass);
    }

    private void validateFallbackWriter(ValuesWriter writer, Class<?> initialWriterClass, Class<?> fallbackWriterClass)
    {
        validateWriterType(writer, DictionaryFallbackValuesWriter.class);

        DictionaryFallbackValuesWriter fallbackValuesWriter = (DictionaryFallbackValuesWriter) writer;
        validateWriterType(fallbackValuesWriter.getInitialWriter(), initialWriterClass);
        validateWriterType(fallbackValuesWriter.getFallBackWriter(), fallbackWriterClass);
    }

    private void validateFallbackWriterBloomFilter(ValuesWriter writer, Class<?> initialWriterClass, Class<?> fallbackWriterClass)
    {
        validateWriterType(writer, BloomFilterValuesWriter.class);

        BloomFilterValuesWriter bloomFilterValuesWriter = (BloomFilterValuesWriter) writer;
        DictionaryFallbackValuesWriter fallbackValuesWriter = (DictionaryFallbackValuesWriter) bloomFilterValuesWriter.getWriter();
        validateWriterType(fallbackValuesWriter.getInitialWriter(), initialWriterClass);
        validateWriterType(fallbackValuesWriter.getFallBackWriter(), fallbackWriterClass);
    }
}
