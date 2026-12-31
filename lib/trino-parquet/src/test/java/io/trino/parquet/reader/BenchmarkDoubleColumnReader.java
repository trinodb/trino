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

import io.trino.parquet.ParquetEncoding;
import io.trino.parquet.PrimitiveField;
import org.apache.parquet.bytes.HeapByteBufferAllocator;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.values.ValuesWriter;
import org.apache.parquet.column.values.bytestreamsplit.ByteStreamSplitValuesWriter.DoubleByteStreamSplitValuesWriter;
import org.apache.parquet.column.values.plain.PlainValuesWriter;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.apache.parquet.schema.Types;
import org.openjdk.jmh.annotations.Param;

import java.util.Random;

import static io.trino.spi.type.DoubleType.DOUBLE;
import static java.lang.String.format;

public class BenchmarkDoubleColumnReader
        extends AbstractColumnReaderBenchmark<double[]>
{
    private static final Random RANDOM = new Random(23423523L);

    @Param({
            "PLAIN",
            "BYTE_STREAM_SPLIT",
    })
    public ParquetEncoding encoding;

    @Override
    protected PrimitiveField createPrimitiveField()
    {
        PrimitiveType parquetType = Types.optional(PrimitiveTypeName.DOUBLE)
                .named("name");
        return new PrimitiveField(
                DOUBLE,
                true,
                new ColumnDescriptor(new String[] {"test"}, parquetType, 0, 0),
                0);
    }

    @Override
    protected ValuesWriter createValuesWriter(int bufferSize)
    {
        return switch (encoding) {
            case PLAIN -> new PlainValuesWriter(bufferSize, bufferSize, HeapByteBufferAllocator.getInstance());
            case BYTE_STREAM_SPLIT -> new DoubleByteStreamSplitValuesWriter(bufferSize, bufferSize, HeapByteBufferAllocator.getInstance());
            default -> throw new UnsupportedOperationException(format("encoding %s is not supported", encoding));
        };
    }

    @Override
    protected void writeValue(ValuesWriter writer, double[] batch, int index)
    {
        writer.writeDouble(batch[index]);
    }

    @Override
    protected double[] generateDataBatch(int size)
    {
        double[] batch = new double[size];
        for (int i = 0; i < size; i++) {
            batch[i] = RANDOM.nextDouble();
        }
        return batch;
    }

    static void main()
            throws Exception
    {
        run(BenchmarkDoubleColumnReader.class);
    }
}
