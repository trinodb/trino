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
import org.apache.parquet.column.values.bytestreamsplit.ByteStreamSplitValuesWriter.FloatByteStreamSplitValuesWriter;
import org.apache.parquet.column.values.plain.PlainValuesWriter;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Types;
import org.openjdk.jmh.annotations.Param;

import java.util.Random;

import static io.trino.spi.type.RealType.REAL;
import static java.lang.String.format;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.FLOAT;

public class BenchmarkFloatColumnReader
        extends AbstractColumnReaderBenchmark<float[]>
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
        PrimitiveType parquetType = Types.optional(FLOAT)
                .named("name");
        return new PrimitiveField(
                REAL,
                true,
                new ColumnDescriptor(new String[] {"test"}, parquetType, 0, 0),
                0);
    }

    @Override
    protected ValuesWriter createValuesWriter(int bufferSize)
    {
        return switch (encoding) {
            case PLAIN -> new PlainValuesWriter(bufferSize, bufferSize, HeapByteBufferAllocator.getInstance());
            case BYTE_STREAM_SPLIT -> new FloatByteStreamSplitValuesWriter(bufferSize, bufferSize, HeapByteBufferAllocator.getInstance());
            default -> throw new UnsupportedOperationException(format("encoding %s is not supported", encoding));
        };
    }

    @Override
    protected void writeValue(ValuesWriter writer, float[] batch, int index)
    {
        writer.writeFloat(batch[index]);
    }

    @Override
    protected float[] generateDataBatch(int size)
    {
        float[] batch = new float[size];
        for (int i = 0; i < size; i++) {
            batch[i] = RANDOM.nextFloat();
        }
        return batch;
    }

    static void main()
            throws Exception
    {
        run(BenchmarkFloatColumnReader.class);
    }
}
