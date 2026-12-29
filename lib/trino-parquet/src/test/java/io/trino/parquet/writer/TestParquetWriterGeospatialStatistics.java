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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.parquet.ParquetDataSource;
import io.trino.parquet.ParquetReaderOptions;
import io.trino.parquet.metadata.ParquetMetadata;
import io.trino.parquet.reader.MetadataReader;
import io.trino.parquet.reader.ParquetReader;
import io.trino.parquet.reader.TestingParquetDataSource;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.connector.SourcePage;
import org.apache.parquet.format.BoundingBox;
import org.apache.parquet.format.GeospatialStatistics;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.Types;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.parquet.ParquetTestUtils.createParquetReader;
import static io.trino.parquet.ParquetTestUtils.writeParquetFile;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static java.nio.ByteOrder.LITTLE_ENDIAN;
import static org.apache.parquet.schema.LogicalTypeAnnotation.DEFAULT_CRS;
import static org.apache.parquet.schema.LogicalTypeAnnotation.geographyType;
import static org.apache.parquet.schema.LogicalTypeAnnotation.geometryType;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BINARY;
import static org.assertj.core.api.Assertions.assertThat;

class TestParquetWriterGeospatialStatistics
{
    private static final String COLUMN_NAME = "geom";
    private static final MessageType GEOMETRY_SCHEMA = messageType(geometryType(DEFAULT_CRS));

    @Test
    void testGeometryColumnStatistics()
            throws IOException
    {
        // the extreme X values are finite, so they are part of the bounding box
        Block valueBlock = geometryBlock(point(-1e308, -20.0), null, point(3.0, 4.0));
        Block rleBlock = RunLengthEncodedBlock.create(geometryBlock(point(1e308, 20.0)), 3);
        assertThat(rleBlock).isInstanceOf(RunLengthEncodedBlock.class);
        // the unused dictionary point would lower the minimum Y from -20 to -30
        Block dictionaryBlock = DictionaryBlock.create(2, geometryBlock(point(-30.0, -30.0), point(0.0, 25.0)), new int[] {1, 1});
        assertThat(dictionaryBlock).isInstanceOf(DictionaryBlock.class);

        Slice writtenBytes = write(GEOMETRY_SCHEMA, new Page(valueBlock), new Page(rleBlock), new Page(dictionaryBlock));

        GeospatialStatistics statistics = readGeospatialStatistics(writtenBytes);
        assertThat(statistics.getBbox()).isEqualTo(new BoundingBox(-1e308, 1e308, -20.0, 25.0));
        // WKB type code of a point
        assertThat(statistics.getGeospatial_types()).containsExactly(1);
    }

    @Test
    void testUnreadableValueOmitsStatistics()
            throws IOException
    {
        // a bounding box that leaves out a value would let readers skip a chunk that holds a match
        List<byte[]> values = ImmutableList.of(point(-10.0, -20.0), new byte[] {0x1, 0x2, 0x3}, point(10.0, 20.0));
        Slice writtenBytes = write(GEOMETRY_SCHEMA, new Page(geometryBlock(values.toArray(byte[][]::new))));

        assertThat(readGeospatialStatistics(writtenBytes)).isNull();
        // malformed WKB must still round-trip unchanged
        assertThat(readValues(writtenBytes)).containsExactlyElementsOf(values.stream().map(Slices::wrappedBuffer).collect(toImmutableList()));
    }

    @Test
    void testAllNullGeometryColumnOmitsStatistics()
            throws IOException
    {
        Slice writtenBytes = write(GEOMETRY_SCHEMA, new Page(geometryBlock(null, null, null)));

        assertThat(readGeospatialStatistics(writtenBytes)).isNull();
    }

    @Test
    void testVarbinaryColumnOmitsGeospatialStatistics()
            throws IOException
    {
        MessageType messageType = Types.buildMessage()
                .addField(Types.optional(BINARY).named(COLUMN_NAME))
                .named("trino_test");

        // the values are valid WKB, so only the missing geometry annotation leaves out the statistics
        Slice writtenBytes = write(messageType, new Page(geometryBlock(point(1.0, 2.0), point(3.0, 4.0))));

        assertThat(readGeospatialStatistics(writtenBytes)).isNull();
    }

    @Test
    void testGeographyColumnOmitsGeospatialStatistics()
            throws IOException
    {
        // geography bounds are not a linear box over the coordinates, so none are written
        Slice writtenBytes = write(messageType(geographyType()), new Page(geometryBlock(point(1.0, 2.0))));

        assertThat(readGeospatialStatistics(writtenBytes)).isNull();
    }

    private static Block geometryBlock(byte[]... wkbValues)
    {
        BlockBuilder builder = VARBINARY.createBlockBuilder(null, wkbValues.length);
        for (byte[] wkb : wkbValues) {
            if (wkb == null) {
                builder.appendNull();
            }
            else {
                VARBINARY.writeSlice(builder, Slices.wrappedBuffer(wkb));
            }
        }
        return builder.build();
    }

    // small data pages, so the statistics of a column chunk span several of them
    private static Slice write(MessageType messageType, Page... pages)
            throws IOException
    {
        return writeParquetFile(
                ParquetWriterOptions.builder().setMaxPageValueCount(3).build(),
                messageType,
                ImmutableMap.of(ImmutableList.of(COLUMN_NAME), VARBINARY),
                ImmutableList.copyOf(pages));
    }

    private static GeospatialStatistics readGeospatialStatistics(Slice writtenBytes)
            throws IOException
    {
        ParquetMetadata parquetMetadata = MetadataReader.readFooter(new TestingParquetDataSource(writtenBytes, ParquetReaderOptions.defaultOptions()), Optional.empty());
        return getOnlyElement(getOnlyElement(parquetMetadata.getParquetMetadata().getRow_groups()).getColumns()).getMeta_data().getGeospatial_statistics();
    }

    private static List<Slice> readValues(Slice writtenBytes)
            throws IOException
    {
        ParquetDataSource dataSource = new TestingParquetDataSource(writtenBytes, ParquetReaderOptions.defaultOptions());
        ParquetMetadata parquetMetadata = MetadataReader.readFooter(dataSource, Optional.empty());
        List<Slice> values = new ArrayList<>();
        try (ParquetReader reader = createParquetReader(dataSource, parquetMetadata, ImmutableList.of(VARBINARY), ImmutableList.of(COLUMN_NAME))) {
            SourcePage page;
            while ((page = reader.nextPage()) != null) {
                Block block = page.getBlock(0);
                for (int position = 0; position < page.getPositionCount(); position++) {
                    values.add(VARBINARY.getSlice(block, position));
                }
            }
        }
        return values;
    }

    private static MessageType messageType(LogicalTypeAnnotation annotation)
    {
        return Types.buildMessage()
                .addField(Types.optional(BINARY).as(annotation).named(COLUMN_NAME))
                .named("trino_test");
    }

    // little-endian WKB of a point with an ISO type code
    private static byte[] point(double x, double y)
    {
        return ByteBuffer.allocate(Byte.BYTES + Integer.BYTES + 2 * Double.BYTES).order(LITTLE_ENDIAN)
                .put((byte) 1)
                .putInt(1)
                .putDouble(x)
                .putDouble(y)
                .array();
    }
}
