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
package io.trino.plugin.iceberg.util;

import com.google.common.collect.ImmutableList;
import io.trino.parquet.ParquetDataSourceId;
import io.trino.parquet.metadata.ParquetMetadata;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.MetricsConfig;
import org.apache.iceberg.Schema;
import org.apache.iceberg.geospatial.GeospatialBound;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.parquet.format.BoundingBox;
import org.apache.parquet.format.ColumnChunk;
import org.apache.parquet.format.ColumnMetaData;
import org.apache.parquet.format.ColumnOrder;
import org.apache.parquet.format.FileMetaData;
import org.apache.parquet.format.GeographyType;
import org.apache.parquet.format.GeometryType;
import org.apache.parquet.format.GeospatialStatistics;
import org.apache.parquet.format.LogicalType;
import org.apache.parquet.format.RowGroup;
import org.apache.parquet.format.SchemaElement;
import org.apache.parquet.format.Statistics;
import org.apache.parquet.format.TypeDefinedOrder;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static java.lang.Double.NaN;
import static org.apache.parquet.format.CompressionCodec.UNCOMPRESSED;
import static org.apache.parquet.format.Encoding.PLAIN;
import static org.apache.parquet.format.FieldRepetitionType.OPTIONAL;
import static org.apache.parquet.format.Type.BYTE_ARRAY;
import static org.assertj.core.api.Assertions.assertThat;

class TestParquetUtilGeospatialBounds
{
    private static final int FIELD_ID = 42;
    private static final long VALUE_COUNT = 10;
    private static final long CHUNK_SIZE = 100;
    private static final LogicalType GEOMETRY = LogicalType.GEOMETRY(new GeometryType().setCrs("OGC:CRS84"));
    private static final LogicalType GEOGRAPHY = LogicalType.GEOGRAPHY(new GeographyType().setCrs("OGC:CRS84"));

    @Test
    void testGeometryBoundsAreCollected()
            throws IOException
    {
        // the bounds cover X and Y only, so the Z and M ranges of the footer are left out
        Metrics metrics = footerMetrics(GEOMETRY, chunk(new BoundingBox(-10.0, 10.0, -20.0, 20.0).setZmin(5.0).setZmax(6.0).setMmin(7.0).setMmax(8.0)));

        assertBounds(metrics, GeospatialBound.createXY(-10.0, -20.0), GeospatialBound.createXY(10.0, 20.0));
    }

    @Test
    void testGeometryBoundsMergedAcrossRowGroups()
            throws IOException
    {
        Metrics metrics = footerMetrics(
                GEOMETRY,
                chunk(new BoundingBox(-5.0, 5.0, -6.0, 6.0)),
                chunk(new BoundingBox(-20.0, -20.0, -30.0, -30.0)),
                chunk(new BoundingBox(10.0, 10.0, 20.0, 20.0)));

        assertBounds(metrics, GeospatialBound.createXY(-20.0, -30.0), GeospatialBound.createXY(10.0, 20.0));
    }

    @Test
    void testGeometryBoundsSkipRowGroupHoldingOnlyNulls()
            throws IOException
    {
        // a writer has no bounding box to record for a column chunk holding only nulls
        ColumnMetaData allNulls = chunk(null).setStatistics(new Statistics().setNull_count(VALUE_COUNT));
        Metrics metrics = footerMetrics(GEOMETRY, chunk(new BoundingBox(-5.0, 5.0, -6.0, 6.0)), allNulls);

        assertBounds(metrics, GeospatialBound.createXY(-5.0, -6.0), GeospatialBound.createXY(5.0, 6.0));
    }

    @Test
    void testMissingBoundingBoxDropsFileBounds()
            throws IOException
    {
        ColumnMetaData valid = chunk(new BoundingBox(-5.0, 5.0, -6.0, 6.0));
        ColumnMetaData someNulls = chunk(null).setStatistics(new Statistics().setNull_count(VALUE_COUNT - 1));
        assertNoBounds(footerMetrics(GEOMETRY, valid, someNulls));
        assertNoBounds(footerMetrics(GEOMETRY, valid, chunk(null)));
        ColumnMetaData typesOnly = chunk(null).setGeospatial_statistics(new GeospatialStatistics().setGeospatial_types(ImmutableList.of(1)));
        assertNoBounds(footerMetrics(GEOMETRY, valid, typesOnly));
        // the row groups after the one without a bounding box do not bring the bounds back
        assertNoBounds(footerMetrics(GEOMETRY, chunk(null), valid, valid));
        assertNoBounds(footerMetrics(GEOMETRY, valid, chunk(null), valid));
    }

    @Test
    void testGeometryBoundsDroppedWhenBoundingBoxInvalid()
            throws IOException
    {
        ColumnMetaData valid = chunk(new BoundingBox(-5.0, 5.0, -6.0, 6.0));
        assertNoBounds(footerMetrics(GEOMETRY, valid, chunk(new BoundingBox(-5.0, 5.0, 4.0, 3.0)), valid));
        // a geometry bounding box does not wrap around the antimeridian
        assertNoBounds(footerMetrics(GEOMETRY, valid, chunk(new BoundingBox(170.0, -170.0, 3.5, 4.5))));
        assertNoBounds(footerMetrics(GEOMETRY, valid, chunk(new BoundingBox(NaN, 5.0, -6.0, 6.0))));
    }

    @Test
    void testNoBoundsWhenTableFieldOrFileColumnIsNotGeometry()
            throws IOException
    {
        // binary min/max values and geometry bounding boxes cannot be used interchangeably
        ColumnMetaData valid = chunk(new BoundingBox(-5.0, 5.0, -6.0, 6.0));
        assertNoBounds(importedFileMetrics(Types.BinaryType.get(), GEOMETRY, valid));
        ColumnMetaData binaryStatistics = chunk(null).setStatistics(new Statistics()
                .setNull_count(0)
                .setMin_value(new byte[] {1})
                .setMax_value(new byte[] {2}));
        assertNoBounds(importedFileMetrics(Types.GeometryType.crs84(), null, binaryStatistics));
        // geography bounds are not a linear bounding box, and Trino does not write them
        assertNoBounds(footerMetrics(GEOGRAPHY, valid));
    }

    private static void assertBounds(Metrics metrics, GeospatialBound lowerBound, GeospatialBound upperBound)
    {
        assertThat(metrics.lowerBounds()).containsEntry(FIELD_ID, lowerBound.toByteBuffer());
        assertThat(metrics.upperBounds()).containsEntry(FIELD_ID, upperBound.toByteBuffer());
    }

    private static void assertNoBounds(Metrics metrics)
    {
        assertThat(metrics.lowerBounds()).isEmpty();
        assertThat(metrics.upperBounds()).isEmpty();
    }

    private static ColumnMetaData chunk(BoundingBox boundingBox)
    {
        ColumnMetaData columnMetaData = new ColumnMetaData(BYTE_ARRAY, ImmutableList.of(PLAIN), ImmutableList.of("geom"), UNCOMPRESSED, VALUE_COUNT, CHUNK_SIZE, CHUNK_SIZE, 4L);
        if (boundingBox != null) {
            columnMetaData.setGeospatial_statistics(new GeospatialStatistics().setBbox(boundingBox));
        }
        return columnMetaData;
    }

    // models a file of one geometry or geography column whose schema is the table schema, with one row group for each column chunk
    private static Metrics footerMetrics(LogicalType logicalType, ColumnMetaData... chunks)
            throws IOException
    {
        return ParquetUtil.footerMetrics(parquetMetadata(logicalType, chunks), Stream.empty(), MetricsConfig.getDefault());
    }

    // models a file written elsewhere and imported into a table with one field
    private static Metrics importedFileMetrics(Type tableType, LogicalType logicalType, ColumnMetaData... chunks)
            throws IOException
    {
        Schema tableSchema = new Schema(Types.NestedField.optional(FIELD_ID, "geom", tableType));
        return ParquetUtil.footerMetrics(parquetMetadata(logicalType, chunks), Stream.empty(), MetricsConfig.getDefault(), tableSchema);
    }

    private static ParquetMetadata parquetMetadata(LogicalType logicalType, ColumnMetaData... chunks)
            throws IOException
    {
        SchemaElement root = new SchemaElement("root").setNum_children(1);
        SchemaElement column = new SchemaElement("geom")
                .setType(BYTE_ARRAY)
                .setRepetition_type(OPTIONAL)
                .setField_id(FIELD_ID);
        if (logicalType != null) {
            column.setLogicalType(logicalType);
        }

        List<RowGroup> rowGroups = Stream.of(chunks)
                .map(chunk -> new RowGroup(ImmutableList.of(new ColumnChunk(4L).setMeta_data(chunk)), CHUNK_SIZE, VALUE_COUNT))
                .collect(toImmutableList());
        FileMetaData fileMetaData = new FileMetaData(1, ImmutableList.of(root, column), VALUE_COUNT * chunks.length, rowGroups)
                .setColumn_orders(ImmutableList.of(ColumnOrder.TYPE_ORDER(new TypeDefinedOrder())));

        return new ParquetMetadata(fileMetaData, new ParquetDataSourceId("test"), Optional.empty());
    }
}
