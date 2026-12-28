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
package io.trino.parquet;

import com.google.common.collect.ImmutableList;
import org.apache.parquet.column.statistics.BinaryStatistics;
import org.apache.parquet.format.BoundingBox;
import org.apache.parquet.format.GeospatialStatistics;
import org.apache.parquet.format.LogicalType;
import org.apache.parquet.format.Statistics;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Types;
import org.junit.jupiter.api.Test;

import java.util.Arrays;

import static io.trino.parquet.ParquetMetadataConverter.convertToLogicalType;
import static io.trino.parquet.ParquetMetadataConverter.fromParquetGeospatialStatistics;
import static io.trino.parquet.ParquetMetadataConverter.fromParquetStatistics;
import static io.trino.parquet.ParquetMetadataConverter.getLogicalTypeAnnotation;
import static io.trino.parquet.ParquetMetadataConverter.isMinMaxStatsSupported;
import static io.trino.parquet.ParquetMetadataConverter.toParquetStatistics;
import static org.apache.parquet.schema.LogicalTypeAnnotation.DEFAULT_ALGO;
import static org.apache.parquet.schema.LogicalTypeAnnotation.geographyType;
import static org.apache.parquet.schema.LogicalTypeAnnotation.geometryType;
import static org.assertj.core.api.Assertions.assertThat;

class TestParquetMetadataConverter
{
    private static final int TRUNCATE_LENGTH = 64;

    @Test
    void testBinaryMaxStatisticsOmittedForAllFFBytes()
    {
        // 128 bytes of 0xFF cannot be truncated for max (incrementing would overflow)
        byte[] allFF = new byte[128];
        Arrays.fill(allFF, (byte) 0xFF);

        // min is a normal value
        byte[] normalMin = new byte[] {0x00, 0x01, 0x02};

        BinaryStatistics binaryStats = new BinaryStatistics();
        binaryStats.setMinMax(Binary.fromConstantByteArray(normalMin), Binary.fromConstantByteArray(allFF));
        binaryStats.setNumNulls(5);

        Statistics formatStats = toParquetStatistics(binaryStats, TRUNCATE_LENGTH);

        // Null count should be preserved
        assertThat(formatStats.isSetNull_count()).isTrue();
        assertThat(formatStats.getNull_count()).isEqualTo(5);

        // Max should be omitted because all-0xFF cannot be truncated and exceeds limit
        assertThat(formatStats.isSetMax()).isFalse();
        assertThat(formatStats.isSetMax_value()).isFalse();

        // Min should still be present (it's small enough)
        assertThat(formatStats.isSetMin_value()).isTrue();
        assertThat(formatStats.getMin_value()).isEqualTo(normalMin);
    }

    @Test
    void testBinaryMinStatisticsPreservedForAllZerosBytes()
    {
        // 128 bytes of 0x00 CAN be truncated for min (first 64 bytes of 0x00 <= 128 bytes of 0x00)
        byte[] allZeros = new byte[128];
        Arrays.fill(allZeros, (byte) 0x00);

        // max is a normal value
        byte[] normalMax = new byte[] {0x01, 0x02, 0x03};

        BinaryStatistics binaryStats = new BinaryStatistics();
        binaryStats.setMinMax(Binary.fromConstantByteArray(allZeros), Binary.fromConstantByteArray(normalMax));
        binaryStats.setNumNulls(3);

        Statistics formatStats = toParquetStatistics(binaryStats, TRUNCATE_LENGTH);

        // Null count should be preserved
        assertThat(formatStats.isSetNull_count()).isTrue();
        assertThat(formatStats.getNull_count()).isEqualTo(3);

        // Min should be present (all-0x00 can be truncated to TRUNCATE_LENGTH bytes)
        assertThat(formatStats.isSetMin_value()).isTrue();
        assertThat(formatStats.getMin_value().length).isEqualTo(TRUNCATE_LENGTH);

        // Max should still be present (it's small enough)
        assertThat(formatStats.isSetMax_value()).isTrue();
        assertThat(formatStats.getMax_value()).isEqualTo(normalMax);
    }

    @Test
    void testNormalBinaryStatisticsPreserved()
    {
        // Normal values that fit within the limit
        byte[] minValue = new byte[32];
        byte[] maxValue = new byte[32];
        Arrays.fill(minValue, (byte) 0x10);
        Arrays.fill(maxValue, (byte) 0x20);

        BinaryStatistics binaryStats = new BinaryStatistics();
        binaryStats.setMinMax(Binary.fromConstantByteArray(minValue), Binary.fromConstantByteArray(maxValue));
        binaryStats.setNumNulls(7);

        Statistics formatStats = toParquetStatistics(binaryStats, TRUNCATE_LENGTH);

        // Everything should be preserved
        assertThat(formatStats.isSetNull_count()).isTrue();
        assertThat(formatStats.getNull_count()).isEqualTo(7);
        assertThat(formatStats.isSetMin_value()).isTrue();
        assertThat(formatStats.isSetMax_value()).isTrue();
        assertThat(formatStats.getMin_value()).isEqualTo(minValue);
        assertThat(formatStats.getMax_value()).isEqualTo(maxValue);
    }

    @Test
    void testBinaryStatisticsTruncationWorks()
    {
        // Values longer than truncation length that can be truncated
        byte[] minValue = new byte[100];
        byte[] maxValue = new byte[100];
        Arrays.fill(minValue, (byte) 0x10);
        Arrays.fill(maxValue, (byte) 0x20);

        BinaryStatistics binaryStats = new BinaryStatistics();
        binaryStats.setMinMax(Binary.fromConstantByteArray(minValue), Binary.fromConstantByteArray(maxValue));
        binaryStats.setNumNulls(2);

        Statistics formatStats = toParquetStatistics(binaryStats, TRUNCATE_LENGTH);

        // Statistics should be present and truncated
        assertThat(formatStats.isSetNull_count()).isTrue();
        assertThat(formatStats.getNull_count()).isEqualTo(2);
        assertThat(formatStats.isSetMin_value()).isTrue();
        assertThat(formatStats.isSetMax_value()).isTrue();

        // Truncated values should be at most TRUNCATE_LENGTH bytes
        assertThat(formatStats.getMin_value().length).isLessThanOrEqualTo(TRUNCATE_LENGTH);
        assertThat(formatStats.getMax_value().length).isLessThanOrEqualTo(TRUNCATE_LENGTH);
    }

    @Test
    void testOnlyMaxOmittedWhenOnlyMaxExceedsLimit()
    {
        // Min can be truncated (all-0x00), but max cannot (all-0xFF)
        byte[] allZeros = new byte[128];
        byte[] allOnes = new byte[128];
        Arrays.fill(allZeros, (byte) 0x00);
        Arrays.fill(allOnes, (byte) 0xFF);

        BinaryStatistics binaryStats = new BinaryStatistics();
        binaryStats.setMinMax(Binary.fromConstantByteArray(allZeros), Binary.fromConstantByteArray(allOnes));
        binaryStats.setNumNulls(10);

        Statistics formatStats = toParquetStatistics(binaryStats, TRUNCATE_LENGTH);

        // Null count should be preserved
        assertThat(formatStats.isSetNull_count()).isTrue();
        assertThat(formatStats.getNull_count()).isEqualTo(10);

        // Min should be preserved (can be truncated to TRUNCATE_LENGTH bytes of 0x00)
        assertThat(formatStats.isSetMin_value()).isTrue();
        assertThat(formatStats.getMin_value().length).isEqualTo(TRUNCATE_LENGTH);

        // Max should be omitted (all-0xFF cannot be truncated)
        assertThat(formatStats.isSetMax()).isFalse();
        assertThat(formatStats.isSetMax_value()).isFalse();
    }

    @Test
    void testGeometryLogicalTypeRoundTrip()
    {
        LogicalType logicalType = convertToLogicalType(geometryType("EPSG:3857"));

        assertThat(logicalType.getGEOMETRY().getCrs()).isEqualTo("EPSG:3857");
        assertThat(getLogicalTypeAnnotation(logicalType)).isEqualTo(geometryType("EPSG:3857"));
    }

    @Test
    void testGeographyLogicalTypeRoundTrip()
    {
        LogicalType logicalType = convertToLogicalType(geographyType());

        assertThat(logicalType.getGEOGRAPHY().getCrs()).isEqualTo("OGC:CRS84");
        assertThat(logicalType.getGEOGRAPHY().getAlgorithm().name()).isEqualTo("SPHERICAL");
        assertThat(getLogicalTypeAnnotation(logicalType)).isEqualTo(geographyType("OGC:CRS84", DEFAULT_ALGO));
    }

    @Test
    void testGeometryStatisticsAreOmitted()
    {
        PrimitiveType type = Types.optional(PrimitiveType.PrimitiveTypeName.BINARY)
                .as(geometryType("EPSG:3857"))
                .named("geom");

        assertThat(isMinMaxStatsSupported(type)).isFalse();

        org.apache.parquet.column.statistics.Statistics<?> statistics = org.apache.parquet.column.statistics.Statistics.createStats(type);
        statistics.updateStats(Binary.fromString("a"));
        statistics.updateStats(Binary.fromString("z"));

        Statistics parquetStatistics = toParquetStatistics(statistics, TRUNCATE_LENGTH);

        assertNoMinMax(parquetStatistics);
    }

    @Test
    void testGeographyStatisticsAreOmitted()
    {
        PrimitiveType type = Types.optional(PrimitiveType.PrimitiveTypeName.BINARY)
                .as(geographyType("OGC:CRS84", DEFAULT_ALGO))
                .named("geog");

        assertThat(isMinMaxStatsSupported(type)).isFalse();

        org.apache.parquet.column.statistics.Statistics<?> statistics = org.apache.parquet.column.statistics.Statistics.createStats(type);
        statistics.updateStats(Binary.fromString("a"));
        statistics.updateStats(Binary.fromString("z"));

        Statistics parquetStatistics = toParquetStatistics(statistics, TRUNCATE_LENGTH);

        assertNoMinMax(parquetStatistics);
    }

    @Test
    void testGeospatialStatisticsOmitExactSingleValue()
    {
        PrimitiveType geometry = Types.optional(PrimitiveType.PrimitiveTypeName.BINARY)
                .as(geometryType("EPSG:3857"))
                .named("geom");
        PrimitiveType geography = Types.optional(PrimitiveType.PrimitiveTypeName.BINARY)
                .as(geographyType("OGC:CRS84", DEFAULT_ALGO))
                .named("geog");

        assertGeospatialStatisticsOmitExactSingleValue(geometry);
        assertGeospatialStatisticsOmitExactSingleValue(geography);
    }

    @Test
    void testFromParquetGeospatialStatistics()
    {
        assertThat(fromParquetGeospatialStatistics(null)).isNull();

        // a bounding box without geometry types, with X and Y but no Z or M
        var statistics = fromParquetGeospatialStatistics(new GeospatialStatistics().setBbox(new BoundingBox(-10.0, 10.0, -20.0, 20.0)));
        assertThat(statistics.getGeospatialTypes()).isNull();
        var boundingBox = statistics.getBoundingBox();
        assertThat(boundingBox.isValid()).isTrue();
        assertThat(boundingBox.getXMin()).isEqualTo(-10.0);
        assertThat(boundingBox.getXMax()).isEqualTo(10.0);
        assertThat(boundingBox.getYMin()).isEqualTo(-20.0);
        assertThat(boundingBox.getYMax()).isEqualTo(20.0);
        assertThat(boundingBox.isZEmpty()).isTrue();
        assertThat(boundingBox.isMEmpty()).isTrue();

        // geometry types without a bounding box
        statistics = fromParquetGeospatialStatistics(new GeospatialStatistics().setGeospatial_types(ImmutableList.of(1)));
        assertThat(statistics.getBoundingBox()).isNull();
        assertThat(statistics.getGeospatialTypes().getTypes()).containsExactly(1);

        statistics = fromParquetGeospatialStatistics(new GeospatialStatistics()
                .setBbox(new BoundingBox(1.0, 2.0, 3.0, 4.0).setZmin(5.0).setZmax(6.0).setMmin(7.0).setMmax(8.0))
                .setGeospatial_types(ImmutableList.of(3001, 3002, 3003)));
        boundingBox = statistics.getBoundingBox();
        assertThat(boundingBox.getXMin()).isEqualTo(1.0);
        assertThat(boundingBox.getXMax()).isEqualTo(2.0);
        assertThat(boundingBox.getYMin()).isEqualTo(3.0);
        assertThat(boundingBox.getYMax()).isEqualTo(4.0);
        assertThat(boundingBox.getZMin()).isEqualTo(5.0);
        assertThat(boundingBox.getZMax()).isEqualTo(6.0);
        assertThat(boundingBox.getMMin()).isEqualTo(7.0);
        assertThat(boundingBox.getMMax()).isEqualTo(8.0);
        assertThat(statistics.getGeospatialTypes().getTypes()).containsExactlyInAnyOrder(3001, 3002, 3003);
    }

    private static void assertGeospatialStatisticsOmitExactSingleValue(PrimitiveType type)
    {
        Binary value = Binary.fromString("same");
        org.apache.parquet.column.statistics.Statistics<?> statistics = org.apache.parquet.column.statistics.Statistics.createStats(type);
        statistics.updateStats(value);
        statistics.updateStats(value);

        Statistics parquetStatistics = toParquetStatistics(statistics, TRUNCATE_LENGTH);

        assertThat(parquetStatistics.isSetNull_count()).isTrue();
        assertNoMinMax(parquetStatistics);

        parquetStatistics.setMin_value(value.getBytes());
        parquetStatistics.setMax_value(value.getBytes());
        org.apache.parquet.column.statistics.Statistics<?> readStatistics = fromParquetStatistics(null, parquetStatistics, type);

        assertThat(readStatistics.getNumNulls()).isEqualTo(0);
        assertThat(readStatistics.getMinBytes()).isNull();
        assertThat(readStatistics.getMaxBytes()).isNull();
    }

    private static void assertNoMinMax(Statistics statistics)
    {
        assertThat(statistics.isSetMin()).isFalse();
        assertThat(statistics.isSetMax()).isFalse();
        assertThat(statistics.isSetMin_value()).isFalse();
        assertThat(statistics.isSetMax_value()).isFalse();
    }
}
