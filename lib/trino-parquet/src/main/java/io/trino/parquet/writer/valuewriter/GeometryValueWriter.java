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
package io.trino.parquet.writer.valuewriter;

import jakarta.annotation.Nullable;
import org.apache.parquet.format.GeospatialStatistics;
import org.apache.parquet.schema.PrimitiveType;

/// Writes the WKB values of a column annotated as geometry, and collects the bounding box and
/// geometry types of the values for the geospatial statistics of the column chunk.
public class GeometryValueWriter
        extends BinaryValueWriter
{
    // page resets keep these statistics, and each column chunk gets a new writer
    private final GeometryStatisticsBuilder statisticsBuilder = new GeometryStatisticsBuilder();

    public GeometryValueWriter(ValuesWriter valuesWriter, PrimitiveType parquetType)
    {
        super(valuesWriter, parquetType);
    }

    /// Returns the geospatial statistics of the values written, or null when there are none or they could not cover every value
    @Nullable
    public GeospatialStatistics getGeospatialStatistics()
    {
        return statisticsBuilder.build();
    }

    // the footer has no binary min/max for geometry, so the values only update the geospatial statistics
    @Override
    void updateStatistics(byte[] bytes, int offset, int length)
    {
        statisticsBuilder.add(bytes, offset, length);
    }
}
