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

import com.google.common.primitives.Bytes;
import org.apache.parquet.format.BoundingBox;
import org.apache.parquet.format.GeospatialStatistics;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;

import static java.lang.Double.NEGATIVE_INFINITY;
import static java.lang.Double.NaN;
import static java.lang.Double.POSITIVE_INFINITY;
import static java.nio.ByteOrder.BIG_ENDIAN;
import static java.nio.ByteOrder.LITTLE_ENDIAN;
import static java.util.Collections.nCopies;
import static org.assertj.core.api.Assertions.assertThat;

class TestGeometryStatisticsBuilder
{
    private static final int EWKB_Z_FLAG = 0x80000000;
    private static final int EWKB_M_FLAG = 0x40000000;
    private static final int EWKB_SRID_FLAG = 0x20000000;

    @Test
    void testBoundingBox()
    {
        // a NaN ordinate contributes nothing to its dimension
        assertBoundingBox(new BoundingBox(0, 18, 0, 1), point(0, 0), lineString(NaN, 0, 12, 0, 18, 1));
        assertBoundingBox(new BoundingBox(12, 18, 0, 1), collection(7, lineString(NaN, 0, 12, 0, 18, 1)));
        assertBoundingBox(new BoundingBox(42, 42, 7, 7), point(42, NaN), point(NaN, 7));
        // a hole outside the shell makes the polygon invalid, but the bounding box still covers it
        assertBoundingBox(new BoundingBox(0, 6, 0, 6), polygon(new double[] {0, 0, 1, 0, 1, 1, 0, 1, 0, 0}, new double[] {5, 5, 6, 5, 6, 6, 5, 6, 5, 5}));
        assertBoundingBox(new BoundingBox(NEGATIVE_INFINITY, 1, 0, POSITIVE_INFINITY), point(NEGATIVE_INFINITY, 0), point(1, POSITIVE_INFINITY));
        assertBoundingBox(new BoundingBox(1, 1, 2, 2), geometry(LITTLE_ENDIAN, EWKB_Z_FLAG | EWKB_SRID_FLAG | 1, srid(4326), ordinates(1, 2, 3)));
    }

    @Test
    void testGeometryTypes()
    {
        // an empty point adds its type but no bounding box
        GeospatialStatistics statistics = statistics(geometry(LITTLE_ENDIAN, 1001, ordinates(NaN, NaN, NaN)));
        assertThat(statistics.getGeospatial_types()).containsExactly(1001);
        assertThat(statistics.getBbox()).isNull();
        // a bounding box needs both X and Y
        statistics = statistics(point(42, NaN));
        assertThat(statistics.getGeospatial_types()).containsExactly(1);
        assertThat(statistics.getBbox()).isNull();

        // each geometry has its own byte order
        statistics = statistics(
                collection(4, point(-1, 0)),
                collection(5, lineString(0, 0, 1, 1), geometry(BIG_ENDIAN, 2, count(BIG_ENDIAN, 2), ordinates(BIG_ENDIAN, 2, 3, 4, 5))),
                collection(6, polygon(new double[] {0, -2, 1, -2, 1, -1, 0, -2})));
        assertThat(statistics.getGeospatial_types()).containsExactly(4, 5, 6);
        assertThat(statistics.getBbox()).isEqualTo(new BoundingBox(-1, 4, -2, 5));

        // the bounding box has no Z or M range
        statistics = statistics(geometry(LITTLE_ENDIAN, 3002, count(2), ordinates(1, 2, 3, 4, 5, 6, 7, 8)));
        assertThat(statistics.getGeospatial_types()).containsExactly(3002);
        assertThat(statistics.getBbox()).isEqualTo(new BoundingBox(1, 5, 2, 6));

        assertThat(statistics(geometry(LITTLE_ENDIAN, 1002, count(2), ordinates(0, 0, NaN, 1, 1, 5))).getGeospatial_types()).containsExactly(1002);
        assertThat(statistics(geometry(LITTLE_ENDIAN, EWKB_Z_FLAG | 1, ordinates(1, 2, 3))).getGeospatial_types()).containsExactly(1001);
        assertThat(statistics(geometry(LITTLE_ENDIAN, EWKB_M_FLAG | 1, ordinates(1, 2, 3))).getGeospatial_types()).containsExactly(2001);
        assertThat(statistics(point(1, 2), point(3, 4)).getGeospatial_types()).containsExactly(1);

        assertThat(new GeometryStatisticsBuilder().build()).isNull();
    }

    @Test
    void testValueThatCannotBeReadDropsStatistics()
    {
        assertDropsStatistics(Bytes.concat(point(1, 2), new byte[] {0}));
        // a count is unsigned, so -1 is more coordinates or members than the value holds
        assertDropsStatistics(geometry(LITTLE_ENDIAN, 2, count(-1)));
        assertDropsStatistics(geometry(LITTLE_ENDIAN, 7, count(-1)));
        assertDropsStatistics(geometry(LITTLE_ENDIAN, 8, count(0)));
        assertDropsStatistics(geometry(LITTLE_ENDIAN, 0, ordinates(1, 2)));
        assertDropsStatistics(geometry(LITTLE_ENDIAN, 4001, ordinates(1, 2)));
        // EWKB flags and ISO dimension codes cannot be combined
        assertDropsStatistics(geometry(LITTLE_ENDIAN, EWKB_Z_FLAG | 1001, ordinates(1, 2, 3)));
        byte[] invalidByteOrder = point(1, 2);
        invalidByteOrder[0] = 2;
        assertDropsStatistics(invalidByteOrder);
        // members must match the collection's dimensions and the member type required by a multi-geometry
        assertDropsStatistics(collection(4, lineString(1, 2, 3, 4)));
        assertDropsStatistics(collection(7, geometry(LITTLE_ENDIAN, 1001, ordinates(1, 2, 3))));

        // 10,000 nested geometry collections
        byte[] nestedCollectionHeaders = Bytes.concat(nCopies(10_000, geometry(LITTLE_ENDIAN, 7, count(1))).toArray(byte[][]::new));
        assertDropsStatistics(Bytes.concat(nestedCollectionHeaders, point(1, 2)));

        byte[] value = collection(7, polygon(new double[] {0, 0, 1, 0, 1, 1, 0, 0}), lineString(1, 2, 3, 4), geometry(LITTLE_ENDIAN, EWKB_SRID_FLAG | 1, srid(4326), ordinates(1, 2)));
        assertThat(statistics(value).getGeospatial_types()).containsExactly(7);
        for (int length = 0; length < value.length; length++) {
            assertDropsStatistics(Arrays.copyOf(value, length));
        }
    }

    private static void assertBoundingBox(BoundingBox expected, byte[]... values)
    {
        assertThat(statistics(values).getBbox()).isEqualTo(expected);
    }

    // a valid value after the one that cannot be read does not bring the statistics back
    private static void assertDropsStatistics(byte[] value)
    {
        assertThat(statistics(point(1, 2), value, point(3, 4))).isNull();
    }

    private static GeospatialStatistics statistics(byte[]... values)
    {
        GeometryStatisticsBuilder builder = new GeometryStatisticsBuilder();
        for (byte[] value : values) {
            // the value sits between other bytes, as it does in a block
            byte[] bytes = Bytes.concat(new byte[] {9, 9, 9}, value, new byte[] {9, 9});
            builder.add(bytes, 3, value.length);
        }
        return builder.build();
    }

    private static byte[] point(double x, double y)
    {
        return geometry(LITTLE_ENDIAN, 1, ordinates(x, y));
    }

    private static byte[] lineString(double... coordinates)
    {
        return geometry(LITTLE_ENDIAN, 2, count(coordinates.length / 2), ordinates(coordinates));
    }

    private static byte[] polygon(double[]... rings)
    {
        byte[] body = count(rings.length);
        for (double[] ring : rings) {
            body = Bytes.concat(body, count(ring.length / 2), ordinates(ring));
        }
        return geometry(LITTLE_ENDIAN, 3, body);
    }

    private static byte[] collection(int typeCode, byte[]... members)
    {
        return geometry(LITTLE_ENDIAN, typeCode, count(members.length), Bytes.concat(members));
    }

    private static byte[] geometry(ByteOrder order, int typeCode, byte[]... body)
    {
        ByteBuffer header = ByteBuffer.allocate(Byte.BYTES + Integer.BYTES).order(order);
        header.put(order == BIG_ENDIAN ? (byte) 0 : (byte) 1);
        header.putInt(typeCode);
        return Bytes.concat(header.array(), Bytes.concat(body));
    }

    private static byte[] count(int count)
    {
        return count(LITTLE_ENDIAN, count);
    }

    private static byte[] count(ByteOrder order, int count)
    {
        return ByteBuffer.allocate(Integer.BYTES).order(order).putInt(count).array();
    }

    private static byte[] srid(int srid)
    {
        return ByteBuffer.allocate(Integer.BYTES).order(LITTLE_ENDIAN).putInt(srid).array();
    }

    private static byte[] ordinates(double... ordinates)
    {
        return ordinates(LITTLE_ENDIAN, ordinates);
    }

    private static byte[] ordinates(ByteOrder order, double... ordinates)
    {
        ByteBuffer buffer = ByteBuffer.allocate(ordinates.length * Double.BYTES).order(order);
        for (double ordinate : ordinates) {
            buffer.putDouble(ordinate);
        }
        return buffer.array();
    }
}
