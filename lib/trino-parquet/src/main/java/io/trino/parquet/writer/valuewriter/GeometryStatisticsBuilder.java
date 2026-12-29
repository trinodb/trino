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

import com.google.common.collect.ImmutableList;
import jakarta.annotation.Nullable;
import org.apache.parquet.format.BoundingBox;
import org.apache.parquet.format.GeospatialStatistics;

import java.lang.invoke.VarHandle;

import static java.lang.Double.NEGATIVE_INFINITY;
import static java.lang.Double.POSITIVE_INFINITY;
import static java.lang.Double.isNaN;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.lang.invoke.MethodHandles.byteArrayViewVarHandle;
import static java.nio.ByteOrder.BIG_ENDIAN;
import static java.nio.ByteOrder.LITTLE_ENDIAN;

/// Accumulates the geospatial statistics of a column chunk of geometry values encoded as WKB.
///
/// The statistics must cover every value, since readers skip a column chunk whose bounding box misses
/// their filter. A value that cannot be read, such as malformed WKB, a type other than the seven OGC
/// geometry types, or bytes left after the geometry, therefore drops the statistics for the whole column
/// chunk, rather than failing the write.
///
/// The bounding box covers X and Y only, and is linear, so it is not valid for geography values.
/// A NaN ordinate is empty and adds nothing to its dimension, while an infinite one is kept.
/// The types are the ISO WKB codes of the values, including empty ones.
final class GeometryStatisticsBuilder
{
    private static final VarHandle INT_LITTLE_ENDIAN = byteArrayViewVarHandle(int[].class, LITTLE_ENDIAN);
    private static final VarHandle INT_BIG_ENDIAN = byteArrayViewVarHandle(int[].class, BIG_ENDIAN);
    private static final VarHandle DOUBLE_LITTLE_ENDIAN = byteArrayViewVarHandle(double[].class, LITTLE_ENDIAN);
    private static final VarHandle DOUBLE_BIG_ENDIAN = byteArrayViewVarHandle(double[].class, BIG_ENDIAN);

    private static final int POINT = 1;
    private static final int LINE_STRING = 2;
    private static final int POLYGON = 3;
    private static final int MULTI_POINT = 4;
    private static final int MULTI_LINE_STRING = 5;
    private static final int MULTI_POLYGON = 6;
    private static final int GEOMETRY_COLLECTION = 7;
    private static final int ANY_TYPE = 0;

    // ISO WKB encodes the dimensions in the thousands digit of the type code: XY, XYZ, XYM or XYZM
    private static final int ISO_DIMENSION_DIVISOR = 1000;
    private static final int XYZM = 3;
    private static final int ANY_DIMENSION = -1;

    // EWKB instead sets flags in the high bits of the type code
    private static final int EWKB_Z_FLAG = 0x80000000;
    private static final int EWKB_M_FLAG = 0x40000000;
    private static final int EWKB_SRID_FLAG = 0x20000000;
    private static final int EWKB_FLAGS = EWKB_Z_FLAG | EWKB_M_FLAG | EWKB_SRID_FLAG;

    // byte order and type code
    private static final int HEADER_SIZE = Byte.BYTES + Integer.BYTES;
    // bounds the recursion through nested collections; a deeper value drops the statistics for the chunk
    private static final int MAX_NESTING_DEPTH = 64;
    // each dimension has a byte of type bits, one for each base type from 1 to 7
    private static final int TYPE_BITS_PER_DIMENSION = Byte.SIZE;

    private double xMin = POSITIVE_INFINITY;
    private double xMax = NEGATIVE_INFINITY;
    private double yMin = POSITIVE_INFINITY;
    private double yMax = NEGATIVE_INFINITY;
    private boolean hasX;
    private boolean hasY;
    // bit (TYPE_BITS_PER_DIMENSION * dimension + base type) is set for each type seen, so the bits in order are the ISO codes in order
    private int geometryTypes;
    private boolean aborted;

    public void add(byte[] bytes, int offset, int length)
    {
        // a value that could not be read has already dropped the statistics
        if (aborted) {
            return;
        }
        try {
            int end = offset + length;
            int position = readGeometry(bytes, offset, end, ANY_TYPE, ANY_DIMENSION, 1);
            // bytes left after the geometry were not read, so they may hold coordinates outside the bounding box
            checkWkb(position == end);
        }
        catch (InvalidWkbException _) {
            aborted = true;
        }
    }

    /// Returns the statistics of the values added, or null when a value could not be read or there are no statistics to record
    @Nullable
    public GeospatialStatistics build()
    {
        // every value read sets a type bit, so no type bit means no values
        if (aborted || geometryTypes == 0) {
            return null;
        }
        GeospatialStatistics statistics = new GeospatialStatistics();
        if (hasX && hasY) {
            statistics.setBbox(new BoundingBox(xMin, xMax, yMin, yMax));
        }
        ImmutableList.Builder<Integer> types = ImmutableList.builder();
        for (int bit = 0; bit < Integer.SIZE; bit++) {
            if ((geometryTypes & (1 << bit)) != 0) {
                types.add(bit % TYPE_BITS_PER_DIMENSION + ISO_DIMENSION_DIVISOR * (bit / TYPE_BITS_PER_DIMENSION));
            }
        }
        statistics.setGeospatial_types(types.build());
        return statistics;
    }

    // a geometry is a byte order, a type code, an SRID when EWKB flags one, and then the body of its type
    private int readGeometry(byte[] bytes, int position, int end, int expectedType, int expectedDimension, int depth)
    {
        checkWkb(depth <= MAX_NESTING_DEPTH);
        checkRemaining(position, end, HEADER_SIZE);
        // each geometry, nested ones included, has its own byte order
        boolean bigEndian = switch (bytes[position]) {
            case 0 -> true;
            case 1 -> false;
            default -> throw new InvalidWkbException();
        };
        int typeCode = readInt(bytes, position + 1, bigEndian);
        position += HEADER_SIZE;

        int type;
        int dimension;
        if ((typeCode & EWKB_FLAGS) == 0) {
            type = typeCode % ISO_DIMENSION_DIVISOR;
            dimension = typeCode / ISO_DIMENSION_DIVISOR;
        }
        else {
            // an ISO dimension in an EWKB type code leaves the type out of range
            type = typeCode & ~EWKB_FLAGS;
            dimension = 0;
            if ((typeCode & EWKB_Z_FLAG) != 0) {
                dimension += 1;
            }
            if ((typeCode & EWKB_M_FLAG) != 0) {
                dimension += 2;
            }
            if ((typeCode & EWKB_SRID_FLAG) != 0) {
                checkRemaining(position, end, Integer.BYTES);
                position += Integer.BYTES;
            }
        }
        checkWkb(type >= POINT && type <= GEOMETRY_COLLECTION && dimension <= XYZM);
        // MULTIPOINT, MULTILINESTRING and MULTIPOLYGON require a member type, and every member has the dimensions of its parent
        checkWkb(expectedType == ANY_TYPE || type == expectedType);
        checkWkb(expectedDimension == ANY_DIMENSION || dimension == expectedDimension);
        if (depth == 1) {
            geometryTypes |= 1 << (TYPE_BITS_PER_DIMENSION * dimension + type);
        }

        // X and Y, then Z and M when present, which the bounding box leaves out
        int coordinateSize = (2 + Integer.bitCount(dimension)) * Double.BYTES;
        return switch (type) {
            case POINT -> {
                checkRemaining(position, end, coordinateSize);
                yield readCoordinates(bytes, position, 1, coordinateSize, bigEndian);
            }
            case LINE_STRING -> readCoordinateSequence(bytes, position, end, coordinateSize, bigEndian);
            case POLYGON -> {
                // every ring, holes included, adds to the bounding box, since a hole of an invalid polygon may lie outside the shell
                int ringCount = readCount(bytes, position, end, Integer.BYTES, bigEndian);
                position += Integer.BYTES;
                for (int ring = 0; ring < ringCount; ring++) {
                    position = readCoordinateSequence(bytes, position, end, coordinateSize, bigEndian);
                }
                yield position;
            }
            case MULTI_POINT -> readMembers(bytes, position, end, POINT, dimension, depth, bigEndian);
            case MULTI_LINE_STRING -> readMembers(bytes, position, end, LINE_STRING, dimension, depth, bigEndian);
            case MULTI_POLYGON -> readMembers(bytes, position, end, POLYGON, dimension, depth, bigEndian);
            case GEOMETRY_COLLECTION -> readMembers(bytes, position, end, ANY_TYPE, dimension, depth, bigEndian);
            default -> throw new InvalidWkbException();
        };
    }

    private int readMembers(byte[] bytes, int position, int end, int memberType, int dimension, int depth, boolean bigEndian)
    {
        int memberCount = readCount(bytes, position, end, HEADER_SIZE, bigEndian);
        position += Integer.BYTES;
        for (int member = 0; member < memberCount; member++) {
            position = readGeometry(bytes, position, end, memberType, dimension, depth + 1);
        }
        return position;
    }

    private int readCoordinateSequence(byte[] bytes, int position, int end, int coordinateSize, boolean bigEndian)
    {
        int pointCount = readCount(bytes, position, end, coordinateSize, bigEndian);
        return readCoordinates(bytes, position + Integer.BYTES, pointCount, coordinateSize, bigEndian);
    }

    // the caller has checked that the coordinates are within the value
    private int readCoordinates(byte[] bytes, int position, int count, int coordinateSize, boolean bigEndian)
    {
        for (int i = 0; i < count; i++) {
            double x = readDouble(bytes, position, bigEndian);
            double y = readDouble(bytes, position + Double.BYTES, bigEndian);
            // NaN is an empty ordinate, and each dimension is bounded on its own
            if (!isNaN(x)) {
                xMin = min(xMin, x);
                xMax = max(xMax, x);
                hasX = true;
            }
            if (!isNaN(y)) {
                yMin = min(yMin, y);
                yMax = max(yMax, y);
                hasY = true;
            }
            position += coordinateSize;
        }
        return position;
    }

    // an unsigned count, checked against the bytes left so that a malformed count cannot loop past the end of the value
    private static int readCount(byte[] bytes, int position, int end, int minimumElementSize, boolean bigEndian)
    {
        checkRemaining(position, end, Integer.BYTES);
        long count = Integer.toUnsignedLong(readInt(bytes, position, bigEndian));
        checkWkb(count * minimumElementSize <= end - position - Integer.BYTES);
        return (int) count;
    }

    private static int readInt(byte[] bytes, int position, boolean bigEndian)
    {
        if (bigEndian) {
            return (int) INT_BIG_ENDIAN.get(bytes, position);
        }
        return (int) INT_LITTLE_ENDIAN.get(bytes, position);
    }

    private static double readDouble(byte[] bytes, int position, boolean bigEndian)
    {
        if (bigEndian) {
            return (double) DOUBLE_BIG_ENDIAN.get(bytes, position);
        }
        return (double) DOUBLE_LITTLE_ENDIAN.get(bytes, position);
    }

    private static void checkRemaining(int position, int end, int size)
    {
        checkWkb(end - position >= size);
    }

    private static void checkWkb(boolean valid)
    {
        if (!valid) {
            throw new InvalidWkbException();
        }
    }

    private static final class InvalidWkbException
            extends RuntimeException
    {
        public InvalidWkbException()
        {
            // a malformed value is expected input, so the exception records no stack trace
            super(null, null, false, false);
        }
    }
}
