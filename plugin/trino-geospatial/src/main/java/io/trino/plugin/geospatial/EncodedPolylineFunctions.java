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
package io.trino.plugin.geospatial;

import com.google.common.base.Joiner;
import io.airlift.slice.DynamicSliceOutput;
import io.airlift.slice.Slice;
import io.trino.geospatial.GeometryType;
import io.trino.spi.TrinoException;
import io.trino.spi.function.Description;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.SqlType;
import io.trino.spi.type.StandardTypes;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.CoordinateSequence;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.GeometryFactory;
import org.locationtech.jts.geom.LineString;
import org.locationtech.jts.geom.impl.CoordinateArraySequence;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import static io.trino.geospatial.GeometryType.LINE_STRING;
import static io.trino.geospatial.GeometryType.MULTI_POINT;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static java.lang.Math.addExact;
import static java.lang.Math.multiplyExact;
import static java.lang.Math.subtractExact;
import static java.lang.String.format;
import static java.util.Objects.requireNonNull;

/**
 * A set of functions to convert between geometries and encoded polylines.
 *
 * @see <a href="https://developers.google.com/maps/documentation/utilities/polylinealgorithm">
 *         https://developers.google.com/maps/documentation/utilities/polylinealgorithm</a> for a description of encoded polylines.
 */
public final class EncodedPolylineFunctions
{
    private static final GeometryFactory GEOMETRY_FACTORY = new GeometryFactory();

    private EncodedPolylineFunctions() {}

    @Description("Decodes a polyline to a linestring")
    @ScalarFunction("from_encoded_polyline")
    @SqlType(StandardTypes.GEOMETRY)
    public static Geometry fromEncodedPolyline(@SqlType(StandardTypes.VARCHAR) Slice input)
    {
        return decodePolyline(input.toStringUtf8());
    }

    private static LineString decodePolyline(String polyline)
    {
        List<Coordinate> coordinates = new ArrayList<>();

        PolylineReader reader = new PolylineReader(polyline);
        long latitude = 0;
        long longitude = 0;

        while (reader.hasNext()) {
            latitude = addDelta(latitude, reader.nextDelta());
            longitude = addDelta(longitude, reader.nextDelta());
            coordinates.add(new Coordinate(longitude * 1e-5, latitude * 1e-5));
        }

        // JTS LineString requires 0 or >= 2 points, so a single point decodes to empty
        if (coordinates.size() < 2) {
            return GEOMETRY_FACTORY.createLineString();
        }

        CoordinateSequence sequence = new CoordinateArraySequence(coordinates.toArray(new Coordinate[0]));
        return new LineString(sequence, GEOMETRY_FACTORY);
    }

    private static long addDelta(long value, long delta)
    {
        try {
            return addExact(value, delta);
        }
        catch (ArithmeticException e) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Invalid encoded polyline: value out of range", e);
        }
    }

    @Description("Encodes a linestring or multipoint geometry to a polyline")
    @ScalarFunction("to_encoded_polyline")
    @SqlType(StandardTypes.VARCHAR)
    public static Slice toEncodedPolyline(@SqlType(StandardTypes.GEOMETRY) Geometry geometry)
    {
        validateType("encode_polyline", geometry, Set.of(LINE_STRING, MULTI_POINT));
        GeometryType geometryType = GeometryType.getForJtsGeometryType(geometry.getGeometryType());
        return switch (geometryType) {
            case LINE_STRING, MULTI_POINT -> encodePolyline(geometry);
            default -> throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Unexpected geometry type: " + geometryType);
        };
    }

    private static Slice encodePolyline(Geometry geometry)
    {
        long lastLatitude = 0;
        long lastLongitude = 0;

        DynamicSliceOutput output = new DynamicSliceOutput(0);

        Coordinate[] coordinates = geometry.getCoordinates();
        for (Coordinate coordinate : coordinates) {
            long latitude = scale(coordinate.getY());
            long longitude = scale(coordinate.getX());

            encode(zigzagDelta(latitude, lastLatitude), output);
            encode(zigzagDelta(longitude, lastLongitude), output);

            lastLatitude = latitude;
            lastLongitude = longitude;
        }
        return output.slice();
    }

    private static long scale(double coordinate)
    {
        double scaled = coordinate * 1e5;
        // 2^63 is rounded to Long.MAX_VALUE, which converts back to the same double. The negated condition also rejects NaN.
        if (!(Math.abs(scaled) <= 0x1p63)) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Cannot encode polyline: value out of range");
        }
        return Math.round(scaled);
    }

    private static long zigzagDelta(long value, long previous)
    {
        try {
            long doubled = multiplyExact(subtractExact(value, previous), 2);
            return doubled < 0 ? ~doubled : doubled;
        }
        catch (ArithmeticException e) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Cannot encode polyline: value out of range", e);
        }
    }

    private static void encode(long value, DynamicSliceOutput output)
    {
        while (value >= 0x20) {
            output.appendByte((byte) ((0x20 | (value & 0x1F)) + 63));
            value >>= 5;
        }
        output.appendByte((byte) (value + 63));
    }

    private static void validateType(String function, Geometry geometry, Set<GeometryType> validTypes)
    {
        GeometryType type = GeometryType.getForJtsGeometryType(geometry.getGeometryType());
        if (!validTypes.contains(type)) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, format("%s only applies to %s. Input type is: %s", function, Joiner.on(" or ").join(validTypes), type));
        }
    }

    private static final class PolylineReader
    {
        private final String polyline;
        private int index;

        public PolylineReader(String polyline)
        {
            this.polyline = requireNonNull(polyline, "polyline is null");
        }

        public boolean hasNext()
        {
            return index < polyline.length();
        }

        public long nextDelta()
        {
            long value = 0;
            int shift = 0;
            int chunk;
            do {
                if (index >= polyline.length()) {
                    throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Invalid encoded polyline: unexpected end of input");
                }
                chunk = polyline.charAt(index) - 63;
                index++;
                if (chunk < 0 || chunk > 0x3F) {
                    throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Invalid encoded polyline: invalid character at position " + index);
                }
                // The encoder writes a non-negative long, so the 13th chunk holds only its 3 highest bits
                if (shift == 60 && chunk > 0x7) {
                    throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Invalid encoded polyline: value out of range");
                }
                value |= (long) (chunk & 0x1F) << shift;
                shift += 5;
            }
            while (chunk >= 0x20);
            return (value & 1) != 0 ? ~(value >> 1) : (value >> 1);
        }
    }
}
