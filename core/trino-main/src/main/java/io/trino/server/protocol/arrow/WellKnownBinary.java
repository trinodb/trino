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
package io.trino.server.protocol.arrow;

import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.spi.TrinoException;

import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static java.lang.Integer.reverseBytes;
import static java.util.Objects.requireNonNull;

/// Converts the extended well-known binary (EWKB) of geometry values to the ISO format, which has no spatial reference
/// ID (SRID), and its own numbers for geometries with a third dimension.
final class WellKnownBinary
{
    private static final int Z_FLAG = 0x8000_0000;
    private static final int SRID_FLAG = 0x2000_0000;
    private static final int ISO_Z_OFFSET = 1000;

    private static final int POINT = 1;
    private static final int LINE_STRING = 2;
    private static final int POLYGON = 3;
    private static final int GEOMETRY_COLLECTION = 7;

    private final Slice input;
    private final Slice output;
    private int inputPosition;
    private int outputPosition;
    private boolean bigEndian;

    private WellKnownBinary(Slice input)
    {
        this.input = requireNonNull(input, "input is null");
        this.output = Slices.allocate(input.length());
    }

    /// @param keepSrid whether to fail instead of dropping an SRID
    public static Slice toWellKnownBinary(Slice extended, boolean keepSrid)
    {
        int type = readInt(extended, 1, extended.getByte(0) == 0);
        if ((type & (Z_FLAG | SRID_FLAG)) == 0) {
            return extended;
        }
        WellKnownBinary converter = new WellKnownBinary(extended);
        converter.convertGeometry(keepSrid);
        return converter.output.slice(0, converter.outputPosition);
    }

    private void convertGeometry(boolean keepSrid)
    {
        bigEndian = input.getByte(inputPosition) == 0;
        copy(1);

        int type = readInt(input, inputPosition, bigEndian);
        inputPosition += Integer.BYTES;
        boolean hasZ = (type & Z_FLAG) != 0;
        if ((type & SRID_FLAG) != 0) {
            int srid = readInt(input, inputPosition, bigEndian);
            inputPosition += Integer.BYTES;
            if (keepSrid && srid != 0) {
                throw new TrinoException(NOT_SUPPORTED, "An Arrow geometry has no spatial reference ID, and the value has %s. Remove it with ST_SetSRID, use ST_AsEWKB, or disable arrow_strict_types.".formatted(srid));
            }
        }
        int baseType = type & ~(Z_FLAG | SRID_FLAG);
        writeInt(hasZ ? baseType + ISO_Z_OFFSET : baseType);

        int pointSize = (hasZ ? 3 : 2) * Double.BYTES;
        switch (baseType) {
            case POINT -> copy(pointSize);
            case LINE_STRING -> copyPoints(pointSize);
            case POLYGON -> {
                int rings = copyCount();
                for (int i = 0; i < rings; i++) {
                    copyPoints(pointSize);
                }
            }
            default -> {
                if (baseType > GEOMETRY_COLLECTION) {
                    throw new TrinoException(NOT_SUPPORTED, "Unsupported geometry type: " + baseType);
                }
                int geometries = copyCount();
                for (int i = 0; i < geometries; i++) {
                    convertGeometry(keepSrid);
                }
            }
        }
    }

    private void copyPoints(int pointSize)
    {
        copy(copyCount() * pointSize);
    }

    private int copyCount()
    {
        int count = readInt(input, inputPosition, bigEndian);
        copy(Integer.BYTES);
        return count;
    }

    private void copy(int length)
    {
        output.setBytes(outputPosition, input, inputPosition, length);
        inputPosition += length;
        outputPosition += length;
    }

    private void writeInt(int value)
    {
        output.setInt(outputPosition, bigEndian ? reverseBytes(value) : value);
        outputPosition += Integer.BYTES;
    }

    private static int readInt(Slice slice, int position, boolean bigEndian)
    {
        int value = slice.getInt(position);
        return bigEndian ? reverseBytes(value) : value;
    }
}
