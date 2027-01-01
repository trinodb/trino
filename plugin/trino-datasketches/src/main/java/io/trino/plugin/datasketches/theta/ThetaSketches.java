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
package io.trino.plugin.datasketches.theta;

import io.airlift.slice.Slice;
import io.trino.spi.TrinoException;
import org.apache.datasketches.common.SketchesArgumentException;
import org.apache.datasketches.theta.ThetaSketch;

import java.lang.foreign.MemorySegment;

import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static org.apache.datasketches.common.Util.computeSeedHash;

public final class ThetaSketches
{
    private ThetaSketches() {}

    public static ThetaSketch wrapSketch(Slice value, long seed)
    {
        MemorySegment segment = MemorySegment.ofArray(value.byteArray())
                .asSlice(value.byteArrayOffset(), value.length());
        ThetaSketch sketch = ThetaSketch.wrap(segment, seed);
        // The library accepts a theta that is not positive, but then returns a negative or infinite cardinality,
        // or fails to compute the result of a union
        if (sketch.getThetaLong() <= 0) {
            throw new SketchesArgumentException("Possible corruption: theta is not positive: " + sketch.getThetaLong());
        }
        return sketch;
    }

    static void validateSeed(long seed)
    {
        try {
            computeSeedHash(seed);
        }
        catch (SketchesArgumentException e) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, e.getMessage(), e);
        }
    }

    static TrinoException invalidSketch(SketchesArgumentException e)
    {
        return new TrinoException(INVALID_FUNCTION_ARGUMENT, "Cannot read theta sketch: " + e.getMessage(), e);
    }

    /// The library does not check the length of all sketches, and can read past the end of a truncated one.
    static TrinoException invalidSketch(IndexOutOfBoundsException e)
    {
        return new TrinoException(INVALID_FUNCTION_ARGUMENT, "Cannot read theta sketch: unexpected end of data", e);
    }
}
