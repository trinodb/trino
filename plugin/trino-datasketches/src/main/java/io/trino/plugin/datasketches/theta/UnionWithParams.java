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
import io.trino.plugin.datasketches.state.SketchState;
import io.trino.spi.TrinoException;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.VariableWidthBlockBuilder;
import io.trino.spi.function.AggregationFunction;
import io.trino.spi.function.AggregationState;
import io.trino.spi.function.CombineFunction;
import io.trino.spi.function.InputFunction;
import io.trino.spi.function.OutputFunction;
import io.trino.spi.function.SqlNullable;
import io.trino.spi.function.SqlType;
import io.trino.spi.type.StandardTypes;
import org.apache.datasketches.common.SketchesArgumentException;

import static io.trino.plugin.datasketches.theta.ThetaSketches.invalidSketch;
import static io.trino.plugin.datasketches.theta.ThetaSketches.validateSeed;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static java.lang.Math.toIntExact;
import static org.apache.datasketches.thetacommon.ThetaUtil.checkNomLongs;

@AggregationFunction("theta_sketch_union")
public final class UnionWithParams
{
    private UnionWithParams() {}

    @InputFunction
    public static void input(@AggregationState SketchState state, @SqlType(StandardTypes.VARBINARY) Slice inputValue, @SqlType(StandardTypes.INTEGER) long nominalEntries, @SqlType(StandardTypes.BIGINT) long seed)
    {
        int nominalEntriesValue = toIntExact(nominalEntries);
        validateArguments(nominalEntriesValue, seed);
        addSketch(state, inputValue, nominalEntriesValue, seed);
    }

    static void addSketch(SketchState state, Slice inputValue, int nominalEntries, long seed)
    {
        if (state.hasSketch()) {
            checkSameSeed(state.getSeed(), seed);
        }

        state.setNominalEntries(nominalEntries);
        state.setSeed(seed);
        try {
            state.addSketch(inputValue);
        }
        catch (SketchesArgumentException e) {
            throw invalidSketch(e);
        }
        catch (IndexOutOfBoundsException e) {
            throw invalidSketch(e);
        }
    }

    private static void validateArguments(int nominalEntries, long seed)
    {
        try {
            checkNomLongs(nominalEntries);
        }
        catch (SketchesArgumentException e) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, e.getMessage(), e);
        }
        validateSeed(seed);
    }

    /// The library compares only 16-bit hashes of the seeds, and does not compare them for an empty sketch.
    private static void checkSameSeed(long groupSeed, long seed)
    {
        if (groupSeed != seed) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Cannot union theta sketches with different seeds: %s and %s".formatted(groupSeed, seed));
        }
    }

    @CombineFunction
    public static void combine(@AggregationState SketchState state, SketchState otherState)
    {
        if (!otherState.hasSketch()) {
            return;
        }

        if (!state.hasSketch()) {
            state.setSeed(otherState.getSeed());
            state.setNominalEntries(otherState.getNominalEntries());
            state.addSketch(otherState.getSketch());
            return;
        }

        checkSameSeed(state.getSeed(), otherState.getSeed());
        state.merge(otherState);
    }

    @SqlNullable
    @OutputFunction(StandardTypes.VARBINARY)
    public static void output(@AggregationState SketchState state, BlockBuilder out)
    {
        Slice sketch = state.getSketch();
        if (sketch == null) {
            out.appendNull();
            return;
        }

        VariableWidthBlockBuilder blockBuilder = (VariableWidthBlockBuilder) out;
        blockBuilder.writeEntry(sketch, 0, sketch.length());
    }
}
