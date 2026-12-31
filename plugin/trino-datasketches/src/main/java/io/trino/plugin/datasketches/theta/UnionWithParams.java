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

import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static java.lang.Math.toIntExact;
import static org.apache.datasketches.common.Util.computeSeedHash;
import static org.apache.datasketches.thetacommon.ThetaUtil.checkNomLongs;

@AggregationFunction("theta_sketch_union")
public final class UnionWithParams
{
    private UnionWithParams() {}

    @InputFunction
    public static void input(@AggregationState SketchState state, @SqlType(StandardTypes.VARBINARY) Slice inputValue, @SqlType(StandardTypes.INTEGER) long nominalEntries, @SqlType(StandardTypes.BIGINT) long seed)
    {
        validateArguments(toIntExact(nominalEntries), seed);
        state.setNominalEntries(toIntExact(nominalEntries));
        state.setSeed(seed);
        state.addSketch(inputValue);
    }

    private static void validateArguments(int nominalEntries, long seed)
    {
        try {
            checkNomLongs(nominalEntries);
            computeSeedHash(seed);
        }
        catch (SketchesArgumentException e) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, e.getMessage(), e);
        }
    }

    @CombineFunction
    public static void combine(@AggregationState SketchState state, SketchState otherState)
    {
        if (otherState.getSketch() == null) {
            return;
        }

        if (state.getSketch() == null) {
            state.setSeed(otherState.getSeed());
            state.setNominalEntries(otherState.getNominalEntries());
            state.addSketch(otherState.getSketch());
            return;
        }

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
