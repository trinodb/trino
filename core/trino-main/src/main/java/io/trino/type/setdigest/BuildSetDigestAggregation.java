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

package io.trino.type.setdigest;

import io.airlift.slice.Slice;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.function.AggregationFunction;
import io.trino.spi.function.AggregationState;
import io.trino.spi.function.CombineFunction;
import io.trino.spi.function.InputFunction;
import io.trino.spi.function.OutputFunction;
import io.trino.spi.function.SqlNullable;
import io.trino.spi.function.SqlType;
import io.trino.spi.function.TypeParameter;
import io.trino.spi.type.StandardTypes;

@AggregationFunction("make_set_digest")
public final class BuildSetDigestAggregation
{
    private static final SetDigestStateSerializer SERIALIZER = new SetDigestStateSerializer();

    private BuildSetDigestAggregation() {}

    @InputFunction
    @TypeParameter("T")
    public static void input(@AggregationState SetDigestState state, @SqlType("T") long value)
    {
        SetDigest digest = getOrCreateDigest(state);
        state.addMemoryUsage(-digest.estimatedInMemorySize());
        digest.add(value);
        state.addMemoryUsage(digest.estimatedInMemorySize());
    }

    @InputFunction
    @TypeParameter("T")
    public static void input(@AggregationState SetDigestState state, @SqlType("T") Slice value)
    {
        SetDigest digest = getOrCreateDigest(state);
        state.addMemoryUsage(-digest.estimatedInMemorySize());
        digest.add(value);
        state.addMemoryUsage(digest.estimatedInMemorySize());
    }

    private static SetDigest getOrCreateDigest(SetDigestState state)
    {
        SetDigest digest = state.getDigest();
        if (digest == null) {
            digest = new SetDigest();
            state.setDigest(digest);
        }
        return digest;
    }

    @CombineFunction
    public static void combine(SetDigestState state, SetDigestState otherState)
    {
        if (state.getDigest() == null) {
            SetDigest copy = new SetDigest();
            copy.mergeWith(otherState.getDigest());
            state.setDigest(copy);
        }
        else {
            state.merge(otherState.getDigest());
        }
    }

    @SqlNullable
    @OutputFunction(StandardTypes.SET_DIGEST)
    public static void output(SetDigestState state, BlockBuilder out)
    {
        SERIALIZER.serialize(state, out);
    }
}
