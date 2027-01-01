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
import io.trino.spi.function.Description;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.SqlType;
import io.trino.spi.type.StandardTypes;
import org.apache.datasketches.common.SketchesArgumentException;

import static io.trino.plugin.datasketches.theta.ThetaSketches.invalidSketch;
import static io.trino.plugin.datasketches.theta.ThetaSketches.validateSeed;
import static io.trino.plugin.datasketches.theta.ThetaSketches.wrapSketch;
import static org.apache.datasketches.common.Util.DEFAULT_UPDATE_SEED;

public class Estimate
{
    private Estimate() {}

    @ScalarFunction("theta_sketch_cardinality")
    @Description("Converts sketch bytearrays to double estimate")
    @SqlType(StandardTypes.DOUBLE)
    public static double estimate(@SqlType(StandardTypes.VARBINARY) Slice inputValue)
    {
        return estimate(inputValue, DEFAULT_UPDATE_SEED);
    }

    @ScalarFunction("theta_sketch_cardinality")
    @Description("Converts sketch bytearrays to double estimate")
    @SqlType(StandardTypes.DOUBLE)
    public static double estimate(@SqlType(StandardTypes.VARBINARY) Slice inputValue, @SqlType(StandardTypes.BIGINT) long seed)
    {
        if (inputValue.length() == 0) {
            return 0;
        }
        validateSeed(seed);
        try {
            return wrapSketch(inputValue, seed).getEstimate();
        }
        catch (SketchesArgumentException e) {
            throw invalidSketch(e);
        }
        catch (IndexOutOfBoundsException e) {
            throw invalidSketch(e);
        }
    }
}
