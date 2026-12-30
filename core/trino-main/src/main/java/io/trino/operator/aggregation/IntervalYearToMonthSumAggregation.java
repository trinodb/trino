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
package io.trino.operator.aggregation;

import io.trino.operator.aggregation.state.NullableLongState;
import io.trino.spi.TrinoException;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.function.AggregationFunction;
import io.trino.spi.function.CombineFunction;
import io.trino.spi.function.InputFunction;
import io.trino.spi.function.OutputFunction;
import io.trino.spi.function.SqlNullable;
import io.trino.spi.function.SqlType;
import io.trino.type.BigintOperators;

import static io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE;
import static io.trino.type.IntervalYearMonthType.INTERVAL_YEAR_MONTH;
import static java.lang.Math.toIntExact;

@AggregationFunction("sum")
public final class IntervalYearToMonthSumAggregation
{
    private IntervalYearToMonthSumAggregation() {}

    // The sum is a derived interval, so it carries the field-maximum leading precision — the canonical
    // year-month interval that every operand widens to, and that the sum cannot spuriously overflow.
    @InputFunction
    public static void sum(NullableLongState state, @SqlType("interval year(9) to month") long value)
    {
        state.setNull(false);
        state.setValue(BigintOperators.add(state.getValue(), value));
    }

    @CombineFunction
    public static void combine(NullableLongState state, NullableLongState otherState)
    {
        // A null partial state is written as null and skipped, but a window function combines states directly
        if (otherState.isNull()) {
            return;
        }

        // The value of an empty state starts at zero, so adding to it needs no check
        state.setNull(false);
        state.setValue(BigintOperators.add(state.getValue(), otherState.getValue()));
    }

    @SqlNullable
    @OutputFunction("interval year(9) to month")
    public static void output(NullableLongState state, BlockBuilder out)
    {
        if (state.isNull()) {
            out.appendNull();
            return;
        }

        // The sum is accumulated as a long, so only the final value has to fit the type
        try {
            INTERVAL_YEAR_MONTH.writeLong(out, toIntExact(state.getValue()));
        }
        catch (ArithmeticException e) {
            throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, "interval year to month sum overflow: " + state.getValue(), e);
        }
    }
}
