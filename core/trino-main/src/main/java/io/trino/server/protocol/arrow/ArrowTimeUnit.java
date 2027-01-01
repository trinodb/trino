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

import io.trino.spi.TrinoException;

import static io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE;
import static java.lang.Math.addExact;
import static java.lang.Math.floorDiv;
import static java.lang.Math.multiplyExact;

/// The units of Arrow times and timestamps. The ordinal is the number in `Schema.fbs`.
enum ArrowTimeUnit
{
    SECOND,
    MILLISECOND,
    MICROSECOND,
    NANOSECOND;

    /// Returns the largest unit for values with a number of decimal digits. More than nine digits are cut off.
    public static ArrowTimeUnit forPrecision(int precision)
    {
        if (precision == 0) {
            return SECOND;
        }
        if (precision <= 3) {
            return MILLISECOND;
        }
        if (precision <= 6) {
            return MICROSECOND;
        }
        return NANOSECOND;
    }

    public int id()
    {
        return ordinal();
    }

    public long fromEpochMicros(long epochMicros, int picosOfMicro)
    {
        return switch (this) {
            case SECOND -> floorDiv(epochMicros, 1_000_000);
            case MILLISECOND -> floorDiv(epochMicros, 1_000);
            case MICROSECOND -> epochMicros;
            case NANOSECOND -> {
                try {
                    yield addExact(multiplyExact(epochMicros, 1_000), picosOfMicro / 1_000);
                }
                catch (ArithmeticException e) {
                    throw new TrinoException(
                            NUMERIC_VALUE_OUT_OF_RANGE,
                            "Arrow timestamps with nanoseconds are limited to the years 1677 to 2262. Cast the timestamps to a precision of 6 or less to get all years.",
                            e);
                }
            }
        };
    }
}
