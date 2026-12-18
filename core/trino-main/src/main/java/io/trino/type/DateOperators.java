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
package io.trino.type;

import io.airlift.slice.Slice;
import io.trino.operator.scalar.preimage.VarcharToDatePreimage;
import io.trino.spi.TrinoException;
import io.trino.spi.function.CollationParameters;
import io.trino.spi.function.FunctionPreimage;
import io.trino.spi.function.LiteralParameter;
import io.trino.spi.function.LiteralParameters;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.ScalarOperator;
import io.trino.spi.function.SqlType;
import io.trino.spi.type.StandardTypes;

import java.time.DateTimeException;

import static io.airlift.slice.SliceUtf8.trim;
import static io.trino.spi.StandardErrorCode.INVALID_CAST_ARGUMENT;
import static io.trino.spi.function.OperatorType.CAST;
import static io.trino.util.DateTimeUtils.parseDate;
import static io.trino.util.DateTimeUtils.printDate;
import static java.lang.Math.toIntExact;
import static java.lang.String.format;

public final class DateOperators
{
    private DateOperators() {}

    // fallible
    @ScalarOperator(CAST)
    @LiteralParameters("x")
    @SqlType("varchar(x)")
    public static Slice castToVarchar(@LiteralParameter("x") long x, @SqlType(StandardTypes.DATE) long value)
    {
        Slice stringValue = printDate(toIntExact(value));
        // String is all-ASCII, so Slice.length() here returns actual code points count
        if (stringValue.length() <= x) {
            return stringValue;
        }

        throw new TrinoException(INVALID_CAST_ARGUMENT, format("Value %s cannot be represented as varchar(%s)", stringValue.toStringUtf8(), x));
    }

    // fallible
    @ScalarFunction("date")
    @FunctionPreimage(VarcharToDatePreimage.class)
    @ScalarOperator(CAST)
    @LiteralParameters("x")
    @SqlType(StandardTypes.DATE)
    @CollationParameters("c")
    public static long castFromVarchar(@SqlType("varchar(x) COLLATE c") Slice value)
    {
        // Note: update VarcharToDatePreimage and DomainTranslator.Visitor.createVarcharCastToDateComparisonExtractionResult whenever CAST behavior changes.

        try {
            return parseDate(trim(value));
        }
        catch (IllegalArgumentException | ArithmeticException | DateTimeException e) {
            throw new TrinoException(INVALID_CAST_ARGUMENT, "Value cannot be cast to date: " + value.toStringUtf8(), e);
        }
    }

    // fallible
    @ScalarOperator(CAST)
    @LiteralParameters("x")
    @SqlType(StandardTypes.DATE)
    public static long castFromChar(@SqlType("char(x)") Slice value)
    {
        try {
            return parseDate(trim(value));
        }
        catch (IllegalArgumentException | ArithmeticException | DateTimeException e) {
            throw new TrinoException(INVALID_CAST_ARGUMENT, "Value cannot be cast to date: " + value.toStringUtf8(), e);
        }
    }
}
