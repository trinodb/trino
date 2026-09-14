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
package io.trino.operator.scalar;

import io.airlift.regulator.RegexpCompileException;
import io.airlift.regulator.RegexpParseException;
import io.airlift.regulator.TrinoRegexp;
import io.airlift.slice.Slice;
import io.trino.spi.TrinoException;
import io.trino.spi.function.LiteralParameter;
import io.trino.spi.function.LiteralParameters;
import io.trino.spi.function.OperatorType;
import io.trino.spi.function.ScalarOperator;
import io.trino.spi.function.SqlType;
import io.trino.type.RegulatorRegexp;
import io.trino.type.RegulatorRegexpType;
import jakarta.annotation.Nullable;

import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.type.Chars.padSpaces;

public final class RegulatorRegexpCasts
{
    @Nullable
    private RegulatorRegexp lastPattern;

    // fallible
    @LiteralParameters("x")
    @ScalarOperator(OperatorType.CAST)
    @SqlType(RegulatorRegexpType.NAME)
    public RegulatorRegexp castVarcharToRegulatorRegexp(@SqlType("varchar(x)") Slice pattern)
    {
        RegulatorRegexp cached = lastPattern;
        if (cached != null && cached.pattern().equals(pattern)) {
            return cached;
        }
        RegulatorRegexp compiled = regulatorRegexp(pattern);
        lastPattern = compiled;
        return compiled;
    }

    // fallible
    @ScalarOperator(OperatorType.CAST)
    @LiteralParameters("x")
    @SqlType(RegulatorRegexpType.NAME)
    public RegulatorRegexp castCharToRegulatorRegexp(@LiteralParameter("x") int charLength, @SqlType("char(x)") Slice pattern)
    {
        return castVarcharToRegulatorRegexp(padSpaces(pattern, charLength));
    }

    public static RegulatorRegexp regulatorRegexp(Slice pattern)
    {
        try {
            TrinoRegexp regex = TrinoRegexp.compile(pattern);
            return new RegulatorRegexp(regex.pattern(), regex);
        }
        catch (RegexpParseException | RegexpCompileException e) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, e);
        }
    }
}
