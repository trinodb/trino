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

import io.airlift.regulator.RegexpCompileException;
import io.airlift.regulator.RegexpParseException;
import io.airlift.regulator.TrinoRegexp;
import io.airlift.slice.Slice;
import io.trino.spi.TrinoException;
import jakarta.annotation.Nullable;

import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;

public final class RegulatorRegexp
{
    private final Slice pattern;
    @Nullable
    private volatile TrinoRegexp regex;
    @Nullable
    private RuntimeException compilationFailure;

    public static RegulatorRegexp parse(Slice pattern)
    {
        try {
            TrinoRegexp.parse(pattern);
            return fromValidatedPattern(pattern);
        }
        catch (RegexpParseException e) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, e);
        }
    }

    static RegulatorRegexp fromValidatedPattern(Slice pattern)
    {
        return new RegulatorRegexp(pattern, null);
    }

    public static RegulatorRegexp compile(Slice pattern)
    {
        try {
            TrinoRegexp regex = TrinoRegexp.compile(pattern);
            // A cached pattern must not retain the input page.
            return new RegulatorRegexp(regex.pattern(), regex);
        }
        catch (RegexpParseException | RegexpCompileException e) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, e);
        }
    }

    private RegulatorRegexp(Slice pattern, @Nullable TrinoRegexp regex)
    {
        this.pattern = pattern;
        this.regex = regex;
    }

    public Slice pattern()
    {
        return pattern;
    }

    public TrinoRegexp regex()
    {
        TrinoRegexp compiled = regex;
        if (compiled == null) {
            return compileIfNeeded(false);
        }
        return compiled;
    }

    public synchronized TrinoRegexp compileIfNeeded(boolean generateBytecode)
    {
        if (regex == null && compilationFailure == null) {
            try {
                regex = TrinoRegexp.compile(pattern, TrinoRegexp.Options.defaults().setGenerateBytecode(generateBytecode));
            }
            catch (RegexpParseException | RegexpCompileException e) {
                // TRY can evaluate a failing constant pattern on every row.
                compilationFailure = e;
            }
        }
        if (compilationFailure != null) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, compilationFailure);
        }
        return regex;
    }

    @Override
    public boolean equals(Object obj)
    {
        return obj instanceof RegulatorRegexp other && pattern.equals(other.pattern);
    }

    @Override
    public int hashCode()
    {
        return pattern.hashCode();
    }

    @Override
    public String toString()
    {
        return pattern.toStringUtf8();
    }
}
