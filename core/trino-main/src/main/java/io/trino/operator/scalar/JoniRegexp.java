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

import io.airlift.jcodings.specific.NonStrictUTF8Encoding;
import io.airlift.joni.Matcher;
import io.airlift.joni.Option;
import io.airlift.joni.Regex;
import io.airlift.joni.Syntax;
import io.airlift.slice.Slice;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.block.BufferedArrayValueBuilder;
import io.trino.sql.gen.lambda.UnaryFunctionInterface;

import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static java.util.Objects.requireNonNull;

public final class JoniRegexp
        implements Regexp
{
    private final Slice pattern;
    private final Regex regex;

    public static JoniRegexp compile(Slice pattern)
    {
        Regex regex;
        try {
            // When normal UTF8 encoding instead of non-strict UTF8 is used, joni can infinite loop when invalid UTF8 slice is supplied to it.
            regex = new Regex(pattern.getBytes(), 0, pattern.length(), Option.DEFAULT, NonStrictUTF8Encoding.INSTANCE, Syntax.Java);
        }
        catch (Exception e) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, e);
        }
        return new JoniRegexp(pattern, regex);
    }

    public JoniRegexp(Slice pattern, Regex regex)
    {
        this.pattern = requireNonNull(pattern, "pattern is null");
        this.regex = requireNonNull(regex, "regex is null");
    }

    public Slice pattern()
    {
        return pattern;
    }

    public Regex regex()
    {
        return regex;
    }

    public Matcher matcher(byte[] bytes)
    {
        return regex.matcher(bytes);
    }

    @Override
    public boolean like(Slice source)
    {
        return JoniRegexpFunctions.regexpLike(source, this);
    }

    @Override
    public Slice replace(Slice source, Slice replacement)
    {
        return JoniRegexpFunctions.regexpReplace(source, this, replacement);
    }

    @Override
    public Slice replace(Slice source, UnaryFunctionInterface replacer, BufferedArrayValueBuilder arrayValueBuilder)
    {
        return JoniRegexpFunctions.regexpReplace(source, this, replacer, arrayValueBuilder);
    }

    @Override
    public Block extractAll(Slice source, long group)
    {
        return JoniRegexpFunctions.regexpExtractAll(source, this, group);
    }

    @Override
    public Slice extract(Slice source, long group)
    {
        return JoniRegexpFunctions.regexpExtract(source, this, group);
    }

    @Override
    public Block split(Slice source)
    {
        return JoniRegexpFunctions.regexpSplit(source, this);
    }

    @Override
    public long position(Slice source, long start, long occurrence)
    {
        return JoniRegexpFunctions.regexpPosition(source, this, start, occurrence);
    }

    @Override
    public long count(Slice source)
    {
        return JoniRegexpFunctions.regexpCount(source, this);
    }

    // regex is always compiled from pattern with the same options, so the pattern identifies it
    @Override
    public boolean equals(Object obj)
    {
        if (this == obj) {
            return true;
        }
        if (obj == null || getClass() != obj.getClass()) {
            return false;
        }
        JoniRegexp other = (JoniRegexp) obj;
        return pattern.equals(other.pattern);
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
