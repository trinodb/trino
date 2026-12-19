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
package io.trino.jsonpath;

import com.google.common.collect.ImmutableList;
import io.airlift.regulator.RegexpCompileException;
import io.airlift.regulator.RegexpParseException;
import io.airlift.regulator.TrinoRegexp;
import io.airlift.slice.Slice;
import io.trino.metadata.Metadata;
import io.trino.operator.scalar.JoniRegexpFunctions;
import io.trino.spi.TrinoException;
import io.trino.spi.type.Type;
import io.trino.type.CharVarcharCoercion;
import io.trino.type.JoniRegexp;
import io.trino.type.Re2JRegexp;

import java.util.function.Predicate;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.spi.StandardErrorCode.INVALID_PATH;
import static io.trino.spi.type.TypeUtils.writeNativeValue;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.type.RegulatorRegexpType.REGULATOR_REGEXP;

public final class JsonPathRegex
{
    private JsonPathRegex() {}

    public static Type resolveRegexType(Metadata metadata, CharVarcharCoercion charVarcharCoercion)
    {
        // Use the same engine as the configured SQL functions, including its type parameters.
        return metadata.resolveBuiltinFunction(charVarcharCoercion, "regexp_like", ImmutableList.of(VARCHAR, VARCHAR))
                .signature().getArgumentTypes().get(1);
    }

    public static void validate(Type regexType, String pattern)
    {
        if (regexType == REGULATOR_REGEXP) {
            TrinoRegexp.parse(utf8Slice(pattern));
            return;
        }
        compile(regexType, pattern);
    }

    public static Predicate<Slice> compile(Type regexType, String pattern)
    {
        if (regexType == REGULATOR_REGEXP) {
            try {
                return TrinoRegexp.compile(utf8Slice(pattern))::contains;
            }
            catch (RegexpParseException | RegexpCompileException e) {
                // Parsing during analysis does not check the compilation memory limit.
                throw new TrinoException(INVALID_PATH, "Failed to compile like_regex pattern in JSON path: " + e.getMessage(), e);
            }
        }

        Object regex = regexType.getObject(writeNativeValue(VARCHAR, utf8Slice(pattern)), 0);
        return switch (regex) {
            case JoniRegexp joni -> source -> JoniRegexpFunctions.regexpLike(source, joni);
            case Re2JRegexp re2j -> re2j::matches;
            default -> throw new IllegalArgumentException("Unsupported regex type: " + regexType);
        };
    }
}
