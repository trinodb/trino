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

import io.airlift.slice.Slice;
import io.trino.type.RegulatorRegexp;
import org.junit.jupiter.api.Test;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.sql.analyzer.RegexLibrary.REGULATOR;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static org.assertj.core.api.Assertions.assertThat;

public class TestRegulatorRegexpFunctions
        extends AbstractTestRegexpFunctions
{
    public TestRegulatorRegexpFunctions()
    {
        super(REGULATOR);
    }

    @Test
    public void testMultilineBeginLineOperations()
    {
        assertMultilineBeginLineOperations();
    }

    @Test
    public void testUnsupportedPatternsDoNotFallBack()
    {
        for (String pattern : new String[] {"(?=a)", "(?<=a)", "(a)\\1", "(?>a)", "a++", "a{1001}", "\\G", "\\Z"}) {
            assertTrinoExceptionThrownBy(assertions.function("regexp_like", "'aa'", "'" + pattern + "'")::evaluate)
                    .hasErrorCode(INVALID_FUNCTION_ARGUMENT);
        }

        assertTrinoExceptionThrownBy(assertions.function("regexp_like", "'aa'", "invalid_utf8()")::evaluate)
                .hasErrorCode(INVALID_FUNCTION_ARGUMENT)
                .hasMessageContaining("pattern is not valid UTF-8");
    }

    @Test
    public void testCompileMemoryLimit()
    {
        assertTrinoExceptionThrownBy(assertions.function("regexp_like", "'abc'", "'" + "\\pL".repeat(20_000) + "'")::evaluate)
                .hasErrorCode(INVALID_FUNCTION_ARGUMENT);
    }

    @Test
    public void testLargeGroupIndex()
    {
        for (String function : new String[] {"regexp_extract", "regexp_extract_all"}) {
            assertTrinoExceptionThrownBy(assertions.function(function, "'a'", "'(a)'", "9223372036854775807")::evaluate)
                    .hasErrorCode(INVALID_FUNCTION_ARGUMENT)
                    .hasMessage("Pattern has 1 groups. Cannot access group 9223372036854775807");
        }
    }

    @Test
    public void testDynamicPatternCache()
    {
        RegulatorRegexpCasts casts = new RegulatorRegexpCasts();
        Slice input = utf8Slice("^[ab]{2,3}$");
        RegulatorRegexp first = casts.castVarcharToRegulatorRegexp(input);
        assertThat(first.regex().usesGeneratedBytecode()).isFalse();
        input.setByte(0, 'x');
        assertThat(casts.castVarcharToRegulatorRegexp(utf8Slice("^[ab]{2,3}$"))).isSameAs(first);
        assertThat(casts.castVarcharToRegulatorRegexp(input)).isNotSameAs(first);
        assertThat(casts.castVarcharToRegulatorRegexp(utf8Slice("^[ab]{2,3}$"))).isNotSameAs(first);
    }

    @Test
    public void testTryCompileFailure()
    {
        assertThat(assertions.query("SELECT TRY(regexp_like(s, '(\\p{L}\\p{N}){1000}')) FROM (VALUES 'a1', 'b2') t(s)"))
                .matches("VALUES CAST(NULL AS boolean), CAST(NULL AS boolean)");
        assertThat(assertions.query("SELECT TRY(regexp_like('ab', p)) FROM (VALUES 'a', 'a', '[', 'c') t(p)"))
                .matches("VALUES true, true, NULL, false");
    }

    @Test
    public void testTryUnsupportedPattern()
    {
        assertThat(assertions.expression("TRY(regexp_like('aa', '(a)\\1'))"))
                .isNull(BOOLEAN);
    }
}
