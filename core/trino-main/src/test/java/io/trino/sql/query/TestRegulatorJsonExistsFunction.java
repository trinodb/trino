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
package io.trino.sql.query;

import org.junit.jupiter.api.Test;

import static io.trino.spi.StandardErrorCode.INVALID_PATH;
import static io.trino.sql.analyzer.RegexLibrary.REGULATOR;
import static org.assertj.core.api.Assertions.assertThat;

public class TestRegulatorJsonExistsFunction
        extends AbstractTestJsonExistsFunction
{
    public TestRegulatorJsonExistsFunction()
    {
        super(REGULATOR);
    }

    @Test
    public void testMultilineBeginLineOperations()
    {
        assertMultilineBeginLineOperations();
    }

    @Test
    public void testUnsupportedPatternFailsDuringAnalysis()
    {
        assertThat(assertions.query("EXPLAIN (TYPE VALIDATE) SELECT json_exists('\"a\"', 'lax $ ? (@ like_regex \"a{1001}\")' TRUE ON ERROR)"))
                .failure()
                .hasErrorCode(INVALID_PATH)
                .hasMessageContaining("invalid like_regex pattern");
    }

    @Test
    public void testAnalysisDoesNotCompilePattern()
    {
        // Valid syntax, but expanding the Unicode classes exceeds Regulator's compilation budget.
        String query = "SELECT json_exists('\"a\"', 'lax $ ? (@ like_regex \"(\\p{L}\\p{N}){1000}\")' TRUE ON ERROR)";
        assertThat(assertions.query("EXPLAIN (TYPE VALIDATE) " + query)).matches("VALUES true");
        assertThat(assertions.query(query))
                .failure()
                .hasErrorCode(INVALID_PATH)
                .hasMessageContaining("memory limit");
    }
}
