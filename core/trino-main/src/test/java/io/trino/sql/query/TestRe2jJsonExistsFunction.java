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
import static io.trino.sql.analyzer.RegexLibrary.RE2J;
import static org.assertj.core.api.Assertions.assertThat;

public class TestRe2jJsonExistsFunction
        extends AbstractTestJsonExistsFunction
{
    public TestRe2jJsonExistsFunction()
    {
        super(RE2J);
    }

    @Test
    public void testLikeRegexFlags()
    {
        assertThat(assertions.query("SELECT json_exists('\"a\"', 'lax $ ? (@ like_regex \"a\" flag \"x\")' TRUE ON ERROR)"))
                .failure()
                .hasErrorCode(INVALID_PATH)
                .hasMessageContaining("invalid or unsupported Perl syntax");

        assertThat(assertions.query("SELECT json_exists('\"a\\n\"', 'lax $ ? (@ like_regex \"^$\" flag \"m\")')"))
                .matches("VALUES true");
    }
}
