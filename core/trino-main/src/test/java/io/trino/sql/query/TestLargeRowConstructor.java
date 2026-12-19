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

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import static java.util.Collections.nCopies;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

/// Fields of rows with more than 64 fields are evaluated in separate generated methods
@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
final class TestLargeRowConstructor
{
    private final QueryAssertions assertions = new QueryAssertions();

    @AfterAll
    void teardown()
    {
        assertions.close();
    }

    @Test
    void testFilter()
    {
        assertThat(assertions.query("SELECT x FROM (VALUES '1', 'a') t(x) WHERE " + largeRowAsJson("TRY(CAST(x AS bigint))") + " LIKE '%null%'"))
                .matches("VALUES 'a'");
    }

    @Test
    void testJoinFilter()
    {
        assertThat(assertions.query("SELECT x, y FROM (VALUES '1', 'a') t(x) LEFT JOIN (VALUES '2') u(y) ON " + largeRowAsJson("TRY(CAST(x || y AS bigint))") + " LIKE '%12%'"))
                .matches("VALUES ('1', '2'), ('a', NULL)");
        assertThat(assertions.query(
                """
                SELECT x, y
                FROM (VALUES TIMESTAMP '2020-01-01 00:00:00', TIMESTAMP '2021-01-01 00:00:00') t(x)
                LEFT JOIN (VALUES '%Y') u(y) ON
                """ + largeRowAsJson("date_format(x, y)") + " LIKE '%2020%'"))
                .matches("VALUES (TIMESTAMP '2020-01-01 00:00:00', '%Y'), (TIMESTAMP '2021-01-01 00:00:00', NULL)");
    }

    @Test
    void testSqlRoutine()
    {
        assertThat(assertions.query(
                """
                WITH FUNCTION test_large_row(x varchar)
                RETURNS varchar
                BEGIN
                    DECLARE y varchar DEFAULT x || 'b';
                    RETURN %s;
                END
                SELECT test_large_row(x) LIKE '%%"ab"%%' FROM (VALUES 'a', 'c') t(x)
                """.formatted(largeRowAsJson("y"))))
                .matches("VALUES true, false");
    }

    private static String largeRowAsJson(String field)
    {
        return "json_format(CAST(ROW(" + String.join(", ", nCopies(65, field)) + ") AS JSON))";
    }
}
