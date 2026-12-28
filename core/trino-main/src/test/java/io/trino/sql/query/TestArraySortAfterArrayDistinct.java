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

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestArraySortAfterArrayDistinct
{
    private final QueryAssertions assertions = new QueryAssertions();

    @AfterAll
    public void teardown()
    {
        assertions.close();
    }

    @Test
    public void testArrayDistinctAfterArraySort()
    {
        assertThat(assertions.query(
                "SELECT ARRAY_DISTINCT(ARRAY_SORT(items)) as result from (VALUES (ARRAY ['elephant', 'dog', 'cat', 'dog'])) t(items)"))
                .matches("VALUES (ARRAY  ['cat', 'dog', 'elephant'])");
    }

    @Test
    public void testArrayDistinctAfterArraySortWithLambda()
    {
        assertThat(assertions.query(
                "SELECT ARRAY_DISTINCT(ARRAY_SORT(items, (x, y) -> IF(x < y, 1, IF(x = y, 0, -1)))) as result from (VALUES (ARRAY ['elephant', 'dog', 'cat', 'dog'])) t(items)"))
                .matches("VALUES (ARRAY  ['elephant', 'dog', 'cat'])");
    }

    @Test
    public void testArrayDistinctAfterArraySortWithLambdaOnDistinguishableEqualValues()
    {
        // The comparator puts -0.0 first and array_distinct keeps it; compare as varchar because 0.0 and -0.0 are equal
        assertThat(assertions.query(
                "SELECT CAST(ARRAY_DISTINCT(ARRAY_SORT(items, (x, y) -> IF(CAST(x AS varchar) < CAST(y AS varchar), -1, IF(CAST(x AS varchar) = CAST(y AS varchar), 0, 1)))) AS array(varchar)) FROM (VALUES (ARRAY [DOUBLE '0.0', DOUBLE '-0.0'])) t(items)"))
                .matches("VALUES (ARRAY [VARCHAR '-0E0'])");
    }
}
