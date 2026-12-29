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
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestHaving
{
    @Test
    public void testImplicitGroupBy()
    {
        try (QueryAssertions queryAssertions = new QueryAssertions()) {
            assertThat(queryAssertions.query(
                    "SELECT 'x' FROM (VALUES 1, 1, 2) t(a) HAVING true"))
                    .matches("VALUES 'x'");
        }
    }

    @Test
    public void testConditionTellingEqualGroupingKeysApart()
    {
        // 0.0 and -0.0 share a group, so a condition that tells them apart keeps or drops the whole group.
        // Whichever key the group keeps, it holds both rows, so count(*) <> 2 leaves no row unless a row was dropped.
        // The 1.0 group has one row and passes count(*) <> 2, so only 1 / k = i can reject it.
        try (QueryAssertions queryAssertions = new QueryAssertions()) {
            assertThat(queryAssertions.query(
                    "SELECT count(*) FROM (VALUES DOUBLE '-0.0', DOUBLE '0.0') t(k) GROUP BY k HAVING 1 / k < 0 AND count(*) <> 2"))
                    .returnsEmptyResult();
            assertThat(queryAssertions.query(
                    "SELECT count(*) FROM (VALUES (DOUBLE '-0.0', -infinity()), (DOUBLE '0.0', -infinity()), (DOUBLE '1.0', -infinity())) t(k, i) GROUP BY k, i HAVING 1 / k = i AND count(*) <> 2"))
                    .returnsEmptyResult();
        }
    }
}
