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

import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE;
import static io.trino.spi.StandardErrorCode.TYPE_MISMATCH;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestWindowFrameRange
{
    private final QueryAssertions assertions = new QueryAssertions();

    @AfterAll
    public void teardown()
    {
        assertions.close();
    }

    @Test
    public void testNullsSortKey()
    {
        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a ASC NULLS FIRST RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING) " +
                "FROM (VALUES 1, 2, 3, null, null, 2, 1, null, null) t(a)"))
                .matches("VALUES " +
                        "ARRAY[null, null, null, null], " +
                        "ARRAY[null, null, null, null], " +
                        "ARRAY[null, null, null, null], " +
                        "ARRAY[null, null, null, null], " +
                        "ARRAY[1, 1, 2, 2], " +
                        "ARRAY[1, 1, 2, 2], " +
                        "ARRAY[1, 1, 2, 2, 3], " +
                        "ARRAY[1, 1, 2, 2, 3], " +
                        "ARRAY[2, 2, 3]");

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a ASC NULLS LAST RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING) " +
                "FROM (VALUES 1, 2, 3, null, null, 2, 1, null, null) t(a)"))
                .matches("VALUES " +
                        "ARRAY[1, 1, 2, 2], " +
                        "ARRAY[1, 1, 2, 2], " +
                        "ARRAY[1, 1, 2, 2, 3], " +
                        "ARRAY[1, 1, 2, 2, 3], " +
                        "ARRAY[2, 2, 3], " +
                        "ARRAY[null, null, null, null], " +
                        "ARRAY[null, null, null, null], " +
                        "ARRAY[null, null, null, null], " +
                        "ARRAY[null, null, null, null]");

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a DESC NULLS FIRST RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING) " +
                "FROM (VALUES 1, 2, 3, null, null, 2, 1, null, null) t(a)"))
                .matches("VALUES " +
                        "ARRAY[null, null, null, null], " +
                        "ARRAY[null, null, null, null], " +
                        "ARRAY[null, null, null, null], " +
                        "ARRAY[null, null, null, null], " +
                        "ARRAY[3, 2, 2], " +
                        "ARRAY[3, 2, 2, 1, 1], " +
                        "ARRAY[3, 2, 2, 1, 1], " +
                        "ARRAY[2, 2, 1, 1], " +
                        "ARRAY[2, 2, 1, 1]");

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a DESC NULLS LAST RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING) " +
                "FROM (VALUES 1, 2, 3, null, null, 2, 1, null, null) t(a)"))
                .matches("VALUES " +
                        "ARRAY[3, 2, 2], " +
                        "ARRAY[3, 2, 2, 1, 1], " +
                        "ARRAY[3, 2, 2, 1, 1], " +
                        "ARRAY[2, 2, 1, 1], " +
                        "ARRAY[2, 2, 1, 1], " +
                        "ARRAY[null, null, null, null], " +
                        "ARRAY[null, null, null, null], " +
                        "ARRAY[null, null, null, null], " +
                        "ARRAY[null, null, null, null]");

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a ASC NULLS LAST RANGE BETWEEN 1 PRECEDING AND UNBOUNDED FOLLOWING) " +
                "FROM (VALUES 1, null, null, 2) t(a)"))
                .matches("VALUES " +
                        "ARRAY[1, 2, null, null], " +
                        "ARRAY[1, 2, null, null], " +
                        "ARRAY[null, null], " +
                        "ARRAY[null, null]");

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a ASC NULLS LAST RANGE BETWEEN UNBOUNDED PRECEDING AND 1 FOLLOWING) " +
                "FROM (VALUES 1, null, null, 2) t(a)"))
                .matches("VALUES " +
                        "ARRAY[1, 2], " +
                        "ARRAY[1, 2], " +
                        "ARRAY[1, 2, null, null], " +
                        "ARRAY[1, 2, null, null]");

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a ASC NULLS FIRST RANGE BETWEEN UNBOUNDED PRECEDING AND 1 FOLLOWING) " +
                "FROM (VALUES 1, null, null, 2) t(a)"))
                .matches("VALUES " +
                        "ARRAY[null, null], " +
                        "ARRAY[null, null], " +
                        "ARRAY[null, null, 1, 2], " +
                        "ARRAY[null, null, 1, 2]");

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a ASC NULLS FIRST RANGE BETWEEN 1 PRECEDING AND UNBOUNDED FOLLOWING) " +
                "FROM (VALUES 1, null, null, 2) t(a)"))
                .matches("VALUES " +
                        "ARRAY[null, null, 1, 2], " +
                        "ARRAY[null, null, 1, 2], " +
                        "ARRAY[1, 2], " +
                        "ARRAY[1, 2]");
    }

    @Test
    public void testNoValueFrameBounds()
    {
        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a ASC NULLS FIRST RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) " +
                "FROM (VALUES 1, null, null, 2, 1) t(a)"))
                .matches("VALUES " +
                        "ARRAY[null, null, 1, 1, 2], " +
                        "ARRAY[null, null, 1, 1, 2], " +
                        "ARRAY[null, null, 1, 1, 2], " +
                        "ARRAY[null, null, 1, 1, 2], " +
                        "ARRAY[null, null, 1, 1, 2]");

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a ASC NULLS FIRST RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) " +
                "FROM (VALUES 1, null, null, 2, 1) t(a)"))
                .matches("VALUES " +
                        "ARRAY[null, null], " +
                        "ARRAY[null, null], " +
                        "ARRAY[null, null, 1, 1], " +
                        "ARRAY[null, null, 1, 1], " +
                        "ARRAY[null, null, 1, 1, 2]");

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a ASC NULLS FIRST RANGE BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) " +
                "FROM (VALUES 1, null, null, 2, 1) t(a)"))
                .matches("VALUES " +
                        "ARRAY[null, null, 1, 1, 2], " +
                        "ARRAY[null, null, 1, 1, 2], " +
                        "ARRAY[1, 1, 2], " +
                        "ARRAY[1, 1, 2], " +
                        "ARRAY[2]");

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a ASC NULLS FIRST RANGE BETWEEN CURRENT ROW AND CURRENT ROW) " +
                "FROM (VALUES 1, null, null, 2, 1) t(a)"))
                .matches("VALUES " +
                        "ARRAY[null, null], " +
                        "ARRAY[null, null], " +
                        "ARRAY[1, 1], " +
                        "ARRAY[1, 1], " +
                        "ARRAY[2]");
    }

    @Test
    public void testMixedTypeFrameBoundsAscendingNullsFirst()
    {
        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a ASC NULLS FIRST RANGE BETWEEN UNBOUNDED PRECEDING AND 0.5 PRECEDING) " +
                "FROM (VALUES 1, null, null, 2, 1) t(a)"))
                .matches("VALUES " +
                        "ARRAY[null, null], " +
                        "ARRAY[null, null], " +
                        "ARRAY[null, null], " +
                        "ARRAY[null, null], " +
                        "ARRAY[null, null, 1, 1]");

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a ASC NULLS FIRST RANGE BETWEEN UNBOUNDED PRECEDING AND 1.5 FOLLOWING) " +
                "FROM (VALUES 1, null, null, 2, 1) t(a)"))
                .matches("VALUES " +
                        "ARRAY[null, null], " +
                        "ARRAY[null, null], " +
                        "ARRAY[null, null, 1, 1, 2], " +
                        "ARRAY[null, null, 1, 1, 2], " +
                        "ARRAY[null, null, 1, 1, 2]");

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a ASC NULLS FIRST RANGE BETWEEN CURRENT ROW AND 1.5 FOLLOWING) " +
                "FROM (VALUES 1, null, null, 2, 1) t(a)"))
                .matches("VALUES " +
                        "ARRAY[null, null], " +
                        "ARRAY[null, null], " +
                        "ARRAY[1, 1, 2], " +
                        "ARRAY[1, 1, 2], " +
                        "ARRAY[2]");

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a ASC NULLS FIRST RANGE BETWEEN 1.5 PRECEDING AND CURRENT ROW) " +
                "FROM (VALUES 1, null, null, 2, 1) t(a)"))
                .matches("VALUES " +
                        "ARRAY[null, null], " +
                        "ARRAY[null, null], " +
                        "ARRAY[1, 1], " +
                        "ARRAY[1, 1], " +
                        "ARRAY[1, 1, 2]");

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a ASC NULLS FIRST RANGE BETWEEN 0.5 PRECEDING AND UNBOUNDED FOLLOWING) " +
                "FROM (VALUES 1, null, null, 2, 1) t(a)"))
                .matches("VALUES " +
                        "ARRAY[null, null, 1, 1, 2], " +
                        "ARRAY[null, null, 1, 1, 2], " +
                        "ARRAY[1, 1, 2], " +
                        "ARRAY[1, 1, 2], " +
                        "ARRAY[2]");

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a ASC NULLS FIRST RANGE BETWEEN 0.5 FOLLOWING AND UNBOUNDED FOLLOWING) " +
                "FROM (VALUES 1, null, null, 2, 1) t(a)"))
                .matches("VALUES " +
                        "ARRAY[null, null, 1, 1, 2], " +
                        "ARRAY[null, null, 1, 1, 2], " +
                        "ARRAY[2], " +
                        "ARRAY[2], " +
                        "null");
    }

    @Test
    public void testMixedTypeFrameBoundsAscendingNullsLast()
    {
        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a ASC NULLS LAST RANGE BETWEEN UNBOUNDED PRECEDING AND 0.5 PRECEDING) " +
                "FROM (VALUES 1, null, null, 2, 1) t(a)"))
                .matches("VALUES " +
                        "null, " +
                        "null, " +
                        "ARRAY[1, 1], " +
                        "ARRAY[1, 1, 2, null, null], " +
                        "ARRAY[1, 1, 2, null, null]");

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a ASC NULLS LAST RANGE BETWEEN UNBOUNDED PRECEDING AND 1.5 FOLLOWING) " +
                "FROM (VALUES 1, null, null, 2, 1) t(a)"))
                .matches("VALUES " +
                        "ARRAY[1, 1, 2], " +
                        "ARRAY[1, 1, 2], " +
                        "ARRAY[1, 1, 2], " +
                        "ARRAY[1, 1, 2, null, null], " +
                        "ARRAY[1, 1, 2, null, null]");

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a ASC NULLS LAST RANGE BETWEEN CURRENT ROW AND 1.5 FOLLOWING) " +
                "FROM (VALUES 1, null, null, 2, 1) t(a)"))
                .matches("VALUES " +
                        "ARRAY[1, 1, 2], " +
                        "ARRAY[1, 1, 2], " +
                        "ARRAY[2], " +
                        "ARRAY[null, null], " +
                        "ARRAY[null, null]");

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a ASC NULLS LAST RANGE BETWEEN 1.5 PRECEDING AND CURRENT ROW) " +
                "FROM (VALUES 1, null, null, 2, 1) t(a)"))
                .matches("VALUES " +
                        "ARRAY[1, 1], " +
                        "ARRAY[1, 1], " +
                        "ARRAY[1, 1, 2], " +
                        "ARRAY[null, null], " +
                        "ARRAY[null, null]");

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a ASC NULLS LAST RANGE BETWEEN 0.5 PRECEDING AND UNBOUNDED FOLLOWING) " +
                "FROM (VALUES 1, null, null, 2, 1) t(a)"))
                .matches("VALUES " +
                        "ARRAY[1, 1, 2, null, null], " +
                        "ARRAY[1, 1, 2, null, null], " +
                        "ARRAY[2, null, null], " +
                        "ARRAY[null, null], " +
                        "ARRAY[null, null]");

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a ASC NULLS LAST RANGE BETWEEN 0.5 FOLLOWING AND UNBOUNDED FOLLOWING) " +
                "FROM (VALUES 1, null, null, 2, 1) t(a)"))
                .matches("VALUES " +
                        "ARRAY[2, null, null], " +
                        "ARRAY[2, null, null], " +
                        "ARRAY[null, null], " +
                        "ARRAY[null, null], " +
                        "ARRAY[null, null]");
    }

    @Test
    public void testMixedTypeFrameBoundsDescendingNullsFirst()
    {
        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a DESC NULLS FIRST RANGE BETWEEN UNBOUNDED PRECEDING AND 0.5 PRECEDING) " +
                "FROM (VALUES 1, null, null, 2, 1) t(a)"))
                .matches("VALUES " +
                        "ARRAY[null, null], " +
                        "ARRAY[null, null], " +
                        "ARRAY[null, null], " +
                        "ARRAY[null, null, 2], " +
                        "ARRAY[null, null, 2]");

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a DESC NULLS FIRST RANGE BETWEEN UNBOUNDED PRECEDING AND 0.5 FOLLOWING) " +
                "FROM (VALUES 1, null, null, 2, 1) t(a)"))
                .matches("VALUES " +
                        "ARRAY[null, null], " +
                        "ARRAY[null, null], " +
                        "ARRAY[null, null, 2], " +
                        "ARRAY[null, null, 2, 1, 1], " +
                        "ARRAY[null, null, 2, 1, 1]");

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a DESC NULLS FIRST RANGE BETWEEN CURRENT ROW AND 1.5 FOLLOWING) " +
                "FROM (VALUES 1, null, null, 2, 1) t(a)"))
                .matches("VALUES " +
                        "ARRAY[null, null], " +
                        "ARRAY[null, null], " +
                        "ARRAY[2, 1, 1], " +
                        "ARRAY[1, 1], " +
                        "ARRAY[1, 1]");

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a DESC NULLS FIRST RANGE BETWEEN 1.5 PRECEDING AND CURRENT ROW) " +
                "FROM (VALUES 1, null, null, 2, 1) t(a)"))
                .matches("VALUES " +
                        "ARRAY[null, null], " +
                        "ARRAY[null, null], " +
                        "ARRAY[2], " +
                        "ARRAY[2, 1, 1], " +
                        "ARRAY[2, 1, 1]");

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a DESC NULLS FIRST RANGE BETWEEN 1.5 PRECEDING AND UNBOUNDED FOLLOWING) " +
                "FROM (VALUES 1, null, null, 2, 1) t(a)"))
                .matches("VALUES " +
                        "ARRAY[null, null, 2, 1, 1], " +
                        "ARRAY[null, null, 2, 1, 1], " +
                        "ARRAY[2, 1, 1], " +
                        "ARRAY[2, 1, 1], " +
                        "ARRAY[2, 1, 1]");

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a DESC NULLS FIRST RANGE BETWEEN 1.5 FOLLOWING AND UNBOUNDED FOLLOWING) " +
                "FROM (VALUES 1, null, null, 2, 1) t(a)"))
                .matches("VALUES " +
                        "ARRAY[null, null, 2, 1, 1], " +
                        "ARRAY[null, null, 2, 1, 1], " +
                        "null, " +
                        "null, " +
                        "null");
    }

    @Test
    public void testMixedTypeFrameBoundsDescendingNullsLast()
    {
        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a DESC NULLS LAST RANGE BETWEEN UNBOUNDED PRECEDING AND 0.5 PRECEDING) " +
                "FROM (VALUES 1, null, null, 2, 1) t(a)"))
                .matches("VALUES " +
                        "null, " +
                        "ARRAY[2], " +
                        "ARRAY[2], " +
                        "ARRAY[2, 1, 1, null, null], " +
                        "ARRAY[2, 1, 1, null, null]");

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a DESC NULLS LAST RANGE BETWEEN UNBOUNDED PRECEDING AND 1.5 FOLLOWING) " +
                "FROM (VALUES 1, null, null, 2, 1) t(a)"))
                .matches("VALUES " +
                        "ARRAY[2, 1, 1], " +
                        "ARRAY[2, 1, 1], " +
                        "ARRAY[2, 1, 1], " +
                        "ARRAY[2, 1, 1, null, null], " +
                        "ARRAY[2, 1, 1, null, null]");

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a DESC NULLS LAST RANGE BETWEEN CURRENT ROW AND 1.5 FOLLOWING) " +
                "FROM (VALUES 1, null, null, 2, 1) t(a)"))
                .matches("VALUES " +
                        "ARRAY[2, 1, 1], " +
                        "ARRAY[1, 1], " +
                        "ARRAY[1, 1], " +
                        "ARRAY[null, null], " +
                        "ARRAY[null, null]");

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a DESC NULLS LAST RANGE BETWEEN 0.5 PRECEDING AND CURRENT ROW) " +
                "FROM (VALUES 1, null, null, 2, 1) t(a)"))
                .matches("VALUES " +
                        "ARRAY[2], " +
                        "ARRAY[1, 1], " +
                        "ARRAY[1, 1], " +
                        "ARRAY[null, null], " +
                        "ARRAY[null, null]");

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a DESC NULLS LAST RANGE BETWEEN 0.5 PRECEDING AND UNBOUNDED FOLLOWING) " +
                "FROM (VALUES 1, null, null, 2, 1) t(a)"))
                .matches("VALUES " +
                        "ARRAY[2, 1, 1, null, null], " +
                        "ARRAY[1, 1, null, null], " +
                        "ARRAY[1, 1, null, null], " +
                        "ARRAY[null, null], " +
                        "ARRAY[null, null]");

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a DESC NULLS LAST RANGE BETWEEN 1.5 FOLLOWING AND UNBOUNDED FOLLOWING) " +
                "FROM (VALUES 1, null, null, 2, 1) t(a)"))
                .matches("VALUES " +
                        "CAST(ARRAY[null, null] AS array(integer)), " +
                        "ARRAY[null, null], " +
                        "ARRAY[null, null], " +
                        "ARRAY[null, null], " +
                        "ARRAY[null, null]");
    }

    @Test
    public void testEmptyInput()
    {
        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a DESC NULLS LAST RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING) " +
                "FROM (SELECT 1 WHERE false) t(a)"))
                .returnsEmptyResult();
        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a DESC NULLS LAST RANGE UNBOUNDED PRECEDING) " +
                "FROM (SELECT 1 WHERE false) t(a)"))
                .returnsEmptyResult();
    }

    @Test
    public void testEmptyFrame()
    {
        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a DESC NULLS LAST RANGE BETWEEN 1 PRECEDING AND 10 PRECEDING) " +
                "FROM (VALUES 1, 2, 3, null, null, 2, 1, null, null) t(a)"))
                .matches("VALUES " +
                        "CAST(null AS array(integer)), " +
                        "null, " +
                        "null, " +
                        "null, " +
                        "null, " +
                        "ARRAY[null, null, null, null], " +
                        "ARRAY[null, null, null, null], " +
                        "ARRAY[null, null, null, null], " +
                        "ARRAY[null, null, null, null]");

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a DESC NULLS LAST RANGE BETWEEN 10 FOLLOWING AND 1 FOLLOWING) " +
                "FROM (VALUES 1, 2, 3, null, null, 2, 1, null, null) t(a)"))
                .matches("VALUES " +
                        "CAST(null AS array(integer)), " +
                        "null, " +
                        "null, " +
                        "null, " +
                        "null, " +
                        "ARRAY[null, null, null, null], " +
                        "ARRAY[null, null, null, null], " +
                        "ARRAY[null, null, null, null], " +
                        "ARRAY[null, null, null, null]");

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a RANGE BETWEEN 0.5 FOLLOWING AND 1.5 FOLLOWING) " +
                "FROM (VALUES 1, 2, 4) t(a)"))
                .matches("VALUES " +
                        "ARRAY[2], " +
                        "null, " +
                        "null");

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a RANGE BETWEEN 1 FOLLOWING AND 2 FOLLOWING) " +
                "FROM (VALUES 1.0, 1.1) t(a)"))
                .matches("VALUES " +
                        "CAST(null AS array(decimal(2, 1))), " +
                        "null");

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a NULLS LAST RANGE BETWEEN 1 FOLLOWING AND 2 FOLLOWING) " +
                "FROM (VALUES 1.0, 1.1, null) t(a)"))
                .matches("VALUES " +
                        "CAST(null AS array(decimal(2, 1))), " +
                        "null, " +
                        "ARRAY[null]");

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a RANGE BETWEEN 2 PRECEDING AND 1 PRECEDING) " +
                "FROM (VALUES 1.0, 1.1) t(a)"))
                .matches("VALUES " +
                        "CAST(null AS array(decimal(2, 1))), " +
                        "null");

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a NULLS FIRST RANGE BETWEEN 2 PRECEDING AND 1 PRECEDING) " +
                "FROM (VALUES null, 1.0, 1.1) t(a)"))
                .matches("VALUES " +
                        "CAST(ARRAY[null] AS array(decimal(2,1))), " +
                        "null, " +
                        "null");

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a RANGE BETWEEN 2 PRECEDING AND 1 PRECEDING) " +
                "FROM (VALUES 1, 2) t(a)"))
                .matches("VALUES " +
                        "null, " +
                        "ARRAY[1]");

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a NULLS FIRST RANGE BETWEEN 2 PRECEDING AND 1 PRECEDING) " +
                "FROM (VALUES null, 1, 2) t(a)"))
                .matches("VALUES " +
                        "ARRAY[null], " +
                        "null, " +
                        "ARRAY[1]");

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a NULLS FIRST RANGE BETWEEN 2 PRECEDING AND 1.5 PRECEDING) " +
                "FROM (VALUES null, 1, 2) t(a)"))
                .matches("VALUES " +
                        "CAST(ARRAY[null] AS array(integer)), " +
                        "null, " +
                        "null");
    }

    @Test
    public void testOnlyNulls()
    {
        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a ASC NULLS LAST RANGE BETWEEN 1 FOLLOWING AND 2 FOLLOWING) " +
                "FROM (VALUES CAST(null AS integer), null, null) t(a)"))
                .matches("VALUES " +
                        "CAST(ARRAY[null, null, null] AS array(integer)), " +
                        "ARRAY[null, null, null], " +
                        "ARRAY[null, null, null]");

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a ASC NULLS LAST RANGE BETWEEN 2 PRECEDING AND 1 PRECEDING) " +
                "FROM (VALUES CAST(null AS integer), null, null) t(a)"))
                .matches("VALUES " +
                        "CAST(ARRAY[null, null, null] AS array(integer)), " +
                        "ARRAY[null, null, null], " +
                        "ARRAY[null, null, null]");
    }

    @Test
    public void testAllPartitionSameValues()
    {
        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a RANGE BETWEEN 1 FOLLOWING AND 2 FOLLOWING) " +
                "FROM (VALUES 1, 1, 1) t(a)"))
                .matches("VALUES " +
                        "CAST(null AS array(integer)), " +
                        "null, " +
                        "null");

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a RANGE BETWEEN 2 PRECEDING AND 1 PRECEDING) " +
                "FROM (VALUES 1, 1, 1) t(a)"))
                .matches("VALUES " +
                        "CAST(null AS array(integer)), " +
                        "null, " +
                        "null");

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING) " +
                "FROM (VALUES 1, 1, 1) t(a)"))
                .matches("VALUES " +
                        "ARRAY[1, 1, 1], " +
                        "ARRAY[1, 1, 1], " +
                        "ARRAY[1, 1, 1]");
    }

    @Test
    public void testZeroOffset()
    {
        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a ASC NULLS LAST RANGE BETWEEN 0 PRECEDING AND 0 FOLLOWING) " +
                "FROM (VALUES 1, 2, 1, null) t(a)"))
                .matches("VALUES " +
                        "ARRAY[1, 1], " +
                        "ARRAY[1, 1], " +
                        "ARRAY[2], " +
                        "ARRAY[null]");
    }

    @Test
    public void testNonConstantOffset()
    {
        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a RANGE BETWEEN x * 10 PRECEDING AND y / 10.0 FOLLOWING) " +
                "FROM (VALUES (1, 0.1, 10), (2, 0.2, 20), (4, 0.4, 40)) t(a, x, y)"))
                .matches("VALUES " +
                        "ARRAY[1, 2], " +
                        "ARRAY[1, 2, 4], " +
                        "ARRAY[1, 2, 4]");

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a RANGE BETWEEN x * 10 PRECEDING AND y / 10.0 FOLLOWING) " +
                "FROM (VALUES (1, 0.1, 10), (2, 0.2, 20), (4, 0.4, 40), (null, 0.5, 50)) t(a, x, y)"))
                .matches("VALUES " +
                        "ARRAY[1, 2], " +
                        "ARRAY[1, 2, 4], " +
                        "ARRAY[1, 2, 4], " +
                        "ARRAY[null]");
    }

    @Test
    public void testInvalidOffset()
    {
        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a ASC RANGE x PRECEDING) " +
                "FROM (VALUES (1, 0.1), (2, -0.2)) t(a, x)"))
                .failure().hasMessage("Window frame offset value must not be negative or null");

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a ASC RANGE BETWEEN 1 PRECEDING AND x FOLLOWING) " +
                "FROM (VALUES (1, 0.1), (2, -0.2)) t(a, x)"))
                .failure().hasMessage("Window frame offset value must not be negative or null");

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a DESC RANGE x PRECEDING) " +
                "FROM (VALUES (1, 0.1), (2, -0.2)) t(a, x)"))
                .failure().hasMessage("Window frame offset value must not be negative or null");

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a DESC RANGE BETWEEN 1 PRECEDING AND x FOLLOWING) " +
                "FROM (VALUES (1, 0.1), (2, -0.2)) t(a, x)"))
                .failure().hasMessage("Window frame offset value must not be negative or null");

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a DESC RANGE x PRECEDING) " +
                "FROM (VALUES (1, 0.1), (2, null)) t(a, x)"))
                .failure().hasMessage("Window frame offset value must not be negative or null");

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a DESC RANGE BETWEEN 1 PRECEDING AND x FOLLOWING) " +
                "FROM (VALUES (1, 0.1), (2, null)) t(a, x)"))
                .failure().hasMessage("Window frame offset value must not be negative or null");

        // fail if offset is invalid for null sort key
        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a DESC RANGE BETWEEN 1 PRECEDING AND x FOLLOWING) " +
                "FROM (VALUES (1, 0.1), (null, null)) t(a, x)"))
                .failure().hasMessage("Window frame offset value must not be negative or null");

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a DESC RANGE BETWEEN 1 PRECEDING AND x FOLLOWING) " +
                "FROM (VALUES (1, 0.1), (null, -0.1)) t(a, x)"))
                .failure().hasMessage("Window frame offset value must not be negative or null");

        // test invalid offset of different types
        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a RANGE x PRECEDING) " +
                "FROM (VALUES (1, BIGINT '-1')) t(a, x)"))
                .failure().hasMessage("Window frame offset value must not be negative or null");

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a RANGE x PRECEDING) " +
                "FROM (VALUES (1, INTEGER '-1')) t(a, x)"))
                .failure().hasMessage("Window frame offset value must not be negative or null");

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a RANGE x PRECEDING) " +
                "FROM (VALUES (SMALLINT '1', SMALLINT '-1')) t(a, x)"))
                .failure().hasMessage("Window frame offset value must not be negative or null");

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a RANGE x PRECEDING) " +
                "FROM (VALUES (TINYINT '1', TINYINT '-1')) t(a, x)"))
                .failure().hasMessage("Window frame offset value must not be negative or null");

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a RANGE x PRECEDING) " +
                "FROM (VALUES (1, -1.1e0)) t(a, x)"))
                .failure().hasMessage("Window frame offset value must not be negative or null");

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a RANGE x PRECEDING) " +
                "FROM (VALUES (1, REAL '-1.1')) t(a, x)"))
                .failure().hasMessage("Window frame offset value must not be negative or null");

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a RANGE x PRECEDING) " +
                "FROM (VALUES (1, -1.0001)) t(a, x)"))
                .failure().hasMessage("Window frame offset value must not be negative or null");

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a RANGE x PRECEDING) " +
                "FROM (VALUES (DATE '2001-01-31', INTERVAL '-1' YEAR)) t(a, x)"))
                .failure().hasMessage("Window frame offset value must not be negative or null");

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a RANGE x PRECEDING) " +
                "FROM (VALUES (DATE '2001-01-31', INTERVAL '-1' MONTH)) t(a, x)"))
                .failure().hasMessage("Window frame offset value must not be negative or null");

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a RANGE x PRECEDING) " +
                "FROM (VALUES (DATE '2001-01-31', INTERVAL '-1' DAY)) t(a, x)"))
                .failure().hasMessage("Window frame offset value must not be negative or null");

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a RANGE x PRECEDING) " +
                "FROM (VALUES (DATE '2001-01-31', INTERVAL '-1' HOUR)) t(a, x)"))
                .failure().hasMessage("Window frame offset value must not be negative or null");

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a RANGE x PRECEDING) " +
                "FROM (VALUES (DATE '2001-01-31', INTERVAL '-1' MINUTE)) t(a, x)"))
                .failure().hasMessage("Window frame offset value must not be negative or null");

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a RANGE x PRECEDING) " +
                "FROM (VALUES (DATE '2001-01-31', INTERVAL '-1' SECOND)) t(a, x)"))
                .failure().hasMessage("Window frame offset value must not be negative or null");
    }

    @Test
    public void testWindowPartitioning()
    {
        assertThat(assertions.query("SELECT a, p, array_agg(a) OVER(PARTITION BY p ORDER BY a ASC NULLS FIRST RANGE BETWEEN 0.5 PRECEDING AND 1 FOLLOWING) " +
                "FROM (VALUES (1, 'x'), (2, 'x'), (null, 'x'), (null, 'y'), (2, 'y')) t(a, p)"))
                .matches("VALUES " +
                        "(null, 'x', ARRAY[null]), " +
                        "(1,    'x', ARRAY[1, 2]), " +
                        "(2,    'x', ARRAY[2]), " +
                        "(null, 'y', ARRAY[null]), " +
                        "(2,    'y', ARRAY[2])");

        assertThat(assertions.query("SELECT a, p, array_agg(a) OVER(PARTITION BY p ORDER BY a ASC NULLS FIRST RANGE BETWEEN 0.5 PRECEDING AND 1 FOLLOWING) " +
                "FROM (VALUES (1, 'x'), (2, 'x'), (null, 'x'), (null, 'y'), (2, 'y'), (null, null), (null, null), (1, null)) t(a, p)"))
                .matches("VALUES " +
                        "(null, null, ARRAY[null, null]), " +
                        "(null, null, ARRAY[null, null]), " +
                        "(1,    null, ARRAY[1]), " +
                        "(null, 'x', ARRAY[null]), " +
                        "(1,    'x', ARRAY[1, 2]), " +
                        "(2,    'x', ARRAY[2]), " +
                        "(null, 'y', ARRAY[null]), " +
                        "(2,    'y', ARRAY[2])");
    }

    @Test
    public void testTypes()
    {
        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a RANGE BETWEEN DOUBLE '0.5' PRECEDING AND TINYINT '1' FOLLOWING) " +
                "FROM (VALUES 1, null, 2) t(a)"))
                .matches("VALUES " +
                        "ARRAY[1, 2], " +
                        "ARRAY[2], " +
                        "ARRAY[null]");

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a RANGE BETWEEN 0.5 PRECEDING AND 1.000 FOLLOWING) " +
                "FROM (VALUES REAL '1', null, 2) t(a)"))
                .matches("VALUES " +
                        "ARRAY[REAL '1', REAL '2'], " +
                        "ARRAY[REAL '2'], " +
                        "ARRAY[null]");

        assertThat(assertions.query("SELECT x, array_agg(x) OVER(ORDER BY x DESC RANGE BETWEEN interval '1' month PRECEDING AND interval '1' month FOLLOWING) " +
                "FROM (VALUES DATE '2001-01-31', DATE '2001-08-25', DATE '2001-09-25', DATE '2001-09-26') t(x)"))
                .matches("VALUES " +
                        "(DATE '2001-09-26', ARRAY[DATE '2001-09-26', DATE '2001-09-25']), " +
                        "(DATE '2001-09-25', ARRAY[DATE '2001-09-26', DATE '2001-09-25', DATE '2001-08-25']), " +
                        "(DATE '2001-08-25', ARRAY[DATE '2001-09-25', DATE '2001-08-25']), " +
                        "(DATE '2001-01-31', ARRAY[DATE '2001-01-31'])");

        // January 31 + 1 month sets the frame bound to the last day of February. March 1 is out of range.
        assertThat(assertions.query("SELECT x, array_agg(x) OVER(ORDER BY x RANGE BETWEEN CURRENT ROW AND interval '1' month FOLLOWING) " +
                "FROM (VALUES DATE '2001-01-31', DATE '2001-02-28', DATE '2001-03-01') t(x)"))
                .matches("VALUES " +
                        "(DATE '2001-01-31', ARRAY[DATE '2001-01-31', DATE '2001-02-28']), " +
                        "(DATE '2001-02-28', ARRAY[DATE '2001-02-28', DATE '2001-03-01']), " +
                        "(DATE '2001-03-01', ARRAY[DATE '2001-03-01'])");

        assertThat(assertions.query("SELECT x, array_agg(x) OVER(ORDER BY x RANGE BETWEEN interval '1' year PRECEDING AND interval '1' month FOLLOWING) " +
                "FROM (VALUES " +
                "INTERVAL '1' month, " +
                "INTERVAL '2' month, " +
                "INTERVAL '5' year) t(x)"))
                .matches("VALUES " +
                        "(INTERVAL '1' month, ARRAY[INTERVAL '1' month, INTERVAL '2' month]), " +
                        "(INTERVAL '2' month, ARRAY[INTERVAL '1' month, INTERVAL '2' month]), " +
                        "(INTERVAL '5' year, ARRAY[INTERVAL '5' year])");
    }

    @Test
    public void testFrameBoundOutOfTypeRange()
    {
        assertFrameBoundOutOfTypeRange("TINYINT '-128'", "TINYINT '-127'", "TINYINT '0'", "TINYINT '126'", "TINYINT '127'", "TINYINT '2'");
        assertFrameBoundOutOfTypeRange("SMALLINT '-32768'", "SMALLINT '-32767'", "SMALLINT '0'", "SMALLINT '32766'", "SMALLINT '32767'", "SMALLINT '2'");
        assertFrameBoundOutOfTypeRange("INTEGER '-2147483648'", "INTEGER '-2147483647'", "INTEGER '0'", "INTEGER '2147483646'", "INTEGER '2147483647'", "INTEGER '2'");
        assertFrameBoundOutOfTypeRange("BIGINT '-9223372036854775808'", "BIGINT '-9223372036854775807'", "BIGINT '0'", "BIGINT '9223372036854775806'", "BIGINT '9223372036854775807'", "BIGINT '2'");
        assertFrameBoundOutOfTypeRange(
                "DECIMAL '-99999999999999999999999999999999999999'",
                "DECIMAL '-99999999999999999999999999999999999998'",
                "DECIMAL '0'",
                "DECIMAL '99999999999999999999999999999999999998'",
                "DECIMAL '99999999999999999999999999999999999999'",
                "2");
        assertFrameBoundOutOfTypeRange(
                "DECIMAL '-999999999999999999999999999999999999.99'",
                "DECIMAL '-999999999999999999999999999999999998.99'",
                "DECIMAL '0'",
                "DECIMAL '999999999999999999999999999999999998.99'",
                "DECIMAL '999999999999999999999999999999999999.99'",
                "2");
        assertFrameBoundOutOfTypeRange("DATE '-5877641-06-23'", "DATE '-5877641-06-24'", "DATE '2000-01-01'", "DATE '5881580-07-10'", "DATE '5881580-07-11'", "INTERVAL '2' DAY");
        assertFrameBoundOutOfTypeRange("DATE '-5877641-06-23'", "DATE '-5877641-07-23'", "DATE '2000-01-01'", "DATE '5881580-06-11'", "DATE '5881580-07-11'", "INTERVAL '2' MONTH");
        assertFrameBoundOutOfTypeRange(
                "TIMESTAMP '-290308-12-21 19:59:05.224192'",
                "TIMESTAMP '-290308-12-22 19:59:05.224192'",
                "TIMESTAMP '2000-01-01 00:00:00.000000'",
                "TIMESTAMP '294247-01-09 04:00:54.775807'",
                "TIMESTAMP '294247-01-10 04:00:54.775807'",
                "INTERVAL '2' DAY");
        assertFrameBoundOutOfTypeRange(
                "TIMESTAMP '-290308-12-21 19:59:05.224192000000'",
                "TIMESTAMP '-290307-01-21 19:59:05.224192000000'",
                "TIMESTAMP '2000-01-01 00:00:00.000000000000'",
                "TIMESTAMP '294246-12-10 04:00:54.775807999999'",
                "TIMESTAMP '294247-01-10 04:00:54.775807999999'",
                "INTERVAL '2' MONTH");
        assertFrameBoundOutOfTypeRange(
                "TIMESTAMP '-69387-04-22 03:45:14.752 UTC'",
                "TIMESTAMP '-69387-04-23 03:45:14.752 UTC'",
                "TIMESTAMP '2000-01-01 00:00:00.000 UTC'",
                "TIMESTAMP '73326-09-10 20:14:45.247 UTC'",
                "TIMESTAMP '73326-09-11 20:14:45.247 UTC'",
                "INTERVAL '2' DAY");
        assertFrameBoundOutOfTypeRange(
                "TIMESTAMP '-69387-04-22 03:45:14.752000000000 UTC'",
                "TIMESTAMP '-69387-05-22 03:45:14.752000000000 UTC'",
                "TIMESTAMP '2000-01-01 00:00:00.000000000000 UTC'",
                "TIMESTAMP '73326-08-11 20:14:45.247000000000 UTC'",
                "TIMESTAMP '73326-09-11 20:14:45.247000000000 UTC'",
                "INTERVAL '2' MONTH");
        assertFrameBoundOutOfTypeRange(
                "INTERVAL '-106751991' DAY(9)",
                "INTERVAL '-106751990' DAY(9)",
                "INTERVAL '0' DAY(9)",
                "INTERVAL '106751990' DAY(9)",
                "INTERVAL '106751991' DAY(9)",
                "INTERVAL '2' DAY");
    }

    /// The offset must be greater than the distance between the two lowest and between the two highest values.
    private void assertFrameBoundOutOfTypeRange(String lowest, String secondLowest, String middle, String secondHighest, String highest, String offset)
    {
        String query =
                """
                SELECT
                    id,
                    array_agg(id) OVER (ORDER BY x %1$s RANGE BETWEEN %2$s PRECEDING AND CURRENT ROW),
                    array_agg(id) OVER (ORDER BY x %1$s RANGE BETWEEN CURRENT ROW AND %2$s FOLLOWING),
                    array_agg(id) OVER (ORDER BY x %1$s RANGE BETWEEN UNBOUNDED PRECEDING AND %2$s PRECEDING),
                    array_agg(id) OVER (ORDER BY x %1$s RANGE BETWEEN %2$s FOLLOWING AND UNBOUNDED FOLLOWING),
                    array_agg(id) OVER (ORDER BY x %1$s RANGE BETWEEN %2$s FOLLOWING AND %2$s FOLLOWING)
                FROM (VALUES (1, %3$s), (2, %4$s), (3, %5$s), (4, %6$s), (5, %7$s), (6, NULL)) t(id, x)
                """;

        assertThat(assertions.query(query.formatted("ASC NULLS LAST", offset, lowest, secondLowest, middle, secondHighest, highest)))
                .matches(
                        """
                        VALUES
                            (1, ARRAY[1], ARRAY[1, 2], NULL, ARRAY[3, 4, 5, 6], NULL),
                            (2, ARRAY[1, 2], ARRAY[2], NULL, ARRAY[3, 4, 5, 6], NULL),
                            (3, ARRAY[3], ARRAY[3], ARRAY[1, 2], ARRAY[4, 5, 6], NULL),
                            (4, ARRAY[4], ARRAY[4, 5], ARRAY[1, 2, 3], ARRAY[6], NULL),
                            (5, ARRAY[4, 5], ARRAY[5], ARRAY[1, 2, 3], ARRAY[6], NULL),
                            (6, ARRAY[6], ARRAY[6], ARRAY[1, 2, 3, 4, 5, 6], ARRAY[6], ARRAY[6])
                        """);

        assertThat(assertions.query(query.formatted("DESC NULLS FIRST", offset, lowest, secondLowest, middle, secondHighest, highest)))
                .matches(
                        """
                        VALUES
                            (6, ARRAY[6], ARRAY[6], ARRAY[6], ARRAY[6, 5, 4, 3, 2, 1], ARRAY[6]),
                            (5, ARRAY[5], ARRAY[5, 4], ARRAY[6], ARRAY[3, 2, 1], NULL),
                            (4, ARRAY[5, 4], ARRAY[4], ARRAY[6], ARRAY[3, 2, 1], NULL),
                            (3, ARRAY[3], ARRAY[3], ARRAY[6, 5, 4], ARRAY[2, 1], NULL),
                            (2, ARRAY[2], ARRAY[2, 1], ARRAY[6, 5, 4, 3], NULL, NULL),
                            (1, ARRAY[2, 1], ARRAY[1], ARRAY[6, 5, 4, 3], NULL, NULL)
                        """);
    }

    @Test
    public void testNonConstantOffsetFrameBoundOutOfTypeRange()
    {
        assertThat(assertions.query(
                """
                SELECT x, array_agg(x) OVER (ORDER BY x RANGE BETWEEN y PRECEDING AND z FOLLOWING)
                FROM (VALUES
                    (BIGINT '1', BIGINT '1', BIGINT '9223372036854775807'),
                    (2, 0, 0),
                    (9223372036854775806, 9223372036854775804, 1),
                    (9223372036854775807, 0, 1)) t(x, y, z)
                """))
                .matches(
                        """
                        VALUES
                            (BIGINT '1', ARRAY[BIGINT '1', 2, 9223372036854775806, 9223372036854775807]),
                            (2, ARRAY[2]),
                            (9223372036854775806, ARRAY[2, 9223372036854775806, 9223372036854775807]),
                            (9223372036854775807, ARRAY[9223372036854775807])
                        """);
    }

    @Test
    public void testPrecedingFrameBoundOutOfTypeRangeAfterRowsWithNarrowerFrames()
    {
        assertThat(assertions.query(
                """
                SELECT x, array_agg(x) OVER (ORDER BY x ASC NULLS FIRST RANGE BETWEEN y PRECEDING AND CURRENT ROW)
                FROM (VALUES
                    (NULL, BIGINT '0'),
                    (BIGINT '-10', 0),
                    (-5, 0),
                    (-4, 9223372036854775807)) t(x, y)
                """))
                .matches(
                        """
                        VALUES
                            (NULL, ARRAY[CAST(NULL AS bigint)]),
                            (BIGINT '-10', ARRAY[BIGINT '-10']),
                            (-5, ARRAY[-5]),
                            (-4, ARRAY[-10, -5, -4])
                        """);
    }

    @Test
    public void testDateFrameBoundWithOffsetNotInWholeDays()
    {
        assertThat(assertions.query("SELECT count(*) OVER (ORDER BY x RANGE BETWEEN CURRENT ROW AND INTERVAL '1' HOUR FOLLOWING) FROM (VALUES DATE '2000-01-01') t(x)"))
                .failure()
                .hasErrorCode(INVALID_FUNCTION_ARGUMENT)
                .hasMessage("Cannot add hour, minutes or seconds to a date");
    }

    @Test
    public void testDecimalFrameBoundInRangeWhenRescalingOperandsOverflows()
    {
        assertThat(assertions.query("SELECT count(*) OVER (ORDER BY x RANGE BETWEEN CURRENT ROW AND CAST(0.5 AS decimal(38, 38)) FOLLOWING) FROM (VALUES CAST(2 AS decimal(38, 0)), 100) t(x)"))
                .failure()
                .hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE)
                .hasMessage("Decimal overflow");
    }

    /**
     * A {@code number} is not accepted as the sort key type or the frame bound type of a RANGE frame with offsets,
     * even though it is a numeric type. Frames without offsets do not constrain the sort key type.
     */
    @Test
    public void testNumber()
    {
        // TODO: support number as the sort key type and the frame bound type of a RANGE frame with offsets
        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING) " +
                "FROM (VALUES CAST(1 AS number), CAST(2 AS number)) t(a)"))
                .failure()
                .hasErrorCode(TYPE_MISMATCH)
                .hasMessage("line 1:35: Window frame of type RANGE PRECEDING or FOLLOWING requires that sort item type be numeric, datetime or interval (actual: number)");

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a RANGE BETWEEN CAST(1 AS number) PRECEDING AND CURRENT ROW) " +
                "FROM (VALUES 1, 2) t(a)"))
                .failure()
                .hasErrorCode(TYPE_MISMATCH)
                .hasMessage("line 1:51: Window frame RANGE value type (number) not compatible with sort item type (integer)");

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a RANGE UNBOUNDED PRECEDING) " +
                "FROM (VALUES CAST(1 AS number), CAST(2 AS number)) t(a)"))
                .matches("VALUES " +
                        "ARRAY[CAST(1 AS number)], " +
                        "ARRAY[CAST(1 AS number), CAST(2 AS number)]");

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) " +
                "FROM (VALUES CAST(1 AS number), CAST(2 AS number)) t(a)"))
                .matches("VALUES " +
                        "ARRAY[CAST(1 AS number)], " +
                        "ARRAY[CAST(1 AS number), CAST(2 AS number)]");
    }

    @Test
    public void testMultipleWindowFunctions()
    {
        assertThat(assertions.query("SELECT x, array_agg(date) OVER(ORDER BY x RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING), avg(number) OVER(ORDER BY x RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING) " +
                "FROM (VALUES " +
                "(2, DATE '2222-01-01', 4.4), " +
                "(1, DATE '1111-01-01', 2.2), " +
                "(3, DATE '3333-01-01', 6.6)) t(x, date, number)"))
                .matches("VALUES " +
                        "(1, ARRAY[DATE '1111-01-01', DATE '2222-01-01'], 3.3), " +
                        "(2, ARRAY[DATE '1111-01-01', DATE '2222-01-01', DATE '3333-01-01'], 4.4), " +
                        "(3, ARRAY[DATE '2222-01-01', DATE '3333-01-01'], 5.5)");

        assertThat(assertions.query("SELECT x, array_agg(a) OVER(ORDER BY x RANGE BETWEEN 2 PRECEDING AND CURRENT ROW), array_agg(a) OVER(ORDER BY x RANGE BETWEEN CURRENT ROW AND 2 FOLLOWING) " +
                "FROM (VALUES " +
                "(1.0, 1), " +
                "(2.0, 2), " +
                "(3.0, 3), " +
                "(4.0, 4), " +
                "(5.0, 5), " +
                "(6.0, 6)) t(x, a)"))
                .matches("VALUES " +
                        "(1.0, ARRAY[1], ARRAY[1, 2, 3]), " +
                        "(2.0, ARRAY[1, 2], ARRAY[2, 3, 4]), " +
                        "(3.0, ARRAY[1, 2, 3], ARRAY[3, 4, 5]), " +
                        "(4.0, ARRAY[2, 3, 4], ARRAY[4, 5, 6]), " +
                        "(5.0, ARRAY[3, 4, 5], ARRAY[5, 6]), " +
                        "(6.0, ARRAY[4, 5, 6], ARRAY[6])");
    }

    @Test
    public void testNanSortKey()
    {
        // NaN sorts before finite values
        assertThat(assertions.query(
                """
                SELECT a, array_agg(a) OVER (ORDER BY a ASC NULLS FIRST RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING)
                FROM (VALUES null, nan(), 1e0, 2e0) t(a)
                """))
                .matches(
                        """
                        VALUES
                            (CAST(null AS double), ARRAY[CAST(null AS double)]),
                            (nan(), ARRAY[nan()]),
                            (1e0, ARRAY[1e0, 2e0]),
                            (2e0, ARRAY[1e0, 2e0])
                        """);

        // NaN sorts after finite values
        assertThat(assertions.query(
                """
                SELECT a, array_agg(a) OVER (ORDER BY a DESC NULLS FIRST RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING)
                FROM (VALUES null, nan(), 1e0, 2e0) t(a)
                """))
                .matches(
                        """
                        VALUES
                            (CAST(null AS double), ARRAY[CAST(null AS double)]),
                            (2e0, ARRAY[2e0, 1e0]),
                            (1e0, ARRAY[2e0, 1e0]),
                            (nan(), ARRAY[nan()])
                        """);

        // NaN sorts after finite values
        assertThat(assertions.query(
                """
                SELECT a, array_agg(a) OVER (ORDER BY a ASC NULLS LAST RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING)
                FROM (VALUES null, nan(), 1e0, 2e0) t(a)
                """))
                .matches(
                        """
                        VALUES
                            (1e0, ARRAY[1e0, 2e0]),
                            (2e0, ARRAY[1e0, 2e0]),
                            (nan(), ARRAY[nan()]),
                            (CAST(null AS double), ARRAY[CAST(null AS double)])
                        """);

        // NaN sorts before finite values
        assertThat(assertions.query(
                """
                SELECT a, array_agg(a) OVER (ORDER BY a DESC NULLS LAST RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING)
                FROM (VALUES null, nan(), 1e0, 2e0) t(a)
                """))
                .matches(
                        """
                        VALUES
                            (nan(), ARRAY[nan()]),
                            (2e0, ARRAY[2e0, 1e0]),
                            (1e0, ARRAY[2e0, 1e0]),
                            (CAST(null AS double), ARRAY[CAST(null AS double)])
                        """);

        assertThat(assertions.query(
                """
                SELECT a, array_agg(a) OVER (ORDER BY a ASC NULLS FIRST RANGE BETWEEN REAL '1' PRECEDING AND REAL '1' FOLLOWING)
                FROM (VALUES CAST(null AS real), CAST(nan() AS real), REAL '1', REAL '2') t(a)
                """))
                .matches(
                        """
                        VALUES
                            (CAST(null AS real), ARRAY[CAST(null AS real)]),
                            (CAST(nan() AS real), ARRAY[CAST(nan() AS real)]),
                            (REAL '1', ARRAY[REAL '1', REAL '2']),
                            (REAL '2', ARRAY[REAL '1', REAL '2'])
                        """);
    }

    @Test
    public void testInfiniteOffset()
    {
        // the frame bound of an infinite sort key is NaN when the offset is infinite in the opposite direction
        assertThat(assertions.query(
                """
                SELECT a, array_agg(a) OVER (ORDER BY a ASC NULLS FIRST RANGE BETWEEN CURRENT ROW AND infinity() FOLLOWING)
                FROM (VALUES null, nan(), -infinity(), 0e0, infinity()) t(a)
                """))
                .matches(
                        """
                        VALUES
                            (CAST(null AS double), ARRAY[CAST(null AS double)]),
                            (nan(), ARRAY[nan()]),
                            (-infinity(), ARRAY[-infinity(), 0e0, infinity()]),
                            (0e0, ARRAY[0e0, infinity()]),
                            (infinity(), ARRAY[infinity()])
                        """);

        assertThat(assertions.query(
                """
                SELECT a, array_agg(a) OVER (ORDER BY a ASC NULLS LAST RANGE BETWEEN infinity() PRECEDING AND CURRENT ROW)
                FROM (VALUES null, nan(), -infinity(), 0e0, infinity()) t(a)
                """))
                .matches(
                        """
                        VALUES
                            (-infinity(), ARRAY[-infinity()]),
                            (0e0, ARRAY[-infinity(), 0e0]),
                            (infinity(), ARRAY[-infinity(), 0e0, infinity()]),
                            (nan(), ARRAY[nan()]),
                            (CAST(null AS double), ARRAY[CAST(null AS double)])
                        """);

        assertThat(assertions.query(
                """
                SELECT a, array_agg(a) OVER (ORDER BY a ASC NULLS FIRST RANGE BETWEEN CURRENT ROW AND CAST(infinity() AS real) FOLLOWING)
                FROM (VALUES CAST(nan() AS real), CAST(-infinity() AS real), REAL '0') t(a)
                """))
                .matches(
                        """
                        VALUES
                            (CAST(nan() AS real), ARRAY[CAST(nan() AS real)]),
                            (CAST(-infinity() AS real), ARRAY[CAST(-infinity() AS real), REAL '0']),
                            (REAL '0', ARRAY[REAL '0'])
                        """);
    }
}
