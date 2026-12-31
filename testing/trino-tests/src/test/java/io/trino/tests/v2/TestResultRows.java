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
package io.trino.tests.v2;

import com.google.common.collect.ImmutableList;
import io.trino.testing.MaterializedRow;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.List;

import static io.trino.testing.MaterializedResult.DEFAULT_PRECISION;
import static java.lang.Double.NEGATIVE_INFINITY;
import static java.lang.Double.NaN;
import static java.lang.Double.POSITIVE_INFINITY;
import static org.assertj.core.api.Assertions.assertThat;

public class TestResultRows
{
    @Test
    public void testFieldMatching()
    {
        assertMatch(0.1 + 0.2, 0.3, true);
        assertMatch(1e20, 1e20 + 1e9, true);
        assertMatch(1.0, 1.0001, false);
        assertMatch(0.0, -0.0, true);
        assertMatch(POSITIVE_INFINITY, POSITIVE_INFINITY, true);
        assertMatch(NaN, NaN, true);
        assertMatch(1.0, POSITIVE_INFINITY, false);
        assertMatch(-1.0, NEGATIVE_INFINITY, false);
        assertMatch(POSITIVE_INFINITY, NEGATIVE_INFINITY, false);
        assertMatch(NaN, 1.0, false);

        assertMatch(1.0f, Math.nextUp(1.0f), true);
        assertMatch(1.0f, 1.001f, false);
        assertMatch(0.0f, -0.0f, true);
        assertMatch(Float.NEGATIVE_INFINITY, Float.NEGATIVE_INFINITY, true);
        assertMatch(Float.NaN, Float.NaN, true);
        assertMatch(1.0f, Float.POSITIVE_INFINITY, false);
        assertMatch(Float.POSITIVE_INFINITY, Float.NEGATIVE_INFINITY, false);
        assertMatch(Float.NaN, 1.0f, false);

        assertMatch(new BigDecimal("1.00000000000"), new BigDecimal("1.00000000001"), false);
    }

    @Test
    public void testMultiplicity()
    {
        List<MaterializedRow> twice = ImmutableList.of(row("a", 0.3), row("a", 0.3));
        List<MaterializedRow> once = ImmutableList.of(row("a", 0.1 + 0.2));
        assertThat(ResultRows.unmatched(twice, once)).containsExactly(twice.get(1));
        assertThat(ResultRows.unmatched(once, twice)).isEmpty();
    }

    private static void assertMatch(Object left, Object right, boolean match)
    {
        List<MaterializedRow> leftRows = ImmutableList.of(row("a", left));
        List<MaterializedRow> rightRows = ImmutableList.of(row("a", right));
        assertThat(ResultRows.sameInOrder(leftRows, rightRows)).describedAs("%s in order with %s", left, right).isEqualTo(match);
        assertThat(ResultRows.sameInOrder(rightRows, leftRows)).describedAs("%s in order with %s", right, left).isEqualTo(match);
        assertThat(ResultRows.unmatched(leftRows, rightRows)).describedAs("%s unmatched by %s", left, right).hasSize(match ? 0 : 1);
        assertThat(ResultRows.unmatched(rightRows, leftRows)).describedAs("%s unmatched by %s", right, left).hasSize(match ? 0 : 1);
    }

    private static MaterializedRow row(Object... values)
    {
        return new MaterializedRow(DEFAULT_PRECISION, values);
    }
}
