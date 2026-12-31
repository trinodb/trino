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
package io.trino.sql;

import com.google.common.collect.ImmutableList;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Logical;
import io.trino.sql.ir.Reference;
import org.junit.jupiter.api.Test;

import java.util.List;

import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.sql.ir.Booleans.FALSE;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.IrUtils.and;
import static io.trino.sql.ir.IrUtils.combineConjuncts;
import static io.trino.sql.ir.IrUtils.combineDisjuncts;
import static io.trino.sql.ir.IrUtils.extractConjuncts;
import static io.trino.sql.ir.IrUtils.extractPredicates;
import static io.trino.sql.ir.Logical.Operator.AND;
import static io.trino.sql.ir.Logical.Operator.OR;
import static io.trino.sql.ir.TestingIr.comparison;
import static org.assertj.core.api.Assertions.assertThat;

public class TestExpressionUtils
{
    private static final TestingFunctionResolution FUNCTIONS = new TestingFunctionResolution();
    private static final ResolvedFunction RANDOM = FUNCTIONS.resolveFunction("random", ImmutableList.of());

    @Test
    public void testAnd()
    {
        Expression a = new Reference(BOOLEAN, "a");
        Expression b = new Reference(BOOLEAN, "b");
        Expression c = new Reference(BOOLEAN, "c");
        Expression d = new Reference(BOOLEAN, "d");
        Expression e = new Reference(BOOLEAN, "e");

        assertThat(and(a, b, c, d, e)).isEqualTo(new Logical(AND, ImmutableList.of(a, b, c, d, e)));

        assertThat(combineConjuncts(a, b, a, c, d, c, e)).isEqualTo(new Logical(AND, ImmutableList.of(a, b, c, d, e)));
    }

    @Test
    public void testExtractPredicatesLeftDeep()
    {
        int depth = 10_000;
        ImmutableList.Builder<Expression> expected = ImmutableList.builderWithExpectedSize(depth);
        Expression first = new Reference(BOOLEAN, "c0");
        expected.add(first);
        Expression leftDeep = first;
        for (int i = 1; i < depth; i++) {
            Reference reference = new Reference(BOOLEAN, "c" + i);
            expected.add(reference);
            leftDeep = new Logical(AND, ImmutableList.of(leftDeep, reference));
        }

        List<Expression> expectedList = expected.build();
        assertThat(extractConjuncts(leftDeep)).isEqualTo(expectedList);
    }

    @Test
    public void testExtractPredicatesReturnsExistingTermsWhenFlat()
    {
        Logical flat = new Logical(AND, ImmutableList.of(new Reference(BOOLEAN, "a"), new Reference(BOOLEAN, "b")));
        assertThat(extractPredicates(flat)).isSameAs(flat.terms());
    }

    @Test
    public void testCombinePredicatesEdgeCases()
    {
        Expression a = new Reference(BOOLEAN, "a");
        Expression b = new Reference(BOOLEAN, "b");
        Expression nonDeterministic = comparison(EQUAL, new Call(RANDOM, ImmutableList.of()), new Constant(DOUBLE, 0.5));

        assertThat(combineConjuncts(a, a)).isEqualTo(a);
        assertThat(combineConjuncts(a, b, a)).isEqualTo(new Logical(AND, ImmutableList.of(a, b)));
        assertThat(combineConjuncts(a, FALSE, nonDeterministic)).isEqualTo(FALSE);
        assertThat(combineConjuncts(nonDeterministic, nonDeterministic))
                .isEqualTo(new Logical(AND, ImmutableList.of(nonDeterministic, nonDeterministic)));

        assertThat(combineDisjuncts(a, a)).isEqualTo(a);
        assertThat(combineDisjuncts(a, b, a)).isEqualTo(new Logical(OR, ImmutableList.of(a, b)));
        assertThat(combineDisjuncts(a, TRUE, nonDeterministic)).isEqualTo(TRUE);
        assertThat(combineDisjuncts(nonDeterministic, nonDeterministic))
                .isEqualTo(new Logical(OR, ImmutableList.of(nonDeterministic, nonDeterministic)));
    }
}
