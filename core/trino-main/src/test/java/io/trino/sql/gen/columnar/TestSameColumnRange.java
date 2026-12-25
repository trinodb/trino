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
package io.trino.sql.gen.columnar;

import com.google.common.collect.ImmutableList;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Int128;
import io.trino.spi.type.Type;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Logical;
import io.trino.sql.ir.Reference;
import org.junit.jupiter.api.Test;

import java.util.List;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VariantType.VARIANT;
import static io.trino.sql.gen.columnar.SameColumnRange.fuseTerms;
import static io.trino.sql.gen.columnar.SameColumnRange.isFusedRange;
import static io.trino.sql.gen.variant.VariantExpressionTesting.field;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN_OR_EQUAL;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN_OR_EQUAL;
import static io.trino.sql.ir.Logical.Operator.AND;
import static io.trino.sql.ir.TestingIr.comparison;
import static org.assertj.core.api.Assertions.assertThat;

public class TestSameColumnRange
{
    private static final Reference A = new Reference(BIGINT, "a");
    private static final Reference B = new Reference(BIGINT, "b");

    private static final Expression A_LOWER = comparison(GREATER_THAN_OR_EQUAL, A, constant(1));
    private static final Expression A_UPPER = comparison(LESS_THAN, A, constant(10));
    private static final Expression B_LOWER = comparison(GREATER_THAN, B, constant(1));
    private static final Expression B_UPPER = comparison(LESS_THAN_OR_EQUAL, B, constant(10));
    private static final Expression A_EQUAL = comparison(EQUAL, A, constant(5));

    @Test
    public void testPairIsFusedInPlace()
    {
        assertThat(fuseTerms(ImmutableList.of(A_LOWER, A_UPPER)))
                .containsExactly(Logical.and(A_LOWER, A_UPPER));
        // the fused term takes the slot of the earlier bound, and the lower bound always comes first
        assertThat(fuseTerms(ImmutableList.of(A_UPPER, A_EQUAL, A_LOWER)))
                .containsExactly(Logical.and(A_LOWER, A_UPPER), A_EQUAL);
    }

    @Test
    public void testIndependentColumns()
    {
        assertThat(fuseTerms(ImmutableList.of(A_LOWER, B_UPPER, B_LOWER, A_UPPER)))
                .containsExactly(Logical.and(A_LOWER, A_UPPER), Logical.and(B_LOWER, B_UPPER));
    }

    @Test
    public void testEligibleTypes()
    {
        Reference intRef = new Reference(INTEGER, "i");
        assertThat(isFusedRange(Logical.and(
                comparison(GREATER_THAN_OR_EQUAL, intRef, new Constant(INTEGER, 1L)),
                comparison(LESS_THAN, intRef, new Constant(INTEGER, 10L))))).isTrue();

        Reference dateRef = new Reference(DATE, "d");
        assertThat(isFusedRange(Logical.and(
                comparison(GREATER_THAN_OR_EQUAL, dateRef, new Constant(DATE, 100L)),
                comparison(LESS_THAN, dateRef, new Constant(DATE, 200L))))).isTrue();

        DecimalType shortDecimal = createDecimalType(10, 2);
        Reference shortDecimalRef = new Reference(shortDecimal, "dec");
        assertThat(isFusedRange(Logical.and(
                comparison(GREATER_THAN_OR_EQUAL, shortDecimalRef, new Constant(shortDecimal, 100L)),
                comparison(LESS_THAN_OR_EQUAL, shortDecimalRef, new Constant(shortDecimal, 200L))))).isTrue();
    }

    @Test
    public void testNothingToFuse()
    {
        List<Expression> terms = ImmutableList.of(A_LOWER, B_UPPER, A_EQUAL);
        assertThat(fuseTerms(terms)).isEqualTo(terms);

        // two bounds in the same direction, and a comparison between two columns
        terms = ImmutableList.of(A_LOWER, comparison(GREATER_THAN, A, constant(2)), comparison(LESS_THAN, A, B));
        assertThat(fuseTerms(terms)).isEqualTo(terms);

        // a null constant is never a bound
        terms = ImmutableList.of(A_LOWER, comparison(LESS_THAN, A, new Constant(BIGINT, null)));
        assertThat(fuseTerms(terms)).isEqualTo(terms);

        // floating point, boolean, variable width, and long decimal columns are not fused
        Reference dbl = new Reference(DOUBLE, "dbl");
        terms = ImmutableList.of(
                comparison(GREATER_THAN_OR_EQUAL, dbl, new Constant(DOUBLE, 1.0)),
                comparison(LESS_THAN, dbl, new Constant(DOUBLE, 10.0)));
        assertThat(fuseTerms(terms)).isEqualTo(terms);

        Reference bool = new Reference(BOOLEAN, "flag");
        terms = ImmutableList.of(
                comparison(GREATER_THAN_OR_EQUAL, bool, new Constant(BOOLEAN, false)),
                comparison(LESS_THAN, bool, new Constant(BOOLEAN, true)));
        assertThat(fuseTerms(terms)).isEqualTo(terms);

        Reference text = new Reference(VARCHAR, "text");
        terms = ImmutableList.of(
                comparison(GREATER_THAN_OR_EQUAL, text, new Constant(VARCHAR, utf8Slice("a"))),
                comparison(LESS_THAN, text, new Constant(VARCHAR, utf8Slice("m"))));
        assertThat(fuseTerms(terms)).isEqualTo(terms);

        DecimalType longDecimal = createDecimalType(30, 2);
        Reference longDecimalRef = new Reference(longDecimal, "ldec");
        terms = ImmutableList.of(
                comparison(GREATER_THAN_OR_EQUAL, longDecimalRef, new Constant(longDecimal, Int128.valueOf(1))),
                comparison(LESS_THAN, longDecimalRef, new Constant(longDecimal, Int128.valueOf(10))));
        assertThat(fuseTerms(terms)).isEqualTo(terms);
    }

    @Test
    public void testThirdBoundStaysSeparate()
    {
        Expression secondUpper = comparison(LESS_THAN, A, constant(20));
        assertThat(fuseTerms(ImmutableList.of(A_LOWER, A_UPPER, secondUpper)))
                .containsExactly(Logical.and(A_LOWER, A_UPPER), secondUpper);
    }

    @Test
    public void testVariantFieldBounds()
    {
        Expression lower = comparison(GREATER_THAN_OR_EQUAL, variantField(BIGINT), constant(1));
        Expression upper = comparison(LESS_THAN, variantField(BIGINT), constant(10));

        // two bounds are already evaluated together
        assertThat(fuseTerms(ImmutableList.of(lower, upper))).containsExactly(lower, upper);
        assertThat(isFusedRange(Logical.and(lower, upper))).isFalse();
        assertThat(fuseTerms(ImmutableList.of(upper, A_EQUAL, lower))).containsExactly(Logical.and(lower, upper), A_EQUAL);

        // bounds of casts to different types are not on the same column
        Expression integerUpper = comparison(LESS_THAN, variantField(INTEGER), new Constant(INTEGER, 10L));
        assertThat(fuseTerms(ImmutableList.of(lower, A_EQUAL, integerUpper))).containsExactly(lower, A_EQUAL, integerUpper);
    }

    private static Expression variantField(Type castType)
    {
        return new Cast(field(new Reference(VARIANT, "v"), "a"), castType);
    }

    @Test
    public void testIsFusedRange()
    {
        assertThat(isFusedRange(Logical.and(A_LOWER, A_UPPER))).isTrue();
        assertThat(isFusedRange(Logical.and(A_UPPER, A_LOWER))).isFalse();
        assertThat(isFusedRange(Logical.and(A_LOWER, B_UPPER))).isFalse();
        assertThat(isFusedRange(Logical.and(A_LOWER, A_EQUAL))).isFalse();
        assertThat(isFusedRange(new Logical(AND, ImmutableList.of(A_LOWER, A_UPPER, A_EQUAL)))).isFalse();
        assertThat(isFusedRange(A_LOWER)).isFalse();
    }

    private static Constant constant(long value)
    {
        return new Constant(BIGINT, value);
    }
}
