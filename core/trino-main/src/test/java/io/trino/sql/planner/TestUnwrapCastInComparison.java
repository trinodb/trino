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
package io.trino.sql.planner;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.graph.SuccessorsFunction;
import com.google.common.graph.Traverser;
import io.airlift.slice.Slices;
import io.trino.Session;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.spi.function.OperatorType;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.type.Int128;
import io.trino.spi.type.TimeZoneKey;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.ComparisonOperator;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.In;
import io.trino.sql.ir.IrExpressions;
import io.trino.sql.ir.IsNull;
import io.trino.sql.ir.Let;
import io.trino.sql.ir.Logical;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.assertions.BasePlanTest;
import io.trino.sql.planner.iterative.IterativeOptimizer;
import io.trino.sql.planner.iterative.rule.RemoveRedundantIdentityProjections;
import io.trino.sql.planner.iterative.rule.UnwrapFunctionInComparison;
import io.trino.sql.planner.optimizations.PlanNodeSearcher;
import io.trino.sql.planner.optimizations.PlanOptimizer;
import io.trino.sql.planner.optimizations.PredicatePushDown;
import io.trino.sql.planner.optimizations.UnaliasSymbolReferences;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.type.DateTimes;
import io.trino.util.DateTimeUtils;
import org.junit.jupiter.api.Test;

import java.time.LocalDate;
import java.util.List;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.FUNCTION_PREIMAGES_ENABLED;
import static io.trino.SystemSessionProperties.PUSH_FILTER_INTO_VALUES_MAX_ROW_COUNT;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.CharType.createCharType;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TimestampType.createTimestampType;
import static io.trino.spi.type.TimestampWithTimeZoneType.createTimestampWithTimeZoneType;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VarcharType.createVarcharType;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN_OR_EQUAL;
import static io.trino.sql.ir.ComparisonOperator.IDENTICAL;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN_OR_EQUAL;
import static io.trino.sql.ir.ComparisonOperator.NOT_EQUAL;
import static io.trino.sql.ir.Logical.Operator.AND;
import static io.trino.sql.ir.Logical.Operator.OR;
import static io.trino.sql.ir.TestingIr.comparison;
import static io.trino.sql.planner.TestingSymbolAllocator.emptySymbolAllocator;
import static io.trino.sql.planner.assertions.PlanMatchPattern.filter;
import static io.trino.sql.planner.assertions.PlanMatchPattern.output;
import static io.trino.sql.planner.assertions.PlanMatchPattern.project;
import static io.trino.sql.planner.assertions.PlanMatchPattern.tableScan;
import static io.trino.sql.planner.assertions.PlanMatchPattern.values;
import static io.trino.type.Reals.toReal;
import static java.lang.String.format;
import static java.util.Arrays.asList;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;

public class TestUnwrapCastInComparison
        extends BasePlanTest
{
    private static final TestingFunctionResolution FUNCTIONS = new TestingFunctionResolution();
    private static final ResolvedFunction RANDOM = FUNCTIONS.resolveFunction("random", fromTypes());

    public TestUnwrapCastInComparison()
    {
        super(ImmutableMap.of(FUNCTION_PREIMAGES_ENABLED, "true"));
    }

    @Test
    public void testEquals()
    {
        // representable
        testUnwrap("smallint", "a = DOUBLE '1'", comparison(EQUAL, new Reference(SMALLINT, "a"), new Constant(SMALLINT, 1L)));

        testUnwrap("bigint", "a = DOUBLE '1'", comparison(EQUAL, new Reference(BIGINT, "a"), new Constant(BIGINT, 1L)));

        // non-representable
        testUnwrap("smallint", "a = DOUBLE '1.1'", new Logical(AND, ImmutableList.of(new IsNull(new Reference(SMALLINT, "a")), new Constant(BOOLEAN, null))));
        testUnwrap("smallint", "a = DOUBLE '1.9'", new Logical(AND, ImmutableList.of(new IsNull(new Reference(SMALLINT, "a")), new Constant(BOOLEAN, null))));

        testUnwrap("bigint", "a = DOUBLE '1.1'", new Logical(AND, ImmutableList.of(new IsNull(new Reference(BIGINT, "a")), new Constant(BOOLEAN, null))));

        // below top of range
        testUnwrap("smallint", "a = DOUBLE '32766'", comparison(EQUAL, new Reference(SMALLINT, "a"), new Constant(SMALLINT, 32766L)));

        // round to top of range
        testUnwrap("smallint", "a = DOUBLE '32766.9'", new Logical(AND, ImmutableList.of(new IsNull(new Reference(SMALLINT, "a")), new Constant(BOOLEAN, null))));

        // top of range
        testUnwrap("smallint", "a = DOUBLE '32767'", comparison(EQUAL, new Reference(SMALLINT, "a"), new Constant(SMALLINT, 32767L)));

        // above range
        testUnwrap("smallint", "a = DOUBLE '32768.1'", new Logical(AND, ImmutableList.of(new IsNull(new Reference(SMALLINT, "a")), new Constant(BOOLEAN, null))));

        // above bottom of range
        testUnwrap("smallint", "a = DOUBLE '-32767'", comparison(EQUAL, new Reference(SMALLINT, "a"), new Constant(SMALLINT, -32767L)));

        // round to bottom of range
        testUnwrap("smallint", "a = DOUBLE '-32767.9'", new Logical(AND, ImmutableList.of(new IsNull(new Reference(SMALLINT, "a")), new Constant(BOOLEAN, null))));

        // bottom of range
        testUnwrap("smallint", "a = DOUBLE '-32768'", comparison(EQUAL, new Reference(SMALLINT, "a"), new Constant(SMALLINT, -32768L)));

        // below range
        testUnwrap("smallint", "a = DOUBLE '-32768.1'", new Logical(AND, ImmutableList.of(new IsNull(new Reference(SMALLINT, "a")), new Constant(BOOLEAN, null))));

        // -2^64 constant
        testUnwrap("bigint", "a = DOUBLE '-18446744073709551616'", new Logical(AND, ImmutableList.of(new IsNull(new Reference(BIGINT, "a")), new Constant(BOOLEAN, null))));

        // varchar and char, same length
        testUnwrap("varchar(3)", "a = CAST('abc' AS char(3))", comparison(EQUAL, new Reference(createVarcharType(3), "a"), new Constant(createVarcharType(3), Slices.utf8Slice("abc"))));
        // longer varchar and char; the char constant is coerced to varchar, so the comparison unwraps to varchar
        testUnwrap("varchar(10)", "a = CAST('abc' AS char(3))", comparison(EQUAL, new Reference(createVarcharType(10), "a"), new Constant(createVarcharType(10), Slices.utf8Slice("abc"))));
        // unbounded varchar and char
        testUnwrap("varchar", "a = CAST('abc' AS char(3))", comparison(EQUAL, new Reference(VARCHAR, "a"), new Constant(VARCHAR, Slices.utf8Slice("abc"))));
    }

    @Test
    public void testCharToVarcharCast()
    {
        // CAST(char AS varchar) = varchar literal: the char column is compared after trimming, so the comparison
        // unwraps to a char equality when the cast does not narrow (varchar length >= char length).

        // same length: unwraps to char equality
        testUnwrap("char(3)", "CAST(a AS varchar(3)) = VARCHAR 'abc'", comparison(EQUAL, new Reference(createCharType(3), "a"), new Constant(createCharType(3), Slices.utf8Slice("abc"))));

        // wider varchar (does not narrow): still unwraps
        testUnwrap("char(3)", "CAST(a AS varchar(10)) = VARCHAR 'abc'", comparison(EQUAL, new Reference(createCharType(3), "a"), new Constant(createCharType(3), Slices.utf8Slice("abc"))));

        // unbounded varchar: unwraps
        testUnwrap("char(3)", "CAST(a AS varchar) = VARCHAR 'abc'", comparison(EQUAL, new Reference(createCharType(3), "a"), new Constant(createCharType(3), Slices.utf8Slice("abc"))));

        // literal with trailing spaces: no char value's trimmed varchar form has trailing spaces, so the equality is
        // unsatisfiable (this is the discriminator that would catch a PAD-semantics regression)
        testUnwrap("char(3)", "CAST(a AS varchar(3)) = VARCHAR 'ab '", new Logical(AND, ImmutableList.of(new IsNull(new Reference(createCharType(3), "a")), new Constant(BOOLEAN, null))));

        // empty literal matches all-spaces char values (stored unpadded as '')
        testUnwrap("char(3)", "CAST(a AS varchar(3)) = VARCHAR ''", comparison(EQUAL, new Reference(createCharType(3), "a"), new Constant(createCharType(3), Slices.utf8Slice(""))));

        // narrowing cast (varchar shorter than char) is not injective on the source, so it must NOT be unwrapped
        testUnwrap("char(5)", "CAST(a AS varchar(3)) = VARCHAR 'abc'", comparison(EQUAL, new Cast(new Reference(createCharType(5), "a"), createVarcharType(3)), new Constant(createVarcharType(3), Slices.utf8Slice("abc"))));
    }

    @Test
    public void testVarcharToCharCast()
    {
        // CAST(varchar AS char) = char literal: the varchar column is compared after truncating and trimming, so the
        // comparison unwraps to a varchar equality when the literal is the only varchar value that casts to it.

        // literal as long as the source varchar: no room for padding, so it is the only such value
        testUnwrap("varchar(3)", "CAST(a AS char(3)) = CHAR 'abc'", comparison(EQUAL, new Reference(createVarcharType(3), "a"), new Constant(createVarcharType(3), Slices.utf8Slice("abc"))));

        // wider char (does not truncate): still unwraps
        testUnwrap("varchar(3)", "CAST(a AS char(10)) = CHAR 'abc'", comparison(EQUAL, new Reference(createVarcharType(3), "a"), new Constant(createVarcharType(3), Slices.utf8Slice("abc"))));

        // shorter literal: 'ab' and 'ab ' both cast to CHAR 'ab', so it must NOT be unwrapped
        testUnwrap("varchar(3)", "CAST(a AS char(3)) = CHAR 'ab'", comparison(EQUAL, new Cast(new Reference(createVarcharType(3), "a"), createCharType(3)), new Constant(createCharType(3), Slices.utf8Slice("ab"))));

        // char values are stored trimmed, so a literal with trailing spaces is the shorter literal above
        testUnwrap("varchar(3)", "CAST(a AS char(3)) = CHAR 'ab '", comparison(EQUAL, new Cast(new Reference(createVarcharType(3), "a"), createCharType(3)), new Constant(createCharType(3), Slices.utf8Slice("ab"))));

        // literal longer than the source varchar: the cast never lengthens, so the equality is unsatisfiable
        testUnwrap("varchar(2)", "CAST(a AS char(3)) = CHAR 'abc'", new Logical(AND, ImmutableList.of(new IsNull(new Reference(createVarcharType(2), "a")), new Constant(BOOLEAN, null))));

        // truncating cast (char shorter than varchar) is not injective on the source, so it must NOT be unwrapped
        testUnwrap("varchar(5)", "CAST(a AS char(3)) = CHAR 'abc'", comparison(EQUAL, new Cast(new Reference(createVarcharType(5), "a"), createCharType(3)), new Constant(createCharType(3), Slices.utf8Slice("abc"))));

        // unbounded source is equally not injective
        testUnwrap("varchar", "CAST(a AS char(3)) = CHAR 'abc'", comparison(EQUAL, new Cast(new Reference(VARCHAR, "a"), createCharType(3)), new Constant(createCharType(3), Slices.utf8Slice("abc"))));

        // ordering comparisons are not order-preserving across PAD SPACE / NO PAD, so they must NOT be unwrapped
        testUnwrap("varchar(3)", "CAST(a AS char(3)) < CHAR 'abc'", comparison(LESS_THAN, new Cast(new Reference(createVarcharType(3), "a"), createCharType(3)), new Constant(createCharType(3), Slices.utf8Slice("abc"))));
    }

    @Test
    public void testNotEquals()
    {
        // representable
        testUnwrap("smallint", "a <> DOUBLE '1'", comparison(NOT_EQUAL, new Reference(SMALLINT, "a"), new Constant(SMALLINT, 1L)));

        testUnwrap("bigint", "a <> DOUBLE '1'", comparison(NOT_EQUAL, new Reference(BIGINT, "a"), new Constant(BIGINT, 1L)));

        // non-representable
        testUnwrap("smallint", "a <> DOUBLE '1.1'", new Logical(OR, ImmutableList.of(not(new IsNull(new Reference(SMALLINT, "a"))), new Constant(BOOLEAN, null))));
        testUnwrap("smallint", "a <> DOUBLE '1.9'", new Logical(OR, ImmutableList.of(not(new IsNull(new Reference(SMALLINT, "a"))), new Constant(BOOLEAN, null))));

        testUnwrap("smallint", "a <> DOUBLE '1.9'", new Logical(OR, ImmutableList.of(not(new IsNull(new Reference(SMALLINT, "a"))), new Constant(BOOLEAN, null))));

        testUnwrap("bigint", "a <> DOUBLE '1.1'", new Logical(OR, ImmutableList.of(not(new IsNull(new Reference(BIGINT, "a"))), new Constant(BOOLEAN, null))));

        // below top of range
        testUnwrap("smallint", "a <> DOUBLE '32766'", comparison(NOT_EQUAL, new Reference(SMALLINT, "a"), new Constant(SMALLINT, 32766L)));

        // round to top of range
        testUnwrap("smallint", "a <> DOUBLE '32766.9'", new Logical(OR, ImmutableList.of(not(new IsNull(new Reference(SMALLINT, "a"))), new Constant(BOOLEAN, null))));

        // top of range
        testUnwrap("smallint", "a <> DOUBLE '32767'", comparison(NOT_EQUAL, new Reference(SMALLINT, "a"), new Constant(SMALLINT, 32767L)));

        // above range
        testUnwrap("smallint", "a <> DOUBLE '32768.1'", new Logical(OR, ImmutableList.of(not(new IsNull(new Reference(SMALLINT, "a"))), new Constant(BOOLEAN, null))));

        // 2^64 constant
        testUnwrap("bigint", "a <> DOUBLE '18446744073709551616'", new Logical(OR, ImmutableList.of(not(new IsNull(new Reference(BIGINT, "a"))), new Constant(BOOLEAN, null))));

        // above bottom of range
        testUnwrap("smallint", "a <> DOUBLE '-32767'", comparison(NOT_EQUAL, new Reference(SMALLINT, "a"), new Constant(SMALLINT, -32767L)));

        // round to bottom of range
        testUnwrap("smallint", "a <> DOUBLE '-32767.9'", new Logical(OR, ImmutableList.of(not(new IsNull(new Reference(SMALLINT, "a"))), new Constant(BOOLEAN, null))));

        // bottom of range
        testUnwrap("smallint", "a <> DOUBLE '-32768'", comparison(NOT_EQUAL, new Reference(SMALLINT, "a"), new Constant(SMALLINT, -32768L)));

        // below range
        testUnwrap("smallint", "a <> DOUBLE '-32768.1'", new Logical(OR, ImmutableList.of(not(new IsNull(new Reference(SMALLINT, "a"))), new Constant(BOOLEAN, null))));
    }

    private Expression not(Expression value)
    {
        return IrExpressions.not(FUNCTIONS.getMetadata(), getCharVarcharCoercion(TEST_SESSION), value);
    }

    @Test
    public void testLessThan()
    {
        // representable
        testUnwrap("smallint", "a < DOUBLE '1'", comparison(LESS_THAN, new Reference(SMALLINT, "a"), new Constant(SMALLINT, 1L)));

        testUnwrap("bigint", "a < DOUBLE '1'", comparison(LESS_THAN, new Reference(BIGINT, "a"), new Constant(BIGINT, 1L)));

        // non-representable
        testUnwrap("smallint", "a < DOUBLE '1.1'", comparison(LESS_THAN_OR_EQUAL, new Reference(SMALLINT, "a"), new Constant(SMALLINT, 1L)));

        testUnwrap("bigint", "a < DOUBLE '1.1'", comparison(LESS_THAN_OR_EQUAL, new Reference(BIGINT, "a"), new Constant(BIGINT, 1L)));

        testUnwrap("smallint", "a < DOUBLE '1.9'", comparison(LESS_THAN, new Reference(SMALLINT, "a"), new Constant(SMALLINT, 2L)));

        // below top of range
        testUnwrap("smallint", "a < DOUBLE '32766'", comparison(LESS_THAN, new Reference(SMALLINT, "a"), new Constant(SMALLINT, 32766L)));

        // round to top of range
        // The shared domain renderer uses <> for a set that excludes only the type's maximum or minimum.
        testUnwrap("smallint", "a < DOUBLE '32766.9'", comparison(NOT_EQUAL, new Reference(SMALLINT, "a"), new Constant(SMALLINT, 32767L)));

        // top of range
        testUnwrap("smallint", "a < DOUBLE '32767'", comparison(NOT_EQUAL, new Reference(SMALLINT, "a"), new Constant(SMALLINT, 32767L)));

        // above range
        testUnwrap("smallint", "a < DOUBLE '32768.1'", new Logical(OR, ImmutableList.of(not(new IsNull(new Reference(SMALLINT, "a"))), new Constant(BOOLEAN, null))));

        // above bottom of range
        testUnwrap("smallint", "a < DOUBLE '-32767'", comparison(LESS_THAN, new Reference(SMALLINT, "a"), new Constant(SMALLINT, -32767L)));

        // round to bottom of range
        testUnwrap("smallint", "a < DOUBLE '-32767.9'", comparison(EQUAL, new Reference(SMALLINT, "a"), new Constant(SMALLINT, -32768L)));

        // bottom of range
        testUnwrap("smallint", "a < DOUBLE '-32768'", new Logical(AND, ImmutableList.of(new IsNull(new Reference(SMALLINT, "a")), new Constant(BOOLEAN, null))));

        // below range
        testUnwrap("smallint", "a < DOUBLE '-32768.1'", new Logical(AND, ImmutableList.of(new IsNull(new Reference(SMALLINT, "a")), new Constant(BOOLEAN, null))));

        // -2^64 constant
        testUnwrap("bigint", "a < DOUBLE '-18446744073709551616'", new Logical(AND, ImmutableList.of(new IsNull(new Reference(BIGINT, "a")), new Constant(BOOLEAN, null))));
    }

    @Test
    public void testLessThanOrEqual()
    {
        // representable
        testUnwrap("smallint", "a <= DOUBLE '1'", comparison(LESS_THAN_OR_EQUAL, new Reference(SMALLINT, "a"), new Constant(SMALLINT, 1L)));

        testUnwrap("bigint", "a <= DOUBLE '1'", comparison(LESS_THAN_OR_EQUAL, new Reference(BIGINT, "a"), new Constant(BIGINT, 1L)));

        // non-representable
        testUnwrap("smallint", "a <= DOUBLE '1.1'", comparison(LESS_THAN_OR_EQUAL, new Reference(SMALLINT, "a"), new Constant(SMALLINT, 1L)));

        testUnwrap("bigint", "a <= DOUBLE '1.1'", comparison(LESS_THAN_OR_EQUAL, new Reference(BIGINT, "a"), new Constant(BIGINT, 1L)));

        testUnwrap("smallint", "a <= DOUBLE '1.9'", comparison(LESS_THAN, new Reference(SMALLINT, "a"), new Constant(SMALLINT, 2L)));

        // below top of range
        testUnwrap("smallint", "a <= DOUBLE '32766'", comparison(LESS_THAN_OR_EQUAL, new Reference(SMALLINT, "a"), new Constant(SMALLINT, 32766L)));

        // round to top of range
        testUnwrap("smallint", "a <= DOUBLE '32766.9'", comparison(NOT_EQUAL, new Reference(SMALLINT, "a"), new Constant(SMALLINT, 32767L)));

        // top of range
        testUnwrap("smallint", "a <= DOUBLE '32767'", new Logical(OR, ImmutableList.of(not(new IsNull(new Reference(SMALLINT, "a"))), new Constant(BOOLEAN, null))));

        // above range
        testUnwrap("smallint", "a <= DOUBLE '32768.1'", new Logical(OR, ImmutableList.of(not(new IsNull(new Reference(SMALLINT, "a"))), new Constant(BOOLEAN, null))));

        // 2^64 constant
        testUnwrap("bigint", "a <= DOUBLE '18446744073709551616'", new Logical(OR, ImmutableList.of(not(new IsNull(new Reference(BIGINT, "a"))), new Constant(BOOLEAN, null))));

        // above bottom of range
        testUnwrap("smallint", "a <= DOUBLE '-32767'", comparison(LESS_THAN_OR_EQUAL, new Reference(SMALLINT, "a"), new Constant(SMALLINT, -32767L)));

        // round to bottom of range
        testUnwrap("smallint", "a <= DOUBLE '-32767.9'", comparison(EQUAL, new Reference(SMALLINT, "a"), new Constant(SMALLINT, -32768L)));

        // bottom of range
        testUnwrap("smallint", "a <= DOUBLE '-32768'", comparison(EQUAL, new Reference(SMALLINT, "a"), new Constant(SMALLINT, -32768L)));

        // below range
        testUnwrap("smallint", "a <= DOUBLE '-32768.1'", new Logical(AND, ImmutableList.of(new IsNull(new Reference(SMALLINT, "a")), new Constant(BOOLEAN, null))));
    }

    @Test
    public void testGreaterThan()
    {
        // representable
        testUnwrap("smallint", "a > DOUBLE '1'", comparison(GREATER_THAN, new Reference(SMALLINT, "a"), new Constant(SMALLINT, 1L)));

        testUnwrap("bigint", "a > DOUBLE '1'", comparison(GREATER_THAN, new Reference(BIGINT, "a"), new Constant(BIGINT, 1L)));

        // non-representable
        testUnwrap("smallint", "a > DOUBLE '1.1'", comparison(GREATER_THAN, new Reference(SMALLINT, "a"), new Constant(SMALLINT, 1L)));

        testUnwrap("smallint", "a > DOUBLE '1.9'", comparison(GREATER_THAN_OR_EQUAL, new Reference(SMALLINT, "a"), new Constant(SMALLINT, 2L)));

        testUnwrap("bigint", "a > DOUBLE '1.9'", comparison(GREATER_THAN_OR_EQUAL, new Reference(BIGINT, "a"), new Constant(BIGINT, 2L)));

        // below top of range
        testUnwrap("smallint", "a > DOUBLE '32766'", comparison(GREATER_THAN, new Reference(SMALLINT, "a"), new Constant(SMALLINT, 32766L)));

        // round to top of range
        testUnwrap("smallint", "a > DOUBLE '32766.9'", comparison(EQUAL, new Reference(SMALLINT, "a"), new Constant(SMALLINT, 32767L)));

        // top of range
        testUnwrap("smallint", "a > DOUBLE '32767'", new Logical(AND, ImmutableList.of(new IsNull(new Reference(SMALLINT, "a")), new Constant(BOOLEAN, null))));

        // above range
        testUnwrap("smallint", "a > DOUBLE '32768.1'", new Logical(AND, ImmutableList.of(new IsNull(new Reference(SMALLINT, "a")), new Constant(BOOLEAN, null))));

        // 2^64 constant
        testUnwrap("bigint", "a > DOUBLE '18446744073709551616'", new Logical(AND, ImmutableList.of(new IsNull(new Reference(BIGINT, "a")), new Constant(BOOLEAN, null))));

        // above bottom of range
        testUnwrap("smallint", "a > DOUBLE '-32767'", comparison(GREATER_THAN, new Reference(SMALLINT, "a"), new Constant(SMALLINT, -32767L)));

        // round to bottom of range
        testUnwrap("smallint", "a > DOUBLE '-32767.9'", comparison(NOT_EQUAL, new Reference(SMALLINT, "a"), new Constant(SMALLINT, -32768L)));

        // bottom of range
        testUnwrap("smallint", "a > DOUBLE '-32768'", comparison(NOT_EQUAL, new Reference(SMALLINT, "a"), new Constant(SMALLINT, -32768L)));

        // below range
        testUnwrap("smallint", "a > DOUBLE '-32768.1'", new Logical(OR, ImmutableList.of(not(new IsNull(new Reference(SMALLINT, "a"))), new Constant(BOOLEAN, null))));
    }

    @Test
    public void testGreaterThanOrEqual()
    {
        // representable
        testUnwrap("smallint", "a >= DOUBLE '1'", comparison(GREATER_THAN_OR_EQUAL, new Reference(SMALLINT, "a"), new Constant(SMALLINT, 1L)));

        testUnwrap("bigint", "a >= DOUBLE '1'", comparison(GREATER_THAN_OR_EQUAL, new Reference(BIGINT, "a"), new Constant(BIGINT, 1L)));

        // non-representable
        testUnwrap("smallint", "a >= DOUBLE '1.1'", comparison(GREATER_THAN, new Reference(SMALLINT, "a"), new Constant(SMALLINT, 1L)));

        testUnwrap("bigint", "a >= DOUBLE '1.1'", comparison(GREATER_THAN, new Reference(BIGINT, "a"), new Constant(BIGINT, 1L)));

        testUnwrap("smallint", "a >= DOUBLE '1.9'", comparison(GREATER_THAN_OR_EQUAL, new Reference(SMALLINT, "a"), new Constant(SMALLINT, 2L)));

        // below top of range
        testUnwrap("smallint", "a >= DOUBLE '32766'", comparison(GREATER_THAN_OR_EQUAL, new Reference(SMALLINT, "a"), new Constant(SMALLINT, 32766L)));

        // round to top of range
        testUnwrap("smallint", "a >= DOUBLE '32766.9'", comparison(EQUAL, new Reference(SMALLINT, "a"), new Constant(SMALLINT, 32767L)));

        // top of range
        testUnwrap("smallint", "a >= DOUBLE '32767'", comparison(EQUAL, new Reference(SMALLINT, "a"), new Constant(SMALLINT, 32767L)));

        // above range
        testUnwrap("smallint", "a >= DOUBLE '32768.1'", new Logical(AND, ImmutableList.of(new IsNull(new Reference(SMALLINT, "a")), new Constant(BOOLEAN, null))));

        // above bottom of range
        testUnwrap("smallint", "a >= DOUBLE '-32767'", comparison(GREATER_THAN_OR_EQUAL, new Reference(SMALLINT, "a"), new Constant(SMALLINT, -32767L)));

        // round to bottom of range
        testUnwrap("smallint", "a >= DOUBLE '-32767.9'", comparison(NOT_EQUAL, new Reference(SMALLINT, "a"), new Constant(SMALLINT, -32768L)));

        // bottom of range
        testUnwrap("smallint", "a >= DOUBLE '-32768'", new Logical(OR, ImmutableList.of(not(new IsNull(new Reference(SMALLINT, "a"))), new Constant(BOOLEAN, null))));

        // below range
        testUnwrap("smallint", "a >= DOUBLE '-32768.1'", new Logical(OR, ImmutableList.of(not(new IsNull(new Reference(SMALLINT, "a"))), new Constant(BOOLEAN, null))));

        // -2^64 constant
        testUnwrap("bigint", "a >= DOUBLE '-18446744073709551616'", new Logical(OR, ImmutableList.of(not(new IsNull(new Reference(BIGINT, "a"))), new Constant(BOOLEAN, null))));
    }

    @Test
    public void testDistinctFrom()
    {
        // representable
        testUnwrap("smallint", "a IS DISTINCT FROM DOUBLE '1'", not(comparison(IDENTICAL, new Reference(SMALLINT, "a"), new Constant(SMALLINT, 1L))));

        testUnwrap("bigint", "a IS DISTINCT FROM DOUBLE '1'", not(comparison(IDENTICAL, new Reference(BIGINT, "a"), new Constant(BIGINT, 1L))));

        // non-representable
        testRemoveFilter("smallint", "a IS DISTINCT FROM DOUBLE '1.1'");

        testRemoveFilter("smallint", "a IS DISTINCT FROM DOUBLE '1.9'");

        testRemoveFilter("bigint", "a IS DISTINCT FROM DOUBLE '1.9'");

        // below top of range
        testUnwrap("smallint", "a IS DISTINCT FROM DOUBLE '32766'", not(comparison(IDENTICAL, new Reference(SMALLINT, "a"), new Constant(SMALLINT, 32766L))));

        // round to top of range
        testRemoveFilter("smallint", "a IS DISTINCT FROM DOUBLE '32766.9'");

        // top of range
        testUnwrap("smallint", "a IS DISTINCT FROM DOUBLE '32767'", not(comparison(IDENTICAL, new Reference(SMALLINT, "a"), new Constant(SMALLINT, 32767L))));

        // above range
        testRemoveFilter("smallint", "a IS DISTINCT FROM DOUBLE '32768.1'");

        // 2^64 constant
        testRemoveFilter("bigint", "a IS DISTINCT FROM DOUBLE '18446744073709551616'");

        // above bottom of range
        testUnwrap("smallint", "a IS DISTINCT FROM DOUBLE '-32767'", not(comparison(IDENTICAL, new Reference(SMALLINT, "a"), new Constant(SMALLINT, -32767L))));

        // round to bottom of range
        testRemoveFilter("smallint", "a IS DISTINCT FROM DOUBLE '-32767.9'");

        // bottom of range
        testUnwrap("smallint", "a IS DISTINCT FROM DOUBLE '-32768'", not(comparison(IDENTICAL, new Reference(SMALLINT, "a"), new Constant(SMALLINT, -32768L))));

        // below range
        testRemoveFilter("smallint", "a IS DISTINCT FROM DOUBLE '-32768.1'");
    }

    @Test
    public void testNull()
    {
        testUnwrap("smallint", "a = CAST(NULL AS DOUBLE)", new Constant(BOOLEAN, null));

        testUnwrap("bigint", "a = CAST(NULL AS DOUBLE)", new Constant(BOOLEAN, null));

        testUnwrap("smallint", "a <> CAST(NULL AS DOUBLE)", new Constant(BOOLEAN, null));

        testUnwrap("smallint", "a > CAST(NULL AS DOUBLE)", new Constant(BOOLEAN, null));

        testUnwrap("smallint", "a < CAST(NULL AS DOUBLE)", new Constant(BOOLEAN, null));

        testUnwrap("smallint", "a >= CAST(NULL AS DOUBLE)", new Constant(BOOLEAN, null));

        testUnwrap("smallint", "a <= CAST(NULL AS DOUBLE)", new Constant(BOOLEAN, null));

        testUnwrap("smallint", "a IS DISTINCT FROM CAST(NULL AS DOUBLE)", not(new IsNull(new Reference(SMALLINT, "a"))));

        testUnwrap("bigint", "a IS DISTINCT FROM CAST(NULL AS DOUBLE)", not(new IsNull(new Reference(BIGINT, "a"))));
    }

    @Test
    public void testNaN()
    {
        testUnwrap("smallint", "a = nan()", new Logical(AND, ImmutableList.of(new IsNull(new Reference(SMALLINT, "a")), new Constant(BOOLEAN, null))));

        testUnwrap("bigint", "a = nan()", new Logical(AND, ImmutableList.of(new IsNull(new Reference(BIGINT, "a")), new Constant(BOOLEAN, null))));

        testUnwrap("smallint", "a < nan()", new Logical(AND, ImmutableList.of(new IsNull(new Reference(SMALLINT, "a")), new Constant(BOOLEAN, null))));

        testUnwrap("smallint", "a <> nan()", new Logical(OR, ImmutableList.of(not(new IsNull(new Reference(SMALLINT, "a"))), new Constant(BOOLEAN, null))));

        testRemoveFilter("smallint", "a IS DISTINCT FROM nan()");

        testRemoveFilter("bigint", "a IS DISTINCT FROM nan()");

        testUnwrap("real", "a = nan()", new Logical(AND, ImmutableList.of(new IsNull(new Reference(REAL, "a")), new Constant(BOOLEAN, null))));

        testUnwrap("real", "a < nan()", new Logical(AND, ImmutableList.of(new IsNull(new Reference(REAL, "a")), new Constant(BOOLEAN, null))));

        testUnwrap("real", "a <> nan()", new Logical(OR, ImmutableList.of(not(new IsNull(new Reference(REAL, "a"))), new Constant(BOOLEAN, null))));

        testUnwrap("real", "a IS DISTINCT FROM nan()", not(comparison(IDENTICAL, new Reference(REAL, "a"), new Constant(REAL, toReal(Float.NaN)))));
    }

    @Test
    public void smokeTests()
    {
        // smoke tests for various type combinations
        for (String type : asList("SMALLINT", "INTEGER", "BIGINT", "REAL", "DOUBLE")) {
            testUnwrap("tinyint", format("a = %s '1'", type), comparison(EQUAL, new Reference(TINYINT, "a"), new Constant(TINYINT, 1L)));
        }

        for (String type : asList("INTEGER", "BIGINT", "REAL", "DOUBLE")) {
            testUnwrap("smallint", format("a = %s '1'", type), comparison(EQUAL, new Reference(SMALLINT, "a"), new Constant(SMALLINT, 1L)));
        }

        for (String type : asList("BIGINT", "DOUBLE")) {
            testUnwrap("integer", format("a = %s '1'", type), comparison(EQUAL, new Reference(INTEGER, "a"), new Constant(INTEGER, 1L)));
        }

        testUnwrap("real", "a = DOUBLE '1'", comparison(EQUAL, new Reference(REAL, "a"), new Constant(REAL, toReal(1.0f))));
    }

    @Test
    public void testTermOrder()
    {
        // ensure the optimization works when the terms of the comparison are reversed
        // vs the canonical <expr> <op> <literal> form
        assertPlan(
                "SELECT * FROM (VALUES REAL '1') t(a) WHERE DOUBLE '1' = a",
                Session.builder(getPlanTester().getDefaultSession())
                        .setSystemProperty(PUSH_FILTER_INTO_VALUES_MAX_ROW_COUNT, "0")
                        .build(),
                output(
                        filter(
                                comparison(EQUAL, new Reference(REAL, "A"), new Constant(REAL, toReal(1.0f))),
                                values("A"))));
    }

    @Test
    public void testCastDateToTimestampWithTimeZone()
    {
        Session session = getPlanTester().getDefaultSession();

        Session utcSession = withZone(session, TimeZoneKey.UTC_KEY);
        // east of Greenwich
        Session warsawSession = withZone(session, TimeZoneKey.getTimeZoneKey("Europe/Warsaw"));
        // west of Greenwich
        Session losAngelesSession = withZone(session, TimeZoneKey.getTimeZoneKey("America/Los_Angeles"));

        // same zone
        testUnwrap(utcSession, "date", "a > TIMESTAMP '2020-10-26 11:02:18 UTC'", comparison(GREATER_THAN, new Cast(new Reference(DATE, "a"), createTimestampWithTimeZoneType(0)), new Constant(createTimestampWithTimeZoneType(0), DateTimes.parseTimestampWithTimeZone(0, "2020-10-26 11:02:18 UTC"))));
        testUnwrap(warsawSession, "date", "a > TIMESTAMP '2020-10-26 11:02:18 Europe/Warsaw'", comparison(GREATER_THAN, new Cast(new Reference(DATE, "a"), createTimestampWithTimeZoneType(0)), new Constant(createTimestampWithTimeZoneType(0), DateTimes.parseTimestampWithTimeZone(0, "2020-10-26 11:02:18 Europe/Warsaw"))));
        testUnwrap(losAngelesSession, "date", "a > TIMESTAMP '2020-10-26 11:02:18 America/Los_Angeles'", comparison(GREATER_THAN, new Cast(new Reference(DATE, "a"), createTimestampWithTimeZoneType(0)), new Constant(createTimestampWithTimeZoneType(0), DateTimes.parseTimestampWithTimeZone(0, "2020-10-26 11:02:18 America/Los_Angeles"))));

        // different zone
        testUnwrap(warsawSession, "date", "a > TIMESTAMP '2020-10-26 11:02:18 UTC'", comparison(GREATER_THAN, new Cast(new Reference(DATE, "a"), createTimestampWithTimeZoneType(0)), new Constant(createTimestampWithTimeZoneType(0), DateTimes.parseTimestampWithTimeZone(0, "2020-10-26 11:02:18 UTC"))));
        testUnwrap(losAngelesSession, "date", "a > TIMESTAMP '2020-10-26 11:02:18 UTC'", comparison(GREATER_THAN, new Cast(new Reference(DATE, "a"), createTimestampWithTimeZoneType(0)), new Constant(createTimestampWithTimeZoneType(0), DateTimes.parseTimestampWithTimeZone(0, "2020-10-26 11:02:18 UTC"))));

        // maximum precision
        testUnwrap(warsawSession, "date", "a > TIMESTAMP '2020-10-26 11:02:18.123456789321 UTC'", comparison(GREATER_THAN, new Reference(DATE, "a"), new Constant(DATE, (long) DateTimeUtils.parseDate(utf8Slice("2020-10-26")))));
        testUnwrap(losAngelesSession, "date", "a > TIMESTAMP '2020-10-26 11:02:18.123456789321 UTC'", comparison(GREATER_THAN, new Reference(DATE, "a"), new Constant(DATE, (long) DateTimeUtils.parseDate(utf8Slice("2020-10-26")))));

        // DST forward -- Warsaw changed clock 1h forward on 2020-03-29T01:00 UTC (2020-03-29T02:00 local time)
        // Note that in given session input TIMESTAMP values  2020-03-29 02:31 and 2020-03-29 03:31 produce the same value 2020-03-29 01:31 UTC (conversion is not monotonic)
        // last before
        testUnwrap(warsawSession, "date", "a > TIMESTAMP '2020-03-29 00:59:59 UTC'", comparison(GREATER_THAN, new Cast(new Reference(DATE, "a"), createTimestampWithTimeZoneType(0)), new Constant(createTimestampWithTimeZoneType(0), DateTimes.parseTimestampWithTimeZone(0, "2020-03-29 00:59:59 UTC"))));
        testUnwrap(warsawSession, "date", "a > TIMESTAMP '2020-03-29 00:59:59.999 UTC'", comparison(GREATER_THAN, new Cast(new Reference(DATE, "a"), createTimestampWithTimeZoneType(3)), new Constant(createTimestampWithTimeZoneType(3), DateTimes.parseTimestampWithTimeZone(3, "2020-03-29 00:59:59.999 UTC"))));
        testUnwrap(warsawSession, "date", "a > TIMESTAMP '2020-03-29 00:59:59.13 UTC'", comparison(GREATER_THAN, new Cast(new Reference(DATE, "a"), createTimestampWithTimeZoneType(2)), new Constant(createTimestampWithTimeZoneType(2), DateTimes.parseTimestampWithTimeZone(2, "2020-03-29 00:59:59.13 UTC"))));
        testUnwrap(warsawSession, "date", "a > TIMESTAMP '2020-03-29 00:59:59.999999 UTC'", comparison(GREATER_THAN, new Reference(DATE, "a"), new Constant(DATE, (long) DateTimeUtils.parseDate(utf8Slice("2020-03-29")))));
        testUnwrap(warsawSession, "date", "a > TIMESTAMP '2020-03-29 00:59:59.999999999 UTC'", comparison(GREATER_THAN, new Reference(DATE, "a"), new Constant(DATE, (long) DateTimeUtils.parseDate(utf8Slice("2020-03-29")))));
        testUnwrap(warsawSession, "date", "a > TIMESTAMP '2020-03-29 00:59:59.999999999999 UTC'", comparison(GREATER_THAN, new Reference(DATE, "a"), new Constant(DATE, (long) DateTimeUtils.parseDate(utf8Slice("2020-03-29")))));

        // equal
        testUnwrap(utcSession, "date", "a = TIMESTAMP '1981-06-22 00:00:00 UTC'", comparison(EQUAL, new Cast(new Reference(DATE, "a"), createTimestampWithTimeZoneType(0)), new Constant(createTimestampWithTimeZoneType(0), DateTimes.parseTimestampWithTimeZone(0, "1981-06-22 00:00:00 UTC"))));
        testUnwrap(utcSession, "date", "a = TIMESTAMP '1981-06-22 00:00:00.000000 UTC'", comparison(EQUAL, new Reference(DATE, "a"), new Constant(DATE, (long) DateTimeUtils.parseDate(utf8Slice("1981-06-22")))));
        testUnwrap(utcSession, "date", "a = TIMESTAMP '1981-06-22 00:00:00.000000000 UTC'", comparison(EQUAL, new Reference(DATE, "a"), new Constant(DATE, (long) DateTimeUtils.parseDate(utf8Slice("1981-06-22")))));
        testUnwrap(utcSession, "date", "a = TIMESTAMP '1981-06-22 00:00:00.000000000000 UTC'", comparison(EQUAL, new Reference(DATE, "a"), new Constant(DATE, (long) DateTimeUtils.parseDate(utf8Slice("1981-06-22")))));

        // not equal
        testUnwrap(utcSession, "date", "a <> TIMESTAMP '1981-06-22 00:00:00 UTC'", comparison(NOT_EQUAL, new Cast(new Reference(DATE, "a"), createTimestampWithTimeZoneType(0)), new Constant(createTimestampWithTimeZoneType(0), DateTimes.parseTimestampWithTimeZone(0, "1981-06-22 00:00:00 UTC"))));
        testUnwrap(utcSession, "date", "a <> TIMESTAMP '1981-06-22 00:00:00.000000 UTC'", comparison(NOT_EQUAL, new Reference(DATE, "a"), new Constant(DATE, (long) DateTimeUtils.parseDate(utf8Slice("1981-06-22")))));
        testUnwrap(utcSession, "date", "a <> TIMESTAMP '1981-06-22 00:00:00.000000000 UTC'", comparison(NOT_EQUAL, new Reference(DATE, "a"), new Constant(DATE, (long) DateTimeUtils.parseDate(utf8Slice("1981-06-22")))));
        testUnwrap(utcSession, "date", "a <> TIMESTAMP '1981-06-22 00:00:00.000000000000 UTC'", comparison(NOT_EQUAL, new Reference(DATE, "a"), new Constant(DATE, (long) DateTimeUtils.parseDate(utf8Slice("1981-06-22")))));

        // less than
        testUnwrap(utcSession, "date", "a < TIMESTAMP '1981-06-22 00:00:00 UTC'", comparison(LESS_THAN, new Cast(new Reference(DATE, "a"), createTimestampWithTimeZoneType(0)), new Constant(createTimestampWithTimeZoneType(0), DateTimes.parseTimestampWithTimeZone(0, "1981-06-22 00:00:00 UTC"))));
        testUnwrap(utcSession, "date", "a < TIMESTAMP '1981-06-22 00:00:00.000000 UTC'", comparison(LESS_THAN, new Reference(DATE, "a"), new Constant(DATE, (long) DateTimeUtils.parseDate(utf8Slice("1981-06-22")))));
        testUnwrap(utcSession, "date", "a < TIMESTAMP '1981-06-22 00:00:00.000000000 UTC'", comparison(LESS_THAN, new Reference(DATE, "a"), new Constant(DATE, (long) DateTimeUtils.parseDate(utf8Slice("1981-06-22")))));
        testUnwrap(utcSession, "date", "a < TIMESTAMP '1981-06-22 00:00:00.000000000000 UTC'", comparison(LESS_THAN, new Reference(DATE, "a"), new Constant(DATE, (long) DateTimeUtils.parseDate(utf8Slice("1981-06-22")))));

        // less than or equal
        testUnwrap(utcSession, "date", "a <= TIMESTAMP '1981-06-22 00:00:00 UTC'", comparison(LESS_THAN_OR_EQUAL, new Cast(new Reference(DATE, "a"), createTimestampWithTimeZoneType(0)), new Constant(createTimestampWithTimeZoneType(0), DateTimes.parseTimestampWithTimeZone(0, "1981-06-22 00:00:00 UTC"))));
        testUnwrap(utcSession, "date", "a <= TIMESTAMP '1981-06-22 00:00:00.000000 UTC'", comparison(LESS_THAN_OR_EQUAL, new Reference(DATE, "a"), new Constant(DATE, (long) DateTimeUtils.parseDate(utf8Slice("1981-06-22")))));
        testUnwrap(utcSession, "date", "a <= TIMESTAMP '1981-06-22 00:00:00.000000000 UTC'", comparison(LESS_THAN_OR_EQUAL, new Reference(DATE, "a"), new Constant(DATE, (long) DateTimeUtils.parseDate(utf8Slice("1981-06-22")))));
        testUnwrap(utcSession, "date", "a <= TIMESTAMP '1981-06-22 00:00:00.000000000000 UTC'", comparison(LESS_THAN_OR_EQUAL, new Reference(DATE, "a"), new Constant(DATE, (long) DateTimeUtils.parseDate(utf8Slice("1981-06-22")))));

        // greater than
        testUnwrap(utcSession, "date", "a > TIMESTAMP '1981-06-22 00:00:00 UTC'", comparison(GREATER_THAN, new Cast(new Reference(DATE, "a"), createTimestampWithTimeZoneType(0)), new Constant(createTimestampWithTimeZoneType(0), DateTimes.parseTimestampWithTimeZone(0, "1981-06-22 00:00:00 UTC"))));
        testUnwrap(utcSession, "date", "a > TIMESTAMP '1981-06-22 00:00:00.000000 UTC'", comparison(GREATER_THAN, new Reference(DATE, "a"), new Constant(DATE, (long) DateTimeUtils.parseDate(utf8Slice("1981-06-22")))));
        testUnwrap(utcSession, "date", "a > TIMESTAMP '1981-06-22 00:00:00.000000000 UTC'", comparison(GREATER_THAN, new Reference(DATE, "a"), new Constant(DATE, (long) DateTimeUtils.parseDate(utf8Slice("1981-06-22")))));
        testUnwrap(utcSession, "date", "a > TIMESTAMP '1981-06-22 00:00:00.000000000000 UTC'", comparison(GREATER_THAN, new Reference(DATE, "a"), new Constant(DATE, (long) DateTimeUtils.parseDate(utf8Slice("1981-06-22")))));

        // greater than or equal
        testUnwrap(utcSession, "date", "a >= TIMESTAMP '1981-06-22 00:00:00 UTC'", comparison(GREATER_THAN_OR_EQUAL, new Cast(new Reference(DATE, "a"), createTimestampWithTimeZoneType(0)), new Constant(createTimestampWithTimeZoneType(0), DateTimes.parseTimestampWithTimeZone(0, "1981-06-22 00:00:00 UTC"))));
        testUnwrap(utcSession, "date", "a >= TIMESTAMP '1981-06-22 00:00:00.000000 UTC'", comparison(GREATER_THAN_OR_EQUAL, new Reference(DATE, "a"), new Constant(DATE, (long) DateTimeUtils.parseDate(utf8Slice("1981-06-22")))));
        testUnwrap(utcSession, "date", "a >= TIMESTAMP '1981-06-22 00:00:00.000000000 UTC'", comparison(GREATER_THAN_OR_EQUAL, new Reference(DATE, "a"), new Constant(DATE, (long) DateTimeUtils.parseDate(utf8Slice("1981-06-22")))));
        testUnwrap(utcSession, "date", "a >= TIMESTAMP '1981-06-22 00:00:00.000000000000 UTC'", comparison(GREATER_THAN_OR_EQUAL, new Reference(DATE, "a"), new Constant(DATE, (long) DateTimeUtils.parseDate(utf8Slice("1981-06-22")))));

        // is distinct
        testUnwrap(utcSession, "date", "a IS DISTINCT FROM TIMESTAMP '1981-06-22 00:00:00 UTC'", not(comparison(IDENTICAL, new Cast(new Reference(DATE, "a"), createTimestampWithTimeZoneType(0)), new Constant(createTimestampWithTimeZoneType(0), DateTimes.parseTimestampWithTimeZone(0, "1981-06-22 00:00:00 UTC")))));
        testUnwrap(utcSession, "date", "a IS DISTINCT FROM TIMESTAMP '1981-06-22 00:00:00.000000 UTC'", not(comparison(IDENTICAL, new Reference(DATE, "a"), new Constant(DATE, (long) DateTimeUtils.parseDate(utf8Slice("1981-06-22"))))));
        testUnwrap(utcSession, "date", "a IS DISTINCT FROM TIMESTAMP '1981-06-22 00:00:00.000000000 UTC'", not(comparison(IDENTICAL, new Reference(DATE, "a"), new Constant(DATE, (long) DateTimeUtils.parseDate(utf8Slice("1981-06-22"))))));
        testUnwrap(utcSession, "date", "a IS DISTINCT FROM TIMESTAMP '1981-06-22 00:00:00.000000000000 UTC'", not(comparison(IDENTICAL, new Reference(DATE, "a"), new Constant(DATE, (long) DateTimeUtils.parseDate(utf8Slice("1981-06-22"))))));

        // is not distinct
        testUnwrap(utcSession, "date", "a IS NOT DISTINCT FROM TIMESTAMP '1981-06-22 00:00:00 UTC'", comparison(IDENTICAL, new Cast(new Reference(DATE, "a"), createTimestampWithTimeZoneType(0)), new Constant(createTimestampWithTimeZoneType(0), DateTimes.parseTimestampWithTimeZone(0, "1981-06-22 00:00:00 UTC"))));
        testUnwrap(utcSession, "date", "a IS NOT DISTINCT FROM TIMESTAMP '1981-06-22 00:00:00.000000 UTC'", comparison(IDENTICAL, new Reference(DATE, "a"), new Constant(DATE, (long) DateTimeUtils.parseDate(utf8Slice("1981-06-22")))));
        testUnwrap(utcSession, "date", "a IS NOT DISTINCT FROM TIMESTAMP '1981-06-22 00:00:00.000000000 UTC'", comparison(IDENTICAL, new Reference(DATE, "a"), new Constant(DATE, (long) DateTimeUtils.parseDate(utf8Slice("1981-06-22")))));
        testUnwrap(utcSession, "date", "a IS NOT DISTINCT FROM TIMESTAMP '1981-06-22 00:00:00.000000000000 UTC'", comparison(IDENTICAL, new Reference(DATE, "a"), new Constant(DATE, (long) DateTimeUtils.parseDate(utf8Slice("1981-06-22")))));

        // null date literal
        testUnwrap("date", "CAST(a AS TIMESTAMP WITH TIME ZONE) = NULL", new Constant(BOOLEAN, null));
        testUnwrap("date", "CAST(a AS TIMESTAMP WITH TIME ZONE) < NULL", new Constant(BOOLEAN, null));
        testUnwrap("date", "CAST(a AS TIMESTAMP WITH TIME ZONE) <= NULL", new Constant(BOOLEAN, null));
        testUnwrap("date", "CAST(a AS TIMESTAMP WITH TIME ZONE) > NULL", new Constant(BOOLEAN, null));
        testUnwrap("date", "CAST(a AS TIMESTAMP WITH TIME ZONE) >= NULL", new Constant(BOOLEAN, null));
        testUnwrap("date", "CAST(a AS TIMESTAMP WITH TIME ZONE) IS DISTINCT FROM NULL", not(new IsNull(new Cast(new Reference(DATE, "a"), createTimestampWithTimeZoneType(3)))));
        testUnwrap("date", "CAST(a AS TIMESTAMP(6) WITH TIME ZONE) IS DISTINCT FROM NULL", not(new IsNull(new Reference(DATE, "a"))));

        // timestamp with time zone value on the left
        testUnwrap(utcSession, "date", "TIMESTAMP '1981-06-22 00:00:00 UTC' = a", comparison(EQUAL, new Cast(new Reference(DATE, "a"), createTimestampWithTimeZoneType(0)), new Constant(createTimestampWithTimeZoneType(0), DateTimes.parseTimestampWithTimeZone(0, "1981-06-22 00:00:00 UTC"))));
    }

    @Test
    public void testCastTimestampToTimestampWithTimeZone()
    {
        Session session = getPlanTester().getDefaultSession();

        Session utcSession = withZone(session, TimeZoneKey.UTC_KEY);
        // east of Greenwich
        Session warsawSession = withZone(session, TimeZoneKey.getTimeZoneKey("Europe/Warsaw"));
        // west of Greenwich
        Session losAngelesSession = withZone(session, TimeZoneKey.getTimeZoneKey("America/Los_Angeles"));

        // same zone
        testUnwrap(utcSession, "timestamp(0)", "a > TIMESTAMP '2020-10-26 11:02:18 UTC'", comparison(GREATER_THAN, new Cast(new Reference(createTimestampType(0), "a"), createTimestampWithTimeZoneType(0)), new Constant(createTimestampWithTimeZoneType(0), DateTimes.parseTimestampWithTimeZone(0, "2020-10-26 11:02:18 UTC"))));
        testUnwrap(warsawSession, "timestamp(0)", "a > TIMESTAMP '2020-10-26 11:02:18 Europe/Warsaw'", comparison(GREATER_THAN, new Cast(new Reference(createTimestampType(0), "a"), createTimestampWithTimeZoneType(0)), new Constant(createTimestampWithTimeZoneType(0), DateTimes.parseTimestampWithTimeZone(0, "2020-10-26 11:02:18 Europe/Warsaw"))));
        testUnwrap(losAngelesSession, "timestamp(0)", "a > TIMESTAMP '2020-10-26 11:02:18 America/Los_Angeles'", comparison(GREATER_THAN, new Cast(new Reference(createTimestampType(0), "a"), createTimestampWithTimeZoneType(0)), new Constant(createTimestampWithTimeZoneType(0), DateTimes.parseTimestampWithTimeZone(0, "2020-10-26 11:02:18 America/Los_Angeles"))));

        // different zone
        testUnwrap(warsawSession, "timestamp(0)", "a > TIMESTAMP '2020-10-26 11:02:18 UTC'", comparison(GREATER_THAN, new Cast(new Reference(createTimestampType(0), "a"), createTimestampWithTimeZoneType(0)), new Constant(createTimestampWithTimeZoneType(0), DateTimes.parseTimestampWithTimeZone(0, "2020-10-26 11:02:18 UTC"))));
        testUnwrap(losAngelesSession, "timestamp(0)", "a > TIMESTAMP '2020-10-26 11:02:18 UTC'", comparison(GREATER_THAN, new Cast(new Reference(createTimestampType(0), "a"), createTimestampWithTimeZoneType(0)), new Constant(createTimestampWithTimeZoneType(0), DateTimes.parseTimestampWithTimeZone(0, "2020-10-26 11:02:18 UTC"))));

        // short timestamp, short timestamp with time zone being coerced to long timestamp with time zone
        testUnwrap(warsawSession, "timestamp(6)", "a > TIMESTAMP '2020-10-26 11:02:18.12 UTC'", comparison(GREATER_THAN, new Reference(createTimestampType(6), "a"), new Constant(createTimestampType(6), DateTimes.parseTimestamp(6, "2020-10-26 12:02:18.120000"))));
        testUnwrap(losAngelesSession, "timestamp(6)", "a > TIMESTAMP '2020-10-26 11:02:18.12 UTC'", comparison(GREATER_THAN, new Reference(createTimestampType(6), "a"), new Constant(createTimestampType(6), DateTimes.parseTimestamp(6, "2020-10-26 04:02:18.120000"))));

        // long timestamp, short timestamp with time zone being coerced to long timestamp with time zone
        testUnwrap(warsawSession, "timestamp(9)", "a > TIMESTAMP '2020-10-26 11:02:18.12 UTC'", comparison(GREATER_THAN, new Reference(createTimestampType(9), "a"), new Constant(createTimestampType(9), DateTimes.parseTimestamp(9, "2020-10-26 12:02:18.120000000"))));
        testUnwrap(losAngelesSession, "timestamp(9)", "a > TIMESTAMP '2020-10-26 11:02:18.12 UTC'", comparison(GREATER_THAN, new Reference(createTimestampType(9), "a"), new Constant(createTimestampType(9), DateTimes.parseTimestamp(9, "2020-10-26 04:02:18.120000000"))));

        // long timestamp, long timestamp with time zone
        testUnwrap(warsawSession, "timestamp(9)", "a > TIMESTAMP '2020-10-26 11:02:18.123456 UTC'", comparison(GREATER_THAN, new Reference(createTimestampType(9), "a"), new Constant(createTimestampType(9), DateTimes.parseTimestamp(9, "2020-10-26 12:02:18.123456000"))));
        testUnwrap(losAngelesSession, "timestamp(9)", "a > TIMESTAMP '2020-10-26 11:02:18.123456 UTC'", comparison(GREATER_THAN, new Reference(createTimestampType(9), "a"), new Constant(createTimestampType(9), DateTimes.parseTimestamp(9, "2020-10-26 04:02:18.123456000"))));

        // maximum precision
        testUnwrap(warsawSession, "timestamp(12)", "a > TIMESTAMP '2020-10-26 11:02:18.123456789321 UTC'", comparison(GREATER_THAN, new Reference(createTimestampType(12), "a"), new Constant(createTimestampType(12), DateTimes.parseTimestamp(12, "2020-10-26 12:02:18.123456789321"))));
        testUnwrap(losAngelesSession, "timestamp(12)", "a > TIMESTAMP '2020-10-26 11:02:18.123456789321 UTC'", comparison(GREATER_THAN, new Reference(createTimestampType(12), "a"), new Constant(createTimestampType(12), DateTimes.parseTimestamp(12, "2020-10-26 04:02:18.123456789321"))));

        // DST forward -- Warsaw changed clock 1h forward on 2020-03-29T01:00 UTC (2020-03-29T02:00 local time)
        // Note that in given session input TIMESTAMP values  2020-03-29 02:31 and 2020-03-29 03:31 produce the same value 2020-03-29 01:31 UTC (conversion is not monotonic)
        // last before
        testUnwrap(warsawSession, "timestamp(0)", "a > TIMESTAMP '2020-03-29 00:59:59 UTC'", comparison(GREATER_THAN, new Cast(new Reference(createTimestampType(0), "a"), createTimestampWithTimeZoneType(0)), new Constant(createTimestampWithTimeZoneType(0), DateTimes.parseTimestampWithTimeZone(0, "2020-03-29 00:59:59 UTC"))));
        testUnwrap(warsawSession, "timestamp(3)", "a > TIMESTAMP '2020-03-29 00:59:59.999 UTC'", comparison(GREATER_THAN, new Cast(new Reference(createTimestampType(3), "a"), createTimestampWithTimeZoneType(3)), new Constant(createTimestampWithTimeZoneType(3), DateTimes.parseTimestampWithTimeZone(3, "2020-03-29 00:59:59.999 UTC"))));
        testUnwrap(warsawSession, "timestamp(6)", "a > TIMESTAMP '2020-03-29 00:59:59.13 UTC'", comparison(GREATER_THAN, new Reference(createTimestampType(6), "a"), new Constant(createTimestampType(6), DateTimes.parseTimestamp(6, "2020-03-29 01:59:59.130000"))));
        testUnwrap(warsawSession, "timestamp(6)", "a > TIMESTAMP '2020-03-29 00:59:59.999999 UTC'", comparison(GREATER_THAN, new Reference(createTimestampType(6), "a"), new Constant(createTimestampType(6), DateTimes.parseTimestamp(6, "2020-03-29 01:59:59.999999"))));
        testUnwrap(warsawSession, "timestamp(9)", "a > TIMESTAMP '2020-03-29 00:59:59.999999999 UTC'", comparison(GREATER_THAN, new Reference(createTimestampType(9), "a"), new Constant(createTimestampType(9), DateTimes.parseTimestamp(9, "2020-03-29 01:59:59.999999999"))));
        testUnwrap(warsawSession, "timestamp(12)", "a > TIMESTAMP '2020-03-29 00:59:59.999999999999 UTC'", comparison(GREATER_THAN, new Reference(createTimestampType(12), "a"), new Constant(createTimestampType(12), DateTimes.parseTimestamp(12, "2020-03-29 01:59:59.999999999999"))));
        // first after
        testUnwrap(warsawSession, "timestamp(0)", "a > TIMESTAMP '2020-03-29 02:00:00 UTC'", comparison(GREATER_THAN, new Cast(new Reference(createTimestampType(0), "a"), createTimestampWithTimeZoneType(0)), new Constant(createTimestampWithTimeZoneType(0), DateTimes.parseTimestampWithTimeZone(0, "2020-03-29 02:00:00 UTC"))));
        testUnwrap(warsawSession, "timestamp(3)", "a > TIMESTAMP '2020-03-29 02:00:00.000 UTC'", comparison(GREATER_THAN, new Cast(new Reference(createTimestampType(3), "a"), createTimestampWithTimeZoneType(3)), new Constant(createTimestampWithTimeZoneType(3), DateTimes.parseTimestampWithTimeZone(3, "2020-03-29 02:00:00.000 UTC"))));
        testUnwrap(warsawSession, "timestamp(6)", "a > TIMESTAMP '2020-03-29 02:00:00.000000 UTC'", comparison(GREATER_THAN, new Reference(createTimestampType(6), "a"), new Constant(createTimestampType(6), DateTimes.parseTimestamp(6, "2020-03-29 04:00:00.000000"))));
        testUnwrap(warsawSession, "timestamp(9)", "a > TIMESTAMP '2020-03-29 02:00:00.000000000 UTC'", comparison(GREATER_THAN, new Reference(createTimestampType(9), "a"), new Constant(createTimestampType(9), DateTimes.parseTimestamp(9, "2020-03-29 04:00:00.000000000"))));
        testUnwrap(warsawSession, "timestamp(12)", "a > TIMESTAMP '2020-03-29 02:00:00.000000000000 UTC'", comparison(GREATER_THAN, new Reference(createTimestampType(12), "a"), new Constant(createTimestampType(12), DateTimes.parseTimestamp(12, "2020-03-29 04:00:00.000000000000"))));

        // Both occurrences of the repeated local hour have ambiguous reverse boundaries.
        for (int precision : List.of(0, 3, 6, 9, 12)) {
            String fraction = precision == 0 ? "" : "." + "9".repeat(precision);
            String zeros = precision == 0 ? "" : "." + "0".repeat(precision);
            var source = createTimestampType(precision);
            var target = createTimestampWithTimeZoneType(precision);
            for (String time : List.of("00:00:00" + zeros, "00:30:00" + zeros, "00:59:59" + fraction, "01:00:00" + zeros, "01:30:00" + zeros, "01:59:59" + fraction)) {
                String value = "2020-10-25 " + time + " UTC";
                testUnwrap(
                        warsawSession,
                        "timestamp(" + precision + ")",
                        "a > TIMESTAMP '" + value + "'",
                        comparison(GREATER_THAN, new Cast(new Reference(source, "a"), target), new Constant(target, DateTimes.parseTimestampWithTimeZone(precision, value))));
            }
        }

        // first after
        testUnwrap(warsawSession, "timestamp(0)", "a > TIMESTAMP '2020-10-25 02:00:00 UTC'", comparison(GREATER_THAN, new Cast(new Reference(createTimestampType(0), "a"), createTimestampWithTimeZoneType(0)), new Constant(createTimestampWithTimeZoneType(0), DateTimes.parseTimestampWithTimeZone(0, "2020-10-25 02:00:00 UTC"))));
        testUnwrap(warsawSession, "timestamp(3)", "a > TIMESTAMP '2020-10-25 02:00:00.000 UTC'", comparison(GREATER_THAN, new Cast(new Reference(createTimestampType(3), "a"), createTimestampWithTimeZoneType(3)), new Constant(createTimestampWithTimeZoneType(3), DateTimes.parseTimestampWithTimeZone(3, "2020-10-25 02:00:00.000 UTC"))));
        testUnwrap(warsawSession, "timestamp(6)", "a > TIMESTAMP '2020-10-25 02:00:00.000000 UTC'", comparison(GREATER_THAN, new Reference(createTimestampType(6), "a"), new Constant(createTimestampType(6), DateTimes.parseTimestamp(6, "2020-10-25 03:00:00.000000"))));
        testUnwrap(warsawSession, "timestamp(9)", "a > TIMESTAMP '2020-10-25 02:00:00.000000000 UTC'", comparison(GREATER_THAN, new Reference(createTimestampType(9), "a"), new Constant(createTimestampType(9), DateTimes.parseTimestamp(9, "2020-10-25 03:00:00.000000000"))));
        testUnwrap(warsawSession, "timestamp(12)", "a > TIMESTAMP '2020-10-25 02:00:00.000000000000 UTC'", comparison(GREATER_THAN, new Reference(createTimestampType(12), "a"), new Constant(createTimestampType(12), DateTimes.parseTimestamp(12, "2020-10-25 03:00:00.000000000000"))));

        // explicit cast without precision change
        testUnwrap(utcSession, "timestamp(6)", "CAST(a AS timestamp(6) with time zone) > TIMESTAMP '2020-10-26 11:02:18.123456 UTC'", comparison(GREATER_THAN, new Reference(createTimestampType(6), "a"), new Constant(createTimestampType(6), DateTimes.parseTimestamp(6, "2020-10-26 11:02:18.123456"))));
        testUnwrap(utcSession, "timestamp(9)", "CAST(a AS timestamp(9) with time zone) > TIMESTAMP '2020-10-26 11:02:18.123456789 UTC'", comparison(GREATER_THAN, new Reference(createTimestampType(9), "a"), new Constant(createTimestampType(9), DateTimes.parseTimestamp(9, "2020-10-26 11:02:18.123456789"))));

        // explicit cast increasing precision
        testUnwrap(utcSession, "timestamp(3)", "CAST(a AS timestamp(6) with time zone) > TIMESTAMP '2020-10-26 11:02:18.123000 UTC'", comparison(GREATER_THAN, new Reference(createTimestampType(3), "a"), new Constant(createTimestampType(3), DateTimes.parseTimestamp(3, "2020-10-26 11:02:18.123"))));

        // explicit cast reducing precision rounds, so it is not injective and must not be unwrapped
        testUnwrap(utcSession, "timestamp(9)", "CAST(a AS timestamp(6) with time zone) > TIMESTAMP '2020-10-26 11:02:18.123456 UTC'", comparison(GREATER_THAN, new Cast(new Reference(createTimestampType(9), "a"), createTimestampWithTimeZoneType(6)), new Constant(createTimestampWithTimeZoneType(6), DateTimes.parseTimestampWithTimeZone(6, "2020-10-26 11:02:18.123456 UTC"))));
        testUnwrap(utcSession, "timestamp(9)", "CAST(a AS timestamp(6) with time zone) = TIMESTAMP '2020-10-26 11:02:18.123456 UTC'", comparison(EQUAL, new Cast(new Reference(createTimestampType(9), "a"), createTimestampWithTimeZoneType(6)), new Constant(createTimestampWithTimeZoneType(6), DateTimes.parseTimestampWithTimeZone(6, "2020-10-26 11:02:18.123456 UTC"))));
        testUnwrap(utcSession, "timestamp(6)", "CAST(a AS timestamp(3) with time zone) < TIMESTAMP '2020-10-26 11:02:18.123 UTC'", comparison(LESS_THAN, new Cast(new Reference(createTimestampType(6), "a"), createTimestampWithTimeZoneType(3)), new Constant(createTimestampWithTimeZoneType(3), DateTimes.parseTimestampWithTimeZone(3, "2020-10-26 11:02:18.123 UTC"))));
        testUnwrap(utcSession, "timestamp(12)", "CAST(a AS timestamp(0) with time zone) >= TIMESTAMP '2020-10-26 11:02:18 UTC'", comparison(GREATER_THAN_OR_EQUAL, new Cast(new Reference(createTimestampType(12), "a"), createTimestampWithTimeZoneType(0)), new Constant(createTimestampWithTimeZoneType(0), DateTimes.parseTimestampWithTimeZone(0, "2020-10-26 11:02:18 UTC"))));
    }

    @Test
    public void testIntegralFloatingRoundingFibers()
    {
        Reference bigint = new Reference(BIGINT, "a");
        Reference integer = new Reference(INTEGER, "a");
        // Ties round to even, so both adjacent integers at the precision boundary match.
        testUnwrap("bigint", "a = DOUBLE '9007199254740992'", new Logical(AND, ImmutableList.of(
                comparison(GREATER_THAN_OR_EQUAL, bigint, new Constant(BIGINT, 9007199254740992L)),
                comparison(LESS_THAN_OR_EQUAL, bigint, new Constant(BIGINT, 9007199254740993L)))));
        testUnwrap("bigint", "a = DOUBLE '-9007199254740992'", new Logical(AND, ImmutableList.of(
                comparison(GREATER_THAN_OR_EQUAL, bigint, new Constant(BIGINT, -9007199254740993L)),
                comparison(LESS_THAN_OR_EQUAL, bigint, new Constant(BIGINT, -9007199254740992L)))));
        testUnwrap("bigint", "a = DOUBLE '9223372036854775807'", comparison(GREATER_THAN_OR_EQUAL, bigint, new Constant(BIGINT, 9223372036854775296L)));
        testUnwrap("bigint", "a = DOUBLE '-9223372036854775807'", comparison(LESS_THAN, bigint, new Constant(BIGINT, -9223372036854775295L)));

        testUnwrap("bigint", "a = REAL '8388608'", comparison(EQUAL, bigint, new Constant(BIGINT, 8388608L)));
        testUnwrap("bigint", "a = REAL '-8388608'", comparison(EQUAL, bigint, new Constant(BIGINT, -8388608L)));
        testUnwrap("bigint", "a = REAL '9223372036854775807'", comparison(GREATER_THAN_OR_EQUAL, bigint, new Constant(BIGINT, 9223371761976868864L)));
        testUnwrap("bigint", "a = REAL '-9223372036854775807'", comparison(LESS_THAN, bigint, new Constant(BIGINT, -9223371761976868863L)));

        testUnwrap("integer", "a = REAL '8388608'", comparison(EQUAL, integer, new Constant(INTEGER, 8388608L)));
        testUnwrap("integer", "a = REAL '-8388608'", comparison(EQUAL, integer, new Constant(INTEGER, -8388608L)));
        testUnwrap("integer", "a = REAL '2147483647'", comparison(GREATER_THAN_OR_EQUAL, integer, new Constant(INTEGER, 2147483584L)));
        testUnwrap("integer", "a = REAL '-2147483647'", comparison(LESS_THAN, integer, new Constant(INTEGER, -2147483583L)));

        // DECIMAL -> DOUBLE / REAL rounding casts (including precision > 15 and precision > 7)
        testUnwrap("decimal(16)", "a = DOUBLE '1'", comparison(EQUAL, new Reference(createDecimalType(16), "a"), new Constant(createDecimalType(16), 1L)));
        testUnwrap("decimal(18, 2)", "a = DOUBLE '19.99'", comparison(EQUAL, new Reference(createDecimalType(18, 2), "a"), new Constant(createDecimalType(18, 2), 1999L)));
        testUnwrap("decimal(18, 2)", "a = DOUBLE '1.001'", new Logical(AND, ImmutableList.of(new IsNull(new Reference(createDecimalType(18, 2), "a")), new Constant(BOOLEAN, null))));
        testUnwrap("decimal(20, 0)", "a = DOUBLE '9007199254740992'", new Logical(AND, ImmutableList.of(
                comparison(GREATER_THAN_OR_EQUAL, new Reference(createDecimalType(20, 0), "a"), new Constant(createDecimalType(20, 0), Int128.valueOf(1L << 53))),
                comparison(LESS_THAN_OR_EQUAL, new Reference(createDecimalType(20, 0), "a"), new Constant(createDecimalType(20, 0), Int128.valueOf((1L << 53) + 1))))));
        testUnwrap("decimal(8)", "a = REAL '1'", comparison(EQUAL, new Reference(createDecimalType(8), "a"), new Constant(createDecimalType(8), 1L)));
        testUnwrap("decimal(8)", "a = REAL '16777216'", new Logical(AND, ImmutableList.of(
                comparison(GREATER_THAN_OR_EQUAL, new Reference(createDecimalType(8), "a"), new Constant(createDecimalType(8), 1L << 24)),
                comparison(LESS_THAN_OR_EQUAL, new Reference(createDecimalType(8), "a"), new Constant(createDecimalType(8), (1L << 24) + 1)))));

        // DOUBLE -> REAL rounding cast
        double low = ((double) Math.nextDown(1.5f) + 1.5) / 2.0;
        double high = (1.5 + (double) Math.nextUp(1.5f)) / 2.0;
        testUnwrap("double", "CAST(a AS real) = REAL '1.5'", new Logical(AND, ImmutableList.of(
                comparison(GREATER_THAN_OR_EQUAL, new Reference(DOUBLE, "a"), new Constant(DOUBLE, low)),
                comparison(LESS_THAN_OR_EQUAL, new Reference(DOUBLE, "a"), new Constant(DOUBLE, high)))));
    }

    @Test
    public void testNoEffect()
    {
        // no implicit cast between VARCHAR->INTEGER
        testUnwrap("varchar", "CAST(a AS INTEGER) = INTEGER '1'", comparison(EQUAL, new Cast(new Reference(VARCHAR, "a"), INTEGER), new Constant(INTEGER, 1L)));

        // no implicit cast between DOUBLE->INTEGER
        testUnwrap("double", "CAST(a AS INTEGER) = INTEGER '1'", comparison(EQUAL, new Cast(new Reference(DOUBLE, "a"), INTEGER), new Constant(INTEGER, 1L)));
    }

    @Test
    public void testUnwrapCastTimestampAsDate()
    {
        // equal
        testUnwrap("timestamp(3)", "CAST(a AS DATE) = DATE '1981-06-22'", new Logical(AND, ImmutableList.of(comparison(GREATER_THAN_OR_EQUAL, new Reference(createTimestampType(3), "a"), new Constant(createTimestampType(3), DateTimes.parseTimestamp(3, "1981-06-22 00:00:00.000"))), comparison(LESS_THAN, new Reference(createTimestampType(3), "a"), new Constant(createTimestampType(3), DateTimes.parseTimestamp(3, "1981-06-23 00:00:00.000"))))));
        testUnwrap("timestamp(6)", "CAST(a AS DATE) = DATE '1981-06-22'", new Logical(AND, ImmutableList.of(comparison(GREATER_THAN_OR_EQUAL, new Reference(createTimestampType(6), "a"), new Constant(createTimestampType(6), DateTimes.parseTimestamp(6, "1981-06-22 00:00:00.000000"))), comparison(LESS_THAN, new Reference(createTimestampType(6), "a"), new Constant(createTimestampType(6), DateTimes.parseTimestamp(6, "1981-06-23 00:00:00.000000"))))));
        testUnwrap("timestamp(9)", "CAST(a AS DATE) = DATE '1981-06-22'", new Logical(AND, ImmutableList.of(comparison(GREATER_THAN_OR_EQUAL, new Reference(createTimestampType(9), "a"), new Constant(createTimestampType(9), DateTimes.parseTimestamp(9, "1981-06-22 00:00:00.000000000"))), comparison(LESS_THAN, new Reference(createTimestampType(9), "a"), new Constant(createTimestampType(9), DateTimes.parseTimestamp(9, "1981-06-23 00:00:00.000000000"))))));
        testUnwrap("timestamp(12)", "CAST(a AS DATE) = DATE '1981-06-22'", new Logical(AND, ImmutableList.of(comparison(GREATER_THAN_OR_EQUAL, new Reference(createTimestampType(12), "a"), new Constant(createTimestampType(12), DateTimes.parseTimestamp(12, "1981-06-22 00:00:00.000000000000"))), comparison(LESS_THAN, new Reference(createTimestampType(12), "a"), new Constant(createTimestampType(12), DateTimes.parseTimestamp(12, "1981-06-23 00:00:00.000000000000"))))));

        // not equal
        testUnwrap("timestamp(3)", "CAST(a AS DATE) <> DATE '1981-06-22'", new Logical(OR, ImmutableList.of(comparison(LESS_THAN, new Reference(createTimestampType(3), "a"), new Constant(createTimestampType(3), DateTimes.parseTimestamp(3, "1981-06-22 00:00:00.000"))), comparison(GREATER_THAN_OR_EQUAL, new Reference(createTimestampType(3), "a"), new Constant(createTimestampType(3), DateTimes.parseTimestamp(3, "1981-06-23 00:00:00.000"))))));
        testUnwrap("timestamp(6)", "CAST(a AS DATE) <> DATE '1981-06-22'", new Logical(OR, ImmutableList.of(comparison(LESS_THAN, new Reference(createTimestampType(6), "a"), new Constant(createTimestampType(6), DateTimes.parseTimestamp(6, "1981-06-22 00:00:00.000000"))), comparison(GREATER_THAN_OR_EQUAL, new Reference(createTimestampType(6), "a"), new Constant(createTimestampType(6), DateTimes.parseTimestamp(6, "1981-06-23 00:00:00.000000"))))));
        testUnwrap("timestamp(9)", "CAST(a AS DATE) <> DATE '1981-06-22'", new Logical(OR, ImmutableList.of(comparison(LESS_THAN, new Reference(createTimestampType(9), "a"), new Constant(createTimestampType(9), DateTimes.parseTimestamp(9, "1981-06-22 00:00:00.000000000"))), comparison(GREATER_THAN_OR_EQUAL, new Reference(createTimestampType(9), "a"), new Constant(createTimestampType(9), DateTimes.parseTimestamp(9, "1981-06-23 00:00:00.000000000"))))));
        testUnwrap("timestamp(12)", "CAST(a AS DATE) <> DATE '1981-06-22'", new Logical(OR, ImmutableList.of(comparison(LESS_THAN, new Reference(createTimestampType(12), "a"), new Constant(createTimestampType(12), DateTimes.parseTimestamp(12, "1981-06-22 00:00:00.000000000000"))), comparison(GREATER_THAN_OR_EQUAL, new Reference(createTimestampType(12), "a"), new Constant(createTimestampType(12), DateTimes.parseTimestamp(12, "1981-06-23 00:00:00.000000000000"))))));

        // less than
        testUnwrap("timestamp(3)", "CAST(a AS DATE) < DATE '1981-06-22'", comparison(LESS_THAN, new Reference(createTimestampType(3), "a"), new Constant(createTimestampType(3), DateTimes.parseTimestamp(3, "1981-06-22 00:00:00.000"))));
        testUnwrap("timestamp(6)", "CAST(a AS DATE) < DATE '1981-06-22'", comparison(LESS_THAN, new Reference(createTimestampType(6), "a"), new Constant(createTimestampType(6), DateTimes.parseTimestamp(6, "1981-06-22 00:00:00.000000"))));
        testUnwrap("timestamp(9)", "CAST(a AS DATE) < DATE '1981-06-22'", comparison(LESS_THAN, new Reference(createTimestampType(9), "a"), new Constant(createTimestampType(9), DateTimes.parseTimestamp(9, "1981-06-22 00:00:00.000000000"))));
        testUnwrap("timestamp(12)", "CAST(a AS DATE) < DATE '1981-06-22'", comparison(LESS_THAN, new Reference(createTimestampType(12), "a"), new Constant(createTimestampType(12), DateTimes.parseTimestamp(12, "1981-06-22 00:00:00.000000000000"))));

        // less than or equal
        testUnwrap("timestamp(3)", "CAST(a AS DATE) <= DATE '1981-06-22'", comparison(LESS_THAN, new Reference(createTimestampType(3), "a"), new Constant(createTimestampType(3), DateTimes.parseTimestamp(3, "1981-06-23 00:00:00.000"))));
        testUnwrap("timestamp(6)", "CAST(a AS DATE) <= DATE '1981-06-22'", comparison(LESS_THAN, new Reference(createTimestampType(6), "a"), new Constant(createTimestampType(6), DateTimes.parseTimestamp(6, "1981-06-23 00:00:00.000000"))));
        testUnwrap("timestamp(9)", "CAST(a AS DATE) <= DATE '1981-06-22'", comparison(LESS_THAN, new Reference(createTimestampType(9), "a"), new Constant(createTimestampType(9), DateTimes.parseTimestamp(9, "1981-06-23 00:00:00.000000000"))));
        testUnwrap("timestamp(12)", "CAST(a AS DATE) <= DATE '1981-06-22'", comparison(LESS_THAN, new Reference(createTimestampType(12), "a"), new Constant(createTimestampType(12), DateTimes.parseTimestamp(12, "1981-06-23 00:00:00.000000000000"))));

        // greater than
        testUnwrap("timestamp(3)", "CAST(a AS DATE) > DATE '1981-06-22'", comparison(GREATER_THAN_OR_EQUAL, new Reference(createTimestampType(3), "a"), new Constant(createTimestampType(3), DateTimes.parseTimestamp(3, "1981-06-23 00:00:00.000"))));
        testUnwrap("timestamp(6)", "CAST(a AS DATE) > DATE '1981-06-22'", comparison(GREATER_THAN_OR_EQUAL, new Reference(createTimestampType(6), "a"), new Constant(createTimestampType(6), DateTimes.parseTimestamp(6, "1981-06-23 00:00:00.000000"))));
        testUnwrap("timestamp(9)", "CAST(a AS DATE) > DATE '1981-06-22'", comparison(GREATER_THAN_OR_EQUAL, new Reference(createTimestampType(9), "a"), new Constant(createTimestampType(9), DateTimes.parseTimestamp(9, "1981-06-23 00:00:00.000000000"))));
        testUnwrap("timestamp(12)", "CAST(a AS DATE) > DATE '1981-06-22'", comparison(GREATER_THAN_OR_EQUAL, new Reference(createTimestampType(12), "a"), new Constant(createTimestampType(12), DateTimes.parseTimestamp(12, "1981-06-23 00:00:00.000000000000"))));

        // greater than or equal
        testUnwrap("timestamp(3)", "CAST(a AS DATE) >= DATE '1981-06-22'", comparison(GREATER_THAN_OR_EQUAL, new Reference(createTimestampType(3), "a"), new Constant(createTimestampType(3), DateTimes.parseTimestamp(3, "1981-06-22 00:00:00.000"))));
        testUnwrap("timestamp(6)", "CAST(a AS DATE) >= DATE '1981-06-22'", comparison(GREATER_THAN_OR_EQUAL, new Reference(createTimestampType(6), "a"), new Constant(createTimestampType(6), DateTimes.parseTimestamp(6, "1981-06-22 00:00:00.000000"))));
        testUnwrap("timestamp(9)", "CAST(a AS DATE) >= DATE '1981-06-22'", comparison(GREATER_THAN_OR_EQUAL, new Reference(createTimestampType(9), "a"), new Constant(createTimestampType(9), DateTimes.parseTimestamp(9, "1981-06-22 00:00:00.000000000"))));
        testUnwrap("timestamp(12)", "CAST(a AS DATE) >= DATE '1981-06-22'", comparison(GREATER_THAN_OR_EQUAL, new Reference(createTimestampType(12), "a"), new Constant(createTimestampType(12), DateTimes.parseTimestamp(12, "1981-06-22 00:00:00.000000000000"))));

        // is distinct
        testUnwrap("timestamp(3)", "CAST(a AS DATE) IS DISTINCT FROM DATE '1981-06-22'", new Logical(OR, ImmutableList.of(new IsNull(new Reference(createTimestampType(3), "a")), comparison(LESS_THAN, new Reference(createTimestampType(3), "a"), new Constant(createTimestampType(3), DateTimes.parseTimestamp(3, "1981-06-22 00:00:00.000"))), comparison(GREATER_THAN_OR_EQUAL, new Reference(createTimestampType(3), "a"), new Constant(createTimestampType(3), DateTimes.parseTimestamp(3, "1981-06-23 00:00:00.000"))))));
        testUnwrap("timestamp(6)", "CAST(a AS DATE) IS DISTINCT FROM DATE '1981-06-22'", new Logical(OR, ImmutableList.of(new IsNull(new Reference(createTimestampType(6), "a")), comparison(LESS_THAN, new Reference(createTimestampType(6), "a"), new Constant(createTimestampType(6), DateTimes.parseTimestamp(6, "1981-06-22 00:00:00.000000"))), comparison(GREATER_THAN_OR_EQUAL, new Reference(createTimestampType(6), "a"), new Constant(createTimestampType(6), DateTimes.parseTimestamp(6, "1981-06-23 00:00:00.000000"))))));
        testUnwrap("timestamp(9)", "CAST(a AS DATE) IS DISTINCT FROM DATE '1981-06-22'", new Logical(OR, ImmutableList.of(new IsNull(new Reference(createTimestampType(9), "a")), comparison(LESS_THAN, new Reference(createTimestampType(9), "a"), new Constant(createTimestampType(9), DateTimes.parseTimestamp(9, "1981-06-22 00:00:00.000000000"))), comparison(GREATER_THAN_OR_EQUAL, new Reference(createTimestampType(9), "a"), new Constant(createTimestampType(9), DateTimes.parseTimestamp(9, "1981-06-23 00:00:00.000000000"))))));
        testUnwrap("timestamp(12)", "CAST(a AS DATE) IS DISTINCT FROM DATE '1981-06-22'", new Logical(OR, ImmutableList.of(new IsNull(new Reference(createTimestampType(12), "a")), comparison(LESS_THAN, new Reference(createTimestampType(12), "a"), new Constant(createTimestampType(12), DateTimes.parseTimestamp(12, "1981-06-22 00:00:00.000000000000"))), comparison(GREATER_THAN_OR_EQUAL, new Reference(createTimestampType(12), "a"), new Constant(createTimestampType(12), DateTimes.parseTimestamp(12, "1981-06-23 00:00:00.000000000000"))))));

        // is not distinct
        testUnwrap("timestamp(3)", "CAST(a AS DATE) IS NOT DISTINCT FROM DATE '1981-06-22'", new Logical(AND, ImmutableList.of(not(new IsNull(new Reference(createTimestampType(3), "a"))), comparison(GREATER_THAN_OR_EQUAL, new Reference(createTimestampType(3), "a"), new Constant(createTimestampType(3), DateTimes.parseTimestamp(3, "1981-06-22 00:00:00.000"))), comparison(LESS_THAN, new Reference(createTimestampType(3), "a"), new Constant(createTimestampType(3), DateTimes.parseTimestamp(3, "1981-06-23 00:00:00.000"))))));
        testUnwrap("timestamp(6)", "CAST(a AS DATE) IS NOT DISTINCT FROM DATE '1981-06-22'", new Logical(AND, ImmutableList.of(not(new IsNull(new Reference(createTimestampType(6), "a"))), comparison(GREATER_THAN_OR_EQUAL, new Reference(createTimestampType(6), "a"), new Constant(createTimestampType(6), DateTimes.parseTimestamp(6, "1981-06-22 00:00:00.000000"))), comparison(LESS_THAN, new Reference(createTimestampType(6), "a"), new Constant(createTimestampType(6), DateTimes.parseTimestamp(6, "1981-06-23 00:00:00.000000"))))));
        testUnwrap("timestamp(9)", "CAST(a AS DATE) IS NOT DISTINCT FROM DATE '1981-06-22'", new Logical(AND, ImmutableList.of(not(new IsNull(new Reference(createTimestampType(9), "a"))), comparison(GREATER_THAN_OR_EQUAL, new Reference(createTimestampType(9), "a"), new Constant(createTimestampType(9), DateTimes.parseTimestamp(9, "1981-06-22 00:00:00.000000000"))), comparison(LESS_THAN, new Reference(createTimestampType(9), "a"), new Constant(createTimestampType(9), DateTimes.parseTimestamp(9, "1981-06-23 00:00:00.000000000"))))));
        testUnwrap("timestamp(12)", "CAST(a AS DATE) IS NOT DISTINCT FROM DATE '1981-06-22'", new Logical(AND, ImmutableList.of(not(new IsNull(new Reference(createTimestampType(12), "a"))), comparison(GREATER_THAN_OR_EQUAL, new Reference(createTimestampType(12), "a"), new Constant(createTimestampType(12), DateTimes.parseTimestamp(12, "1981-06-22 00:00:00.000000000000"))), comparison(LESS_THAN, new Reference(createTimestampType(12), "a"), new Constant(createTimestampType(12), DateTimes.parseTimestamp(12, "1981-06-23 00:00:00.000000000000"))))));

        // null date literal
        testUnwrap("timestamp(3)", "CAST(a AS DATE) = NULL", new Constant(BOOLEAN, null));
        testUnwrap("timestamp(3)", "CAST(a AS DATE) < NULL", new Constant(BOOLEAN, null));
        testUnwrap("timestamp(3)", "CAST(a AS DATE) <= NULL", new Constant(BOOLEAN, null));
        testUnwrap("timestamp(3)", "CAST(a AS DATE) > NULL", new Constant(BOOLEAN, null));
        testUnwrap("timestamp(3)", "CAST(a AS DATE) >= NULL", new Constant(BOOLEAN, null));
        testUnwrap("timestamp(3)", "CAST(a AS DATE) IS DISTINCT FROM NULL", not(new IsNull(new Reference(createTimestampType(3), "a"))));

        // non-optimized expression on the right
        testUnwrap("timestamp(3)", "CAST(a AS DATE) = DATE '1981-06-22' + INTERVAL '2' DAY", new Logical(AND, ImmutableList.of(comparison(GREATER_THAN_OR_EQUAL, new Reference(createTimestampType(3), "a"), new Constant(createTimestampType(3), DateTimes.parseTimestamp(3, "1981-06-24 00:00:00.000"))), comparison(LESS_THAN, new Reference(createTimestampType(3), "a"), new Constant(createTimestampType(3), DateTimes.parseTimestamp(3, "1981-06-25 00:00:00.000"))))));

        // cast on the right
        testUnwrap("timestamp(3)", "DATE '1981-06-22' = CAST(a AS DATE)", new Logical(AND, ImmutableList.of(comparison(GREATER_THAN_OR_EQUAL, new Reference(createTimestampType(3), "a"), new Constant(createTimestampType(3), DateTimes.parseTimestamp(3, "1981-06-22 00:00:00.000"))), comparison(LESS_THAN, new Reference(createTimestampType(3), "a"), new Constant(createTimestampType(3), DateTimes.parseTimestamp(3, "1981-06-23 00:00:00.000"))))));
    }

    @Test
    public void testUnwrapConvertTimestampToDate()
    {
        // equal
        testUnwrap("timestamp(3)", "date(a) = DATE '1981-06-22'", new Logical(AND, ImmutableList.of(comparison(GREATER_THAN_OR_EQUAL, new Reference(createTimestampType(3), "a"), new Constant(createTimestampType(3), DateTimes.parseTimestamp(3, "1981-06-22 00:00:00.000"))), comparison(LESS_THAN, new Reference(createTimestampType(3), "a"), new Constant(createTimestampType(3), DateTimes.parseTimestamp(3, "1981-06-23 00:00:00.000"))))));
        testUnwrap("timestamp(6)", "date(a) = DATE '1981-06-22'", new Logical(AND, ImmutableList.of(comparison(GREATER_THAN_OR_EQUAL, new Reference(createTimestampType(6), "a"), new Constant(createTimestampType(6), DateTimes.parseTimestamp(6, "1981-06-22 00:00:00.000000"))), comparison(LESS_THAN, new Reference(createTimestampType(6), "a"), new Constant(createTimestampType(6), DateTimes.parseTimestamp(6, "1981-06-23 00:00:00.000000"))))));
        testUnwrap("timestamp(9)", "date(a) = DATE '1981-06-22'", new Logical(AND, ImmutableList.of(comparison(GREATER_THAN_OR_EQUAL, new Reference(createTimestampType(9), "a"), new Constant(createTimestampType(9), DateTimes.parseTimestamp(9, "1981-06-22 00:00:00.000000000"))), comparison(LESS_THAN, new Reference(createTimestampType(9), "a"), new Constant(createTimestampType(9), DateTimes.parseTimestamp(9, "1981-06-23 00:00:00.000000000"))))));
        testUnwrap("timestamp(12)", "date(a) = DATE '1981-06-22'", new Logical(AND, ImmutableList.of(comparison(GREATER_THAN_OR_EQUAL, new Reference(createTimestampType(12), "a"), new Constant(createTimestampType(12), DateTimes.parseTimestamp(12, "1981-06-22 00:00:00.000000000000"))), comparison(LESS_THAN, new Reference(createTimestampType(12), "a"), new Constant(createTimestampType(12), DateTimes.parseTimestamp(12, "1981-06-23 00:00:00.000000000000"))))));

        // not equal
        testUnwrap("timestamp(3)", "date(a) <> DATE '1981-06-22'", new Logical(OR, ImmutableList.of(comparison(LESS_THAN, new Reference(createTimestampType(3), "a"), new Constant(createTimestampType(3), DateTimes.parseTimestamp(3, "1981-06-22 00:00:00.000"))), comparison(GREATER_THAN_OR_EQUAL, new Reference(createTimestampType(3), "a"), new Constant(createTimestampType(3), DateTimes.parseTimestamp(3, "1981-06-23 00:00:00.000"))))));
        testUnwrap("timestamp(6)", "date(a) <> DATE '1981-06-22'", new Logical(OR, ImmutableList.of(comparison(LESS_THAN, new Reference(createTimestampType(6), "a"), new Constant(createTimestampType(6), DateTimes.parseTimestamp(6, "1981-06-22 00:00:00.000000"))), comparison(GREATER_THAN_OR_EQUAL, new Reference(createTimestampType(6), "a"), new Constant(createTimestampType(6), DateTimes.parseTimestamp(6, "1981-06-23 00:00:00.000000"))))));
        testUnwrap("timestamp(9)", "date(a) <> DATE '1981-06-22'", new Logical(OR, ImmutableList.of(comparison(LESS_THAN, new Reference(createTimestampType(9), "a"), new Constant(createTimestampType(9), DateTimes.parseTimestamp(9, "1981-06-22 00:00:00.000000000"))), comparison(GREATER_THAN_OR_EQUAL, new Reference(createTimestampType(9), "a"), new Constant(createTimestampType(9), DateTimes.parseTimestamp(9, "1981-06-23 00:00:00.000000000"))))));
        testUnwrap("timestamp(12)", "date(a) <> DATE '1981-06-22'", new Logical(OR, ImmutableList.of(comparison(LESS_THAN, new Reference(createTimestampType(12), "a"), new Constant(createTimestampType(12), DateTimes.parseTimestamp(12, "1981-06-22 00:00:00.000000000000"))), comparison(GREATER_THAN_OR_EQUAL, new Reference(createTimestampType(12), "a"), new Constant(createTimestampType(12), DateTimes.parseTimestamp(12, "1981-06-23 00:00:00.000000000000"))))));

        // less than
        testUnwrap("timestamp(3)", "date(a) < DATE '1981-06-22'", comparison(LESS_THAN, new Reference(createTimestampType(3), "a"), new Constant(createTimestampType(3), DateTimes.parseTimestamp(3, "1981-06-22 00:00:00.000"))));
        testUnwrap("timestamp(6)", "date(a) < DATE '1981-06-22'", comparison(LESS_THAN, new Reference(createTimestampType(6), "a"), new Constant(createTimestampType(6), DateTimes.parseTimestamp(6, "1981-06-22 00:00:00.000000"))));
        testUnwrap("timestamp(9)", "date(a) < DATE '1981-06-22'", comparison(LESS_THAN, new Reference(createTimestampType(9), "a"), new Constant(createTimestampType(9), DateTimes.parseTimestamp(9, "1981-06-22 00:00:00.000000000"))));
        testUnwrap("timestamp(12)", "date(a) < DATE '1981-06-22'", comparison(LESS_THAN, new Reference(createTimestampType(12), "a"), new Constant(createTimestampType(12), DateTimes.parseTimestamp(12, "1981-06-22 00:00:00.000000000000"))));

        // less than or equal
        testUnwrap("timestamp(3)", "date(a) <= DATE '1981-06-22'", comparison(LESS_THAN, new Reference(createTimestampType(3), "a"), new Constant(createTimestampType(3), DateTimes.parseTimestamp(3, "1981-06-23 00:00:00.000"))));
        testUnwrap("timestamp(6)", "date(a) <= DATE '1981-06-22'", comparison(LESS_THAN, new Reference(createTimestampType(6), "a"), new Constant(createTimestampType(6), DateTimes.parseTimestamp(6, "1981-06-23 00:00:00.000000"))));
        testUnwrap("timestamp(9)", "date(a) <= DATE '1981-06-22'", comparison(LESS_THAN, new Reference(createTimestampType(9), "a"), new Constant(createTimestampType(9), DateTimes.parseTimestamp(9, "1981-06-23 00:00:00.000000000"))));
        testUnwrap("timestamp(12)", "date(a) <= DATE '1981-06-22'", comparison(LESS_THAN, new Reference(createTimestampType(12), "a"), new Constant(createTimestampType(12), DateTimes.parseTimestamp(12, "1981-06-23 00:00:00.000000000000"))));

        // greater than
        testUnwrap("timestamp(3)", "date(a) > DATE '1981-06-22'", comparison(GREATER_THAN_OR_EQUAL, new Reference(createTimestampType(3), "a"), new Constant(createTimestampType(3), DateTimes.parseTimestamp(3, "1981-06-23 00:00:00.000"))));
        testUnwrap("timestamp(6)", "date(a) > DATE '1981-06-22'", comparison(GREATER_THAN_OR_EQUAL, new Reference(createTimestampType(6), "a"), new Constant(createTimestampType(6), DateTimes.parseTimestamp(6, "1981-06-23 00:00:00.000000"))));
        testUnwrap("timestamp(9)", "date(a) > DATE '1981-06-22'", comparison(GREATER_THAN_OR_EQUAL, new Reference(createTimestampType(9), "a"), new Constant(createTimestampType(9), DateTimes.parseTimestamp(9, "1981-06-23 00:00:00.000000000"))));
        testUnwrap("timestamp(12)", "date(a) > DATE '1981-06-22'", comparison(GREATER_THAN_OR_EQUAL, new Reference(createTimestampType(12), "a"), new Constant(createTimestampType(12), DateTimes.parseTimestamp(12, "1981-06-23 00:00:00.000000000000"))));

        // greater than or equal
        testUnwrap("timestamp(3)", "date(a) >= DATE '1981-06-22'", comparison(GREATER_THAN_OR_EQUAL, new Reference(createTimestampType(3), "a"), new Constant(createTimestampType(3), DateTimes.parseTimestamp(3, "1981-06-22 00:00:00.000"))));
        testUnwrap("timestamp(6)", "date(a) >= DATE '1981-06-22'", comparison(GREATER_THAN_OR_EQUAL, new Reference(createTimestampType(6), "a"), new Constant(createTimestampType(6), DateTimes.parseTimestamp(6, "1981-06-22 00:00:00.000000"))));
        testUnwrap("timestamp(9)", "date(a) >= DATE '1981-06-22'", comparison(GREATER_THAN_OR_EQUAL, new Reference(createTimestampType(9), "a"), new Constant(createTimestampType(9), DateTimes.parseTimestamp(9, "1981-06-22 00:00:00.000000000"))));
        testUnwrap("timestamp(12)", "date(a) >= DATE '1981-06-22'", comparison(GREATER_THAN_OR_EQUAL, new Reference(createTimestampType(12), "a"), new Constant(createTimestampType(12), DateTimes.parseTimestamp(12, "1981-06-22 00:00:00.000000000000"))));

        // is distinct
        testUnwrap("timestamp(3)", "date(a) IS DISTINCT FROM DATE '1981-06-22'", new Logical(OR, ImmutableList.of(new IsNull(new Reference(createTimestampType(3), "a")), comparison(LESS_THAN, new Reference(createTimestampType(3), "a"), new Constant(createTimestampType(3), DateTimes.parseTimestamp(3, "1981-06-22 00:00:00.000"))), comparison(GREATER_THAN_OR_EQUAL, new Reference(createTimestampType(3), "a"), new Constant(createTimestampType(3), DateTimes.parseTimestamp(3, "1981-06-23 00:00:00.000"))))));
        testUnwrap("timestamp(6)", "date(a) IS DISTINCT FROM DATE '1981-06-22'", new Logical(OR, ImmutableList.of(new IsNull(new Reference(createTimestampType(6), "a")), comparison(LESS_THAN, new Reference(createTimestampType(6), "a"), new Constant(createTimestampType(6), DateTimes.parseTimestamp(6, "1981-06-22 00:00:00.000000"))), comparison(GREATER_THAN_OR_EQUAL, new Reference(createTimestampType(6), "a"), new Constant(createTimestampType(6), DateTimes.parseTimestamp(6, "1981-06-23 00:00:00.000000"))))));
        testUnwrap("timestamp(9)", "date(a) IS DISTINCT FROM DATE '1981-06-22'", new Logical(OR, ImmutableList.of(new IsNull(new Reference(createTimestampType(9), "a")), comparison(LESS_THAN, new Reference(createTimestampType(9), "a"), new Constant(createTimestampType(9), DateTimes.parseTimestamp(9, "1981-06-22 00:00:00.000000000"))), comparison(GREATER_THAN_OR_EQUAL, new Reference(createTimestampType(9), "a"), new Constant(createTimestampType(9), DateTimes.parseTimestamp(9, "1981-06-23 00:00:00.000000000"))))));
        testUnwrap("timestamp(12)", "date(a) IS DISTINCT FROM DATE '1981-06-22'", new Logical(OR, ImmutableList.of(new IsNull(new Reference(createTimestampType(12), "a")), comparison(LESS_THAN, new Reference(createTimestampType(12), "a"), new Constant(createTimestampType(12), DateTimes.parseTimestamp(12, "1981-06-22 00:00:00.000000000000"))), comparison(GREATER_THAN_OR_EQUAL, new Reference(createTimestampType(12), "a"), new Constant(createTimestampType(12), DateTimes.parseTimestamp(12, "1981-06-23 00:00:00.000000000000"))))));

        // is not distinct
        testUnwrap("timestamp(3)", "date(a) IS NOT DISTINCT FROM DATE '1981-06-22'", new Logical(AND, ImmutableList.of(not(new IsNull(new Reference(createTimestampType(3), "a"))), comparison(GREATER_THAN_OR_EQUAL, new Reference(createTimestampType(3), "a"), new Constant(createTimestampType(3), DateTimes.parseTimestamp(3, "1981-06-22 00:00:00.000"))), comparison(LESS_THAN, new Reference(createTimestampType(3), "a"), new Constant(createTimestampType(3), DateTimes.parseTimestamp(3, "1981-06-23 00:00:00.000"))))));
        testUnwrap("timestamp(6)", "date(a) IS NOT DISTINCT FROM DATE '1981-06-22'", new Logical(AND, ImmutableList.of(not(new IsNull(new Reference(createTimestampType(6), "a"))), comparison(GREATER_THAN_OR_EQUAL, new Reference(createTimestampType(6), "a"), new Constant(createTimestampType(6), DateTimes.parseTimestamp(6, "1981-06-22 00:00:00.000000"))), comparison(LESS_THAN, new Reference(createTimestampType(6), "a"), new Constant(createTimestampType(6), DateTimes.parseTimestamp(6, "1981-06-23 00:00:00.000000"))))));
        testUnwrap("timestamp(9)", "date(a) IS NOT DISTINCT FROM DATE '1981-06-22'", new Logical(AND, ImmutableList.of(not(new IsNull(new Reference(createTimestampType(9), "a"))), comparison(GREATER_THAN_OR_EQUAL, new Reference(createTimestampType(9), "a"), new Constant(createTimestampType(9), DateTimes.parseTimestamp(9, "1981-06-22 00:00:00.000000000"))), comparison(LESS_THAN, new Reference(createTimestampType(9), "a"), new Constant(createTimestampType(9), DateTimes.parseTimestamp(9, "1981-06-23 00:00:00.000000000"))))));
        testUnwrap("timestamp(12)", "date(a) IS NOT DISTINCT FROM DATE '1981-06-22'", new Logical(AND, ImmutableList.of(not(new IsNull(new Reference(createTimestampType(12), "a"))), comparison(GREATER_THAN_OR_EQUAL, new Reference(createTimestampType(12), "a"), new Constant(createTimestampType(12), DateTimes.parseTimestamp(12, "1981-06-22 00:00:00.000000000000"))), comparison(LESS_THAN, new Reference(createTimestampType(12), "a"), new Constant(createTimestampType(12), DateTimes.parseTimestamp(12, "1981-06-23 00:00:00.000000000000"))))));

        // null date literal
        testUnwrap("timestamp(3)", "date(a) = NULL", new Constant(BOOLEAN, null));
        testUnwrap("timestamp(3)", "date(a) < NULL", new Constant(BOOLEAN, null));
        testUnwrap("timestamp(3)", "date(a) <= NULL", new Constant(BOOLEAN, null));
        testUnwrap("timestamp(3)", "date(a) > NULL", new Constant(BOOLEAN, null));
        testUnwrap("timestamp(3)", "date(a) >= NULL", new Constant(BOOLEAN, null));
        testUnwrap("timestamp(3)", "date(a) IS DISTINCT FROM NULL", not(new IsNull(new Reference(createTimestampType(3), "a"))));

        // non-optimized expression on the right
        testUnwrap("timestamp(3)", "date(a) = DATE '1981-06-22' + INTERVAL '2' DAY", new Logical(AND, ImmutableList.of(comparison(GREATER_THAN_OR_EQUAL, new Reference(createTimestampType(3), "a"), new Constant(createTimestampType(3), DateTimes.parseTimestamp(3, "1981-06-24 00:00:00.000"))), comparison(LESS_THAN, new Reference(createTimestampType(3), "a"), new Constant(createTimestampType(3), DateTimes.parseTimestamp(3, "1981-06-25 00:00:00.000"))))));

        // cast on the right
        testUnwrap("timestamp(3)", "DATE '1981-06-22' = date(a)", new Logical(AND, ImmutableList.of(comparison(GREATER_THAN_OR_EQUAL, new Reference(createTimestampType(3), "a"), new Constant(createTimestampType(3), DateTimes.parseTimestamp(3, "1981-06-22 00:00:00.000"))), comparison(LESS_THAN, new Reference(createTimestampType(3), "a"), new Constant(createTimestampType(3), DateTimes.parseTimestamp(3, "1981-06-23 00:00:00.000"))))));
    }

    @Test
    public void testBetween()
    {
        // widening cast: bounds unwrap onto the source type
        testUnwrap("smallint", "a BETWEEN DOUBLE '1' AND DOUBLE '2'", new Logical(AND, ImmutableList.of(comparison(GREATER_THAN_OR_EQUAL, new Reference(SMALLINT, "a"), new Constant(SMALLINT, 1L)), comparison(LESS_THAN_OR_EQUAL, new Reference(SMALLINT, "a"), new Constant(SMALLINT, 2L)))));
        testUnwrap("bigint", "a BETWEEN DOUBLE '1' AND DOUBLE '2'", new Logical(AND, ImmutableList.of(comparison(GREATER_THAN_OR_EQUAL, new Reference(BIGINT, "a"), new Constant(BIGINT, 1L)), comparison(LESS_THAN_OR_EQUAL, new Reference(BIGINT, "a"), new Constant(BIGINT, 2L)))));

        // fractional bounds tighten to their inclusive integer neighbors via getNextValue/getPreviousValue
        // Only 2 matches, so the shared domain renderer produces equality.
        testUnwrap("smallint", "a BETWEEN DOUBLE '1.1' AND DOUBLE '2.9'", comparison(EQUAL, new Reference(SMALLINT, "a"), new Constant(SMALLINT, 2L)));
        // fractional bounds with no integer between them tighten to an empty range: false for a non-null source
        testUnwrap("smallint", "a BETWEEN DOUBLE '1.4' AND DOUBLE '1.6'", new Logical(AND, ImmutableList.of(new IsNull(new Reference(SMALLINT, "a")), new Constant(BOOLEAN, null))));

        // CAST(timestamp AS date) range unwrapped to a raw timestamp range, inclusive on both ends
        // The preimage uses the start of the next day as its exclusive upper bound.
        testUnwrap("timestamp(3)", "CAST(a AS DATE) BETWEEN DATE '1981-06-22' AND DATE '1981-07-23'", new Logical(AND, ImmutableList.of(comparison(GREATER_THAN_OR_EQUAL, new Reference(createTimestampType(3), "a"), new Constant(createTimestampType(3), DateTimes.parseTimestamp(3, "1981-06-22 00:00:00.000"))), comparison(LESS_THAN, new Reference(createTimestampType(3), "a"), new Constant(createTimestampType(3), DateTimes.parseTimestamp(3, "1981-07-24 00:00:00.000"))))));
        testUnwrap("timestamp(6)", "CAST(a AS DATE) BETWEEN DATE '1981-06-22' AND DATE '1981-07-23'", new Logical(AND, ImmutableList.of(comparison(GREATER_THAN_OR_EQUAL, new Reference(createTimestampType(6), "a"), new Constant(createTimestampType(6), DateTimes.parseTimestamp(6, "1981-06-22 00:00:00.000000"))), comparison(LESS_THAN, new Reference(createTimestampType(6), "a"), new Constant(createTimestampType(6), DateTimes.parseTimestamp(6, "1981-07-24 00:00:00.000000"))))));

        // low bound below the source type range always holds and drops out, leaving the upper comparison
        testUnwrap("smallint", "a BETWEEN DOUBLE '-40000' AND DOUBLE '2'", comparison(LESS_THAN_OR_EQUAL, new Reference(SMALLINT, "a"), new Constant(SMALLINT, 2L)));
        // high bound above the source type range always holds and drops out, leaving the lower comparison
        testUnwrap("smallint", "a BETWEEN DOUBLE '1' AND DOUBLE '40000'", comparison(GREATER_THAN_OR_EQUAL, new Reference(SMALLINT, "a"), new Constant(SMALLINT, 1L)));
        // both bounds outside the source type range: always true for a non-null source
        testUnwrap("smallint", "a BETWEEN DOUBLE '-40000' AND DOUBLE '40000'", new Logical(OR, ImmutableList.of(not(new IsNull(new Reference(SMALLINT, "a"))), new Constant(BOOLEAN, null))));
        // low bound above the source type range is never satisfied: false for a non-null source
        testUnwrap("smallint", "a BETWEEN DOUBLE '40000' AND DOUBLE '50000'", new Logical(AND, ImmutableList.of(new IsNull(new Reference(SMALLINT, "a")), new Constant(BOOLEAN, null))));
        // empty range (low above high): false for a non-null source
        testUnwrap("bigint", "a BETWEEN DOUBLE '5' AND DOUBLE '2'", new Logical(AND, ImmutableList.of(new IsNull(new Reference(BIGINT, "a")), new Constant(BOOLEAN, null))));

        // CAST(real AS double) bounds tighten to adjacent reals: a range holding one real becomes an equality
        testUnwrap("real", "a BETWEEN DOUBLE '1.00000001' AND DOUBLE '1.0000002'", comparison(EQUAL, new Reference(REAL, "a"), new Constant(REAL, toReal(Math.nextUp(1.0f)))));
        // without function preimages, the BETWEEN unwrap tightens the bounds to an inclusive pair of reals
        Session legacyUnwrap = Session.builder(getPlanTester().getDefaultSession())
                .setSystemProperty(FUNCTION_PREIMAGES_ENABLED, "false")
                .build();
        testUnwrap(legacyUnwrap, "real", "a BETWEEN DOUBLE '1.1' AND DOUBLE '2.2'", new Logical(AND, ImmutableList.of(
                comparison(GREATER_THAN_OR_EQUAL, new Reference(REAL, "a"), new Constant(REAL, toReal(1.1f))),
                comparison(LESS_THAN_OR_EQUAL, new Reference(REAL, "a"), new Constant(REAL, toReal(Math.nextDown(2.2f)))))));
    }

    @Test
    public void testBetweenDouble()
    {
        // CAST(real AS double) bounds tighten to an inclusive pair of distinct reals,
        // so the two comparisons stay a conjunction: a non-trivial source is bound once via Let, a column stays inline.
        Expression nonTrivial = new Cast(new Call(RANDOM, ImmutableList.of()), REAL);
        Expression unwrappedNonTrivial = unwrapBetweenDouble(nonTrivial);
        List<Let> bindings = letsBinding(unwrappedNonTrivial, nonTrivial);
        assertThat(bindings).hasSize(1);
        assertThat(occurrences(bindings.getFirst().body(), nonTrivial)).isEqualTo(0);
        assertThat(occurrences(unwrappedNonTrivial, nonTrivial)).isEqualTo(1);

        Reference trivial = new Reference(REAL, "a");
        Expression unwrappedTrivial = unwrapBetweenDouble(trivial);
        assertThat(unwrappedTrivial).isNotInstanceOf(Let.class);
        assertThat(occurrences(unwrappedTrivial, trivial)).isGreaterThanOrEqualTo(2);
    }

    private static Expression unwrapBetweenDouble(Expression source)
    {
        SymbolAllocator symbolAllocator = emptySymbolAllocator();
        return UnwrapFunctionInComparison.unwrap(
                FUNCTIONS.getPlannerContext(),
                TEST_SESSION,
                symbolAllocator,
                IrExpressions.between(FUNCTIONS.getMetadata(), getCharVarcharCoercion(TEST_SESSION), symbolAllocator, new Cast(source, DOUBLE), new Constant(DOUBLE, 1.1), new Constant(DOUBLE, 2.2)));
    }

    @Test
    public void testIn()
    {
        // widening cast: the list unwraps onto the source type
        testUnwrap("smallint", "a IN (DOUBLE '1', DOUBLE '3')", new In(new Reference(SMALLINT, "a"), ImmutableList.of(new Constant(SMALLINT, 1L), new Constant(SMALLINT, 3L))));
        testUnwrap("bigint", "a IN (DOUBLE '1', DOUBLE '3')", new In(new Reference(BIGINT, "a"), ImmutableList.of(new Constant(BIGINT, 1L), new Constant(BIGINT, 3L))));

        // an item no source value can match contributes nothing to the disjunction and drops out of the list
        testUnwrap("smallint", "a IN (DOUBLE '1', DOUBLE '2.5', DOUBLE '3')", new In(new Reference(SMALLINT, "a"), ImmutableList.of(new Constant(SMALLINT, 1L), new Constant(SMALLINT, 3L))));
        testUnwrap("smallint", "a IN (DOUBLE '1', DOUBLE '40000')", comparison(EQUAL, new Reference(SMALLINT, "a"), new Constant(SMALLINT, 1L)));
        // no item can match: false for a non-null source
        testUnwrap("smallint", "a IN (DOUBLE '40000', DOUBLE '50000')", new Logical(AND, ImmutableList.of(new IsNull(new Reference(SMALLINT, "a")), new Constant(BOOLEAN, null))));

        // a null item stays in the list, as a null of the source type
        testUnwrap("smallint", "a IN (DOUBLE '1', DOUBLE '3', NULL)", new In(new Reference(SMALLINT, "a"), ImmutableList.of(new Constant(SMALLINT, 1L), new Constant(SMALLINT, 3L), new Constant(SMALLINT, null))));
        // the only item the source could match drops out, leaving the null: the predicate is null for every source value
        testUnwrap("smallint", "a IN (DOUBLE '40000', NULL)", new Constant(BOOLEAN, null));

        // CAST(timestamp AS date) items unwrap to ranges rather than equalities, so the IN becomes a disjunction
        testUnwrap("timestamp(3)", "CAST(a AS DATE) IN (DATE '1981-06-22', DATE '1981-07-23')", new Logical(OR, ImmutableList.of(
                new Logical(AND, ImmutableList.of(
                        comparison(GREATER_THAN_OR_EQUAL, new Reference(createTimestampType(3), "a"), new Constant(createTimestampType(3), DateTimes.parseTimestamp(3, "1981-06-22 00:00:00.000"))),
                        comparison(LESS_THAN, new Reference(createTimestampType(3), "a"), new Constant(createTimestampType(3), DateTimes.parseTimestamp(3, "1981-06-23 00:00:00.000"))))),
                new Logical(AND, ImmutableList.of(
                        comparison(GREATER_THAN_OR_EQUAL, new Reference(createTimestampType(3), "a"), new Constant(createTimestampType(3), DateTimes.parseTimestamp(3, "1981-07-23 00:00:00.000"))),
                        comparison(LESS_THAN, new Reference(createTimestampType(3), "a"), new Constant(createTimestampType(3), DateTimes.parseTimestamp(3, "1981-07-24 00:00:00.000"))))))));

        // narrowing cast is not unwrapped
        testUnwrap("integer", "CAST(a AS smallint) IN (SMALLINT '1', SMALLINT '3')", new In(new Cast(new Reference(INTEGER, "a"), SMALLINT), ImmutableList.of(new Constant(SMALLINT, 1L), new Constant(SMALLINT, 3L))));
    }

    @Test
    public void testInOverNonTrivialSource()
    {
        // A rebuilt IN references the source exactly once, just as the original does, so the cast is unwrapped
        // however expensive or non-deterministic the source is.
        Expression real = new Cast(new Call(RANDOM, ImmutableList.of()), REAL);
        In equalities = new In(new Cast(real, DOUBLE), ImmutableList.of(new Constant(DOUBLE, 1.0), new Constant(DOUBLE, 3.0)));
        assertThat(UnwrapFunctionInComparison.unwrap(FUNCTIONS.getPlannerContext(), TEST_SESSION, emptySymbolAllocator(), equalities))
                .isEqualTo(new In(real, ImmutableList.of(new Constant(REAL, toReal(1.0f)), new Constant(REAL, toReal(3.0f)))));

        // A null item keeps its place in the list, so it does not push the rewrite onto the disjunction path.
        In withNull = new In(new Cast(real, DOUBLE), ImmutableList.of(new Constant(DOUBLE, 1.0), new Constant(DOUBLE, null)));
        assertThat(UnwrapFunctionInComparison.unwrap(FUNCTIONS.getPlannerContext(), TEST_SESSION, emptySymbolAllocator(), withNull))
                .isEqualTo(new In(real, ImmutableList.of(new Constant(REAL, toReal(1.0f)), new Constant(REAL, null))));

        // Items that unwrap to ranges make the result a disjunction, which references the source once per item.
        // Bind a non-deterministic source once so every range tests the same value.
        ResolvedFunction fromUnixtime = FUNCTIONS.resolveFunction("from_unixtime", fromTypes(DOUBLE));
        Expression timestamp = new Cast(new Call(fromUnixtime, ImmutableList.of(new Call(RANDOM, ImmutableList.of()))), createTimestampType(6));
        In ranges = new In(new Cast(timestamp, DATE), ImmutableList.of(date("1981-06-22"), date("1981-07-23")));
        Expression rewrittenRanges = UnwrapFunctionInComparison.unwrap(FUNCTIONS.getPlannerContext(), TEST_SESSION, emptySymbolAllocator(), ranges);
        assertThat(rewrittenRanges).isInstanceOf(Let.class);
        assertThat(occurrences(rewrittenRanges, timestamp)).isEqualTo(1);
    }

    @Test
    public void testInListTooLongToExpand()
    {
        // Items that unwrap to ranges cannot stay an IN list, so the predicate becomes a disjunction with a
        // range per item. A list longer than the common consumer's expansion limit is left alone.
        Cast source = new Cast(new Reference(createTimestampType(3), "a"), DATE);
        List<Expression> dates = IntStream.rangeClosed(1, 11)
                .mapToObj(day -> date("1981-06-%02d".formatted(day * 2 - 1)))
                .collect(toImmutableList());

        In atLimit = new In(source, dates.subList(0, 10));
        assertThat(UnwrapFunctionInComparison.unwrap(FUNCTIONS.getPlannerContext(), TEST_SESSION, emptySymbolAllocator(), atLimit))
                .isInstanceOfSatisfying(Logical.class, disjunction -> {
                    assertThat(disjunction.operator()).isEqualTo(OR);
                    assertThat(disjunction.terms()).hasSize(10);
                });

        In tooLong = new In(source, dates);
        assertThat(UnwrapFunctionInComparison.unwrap(FUNCTIONS.getPlannerContext(), TEST_SESSION, emptySymbolAllocator(), tooLong)).isEqualTo(tooLong);
    }

    private static Expression date(String value)
    {
        return new Constant(DATE, (long) DateTimeUtils.parseDate(utf8Slice(value)));
    }

    private void testRemoveFilter(String inputType, String inputPredicate)
    {
        assertPlan(format("SELECT * FROM (VALUES CAST(NULL AS %s)) t(a) WHERE %s AND rand() = 42", inputType, inputPredicate),
                output(
                        filter(comparison(EQUAL, new Call(RANDOM, ImmutableList.of()), new Constant(DOUBLE, 42.0)),
                                values("a"))));
    }

    @Test
    public void testTimestampToDateBindsNonTrivialOperandOnce()
    {
        // Unwrapping CAST(f(a) AS date) <op> DATE '...' into a range references the operand more than once
        // (twice for EQUAL/NOT_EQUAL, three times for IDENTICAL). A non-trivial operand must be bound via
        // Let so it is evaluated once: this is required for correctness when it is non-deterministic (each
        // occurrence would otherwise evaluate independently, so the range would no longer denote a single
        // value) and avoids re-evaluating an expensive one.

        // A deterministic but non-trivial operand.
        ResolvedFunction dateTrunc = FUNCTIONS.resolveFunction("date_trunc", fromTypes(createVarcharType(4), createTimestampType(6)));
        Expression deterministic = new Call(dateTrunc, ImmutableList.of(
                new Constant(createVarcharType(4), Slices.utf8Slice("hour")),
                new Reference(createTimestampType(6), "a")));

        // A non-deterministic operand of the same timestamp type (this is the case the binding exists for).
        ResolvedFunction fromUnixtime = FUNCTIONS.resolveFunction("from_unixtime", fromTypes(DOUBLE));
        Expression nonDeterministic = new Cast(
                new Call(fromUnixtime, ImmutableList.of(new Call(RANDOM, ImmutableList.of()))),
                createTimestampType(6));

        for (ComparisonOperator operator : asList(EQUAL, NOT_EQUAL, IDENTICAL)) {
            assertBoundOnce(operator, deterministic);
            assertBoundOnce(operator, nonDeterministic);
        }
    }

    private static void assertBoundOnce(ComparisonOperator operator, Expression operand)
    {
        Expression unwrapped = UnwrapFunctionInComparison.unwrap(
                FUNCTIONS.getPlannerContext(),
                TEST_SESSION,
                emptySymbolAllocator(),
                comparison(operator, new Cast(operand, DATE), new Constant(DATE, (long) DateTimeUtils.parseDate(utf8Slice("2021-06-01")))));

        // Exactly one Let binds the operand (wherever the operator places it in the tree; NOT_EQUAL, for
        // instance, wraps the range in a NOT) and the operand is evaluated a single time: it appears only as
        // that bound value, never in the body.
        List<Let> bindings = letsBinding(unwrapped, operand);
        assertThat(bindings).as("operator %s", operator).hasSize(1);
        assertThat(occurrences(bindings.getFirst().body(), operand)).as("operator %s body", operator).isEqualTo(0);
        assertThat(occurrences(unwrapped, operand)).as("operator %s total", operator).isEqualTo(1);
    }

    private static List<Let> letsBinding(Expression tree, Expression operand)
    {
        ImmutableList.Builder<Let> bindings = ImmutableList.builder();
        for (Expression node : Traverser.forTree((SuccessorsFunction<Expression>) Expression::children).depthFirstPreOrder(tree)) {
            if (node instanceof Let let && let.value().equals(operand)) {
                bindings.add(let);
            }
        }
        return bindings.build();
    }

    @Test
    public void testTimestampToDateKeepsTrivialOperandInline()
    {
        // A column reference is cheap and deterministic, so it is duplicated directly rather than bound via
        // Let. Keeping the bare column comparisons preserves range-based pruning.
        Reference operand = new Reference(createTimestampType(6), "a");

        for (ComparisonOperator operator : asList(EQUAL, NOT_EQUAL, IDENTICAL)) {
            Expression unwrapped = UnwrapFunctionInComparison.unwrap(
                    FUNCTIONS.getPlannerContext(),
                    TEST_SESSION,
                    emptySymbolAllocator(),
                    comparison(operator, new Cast(operand, DATE), new Constant(DATE, (long) DateTimeUtils.parseDate(utf8Slice("2021-06-01")))));

            assertThat(unwrapped).as("operator %s", operator).isNotInstanceOf(Let.class);
            // The reference stays inline in each comparison rather than being bound once.
            assertThat(occurrences(unwrapped, operand)).as("operator %s", operator).isGreaterThanOrEqualTo(2);
        }
    }

    @Test
    public void testTimestampToDateExposesNestedCastForPushdown()
    {
        // One pass binds the inner cast. A subsequent pass projects through the binding,
        // exposing the timestamp column for predicate pushdown without duplicating evaluation.
        // The inner cast cannot fail, so the second pass can remove it.
        Expression operand = new Cast(new Reference(createTimestampType(3), "a"), createTimestampType(6));

        for (ComparisonOperator operator : asList(EQUAL, NOT_EQUAL, IDENTICAL)) {
            Expression unwrapped = UnwrapFunctionInComparison.unwrap(
                    FUNCTIONS.getPlannerContext(),
                    TEST_SESSION,
                    emptySymbolAllocator(),
                    comparison(operator, new Cast(operand, DATE), new Constant(DATE, (long) DateTimeUtils.parseDate(utf8Slice("2021-06-01")))));

            assertThat(occurrences(unwrapped, operand)).as("operator %s", operator).isEqualTo(1);
            unwrapped = UnwrapFunctionInComparison.unwrap(FUNCTIONS.getPlannerContext(), TEST_SESSION, emptySymbolAllocator(), unwrapped);
            assertThat(unwrapped).as("operator %s", operator).isNotInstanceOf(Let.class);
            assertThat(occurrences(unwrapped, operand)).as("operator %s", operator).isZero();
        }
    }

    @Test
    public void testPredicatePushDownSimplifiesUnwrappedCase()
    {
        List<PlanOptimizer> optimizers = ImmutableList.of(
                new UnaliasSymbolReferences(),
                new PredicatePushDown(getPlanTester().getPlannerContext(), false, false),
                new IterativeOptimizer(
                        "RemoveRedundantIdentityProjections",
                        getPlanTester().getPlannerContext(),
                        new RuleStatsRecorder(),
                        getPlanTester().getStatsCalculator(),
                        getPlanTester().getCostCalculator(),
                        ImmutableSet.of(new RemoveRedundantIdentityProjections())));

        // PredicatePushDown inlines y = year(orderdate), unwraps y IN (1995, NULL) to a three-valued CASE,
        // and simplifies that CASE directly to a date range before SimplifyFilterPredicate runs.
        assertPlan(
                "SELECT y FROM (SELECT year(orderdate) y FROM orders) WHERE y IN (BIGINT '1995', CAST(NULL AS BIGINT))",
                output(
                        project(
                                filter(
                                        new Logical(AND, ImmutableList.of(
                                                not(new IsNull(new Reference(DATE, "orderdate"))),
                                                comparison(GREATER_THAN_OR_EQUAL, new Reference(DATE, "orderdate"), new Constant(DATE, LocalDate.of(1995, 1, 1).toEpochDay())),
                                                comparison(LESS_THAN, new Reference(DATE, "orderdate"), new Constant(DATE, LocalDate.of(1996, 1, 1).toEpochDay())))),
                                        tableScan("orders", ImmutableMap.of("orderdate", "orderdate"))))),
                optimizers);
    }

    @Test
    public void testTryCast()
    {
        // Narrowing integral TRY_CAST in a filter simplifies directly onto the source column
        assertPlan("SELECT orderkey FROM orders WHERE TRY_CAST(orderkey AS TINYINT) = TINYINT '5'",
                output(
                        filter(
                                comparison(EQUAL, new Reference(BIGINT, "orderkey"), new Constant(BIGINT, 5L)),
                                tableScan("orders", ImmutableMap.of("orderkey", "orderkey")))));

        assertPlan("SELECT orderkey FROM orders WHERE TRY_CAST(orderkey AS TINYINT) > TINYINT '10'",
                output(
                        filter(
                                new Logical(AND, ImmutableList.of(
                                        comparison(GREATER_THAN_OR_EQUAL, new Reference(BIGINT, "orderkey"), new Constant(BIGINT, 11L)),
                                        comparison(LESS_THAN_OR_EQUAL, new Reference(BIGINT, "orderkey"), new Constant(BIGINT, 127L)))),
                                tableScan("orders", ImmutableMap.of("orderkey", "orderkey")))));

        assertPlan("SELECT orderkey FROM orders WHERE TRY_CAST(orderkey AS TINYINT) IS NOT NULL",
                output(
                        filter(
                                new Logical(AND, ImmutableList.of(
                                        comparison(GREATER_THAN_OR_EQUAL, new Reference(BIGINT, "orderkey"), new Constant(BIGINT, -128L)),
                                        comparison(LESS_THAN_OR_EQUAL, new Reference(BIGINT, "orderkey"), new Constant(BIGINT, 127L)))),
                                tableScan("orders", ImmutableMap.of("orderkey", "orderkey")))));

        assertPlan("SELECT orderkey FROM orders WHERE TRY_CAST(orderkey AS TINYINT) IS NULL",
                output(
                        filter(
                                new Logical(OR, ImmutableList.of(
                                        new IsNull(new Reference(BIGINT, "orderkey")),
                                        comparison(LESS_THAN, new Reference(BIGINT, "orderkey"), new Constant(BIGINT, -128L)),
                                        comparison(GREATER_THAN, new Reference(BIGINT, "orderkey"), new Constant(BIGINT, 127L)))),
                                tableScan("orders", ImmutableMap.of("orderkey", "orderkey")))));

        assertPlan("SELECT orderkey FROM orders WHERE NOT (TRY_CAST(orderkey AS TINYINT) > TINYINT '10')",
                output(
                        filter(
                                new Logical(AND, ImmutableList.of(
                                        comparison(GREATER_THAN_OR_EQUAL, new Reference(BIGINT, "orderkey"), new Constant(BIGINT, -128L)),
                                        comparison(LESS_THAN_OR_EQUAL, new Reference(BIGINT, "orderkey"), new Constant(BIGINT, 10L)))),
                                tableScan("orders", ImmutableMap.of("orderkey", "orderkey")))));

        // Negated equality simplifies out of CASE/TRY_CAST into the expected ranges over orderkey
        Plan negatedEqualityPlan = plan("SELECT orderkey FROM orders WHERE NOT (TRY_CAST(orderkey AS TINYINT) = TINYINT '5')");
        FilterNode negatedEqualityFilter = (FilterNode) PlanNodeSearcher.searchFrom(negatedEqualityPlan.getRoot())
                .where(FilterNode.class::isInstance)
                .findOnlyElement();
        assertThat(negatedEqualityFilter.getPredicate().toString()).doesNotContain("$try_cast");
        DomainTranslator.ExtractionResult negatedEqualityExtracted = DomainTranslator.getExtractionResult(
                getPlanTester().getPlannerContext(),
                getPlanTester().getDefaultSession(),
                negatedEqualityFilter.getPredicate());
        assertThat(negatedEqualityExtracted.tupleDomain()).isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(
                negatedEqualityFilter.getOutputSymbols().getFirst(), Domain.create(
                        ValueSet.ofRanges(
                                Range.range(BIGINT, -128L, true, 4L, true),
                                Range.range(BIGINT, 6L, true, 127L, true)),
                        false))));
        assertThat(negatedEqualityExtracted.remainingExpression()).isEqualTo(TRUE);

        // Compound AND and OR predicates over TRY_CAST simplify cleanly onto orderkey
        assertPlan("SELECT orderkey FROM orders WHERE TRY_CAST(orderkey AS TINYINT) > TINYINT '1' AND TRY_CAST(orderkey AS TINYINT) < TINYINT '5'",
                output(
                        filter(
                                new Logical(AND, ImmutableList.of(
                                        comparison(GREATER_THAN_OR_EQUAL, new Reference(BIGINT, "orderkey"), new Constant(BIGINT, 2L)),
                                        comparison(LESS_THAN_OR_EQUAL, new Reference(BIGINT, "orderkey"), new Constant(BIGINT, 4L)))),
                                tableScan("orders", ImmutableMap.of("orderkey", "orderkey")))));

        assertPlan("SELECT orderkey FROM orders WHERE TRY_CAST(orderkey AS TINYINT) = TINYINT '1' OR TRY_CAST(orderkey AS TINYINT) = TINYINT '5'",
                output(
                        filter(
                                new In(new Reference(BIGINT, "orderkey"), ImmutableList.of(new Constant(BIGINT, 1L), new Constant(BIGINT, 5L))),
                                tableScan("orders", ImmutableMap.of("orderkey", "orderkey")))));

        // Filter pushed through a projection of TRY_CAST simplifies onto the source column
        assertPlan("SELECT t FROM (SELECT TRY_CAST(orderkey AS TINYINT) t FROM orders) WHERE t = TINYINT '5'",
                output(
                        project(
                                filter(
                                        comparison(EQUAL, new Reference(BIGINT, "orderkey"), new Constant(BIGINT, 5L)),
                                        tableScan("orders", ImmutableMap.of("orderkey", "orderkey"))))));

        assertPlan("SELECT t FROM (SELECT TRY_CAST(orderkey AS TINYINT) t FROM orders) WHERE t IS NULL",
                output(
                        project(
                                filter(
                                        new Logical(OR, ImmutableList.of(
                                                new IsNull(new Reference(BIGINT, "orderkey")),
                                                comparison(LESS_THAN, new Reference(BIGINT, "orderkey"), new Constant(BIGINT, -128L)),
                                                comparison(GREATER_THAN, new Reference(BIGINT, "orderkey"), new Constant(BIGINT, 127L)))),
                                        tableScan("orders", ImmutableMap.of("orderkey", "orderkey"))))));

        // IS NOT DISTINCT FROM against a non-null constant simplifies to IDENTICAL over the source column
        testUnwrap("bigint", "TRY_CAST(a AS TINYINT) IS NOT DISTINCT FROM TINYINT '5'", comparison(IDENTICAL, new Reference(BIGINT, "a"), new Constant(BIGINT, 5L)));

        // Non-trivial expression in a filter simplifies through Let + Case and inlines the single-use Let binding
        ResolvedFunction addBigint = FUNCTIONS.resolveOperator(OperatorType.ADD, ImmutableList.of(BIGINT, BIGINT));
        assertPlan("SELECT orderkey FROM orders WHERE TRY_CAST(orderkey + custkey AS TINYINT) = TINYINT '5'",
                output(
                        project(
                                filter(
                                        comparison(IDENTICAL, new Call(addBigint, ImmutableList.of(new Reference(BIGINT, "orderkey"), new Reference(BIGINT, "custkey"))), new Constant(BIGINT, 5L)),
                                        tableScan("orders", ImmutableMap.of("orderkey", "orderkey", "custkey", "custkey"))))));
    }

    private static int occurrences(Expression tree, Expression target)
    {
        int count = 0;
        for (Expression node : Traverser.forTree((SuccessorsFunction<Expression>) Expression::children).depthFirstPreOrder(tree)) {
            if (node.equals(target)) {
                count++;
            }
        }
        return count;
    }

    private void testUnwrap(String inputType, String inputPredicate, Expression expectedPredicate)
    {
        testUnwrap(getPlanTester().getDefaultSession(), inputType, inputPredicate, expectedPredicate);
    }

    private void testUnwrap(Session session, String inputType, String inputPredicate, Expression expected)
    {
        Expression antiOptimization = comparison(EQUAL, new Call(RANDOM, ImmutableList.of()), new Constant(DOUBLE, 42.0));
        if (expected instanceof Logical logical && logical.operator() == OR) {
            expected = new Logical(OR, ImmutableList.<Expression>builder()
                    .addAll(logical.terms())
                    .add(antiOptimization)
                    .build());
        }
        else {
            expected = new Logical(OR, ImmutableList.of(expected, antiOptimization));
        }

        assertPlan(format("SELECT * FROM (VALUES CAST(NULL AS %s)) t(a) WHERE (%s) OR rand() = 42", inputType, inputPredicate),
                session,
                output(
                        filter(
                                expected,
                                values("a"))));
    }

    private static Session withZone(Session session, TimeZoneKey timeZoneKey)
    {
        return Session.builder(requireNonNull(session, "session is null"))
                .setTimeZoneKey(requireNonNull(timeZoneKey, "timeZoneKey is null"))
                .build();
    }
}
