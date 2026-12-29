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
package io.trino.sql.gen;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.util.concurrent.UncheckedExecutionException;
import io.trino.metadata.InternalFunctionBundle;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.TestingCatalogFunction;
import io.trino.metadata.TestingCatalogFunction.BindingCountingSession;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.join.JoinFilterFunction;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RowBlock;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.SqlType;
import io.trino.spi.security.ConnectorIdentity;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.FunctionType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.StandardTypes;
import io.trino.sql.gen.JoinFilterFunctionCompiler.JoinFilterFunctionFactory;
import io.trino.sql.ir.Array;
import io.trino.sql.ir.Bind;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Case;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.FieldReference;
import io.trino.sql.ir.Lambda;
import io.trino.sql.ir.Let;
import io.trino.sql.ir.Logical;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.WhenClause;
import io.trino.sql.planner.Symbol;
import io.trino.sql.query.QueryAssertions;
import io.trino.testing.TestingConnectorSession;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.operator.SyntheticAddress.encodeSyntheticAddress;
import static io.trino.spi.StandardErrorCode.QUERY_EXCEEDED_COMPILER_LIMIT;
import static io.trino.spi.function.OperatorType.ADD;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN;
import static io.trino.sql.ir.IrExpressions.call;
import static io.trino.sql.ir.Logical.Operator.AND;
import static io.trino.sql.ir.Logical.Operator.OR;
import static io.trino.sql.ir.TestingIr.comparison;
import static io.trino.testing.TestingConnectorSession.SESSION;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertThatTrinoException;
import static io.trino.type.CharVarcharCoercion.SQL_STANDARD;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

public class TestJoinFilterFunctionCompiler
{
    private static final TestingFunctionResolution FUNCTION_RESOLUTION = new TestingFunctionResolution();
    private static final TestingFunctionResolution TEST_FUNCTIONS = new TestingFunctionResolution(InternalFunctionBundle.builder()
            .scalar(SessionFunction.class)
            .scalar(InstanceFunction.class)
            .scalar(ThrowingFunction.class)
            .build());

    private static final Symbol LEFT = new Symbol(BIGINT, "left_col");
    private static final Symbol RIGHT = new Symbol(BIGINT, "right_col");
    private static final Map<Symbol, Integer> LAYOUT = ImmutableMap.of(LEFT, 0, RIGHT, 1);

    // left.col > right.col
    private static final Expression JOIN_FILTER = comparison(
            GREATER_THAN,
            new Reference(BIGINT, "left_col"),
            new Reference(BIGINT, "right_col"));

    @Test
    public void testMethodTooLargeSurfacesAsTrinoException()
    {
        // a join condition large enough to exceed compiler limits; the compiler must translate
        // that into a TrinoException instead of letting the raw compilation failure propagate
        JoinFilterFunctionCompiler compiler = compiler(FUNCTION_RESOLUTION);
        Expression filter = comparison(GREATER_THAN, hugeSumExpression(), new Reference(BIGINT, "right_col"));

        Throwable thrown = catchThrowable(() -> compiler.compileJoinFilterFunction(filter, LAYOUT, 1, SQL_STANDARD));
        assertThatTrinoException(thrown.getCause())
                .hasErrorCode(QUERY_EXCEEDED_COMPILER_LIMIT);
        assertThat(thrown.getCause()).hasMessage("Failed to execute query; the join condition may be too complex");
    }

    // a balanced tree of 32768 leaves, large enough to exceed compiler limits even with method splitting
    private static Expression hugeSumExpression()
    {
        List<Expression> leaves = new ArrayList<>();
        for (int i = 0; i < 32768; i++) {
            leaves.add(i % 2 == 0 ? new Reference(BIGINT, "left_col") : new Constant(BIGINT, (long) i));
        }
        while (leaves.size() > 1) {
            List<Expression> parents = new ArrayList<>();
            for (int i = 0; i < leaves.size(); i += 2) {
                parents.add(call(FUNCTION_RESOLUTION.resolveOperator(ADD, ImmutableList.of(BIGINT, BIGINT)), leaves.get(i), leaves.get(i + 1)));
            }
            leaves = parents;
        }
        return leaves.getFirst();
    }

    @Test
    public void testCatalogFunctionReadsItsOwnCatalogSessionProperty()
    {
        TestingFunctionResolution functionResolution = TestingCatalogFunction.functionResolution();
        // left.col < multiply(right.col)
        Expression filter = comparison(
                LESS_THAN,
                new Reference(BIGINT, "left_col"),
                new Call(TestingCatalogFunction.MULTIPLY, ImmutableList.of(new Reference(BIGINT, "right_col"))));

        JoinFilterFunctionFactory factory = new JoinFilterFunctionCompiler(
                functionResolution.getPlannerContext().getFunctionManager(),
                functionResolution.getMetadata(),
                functionResolution.getPlannerContext().getTypeManager())
                .compileJoinFilterFunction(
                        filter,
                        ImmutableMap.of(new Symbol(BIGINT, "left_col"), 0, new Symbol(BIGINT, "right_col"), 1),
                        1,
                        SQL_STANDARD);

        Page leftPage = page(5L, 10L);
        Page rightPage = page(3L, 3L);
        BindingCountingSession session = new BindingCountingSession(TestingCatalogFunction.session());
        JoinFilterFunction filterFunction = factory.create(
                session,
                new LongArrayList(new long[] {0, 1}),
                ImmutableList.of(leftPage));

        // 5 < 3 * 3
        assertThat(filterFunction.filter(0, 0, rightPage)).isTrue();
        // 10 < 3 * 3
        assertThat(filterFunction.filter(1, 1, rightPage)).isFalse();
        // the session is bound once for the filter function
        assertThat(session.getBindings()).isEqualTo(1);
    }

    @Test
    public void testCache()
    {
        JoinFilterFunctionCompiler compiler = compiler(FUNCTION_RESOLUTION);

        // First compile: cache miss
        JoinFilterFunctionFactory first = compiler.compileJoinFilterFunction(JOIN_FILTER, LAYOUT, 1, SQL_STANDARD);
        assertThat(compiler.getJoinFilterFunctionFactoryStats().getRequestCount()).isEqualTo(1);
        assertThat(compiler.getJoinFilterFunctionFactoryStats().getLoadCount()).isEqualTo(1);

        // Second compile with same expression and layout: cache hit
        JoinFilterFunctionFactory second = compiler.compileJoinFilterFunction(JOIN_FILTER, LAYOUT, 1, SQL_STANDARD);
        assertThat(second).isSameAs(first);
        assertThat(compiler.getJoinFilterFunctionFactoryStats().getRequestCount()).isEqualTo(2);
        assertThat(compiler.getJoinFilterFunctionFactoryStats().getLoadCount()).isEqualTo(1);

        // Compiled filter produces correct results
        Page leftPage = page(10L, 1L, 5L);
        Page rightPage = page(3L, 3L, 3L);
        JoinFilterFunction filterFunction = first.create(SESSION, addresses(3), List.of(leftPage));
        // left[0]=10 > right[0]=3 → true
        assertThat(filterFunction.filter(0, 0, rightPage)).isTrue();
        // left[1]=1 > right[1]=3 → false
        assertThat(filterFunction.filter(1, 1, rightPage)).isFalse();
        // left[2]=5 > right[2]=3 → true
        assertThat(filterFunction.filter(2, 2, rightPage)).isTrue();
    }

    @Test
    public void testCacheWithDifferentSymbolNames()
    {
        // Different symbol names but same field positions should share a cache entry
        JoinFilterFunctionCompiler compiler = compiler(FUNCTION_RESOLUTION);

        Expression filter1 = comparison(
                GREATER_THAN,
                new Reference(BIGINT, "a"),
                new Reference(BIGINT, "b"));
        Map<Symbol, Integer> layout1 = ImmutableMap.of(
                new Symbol(BIGINT, "a"), 0,
                new Symbol(BIGINT, "b"), 1);

        Expression filter2 = comparison(
                GREATER_THAN,
                new Reference(BIGINT, "x"),
                new Reference(BIGINT, "y"));
        Map<Symbol, Integer> layout2 = ImmutableMap.of(
                new Symbol(BIGINT, "x"), 0,
                new Symbol(BIGINT, "y"), 1);

        JoinFilterFunctionFactory first = compiler.compileJoinFilterFunction(filter1, layout1, 1, SQL_STANDARD);
        JoinFilterFunctionFactory second = compiler.compileJoinFilterFunction(filter2, layout2, 1, SQL_STANDARD);

        // Same positions → cache hit, only one compilation
        assertThat(second).isSameAs(first);
        assertThat(compiler.getJoinFilterFunctionFactoryStats().getRequestCount()).isEqualTo(2);
        assertThat(compiler.getJoinFilterFunctionFactoryStats().getLoadCount()).isEqualTo(1);
    }

    @Test
    public void testCacheWithDifferentPositions()
    {
        // Same symbol names but different field positions should NOT share a cache entry
        JoinFilterFunctionCompiler compiler = compiler(FUNCTION_RESOLUTION);

        Map<Symbol, Integer> layout2 = ImmutableMap.of(
                new Symbol(BIGINT, "left_col"), 1,
                new Symbol(BIGINT, "right_col"), 2);

        JoinFilterFunctionFactory first = compiler.compileJoinFilterFunction(JOIN_FILTER, LAYOUT, 1, SQL_STANDARD);
        JoinFilterFunctionFactory second = compiler.compileJoinFilterFunction(JOIN_FILTER, layout2, 2, SQL_STANDARD);

        // Different positions → cache miss, two compilations
        assertThat(second).isNotSameAs(first);
        assertThat(compiler.getJoinFilterFunctionFactoryStats().getRequestCount()).isEqualTo(2);
        assertThat(compiler.getJoinFilterFunctionFactoryStats().getLoadCount()).isEqualTo(2);
    }

    @Test
    public void testFilterTemplateReuse()
    {
        JoinFilterFunctionCompiler compiler = compiler(FUNCTION_RESOLUTION);

        // same structure with different constants shares one compiled template
        // left[0]=10 > 3 + right[0]=3 → true; 10 > 8 + 3 → false
        assertThat(filterWithThreshold(compiler, LAYOUT, 3)).isTrue();
        assertThat(filterWithThreshold(compiler, LAYOUT, 8)).isFalse();

        // two lookups, one template stored on the first miss and hit by the second
        assertThat(compiler.getJoinFilterTemplateCache().getRequestCount()).isEqualTo(2);
        assertThat(compiler.getJoinFilterTemplateCache().size()).isEqualTo(1);
        assertThat(compiler.getJoinFilterTemplateCache().getHitRate()).isEqualTo(0.5);
    }

    @Test
    public void testNestedFieldReferenceJoinFilter()
    {
        RowType innerType = RowType.anonymous(ImmutableList.of(VARCHAR));
        RowType outerType = RowType.anonymous(ImmutableList.of(innerType));
        Map<Symbol, Integer> layout = ImmutableMap.of(
                new Symbol(outerType, "left_row"), 0,
                new Symbol(outerType, "right_row"), 1);

        Expression filter = comparison(
                EQUAL,
                new FieldReference(new FieldReference(new Reference(outerType, "left_row"), 0), 0),
                new FieldReference(new FieldReference(new Reference(outerType, "right_row"), 0), 0));

        JoinFilterFunctionCompiler compiler = compiler(FUNCTION_RESOLUTION);
        JoinFilterFunctionFactory factory = compiler.compileJoinFilterFunction(filter, layout, 1, SQL_STANDARD);

        // Left: sliced RowBlock [match, other, null inner, null outer]
        RowBlock leftInner = RowBlock.fromNotNullSuppressedFieldBlocks(
                5,
                Optional.of(new long[] {0b00111}),
                new Block[] {createStringsBlock("pad", "match", "other", null, null)});
        RowBlock leftOuter = RowBlock.fromNotNullSuppressedFieldBlocks(
                5,
                Optional.of(new long[] {0b01111}),
                new Block[] {leftInner}).getRegion(1, 4);

        // Right: DictionaryBlock over RowBlock [match, other, null, match]
        RowBlock rightInner = RowBlock.fromNotNullSuppressedFieldBlocks(
                3,
                Optional.of(new long[] {0b101}),
                new Block[] {createStringsBlock("match", null, "other")});
        Block rightOuter = DictionaryBlock.create(
                4,
                RowBlock.fromNotNullSuppressedFieldBlocks(3, Optional.of(new long[] {0b101}), new Block[] {rightInner}),
                new int[] {0, 2, 1, 0});

        LongArrayList addresses = new LongArrayList(new long[] {0, 1, 2, 3});
        JoinFilterFunction filterFunction = factory.create(SESSION, addresses, List.of(new Page(leftOuter)));
        Page rightPage = new Page(rightOuter);

        assertThat(filterFunction.filter(0, 0, rightPage)).isTrue();
        assertThat(filterFunction.filter(1, 1, rightPage)).isTrue();
        assertThat(filterFunction.filter(0, 1, rightPage)).isFalse();
        assertThat(filterFunction.filter(2, 2, rightPage)).isFalse();
        assertThat(filterFunction.filter(3, 3, rightPage)).isFalse();
    }

    @Test
    public void testBuildProbeChannelMappingAndNulls()
    {
        Symbol leftFirst = new Symbol(BIGINT, "left_first");
        Symbol leftSecond = new Symbol(BIGINT, "left_second");
        Symbol rightFirst = new Symbol(BIGINT, "right_first");
        Symbol rightSecond = new Symbol(BIGINT, "right_second");
        Map<Symbol, Integer> layout = ImmutableMap.of(
                leftFirst, 0,
                leftSecond, 1,
                rightFirst, 2,
                rightSecond, 3);
        Expression expression = new Logical(AND, ImmutableList.of(
                comparison(GREATER_THAN, new Reference(BIGINT, leftFirst.name()), new Reference(BIGINT, rightSecond.name())),
                comparison(LESS_THAN, new Reference(BIGINT, leftSecond.name()), new Reference(BIGINT, rightFirst.name()))));
        JoinFilterFunctionFactory factory = compiler(FUNCTION_RESOLUTION).compileJoinFilterFunction(expression, layout, 2, SQL_STANDARD);

        Page leftPage = new Page(page(20L, 2L, null, 20L, 15L).getBlock(0), page(3L, 30L, 1L, 15L, 5L).getBlock(0));
        Page rightPage = new Page(page(10L, 10L, 10L, 10L, 4L).getBlock(0), page(4L, 25L, 4L, 4L, 20L).getBlock(0));
        JoinFilterFunction filter = factory.create(SESSION, addresses(5), List.of(leftPage));

        assertThat(filter.filter(0, 0, rightPage)).isTrue();
        assertThat(filter.filter(1, 1, rightPage)).isFalse();
        assertThat(filter.filter(2, 2, rightPage)).isFalse();
        // First comparison true (20 > 4), second false (15 < 10): fails if second comparison is dropped
        assertThat(filter.filter(3, 3, rightPage)).isFalse();
        // Both false (15 > 20, 5 < 4), but both would be true if right channels were swapped (15 > 4, 5 < 20)
        assertThat(filter.filter(4, 4, rightPage)).isFalse();
    }

    @Test
    public void testCanonicalizationPreservesShadowedLambdaAndLetNames()
    {
        // LET binding named "right_col" and lambda parameters named "right_col"/"left_col" shadow
        // the join layout symbols. Canonicalization must preserve bound names while still
        // canonicalizing unshadowed layout references in the LET value and array element.
        ResolvedFunction anyMatch = FUNCTION_RESOLUTION.resolveFunction(
                "any_match",
                fromTypes(new ArrayType(BIGINT), new FunctionType(ImmutableList.of(BIGINT), BOOLEAN)));
        Expression lambdaPredicate = call(
                anyMatch,
                new Array(BIGINT, ImmutableList.of(new Reference(BIGINT, "left_col"))),
                new Bind(
                        ImmutableList.of(new Reference(BIGINT, "right_col")),
                        new Lambda(
                                ImmutableList.of(new Symbol(BIGINT, "right_col"), new Symbol(BIGINT, "left_col")),
                                comparison(EQUAL, new Reference(BIGINT, "left_col"), new Reference(BIGINT, "right_col")))));
        Expression expression = new Let(
                new Symbol(BIGINT, "right_col"),
                call(
                        FUNCTION_RESOLUTION.resolveOperator(ADD, ImmutableList.of(BIGINT, BIGINT)),
                        new Reference(BIGINT, "right_col"),
                        new Constant(BIGINT, 1L)),
                lambdaPredicate);

        JoinFilterFunctionFactory factory = compiler(FUNCTION_RESOLUTION).compileJoinFilterFunction(expression, LAYOUT, 1, SQL_STANDARD);
        JoinFilterFunction filter = factory.create(SESSION, addresses(2), List.of(page(11L, 10L)));
        Page rightPage = page(10L, 10L);

        // left_col (11) == right_col + 1 (11)
        assertThat(filter.filter(0, 0, rightPage)).isTrue();
        // left_col (10) != right_col + 1 (11)
        assertThat(filter.filter(1, 1, rightPage)).isFalse();
    }

    @Test
    public void testSessionAndCachedInstanceBindings()
    {
        InstanceFunction.CONSTRUCTIONS.set(0);
        ResolvedFunction isUser = TEST_FUNCTIONS.resolveFunction("join_filter_is_user", fromTypes());
        ResolvedFunction instanceEquals = TEST_FUNCTIONS.resolveFunction("join_filter_instance_equals", fromTypes(BIGINT));
        Expression expression = new Logical(AND, ImmutableList.of(
                call(isUser),
                new Case(
                        ImmutableList.of(new WhenClause(
                                new Constant(BOOLEAN, true),
                                call(instanceEquals, new Reference(BIGINT, "left_col")))),
                        new Constant(BOOLEAN, false))));
        JoinFilterFunctionFactory factory = compiler(TEST_FUNCTIONS).compileJoinFilterFunction(expression, LAYOUT, 1, SQL_STANDARD);
        assertThat(InstanceFunction.CONSTRUCTIONS).hasValue(0);

        JoinFilterFunction userFilter = factory.create(SESSION, addresses(1), List.of(page(42L)));
        assertThat(InstanceFunction.CONSTRUCTIONS).hasValue(1);
        assertThat(userFilter.filter(0, 0, page(0L))).isTrue();
        assertThat(userFilter.filter(0, 0, page(0L))).isTrue();
        assertThat(InstanceFunction.CONSTRUCTIONS).hasValue(1);

        ConnectorSession other = TestingConnectorSession.builder().setIdentity(ConnectorIdentity.ofUser("other")).build();
        JoinFilterFunction otherFilter = factory.create(other, addresses(1), List.of(page(42L)));
        assertThat(InstanceFunction.CONSTRUCTIONS).hasValue(2);
        assertThat(otherFilter.filter(0, 0, page(0L))).isFalse();
    }

    @Test
    public void testExceptionIdentity()
    {
        ResolvedFunction throwing = TEST_FUNCTIONS.resolveFunction("join_filter_throw", fromTypes());
        JoinFilterFunctionFactory factory = compiler(TEST_FUNCTIONS).compileJoinFilterFunction(call(throwing), ImmutableMap.of(), 0, SQL_STANDARD);
        JoinFilterFunction filter = factory.create(SESSION, new LongArrayList(new long[] {0}), List.of());

        assertThatThrownBy(() -> filter.filter(0, 0, new Page(1)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("join filter failure");
    }

    @Test
    public void testFailureDoesNotPoisonCache()
    {
        JoinFilterFunctionCompiler compiler = compiler(FUNCTION_RESOLUTION);
        Map<Symbol, Integer> missingRight = ImmutableMap.of(new Symbol(BIGINT, "left_col"), 0);

        assertThatThrownBy(() -> compiler.compileJoinFilterFunction(JOIN_FILTER, missingRight, 1, SQL_STANDARD))
                .isInstanceOf(UncheckedExecutionException.class)
                .hasRootCauseInstanceOf(UnsupportedOperationException.class)
                .hasRootCauseMessage("Reference not found in join layout: right_col");

        JoinFilterFunctionFactory factory = compiler.compileJoinFilterFunction(JOIN_FILTER, LAYOUT, 1, SQL_STANDARD);
        assertThat(factory.create(SESSION, addresses(1), List.of(page(2L))).filter(0, 0, page(1L))).isTrue();
        assertThat(compiler.getJoinFilterFunctionFactoryStats().getRequestCount()).isEqualTo(2);
        assertThat(compiler.getJoinFilterFunctionFactoryStats().getLoadCount()).isEqualTo(2);
    }

    @Test
    public void testWideFilter()
    {
        int size = 512;
        JoinFilterFunctionFactory factory = compiler(FUNCTION_RESOLUTION).compileJoinFilterFunction(wideFilter(size), LAYOUT, 1, SQL_STANDARD);
        JoinFilterFunction filter = factory.create(SESSION, addresses(1), List.of(page((long) size - 1)));
        assertThat(filter.filter(0, 0, page((long) size - 1))).isTrue();
        assertThat(filter.filter(0, 0, page(-1L))).isFalse();
    }

    @Test
    public void testActualJoinConsumer()
    {
        try (QueryAssertions assertions = new QueryAssertions()) {
            assertThat(assertions.query(
                    "SELECT l.a, r.b FROM (VALUES (1, 1), (1, 2), (1, NULL), (2, 1)) l(k, a) JOIN (VALUES (1, 1), (1, 3), (1, NULL), (2, 5)) r(k, b) ON l.k = r.k AND l.a < r.b"))
                    .matches("VALUES (1, 3), (2, 3), (1, 5)");
        }
    }

    private static boolean filterWithThreshold(JoinFilterFunctionCompiler compiler, Map<Symbol, Integer> layout, long threshold)
    {
        // left_col > threshold + right_col
        Expression filter = comparison(
                GREATER_THAN,
                new Reference(BIGINT, "left_col"),
                call(
                        FUNCTION_RESOLUTION.resolveOperator(ADD, ImmutableList.of(BIGINT, BIGINT)),
                        new Constant(BIGINT, threshold),
                        new Reference(BIGINT, "right_col")));
        JoinFilterFunctionFactory factory = compiler.compileJoinFilterFunction(filter, layout, 1, SQL_STANDARD);

        Page leftPage = page(10L);
        Page rightPage = page(3L);
        JoinFilterFunction filterFunction = factory.create(SESSION, addresses(1), List.of(leftPage));
        return filterFunction.filter(0, 0, rightPage);
    }

    private static Expression wideFilter(int terms)
    {
        List<Expression> disjuncts = new ArrayList<>(terms);
        for (int value = 0; value < terms; value++) {
            disjuncts.add(new Logical(AND, ImmutableList.of(
                    comparison(EQUAL, new Reference(BIGINT, LEFT.name()), new Constant(BIGINT, (long) value)),
                    comparison(EQUAL, new Reference(BIGINT, RIGHT.name()), new Constant(BIGINT, (long) value)))));
        }
        return new Logical(OR, disjuncts);
    }

    private static Page page(Long... values)
    {
        BlockBuilder builder = BIGINT.createFixedSizeBlockBuilder(values.length);
        for (Long value : values) {
            if (value == null) {
                builder.appendNull();
            }
            else {
                BIGINT.writeLong(builder, value);
            }
        }
        return new Page(builder.build());
    }

    private static LongArrayList addresses(int positions)
    {
        LongArrayList addresses = new LongArrayList(positions);
        for (int position = 0; position < positions; position++) {
            addresses.add(encodeSyntheticAddress(0, position));
        }
        return addresses;
    }

    private static JoinFilterFunctionCompiler compiler(TestingFunctionResolution functions)
    {
        return new JoinFilterFunctionCompiler(
                functions.getPlannerContext().getFunctionManager(),
                functions.getMetadata(),
                functions.getPlannerContext().getTypeManager());
    }

    @ScalarFunction("join_filter_is_user")
    public static final class SessionFunction
    {
        private SessionFunction() {}

        @SqlType(StandardTypes.BOOLEAN)
        public static boolean isUser(ConnectorSession session)
        {
            return session.getUser().equals("user");
        }
    }

    @ScalarFunction("join_filter_instance_equals")
    public static final class InstanceFunction
    {
        private static final AtomicInteger CONSTRUCTIONS = new AtomicInteger();

        public InstanceFunction()
        {
            CONSTRUCTIONS.incrementAndGet();
        }

        @SqlType(StandardTypes.BOOLEAN)
        public boolean instanceEquals(@SqlType(StandardTypes.BIGINT) long value)
        {
            return value == 42;
        }
    }

    @ScalarFunction("join_filter_throw")
    public static final class ThrowingFunction
    {
        private ThrowingFunction() {}

        @SqlType(StandardTypes.BOOLEAN)
        public static boolean fail()
        {
            throw new IllegalStateException("join filter failure");
        }
    }
}
