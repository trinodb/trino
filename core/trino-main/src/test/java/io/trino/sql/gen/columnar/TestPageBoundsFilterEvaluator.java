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
import com.google.common.collect.ImmutableMap;
import io.trino.connector.TestingColumnHandle;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.TestingSourcePage;
import io.trino.operator.project.SelectedPositions;
import io.trino.spi.block.Block;
import io.trino.spi.block.RowBlock;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.TrinoNumber;
import io.trino.spi.type.TrinoNumber.NotANumber;
import io.trino.spi.type.Type;
import io.trino.sql.gen.columnar.PageBoundsFilterEvaluator.SymbolDomain;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.type.CharVarcharCoercion;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.IntStream;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.block.BlockAssertions.createLongRepeatBlock;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.operator.project.SelectedPositions.positionsList;
import static io.trino.operator.project.SelectedPositions.positionsRange;
import static io.trino.spi.predicate.Domain.multipleValues;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.NumberType.NUMBER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.gen.columnar.FilterEvaluator.createColumnarFilterEvaluator;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN_OR_EQUAL;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN_OR_EQUAL;
import static io.trino.sql.ir.ComparisonOperator.NOT_EQUAL;
import static io.trino.sql.ir.IrExpressions.constantNull;
import static io.trino.sql.ir.IrUtils.and;
import static io.trino.sql.ir.IrUtils.or;
import static io.trino.sql.ir.TestingIr.comparison;
import static io.trino.testing.TestingConnectorSession.SESSION;
import static io.trino.util.DynamicFiltersTestUtil.createDynamicFilterEvaluator;
import static java.lang.Float.floatToRawIntBits;
import static org.assertj.core.api.Assertions.assertThat;

public class TestPageBoundsFilterEvaluator
{
    private static final CharVarcharCoercion CHAR_VARCHAR_COERCION = getCharVarcharCoercion(TEST_SESSION);
    private static final ColumnarFilterCompiler COMPILER = new TestingFunctionResolution().getColumnarFilterCompiler();

    private static final Reference A = new Reference(BIGINT, "a");
    private static final Reference B = new Reference(BIGINT, "b");
    private static final Symbol A_SYMBOL = Symbol.from(A);
    private static final int A_CHANNEL = 0;
    private static final int B_CHANNEL = 1;
    private static final Map<Symbol, Integer> LAYOUT = ImmutableMap.of(A_SYMBOL, A_CHANNEL, Symbol.from(B), B_CHANNEL);
    private static final int POSITIONS = 10;

    @Test
    public void testExtractDomain()
    {
        assertThat(PageBoundsFilterEvaluator.extractDomain(comparison(LESS_THAN, A, new Constant(BIGINT, 5L))))
                .isEqualTo(new SymbolDomain(A_SYMBOL, notNull(Range.lessThan(BIGINT, 5L))));
        assertThat(PageBoundsFilterEvaluator.extractDomain(comparison(LESS_THAN_OR_EQUAL, A, new Constant(BIGINT, 5L))))
                .isEqualTo(new SymbolDomain(A_SYMBOL, notNull(Range.lessThanOrEqual(BIGINT, 5L))));
        assertThat(PageBoundsFilterEvaluator.extractDomain(comparison(GREATER_THAN, A, new Constant(BIGINT, 5L))))
                .isEqualTo(new SymbolDomain(A_SYMBOL, notNull(Range.greaterThan(BIGINT, 5L))));
        assertThat(PageBoundsFilterEvaluator.extractDomain(comparison(GREATER_THAN_OR_EQUAL, A, new Constant(BIGINT, 5L))))
                .isEqualTo(new SymbolDomain(A_SYMBOL, notNull(Range.greaterThanOrEqual(BIGINT, 5L))));
        assertThat(PageBoundsFilterEvaluator.extractDomain(comparison(EQUAL, A, new Constant(BIGINT, 5L))))
                .isEqualTo(new SymbolDomain(A_SYMBOL, notNull(Range.equal(BIGINT, 5L))));
        Reference text = new Reference(VARCHAR, "text");
        assertThat(PageBoundsFilterEvaluator.extractDomain(comparison(LESS_THAN, text, new Constant(VARCHAR, utf8Slice("m")))))
                .isEqualTo(new SymbolDomain(Symbol.from(text), notNull(Range.lessThan(VARCHAR, utf8Slice("m")))));

        // a conjunction over one column is the intersection of its terms
        assertThat(PageBoundsFilterEvaluator.extractDomain(and(
                comparison(GREATER_THAN_OR_EQUAL, A, new Constant(BIGINT, 2L)),
                comparison(LESS_THAN, A, new Constant(BIGINT, 5L)))))
                .isEqualTo(new SymbolDomain(A_SYMBOL, notNull(Range.range(BIGINT, 2L, true, 5L, false))));
        assertThat(PageBoundsFilterEvaluator.extractDomain(and(
                comparison(GREATER_THAN, A, new Constant(BIGINT, 5L)),
                comparison(LESS_THAN, A, new Constant(BIGINT, 2L)))))
                .isEqualTo(new SymbolDomain(A_SYMBOL, Domain.none(BIGINT)));
    }

    @Test
    public void testNoDomain()
    {
        assertThat(PageBoundsFilterEvaluator.extractDomain(comparison(NOT_EQUAL, A, new Constant(BIGINT, 5L)))).isNull();
        assertThat(PageBoundsFilterEvaluator.extractDomain(comparison(LESS_THAN, A, B))).isNull();
        assertThat(PageBoundsFilterEvaluator.extractDomain(comparison(LESS_THAN, A, constantNull(BIGINT)))).isNull();
        assertThat(PageBoundsFilterEvaluator.extractDomain(and(
                comparison(LESS_THAN, A, new Constant(BIGINT, 5L)),
                comparison(LESS_THAN, B, new Constant(BIGINT, 5L))))).isNull();

        // types with NaN do not follow the ordering of a domain range
        assertThat(PageBoundsFilterEvaluator.extractDomain(comparison(LESS_THAN, new Reference(DOUBLE, "d"), new Constant(DOUBLE, 5.0)))).isNull();
        assertThat(PageBoundsFilterEvaluator.extractDomain(comparison(LESS_THAN, new Reference(REAL, "r"), new Constant(REAL, (long) floatToRawIntBits(5.0f))))).isNull();
        Reference number = new Reference(NUMBER, "n");
        Expression numberNanComparison = comparison(LESS_THAN, number, new Constant(NUMBER, TrinoNumber.from(new NotANumber())));
        assertThat(PageBoundsFilterEvaluator.extractDomain(numberNanComparison)).isNull();
        FilterEvaluator numberNanEvaluator = createColumnarFilterEvaluator(
                CHAR_VARCHAR_COERCION,
                numberNanComparison,
                ImmutableMap.of(Symbol.from(number), 0),
                COMPILER,
                true,
                false)
                .orElseThrow()
                .get();
        assertThat(numberNanEvaluator).isNotInstanceOf(PageBoundsFilterEvaluator.class);

        // structural types treat nested nulls differently from domain ranges
        ArrayType arrayType = new ArrayType(BIGINT);
        assertThat(PageBoundsFilterEvaluator.extractDomain(comparison(LESS_THAN, new Reference(arrayType, "arr"), new Constant(arrayType, createLongsBlock(1L))))).isNull();
        RowType rowType = RowType.anonymousRow(BIGINT);
        assertThat(PageBoundsFilterEvaluator.extractDomain(comparison(
                LESS_THAN,
                new Reference(rowType, "row"),
                new Constant(rowType, RowBlock.fromFieldBlocks(1, new Block[] {createLongsBlock(1L)}).getRow(0))))).isNull();
    }

    @Test
    public void testComparison()
    {
        FilterEvaluator evaluator = createEvaluator(comparison(LESS_THAN, A, new Constant(BIGINT, 5L)));
        assertThat(evaluator).isInstanceOf(PageBoundsFilterEvaluator.class);

        assertEvaluated(evaluator, page(createLongSequenceBlock(0, POSITIONS), ImmutableMap.of()), 5);
        assertSelectsAll(evaluator, page(createLongRepeatBlock(2, POSITIONS), ImmutableMap.of(A_CHANNEL, bounds(BIGINT, 0, 4, false))));
        assertSelectsNone(evaluator, page(createLongRepeatBlock(7, POSITIONS), ImmutableMap.of(A_CHANNEL, bounds(BIGINT, 5, 9, false))));
        assertSelectsNone(evaluator, page(allNullsBlock(), ImmutableMap.of(A_CHANNEL, Domain.onlyNull(BIGINT))));

        // bounds that reach across the constant decide nothing
        assertEvaluated(evaluator, page(createLongSequenceBlock(0, POSITIONS), ImmutableMap.of(A_CHANNEL, bounds(BIGINT, 0, 9, false))), 5);
        // a null would not pass the comparison
        Block nullableInside = createLongsBlock(0L, null, 2L, 3L, null, 1L, 4L, 2L, null, 0L);
        assertEvaluated(evaluator, page(nullableInside, ImmutableMap.of(A_CHANNEL, bounds(BIGINT, 0, 4, true))), 7);
        // bounds of another column, and bounds of another type
        assertEvaluated(evaluator, page(createLongSequenceBlock(0, POSITIONS), createLongRepeatBlock(2, POSITIONS), ImmutableMap.of(B_CHANNEL, bounds(BIGINT, 0, 4, false))), 5);
        assertEvaluated(evaluator, page(createLongSequenceBlock(0, POSITIONS), ImmutableMap.of(A_CHANNEL, bounds(INTEGER, 0, 4, false))), 5);

        // empty active positions return immediately without looking up bounds or loading
        SourcePage failOnBoundsPage = new TestingSourcePage(POSITIONS, createLongSequenceBlock(0, POSITIONS), createLongSequenceBlock(0, POSITIONS))
        {
            @Override
            public Optional<Domain> getValueBounds(int channel)
            {
                throw new AssertionError("getValueBounds should not be called for empty activePositions");
            }
        };
        assertThat(evaluator.evaluate(SESSION, positionsRange(0, 0), failOnBoundsPage).selectedPositions().isEmpty()).isTrue();
        FilterEvaluator conjunction = createEvaluator(and(
                comparison(LESS_THAN, A, new Constant(BIGINT, 5L)),
                comparison(GREATER_THAN_OR_EQUAL, B, new Constant(BIGINT, 8L))));
        assertThat(conjunction.evaluate(SESSION, positionsRange(0, 0), failOnBoundsPage).selectedPositions().isEmpty()).isTrue();
    }

    @Test
    public void testPageWithoutBoundsAfterDecidedPage()
    {
        FilterEvaluator evaluator = createEvaluator(comparison(LESS_THAN, A, new Constant(BIGINT, 5L)));
        Domain inside = bounds(BIGINT, 0, 4, false);
        Domain outside = bounds(BIGINT, 5, 9, false);

        assertSelectsAll(evaluator, page(createLongRepeatBlock(2, POSITIONS), ImmutableMap.of(A_CHANNEL, inside)));
        assertSelectsNone(evaluator, page(createLongRepeatBlock(7, POSITIONS), ImmutableMap.of(A_CHANNEL, outside)));
        assertEvaluated(evaluator, page(createLongSequenceBlock(0, POSITIONS), ImmutableMap.of()), 5);
        assertSelectsAll(evaluator, page(createLongRepeatBlock(2, POSITIONS), ImmutableMap.of(A_CHANNEL, inside)));
    }

    @Test
    public void testRange()
    {
        FilterEvaluator evaluator = createEvaluator(and(
                comparison(GREATER_THAN_OR_EQUAL, A, new Constant(BIGINT, 2L)),
                comparison(LESS_THAN, A, new Constant(BIGINT, 5L))));
        assertThat(evaluator).isInstanceOf(PageBoundsFilterEvaluator.class);

        assertEvaluated(evaluator, page(createLongSequenceBlock(0, POSITIONS), ImmutableMap.of()), 3);
        assertSelectsAll(evaluator, page(createLongRepeatBlock(3, POSITIONS), ImmutableMap.of(A_CHANNEL, bounds(BIGINT, 2, 4, false))));
        assertSelectsNone(evaluator, page(createLongRepeatBlock(7, POSITIONS), ImmutableMap.of(A_CHANNEL, bounds(BIGINT, 5, 9, false))));
        assertSelectsNone(evaluator, page(createLongRepeatBlock(1, POSITIONS), ImmutableMap.of(A_CHANNEL, bounds(BIGINT, 0, 1, false))));
        assertEvaluated(evaluator, page(createLongsBlock(2L, 3L, 4L, 5L, 5L, 5L, 5L, 5L, 5L, 5L), ImmutableMap.of(A_CHANNEL, bounds(BIGINT, 2, 5, false))), 3);
    }

    @Test
    public void testNarrowedActivePositions()
    {
        FilterEvaluator evaluator = createEvaluator(comparison(LESS_THAN, A, new Constant(BIGINT, 5L)));

        // non-zero offset range stays the exact input range when bounds accept all rows
        TestingSourcePage insidePage = page(createLongRepeatBlock(2, POSITIONS), ImmutableMap.of(A_CHANNEL, bounds(BIGINT, 0, 4, false)));
        SelectedPositions selectedRange = evaluator.evaluate(SESSION, positionsRange(3, 4), insidePage).selectedPositions();
        assertThat(selectedRange.isList()).isFalse();
        assertThat(selectedRange.getOffset()).isEqualTo(3);
        assertThat(selectedRange.size()).isEqualTo(4);
        assertThat(loadedChannels(insidePage)).isEmpty();

        // sparse position list keeps the exact input positions when bounds accept all rows
        TestingSourcePage sparsePage = page(createLongRepeatBlock(2, POSITIONS), ImmutableMap.of(A_CHANNEL, bounds(BIGINT, 0, 4, false)));
        SelectedPositions selectedList = evaluator.evaluate(SESSION, positionsList(new int[] {1, 4, 7}, 0, 3), sparsePage).selectedPositions();
        assertThat(toPositions(selectedList)).containsExactly(1, 4, 7);
        assertThat(loadedChannels(sparsePage)).isEmpty();

        // conjunction with reordering disabled so the selective first term narrows active positions before a bounds-accepted second term
        FilterEvaluator conjunction = createEvaluator(
                and(comparison(LESS_THAN, A, new Constant(BIGINT, 5L)), comparison(GREATER_THAN_OR_EQUAL, B, new Constant(BIGINT, 8L))),
                false);
        TestingSourcePage mixedPage = page(
                createLongSequenceBlock(0, POSITIONS),
                createLongRepeatBlock(9, POSITIONS),
                ImmutableMap.of(B_CHANNEL, bounds(BIGINT, 8, 9, false)));
        SelectedPositions selected = conjunction.evaluate(SESSION, positionsRange(0, POSITIONS), mixedPage).selectedPositions();
        assertThat(toPositions(selected)).containsExactly(0, 1, 2, 3, 4);
        assertThat(loadedChannels(mixedPage)).containsExactly(A_CHANNEL);
    }

    @Test
    public void testConjunction()
    {
        FilterEvaluator evaluator = createEvaluator(and(
                comparison(LESS_THAN, A, new Constant(BIGINT, 5L)),
                comparison(GREATER_THAN_OR_EQUAL, B, new Constant(BIGINT, 8L))));
        assertThat(evaluator).isInstanceOf(AndFilterEvaluator.class);

        // both channels load when neither is decided by bounds and rows survive the first term
        TestingSourcePage bothEvaluated = page(createLongSequenceBlock(0, POSITIONS), createLongSequenceBlock(0, POSITIONS), ImmutableMap.of());
        assertThat(evaluator.evaluate(SESSION, positionsRange(0, POSITIONS), bothEvaluated).selectedPositions().isEmpty()).isTrue();
        assertThat(loadedChannels(bothEvaluated)).containsExactlyInAnyOrder(A_CHANNEL, B_CHANNEL);

        // the term the bounds prove is skipped, and only the other one reads its column
        TestingSourcePage firstProven = page(
                createLongRepeatBlock(2, POSITIONS),
                createLongSequenceBlock(0, POSITIONS),
                ImmutableMap.of(A_CHANNEL, bounds(BIGINT, 0, 4, false)));
        assertThat(toPositions(evaluator.evaluate(SESSION, positionsRange(0, POSITIONS), firstProven).selectedPositions())).containsExactly(8, 9);
        assertThat(loadedChannels(firstProven)).containsExactly(B_CHANNEL);

        // a term the bounds refute decides the conjunction before any column is read, wherever the term stands
        assertSelectsNone(evaluator, page(
                createLongSequenceBlock(0, POSITIONS),
                createLongRepeatBlock(3, POSITIONS),
                ImmutableMap.of(B_CHANNEL, bounds(BIGINT, 0, 7, false))));

        // both terms proven
        assertSelectsAll(evaluator, page(
                createLongRepeatBlock(2, POSITIONS),
                createLongRepeatBlock(9, POSITIONS),
                ImmutableMap.of(A_CHANNEL, bounds(BIGINT, 0, 4, false), B_CHANNEL, bounds(BIGINT, 8, 9, false))));
    }

    @Test
    public void testDisjunction()
    {
        FilterEvaluator evaluator = createEvaluator(or(
                comparison(LESS_THAN, A, new Constant(BIGINT, 5L)),
                comparison(GREATER_THAN_OR_EQUAL, B, new Constant(BIGINT, 8L))));
        assertThat(evaluator).isInstanceOf(OrFilterEvaluator.class);

        // first term proven selects all positions without loading either channel
        assertSelectsAll(evaluator, page(
                createLongRepeatBlock(2, POSITIONS),
                createLongSequenceBlock(0, POSITIONS),
                ImmutableMap.of(A_CHANNEL, bounds(BIGINT, 0, 4, false))));

        // first term refuted skips loading A and evaluates only B
        TestingSourcePage firstRefuted = page(
                createLongRepeatBlock(7, POSITIONS),
                createLongSequenceBlock(0, POSITIONS),
                ImmutableMap.of(A_CHANNEL, bounds(BIGINT, 5, 9, false)));
        assertThat(toPositions(evaluator.evaluate(SESSION, positionsRange(0, POSITIONS), firstRefuted).selectedPositions())).containsExactly(8, 9);
        assertThat(loadedChannels(firstRefuted)).containsExactly(B_CHANNEL);

        // both terms refuted selects none without loading either channel
        assertSelectsNone(evaluator, page(
                createLongRepeatBlock(7, POSITIONS),
                createLongRepeatBlock(3, POSITIONS),
                ImmutableMap.of(A_CHANNEL, bounds(BIGINT, 5, 9, false), B_CHANNEL, bounds(BIGINT, 0, 7, false))));
    }

    @Test
    public void testDynamicFilterBounds()
    {
        ColumnHandle columnA = new TestingColumnHandle("a");
        ColumnHandle columnB = new TestingColumnHandle("b");

        // range dynamic filter decided by bounds
        FilterEvaluator rangeDynamicFilter = createDynamicFilterEvaluator(
                TupleDomain.withColumnDomains(ImmutableMap.of(columnA, bounds(BIGINT, 2, 4, false))),
                ImmutableMap.of(columnA, A_CHANNEL));
        assertSelectsAll(rangeDynamicFilter, page(createLongRepeatBlock(3, POSITIONS), ImmutableMap.of(A_CHANNEL, bounds(BIGINT, 2, 4, false))));
        assertSelectsNone(rangeDynamicFilter, page(createLongRepeatBlock(7, POSITIONS), ImmutableMap.of(A_CHANNEL, bounds(BIGINT, 5, 9, false))));
        assertEvaluated(rangeDynamicFilter, page(createLongSequenceBlock(0, POSITIONS), ImmutableMap.of(A_CHANNEL, bounds(BIGINT, 0, 9, false))), 3);

        // multi-value IN-set dynamic filter (>= 8 non-consecutive values so InSetDynamicFilterGenerator is used)
        FilterEvaluator inSetDynamicFilter = createDynamicFilterEvaluator(
                TupleDomain.withColumnDomains(ImmutableMap.of(
                        columnA, multipleValues(BIGINT, ImmutableList.of(2L, 10L, 20L, 30L, 40L, 50L, 60L, 70L)))),
                ImmutableMap.of(columnA, A_CHANNEL));
        assertSelectsNone(inSetDynamicFilter, page(createLongRepeatBlock(5, POSITIONS), ImmutableMap.of(A_CHANNEL, bounds(BIGINT, 3, 9, false))));
        assertSelectsAll(inSetDynamicFilter, page(createLongRepeatBlock(2, POSITIONS), ImmutableMap.of(A_CHANNEL, bounds(BIGINT, 2, 2, false))));
        assertEvaluated(inSetDynamicFilter, page(createLongSequenceBlock(0, POSITIONS), ImmutableMap.of(A_CHANNEL, bounds(BIGINT, 0, 9, false))), 1);

        // multi-column dynamic filter drops page before loading earlier columns when a later column's bounds reject
        FilterEvaluator multiColumnDynamicFilter = createDynamicFilterEvaluator(
                TupleDomain.withColumnDomains(ImmutableMap.of(
                        columnA, multipleValues(BIGINT, ImmutableList.of(1L, 11L, 21L, 31L, 41L, 51L, 61L, 71L)),
                        columnB, bounds(BIGINT, 10, 20, false))),
                ImmutableMap.of(columnA, A_CHANNEL, columnB, B_CHANNEL));
        assertSelectsNone(multiColumnDynamicFilter, page(
                createLongSequenceBlock(0, POSITIONS),
                createLongRepeatBlock(5, POSITIONS),
                ImmutableMap.of(B_CHANNEL, bounds(BIGINT, 0, 9, false))));

        // pages accepted by bounds do not feed the selectivity profiler, so straddling pages are still filtered
        FilterEvaluator profiledDynamicFilter = createDynamicFilterEvaluator(
                TupleDomain.withColumnDomains(ImmutableMap.of(columnA, bounds(BIGINT, 0, 500, false))),
                ImmutableMap.of(columnA, A_CHANNEL),
                0.5);
        int largePageSize = 1_024;
        for (int i = 0; i < 3; i++) {
            TestingSourcePage acceptedPage = TestingSourcePage.withValueBounds(
                    largePageSize,
                    ImmutableMap.of(A_CHANNEL, bounds(BIGINT, 0, 500, false)),
                    createLongRepeatBlock(100, largePageSize));
            assertThat(profiledDynamicFilter.evaluate(SESSION, positionsRange(0, largePageSize), acceptedPage).selectedPositions().isAllPositions(largePageSize))
                    .isTrue();
            assertThat(loadedChannels(acceptedPage)).isEmpty();
        }
        TestingSourcePage straddlingPage = TestingSourcePage.withValueBounds(
                largePageSize,
                ImmutableMap.of(A_CHANNEL, bounds(BIGINT, 0, 1_023, false)),
                createLongSequenceBlock(0, largePageSize));
        assertThat(profiledDynamicFilter.evaluate(SESSION, positionsRange(0, largePageSize), straddlingPage).selectedPositions().size())
                .isEqualTo(501);
        assertThat(loadedChannels(straddlingPage)).containsExactly(A_CHANNEL);
    }

    private static void assertSelectsAll(FilterEvaluator evaluator, TestingSourcePage page)
    {
        SelectedPositions selected = evaluator.evaluate(SESSION, positionsRange(0, POSITIONS), page).selectedPositions();
        assertThat(selected.isAllPositions(POSITIONS)).isTrue();
        assertThat(loadedChannels(page)).isEmpty();
    }

    private static void assertSelectsNone(FilterEvaluator evaluator, TestingSourcePage page)
    {
        assertThat(evaluator.evaluate(SESSION, positionsRange(0, POSITIONS), page).selectedPositions().isEmpty()).isTrue();
        assertThat(loadedChannels(page)).isEmpty();
    }

    private static void assertEvaluated(FilterEvaluator evaluator, TestingSourcePage page, int expectedPositions)
    {
        assertThat(evaluator.evaluate(SESSION, positionsRange(0, POSITIONS), page).selectedPositions().size()).isEqualTo(expectedPositions);
        assertThat(loadedChannels(page)).containsExactly(A_CHANNEL);
    }

    private static FilterEvaluator createEvaluator(Expression filter)
    {
        return createEvaluator(filter, true);
    }

    private static FilterEvaluator createEvaluator(Expression filter, boolean filterReorderingEnabled)
    {
        return createColumnarFilterEvaluator(CHAR_VARCHAR_COERCION, filter, LAYOUT, COMPILER, filterReorderingEnabled, false).orElseThrow().get();
    }

    private static TestingSourcePage page(Block a, Map<Integer, Domain> valueBounds)
    {
        return page(a, createLongSequenceBlock(0, POSITIONS), valueBounds);
    }

    private static TestingSourcePage page(Block a, Block b, Map<Integer, Domain> valueBounds)
    {
        return TestingSourcePage.withValueBounds(POSITIONS, valueBounds, a, b);
    }

    private static Block allNullsBlock()
    {
        return createLongsBlock(new Long[POSITIONS]);
    }

    private static List<Integer> loadedChannels(TestingSourcePage page)
    {
        List<Integer> loaded = new ArrayList<>();
        for (int channel = 0; channel < page.getChannelCount(); channel++) {
            if (page.wasLoaded(channel)) {
                loaded.add(channel);
            }
        }
        return loaded;
    }

    private static int[] toPositions(SelectedPositions selected)
    {
        if (selected.isList()) {
            return Arrays.copyOfRange(selected.getPositions(), selected.getOffset(), selected.getOffset() + selected.size());
        }
        return IntStream.range(selected.getOffset(), selected.getOffset() + selected.size()).toArray();
    }

    private static Domain bounds(Type type, long low, long high, boolean nullAllowed)
    {
        return Domain.create(ValueSet.ofRanges(Range.range(type, low, true, high, true)), nullAllowed);
    }

    private static Domain notNull(Range range)
    {
        return Domain.create(ValueSet.ofRanges(range), false);
    }
}
