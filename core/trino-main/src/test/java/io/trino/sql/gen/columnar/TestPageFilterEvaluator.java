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
import com.google.common.collect.ImmutableSet;
import io.trino.connector.TestingColumnHandle;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.TestingSourcePage;
import io.trino.operator.project.InputChannels;
import io.trino.operator.project.PageFilter;
import io.trino.operator.project.PageProcessor;
import io.trino.operator.project.PageProcessorMetrics;
import io.trino.operator.project.SelectedPositions;
import io.trino.plugin.base.metrics.LongCount;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.TupleDomain;
import io.trino.sql.ir.Coalesce;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.planner.Symbol;
import io.trino.util.DynamicFiltersTestUtil.TestingDynamicFilter;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.function.BiFunction;

import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.block.BlockAssertions.assertBlockEquals;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.operator.project.PageProcessorMetrics.DYNAMIC_FILTER_OUTPUT_POSITIONS;
import static io.trino.operator.project.SelectedPositions.positionsList;
import static io.trino.operator.project.SelectedPositions.positionsRange;
import static io.trino.spi.StandardErrorCode.DIVISION_BY_ZERO;
import static io.trino.spi.function.OperatorType.DIVIDE;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.gen.columnar.FilterEvaluator.createColumnarFilterEvaluator;
import static io.trino.sql.ir.Booleans.FALSE;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN;
import static io.trino.sql.ir.IrExpressions.call;
import static io.trino.sql.ir.TestingIr.comparison;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static io.trino.testing.TestingConnectorSession.SESSION;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static org.assertj.core.api.Assertions.assertThat;

public class TestPageFilterEvaluator
{
    private static final Symbol KEY = new Symbol(BIGINT, "key");
    private static final Symbol VALUE = new Symbol(BIGINT, "value");
    private static final Map<Symbol, Integer> LAYOUT = ImmutableMap.of(KEY, 0, VALUE, 1);
    private static final TestingFunctionResolution FUNCTIONS = new TestingFunctionResolution();

    @Test
    public void testOriginalPositions()
    {
        PageFilterEvaluator evaluator = compile(comparison(GREATER_THAN, VALUE.toSymbolReference(), new Constant(BIGINT, 15L)));
        var page = new TestingSourcePage(7, null, createLongsBlock(20L, null, 30L, 40L, 10L, 50L, 60L));
        int[] positions = {0, 1, 3, 4, 6, 0};
        assertSelected(evaluator, page, positionsList(positions, 1, 4), 3, 6);
        assertThat(positions).containsExactly(0, 1, 3, 4, 6, 0);
        assertSelected(evaluator, page, positionsRange(1, 4), 2, 3);
        assertSelected(evaluator, page, positionsRange(0, 4), 0, 2, 3);
        assertSelected(evaluator, page, positionsRange(0, 7), 0, 2, 3, 5, 6);
        // Shrink below the largest previous selection to confirm trailing true entries in the reusable mask are ignored.
        assertSelected(evaluator, page, positionsRange(4, 1));
        assertThat(page.getPositionCount()).isEqualTo(7);
    }

    @Test
    public void testLazyChannels()
    {
        PageFilterEvaluator evaluator = compile(comparison(GREATER_THAN, new Coalesce(VALUE.toSymbolReference(), KEY.toSymbolReference()), new Constant(BIGINT, 0L)));
        var page = new TestingSourcePage(4, null, createLongsBlock(null, 1L, null, 3L));
        assertSelected(evaluator, page, positionsRange(2, 0));
        assertSelected(evaluator, page, positionsList(new int[] {0}, 1, 0));
        assertThat(page.wasLoaded(1)).isFalse();

        assertSelected(evaluator, page, positionsList(new int[] {1, 3}, 0, 2), 1, 3);
        assertThat(page.wasLoaded(1)).isTrue();

        var withNull = new TestingSourcePage(4, createLongsBlock(3, 0, 0, 3), createLongsBlock(null, 1L, null, 3L));
        assertSelected(evaluator, withNull, positionsList(new int[] {0, 2}, 0, 2), 0);
        assertThat(withNull.wasLoaded(0)).isTrue();
    }

    @Test
    public void testPartialLazySingleChannel()
    {
        PageFilterEvaluator evaluator = compile(new Coalesce(TRUE, comparison(GREATER_THAN, VALUE.toSymbolReference(), new Constant(BIGINT, 0L))));
        var page = new TestingSourcePage(5, null, createLongsBlock(1, 2, 3, 4, 5));
        assertSelected(evaluator, page, positionsRange(1, 3), 1, 2, 3);
        assertThat(page.wasLoaded(1)).isFalse();
    }

    @Test
    public void testOnlyActiveRowsCanFail()
    {
        Expression division = call(FUNCTIONS.resolveOperator(DIVIDE, ImmutableList.of(BIGINT, BIGINT)), new Constant(BIGINT, 10L), VALUE.toSymbolReference());
        PageFilterEvaluator evaluator = compile(comparison(GREATER_THAN, division, new Constant(BIGINT, 0L)));
        var page = new TestingSourcePage(5, null, createLongsBlock(0, 2, -1, 5, 0));
        assertSelected(evaluator, page, positionsList(new int[] {1, 3}, 0, 2), 1, 3);
        assertSelected(evaluator, page, positionsRange(1, 3), 1, 3);
        assertTrinoExceptionThrownBy(() -> evaluator.evaluate(SESSION, positionsRange(3, 2), page))
                .hasErrorCode(DIVISION_BY_ZERO);
        assertTrinoExceptionThrownBy(() -> evaluator.evaluate(SESSION, positionsRange(0, 5), page))
                .hasErrorCode(DIVISION_BY_ZERO);

        var dictionaryPage = new TestingSourcePage(7, null, DictionaryBlock.create(7, createLongsBlock(0, 2, -1), new int[] {0, 1, 2, 1, 2, 1, 0}));
        assertSelected(evaluator, dictionaryPage, positionsRange(1, 5), 1, 3, 5);
        assertTrinoExceptionThrownBy(() -> evaluator.evaluate(SESSION, positionsRange(0, 6), dictionaryPage))
                .hasErrorCode(DIVISION_BY_ZERO);
    }

    @Test
    public void testPartialDictionaryMatches()
    {
        PageFilterEvaluator evaluator = compile(comparison(GREATER_THAN, VALUE.toSymbolReference(), new Constant(BIGINT, 0L)));
        Block dictionary = createLongsBlock(10L, -1L, 20L, null);
        var page = new TestingSourcePage(11, null, DictionaryBlock.create(11, dictionary, new int[] {1, 0, 1, 2, 3, 2, 1, 0, 3, 1, 2}));
        assertSelected(evaluator, page, positionsList(new int[] {-1, 1, 3, 5, 7, 10}, 1, 5), 1, 3, 5, 7, 10);
        assertSelected(evaluator, page, positionsList(new int[] {0, 2, 4, 6, 8, 9}, 0, 6));
        assertSelected(evaluator, page, positionsRange(0, 11), 1, 3, 5, 7, 10);
    }

    @Test
    public void testRunLengthEncoded()
    {
        PageFilterEvaluator evaluator = compile(comparison(GREATER_THAN, VALUE.toSymbolReference(), new Constant(BIGINT, 15L)));
        var page = new TestingSourcePage(6, null, RunLengthEncodedBlock.create(createLongsBlock(30), 6));
        assertSelected(evaluator, page, positionsRange(2, 3), 2, 3, 4);
        assertSelected(evaluator, page, positionsList(new int[] {0, 2, 5}, 1, 2), 2, 5);

        var nulls = new TestingSourcePage(6, null, RunLengthEncodedBlock.create(createLongsBlock((Long) null), 6));
        assertSelected(evaluator, nulls, positionsRange(2, 3));
    }

    @Test
    public void testPartialRunLengthEncodedReuse()
    {
        SourcePage page = SourcePage.create(RunLengthEncodedBlock.create(createLongsBlock(30), 6));
        var evaluatedSizes = new ArrayList<Integer>();
        BiFunction<SourcePage, SelectedPositions, SelectedPositions> acceptAll = (_, active) -> {
            evaluatedSizes.add(active.size());
            return active;
        };
        PageFilterEvaluator evaluator = evaluator(true, acceptAll);
        assertSelected(evaluator, page, positionsRange(2, 3), 2, 3, 4);
        assertSelected(evaluator, page, positionsList(new int[] {0, 2, 5}, 1, 2), 2, 5);
        assertThat(evaluatedSizes).containsExactly(1);

        evaluatedSizes.clear();
        assertSelected(evaluator(false, acceptAll), page, positionsRange(2, 3), 2, 3, 4);
        assertThat(evaluatedSizes).containsExactly(3);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testStaticFilterAfterDynamicFilter(boolean columnarEnabled)
    {
        var column = new TestingColumnHandle("key");
        var dynamicFilter = new TestingDynamicFilter(1);
        dynamicFilter.update(TupleDomain.withColumnDomains(ImmutableMap.of(column, Domain.multipleValues(BIGINT, ImmutableList.of(1L, 3L)))));
        var dynamicPageFilter = new DynamicPageFilter(PLANNER_CONTEXT, TEST_SESSION, ImmutableMap.of(KEY, column), LAYOUT, 1, true);
        Expression predicate = comparison(GREATER_THAN, VALUE.toSymbolReference(), new Constant(BIGINT, 15L));
        if (columnarEnabled) {
            // COALESCE requires the page filter even with columnar evaluation enabled.
            predicate = new Coalesce(predicate, FALSE);
        }
        assertThat(createColumnarFilterEvaluator(
                getCharVarcharCoercion(TEST_SESSION),
                columnarEnabled,
                Optional.of(predicate),
                LAYOUT,
                FUNCTIONS.getColumnarFilterCompiler(),
                (expression, layout) -> FUNCTIONS.getPageFunctionCompiler().compileFilter(expression, layout, getCharVarcharCoercion(TEST_SESSION), Optional.empty()),
                true))
                .isEmpty();
        PageProcessor processor = FUNCTIONS.getExpressionCompiler().compilePageProcessor(
                        getCharVarcharCoercion(TEST_SESSION),
                        columnarEnabled,
                        true,
                        true,
                        false,
                        Optional.of(predicate),
                        Optional.of(dynamicPageFilter),
                        ImmutableList.of(VALUE.toSymbolReference()),
                        LAYOUT,
                        Optional.empty(),
                        OptionalInt.empty())
                .apply(dynamicFilter);

        var metrics = new PageProcessorMetrics();
        var rejected = new TestingSourcePage(2, createLongsBlock(2, 4), createLongsBlock(50, 60));
        var output = new ArrayList<Page>();
        LocalMemoryContext memory = newSimpleAggregatedMemoryContext().newLocalMemoryContext("test");
        for (TestingSourcePage page : ImmutableList.of(
                new TestingSourcePage(2, createLongsBlock(1, 2), createLongsBlock(10, 20)),
                new TestingSourcePage(2, createLongsBlock(4, 3), createLongsBlock(40, 30)),
                rejected)) {
            processor.createWorkProcessor(SESSION, memory, metrics, page).iterator().forEachRemaining(output::add);
        }
        assertThat(metrics.getMetrics().getMetrics()).containsEntry(DYNAMIC_FILTER_OUTPUT_POSITIONS, new LongCount(2));
        assertThat(output).singleElement().satisfies(page -> assertBlockEquals(BIGINT, page.getBlock(0), createLongsBlock(30)));
        assertThat(rejected.wasLoaded(1)).isFalse();
    }

    private static PageFilterEvaluator evaluator(boolean deterministic, BiFunction<SourcePage, SelectedPositions, SelectedPositions> filter)
    {
        return new PageFilterEvaluator(new PageFilter()
        {
            @Override
            public boolean isDeterministic()
            {
                return deterministic;
            }

            @Override
            public InputChannels getInputChannels()
            {
                return new InputChannels(ImmutableList.of(0), ImmutableSet.of(0));
            }

            @Override
            public SelectedPositions filter(ConnectorSession session, SourcePage page, SelectedPositions activePositions)
            {
                return filter.apply(page, activePositions);
            }
        });
    }

    private static PageFilterEvaluator compile(Expression expression)
    {
        return new PageFilterEvaluator(FUNCTIONS.getPageFunctionCompiler()
                .compileFilter(expression, LAYOUT, getCharVarcharCoercion(TEST_SESSION), Optional.empty())
                .get());
    }

    private static void assertSelected(PageFilterEvaluator evaluator, SourcePage page, SelectedPositions active, int... expected)
    {
        SelectedPositions selected = evaluator.evaluate(SESSION, active, page).selectedPositions();
        assertBlockEquals(BIGINT, selected.select(createLongSequenceBlock(0, page.getPositionCount())), createLongsBlock(expected));
    }
}
