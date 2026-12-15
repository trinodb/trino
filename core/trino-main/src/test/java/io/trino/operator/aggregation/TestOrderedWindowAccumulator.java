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
package io.trino.operator.aggregation;

import com.google.common.collect.ImmutableList;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.PagesIndex;
import io.trino.operator.window.AggregationWindowFunctionSupplier;
import io.trino.operator.window.PagesWindowIndex;
import io.trino.spi.Page;
import io.trino.spi.function.WindowIndex;
import io.trino.spi.type.Type;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.List;

import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.spi.connector.SortOrder.ASC_NULLS_LAST;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static org.assertj.core.api.Assertions.assertThat;

public class TestOrderedWindowAccumulator
{
    @Test
    public void testEstimatedSizeCountsReplayedValuesOnce()
    {
        TestingFunctionResolution functionResolution = new TestingFunctionResolution();
        List<Type> types = ImmutableList.of(VARCHAR);
        ResolvedFunction arrayAgg = functionResolution.resolveFunction("array_agg", fromTypes(types));
        AggregationWindowFunctionSupplier supplier = new AggregationWindowFunctionSupplier(
                arrayAgg.signature(),
                functionResolution.getPlannerContext().getFunctionManager().getAggregationImplementation(arrayAgg),
                arrayAgg.functionNullability());

        int positions = 1000;
        int replays = 10;
        PagesIndex pagesIndex = new PagesIndex.TestingFactory(false).newPagesIndex(types, positions + replays);
        String value = "x".repeat(1000);
        pagesIndex.addPage(new Page(createStringsBlock(Collections.nCopies(positions + replays, value))));
        WindowIndex windowIndex = new PagesWindowIndex(pagesIndex, 0, positions + replays);

        OrderedWindowAccumulator ordered = new OrderedWindowAccumulator(
                new PagesIndex.TestingFactory(false),
                supplier.createWindowAccumulator(ImmutableList.of()),
                types,
                ImmutableList.of(0),
                ImmutableList.of(ASC_NULLS_LAST));
        ordered.addInput(windowIndex, 0, positions - 1);
        ordered.output(arrayAgg.signature().getReturnType().createBlockBuilder(null, 1));
        long sizeBeforeReplays = ordered.getEstimatedSize();
        for (int replay = 0; replay < replays; replay++) {
            ordered.addInput(windowIndex, positions + replay, positions + replay);
            ordered.output(arrayAgg.signature().getReturnType().createBlockBuilder(null, 1));
        }

        assertThat(ordered.getEstimatedSize() - sizeBeforeReplays).isLessThan(2L * replays * positions * value.length());
    }
}
