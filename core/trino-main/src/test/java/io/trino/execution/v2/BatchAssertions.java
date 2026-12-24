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
package io.trino.execution.v2;

import io.trino.RowPagesBuilder;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.type.Type;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;

import static com.google.common.collect.Sets.newIdentityHashSet;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.trino.operator.OperatorAssertion.toMaterializedResult;
import static io.trino.testing.assertions.Assert.assertEqualsIgnoreOrder;
import static org.assertj.core.api.Assertions.assertThat;

public final class BatchAssertions
{
    private BatchAssertions() {}

    public static void observeKeyViews(Page page, int keys, int[] passedRows, Map<String, Long> observed)
    {
        Set<int[]> ids = newIdentityHashSet();
        Set<Block> dictionaries = newIdentityHashSet();
        long views = 0;
        long passed = 0;
        long idBytes = 0;
        long dictionaryBytes = 0;
        for (int channel = 0; channel < keys; channel++) {
            if (!(page.getBlock(channel) instanceof DictionaryBlock view)) {
                continue;
            }
            views++;
            int offset = view.getRawIdsOffset();
            if (Arrays.equals(view.getRawIds(), offset, offset + view.getPositionCount(), passedRows, 0, passedRows.length)) {
                passed++;
            }
            if (ids.add(view.getRawIds())) {
                idBytes += sizeOf(view.getRawIds());
            }
            if (dictionaries.add(view.getDictionary())) {
                dictionaryBytes += view.getDictionary().getRetainedSizeInBytes();
            }
        }
        observed.put("views.count", views);
        observed.put("views.passedRows", passed);
        observed.put("views.idArrays", (long) ids.size());
        observed.put("views.idBytes", idBytes);
        observed.put("views.dictionaryBytes", dictionaryBytes);
    }

    public static Source poisoningReader(AtomicInteger attempts, long... initialValues)
    {
        return output -> {
            long[] values = initialValues.length == 0 ? new long[] {10, 11, 12, 13} : initialValues.clone();
            Block copy = new LongArrayBlock(values.length, Optional.empty(), values.clone());
            var reader = new AtomicReference<Block>(new LongArrayBlock(values.length, Optional.empty(), values));
            output.emitFinal(Batch.source(values.length, 1, positions -> {
                attempts.incrementAndGet();
                reader.set(positions.select(copy));
                Arrays.fill(values, -1);
                return true;
            }, _ -> reader.get()));
        };
    }

    public static Function<ExecutionContext, Sink> retainingSink(Function<Batch, Batch> select, Consumer<Page> verify, long liveBytes, long previous)
    {
        return context -> new Sink()
        {
            private final OperatorMemory memory = OperatorMemory.create(context);
            private final OperatorMemory.Allocation state = memory.allocate("state");
            private Page page;

            @Override
            public boolean emit(Batch input)
            {
                state.reserve(previous);
                page = select.apply(input).retainFinal(state, liveBytes);
                assertThat(state.bytes()).isEqualTo(liveBytes + uniqueRetainedBytes(page));
                return true;
            }

            @Override
            public void finish()
            {
                verify.accept(page);
                page = null;
                state.release();
                memory.verifyReleased();
            }

            @Override
            public void close()
            {
                memory.close();
                assertThat(context.operatorMemory().usedBytesOpaque()).isZero();
            }
        };
    }

    public static long uniqueRetainedBytes(Page page)
    {
        long bytes = Page.getInstanceSizeInBytes(page.getChannelCount());
        for (int i = 0; i < page.getChannelCount(); i++) {
            Block block = page.getBlock(i);
            boolean duplicate = false;
            for (int earlier = 0; earlier < i; earlier++) {
                if (page.getBlock(earlier) == block) {
                    duplicate = true;
                    break;
                }
            }
            if (!duplicate) {
                bytes += block.getRetainedSizeInBytes();
            }
        }
        return bytes;
    }

    public static void assertPagesEqual(List<Type> types, List<Page> actual, RowPagesBuilder expected)
    {
        assertEqualsIgnoreOrder(
                toMaterializedResult(types, actual).getMaterializedRows(),
                toMaterializedResult(types, expected.build()).getMaterializedRows());
    }
}
