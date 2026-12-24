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

import com.google.common.collect.ImmutableList;
import io.trino.spi.Page;
import io.trino.sql.planner.plan.PlanNodeId;
import jakarta.annotation.Nullable;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;

public final class TestingBatchSource
        implements Source
{
    private final List<Page> pages;
    private final int channelCount;
    private final AtomicInteger narrowCalls = new AtomicInteger();
    private final List<Runnable> releaseHooks = new ArrayList<>();
    @Nullable
    private Long expectedDemand;

    private TestingBatchSource(List<Page> pages)
    {
        checkArgument(!pages.isEmpty(), "pages is empty");
        this.pages = ImmutableList.copyOf(pages);
        channelCount = pages.getFirst().getChannelCount();
    }

    public static TestingBatchSource of(Page... pages)
    {
        return new TestingBatchSource(ImmutableList.copyOf(pages));
    }

    public static TestingBatchSource of(List<Page> pages)
    {
        return new TestingBatchSource(pages);
    }

    public TestingBatchSource overwriteLongsOnRelease(long fill, long[]... arrays)
    {
        for (long[] array : arrays) {
            releaseHooks.add(() -> Arrays.fill(requireNonNull(array, "array is null"), fill));
        }
        return this;
    }

    public TestingBatchSource onRelease(Runnable hook)
    {
        releaseHooks.add(requireNonNull(hook, "hook is null"));
        return this;
    }

    public TestingBatchSource assertDemand(long expectedDemand)
    {
        this.expectedDemand = expectedDemand;
        return this;
    }

    public int narrowCalls()
    {
        return narrowCalls.get();
    }

    public EndpointFactory<Source> factory(int id)
    {
        return new EndpointFactory<>(id, new PlanNodeId("batch"), "batch", _ -> this);
    }

    @Override
    public void produce(OperatorOutput output)
    {
        if (expectedDemand != null) {
            assertThat(output.demand()).isEqualTo(expectedDemand);
        }
        for (Page page : pages) {
            Batch batch = Batch.source(page.getPositionCount(), channelCount, _ -> {
                narrowCalls.incrementAndGet();
                return false;
            }, page::getBlock);
            boolean more;
            try {
                more = output.emitFinal(batch);
            }
            finally {
                batch.release();
                releaseHooks.forEach(Runnable::run);
            }
            if (!more) {
                return;
            }
        }
    }
}
