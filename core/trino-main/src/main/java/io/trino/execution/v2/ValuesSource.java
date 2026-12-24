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
import io.trino.memory.context.LocalMemoryContext;
import io.trino.spi.Page;
import io.trino.sql.planner.plan.PlanNodeId;

import java.util.Iterator;
import java.util.List;

import static java.util.Objects.requireNonNull;

public final class ValuesSource
        implements Source
{
    public static EndpointFactory<Source> createOperatorFactory(int operatorId, PlanNodeId planNodeId, List<Page> pages)
    {
        List<Page> values = ImmutableList.copyOf(pages);
        return new EndpointFactory<>(operatorId, planNodeId, ValuesSource.class.getSimpleName(), context -> new ValuesSource(context, values.iterator()));
    }

    private final ExecutionContext context;
    private final Iterator<Page> pages;

    private ValuesSource(ExecutionContext context, Iterator<Page> pages)
    {
        this.context = requireNonNull(context, "context is null");
        this.pages = requireNonNull(pages, "pages is null");
    }

    @Override
    public void produce(OperatorOutput output)
    {
        LocalMemoryContext memory = context.localMemoryContext();
        while (pages.hasNext()) {
            Page page = pages.next();
            // The plan owns the constants. This driver charges the active page
            // through downstream waits, until the consumer returns.
            memory.setBytes(page.getRetainedSizeInBytes());
            if (context.isWaitingForMemory()) {
                // Make the rows already delivered visible downstream before waiting.
                output.flush();
            }
            context.waitForMemory();
            boolean more;
            try {
                // A page without columns still carries the row count of its VALUES node.
                more = output.emitFinal(Batch.stable(page));
            }
            finally {
                memory.setBytes(0);
            }
            if (!more) {
                return;
            }
            context.checkpoint();
        }
    }
}
