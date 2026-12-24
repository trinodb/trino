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

import io.trino.sql.planner.plan.PlanNodeId;
import jakarta.annotation.Nullable;

import static java.util.Objects.requireNonNull;

/// Collects a join's dynamic filters from the build rows before the build's remote exchange, as
/// stock does with task retries, and passes the rows on unchanged. Every driver of the task feeds
/// one shared collector. Stock reports its pass-through operator under its collecting operator's
/// name, so this keeps a name of its own.
public final class DynamicFilterCollectorOperator
        implements Operator
{
    public static OperatorFactory createOperatorFactory(int operatorId, PlanNodeId planNodeId, JoinDomainCollector collector)
    {
        requireNonNull(collector, "collector is null");
        return new OperatorFactory(
                operatorId,
                planNodeId,
                DynamicFilterCollectorOperator.class.getSimpleName(),
                context -> new DynamicFilterCollectorOperator(context, collector));
    }

    private final ExecutionContext context;
    // Absent once the filters are published, as after a shard exceeded its limits, or when the
    // driver is created as the task ends, which passes rows through until it is cancelled
    @Nullable
    private final JoinDomainCollector.Shard shard;

    private DynamicFilterCollectorOperator(ExecutionContext context, JoinDomainCollector collector)
    {
        this.context = requireNonNull(context, "context is null");
        // Registered as the driver is created, before its pipeline ends registration
        shard = collector.tryShard(context);
    }

    @Override
    public boolean process(Batch input, OperatorOutput output)
    {
        if (shard != null) {
            shard.add(input, context::waitForMemory);
            // The shard charges this operator for its collected values
            context.waitForMemory();
        }
        return output.emitFinal(input);
    }

    @Override
    public void finish(OperatorOutput output)
    {
        if (shard != null) {
            // The last shard of the task to finish publishes the filters
            shard.finish();
        }
    }

    @Override
    public void close()
    {
        if (shard != null) {
            shard.close();
        }
    }
}
