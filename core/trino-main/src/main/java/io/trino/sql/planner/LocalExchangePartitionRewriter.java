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

import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.SimplePlanRewriter;

import java.util.OptionalInt;
import java.util.function.Function;

import static java.util.Objects.requireNonNull;

/**
 * Sets the bucket count of the local exchanges of a fragment before a task runs it.
 */
public final class LocalExchangePartitionRewriter
        extends SimplePlanRewriter<Void>
{
    private final Function<PartitioningHandle, OptionalInt> bucketCountProvider;

    public LocalExchangePartitionRewriter(Function<PartitioningHandle, OptionalInt> bucketCountProvider)
    {
        this.bucketCountProvider = requireNonNull(bucketCountProvider, "bucketCountProvider is null");
    }

    @Override
    public PlanNode visitExchange(ExchangeNode node, RewriteContext<Void> context)
    {
        return new ExchangeNode(
                node.getId(),
                node.getType(),
                node.getScope(),
                node.getPartitioningScheme().withBucketCount(bucketCountProvider.apply(node.getPartitioningScheme().getPartitioning().getHandle())),
                node.getSources(),
                node.getInputs(),
                node.getOrderingScheme());
    }
}
