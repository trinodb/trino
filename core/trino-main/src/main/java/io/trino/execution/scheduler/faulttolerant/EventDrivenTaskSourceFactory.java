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
package io.trino.execution.scheduler.faulttolerant;

import com.google.common.collect.ImmutableSet;
import com.google.common.collect.ImmutableSetMultimap;
import com.google.inject.Inject;
import io.opentelemetry.api.trace.Span;
import io.trino.Session;
import io.trino.execution.ForQueryExecution;
import io.trino.execution.QueryManagerConfig;
import io.trino.execution.TableExecuteContextManager;
import io.trino.execution.scheduler.OutputDataSizeEstimate;
import io.trino.execution.scheduler.StableHostAddressProvider;
import io.trino.node.InternalNode;
import io.trino.node.InternalNodeManager;
import io.trino.spi.HostAddress;
import io.trino.spi.exchange.Exchange;
import io.trino.sql.planner.PartitioningHandle;
import io.trino.sql.planner.PlanFragment;
import io.trino.sql.planner.SplitSourceFactory;
import io.trino.sql.planner.plan.PlanFragmentId;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.RemoteSourceNode;

import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;

import static com.google.common.base.Verify.verify;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.SystemSessionProperties.getFaultTolerantExecutionStandardSplitSize;
import static io.trino.sql.planner.SystemPartitioningHandle.COORDINATOR_DISTRIBUTION;
import static io.trino.sql.planner.plan.ExchangeNode.Type.REPLICATE;
import static java.util.Objects.requireNonNull;

public class EventDrivenTaskSourceFactory
{
    private final SplitSourceFactory splitSourceFactory;
    private final Executor executor;
    private final InternalNode currentNode;
    private final InternalNodeManager nodeManager;
    private final TableExecuteContextManager tableExecuteContextManager;
    private final StableHostAddressProvider stableHostAddressProvider;
    private final int splitBatchSize;

    @Inject
    public EventDrivenTaskSourceFactory(
            SplitSourceFactory splitSourceFactory,
            @ForQueryExecution ExecutorService executor,
            InternalNode currentNode,
            InternalNodeManager nodeManager,
            TableExecuteContextManager tableExecuteContextManager,
            StableHostAddressProvider stableHostAddressProvider,
            QueryManagerConfig queryManagerConfig)
    {
        this(splitSourceFactory,
                executor,
                currentNode,
                nodeManager,
                tableExecuteContextManager,
                stableHostAddressProvider,
                requireNonNull(queryManagerConfig, "queryManagerConfig is null").getScheduleSplitBatchSize());
    }

    public EventDrivenTaskSourceFactory(
            SplitSourceFactory splitSourceFactory,
            Executor executor,
            InternalNode currentNode,
            InternalNodeManager nodeManager,
            TableExecuteContextManager tableExecuteContextManager,
            StableHostAddressProvider stableHostAddressProvider,
            int splitBatchSize)
    {
        this.splitSourceFactory = requireNonNull(splitSourceFactory, "splitSourceFactory is null");
        this.executor = requireNonNull(executor, "executor is null");
        this.currentNode = requireNonNull(currentNode, "currentNode is null");
        this.nodeManager = requireNonNull(nodeManager, "nodeManager is null");
        this.tableExecuteContextManager = requireNonNull(tableExecuteContextManager, "tableExecuteContextManager is null");
        this.stableHostAddressProvider = requireNonNull(stableHostAddressProvider, "stableHostAddressProvider is null");
        this.splitBatchSize = splitBatchSize;
    }

    public EventDrivenTaskSource create(
            Session session,
            Span stageSpan,
            PlanFragment fragment,
            Map<PlanFragmentId, Exchange> sourceExchanges,
            FaultTolerantPartitioningScheme sourcePartitioningScheme,
            SplitSourceMetricsRecorder metricsRecorder,
            Map<PlanNodeId, OutputDataSizeEstimate> outputDataSizeEstimates,
            TaskSizing taskSizing)
    {
        ImmutableSetMultimap.Builder<PlanNodeId, PlanFragmentId> remoteSources = ImmutableSetMultimap.builder();
        for (RemoteSourceNode remoteSource : fragment.getRemoteSourceNodes()) {
            for (PlanFragmentId sourceFragment : remoteSource.getSourceFragmentIds()) {
                remoteSources.put(remoteSource.getId(), sourceFragment);
            }
        }
        return new EventDrivenTaskSource(
                session.getQueryId(),
                tableExecuteContextManager,
                sourceExchanges,
                remoteSources.build(),
                () -> splitSourceFactory.createSplitSources(session, stageSpan, fragment),
                createSplitAssigner(fragment, outputDataSizeEstimates, sourcePartitioningScheme, taskSizing),
                executor,
                splitBatchSize,
                getFaultTolerantExecutionStandardSplitSize(session).toBytes(),
                sourcePartitioningScheme,
                metricsRecorder);
    }

    private SplitAssigner createSplitAssigner(
            PlanFragment fragment,
            Map<PlanNodeId, OutputDataSizeEstimate> outputDataSizeEstimates,
            FaultTolerantPartitioningScheme sourcePartitioningScheme,
            TaskSizing taskSizing)
    {
        PartitioningHandle partitioning = fragment.getPartitioning();

        Set<PlanNodeId> partitionedRemoteSources = fragment.getRemoteSourceNodes().stream()
                .filter(node -> node.getExchangeType() != REPLICATE)
                .map(PlanNode::getId)
                .collect(toImmutableSet());
        Set<PlanNodeId> partitionedSources = ImmutableSet.<PlanNodeId>builder()
                .addAll(partitionedRemoteSources)
                .addAll(fragment.getPartitionedSources())
                .build();
        Set<PlanNodeId> replicatedSources = fragment.getRemoteSourceNodes().stream()
                .filter(node -> node.getExchangeType() == REPLICATE)
                .map(PlanNode::getId)
                .collect(toImmutableSet());

        return switch (taskSizing) {
            case TaskSizing.Single _ -> {
                Optional<HostAddress> hostRequirement = Optional.empty();
                if (partitioning.equals(COORDINATOR_DISTRIBUTION)) {
                    verify(currentNode.isCoordinator(), "current node is expected to be a coordinator");
                    hostRequirement = Optional.of(currentNode.getHostAndPort());
                }
                yield new SingleDistributionSplitAssigner(
                        hostRequirement,
                        ImmutableSet.<PlanNodeId>builder()
                                .addAll(partitionedSources)
                                .addAll(replicatedSources)
                                .build());
            }
            case TaskSizing.Arbitrary sizing -> new ArbitraryDistributionSplitAssigner(
                    partitioning.getCatalogHandle(),
                    partitionedSources,
                    replicatedSources,
                    sizing.growthPeriod(),
                    sizing.growthFactor(),
                    sizing.minSizeInBytes(),
                    sizing.maxSizeInBytes(),
                    sizing.standardSplitSizeInBytes(),
                    sizing.maxSplitCount(),
                    stableHostAddressProvider);
            case TaskSizing.Hash sizing -> HashDistributionSplitAssigner.create(
                    partitioning.getCatalogHandle(),
                    partitionedSources,
                    replicatedSources,
                    sourcePartitioningScheme,
                    outputDataSizeEstimates,
                    fragment,
                    sizing);
        };
    }

    TaskSizing taskSizing(Session session, PartitioningHandle partitioning)
    {
        return TaskSizing.forStage(session, partitioning, () -> nodeManager.getAllNodes().activeNodes().size());
    }
}
