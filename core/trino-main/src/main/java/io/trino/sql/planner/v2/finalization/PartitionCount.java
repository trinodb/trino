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
package io.trino.sql.planner.v2.finalization;

import io.airlift.log.Logger;
import io.trino.Session;
import io.trino.cost.PlanNodeStatsEstimate;
import io.trino.cost.RuntimeInfoProvider;
import io.trino.cost.StatsProvider;
import io.trino.cost.TaskCountEstimator;
import io.trino.operator.RetryPolicy;
import io.trino.sql.planner.PartitioningHandle;
import io.trino.sql.planner.PartitioningScheme;
import io.trino.sql.planner.SystemPartitioningHandle;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.MergeWriterNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.RemoteSourceNode;
import io.trino.sql.planner.plan.TableExecuteNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.TableWriterNode;
import io.trino.sql.planner.plan.UnionNode;
import io.trino.sql.planner.plan.UnnestNode;
import io.trino.sql.planner.plan.ValuesNode;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.OptionalInt;
import java.util.Set;

import static com.google.common.base.Verify.verify;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.SystemSessionProperties.getFaultTolerantExecutionMaxPartitionCount;
import static io.trino.SystemSessionProperties.getFaultTolerantExecutionMinPartitionCount;
import static io.trino.SystemSessionProperties.getFaultTolerantExecutionMinPartitionCountForWrite;
import static io.trino.SystemSessionProperties.getMaxHashPartitionCount;
import static io.trino.SystemSessionProperties.getMinHashPartitionCount;
import static io.trino.SystemSessionProperties.getMinHashPartitionCountForWrite;
import static io.trino.SystemSessionProperties.getMinInputRowsPerTask;
import static io.trino.SystemSessionProperties.getMinInputSizePerTask;
import static io.trino.SystemSessionProperties.getQueryMaxMemoryPerNode;
import static io.trino.SystemSessionProperties.getRetryPolicy;
import static io.trino.SystemSessionProperties.isDeterminePartitionCountForWriteEnabled;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_HASH_DISTRIBUTION;
import static io.trino.sql.planner.optimizations.QueryCardinalityUtil.extractTotalCardinality;
import static io.trino.sql.planner.plan.ChildReplacer.replaceChildren;
import static io.trino.sql.planner.plan.ExchangeNode.Scope.REMOTE;
import static io.trino.sql.planner.plan.ExchangeNode.Type.REPARTITION;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static java.lang.Double.isNaN;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.util.Objects.requireNonNull;

/**
 * Limits the number of tasks that rows are repartitioned to if the query processes too little data to keep all nodes busy.
 * There is no limit if the amount of data is not known, or if a join may produce much more of it than estimated.
 */
final class PartitionCount
{
    private static final Logger log = Logger.get(PartitionCount.class);

    private final Session session;
    private final StatsProvider statistics;
    private final RuntimeInfoProvider runtimeInfoProvider;
    private final TaskCountEstimator taskCountEstimator;
    private final boolean taskRetries;

    private boolean hasExchange;
    private boolean isWrite;
    private boolean multipliesRows;
    private final List<PlanNode> sources = new ArrayList<>();
    private final List<PlanNode> expandingNodes = new ArrayList<>();
    // What the stages that already run were planned with, if some of their rows are repartitioned
    private final Set<OptionalInt> runningPartitionCounts = new HashSet<>();

    private PartitionCount(Session session, StatsProvider statistics, RuntimeInfoProvider runtimeInfoProvider, TaskCountEstimator taskCountEstimator)
    {
        this.session = requireNonNull(session, "session is null");
        this.statistics = requireNonNull(statistics, "statistics is null");
        this.runtimeInfoProvider = requireNonNull(runtimeInfoProvider, "runtimeInfoProvider is null");
        this.taskCountEstimator = requireNonNull(taskCountEstimator, "taskCountEstimator is null");
        this.taskRetries = getRetryPolicy(session) == RetryPolicy.TASK;
    }

    static PlanNode limitPartitionCount(PlanNode plan, Session session, StatsProvider statistics, RuntimeInfoProvider runtimeInfoProvider, TaskCountEstimator taskCountEstimator)
    {
        PartitionCount partitionCount = new PartitionCount(session, statistics, runtimeInfoProvider, taskCountEstimator);
        partitionCount.collect(plan);
        OptionalInt limit = partitionCount.determineLimit();
        if (limit.isEmpty()) {
            return plan;
        }
        log.debug("Estimated remote exchange partition count for query %s is %s", session.getQueryId(), limit.orElseThrow());
        return partitionCount.withPartitionCount(plan, limit.orElseThrow());
    }

    private void collect(PlanNode node)
    {
        switch (node) {
            case TableScanNode _, ValuesNode _ -> sources.add(node);
            case RemoteSourceNode source -> {
                sources.add(source);
                if (source.getExchangeType() == REPARTITION) {
                    source.getSourceFragmentIds().stream()
                            .map(fragment -> runtimeInfoProvider.getPlanFragment(fragment).getOutputPartitioningScheme())
                            .filter(partitioningScheme -> isLimited(partitioningScheme.getPartitioning().getHandle()))
                            .map(PartitioningScheme::getPartitionCount)
                            .forEach(runningPartitionCounts::add);
                }
            }
            case TableWriterNode _, TableExecuteNode _, MergeWriterNode _ -> isWrite = true;
            case UnnestNode _ -> multipliesRows = true;
            case UnionNode _ -> expandingNodes.add(node);
            case JoinNode join -> {
                expandingNodes.add(join);
                multipliesRows |= mayMultiplyRows(join);
            }
            case ExchangeNode exchange -> {
                hasExchange |= isLimited(exchange);
                if (exchange.getSources().size() > 1) {
                    expandingNodes.add(exchange);
                }
            }
            default -> {}
        }
        node.getSources().forEach(this::collect);
    }

    private static boolean mayMultiplyRows(JoinNode join)
    {
        // The filter of a nested loop join can be a part of the join or an operator above it, and its estimate is only a guess
        if (join.getType() == INNER && join.getCriteria().isEmpty()) {
            return !extractTotalCardinality(join.getRight()).isAtMostScalar() && !extractTotalCardinality(join.getLeft()).isAtMostScalar();
        }
        // The estimate can be far too low if the join keys are correlated
        return join.getCriteria().size() > 1;
    }

    private boolean isLimited(ExchangeNode exchange)
    {
        if (exchange.getScope() != REMOTE || exchange.getType() != REPARTITION) {
            return false;
        }
        return isLimited(exchange.getPartitioningScheme().getPartitioning().getHandle());
    }

    private boolean isLimited(PartitioningHandle handle)
    {
        return !handle.isScaleWriters()
                && !handle.isSingleNode()
                && handle.getConnectorHandle() instanceof SystemPartitioningHandle
                // With task retries, only the output of hash partitioned stages is split by the partition count
                && (!taskRetries || handle.equals(FIXED_HASH_DISTRIBUTION));
    }

    private OptionalInt determineLimit()
    {
        if (!runningPartitionCounts.isEmpty()) {
            // Rows can only be joined to those that a running stage has already partitioned if both have the same partitions
            return getOnlyElement(runningPartitionCounts);
        }
        // Few writers of many partitions need too much memory, even when there is little data
        if (!hasExchange || multipliesRows || (isWrite && !isDeterminePartitionCountForWriteEnabled(session))) {
            return OptionalInt.empty();
        }
        long minInputSizePerTask = getMinInputSizePerTask(session).toBytes();
        long minInputRowsPerTask = getMinInputRowsPerTask(session);
        if (minInputSizePerTask == 0 || minInputRowsPerTask == 0) {
            return OptionalInt.empty();
        }

        int min = minPartitionCount();
        int max = taskRetries ? getFaultTolerantExecutionMaxPartitionCount(session) : getMaxHashPartitionCount(session);
        verify(min <= max, "minPartitionCount %s larger than maxPartitionCount %s", min, max);
        int taskCount = taskCountEstimator.estimateHashedTaskCount(session);
        if (taskCount <= 2 * min && !taskRetries) {
            // The limit would hardly change anything, so do not look at statistics
            return OptionalInt.empty();
        }

        double sourceBytes = 0;
        double sourceRows = 0;
        for (PlanNode source : sources) {
            PlanNodeStatsEstimate estimate = statistics.getStats(source);
            sourceBytes += estimate.getOutputSizeInBytes(source.getOutputSymbols());
            sourceRows += estimate.getOutputRowCount();
        }
        // Math.max returns NaN if one of the values is not known
        double bytes = sourceBytes;
        double rows = sourceRows;
        for (PlanNode node : expandingNodes) {
            if (isNaN(bytes) || isNaN(rows)) {
                return OptionalInt.empty();
            }
            PlanNodeStatsEstimate estimate = statistics.getStats(node);
            bytes = max(bytes, estimate.getOutputSizeInBytes(node.getOutputSymbols()));
            rows = max(rows, estimate.getOutputRowCount());
        }
        if (isNaN(bytes) || isNaN(rows)) {
            return OptionalInt.empty();
        }

        // Many small rows take CPU time, and few large ones take memory. An operator rarely has more in memory than it read.
        int limit = max((int) (bytes / minInputSizePerTask), (int) (rows / minInputRowsPerTask));
        limit = max(limit, (int) ((bytes * 2) / getQueryMaxMemoryPerNode(session).toBytes()));
        limit = max(limit, max(min, 1));
        if (limit >= max || (limit * 2 >= taskCount && !taskRetries)) {
            return OptionalInt.empty();
        }
        return OptionalInt.of(limit);
    }

    private int minPartitionCount()
    {
        if (taskRetries) {
            return isWrite ? getFaultTolerantExecutionMinPartitionCountForWrite(session) : getFaultTolerantExecutionMinPartitionCount(session);
        }
        return isWrite ? getMinHashPartitionCountForWrite(session) : getMinHashPartitionCount(session);
    }

    private PlanNode withPartitionCount(PlanNode node, int partitionCount)
    {
        List<PlanNode> newSources = node.getSources().stream()
                .map(source -> withPartitionCount(source, partitionCount))
                .collect(toImmutableList());
        if (node instanceof ExchangeNode exchange && isLimited(exchange)) {
            // The exchange below table writers already has the maximum number of writer tasks
            int maxPartitionCount = exchange.getPartitioningScheme().getPartitionCount().orElse(partitionCount);
            return new ExchangeNode(
                    exchange.getId(),
                    exchange.getType(),
                    exchange.getScope(),
                    exchange.getPartitioningScheme().withPartitionCount(OptionalInt.of(min(partitionCount, maxPartitionCount))),
                    newSources,
                    exchange.getInputs(),
                    exchange.getOrderingScheme(),
                    exchange.isSharedRead());
        }
        return replaceChildren(node, newSources);
    }
}
