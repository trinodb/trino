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

import com.google.common.util.concurrent.Futures;
import io.trino.execution.QueryInfo;
import io.trino.execution.QueryPerformanceFetcher;
import io.trino.execution.StageInfo;
import io.trino.execution.StagesInfo;
import io.trino.execution.TaskId;
import io.trino.metadata.FunctionManager;
import io.trino.metadata.Metadata;
import io.trino.spi.NodeVersion;
import io.trino.spi.Page;
import io.trino.spi.block.BlockBuilder;
import io.trino.sql.planner.plan.PlanNodeId;

import static com.google.common.base.Preconditions.checkState;
import static io.trino.execution.SplitRunner.BlockedReason.OPERATOR;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.planner.planprinter.PlanPrinter.textDistributedPlan;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MILLISECONDS;

/// Discards the query's rows, then waits until every stage below has reported its final
/// statistics, and emits the distributed plan annotated with them as one VARCHAR row.
public final class ExplainAnalyzeOperator
        implements Operator
{
    public static OperatorFactory createOperatorFactory(
            int operatorId,
            PlanNodeId planNodeId,
            QueryPerformanceFetcher queryPerformanceFetcher,
            Metadata metadata,
            FunctionManager functionManager,
            boolean verbose,
            NodeVersion version)
    {
        requireNonNull(queryPerformanceFetcher, "queryPerformanceFetcher is null");
        requireNonNull(metadata, "metadata is null");
        requireNonNull(functionManager, "functionManager is null");
        requireNonNull(version, "version is null");
        return new OperatorFactory(
                operatorId,
                planNodeId,
                ExplainAnalyzeOperator.class.getSimpleName(),
                context -> new ExplainAnalyzeOperator(context, queryPerformanceFetcher, metadata, functionManager, verbose, version));
    }

    private final ExecutionContext context;
    private final QueryPerformanceFetcher queryPerformanceFetcher;
    private final Metadata metadata;
    private final FunctionManager functionManager;
    private final boolean verbose;
    private final NodeVersion version;

    private ExplainAnalyzeOperator(ExecutionContext context, QueryPerformanceFetcher queryPerformanceFetcher, Metadata metadata, FunctionManager functionManager, boolean verbose, NodeVersion version)
    {
        this.context = requireNonNull(context, "context is null");
        this.queryPerformanceFetcher = queryPerformanceFetcher;
        this.metadata = metadata;
        this.functionManager = functionManager;
        this.verbose = verbose;
        this.version = version;
    }

    @Override
    public long inputDemand(long downstream)
    {
        // The statistics describe the whole query, so every row runs
        return Long.MAX_VALUE;
    }

    @Override
    public boolean process(Batch input, OperatorOutput output)
    {
        return true;
    }

    @Override
    public void finish(OperatorOutput output)
    {
        TaskId taskId = context.taskId();
        while (true) {
            QueryInfo queryInfo = queryPerformanceFetcher.getQueryInfo(taskId.queryId());
            checkState(queryInfo.getStages().isPresent(), "Stages information is missing");
            StagesInfo stages = queryInfo.getStages().get();
            checkState(stages.getOutputStage().subStages().size() == 1, "Expected one sub stage of explain node");
            if (stages.getSubStagesDeep(taskId.stageId()).stream().allMatch(StageInfo::isFinalStageInfo)) {
                String plan = textDistributedPlan(
                        stages.getSubStagesDeepTopological(stages.getOutputStageId(), false),
                        queryInfo.getQueryStats(),
                        metadata,
                        functionManager,
                        context.session(),
                        verbose,
                        version);
                BlockBuilder builder = VARCHAR.createBlockBuilder(null, 1);
                VARCHAR.writeString(builder, plan);
                context.emitOwned(output, new Page(builder.build()));
                return;
            }
            // Final task stats reach the coordinator asynchronously, after the tasks finish
            context.await(Futures.scheduleAsync(Futures::immediateVoidFuture, 100, MILLISECONDS, context.timeoutExecutor()), OPERATOR);
        }
    }
}
