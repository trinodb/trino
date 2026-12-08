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
package io.trino.operator.join;

import com.google.common.collect.ImmutableList;
import io.airlift.units.DataSize;
import io.trino.operator.DriverContext;
import io.trino.operator.Operator;
import io.trino.operator.OperatorContext;
import io.trino.operator.OperatorFactory;
import io.trino.operator.RuntimeConstraintCollectionLimits;
import io.trino.operator.RuntimeConstraintRequest;
import io.trino.operator.RuntimeConstraintSourceOperator;
import io.trino.operator.RuntimeConstraintWiringContext;
import io.trino.operator.TaskRuntimeConstraintManager;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.gen.JoinFilterFunctionCompiler.JoinFilterFunctionFactory;
import io.trino.sql.ir.ComparisonOperator;
import io.trino.sql.planner.LocalRuntimeConstraintConsumer;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.runtimeconstraint.DistributedCompletionPolicy;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintWiringReport.CollectedConstraint;
import io.trino.sql.planner.runtimeconstraint.RuntimeMembershipPayload;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.stream.IntStream;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static java.util.Objects.requireNonNull;

/// The runtime constraints collected by a hash build: equality with every join key and the comparisons of the join filter.
/// Shared by the spilling and non-spilling hash build operator factories.
public final class HashBuildRuntimeConstraintSource
{
    public static final RuntimeConstraintCollectionLimits DEFAULT_LIMITS = new RuntimeConstraintCollectionLimits(
            50_000,
            DataSize.of(4, DataSize.Unit.MEGABYTE),
            100_000,
            DataSize.of(5, DataSize.Unit.MEGABYTE));

    private final PlanNodeId planNodeId;
    private final JoinBridgeManager<?> joinBridgeManager;
    private final Supplier<List<Type>> buildTypes;
    private final List<Integer> outputChannels;
    private final List<Integer> hashChannels;
    private final Optional<JoinFilterFunctionFactory> filterFunctionFactory;
    private final RuntimeConstraintCollectionLimits limits;
    private final TypeOperators typeOperators;
    private final DistributedCompletionPolicy completionPolicy;
    private final AtomicReference<TaskRuntimeConstraintManager> manager = new AtomicReference<>();

    private LocalRuntimeConstraintConsumer consumer;
    private RuntimeConstraintWiringContext wiringContext;
    private boolean collectionRelocated;

    public HashBuildRuntimeConstraintSource(
            PlanNodeId planNodeId,
            JoinBridgeManager<?> joinBridgeManager,
            Supplier<List<Type>> buildTypes,
            List<Integer> outputChannels,
            List<Integer> hashChannels,
            Optional<JoinFilterFunctionFactory> filterFunctionFactory,
            RuntimeConstraintCollectionLimits limits,
            TypeOperators typeOperators,
            DistributedCompletionPolicy completionPolicy)
    {
        this.planNodeId = requireNonNull(planNodeId, "planNodeId is null");
        this.joinBridgeManager = requireNonNull(joinBridgeManager, "joinBridgeManager is null");
        this.buildTypes = requireNonNull(buildTypes, "buildTypes is null");
        this.outputChannels = ImmutableList.copyOf(requireNonNull(outputChannels, "outputChannels is null"));
        this.hashChannels = ImmutableList.copyOf(requireNonNull(hashChannels, "hashChannels is null"));
        this.filterFunctionFactory = requireNonNull(filterFunctionFactory, "filterFunctionFactory is null");
        this.limits = requireNonNull(limits, "limits is null");
        this.typeOperators = requireNonNull(typeOperators, "typeOperators is null");
        this.completionPolicy = requireNonNull(completionPolicy, "completionPolicy is null");
    }

    /// Creates the collector of a build operator, or returns null when the build collects nothing itself.
    public synchronized Operator createCollector(DriverContext driverContext, OperatorContext operatorContext)
    {
        TaskRuntimeConstraintManager taskManager = driverContext.getPipelineContext().getTaskContext().getRuntimeConstraintManager();
        manager.compareAndSet(null, taskManager);
        checkState(manager.get() == taskManager, "runtime constraint manager changed");
        if (collectionRelocated) {
            return null;
        }
        initializeConsumer();
        List<Integer> channels = channels();
        if (channels.isEmpty()) {
            return null;
        }
        List<Type> types = buildTypes.get();
        return RuntimeConstraintSourceOperator.createCollector(
                operatorContext,
                requireNonNull(consumer, "consumer is not initialized"),
                IntStream.range(0, channels.size())
                        .mapToObj(index -> new RuntimeConstraintSourceOperator.Channel(types.get(channels.get(index)), channels.get(index)))
                        .toList(),
                limits.maxDistinctValues(),
                limits.maxFilterSize(),
                limits.minMaxCollectionLimit(),
                typeOperators);
    }

    public synchronized void noMoreOperators(int operatorCount)
    {
        if (consumer != null && operatorCount > 0) {
            consumer.setPartitionCount(operatorCount);
        }
    }

    public synchronized void completeWiring(RuntimeConstraintWiringContext context)
    {
        wiringContext = requireNonNull(context, "context is null");
        if (collectionRelocated) {
            return;
        }
        List<Integer> channels = channels();
        if (channels.isEmpty()) {
            return;
        }
        List<Type> types = buildTypes.get();
        context.registerBuildSource(
                planNodeId,
                requests().stream()
                        .map(request -> new CollectedConstraint(request.constraintId(), request.operator(), request.nullAllowed(), channels.indexOf(request.channel())))
                        .toList(),
                channels.stream().map(types::get).toList(),
                completionPolicy);
        initializeConsumer();
    }

    public void propagate(OperatorFactory factory, RuntimeConstraintRequest request, Consumer<RuntimeConstraintRequest> input, RuntimeConstraintWiringContext context)
    {
        // channels after the output channels address the join keys, see LookupJoinOperatorFactory
        if (!request.isConstraint() || !request.channelsMatch(channel -> channel < outputChannels.size() + hashChannels.size())) {
            context.stop(factory, request);
            return;
        }
        input.accept(request.mapChannels(channel -> channel < outputChannels.size() ? outputChannels.get(channel) : hashChannels.get(channel - outputChannels.size())));
    }

    public void registerInput(Consumer<List<RuntimeConstraintRequest>> requests, RuntimeConstraintWiringContext context)
    {
        context.registerLocalConsumer(joinBridgeManager, requests);
    }

    /// With task retries the build source collects the constraints, see [RuntimeConstraintWiringContext#isTaskRetry].
    public synchronized List<RuntimeConstraintRequest> getInputRuntimeConstraints(RuntimeConstraintWiringContext context)
    {
        if (!context.isTaskRetry()) {
            return ImmutableList.of();
        }
        collectionRelocated = true;
        return requests();
    }

    private List<Integer> channels()
    {
        return requests().stream().map(RuntimeConstraintRequest::channel).distinct().toList();
    }

    private List<RuntimeConstraintRequest> requests()
    {
        List<Type> types = buildTypes.get();
        boolean replicated = completionPolicy == DistributedCompletionPolicy.EQUIVALENT_REPLICAS;
        List<RuntimeConstraintRequest> requests = new ArrayList<>();
        for (int channel : hashChannels) {
            requests.add(RuntimeConstraintRequest.collection(
                    RuntimeConstraintRequest.joinConstraintId(planNodeId, requests.size()),
                    channel,
                    ComparisonOperator.EQUAL,
                    false,
                    types.get(channel),
                    replicated));
        }
        for (RuntimeConstraintComparison comparison : filterFunctionFactory.stream()
                .flatMap(factory -> factory.getRuntimeConstraintComparisons().stream())
                .toList()) {
            requests.add(RuntimeConstraintRequest.collection(
                    RuntimeConstraintRequest.joinConstraintId(planNodeId, requests.size()),
                    comparison.buildChannel(),
                    comparison.operator(),
                    comparison.nullAllowed(),
                    types.get(comparison.buildChannel()),
                    replicated));
        }
        return ImmutableList.copyOf(requests);
    }

    private void contribute(RuntimeMembershipPayload payload)
    {
        TaskRuntimeConstraintManager taskManager = manager.get();
        RuntimeConstraintWiringContext context;
        synchronized (this) {
            context = wiringContext;
        }
        // an abandoned build can contribute before any of its operators is created
        if (taskManager != null) {
            taskManager.addContribution(planNodeId, payload);
        }
        else {
            requireNonNull(context, "runtime constraint source is not wired").addContribution(planNodeId, payload);
        }
    }

    private void initializeConsumer()
    {
        if (consumer != null || channels().isEmpty()) {
            return;
        }
        List<Type> types = buildTypes.get();
        List<Integer> channels = channels();
        consumer = new LocalRuntimeConstraintConsumer(
                channels,
                channels.stream().map(types::get).toList(),
                this::contribute,
                limits.maxSizePerOperator());
        // like the partitioned dynamic filters of LocalExecutionPlanner, a partitioned build that stops early has no rows to admit
        if (completionPolicy != DistributedCompletionPolicy.EQUIVALENT_REPLICAS && joinBridgeManager.isBuildNotNeededAfterProbe()) {
            joinBridgeManager.whenDestroyed().addListener(consumer::abandonCollection, directExecutor());
        }
    }
}
