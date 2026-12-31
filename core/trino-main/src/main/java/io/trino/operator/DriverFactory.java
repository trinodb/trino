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
package io.trino.operator;

import com.google.common.collect.ImmutableList;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.trino.execution.TaskPipeline;
import io.trino.plugin.base.util.UncheckedCloser;
import io.trino.sql.planner.plan.PlanNodeId;
import jakarta.annotation.Nullable;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static java.util.Objects.requireNonNull;

public class DriverFactory
        implements TaskPipeline
{
    private final int pipelineId;
    private final boolean inputDriver;
    private final boolean outputDriver;
    private final Optional<PlanNodeId> sourceId;
    private final OptionalInt driverInstances;

    // must synchronize between createDriver() and noMoreDrivers(), but isNoMoreDrivers() is safe without synchronizing
    @GuardedBy("this")
    private volatile boolean noMoreDrivers;
    private volatile List<OperatorFactory> operatorFactories;

    public DriverFactory(int pipelineId, boolean inputDriver, boolean outputDriver, List<OperatorFactory> operatorFactories, OptionalInt driverInstances)
    {
        this.pipelineId = pipelineId;
        this.inputDriver = inputDriver;
        this.outputDriver = outputDriver;
        this.operatorFactories = ImmutableList.copyOf(requireNonNull(operatorFactories, "operatorFactories is null"));
        checkArgument(!operatorFactories.isEmpty(), "There must be at least one operator");
        this.driverInstances = requireNonNull(driverInstances, "driverInstances is null");

        List<PlanNodeId> sourceIds = operatorFactories.stream()
                .filter(SourceOperatorFactory.class::isInstance)
                .map(SourceOperatorFactory.class::cast)
                .map(SourceOperatorFactory::getSourceId)
                .collect(toImmutableList());
        checkArgument(sourceIds.size() <= 1, "Expected at most one source operator in driver factory, but found %s", sourceIds);
        this.sourceId = sourceIds.isEmpty() ? Optional.empty() : Optional.of(sourceIds.get(0));
    }

    @Override
    public int getPipelineId()
    {
        return pipelineId;
    }

    @Override
    public boolean isInputDriver()
    {
        return inputDriver;
    }

    @Override
    public boolean isOutputDriver()
    {
        return outputDriver;
    }

    /**
     * return the sourceId of this DriverFactory.
     * A DriverFactory doesn't always have source node.
     * For example, ValuesNode is not a source node.
     */
    @Override
    public Optional<PlanNodeId> getSourceId()
    {
        return sourceId;
    }

    @Override
    public OptionalInt getDriverInstances()
    {
        return driverInstances;
    }

    /// Wires the pipeline's runtime constraints while the task is planned, before the pipeline creates any driver. Routes the
    /// requests that the pipeline's operators originate from operator to operator toward the first, which stops what
    /// reaches it. The pipeline's last operator may hand the pipeline requests that reach it while the task's other
    /// pipelines are wired; a pipeline that registers after a request reached its local exchange receives it when it
    /// registers, so every such request is routed by the time every pipeline of the task is wired. Every pipeline of the
    /// task is wired on the thread that plans it, so wiring takes no lock.
    public void initializeRuntimeConstraints(RuntimeConstraintWiringContext context)
    {
        requireNonNull(context, "context is null");
        List<OperatorFactory> operatorFactories = plannedOperatorFactories();
        operatorFactories.getLast().registerRuntimeConstraintInput(requests -> propagateRuntimeConstraints(requests, context), context);
        List<RuntimeConstraintRequest> pending = ImmutableList.of();
        for (OperatorFactory operatorFactory : operatorFactories.reversed()) {
            ImmutableList.Builder<RuntimeConstraintRequest> inputRequests = ImmutableList.builder();
            for (RuntimeConstraintRequest request : pending) {
                operatorFactory.propagateRuntimeConstraint(request, inputRequests::add, context);
            }
            inputRequests.addAll(operatorFactory.getInputRuntimeConstraints());
            pending = inputRequests.build();
        }
        stopAtInput(pending, context);
    }

    /// Completes the wiring of the pipeline's operators once every pipeline of the task is wired, so an operator knows
    /// where the requests of the task went, such as whether its own leave the task.
    public void completeRuntimeConstraintWiring(RuntimeConstraintWiringContext context)
    {
        requireNonNull(context, "context is null");
        for (OperatorFactory operatorFactory : plannedOperatorFactories()) {
            operatorFactory.completeRuntimeConstraintWiring(context);
        }
    }

    /// Routes requests on the pipeline's output from operator to operator toward the first, which stops what reaches it.
    private void propagateRuntimeConstraints(List<RuntimeConstraintRequest> requests, RuntimeConstraintWiringContext context)
    {
        List<OperatorFactory> operatorFactories = plannedOperatorFactories();
        List<RuntimeConstraintRequest> pending = ImmutableList.copyOf(requests);
        for (OperatorFactory operatorFactory : operatorFactories.reversed()) {
            ImmutableList.Builder<RuntimeConstraintRequest> inputRequests = ImmutableList.builder();
            for (RuntimeConstraintRequest request : pending) {
                operatorFactory.propagateRuntimeConstraint(request, inputRequests::add, context);
            }
            pending = inputRequests.build();
        }
        stopAtInput(pending, context);
    }

    private List<OperatorFactory> plannedOperatorFactories()
    {
        // the pipeline releases its operator factories once it creates no more drivers, as it does without runtime constraints
        List<OperatorFactory> operatorFactories = this.operatorFactories;
        checkState(operatorFactories != null, "runtime constraints are wired only while the task is planned");
        return operatorFactories;
    }

    private static void stopAtInput(List<RuntimeConstraintRequest> requests, RuntimeConstraintWiringContext context)
    {
        // a request on the pipeline's input has nowhere to go
        for (RuntimeConstraintRequest request : requests) {
            context.stop(request);
        }
    }

    @Nullable
    public List<OperatorFactory> getOperatorFactories()
    {
        return operatorFactories;
    }

    public Driver createDriver(DriverContext driverContext)
    {
        requireNonNull(driverContext, "driverContext is null");
        List<Operator> operators = new ArrayList<>(operatorFactories.size());
        try {
            synchronized (this) {
                // must check noMoreDrivers after acquiring the lock
                checkState(!noMoreDrivers, "noMoreDrivers is already set");
                for (OperatorFactory operatorFactory : operatorFactories) {
                    Operator operator = operatorFactory.createOperator(driverContext);
                    operators.add(operator);
                }
            }
            // Driver creation can continue without holding the lock
            return Driver.createDriver(driverContext, operators);
        }
        catch (Throwable failure) {
            for (Operator operator : operators) {
                try {
                    operator.close();
                }
                catch (Throwable closeFailure) {
                    if (failure != closeFailure) {
                        failure.addSuppressed(closeFailure);
                    }
                }
            }
            for (OperatorContext operatorContext : driverContext.getOperatorContexts()) {
                try {
                    operatorContext.destroy();
                }
                catch (Throwable destroyFailure) {
                    if (failure != destroyFailure) {
                        failure.addSuppressed(destroyFailure);
                    }
                }
            }
            driverContext.failed(failure);
            throw failure;
        }
    }

    @Override
    public synchronized void noMoreDrivers()
    {
        if (noMoreDrivers) {
            return;
        }
        try (var closer = UncheckedCloser.create()) {
            // The closer runs in reverse registration order, so register in reverse to close the operators in plan order
            for (OperatorFactory operatorFactory : operatorFactories.reversed()) {
                closer.register(operatorFactory::noMoreOperators);
            }
        }
        finally {
            operatorFactories = null;
            noMoreDrivers = true;
        }
    }

    // no need to synchronize when just checking the boolean flag
    @Override
    @SuppressWarnings("GuardedBy")
    public boolean isNoMoreDrivers()
    {
        return noMoreDrivers;
    }
}
