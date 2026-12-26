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

import io.opentelemetry.api.trace.Span;
import io.trino.execution.v2.DriverControl.TimingPhase;
import io.trino.execution.v2.memory.DriverMemoryLease;
import io.trino.execution.v2.memory.V2TaskMemory;
import io.trino.metadata.Split;
import io.trino.operator.DriverContext;
import io.trino.plugin.base.util.UncheckedCloseable;
import io.trino.plugin.base.util.UncheckedCloser;
import io.trino.sql.planner.plan.PlanNodeId;

import java.util.List;
import java.util.Optional;
import java.util.function.Consumer;

import static java.util.Objects.requireNonNull;

public final class Driver
{
    private Driver() {}

    /**
     * The caller owns admission, cancellation, the control and driver context.
     * Bind in physical order so driver statistics use the correct endpoints.
     * All shared state must be acquired before driverCreated closes admission.
     */
    public static void run(
            DriverContext driverContext,
            DriverControl control,
            EndpointFactory<Source> sourceFactory,
            List<OperatorFactory> operators,
            EndpointFactory<Sink> sinkFactory,
            Optional<Split> split,
            Runnable driverCreated)
    {
        run(driverContext, control, sourceFactory, operators, sinkFactory, split, driverCreated, _ -> {});
    }

    public static void run(
            DriverContext driverContext,
            DriverControl control,
            EndpointFactory<Source> sourceFactory,
            List<OperatorFactory> operators,
            EndpointFactory<Sink> sinkFactory,
            Optional<Split> split,
            Runnable driverCreated,
            Consumer<Throwable> onFailure)
    {
        run(driverContext, control, sourceFactory, operators, sinkFactory, split, driverCreated, onFailure, SpillRuntime.forTask(driverContext.getPipelineContext().getTaskContext()));
    }

    static void run(
            DriverContext driverContext,
            DriverControl control,
            EndpointFactory<Source> sourceFactory,
            List<OperatorFactory> operators,
            EndpointFactory<Sink> sinkFactory,
            Optional<Split> split,
            Runnable driverCreated,
            Consumer<Throwable> onFailure,
            SpillRuntime spillRuntime)
    {
        requireNonNull(onFailure, "onFailure is null");
        requireNonNull(spillRuntime, "spillRuntime is null");
        Span.current().addEvent("v2-driver-started");
        try (var resources = UncheckedCloser.create()) {
            V2TaskMemory taskMemory = requireNonNull(driverContext.getPipelineContext().getTaskContext().getV2TaskMemory(), "V2 task is missing attached V2TaskMemory");
            DriverMemoryLease lease = taskMemory.newDriverLease(control::isHoldingHeadroom);
            V2DriverAccounting accounting = new V2DriverAccounting(driverContext, lease);
            driverContext.setV2Accounting(accounting);
            resources.register(lease);
            resources.register(control.bindMemoryLease(lease));
            try {
                boolean timing = control.isOperatorTimingEnabled();
                OperatorChain chain = new OperatorChain(control, operators.size(), spillRuntime);
                resources.register(chain::close);
                Sink sink;
                V2OperatorStats sinkStats;
                // Release the reader before a flush can block. In particular, a
                // LIMIT may have stopped the last reader of a full exchange.
                try (var input = UncheckedCloser.create()) {
                    V2OperatorStats sourceStats = addOperator(accounting, control, sourceFactory, split.map(_ -> sourceFactory.planNodeId()));
                    input.register(sourceStats::destroy);
                    ExecutionContext sourceContext = new ExecutionContext(driverContext, sourceStats, control, chain, spillRuntime);
                    input.register(sourceContext::publishWaitMetrics);
                    Source source = registerTimedClose(input, timing, control, sourceStats, createEndpoint(timing, control, sourceStats, TimingPhase.SOURCE, sourceFactory, sourceContext));
                    chain.bind(driverContext, accounting, operators);
                    sinkStats = addOperator(accounting, control, sinkFactory, Optional.empty());
                    resources.register(sinkStats::destroy);
                    ExecutionContext sinkExecutionContext = new ExecutionContext(driverContext, sinkStats, control, chain, spillRuntime);
                    resources.register(sinkExecutionContext::publishWaitMetrics);
                    sink = registerTimedClose(resources, timing, control, sinkStats, createEndpoint(timing, control, sinkStats, TimingPhase.PROCESS, sinkFactory, sinkExecutionContext));
                    driverCreated.run();

                    control.checkpoint();
                    if (timing) {
                        control.switchOperator(sinkStats, TimingPhase.PROCESS);
                    }
                    try {
                        sink.start(source.localPartition());
                    }
                    finally {
                        if (timing) {
                            control.switchOperator(null, null);
                        }
                    }
                    if (chain.process(source, sourceContext, split, sink, sinkStats)) {
                        // Even a reader skipped before start may already have failed.
                        source.checkForFailure();
                    }
                }

                if (chain.finish()) {
                    control.checkpoint();
                    if (timing) {
                        control.switchOperator(sinkStats, TimingPhase.FINISH);
                    }
                    try {
                        sink.finish();
                    }
                    finally {
                        if (timing) {
                            control.switchOperator(null, null);
                        }
                    }
                }
                control.checkForFailure();
            }
            catch (Throwable failure) {
                // Report the driver's failure before closing the sink, which can cancel shared build
                // futures or finish a local exchange and wake other drivers before unwind completes.
                onFailure.accept(failure);
                throw failure;
            }
        }
        control.checkForFailure();
    }

    private static <T extends UncheckedCloseable> T createEndpoint(
            boolean timing,
            DriverControl control,
            V2OperatorStats operator,
            TimingPhase phase,
            EndpointFactory<T> factory,
            ExecutionContext context)
    {
        if (!timing) {
            return factory.create(context);
        }
        control.switchOperator(operator, phase);
        try {
            return factory.create(context);
        }
        finally {
            control.switchOperator(null, null);
        }
    }

    static <T extends UncheckedCloseable> T registerTimedClose(
            UncheckedCloser closer,
            boolean timing,
            DriverControl control,
            V2OperatorStats operator,
            T resource)
    {
        if (timing) {
            closer.register(() -> {
                control.switchOperator(operator, TimingPhase.FINISH);
                try {
                    resource.close();
                }
                finally {
                    control.switchOperator(null, null);
                }
            });
            return resource;
        }
        return closer.register(resource);
    }

    private static V2OperatorStats addOperator(V2DriverAccounting accounting, DriverControl control, EndpointFactory<?> factory, Optional<PlanNodeId> sourceId)
    {
        control.checkpoint();
        return accounting.addOperator(factory.operatorId(), factory.planNodeId(), sourceId, factory.name());
    }
}
