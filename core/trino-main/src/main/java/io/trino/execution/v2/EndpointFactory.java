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

import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.trino.plugin.base.util.UncheckedCloseable;
import io.trino.sql.planner.plan.PlanNodeId;

import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.stream.IntStream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static java.util.Objects.requireNonNull;

/**
 * A pipeline owns one source factory and one sink factory. Creating an
 * endpoint acquires its share of any shared state before the factory can
 * close. Defer waits and IO to the driver thread after creation.
 */
public final class EndpointFactory<T extends UncheckedCloseable>
        implements UncheckedCloseable
{
    private final int operatorId;
    private final PlanNodeId planNodeId;
    private final String name;
    private final Function<ExecutionContext, T> factory;
    private final Runnable onClose;

    @GuardedBy("this")
    private boolean closed;

    public EndpointFactory(int operatorId, PlanNodeId planNodeId, String name, Function<ExecutionContext, T> factory)
    {
        this(operatorId, planNodeId, name, factory, () -> {});
    }

    public EndpointFactory(int operatorId, PlanNodeId planNodeId, String name, Function<ExecutionContext, T> factory, Runnable onClose)
    {
        checkArgument(operatorId >= 0, "operatorId is negative");
        this.operatorId = operatorId;
        this.planNodeId = requireNonNull(planNodeId, "planNodeId is null");
        this.name = requireNonNull(name, "name is null");
        this.factory = requireNonNull(factory, "factory is null");
        this.onClose = requireNonNull(onClose, "onClose is null");
    }

    /**
     * Views that each create endpoints of this factory, for pipelines that share it. Each
     * pipeline closes its own view, and this factory closes once every view has closed.
     */
    public static <T extends UncheckedCloseable> List<EndpointFactory<T>> views(EndpointFactory<T> factory, int count)
    {
        checkArgument(count > 0, "count is not positive");
        AtomicInteger open = new AtomicInteger(count);
        return IntStream.range(0, count)
                .mapToObj(_ -> new EndpointFactory<>(factory.operatorId, factory.planNodeId, factory.name, factory::create, () -> {
                    if (open.decrementAndGet() == 0) {
                        factory.close();
                    }
                }))
                .collect(toImmutableList());
    }

    public int operatorId()
    {
        return operatorId;
    }

    public PlanNodeId planNodeId()
    {
        return planNodeId;
    }

    public String name()
    {
        return name;
    }

    public synchronized T create(ExecutionContext context)
    {
        checkState(!closed, "Endpoint factory is closed");
        return requireNonNull(factory.apply(requireNonNull(context, "context is null")), "factory returned null");
    }

    /**
     * Called by the pipeline when no more drivers can bind. Existing endpoints
     * retain their own resources and may continue receiving input.
     */
    @Override
    public void close()
    {
        synchronized (this) {
            if (closed) {
                return;
            }
            closed = true;
        }
        onClose.run();
    }
}
