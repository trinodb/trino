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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.trino.Session;
import io.trino.execution.TaskId;
import io.trino.sql.planner.plan.PlanFragmentId;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintId;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintPayload;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintSnapshot;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintWiringReport;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.sql.planner.runtimeconstraint.RuntimeConstraintHub.dynamicBindingId;
import static io.trino.sql.planner.runtimeconstraint.RuntimeConstraintHub.dynamicGroupId;
import static java.util.Objects.requireNonNull;

/// How the operators of a task take part in runtime constraints, which the task's runtime constraint manager reports to the
/// coordinator. A request travels from the operator that originates it toward the operators producing the rows it
/// constrains: across a local exchange to the pipelines feeding the exchange, and across a remote exchange, as a request the
/// task reports, to the tasks of the fragments producing its rows. There only the fragment's output consumes it, by
/// subscribing to its constraint. A build registers the source of the values it contributes, and contributes them here.
///
/// A task is wired only when its query filters partitioned joins with Bloom filters and runs without retries, so the
/// operators of every other task never see a request.
@ThreadSafe
public final class RuntimeConstraintWiringContext
{
    private final TaskRuntimeConstraintManager manager;
    private final Session session;
    // the output routes one request at a time, so a repeated request finds the subscription of the first one complete
    private final Object outputLock = new Object();

    @GuardedBy("this")
    private final Map<Object, Set<RuntimeConstraintRequest>> localRequests = new HashMap<>();
    @GuardedBy("this")
    private final Map<Object, List<Consumer<List<RuntimeConstraintRequest>>>> localConsumers = new HashMap<>();
    @GuardedBy("this")
    private final Set<RuntimeConstraintId> subscribedConstraints = new HashSet<>();
    @GuardedBy("this")
    private final List<StoppedRequest> stoppedRequests = new ArrayList<>();
    // the constraints whose requests leave the task through a remote exchange
    @GuardedBy("this")
    private final Set<RuntimeConstraintId> remoteConstraints = new HashSet<>();
    @GuardedBy("this")
    private final List<Runnable> wiredListeners = new ArrayList<>();
    @GuardedBy("this")
    private boolean wired;

    public RuntimeConstraintWiringContext(TaskRuntimeConstraintManager manager, Session session)
    {
        this.manager = requireNonNull(manager, "manager is null");
        this.session = requireNonNull(session, "session is null");
    }

    /// The session of the task being wired.
    public Session session()
    {
        return session;
    }

    /// The task being wired, whose partition a source's contributions belong to.
    public TaskId taskId()
    {
        return manager.taskId();
    }

    /// Reports a source of the task's contributions, which the coordinator unions with those of the other partitions of the
    /// task's stage. An operator registers its source while the task is planned, as the task reports its wiring only in
    /// its task info.
    public void registerSource(RuntimeConstraintWiringReport.Source source)
    {
        manager.registerSource(requireNonNull(source, "source is null"));
    }

    /// Contributes the value of the task's partition to the constraints of a registered source.
    public void addContribution(RuntimeConstraintWiringReport.Source source, RuntimeConstraintPayload payload)
    {
        requireNonNull(source, "source is null");
        manager.addContribution(
                dynamicGroupId(source.sourceId(), source.discriminator()),
                dynamicBindingId(source.sourceId(), source.discriminator()),
                payload,
                source.maxRetainedBytes());
    }

    /// Reports a request on the rows a remote exchange receives, which the coordinator sends to the tasks of the fragments
    /// producing them.
    public void bindRemoteSource(List<PlanFragmentId> sourceFragmentIds, RuntimeConstraintRequest request)
    {
        manager.addRemoteRequest(new RuntimeConstraintWiringReport.RemoteRequest(sourceFragmentIds, request));
        synchronized (this) {
            remoteConstraints.add(request.constraintId());
        }
    }

    /// Runs `listener` once every pipeline of the task is wired, when the requests that leave the task are known.
    public void whenWired(Runnable listener)
    {
        requireNonNull(listener, "listener is null");
        synchronized (this) {
            if (!wired) {
                wiredListeners.add(listener);
                return;
            }
        }
        listener.run();
    }

    /// Whether a request for the constraint leaves the task for the tasks producing the rows it constrains. Only then can
    /// a contribution to the constraint filter any row, and the task knows it once it is wired.
    public synchronized boolean isRequestedRemotely(RuntimeConstraintId constraintId)
    {
        return remoteConstraints.contains(requireNonNull(constraintId, "constraintId is null"));
    }

    /// Hands a request on the rows a local exchange delivers to every pipeline feeding the exchange, whether it registers
    /// before or after.
    public void bindLocalSource(Object exchange, RuntimeConstraintRequest request)
    {
        requireNonNull(exchange, "exchange is null");
        requireNonNull(request, "request is null");
        List<Consumer<List<RuntimeConstraintRequest>>> consumers;
        synchronized (this) {
            if (!localRequests.computeIfAbsent(exchange, _ -> new LinkedHashSet<>()).add(request)) {
                return;
            }
            consumers = ImmutableList.copyOf(localConsumers.getOrDefault(exchange, ImmutableList.of()));
        }
        for (Consumer<List<RuntimeConstraintRequest>> consumer : consumers) {
            consumer.accept(ImmutableList.of(request));
        }
    }

    /// Makes `consumer`, a pipeline feeding the local exchange, receive the requests on the exchange's rows.
    public void registerLocalConsumer(Object exchange, Consumer<List<RuntimeConstraintRequest>> consumer)
    {
        requireNonNull(exchange, "exchange is null");
        requireNonNull(consumer, "consumer is null");
        List<RuntimeConstraintRequest> pending;
        synchronized (this) {
            localConsumers.computeIfAbsent(exchange, _ -> new ArrayList<>()).add(consumer);
            pending = ImmutableList.copyOf(localRequests.getOrDefault(exchange, ImmutableSet.of()));
        }
        if (!pending.isEmpty()) {
            consumer.accept(pending);
        }
    }

    /// Consumes a request at the fragment's output: the task becomes a consumer of the request's constraint, and its output
    /// applies the request. Completes with the constraint's snapshot once it is resolved.
    public CompletableFuture<RuntimeConstraintSnapshot> subscribe(RuntimeConstraintRequest request)
    {
        RuntimeConstraintId constraintId = request.constraintId();
        synchronized (this) {
            subscribedConstraints.add(constraintId);
        }
        manager.registerConsumer(constraintId);
        return manager.waitForUpdate(constraintId, 0);
    }

    /// Makes the last operators of the task's output drivers the consumers of the requests the coordinator sends the task,
    /// as [#registerOutput(Consumer)] does for `output`.
    public void registerOutput(List<DriverFactory> outputDrivers)
    {
        // the output drivers release their other operator factories once they create no more drivers
        List<OperatorFactory> outputs = requireNonNull(outputDrivers, "outputDrivers is null").stream()
                .map(driver -> requireNonNull(driver.getOperatorFactories(), "output is not planned").getLast())
                .collect(toImmutableList());
        registerOutput(request -> {
            for (OperatorFactory output : outputs) {
                output.propagateRuntimeConstraint(request, inputRequest -> stop(output, inputRequest), this);
            }
        });
    }

    /// Makes `output` the consumer of the requests the coordinator sends the task.
    /// The output applies a request once it subscribes to the request's constraint, and rejects it otherwise; a
    /// request goes no further than the output. The task registers its output once every pipeline is wired, before it
    /// receives any request, so no later request reaches a local exchange, and the routes through the task's local
    /// exchanges are dropped. This completes the task's wiring. The coordinator may send a request again, so routing a
    /// request twice must leave the output as routing it once does.
    public void registerOutput(Consumer<RuntimeConstraintRequest> output)
    {
        requireNonNull(output, "output is null");
        List<Runnable> listeners;
        synchronized (this) {
            localRequests.clear();
            localConsumers.clear();
            wired = true;
            listeners = ImmutableList.copyOf(wiredListeners);
            wiredListeners.clear();
        }
        for (Runnable listener : listeners) {
            listener.run();
        }
        manager.registerOutputWiring(request -> {
            synchronized (outputLock) {
                output.accept(request);
                synchronized (this) {
                    return subscribedConstraints.contains(request.constraintId());
                }
            }
        });
    }

    public void stop(OperatorFactory operatorFactory, RuntimeConstraintRequest request)
    {
        stop(operatorFactory.getClass().getSimpleName(), request);
    }

    /// The operator cannot route the request, so it constrains nothing below the operator.
    public synchronized void stop(String operatorType, RuntimeConstraintRequest request)
    {
        stoppedRequests.add(new StoppedRequest(operatorType, request));
    }

    @VisibleForTesting
    public synchronized List<StoppedRequest> getStoppedRequests()
    {
        return ImmutableList.copyOf(stoppedRequests);
    }

    public record StoppedRequest(String operatorType, RuntimeConstraintRequest request)
    {
        public StoppedRequest
        {
            requireNonNull(operatorType, "operatorType is null");
            requireNonNull(request, "request is null");
        }
    }
}
