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
package io.trino.server;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import com.google.inject.Inject;
import io.trino.Session;
import io.trino.execution.DynamicFilterConfig;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.operator.RuntimeConstraintRequest;
import io.trino.server.remotetask.RuntimeConstraintContributionSink;
import io.trino.server.remotetask.RuntimeConstraintPayloadStore;
import io.trino.spi.QueryId;
import io.trino.sql.planner.plan.PlanFragmentId;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintContributionBatch;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintHub;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintId;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintMemoryLimit;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintSnapshot;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintStats;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintWiringReport;
import org.weakref.jmx.Flatten;
import org.weakref.jmx.Managed;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.operator.join.JoinUtils.isBloomFilterJoinEnabled;
import static io.trino.sql.planner.runtimeconstraint.RuntimeConstraintPublicationState.CLOSED;
import static java.util.Objects.requireNonNull;

/// The coordinator's end of the runtime constraints by which a partitioned join's Bloom filter reaches the tasks producing
/// its probe side. Each registered query has a hub, which unions the contributions of the join's tasks, and a broker, which
/// sends the join's request to the tasks of the fragments producing its probe side; those tasks then receive the union.
/// A fragment whose output several consumers share gets no request, because its other consumers need every row.
///
/// Only a query with Bloom filters enabled and without retries is registered. The tasks of every other query exchange
/// nothing, and every entry point treats a task of an unregistered query, or of a fragment with no constraint, as having
/// no constraint.
@ThreadSafe
public class RuntimeConstraintService
        implements RuntimeConstraintContributionSink
{
    private final RuntimeConstraintPayloadStore payloadStore;
    private final long maxSizePerFilter;
    private final long maxTotalSizePerQuery;
    private final RuntimeConstraintMemoryLimit coordinatorLimit;
    private final RuntimeConstraintStats stats = new RuntimeConstraintStats();
    private final Map<QueryId, QueryRuntimeConstraints> queries = new ConcurrentHashMap<>();

    @Inject
    public RuntimeConstraintService(DynamicFilterConfig config, RuntimeConstraintPayloadStore payloadStore)
    {
        this.payloadStore = requireNonNull(payloadStore, "payloadStore is null");
        this.maxSizePerFilter = config.getBloomFilterMaxSize().toBytes();
        this.maxTotalSizePerQuery = config.getBloomFilterMaxTotalSizePerQuery().toBytes();
        this.coordinatorLimit = new RuntimeConstraintMemoryLimit(config.getBloomFilterMaxTotalSizePerCoordinator().toBytes());
    }

    /// Registers the query when it filters partitioned joins with Bloom filters and runs without retries, so its tasks
    /// exchange runtime constraints. A query with retries never registers, since its attempts would need separate
    /// generations of constraints.
    ///
    /// @param sharedFragments fragments whose output several exchanges read. A filter holds for the join that requested it,
    ///         and would drop rows that the other consumers need, so the output of these fragments is not filtered.
    public void registerQuery(Session session, Set<PlanFragmentId> sharedFragments)
    {
        requireNonNull(sharedFragments, "sharedFragments is null");
        if (!isBloomFilterJoinEnabled(session)) {
            return;
        }
        QueryId queryId = session.getQueryId();
        queries.computeIfAbsent(queryId, _ -> {
            payloadStore.registerQuery(queryId);
            return new QueryRuntimeConstraints(
                    new RuntimeConstraintHub(
                            maxSizePerFilter,
                            maxTotalSizePerQuery,
                            coordinatorLimit,
                            stats,
                            RuntimeConstraintPayloadStore::publishedForm),
                    sharedFragments);
        });
    }

    /// Releases everything the coordinator holds for the query once it finishes, fails, or is canceled.
    public void removeQuery(QueryId queryId)
    {
        QueryRuntimeConstraints query = queries.remove(requireNonNull(queryId, "queryId is null"));
        // the served copies go before the hub frees the coordinator memory they were charged to
        payloadStore.removeQuery(queryId);
        if (query != null) {
            query.hub().close();
        }
    }

    public boolean isQueryRegistered(QueryId queryId)
    {
        return queries.containsKey(requireNonNull(queryId, "queryId is null"));
    }

    @Override
    public void addTaskRuntimeConstraintContributions(TaskId taskId, RuntimeConstraintContributionBatch batch)
    {
        query(taskId).ifPresent(query -> query.hub().acceptContributions(taskId, batch));
    }

    @Override
    public void taskRuntimeConstraintContributionsUndeliverable(TaskId taskId)
    {
        query(taskId).ifPresent(query -> query.hub().contributionsUndeliverable(taskId));
    }

    public void taskRuntimeConstraintContributionsFinished(TaskId taskId, long sequence)
    {
        query(taskId).ifPresent(query -> query.hub().taskContributionsFinished(taskId, sequence));
    }

    /// The constraints that earlier tasks of the fragment reported their output applied. Every task of a fragment has the
    /// same output, so a new task can receive them before its own report.
    public Set<RuntimeConstraintId> findAppliedRuntimeConstraints(TaskId taskId, PlanFragmentId fragmentId)
    {
        return query(taskId)
                .map(query -> query.broker().findAppliedConstraints(fragmentId))
                .orElse(ImmutableSet.of());
    }

    /// Sends the task every request for its fragment's output, now and as other tasks report them.
    public void registerTaskRuntimeConstraintWiring(TaskId taskId, PlanFragmentId fragmentId, Consumer<List<RuntimeConstraintRequest>> consumer)
    {
        query(taskId).ifPresent(query -> query.broker().register(taskId, fragmentId, consumer));
    }

    public void taskRuntimeConstraintWiringFinished(TaskId taskId, PlanFragmentId fragmentId)
    {
        query(taskId).ifPresent(query -> query.broker().unregister(taskId, fragmentId));
    }

    /// Applies a task's wiring report: registers its sources, sends its remote requests to the tasks of the fragments
    /// producing their rows, except shared ones, and records the requests its output applied.
    public void addTaskRuntimeConstraintWiring(TaskId taskId, PlanFragmentId fragmentId, RuntimeConstraintWiringReport report)
    {
        requireNonNull(report, "report is null");
        query(taskId).ifPresent(query -> {
            for (RuntimeConstraintWiringReport.Source source : report.sources()) {
                query.hub().registerSource(taskId, source);
            }
            query.broker().recordApplied(fragmentId, report.appliedOutputRequests());
            for (RuntimeConstraintWiringReport.RemoteRequest remoteRequest : report.remoteRequests()) {
                for (PlanFragmentId sourceFragmentId : remoteRequest.sourceFragmentIds()) {
                    if (!query.sharedFragments().contains(sourceFragmentId)) {
                        query.broker().add(sourceFragmentId, remoteRequest.request());
                    }
                }
            }
        });
    }

    /// Hands `consumer` the terminal snapshot of each constraint. A task of an unregistered query gets each one closed.
    public void registerRuntimeConstraintConsumer(TaskId taskId, Set<RuntimeConstraintId> constraintIds, Consumer<List<RuntimeConstraintSnapshot>> consumer)
    {
        requireNonNull(constraintIds, "constraintIds is null");
        requireNonNull(consumer, "consumer is null");
        Optional<QueryRuntimeConstraints> query = query(taskId);
        if (query.isEmpty()) {
            consumer.accept(constraintIds.stream()
                    .map(constraintId -> RuntimeConstraintSnapshot.terminal(constraintId, 0, 1, CLOSED))
                    .collect(toImmutableList()));
            return;
        }
        for (RuntimeConstraintId constraintId : constraintIds) {
            // a constraint changes only once, from pending to terminal
            query.get().hub().waitForUpdate(constraintId, 0).thenAccept(snapshot -> consumer.accept(ImmutableList.of(snapshot)));
        }
    }

    /// The stage can schedule no more tasks, so the partitions whose contributions its sources' unions wait for are known.
    public void stageCannotScheduleMoreTasks(StageId stageId, int numberOfTasks)
    {
        requireNonNull(stageId, "stageId is null");
        QueryRuntimeConstraints query = queries.get(stageId.queryId());
        if (query != null) {
            query.hub().sealProducerStage(
                    RuntimeConstraintHub.fragmentId(stageId),
                    IntStream.range(0, numberOfTasks).boxed().collect(toImmutableSet()));
        }
    }

    /// The bytes the coordinator holds for the runtime constraints of all its queries, which count toward the limit they
    /// share.
    @Managed
    public long getReservedBytes()
    {
        return coordinatorLimit.getReservedBytes();
    }

    @Managed
    @Flatten
    public RuntimeConstraintStats getStats()
    {
        return stats;
    }

    private Optional<QueryRuntimeConstraints> query(TaskId taskId)
    {
        return Optional.ofNullable(queries.get(requireNonNull(taskId, "taskId is null").queryId()));
    }

    private record QueryRuntimeConstraints(RuntimeConstraintHub hub, Set<PlanFragmentId> sharedFragments, RuntimeConstraintWiringBroker broker)
    {
        private QueryRuntimeConstraints(RuntimeConstraintHub hub, Set<PlanFragmentId> sharedFragments)
        {
            this(hub, ImmutableSet.copyOf(sharedFragments), new RuntimeConstraintWiringBroker());
        }
    }

    /// Remembers the requests for each fragment's output, sends them to every task of the fragment, and remembers which
    /// constraints the fragment's output applied.
    private static final class RuntimeConstraintWiringBroker
    {
        @GuardedBy("this")
        private final Map<PlanFragmentId, Set<RuntimeConstraintRequest>> requests = new HashMap<>();
        @GuardedBy("this")
        private final Map<PlanFragmentId, Map<TaskId, Consumer<List<RuntimeConstraintRequest>>>> consumers = new HashMap<>();
        @GuardedBy("this")
        private final Map<PlanFragmentId, Set<RuntimeConstraintId>> appliedConstraints = new HashMap<>();

        public void add(PlanFragmentId fragmentId, RuntimeConstraintRequest request)
        {
            List<Consumer<List<RuntimeConstraintRequest>>> listeners;
            synchronized (this) {
                if (!requests.computeIfAbsent(fragmentId, _ -> new HashSet<>()).add(request)) {
                    return;
                }
                listeners = ImmutableList.copyOf(consumers.getOrDefault(fragmentId, Map.of()).values());
            }
            for (Consumer<List<RuntimeConstraintRequest>> listener : listeners) {
                listener.accept(ImmutableList.of(request));
            }
        }

        public void register(TaskId taskId, PlanFragmentId fragmentId, Consumer<List<RuntimeConstraintRequest>> consumer)
        {
            List<RuntimeConstraintRequest> pending;
            synchronized (this) {
                consumers.computeIfAbsent(fragmentId, _ -> new HashMap<>()).put(taskId, consumer);
                pending = ImmutableList.copyOf(requests.getOrDefault(fragmentId, Set.of()));
            }
            if (!pending.isEmpty()) {
                consumer.accept(pending);
            }
        }

        public synchronized void unregister(TaskId taskId, PlanFragmentId fragmentId)
        {
            Map<TaskId, Consumer<List<RuntimeConstraintRequest>>> fragmentConsumers = consumers.get(fragmentId);
            if (fragmentConsumers != null) {
                fragmentConsumers.remove(taskId);
            }
        }

        public synchronized void recordApplied(PlanFragmentId fragmentId, List<RuntimeConstraintRequest> appliedRequests)
        {
            for (RuntimeConstraintRequest request : appliedRequests) {
                appliedConstraints.computeIfAbsent(fragmentId, _ -> new HashSet<>()).add(request.constraintId());
            }
        }

        public synchronized Set<RuntimeConstraintId> findAppliedConstraints(PlanFragmentId fragmentId)
        {
            return ImmutableSet.copyOf(appliedConstraints.getOrDefault(fragmentId, Set.of()));
        }
    }
}
