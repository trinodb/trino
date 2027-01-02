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
package io.trino.server.ha;

import com.google.common.collect.ImmutableList;
import com.google.errorprone.annotations.ThreadSafe;
import com.google.inject.Inject;
import io.airlift.http.client.HttpClient;
import io.airlift.log.Logger;
import io.trino.execution.ManagedQueryExecution;
import io.trino.execution.QueryIdGenerator;
import io.trino.execution.resourcegroups.InternalResourceGroupManager;
import io.trino.execution.resourcegroups.ResourceGroupManager;
import io.trino.node.Cohort;
import io.trino.node.InternalNode;
import io.trino.node.InternalNodeManager;
import io.trino.node.PeerCoordinator;
import io.trino.server.NodeStateManager.CurrentNodeState;
import io.trino.server.ResourceGroupInfo;
import io.trino.server.ha.AdmissionDecisions.Decision;
import io.trino.server.ha.AdmissionDecisions.QueryDecision;
import io.trino.server.ha.AdmissionReport.AdmissionRequest;
import io.trino.server.ha.AdmissionReport.ReportedQuery;
import io.trino.server.ha.AdmissionReport.ReportedState;
import io.trino.spi.QueryId;
import io.trino.spi.StandardErrorCode;
import io.trino.spi.TrinoException;
import io.trino.spi.resourcegroups.ResourceGroupConfigurationManagerFactory;
import io.trino.spi.resourcegroups.ResourceGroupId;
import io.trino.spi.resourcegroups.SelectionContext;
import io.trino.spi.resourcegroups.SelectionCriteria;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;

import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.trino.node.NodeState.ACTIVE;
import static io.trino.server.ha.AdmissionReport.ReportedState.FINISHED;
import static io.trino.server.ha.AdmissionReport.ReportedState.QUEUED;
import static io.trino.server.ha.AdmissionReport.ReportedState.RUNNING;
import static io.trino.spi.StandardErrorCode.INVALID_RESOURCE_GROUP;
import static io.trino.spi.StandardErrorCode.QUERY_QUEUE_FULL;
import static io.trino.spi.StandardErrorCode.QUERY_REJECTED;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.Executors.newFixedThreadPool;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;

/**
 * Asks the owner of the admission to start the queries of this coordinator. The owner is the active
 * coordinator with the lowest node ID, which can be this one. All coordinators choose it from what they see
 * in the discovery, so two of them can disagree for some seconds, and then too many queries can run.
 */
@ThreadSafe
public class ClusterResourceGroupManager
        implements ResourceGroupManager<SelectionCriteria>
{
    private static final Logger log = Logger.get(ClusterResourceGroupManager.class);

    private static final long REPORT_INTERVAL_MILLIS = 1_000;
    private static final long RETRY_INTERVAL_MILLIS = 250;
    // An owner that looks active but does not answer must not block all queries
    private static final long OWNER_TIMEOUT_NANOS = SECONDS.toNanos(10);
    private static final long OWNER_EXCLUSION_NANOS = SECONDS.toNanos(30);

    private final InternalResourceGroupManager<?> resourceGroupManager;
    private final ClusterAdmissionManager localAdmissionManager;
    private final InternalNodeManager nodeManager;
    private final InternalNode currentNode;
    private final CurrentNodeState currentNodeState;
    private final String coordinatorId;
    private final Cohort cohort;
    private final CohortMemoryPools memoryPools;
    private final HttpClient httpClient;

    private final ExecutorService executor = newFixedThreadPool(2, daemonThreadsNamed("cluster-admission-%s"));
    private final Map<QueryId, LocalQuery> queries = new ConcurrentHashMap<>();
    private final AtomicLong nextSubmission = new AtomicLong();
    private final Semaphore reportRequested = new Semaphore(0);
    private final Semaphore queryWaiting = new Semaphore(0);
    private final AtomicReference<OwnerConnection> connection = new AtomicReference<>();

    // used only by the thread that sends the reports
    private long sequence;
    private final Map<String, Long> excludedOwners = new HashMap<>();

    @SuppressWarnings("rawtypes")
    @Inject
    public ClusterResourceGroupManager(
            InternalResourceGroupManager resourceGroupManager,
            ClusterAdmissionManager localAdmissionManager,
            InternalNodeManager nodeManager,
            InternalNode currentNode,
            CurrentNodeState currentNodeState,
            Cohort cohort,
            CohortMemoryPools memoryPools,
            QueryIdGenerator queryIdGenerator,
            @ForPeerCoordinators HttpClient httpClient)
    {
        this.resourceGroupManager = requireNonNull(resourceGroupManager, "resourceGroupManager is null");
        this.localAdmissionManager = requireNonNull(localAdmissionManager, "localAdmissionManager is null");
        this.nodeManager = requireNonNull(nodeManager, "nodeManager is null");
        this.currentNode = requireNonNull(currentNode, "currentNode is null");
        this.currentNodeState = requireNonNull(currentNodeState, "currentNodeState is null");
        this.coordinatorId = queryIdGenerator.getCoordinatorId();
        this.cohort = requireNonNull(cohort, "cohort is null");
        this.memoryPools = requireNonNull(memoryPools, "memoryPools is null");
        this.httpClient = requireNonNull(httpClient, "httpClient is null");
        connection.set(connect(localOwner()));
    }

    @PostConstruct
    public void start()
    {
        executor.execute(() -> {
            while (!Thread.currentThread().isInterrupted()) {
                sendReports();
            }
        });
        executor.execute(() -> {
            while (!Thread.currentThread().isInterrupted()) {
                watchDecisions();
            }
        });
    }

    @PreDestroy
    public void stop()
    {
        executor.shutdownNow();
    }

    /**
     * Returns the coordinator that owns the admission, or empty when this coordinator owns it.
     */
    public Optional<InternalNode> getPeerOwner()
    {
        return Optional.of(connection.get().owner())
                .filter(owner -> !owner.coordinatorId().equals(coordinatorId))
                .map(Owner::node);
    }

    @Override
    public SelectionContext<SelectionCriteria> selectGroup(SelectionCriteria criteria)
    {
        return new SelectionContext<>(resourceGroupManager.selectGroup(criteria).getResourceGroupId(), criteria);
    }

    @Override
    public void submit(ManagedQueryExecution query, SelectionContext<SelectionCriteria> selectionContext, Executor queryExecutor)
    {
        QueryId queryId = query.getSession().getQueryId();
        queries.put(queryId, new LocalQuery(
                queryId,
                nextSubmission.getAndIncrement(),
                query,
                AdmissionRequest.create(query.getSession().getStart().toEpochMilli(), query.getQueryPriority(), selectionContext.getContext()),
                queryExecutor));
        reportRequested.release();
        queryWaiting.release();
        query.addStateChangeListener(state -> {
            if (state.isDone()) {
                reportRequested.release();
            }
        });
    }

    @Override
    public void addConfigurationManagerFactory(ResourceGroupConfigurationManagerFactory factory)
    {
        resourceGroupManager.addConfigurationManagerFactory(factory);
    }

    @Override
    public void loadConfigurationManager()
            throws Exception
    {
        resourceGroupManager.loadConfigurationManager();
    }

    @Override
    public Optional<ResourceGroupInfo> tryGetResourceGroupInfo(ResourceGroupId id)
    {
        return resourceGroupManager.tryGetResourceGroupInfo(id);
    }

    private void sendReports()
    {
        try {
            // a query that starts or finishes is reported at once, and the resource usage every second
            boolean _ = reportRequested.tryAcquire(REPORT_INTERVAL_MILLIS, MILLISECONDS);
            reportRequested.drainPermits();
            if (!sendReport()) {
                Thread.sleep(RETRY_INTERVAL_MILLIS);
                reportRequested.release();
            }
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        catch (RuntimeException e) {
            log.error(e, "Error reporting queries to the admission owner");
        }
    }

    private boolean sendReport()
    {
        OwnerConnection connection = connectToOwner();
        List<LocalQuery> localQueries = queries.values().stream()
                .sorted(Comparator.comparingLong(LocalQuery::getSubmission))
                .collect(toImmutableList());
        List<ReportedQuery> reportedQueries = localQueries.stream()
                .map(query -> query.report(connection.knownQueries().contains(query.queryId)))
                .collect(toImmutableList());

        AdmissionDecisions decisions;
        try {
            decisions = connection.admissionOwner().report(new AdmissionReport(coordinatorId, cohort.id(), memoryPools.getLocalBytes(), sequence++, reportedQueries));
        }
        catch (RuntimeException e) {
            handleFailure(connection, e);
            return false;
        }
        connection.lastAnswer().set(System.nanoTime());
        reportedQueries.stream()
                .filter(query -> query.state() == FINISHED)
                .map(ReportedQuery::queryId)
                .forEach(queries::remove);

        Set<QueryId> knownQueries = decisions.queries().stream()
                .map(QueryDecision::queryId)
                .collect(toImmutableSet());
        boolean ownerLostQuery = reportedQueries.stream()
                .anyMatch(query -> query.state() != FINISHED && query.request().isEmpty() && !knownQueries.contains(query.queryId()));
        connection.knownQueries().retainAll(knownQueries);
        connection.knownQueries().addAll(knownQueries);
        apply(connection, decisions);
        if (ownerLostQuery) {
            // the next report describes the query again
            reportRequested.release();
        }
        return true;
    }

    private void watchDecisions()
    {
        try {
            if (queries.values().stream().noneMatch(LocalQuery::isWaiting)) {
                queryWaiting.acquire();
                queryWaiting.drainPermits();
                return;
            }
            OwnerConnection connection = this.connection.get();
            Optional<AdmissionDecisions> decisions = connection.admissionOwner().awaitDecisions(coordinatorId, connection.version().get());
            if (decisions.isPresent()) {
                apply(connection, decisions.get());
            }
            else {
                // the owner gets to know this coordinator with the next report
                Thread.sleep(10);
            }
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        catch (RuntimeException e) {
            // the thread that sends the reports handles an owner that does not answer
            log.debug(e, "Error waiting for the admission owner");
            try {
                Thread.sleep(RETRY_INTERVAL_MILLIS);
            }
            catch (InterruptedException _) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private void apply(OwnerConnection connection, AdmissionDecisions decisions)
    {
        for (QueryDecision decision : decisions.queries()) {
            LocalQuery query = queries.get(decision.queryId());
            if (query != null) {
                query.apply(decision);
            }
        }
        connection.version().accumulateAndGet(decisions.version(), Math::max);
    }

    private void handleFailure(OwnerConnection connection, RuntimeException failure)
    {
        // find out whether the owner is gone without waiting for the next poll
        nodeManager.refreshNodes(false);

        Owner owner = connection.owner();
        long now = System.nanoTime();
        if (now - connection.lastAnswer().get() > OWNER_TIMEOUT_NANOS) {
            log.warn(failure, "Admission owner %s does not answer, and is not used for a while", owner.node());
            excludedOwners.put(owner.coordinatorId(), now);
        }
    }

    private OwnerConnection connectToOwner()
    {
        Owner owner = selectOwner();
        OwnerConnection current = connection.get();
        if (!current.owner().coordinatorId().equals(owner.coordinatorId())) {
            log.info("Coordinator %s now owns the admission of queries, instead of %s", owner.node(), current.owner().node());
            current = connect(owner);
            connection.set(current);
        }
        return current;
    }

    private Owner selectOwner()
    {
        long now = System.nanoTime();
        excludedOwners.values().removeIf(excludedAt -> now - excludedAt > OWNER_EXCLUSION_NANOS);

        ImmutableList.Builder<Owner> candidates = ImmutableList.builder();
        if (currentNodeState.get() == ACTIVE) {
            candidates.add(localOwner());
        }
        for (PeerCoordinator peer : nodeManager.getPeerCoordinators()) {
            if (peer.state() == ACTIVE && !excludedOwners.containsKey(peer.coordinatorId())) {
                candidates.add(new Owner(peer.coordinatorId(), peer.node()));
            }
        }
        return candidates.build().stream()
                .min(Comparator.comparing((Owner owner) -> owner.node().getNodeIdentifier()).thenComparing(Owner::coordinatorId))
                .orElseGet(this::localOwner);
    }

    private Owner localOwner()
    {
        return new Owner(coordinatorId, currentNode);
    }

    private OwnerConnection connect(Owner owner)
    {
        AdmissionOwner admissionOwner = localAdmissionManager;
        if (!owner.coordinatorId().equals(coordinatorId)) {
            admissionOwner = new PeerAdmissionOwner(owner.node().getInternalUri(), httpClient);
        }
        return new OwnerConnection(owner, admissionOwner, ConcurrentHashMap.newKeySet(), new AtomicLong(-1), new AtomicLong(System.nanoTime()));
    }

    private record Owner(String coordinatorId, InternalNode node) {}

    /**
     * @param knownQueries queries that the owner does not need to have described again
     * @param version version of the latest decisions of the owner
     * @param lastAnswer time of the latest answer of the owner
     */
    private record OwnerConnection(Owner owner, AdmissionOwner admissionOwner, Set<QueryId> knownQueries, AtomicLong version, AtomicLong lastAnswer) {}

    private static class LocalQuery
    {
        private final QueryId queryId;
        private final long submission;
        private final ManagedQueryExecution query;
        private final AdmissionRequest request;
        private final Executor executor;
        private final AtomicReference<Decision> decision = new AtomicReference<>(Decision.WAIT);

        LocalQuery(QueryId queryId, long submission, ManagedQueryExecution query, AdmissionRequest request, Executor executor)
        {
            this.queryId = requireNonNull(queryId, "queryId is null");
            this.submission = submission;
            this.query = requireNonNull(query, "query is null");
            this.request = requireNonNull(request, "request is null");
            this.executor = requireNonNull(executor, "executor is null");
        }

        long getSubmission()
        {
            return submission;
        }

        boolean isWaiting()
        {
            return decision.get() == Decision.WAIT && !query.isDone();
        }

        ReportedQuery report(boolean knownByOwner)
        {
            Optional<AdmissionRequest> request = Optional.of(this.request).filter(_ -> !knownByOwner);
            ReportedState state = getState();
            if (state == QUEUED) {
                return new ReportedQuery(queryId, QUEUED, 0, 0, 0, request);
            }
            return new ReportedQuery(
                    queryId,
                    state,
                    query.getTotalCpuTime().toMillis(),
                    query.getTotalMemoryReservation().toBytes(),
                    query.getPhysicalInputDataSize().toBytes(),
                    request);
        }

        private ReportedState getState()
        {
            if (query.isDone()) {
                return FINISHED;
            }
            if (decision.get() == Decision.RUN) {
                return RUNNING;
            }
            return QUEUED;
        }

        void apply(QueryDecision newDecision)
        {
            if (newDecision.decision() == Decision.WAIT || !decision.compareAndSet(Decision.WAIT, newDecision.decision())) {
                return;
            }
            if (newDecision.decision() == Decision.RUN) {
                executor.execute(query::startWaitingForResources);
                return;
            }
            StandardErrorCode errorCode = newDecision.errorName()
                    .flatMap(LocalQuery::toErrorCode)
                    .orElse(QUERY_REJECTED);
            executor.execute(() -> query.fail(new TrinoException(errorCode, newDecision.message().orElse("Query was rejected by the resource groups"))));
        }

        private static Optional<StandardErrorCode> toErrorCode(String errorName)
        {
            return ImmutableList.of(QUERY_QUEUE_FULL, INVALID_RESOURCE_GROUP, QUERY_REJECTED).stream()
                    .filter(errorCode -> errorCode.name().equals(errorName))
                    .findFirst();
        }
    }
}
