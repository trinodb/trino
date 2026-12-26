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
package io.trino.execution.v2.control;

import com.google.inject.Inject;
import io.airlift.log.Logger;
import io.airlift.stats.CounterStat;
import io.airlift.units.Duration;
import io.opentelemetry.api.trace.Tracer;
import io.trino.Session;
import io.trino.execution.LocationFactory;
import io.trino.execution.QueryManagerConfig;
import io.trino.execution.QueryStateMachine;
import io.trino.execution.scheduler.NodeScheduler;
import io.trino.execution.scheduler.NodeSchedulerConfig;
import io.trino.execution.scheduler.NodeSelector;
import io.trino.execution.scheduler.QueryScheduler;
import io.trino.execution.scheduler.SplitSchedulerStats;
import io.trino.execution.scheduler.StableHostAddressProvider;
import io.trino.execution.scheduler.policy.ExecutionPolicy;
import io.trino.execution.v2.control.V2Admission.Admission;
import io.trino.execution.v2.control.V2Admission.Admitted;
import io.trino.execution.v2.control.V2Admission.Rejected;
import io.trino.execution.v2.control.V2Admission.RejectionCategory;
import io.trino.metadata.Metadata;
import io.trino.node.InternalNodeManager;
import io.trino.operator.ForScheduler;
import io.trino.server.DynamicFilterService;
import io.trino.spi.SplitWeight;
import io.trino.spi.TrinoException;
import io.trino.sql.planner.NodePartitioningManager;
import io.trino.sql.planner.SplitSourceFactory;
import io.trino.sql.planner.SubPlan;
import org.weakref.jmx.Managed;
import org.weakref.jmx.Nested;

import java.util.Optional;
import java.util.concurrent.ScheduledExecutorService;

import static io.trino.execution.v2.V2SessionProperties.isV2ControlPlaneEnabled;
import static io.trino.execution.v2.V2SessionProperties.isV2ControlPlaneStrict;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static java.util.Objects.requireNonNull;

/**
 * Chooses the V2 control plane for the queries it admits, on the coordinator.
 */
public final class V2ControlPlane
{
    private static final Logger log = Logger.get(V2ControlPlane.class);

    private final WorkerChannels channels;
    private final NodePartitioningManager nodePartitioningManager;
    private final NodeScheduler nodeScheduler;
    private final InternalNodeManager nodeManager;
    private final StableHostAddressProvider stableHostAddressProvider;
    private final boolean optimizedLocalScheduling;
    private final SplitSourceFactory splitSourceFactory;
    private final DynamicFilterService dynamicFilterService;
    private final Metadata metadata;
    private final LocationFactory locationFactory;
    private final Tracer tracer;
    private final SplitSchedulerStats schedulerStats;
    private final ScheduledExecutorService timer;
    private final int splitBatchSize;
    private final Duration admissionWait;
    private final long splitWeightTarget;
    private final Duration taskInfoUpdateInterval;
    private final Duration leaseDuration;
    private final CounterStat admitted = new CounterStat();
    private final CounterStat rejected = new CounterStat();
    private final CounterStat rejectedBySession = new CounterStat();
    private final CounterStat rejectedByPlan = new CounterStat();
    private final CounterStat rejectedByNode = new CounterStat();

    @Inject
    public V2ControlPlane(
            WorkerChannels channels,
            NodePartitioningManager nodePartitioningManager,
            NodeScheduler nodeScheduler,
            InternalNodeManager nodeManager,
            StableHostAddressProvider stableHostAddressProvider,
            NodeSchedulerConfig nodeSchedulerConfig,
            SplitSourceFactory splitSourceFactory,
            DynamicFilterService dynamicFilterService,
            Metadata metadata,
            LocationFactory locationFactory,
            Tracer tracer,
            SplitSchedulerStats schedulerStats,
            @ForScheduler ScheduledExecutorService timer,
            QueryManagerConfig queryManagerConfig,
            V2ControlPlaneConfig config)
    {
        this.channels = requireNonNull(channels, "channels is null");
        this.nodePartitioningManager = requireNonNull(nodePartitioningManager, "nodePartitioningManager is null");
        this.nodeScheduler = requireNonNull(nodeScheduler, "nodeScheduler is null");
        this.nodeManager = requireNonNull(nodeManager, "nodeManager is null");
        this.stableHostAddressProvider = requireNonNull(stableHostAddressProvider, "stableHostAddressProvider is null");
        this.optimizedLocalScheduling = nodeSchedulerConfig.getOptimizedLocalScheduling();
        this.splitSourceFactory = requireNonNull(splitSourceFactory, "splitSourceFactory is null");
        this.dynamicFilterService = requireNonNull(dynamicFilterService, "dynamicFilterService is null");
        this.metadata = requireNonNull(metadata, "metadata is null");
        this.locationFactory = requireNonNull(locationFactory, "locationFactory is null");
        this.tracer = requireNonNull(tracer, "tracer is null");
        this.schedulerStats = requireNonNull(schedulerStats, "schedulerStats is null");
        this.timer = requireNonNull(timer, "timer is null");
        this.splitBatchSize = queryManagerConfig.getScheduleSplitBatchSize();
        this.admissionWait = config.getAdmissionWait();
        this.splitWeightTarget = config.getSplitsPerTask() * SplitWeight.standard().getRawValue();
        this.taskInfoUpdateInterval = config.getTaskInfoUpdateInterval();
        this.leaseDuration = config.getLeaseDuration();
    }

    /**
     * Returns the scheduler of the query, if the control plane admits it. A query it does not
     * admit runs on the default scheduler, unless the session is strict. The execution policy of the
     * query decides when each stage starts, as it does for the default scheduler.
     */
    public Optional<QueryScheduler> createScheduler(QueryStateMachine queryStateMachine, SubPlan plan, boolean adaptiveJoin, boolean summarizeTaskInfo, ExecutionPolicy executionPolicy)
    {
        Session session = queryStateMachine.getSession();
        if (!isV2ControlPlaneEnabled(session)) {
            return Optional.empty();
        }
        NodeSelector nodeSelector = nodeScheduler.createNodeSelector(session);
        Admission admission = V2Admission.admit(
                session,
                plan,
                adaptiveJoin,
                nodePartitioningManager,
                nodeSelector.allNodes(),
                nodeSelector.selectCurrentNode(),
                channels,
                admissionWait);
        return switch (admission) {
            case Rejected(RejectionCategory category, String reason) -> {
                rejected.update(1);
                switch (category) {
                    case SESSION -> rejectedBySession.update(1);
                    case PLAN -> rejectedByPlan.update(1);
                    case NODE -> rejectedByNode.update(1);
                }
                session.getQuerySpan().setAttribute("trino.v2.control_plane.rejected", reason);
                log.debug("V2 control plane rejected query %s: %s", session.getQueryId(), reason);
                if (isV2ControlPlaneStrict(session)) {
                    throw new TrinoException(NOT_SUPPORTED, "V2 control plane rejected the query: " + reason);
                }
                yield Optional.empty();
            }
            case Admitted(V2Admission.QueryPlan queryPlan) -> {
                admitted.update(1);
                session.getQuerySpan().setAttribute("trino.v2.control_plane", true);
                yield Optional.of(new V2QueryScheduler(
                        queryStateMachine,
                        queryPlan,
                        summarizeTaskInfo,
                        executionPolicy,
                        channels,
                        () -> nodeManager.getAllNodes().activeNodes(),
                        stableHostAddressProvider,
                        optimizedLocalScheduling,
                        splitSourceFactory,
                        dynamicFilterService,
                        metadata,
                        locationFactory,
                        tracer,
                        schedulerStats,
                        timer,
                        splitBatchSize,
                        splitWeightTarget,
                        taskInfoUpdateInterval,
                        leaseDuration));
            }
        };
    }

    @Managed
    @Nested
    public CounterStat getAdmitted()
    {
        return admitted;
    }

    @Managed
    @Nested
    public CounterStat getRejected()
    {
        return rejected;
    }

    @Managed
    @Nested
    public CounterStat getRejectedBySession()
    {
        return rejectedBySession;
    }

    @Managed
    @Nested
    public CounterStat getRejectedByPlan()
    {
        return rejectedByPlan;
    }

    @Managed
    @Nested
    public CounterStat getRejectedByNode()
    {
        return rejectedByNode;
    }
}
