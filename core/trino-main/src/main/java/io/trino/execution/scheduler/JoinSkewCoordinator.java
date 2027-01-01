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
package io.trino.execution.scheduler;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Maps;
import com.google.common.util.concurrent.FutureCallback;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import io.airlift.log.Logger;
import io.airlift.slice.Slice;
import io.airlift.units.DataSize;
import io.trino.Session;
import io.trino.execution.JoinKeySalting.ExtractedKey;
import io.trino.execution.JoinKeySalting.InstallationStatus;
import io.trino.execution.OutputSkewReport;
import io.trino.execution.OutputSkewReport.HotKey;
import io.trino.execution.RemoteTask;
import io.trino.execution.SaltableJoin;
import io.trino.execution.SaltedKeys;
import io.trino.execution.SaltedKeys.SaltedKey;
import io.trino.execution.TaskId;
import io.trino.sql.planner.PlanFragment;
import io.trino.sql.planner.plan.PlanFragmentId;
import io.trino.sql.planner.plan.PlanNodeId;
import jakarta.annotation.Nullable;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.util.concurrent.Futures.allAsList;
import static com.google.common.util.concurrent.Futures.catching;
import static com.google.common.util.concurrent.Futures.immediateFuture;
import static com.google.common.util.concurrent.Futures.scheduleAsync;
import static com.google.common.util.concurrent.Futures.submitAsync;
import static com.google.common.util.concurrent.Futures.transformAsync;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static com.google.common.util.concurrent.MoreExecutors.newSequentialExecutor;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.SystemSessionProperties.getJoinHotKeySaltingMaxBuildSize;
import static io.trino.SystemSessionProperties.isJoinHotKeySaltingEnabled;
import static io.trino.execution.OutputSkewReport.minHotKeyShare;
import static io.trino.execution.buffer.PagesSerdeUtil.getSerializedPageUncompressedSizeInBytes;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.util.Comparator.comparingLong;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MILLISECONDS;

/**
 * Spreads the probe rows of very frequent keys over the tasks of their partitioned join, in one attempt of a query.
 * <p>
 * The probe tasks report the keys that hold many of their rows. A join then salts these keys one after the other:
 * <ol>
 * <li>The home task of the key, which has all its build rows, gives out a copy of them.</li>
 * <li>Some other join tasks, its peers, are asked to install the copy. Each of them accepts, refuses, or is still not ready after a few attempts.</li>
 * <li>Once every peer has answered, the probe tasks are told to spread the key's rows over the home task and the peers that accepted.</li>
 * </ol>
 * A row of the key joins correctly in each of these tasks, so it does not matter when, or whether, a probe task learns about the key.
 * For the same reason, a key is simply left with its home task when anything fails.
 * <p>
 * Everything but the arrival of reports runs on one sequential executor, which holds no lock while it calls a task.
 */
public final class JoinSkewCoordinator
{
    private static final Logger log = Logger.get(JoinSkewCoordinator.class);

    static final long MIN_HOT_KEY_ROWS = 65_536;
    // Limits the uncompressed copies of one key in all tasks together
    private static final long MAX_COPIED_BYTES = DataSize.of(64, MEGABYTE).toBytes();
    private static final int MAX_KEYS = 32;
    private static final long NOT_READY_RETRY_MILLIS = 500;
    private static final int MAX_INSTALL_ATTEMPTS = 4;

    private final Executor executor;
    private final ScheduledExecutorService timer;
    private final Map<PlanFragmentId, SaltedJoin> joins;
    private final Map<PlanFragmentId, SaltedJoin> joinsByProbeSource;

    /**
     * Returns empty when no join of these fragments can be salted.
     *
     * @param outputBucketToPartition the bucket to partition map of a fragment's output
     */
    public static Optional<JoinSkewCoordinator> create(
            Session session,
            Collection<PlanFragment> fragments,
            Function<PlanFragmentId, int[]> outputBucketToPartition,
            Executor executor,
            ScheduledExecutorService timer)
    {
        if (!isJoinHotKeySaltingEnabled(session)) {
            return Optional.empty();
        }
        JoinSkewCoordinator coordinator = new JoinSkewCoordinator(
                fragments,
                outputBucketToPartition,
                getJoinHotKeySaltingMaxBuildSize(session).toBytes(),
                executor,
                timer);
        if (coordinator.joins.isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(coordinator);
    }

    private JoinSkewCoordinator(
            Collection<PlanFragment> fragments,
            Function<PlanFragmentId, int[]> outputBucketToPartition,
            long maxBuildBytes,
            Executor executor,
            ScheduledExecutorService timer)
    {
        this.executor = newSequentialExecutor(requireNonNull(executor, "executor is null"));
        this.timer = requireNonNull(timer, "timer is null");

        Map<PlanFragmentId, PlanFragment> fragmentsById = Maps.uniqueIndex(fragments, PlanFragment::getId);
        ExchangeConsumers exchangeConsumers = ExchangeConsumers.create(fragments);
        ImmutableMap.Builder<PlanFragmentId, SaltedJoin> joins = ImmutableMap.builder();
        ImmutableMap.Builder<PlanFragmentId, SaltedJoin> joinsByProbeSource = ImmutableMap.builder();
        for (PlanFragment fragment : fragments) {
            SaltableJoin.find(fragment).ifPresent(saltable -> {
                List<PlanFragmentId> probeSources = saltable.probeSources();
                // The tasks that have written a checkpoint are gone
                if (!fragmentsById.keySet().containsAll(probeSources)) {
                    return;
                }
                // Another consumer of a shared fragment needs every row of a key in the key's own partition
                if (probeSources.stream().anyMatch(source -> exchangeConsumers.getConsumerCount(source) > 1)) {
                    return;
                }
                // All sources of a fragment share its partitioning
                int[] bucketToPartition = outputBucketToPartition.apply(probeSources.getFirst());
                if (bucketToPartition.length < 2 || !Arrays.equals(bucketToPartition, IntStream.range(0, bucketToPartition.length).toArray())) {
                    return;
                }
                // A key has the same encoding in all sources only if they agree on the order
                Set<Optional<List<Integer>>> keyOrders = probeSources.stream()
                        .map(source -> saltable.keyOrder(fragmentsById.get(source)))
                        .collect(toImmutableSet());
                if (keyOrders.size() != 1) {
                    return;
                }
                getOnlyElement(keyOrders).ifPresent(keyOrder -> {
                    SaltedJoin join = new SaltedJoin(saltable.joinId(), probeSources, keyOrder, bucketToPartition.length, maxBuildBytes);
                    joins.put(fragment.getId(), join);
                    probeSources.forEach(source -> joinsByProbeSource.put(source, join));
                });
            });
        }
        this.joins = joins.buildOrThrow();
        this.joinsByProbeSource = joinsByProbeSource.buildOrThrow();
    }

    /**
     * Whether the tasks of the fragment have to report the hot keys of their output.
     */
    public boolean isProbeSource(PlanFragmentId fragmentId)
    {
        return joinsByProbeSource.containsKey(fragmentId);
    }

    /**
     * Call once the task is started.
     */
    public void taskCreated(PlanFragmentId fragmentId, RemoteTask task)
    {
        SaltedJoin join = joins.get(fragmentId);
        if (join != null) {
            executor.execute(() -> join.addJoinTask(task));
        }
        SaltedJoin probedJoin = joinsByProbeSource.get(fragmentId);
        if (probedJoin != null) {
            task.setOutputSkewListener(report -> probedJoin.addReport(task.getTaskId(), report));
            executor.execute(() -> probedJoin.addProbeTask(task));
        }
    }

    /**
     * Call when the tasks of the fragment read no more input.
     */
    public void stageFinished(PlanFragmentId fragmentId)
    {
        SaltedJoin join = joins.get(fragmentId);
        if (join != null) {
            executor.execute(join::end);
        }
        SaltedJoin probedJoin = joinsByProbeSource.get(fragmentId);
        if (probedJoin != null) {
            executor.execute(() -> probedJoin.probeSourceFinished(fragmentId));
        }
    }

    // Used only by the executor, except for the reports
    private final class SaltedJoin
    {
        private final PlanNodeId joinId;
        private final List<Integer> keyOrder;
        private final int partitionCount;
        private final long maxBuildBytes;

        // The latest report of each probe task
        private final Map<TaskId, OutputSkewReport> reports = new ConcurrentHashMap<>();
        private final AtomicBoolean newReports = new AtomicBoolean();

        private final Set<PlanFragmentId> runningProbeSources;
        private final Map<Integer, RemoteTask> joinTasks = new HashMap<>();
        private final List<RemoteTask> probeTasks = new ArrayList<>();
        private final Set<Slice> triedKeys = new HashSet<>();
        private final List<SaltedKey> saltedKeys = new ArrayList<>();
        private int nextPeer;
        // Peers that used up their attempts for a key. Each gets a single attempt for a later key, until it accepts one, so
        // each holds back the join about once. This limit holds only while another peer of the key is not starved.
        private final Set<Integer> starvedPeers = new HashSet<>();
        // What the key in progress waits for, or null when there is none
        @Nullable
        private Future<?> pending;
        private boolean ended;

        private SaltedJoin(PlanNodeId joinId, List<PlanFragmentId> probeSources, List<Integer> keyOrder, int partitionCount, long maxBuildBytes)
        {
            this.joinId = requireNonNull(joinId, "joinId is null");
            this.runningProbeSources = new HashSet<>(probeSources);
            this.keyOrder = ImmutableList.copyOf(keyOrder);
            this.partitionCount = partitionCount;
            this.maxBuildBytes = maxBuildBytes;
        }

        public void addReport(TaskId taskId, OutputSkewReport report)
        {
            // Counts only grow, so an older report has fewer rows
            reports.merge(taskId, report, (current, update) -> update.rowCount() >= current.rowCount() ? update : current);
            if (newReports.compareAndSet(false, true)) {
                executor.execute(() -> {
                    newReports.set(false);
                    saltNextKey();
                });
            }
        }

        public void addJoinTask(RemoteTask task)
        {
            if (ended) {
                return;
            }
            joinTasks.put(task.getTaskId().partitionId(), task);
            saltNextKey();
        }

        public void addProbeTask(RemoteTask task)
        {
            if (ended) {
                return;
            }
            probeTasks.add(task);
            if (!saltedKeys.isEmpty()) {
                task.setSaltedKeys(currentSaltedKeys());
            }
        }

        public void probeSourceFinished(PlanFragmentId fragmentId)
        {
            runningProbeSources.remove(fragmentId);
            if (runningProbeSources.isEmpty()) {
                end();
            }
        }

        public void end()
        {
            ended = true;
            if (pending != null) {
                pending.cancel(true);
                pending = null;
            }
            reports.clear();
            joinTasks.clear();
            probeTasks.clear();
            triedKeys.clear();
            saltedKeys.clear();
            starvedPeers.clear();
        }

        private void saltNextKey()
        {
            if (ended) {
                // A report can arrive late
                reports.clear();
                return;
            }
            if (pending != null || joinTasks.size() < partitionCount || triedKeys.size() == MAX_KEYS) {
                return;
            }
            findHotKey().ifPresent(hotKey -> {
                triedKeys.add(hotKey.key());
                extract(hotKey);
            });
        }

        private Optional<HotKey> findHotKey()
        {
            long totalRows = 0;
            Map<Slice, HotKey> hotKeys = new HashMap<>();
            for (OutputSkewReport report : reports.values()) {
                totalRows += report.rowCount();
                for (HotKey hotKey : report.hotKeys()) {
                    if (!triedKeys.contains(hotKey.key())) {
                        hotKeys.merge(hotKey.key(), hotKey, (left, right) -> new HotKey(left.key(), left.homePartition(), left.rowCount() + right.rowCount()));
                    }
                }
            }
            double minRows = max(MIN_HOT_KEY_ROWS, totalRows * minHotKeyShare(partitionCount));
            return hotKeys.values().stream()
                    .filter(hotKey -> hotKey.rowCount() >= minRows)
                    .max(comparingLong(HotKey::rowCount));
        }

        private void extract(HotKey hotKey)
        {
            RemoteTask home = joinTasks.get(hotKey.homePartition());
            await(home.extractJoinKey(joinId, hotKey.key(), keyOrder, maxBuildBytes), extracted -> {
                switch (extracted.status()) {
                    case EXTRACTED -> install(hotKey, extracted);
                    case NOT_READY -> {
                        if (home.getTaskStatus().state().isTerminatingOrDone()) {
                            saltNextKey();
                            return;
                        }
                        pending = timer.schedule(
                                () -> executor.execute(() -> {
                                    if (!ended) {
                                        extract(hotKey);
                                    }
                                }),
                                NOT_READY_RETRY_MILLIS,
                                MILLISECONDS);
                    }
                    case TOO_LARGE, UNAVAILABLE -> {
                        log.debug("A hot key of join %s with about %s probe rows is not salted: %s", joinId, hotKey.rowCount(), extracted.status());
                        saltNextKey();
                    }
                }
            });
        }

        private void install(HotKey hotKey, ExtractedKey extracted)
        {
            int home = hotKey.homePartition();
            if (extracted.rows().length() == 0) {
                // Without build rows, a probe row of the key has the same result in every task
                activate(hotKey, 0, IntStream.range(0, partitionCount).boxed().collect(toImmutableList()));
                return;
            }
            long bytes = getSerializedPageUncompressedSizeInBytes(extracted.rows());
            int peerCount = (int) min(partitionCount, MAX_COPIED_BYTES / bytes) - 1;
            List<Integer> peers = IntStream.range(0, peerCount)
                    // Several keys do not all go to the same peers
                    .mapToObj(index -> (home + 1 + (nextPeer + index) % (partitionCount - 1)) % partitionCount)
                    .collect(toImmutableList());
            nextPeer += peers.size();
            // Without another peer to hold back, a starved peer gets all attempts
            boolean limitStarvedPeers = !starvedPeers.containsAll(peers);
            List<ListenableFuture<InstallationStatus>> answers = peers.stream()
                    // A failed install may still have happened, which does no harm
                    .map(peer -> catching(
                            install(joinTasks.get(peer), extracted.rows(), limitStarvedPeers && starvedPeers.contains(peer) ? 1 : MAX_INSTALL_ATTEMPTS),
                            Throwable.class,
                            _ -> InstallationStatus.REFUSED,
                            directExecutor()))
                    .collect(toImmutableList());
            await(allAsList(answers), statuses -> {
                for (int index = 0; index < peers.size(); index++) {
                    switch (statuses.get(index)) {
                        case ACCEPTED -> starvedPeers.remove(peers.get(index));
                        case NOT_READY -> starvedPeers.add(peers.get(index));
                        case REFUSED -> {}
                    }
                }
                List<Integer> targets = ImmutableList.<Integer>builder()
                        .add(home)
                        .addAll(IntStream.range(0, peers.size()).filter(index -> statuses.get(index) == InstallationStatus.ACCEPTED).mapToObj(peers::get).iterator())
                        .build();
                if (targets.size() == 1) {
                    log.debug("A hot key of join %s with about %s probe rows is not salted: no task accepted it", joinId, hotKey.rowCount());
                    saltNextKey();
                    return;
                }
                activate(hotKey, bytes, targets);
            });
        }

        // Returns NOT_READY when the peer is still not planned, or still short of memory, after the last attempt
        private ListenableFuture<InstallationStatus> install(RemoteTask peer, Slice rows, int attempts)
        {
            return transformAsync(
                    peer.installJoinKey(joinId, rows),
                    status -> switch (status) {
                        case ACCEPTED, REFUSED -> immediateFuture(status);
                        case NOT_READY -> {
                            if (attempts == 1) {
                                yield immediateFuture(status);
                            }
                            yield scheduleAsync(
                                    () -> submitAsync(() -> install(peer, rows, attempts - 1), executor),
                                    NOT_READY_RETRY_MILLIS,
                                    MILLISECONDS,
                                    timer);
                        }
                    },
                    directExecutor());
        }

        private void activate(HotKey hotKey, long buildBytes, List<Integer> targets)
        {
            log.debug("Salting a hot key of join %s with about %s probe rows and %s bytes of build rows over %s of %s tasks", joinId, hotKey.rowCount(), buildBytes, targets.size(), partitionCount);
            saltedKeys.add(new SaltedKey(hotKey.key(), hotKey.homePartition(), targets));
            SaltedKeys current = currentSaltedKeys();
            probeTasks.forEach(task -> task.setSaltedKeys(current));
            saltNextKey();
        }

        // Keys are only added, so their number is the version
        private SaltedKeys currentSaltedKeys()
        {
            return new SaltedKeys(saltedKeys.size(), saltedKeys);
        }

        private <T> void await(ListenableFuture<T> future, Consumer<T> next)
        {
            pending = future;
            Futures.addCallback(
                    future,
                    new FutureCallback<>()
                    {
                        @Override
                        public void onSuccess(T result)
                        {
                            if (!ended) {
                                pending = null;
                                next.accept(result);
                            }
                        }

                        @Override
                        public void onFailure(Throwable failure)
                        {
                            if (!ended) {
                                pending = null;
                                log.debug(failure, "Failed to salt a hot key of join %s", joinId);
                                saltNextKey();
                            }
                        }
                    },
                    executor);
        }
    }
}
