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
import com.google.common.collect.ImmutableSet;
import io.airlift.slice.Slice;
import io.airlift.units.DataSize;
import io.trino.Session;
import io.trino.cost.StatsAndCosts;
import io.trino.execution.JoinKeySalting.ExtractedKey;
import io.trino.execution.JoinKeySalting.InstallationStatus;
import io.trino.execution.OutputSkewReport;
import io.trino.execution.OutputSkewReport.HotKey;
import io.trino.execution.SaltedKeys;
import io.trino.execution.SaltedKeys.SaltedKey;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.execution.TestingRemoteTaskFactory.TestingRemoteTask;
import io.trino.execution.TestingRemoteTaskFactory.TestingRemoteTask.ExtractJoinKey;
import io.trino.execution.TestingRemoteTaskFactory.TestingRemoteTask.InstallJoinKey;
import io.trino.operator.RetryPolicy;
import io.trino.spi.Page;
import io.trino.sql.planner.Partitioning;
import io.trino.sql.planner.PartitioningHandle;
import io.trino.sql.planner.PartitioningScheme;
import io.trino.sql.planner.PlanFragment;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.iterative.rule.test.PlanBuilder;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinNode.EquiJoinClause;
import io.trino.sql.planner.plan.PlanFragmentId;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.RemoteSourceNode;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;
import java.util.stream.IntStream;

import static com.google.common.collect.Iterables.getLast;
import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.slice.Slices.EMPTY_SLICE;
import static io.airlift.slice.Slices.utf8Slice;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.SystemSessionProperties.JOIN_HOT_KEY_SALTING_ENABLED;
import static io.trino.SystemSessionProperties.JOIN_HOT_KEY_SALTING_MAX_BUILD_SIZE;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.execution.JoinKeySalting.ExtractionStatus.NOT_READY;
import static io.trino.execution.JoinKeySalting.ExtractionStatus.TOO_LARGE;
import static io.trino.execution.JoinKeySalting.ExtractionStatus.UNAVAILABLE;
import static io.trino.execution.JoinKeySalting.InstallationStatus.ACCEPTED;
import static io.trino.execution.JoinKeySalting.InstallationStatus.REFUSED;
import static io.trino.execution.buffer.CompressionCodec.LZ4;
import static io.trino.execution.buffer.TestingPagesSerdes.createTestingPagesSerdeFactory;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_ARBITRARY_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_HASH_DISTRIBUTION;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static io.trino.sql.planner.plan.ExchangeNode.Type.REPARTITION;
import static io.trino.sql.planner.plan.JoinNode.DistributionType.PARTITIONED;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.testing.assertions.Assert.assertEventually;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
final class TestJoinSkewCoordinator
{
    private static final DataSize MAX_BUILD_SIZE = DataSize.of(14, MEGABYTE);
    private static final Session SESSION = testSessionBuilder()
            .setSystemProperty(JOIN_HOT_KEY_SALTING_ENABLED, "true")
            .setSystemProperty(JOIN_HOT_KEY_SALTING_MAX_BUILD_SIZE, MAX_BUILD_SIZE.toString())
            .build();
    private static final Symbol PROBE_KEY = new Symbol(BIGINT, "probe_key");
    private static final Symbol BUILD_KEY = new Symbol(BIGINT, "build_key");
    private static final PlanFragmentId JOIN = new PlanFragmentId("1");
    private static final PlanFragmentId PROBE = new PlanFragmentId("2");
    private static final PlanFragmentId SECOND_PROBE = new PlanFragmentId("3");
    private static final PlanFragmentId BUILD = new PlanFragmentId("4");

    private static final int[] PARTITIONS = {0, 1, 2, 3};
    private static final Slice KEY = utf8Slice("key");
    private static final Slice OTHER_KEY = utf8Slice("other key");
    private static final Slice ROWS = rows(4);

    private final ScheduledExecutorService timer = newSingleThreadScheduledExecutor(daemonThreadsNamed("test-join-skew-%s"));

    @AfterAll
    void tearDown()
    {
        timer.shutdownNow();
    }

    @Test
    void testSaltableFragments()
    {
        JoinSkewCoordinator coordinator = create(SESSION, PARTITIONS).orElseThrow();
        assertThat(ImmutableList.of(PROBE, SECOND_PROBE)).allMatch(coordinator::isProbeSource);
        assertThat(ImmutableList.of(JOIN, BUILD)).noneMatch(coordinator::isProbeSource);

        assertThat(create(testSessionBuilder().build(), PARTITIONS)).describedAs("disabled").isEmpty();
        assertThat(create(SESSION, new int[1])).describedAs("one partition").isEmpty();
        assertThat(create(SESSION, new int[] {0, 1, 0, 1})).describedAs("two buckets in a partition").isEmpty();
        PlanNode reader = new RemoteSourceNode(new PlanNodeId("reader"), SECOND_PROBE, ImmutableList.of(PROBE_KEY), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        assertThat(create(SESSION, PARTITIONS, fragment(new PlanFragmentId("5"), reader, FIXED_HASH_DISTRIBUTION, Partitioning.create(FIXED_ARBITRARY_DISTRIBUTION, ImmutableList.of()))))
                .describedAs("another consumer of one probe source")
                .isEmpty();
    }

    @Test
    void testSaltsOnceEveryPeerAnswered()
    {
        Query query = new Query();
        TestingRemoteTask probe = query.addProbeTask(PROBE);
        TestingRemoteTask unionedProbe = query.addProbeTask(SECOND_PROBE);

        // neither task has enough rows of the key on its own
        probe.reportOutputSkew(report(100_000, new HotKey(KEY, 1, 40_000)));
        assertThat(query.extractRequests(1)).isEmpty();
        unionedProbe.reportOutputSkew(report(50_000, new HotKey(KEY, 1, 40_000)));
        ExtractJoinKey extraction = getOnlyElement(query.extractRequests(1));
        assertThat(extraction.key()).isEqualTo(KEY);
        assertThat(extraction.keyOrder()).containsExactly(0);
        assertThat(extraction.maxBytes()).isEqualTo(MAX_BUILD_SIZE.toBytes());

        extraction.response().set(ExtractedKey.extracted(ROWS));
        assertThat(query.installRequests(1)).describedAs("the home task has the rows").isEmpty();
        assertThat(getOnlyElement(query.installRequests(0)).rows()).isEqualTo(ROWS);
        getOnlyElement(query.installRequests(0)).response().set(REFUSED);
        getOnlyElement(query.installRequests(2)).response().set(ACCEPTED);
        assertThat(probe.getSaltedKeys()).isEmpty();
        getOnlyElement(query.installRequests(3)).response().set(ACCEPTED);

        SaltedKey salted = new SaltedKey(KEY, 1, ImmutableList.of(1, 2, 3));
        SaltedKeys first = new SaltedKeys(1, ImmutableList.of(salted));
        assertThat(probe.getSaltedKeys()).containsExactly(first);
        assertThat(unionedProbe.getSaltedKeys()).containsExactly(first);
        TestingRemoteTask lateProbe = query.addProbeTask(PROBE);
        assertThat(lateProbe.getSaltedKeys()).containsExactly(first);

        // a later key adds to the first one, and the first one is not tried again
        lateProbe.reportOutputSkew(report(200_000, new HotKey(KEY, 1, 80_000), new HotKey(OTHER_KEY, 0, 70_000)));
        assertThat(query.extractRequests(1)).hasSize(1);
        getOnlyElement(query.extractRequests(0)).response().set(ExtractedKey.extracted(EMPTY_SLICE));
        SaltedKeys second = new SaltedKeys(2, ImmutableList.of(salted, new SaltedKey(OTHER_KEY, 0, ImmutableList.of(0, 1, 2, 3))));
        assertThat(probe.getSaltedKeys()).containsExactly(first, second);
        assertThat(unionedProbe.getSaltedKeys()).containsExactly(first, second);
        assertThat(lateProbe.getSaltedKeys()).containsExactly(first, second);
        for (int partition = 0; partition < PARTITIONS.length; partition++) {
            assertThat(query.installRequests(partition)).describedAs("a key without build rows needs no install").hasSizeLessThanOrEqualTo(1);
        }
    }

    @Test
    void testWaitsForAllJoinTasksAndEnoughRows()
    {
        Query query = new Query(PARTITIONS.length, 3);
        TestingRemoteTask probe = query.addProbeTask(PROBE);
        probe.reportOutputSkew(report(100_000, new HotKey(KEY, 0, 90_000)));
        assertThat(query.extractRequests(0)).isEmpty();
        query.addJoinTask(3);
        assertThat(query.extractRequests(0)).hasSize(1);

        // a request at a time, and none for a key with less than 5% of the rows
        probe.reportOutputSkew(report(4_000_000, new HotKey(OTHER_KEY, 1, 3_000_000), new HotKey(utf8Slice("rare"), 2, 190_000)));
        assertThat(query.extractRequests(1)).isEmpty();
        getOnlyElement(query.extractRequests(0)).response().set(ExtractedKey.withoutRows(UNAVAILABLE));
        assertThat(query.extractRequests(1)).hasSize(1);
        getOnlyElement(query.extractRequests(1)).response().set(ExtractedKey.withoutRows(UNAVAILABLE));
        // an older report that arrives late changes nothing
        probe.reportOutputSkew(report(1_000_000, new HotKey(utf8Slice("rare"), 2, 180_000)));
        assertThat(query.extractRequests(2)).isEmpty();
    }

    @Test
    void testLargeKeyGoesToFewPeers()
    {
        Query query = new Query(6, 6);
        TestingRemoteTask probe = query.addProbeTask(PROBE);
        // The limit counts the size without compression
        Slice rows = rows((int) MAX_BUILD_SIZE.toBytes());
        probe.reportOutputSkew(report(300_000, new HotKey(KEY, 2, 150_000), new HotKey(OTHER_KEY, 2, 100_000)));

        // 64 MB allow four copies, counting the one of the home task
        getOnlyElement(query.extractRequests(2)).response().set(ExtractedKey.extracted(rows));
        assertThat(IntStream.range(0, 6).map(partition -> query.installRequests(partition).size())).containsExactly(0, 0, 0, 1, 1, 1);
        IntStream.range(3, 6).forEach(peer -> getOnlyElement(query.installRequests(peer)).response().set(ACCEPTED));
        assertThat(getOnlyElement(probe.getSaltedKeys()).keys()).containsExactly(new SaltedKey(KEY, 2, ImmutableList.of(2, 3, 4, 5)));

        // the next key starts with the peers the first one left out
        assertThat(query.extractRequests(2)).hasSize(2);
        getLast(query.extractRequests(2)).response().set(ExtractedKey.extracted(rows));
        assertThat(IntStream.range(0, 6).map(partition -> query.installRequests(partition).size())).containsExactly(1, 1, 0, 2, 1, 1);
    }

    @Test
    void testDroppedKeyDoesNotStopTheNext()
    {
        testDroppedKey(query -> getOnlyElement(query.extractRequests(0)).response().set(ExtractedKey.withoutRows(TOO_LARGE)));
        testDroppedKey(query -> getOnlyElement(query.extractRequests(0)).response().set(ExtractedKey.withoutRows(UNAVAILABLE)));
        testDroppedKey(query -> getOnlyElement(query.extractRequests(0)).response().setException(new TimeoutException()));
        testDroppedKey(query -> {
            getOnlyElement(query.extractRequests(0)).response().set(ExtractedKey.extracted(ROWS));
            getOnlyElement(query.installRequests(1)).response().set(REFUSED);
            getOnlyElement(query.installRequests(2)).response().setException(new TimeoutException());
            getOnlyElement(query.installRequests(3)).response().setException(new RuntimeException("failed"));
        });
    }

    private void testDroppedKey(Consumer<Query> drop)
    {
        Query query = new Query();
        TestingRemoteTask probe = query.addProbeTask(PROBE);
        OutputSkewReport report = report(300_000, new HotKey(KEY, 0, 200_000), new HotKey(OTHER_KEY, 3, 90_000));
        probe.reportOutputSkew(report);
        assertThat(query.extractRequests(3)).isEmpty();
        drop.accept(query);
        assertThat(probe.getSaltedKeys()).isEmpty();
        getOnlyElement(query.extractRequests(3)).response().set(ExtractedKey.extracted(EMPTY_SLICE));
        assertThat(getOnlyElement(probe.getSaltedKeys())).isEqualTo(new SaltedKeys(1, ImmutableList.of(new SaltedKey(OTHER_KEY, 3, ImmutableList.of(0, 1, 2, 3)))));

        probe.reportOutputSkew(report);
        assertThat(query.extractRequests(0)).describedAs("a dropped key is not tried again").hasSize(1);
    }

    @Test
    void testAsksAgainUntilKeyIsReady()
    {
        Query query = new Query();
        TestingRemoteTask probe = query.addProbeTask(PROBE);
        probe.reportOutputSkew(report(300_000, new HotKey(KEY, 0, 200_000)));
        getOnlyElement(query.extractRequests(0)).response().set(ExtractedKey.withoutRows(NOT_READY));
        assertEventually(() -> assertThat(query.extractRequests(0)).hasSize(2));
        getLast(query.extractRequests(0)).response().set(ExtractedKey.extracted(ROWS));

        // One peer becomes ready, and one never does
        answerInstall(query, 1, ACCEPTED);
        answerInstall(query, 2, InstallationStatus.NOT_READY, ACCEPTED);
        answerInstall(query, 3, InstallationStatus.NOT_READY, InstallationStatus.NOT_READY, InstallationStatus.NOT_READY, InstallationStatus.NOT_READY);
        assertTargets(probe, 1, 0, 1, 2);
        assertThat(query.installRequests(1)).hasSize(1);

        // The peer that was never ready is asked once for the next key, and does not hold it back
        extractNextKey(query, probe, OTHER_KEY);
        answerInstall(query, 1, ACCEPTED);
        answerInstall(query, 2, ACCEPTED);
        answerInstall(query, 3, InstallationStatus.NOT_READY);
        assertTargets(probe, 2, 0, 1, 2);

        // Once it accepts a key, it has all its attempts again
        extractNextKey(query, probe, utf8Slice("accepted key"));
        IntStream.rangeClosed(1, 3).forEach(peer -> answerInstall(query, peer, ACCEPTED));
        assertTargets(probe, 3, 0, 1, 2, 3);
        extractNextKey(query, probe, utf8Slice("last key"));
        answerInstall(query, 1, ACCEPTED);
        answerInstall(query, 2, ACCEPTED);
        answerInstall(query, 3, InstallationStatus.NOT_READY, InstallationStatus.NOT_READY, InstallationStatus.NOT_READY, ACCEPTED);
        assertTargets(probe, 4, 0, 1, 2, 3);
    }

    @Test
    void testStarvedPeersGetAllAttemptsWithoutOthers()
    {
        Query query = new Query();
        TestingRemoteTask probe = query.addProbeTask(PROBE);
        extractNextKey(query, probe, KEY);
        for (int attempt = 0; attempt < 4; attempt++) {
            IntStream.rangeClosed(1, 3).forEach(peer -> answerInstall(query, peer, InstallationStatus.NOT_READY));
        }

        // No peer accepted the first key, and one frees up just in time for the next
        extractNextKey(query, probe, OTHER_KEY);
        for (int attempt = 0; attempt < 3; attempt++) {
            IntStream.rangeClosed(1, 3).forEach(peer -> answerInstall(query, peer, InstallationStatus.NOT_READY));
        }
        answerInstall(query, 1, ACCEPTED);
        answerInstall(query, 2, InstallationStatus.NOT_READY);
        answerInstall(query, 3, InstallationStatus.NOT_READY);
        assertTargets(probe, 1, 0, 1);
    }

    private static void extractNextKey(Query query, TestingRemoteTask probe, Slice key)
    {
        probe.reportOutputSkew(report(300_000, new HotKey(key, 0, 200_000)));
        assertEventually(() -> assertThat(getLast(query.extractRequests(0)).key()).isEqualTo(key));
        getLast(query.extractRequests(0)).response().set(ExtractedKey.extracted(ROWS));
    }

    private static void answerInstall(Query query, int peer, InstallationStatus... answers)
    {
        for (InstallationStatus answer : answers) {
            assertEventually(() -> assertThat(getLast(query.installRequests(peer)).response()).isNotDone());
            getLast(query.installRequests(peer)).response().set(answer);
        }
    }

    // Checks the number of salted keys, and the targets of the latest one
    private static void assertTargets(TestingRemoteTask probe, int keys, Integer... targets)
    {
        assertEventually(() -> assertThat(probe.getSaltedKeys()).hasSize(keys));
        assertThat(getLast(getLast(probe.getSaltedKeys()).keys()).targetPartitions()).containsExactly(targets);
    }

    @Test
    void testFinishedStageDropsPendingWork()
    {
        // The join is done
        Query query = new Query();
        TestingRemoteTask probe = query.addProbeTask(PROBE);
        OutputSkewReport report = report(300_000, new HotKey(KEY, 0, 200_000));
        probe.reportOutputSkew(report);
        query.coordinator.stageFinished(JOIN);
        assertThat(getOnlyElement(query.extractRequests(0)).response()).isCancelled();
        probe.reportOutputSkew(report);
        assertThat(query.extractRequests(0)).hasSize(1);

        // All probe sources are done
        query = new Query();
        probe = query.addProbeTask(PROBE);
        probe.reportOutputSkew(report);
        getOnlyElement(query.extractRequests(0)).response().set(ExtractedKey.extracted(ROWS));
        getOnlyElement(query.installRequests(1)).response().set(ACCEPTED);
        query.coordinator.stageFinished(PROBE);
        assertThat(getOnlyElement(query.installRequests(2)).response()).isNotDone();
        query.coordinator.stageFinished(SECOND_PROBE);
        assertThat(getOnlyElement(query.installRequests(2)).response()).isCancelled();
        assertThat(probe.getSaltedKeys()).isEmpty();
        assertThat(query.addProbeTask(PROBE).getSaltedKeys()).isEmpty();
    }

    // A page that compresses to almost nothing
    private static Slice rows(int uncompressedBytes)
    {
        return createTestingPagesSerdeFactory(LZ4)
                .createSerializer(Optional.empty())
                .serialize(new Page(createStringsBlock("x".repeat(uncompressedBytes))));
    }

    private static OutputSkewReport report(long rowCount, HotKey... hotKeys)
    {
        return new OutputSkewReport(rowCount, ImmutableList.copyOf(hotKeys));
    }

    private Optional<JoinSkewCoordinator> create(Session session, int[] bucketToPartition, PlanFragment... otherConsumers)
    {
        PlanBuilder builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, session);
        JoinNode join = builder.join(
                INNER,
                PARTITIONED,
                builder.remoteSource(ImmutableList.of(PROBE, SECOND_PROBE), ImmutableList.of(PROBE_KEY), Optional.empty(), REPARTITION, RetryPolicy.NONE),
                builder.remoteSource(ImmutableList.of(BUILD), ImmutableList.of(BUILD_KEY), Optional.empty(), REPARTITION, RetryPolicy.NONE),
                new EquiJoinClause(PROBE_KEY, BUILD_KEY));
        return JoinSkewCoordinator.create(
                session,
                ImmutableList.<PlanFragment>builder()
                        .add(otherConsumers)
                        .add(fragment(JOIN, join, FIXED_HASH_DISTRIBUTION, Partitioning.create(FIXED_ARBITRARY_DISTRIBUTION, ImmutableList.of())))
                        .add(fragment(PROBE, builder.values(PROBE_KEY), FIXED_ARBITRARY_DISTRIBUTION, Partitioning.create(FIXED_HASH_DISTRIBUTION, ImmutableList.of(PROBE_KEY))))
                        .add(fragment(SECOND_PROBE, builder.values(PROBE_KEY), FIXED_ARBITRARY_DISTRIBUTION, Partitioning.create(FIXED_HASH_DISTRIBUTION, ImmutableList.of(PROBE_KEY))))
                        .add(fragment(BUILD, builder.values(BUILD_KEY), FIXED_ARBITRARY_DISTRIBUTION, Partitioning.create(FIXED_HASH_DISTRIBUTION, ImmutableList.of(BUILD_KEY))))
                        .build(),
                _ -> bucketToPartition,
                directExecutor(),
                timer);
    }

    private static PlanFragment fragment(PlanFragmentId id, PlanNode root, PartitioningHandle partitioning, Partitioning outputPartitioning)
    {
        return new PlanFragment(
                id,
                root,
                ImmutableSet.copyOf(root.getOutputSymbols()),
                partitioning,
                OptionalInt.empty(),
                ImmutableList.of(),
                new PartitioningScheme(outputPartitioning, root.getOutputSymbols()),
                OptionalInt.empty(),
                StatsAndCosts.empty(),
                ImmutableList.of(),
                ImmutableMap.of());
    }

    // A join of a build and the union of two probe sources
    private final class Query
    {
        private final JoinSkewCoordinator coordinator;
        private final List<TestingRemoteTask> joinTasks = new ArrayList<>();
        private int probeTasks;

        private Query()
        {
            this(PARTITIONS.length, PARTITIONS.length);
        }

        private Query(int partitionCount, int joinTaskCount)
        {
            coordinator = create(SESSION, IntStream.range(0, partitionCount).toArray()).orElseThrow();
            for (int partition = 0; partition < joinTaskCount; partition++) {
                addJoinTask(partition);
            }
        }

        public void addJoinTask(int partition)
        {
            joinTasks.add(createTask(JOIN, partition));
        }

        public TestingRemoteTask addProbeTask(PlanFragmentId fragmentId)
        {
            probeTasks++;
            return createTask(fragmentId, probeTasks);
        }

        public List<ExtractJoinKey> extractRequests(int partition)
        {
            return joinTasks.get(partition).getExtractRequests();
        }

        public List<InstallJoinKey> installRequests(int partition)
        {
            return joinTasks.get(partition).getInstallRequests();
        }

        private TestingRemoteTask createTask(PlanFragmentId fragmentId, int partition)
        {
            TaskId taskId = new TaskId(new StageId("query", Integer.parseInt(fragmentId.toString())), partition, 0);
            PlanBuilder builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, SESSION);
            TestingRemoteTask task = new TestingRemoteTask(taskId, "node", fragment(fragmentId, builder.values(PROBE_KEY), FIXED_ARBITRARY_DISTRIBUTION, Partitioning.create(FIXED_ARBITRARY_DISTRIBUTION, ImmutableList.of())));
            coordinator.taskCreated(fragmentId, task);
            return task;
        }
    }
}
