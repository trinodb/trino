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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import io.airlift.slice.Slice;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.trino.execution.JoinKeySalting.ExtractedKey;
import io.trino.execution.v2.memory.DynamicQueryBudget;
import io.trino.execution.v2.memory.MaintenanceHeadroom;
import io.trino.execution.v2.spill.LocalSpillStorage;
import io.trino.execution.v2.spill.SpillStorage;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.FlatHashStrategyCompiler;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.operator.TaskContext;
import io.trino.operator.join.JoinType;
import io.trino.operator.output.PartitioningKeySerde;
import io.trino.operator.project.SelectedPositions;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.spiller.SpillSpaceTracker;
import io.trino.spiller.SpillerStats;
import io.trino.sql.gen.JoinFilterFunctionCompiler.JoinFilterFunctionFactory;
import io.trino.sql.planner.plan.PlanNodeId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.IntStream;

import static com.google.common.io.MoreFiles.listFiles;
import static com.google.common.util.concurrent.MoreExecutors.newDirectExecutorService;
import static io.airlift.slice.Slices.EMPTY_SLICE;
import static io.airlift.units.DataSize.Unit.GIGABYTE;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.block.BlockAssertions.createDoublesBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.execution.JoinKeySalting.ExtractionStatus.EXTRACTED;
import static io.trino.execution.JoinKeySalting.ExtractionStatus.TOO_LARGE;
import static io.trino.execution.JoinKeySalting.ExtractionStatus.UNAVAILABLE;
import static io.trino.execution.JoinKeySalting.InstallationStatus.ACCEPTED;
import static io.trino.execution.JoinKeySalting.InstallationStatus.NOT_READY;
import static io.trino.execution.JoinKeySalting.InstallationStatus.REFUSED;
import static io.trino.execution.SplitRunner.BlockedReason.OPERATOR;
import static io.trino.execution.SplitRunner.BlockedReason.OUTPUT;
import static io.trino.execution.SplitRunner.BlockedReason.SOURCE;
import static io.trino.execution.buffer.CompressionCodec.NONE;
import static io.trino.execution.v2.TestingHashJoins.hashJoin;
import static io.trino.execution.v2.memory.ReclaimPriority.EVACUATION;
import static io.trino.execution.v2.memory.ReclaimPriority.ROUTINE;
import static io.trino.metadata.InternalBlockEncodingSerde.TESTING_BLOCK_ENCODING_SERDE;
import static io.trino.operator.join.JoinType.INNER;
import static io.trino.operator.join.JoinType.PROBE_OUTER;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.testing.assertions.Assert.assertEqualsIgnoreOrder;
import static io.trino.testing.assertions.Assert.assertEventually;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_METHOD;

/// The home join holds the build rows of the hot key. A peer join does not, and takes some of
/// the key's probe rows once it has a copy of the build rows.
@TestInstance(PER_METHOD)
@Timeout(60)
final class TestHashJoinSalting
{
    private static final PlanNodeId ID = new PlanNodeId("join");
    private static final FlatHashStrategyCompiler STRATEGY_COMPILER = new FlatHashStrategyCompiler(new TypeOperators(), new NullSafeHashCompiler(new TypeOperators()));
    // The two keys, a payload, and the limit the join filter reads
    private static final List<Type> BUILD_TYPES = ImmutableList.of(DOUBLE, VARCHAR, BIGINT, BIGINT);
    // The two keys, a row id, and the minimum the join filter reads
    private static final List<Type> PROBE_TYPES = BUILD_TYPES;
    // The probe side is partitioned by the second join key, then the first
    private static final List<Integer> KEY_ORDER = ImmutableList.of(1, 0);
    private static final long MAX_BYTES = DataSize.of(16, MEGABYTE).toBytes();
    private static final long REJECT_ALL = 1_000_000;

    private final V2DriverHarness harness = V2DriverHarness.create(DataSize.of(64, MEGABYTE), TEST_SESSION, 2);
    @TempDir
    private Path spillPath;

    @AfterEach
    void tearDown()
    {
        harness.close();
    }

    private record Row(Double key, String name, Long id, Long bound) {}

    private record JoinedRow(Long probeId, Double buildKey, Long payload) {}

    @ParameterizedTest
    @CsvSource({
            "INNER, false",
            "INNER, true",
            "PROBE_OUTER, false",
            "PROBE_OUTER, true",
    })
    void testInstalledKeyJoinsLikeOwnRows(JoinType joinType, boolean filtered)
            throws Exception
    {
        for (int hotRows : new int[] {0, 1, 3_000}) {
            List<Page> peerBuild = ImmutableList.of(coldBuildPage());
            List<Page> probe = probePages(hotRows);

            HashJoin home = join(filtered, Optional.empty());
            HashJoinSalting homeSalting = enableSalting(home, harness.task());
            List<ListenableFuture<ExtractedKey>> requests = ImmutableList.of(
                    homeSalting.extractKey(key(0.0, "hot"), KEY_ORDER, MAX_BYTES),
                    homeSalting.extractKey(key(-0.0, "hot"), KEY_ORDER, MAX_BYTES));
            assertThat(requests).noneMatch(ListenableFuture::isDone);
            build(home, harness.task(), ImmutableList.of(hotBuildPage(hotRows), page(new Row(5.0, "home", 900L, 0L))));
            Page unmatched = page(new Row(77.0, "none", 0L, 0L));
            probe(home, harness.task(), joinType, ImmutableList.of(unmatched, unmatched), ImmutableMap.of(), new ArrayList<>(), true).awaitSuccess();
            List<Slice> extracted = new ArrayList<>();
            for (ListenableFuture<ExtractedKey> request : requests) {
                assertThat(request.get(10, SECONDS).status()).isEqualTo(EXTRACTED);
                extracted.add(request.get().rows());
            }
            if (hotRows == 0) {
                assertThat(extracted).allMatch(rows -> rows.length() == 0);
                continue;
            }

            HashJoin peer = join(filtered, Optional.empty());
            HashJoinSalting peerSalting = enableSalting(peer, harness.task());
            build(peer, harness.task(), peerBuild);
            List<JoinedRow> actual = new ArrayList<>();
            // The first page has been joined when the key arrives. It then arrives again, also in its other encoding.
            probe(peer, harness.task(), joinType, probe, ImmutableMap.of(
                    1, () -> assertThat(peerSalting.installKey(extracted.getFirst())).isEqualTo(ACCEPTED),
                    2, () -> assertThat(extracted).allMatch(rows -> peerSalting.installKey(rows) == ACCEPTED)), actual, true).awaitSuccess();

            HashJoin unsalted = join(filtered, Optional.empty());
            build(unsalted, harness.task(), ImmutableList.of(coldBuildPage(), hotBuildPage(hotRows)));
            List<JoinedRow> expected = new ArrayList<>();
            probe(unsalted, harness.task(), joinType, probe, ImmutableMap.of(), expected, true).awaitSuccess();

            assertEqualsIgnoreOrder(actual, expected);
            assertThat(peerSalting.installKey(extracted.getFirst())).describedAs("install after the join ended").isEqualTo(REFUSED);
            harness.assertReservation(0);
        }
    }

    @ParameterizedTest
    @EnumSource(value = JoinType.class, names = {"INNER", "PROBE_OUTER"})
    void testEmptyBuildTakesKey(JoinType joinType)
            throws Exception
    {
        Slice rows = hotKeyRows(1, false);
        Page probe = page(new Row(0.0, "hot", 1L, 0L), new Row(3.0, "cold", 2L, 0L));
        List<JoinedRow> expected = new ArrayList<>();
        expected.add(new JoinedRow(1L, 0.0, 0L));
        if (joinType == PROBE_OUTER) {
            expected.add(new JoinedRow(2L, null, null));
        }

        // Installed while a probe waits for the build, which then turns out empty
        HashJoin installedFirst = join(false, Optional.empty());
        HashJoinSalting salting = enableSalting(installedFirst, harness.task());
        List<JoinedRow> actual = new ArrayList<>();
        TestingExchangeDriver driver = probe(installedFirst, harness.task(), joinType, ImmutableList.of(probe), ImmutableMap.of(), actual, true);
        driver.assertBlocked(OPERATOR);
        assertThat(salting.installKey(rows)).isEqualTo(ACCEPTED);
        build(installedFirst, harness.task(), ImmutableList.of());
        driver.awaitSuccess();
        assertEqualsIgnoreOrder(actual, expected);

        // Installed after the empty build, before any probe could stop reading for it
        HashJoin builtFirst = join(false, Optional.empty());
        salting = enableSalting(builtFirst, harness.task());
        build(builtFirst, harness.task(), ImmutableList.of());
        assertThat(salting.installKey(rows)).isEqualTo(ACCEPTED);
        actual.clear();
        probe(builtFirst, harness.task(), joinType, ImmutableList.of(probe), ImmutableMap.of(), actual, true).awaitSuccess();
        assertEqualsIgnoreOrder(actual, expected);
    }

    @Test
    void testJoinThatStoppedReadingRefusesKey()
            throws Exception
    {
        Slice rows = hotKeyRows(1, false);
        HashJoin join = join(false, Optional.empty());
        HashJoinSalting salting = enableSalting(join, harness.task());
        SettableFuture<Void> neverArrives = SettableFuture.create();
        EndpointFactory<Source> source = V2DriverHarness.source(context -> _ -> context.await(neverArrives, SOURCE));
        TestingExchangeDriver driver = harness.submit(
                harness.newDriver(),
                source,
                ImmutableList.of(probeFactory(join, INNER)),
                V2DriverHarness.sink(2, _ -> _ -> true),
                Optional.empty());
        driver.assertBlocked(SOURCE);
        build(join, harness.task(), ImmutableList.of());
        driver.awaitSuccess();

        // The probe side is still open for drivers, but none of them will read
        assertThat(salting.installKey(rows)).isEqualTo(REFUSED);
        join.noMoreProbes();
    }

    @ParameterizedTest
    @EnumSource(value = JoinType.class, names = {"INNER", "PROBE_OUTER"})
    void testPeerEvictedDuringProbe(JoinType joinType)
            throws Exception
    {
        Slice rows = hotKeyRows(3_000, true);
        SpillTask spilling = new SpillTask();
        HashJoin peer = join(true, Optional.of(spilling.storage));
        HashJoinSalting salting = enableSalting(peer, spilling.task);
        List<Page> peerBuild = ImmutableList.of(coldBuildPage(), rowsPage(3_000, i -> new Row(4.0, "wide", 10_000L + i, (long) i)));
        build(peer, spilling.task, peerBuild);
        assertThat(salting.installKey(rows)).isEqualTo(ACCEPTED);

        List<Page> probe = new ArrayList<>(probePages(3_000));
        probe.addFirst(page(
                new Row(4.0, "wide", 500L, 1_000L),
                new Row(0.0, "hot", 501L, 0L),
                new Row(1.0, "hot", 502L, 0L),
                new Row(-0.0, "hot", 503L, REJECT_ALL),
                new Row(null, "hot", 504L, 0L),
                new Row(0.0, "hot", 505L, 1_500L)));
        List<JoinedRow> actual = new ArrayList<>();
        CountDownLatch emitting = new CountDownLatch(1);
        SettableFuture<Void> resume = SettableFuture.create();
        TestingExchangeDriver driver = probe(peer, spilling.task, joinType, probe, ImmutableMap.of(), actual, true, context -> {
            if (emitting.getCount() > 0) {
                emitting.countDown();
                context.await(resume, OUTPUT);
            }
        });
        // The batch waits with a part of the hot key's output, before its other rows
        assertThat(emitting.await(10, SECONDS)).isTrue();
        driver.assertBlocked(OUTPUT);
        DynamicQueryBudget budget = spilling.budget();
        long budgetBytes = budget.budgetBytes();
        budget.setBudget(0, EVACUATION);
        assertEventually(new Duration(10, SECONDS), () -> assertThat(listFiles(spillPath)).isNotEmpty());
        budget.setBudget(budgetBytes, ROUTINE);
        resume.set(null);
        driver.awaitSuccess();

        HashJoin unsalted = join(true, Optional.empty());
        List<Page> allRows = ImmutableList.<Page>builder().addAll(peerBuild).add(hotBuildPage(3_000)).build();
        build(unsalted, harness.task(), allRows);
        List<JoinedRow> expected = new ArrayList<>();
        probe(unsalted, harness.task(), joinType, probe, ImmutableMap.of(), expected, true).awaitSuccess();
        assertEqualsIgnoreOrder(actual, expected);
        spilling.assertReleased();
    }

    @Test
    void testExtraction()
            throws Exception
    {
        SpillTask spilling = new SpillTask();
        HashJoin home = join(true, Optional.of(spilling.storage));
        HashJoinSalting salting = enableSalting(home, spilling.task);

        ListenableFuture<ExtractedKey> nullKey = salting.extractKey(key(null, "hot"), KEY_ORDER, MAX_BYTES);
        assertThat(nullKey.get()).isEqualTo(ExtractedKey.extracted(EMPTY_SLICE));

        ListenableFuture<ExtractedKey> withdrawn = salting.extractKey(key(0.0, "hot"), KEY_ORDER, MAX_BYTES);
        ListenableFuture<ExtractedKey> resident = salting.extractKey(key(0.0, "hot"), KEY_ORDER, MAX_BYTES);
        ListenableFuture<ExtractedKey> tooLarge = salting.extractKey(key(0.0, "hot"), KEY_ORDER, 10_000);
        withdrawn.cancel(false);
        build(home, spilling.task, ImmutableList.of(hotBuildPage(3_000)));

        List<ListenableFuture<ExtractedKey>> evicted = new ArrayList<>();
        SettableFuture<Void> resume = SettableFuture.create();
        List<JoinedRow> actual = new ArrayList<>();
        Page unmatched = page(new Row(77.0, "none", 1L, 0L));
        EndpointFactory<Source> source = V2DriverHarness.source(context -> output -> {
            for (int i = 0; i < 2; i++) {
                assertThat(output.emitPage(unmatched)).isTrue();
            }
            context.await(resume, SOURCE);
            assertThat(output.emitPage(unmatched)).isTrue();
        });
        TestingExchangeDriver driver = submitProbe(home, spilling.task, INNER, source, actual, true, _ -> {});
        assertThat(resident.get(10, SECONDS).status()).isEqualTo(EXTRACTED);
        assertThat(tooLarge.get(10, SECONDS).status()).isEqualTo(TOO_LARGE);

        driver.assertBlocked(SOURCE);
        DynamicQueryBudget budget = spilling.budget();
        long budgetBytes = budget.budgetBytes();
        budget.setBudget(0, EVACUATION);
        assertEventually(new Duration(10, SECONDS), () -> assertThat(listFiles(spillPath)).isNotEmpty());
        budget.setBudget(budgetBytes, ROUTINE);
        evicted.add(salting.extractKey(key(0.0, "hot"), KEY_ORDER, MAX_BYTES));
        // Not answered by the last batch
        evicted.add(salting.extractKey(key(0.0, "hot"), KEY_ORDER, MAX_BYTES));
        resume.set(null);
        driver.awaitSuccess();
        evicted.add(salting.extractKey(key(0.0, "hot"), KEY_ORDER, MAX_BYTES));
        for (ListenableFuture<ExtractedKey> request : evicted) {
            assertThat(request.get(10, SECONDS).status()).isEqualTo(UNAVAILABLE);
        }
        assertThat(actual).isEmpty();
        spilling.assertReleased();
    }

    @Test
    void testExtractionDuringEviction()
            throws Exception
    {
        CountDownLatch pinned = new CountDownLatch(1);
        CountDownLatch unpin = new CountDownLatch(1);
        SpillTask spilling = new SpillTask();
        HashJoin home = join(Optional.of(filter(() -> {
            pinned.countDown();
            awaitLatch(unpin);
        })), Optional.of(spilling.storage));
        HashJoinSalting salting = enableSalting(home, spilling.task);
        build(home, spilling.task, ImmutableList.of(hotBuildPage(10)));

        SettableFuture<Void> resume = SettableFuture.create();
        EndpointFactory<Source> source = V2DriverHarness.source(context -> output -> {
            assertThat(output.emitPage(page(new Row(77.0, "none", 1L, 0L)))).isTrue();
            context.await(resume, SOURCE);
            assertThat(output.emitPage(page(new Row(78.0, "none", 2L, 0L)))).isTrue();
        });
        TestingExchangeDriver idle = submitProbe(home, spilling.task, INNER, source, new ArrayList<>(), false, _ -> {});
        idle.assertBlocked(SOURCE);
        List<JoinedRow> actual = new ArrayList<>();
        TestingExchangeDriver busy = probe(home, spilling.task, INNER, ImmutableList.of(page(new Row(0.0, "hot", 3L, 0L))), ImmutableMap.of(), actual, true);
        assertThat(pinned.await(10, SECONDS)).isTrue();

        // The idle driver starts the eviction, which the busy driver has to finish
        DynamicQueryBudget budget = spilling.budget();
        long budgetBytes = budget.budgetBytes();
        budget.setBudget(0, EVACUATION);
        assertEventually(new Duration(10, SECONDS), () -> assertThat(home.reclaimableResidentBytes()).isZero());
        budget.setBudget(budgetBytes, ROUTINE);
        ListenableFuture<ExtractedKey> request = salting.extractKey(key(0.0, "hot"), KEY_ORDER, MAX_BYTES);
        assertThat(listFiles(spillPath)).isEmpty();
        resume.set(null);
        assertThat(request.get(10, SECONDS).status()).isEqualTo(UNAVAILABLE);
        unpin.countDown();

        busy.awaitSuccess();
        idle.awaitSuccess();
        assertThat(actual).hasSize(10);
        spilling.assertReleased();
    }

    @Test
    void testAbort()
            throws Exception
    {
        HashJoin join = join(false, Optional.empty());
        HashJoinSalting salting = enableSalting(join, harness.task());
        build(join, harness.task(), ImmutableList.of(coldBuildPage()));
        Slice rows = hotKeyRows(3_000, false);
        assertThat(salting.installKey(rows)).isEqualTo(ACCEPTED);
        SettableFuture<Void> neverResumes = SettableFuture.create();
        TestingExchangeDriver driver = probe(join, harness.task(), INNER, probePages(3_000), ImmutableMap.of(), new ArrayList<>(), true, context -> context.await(neverResumes, OUTPUT));
        driver.assertBlocked(OUTPUT);
        ListenableFuture<ExtractedKey> request = salting.extractKey(key(1.0, "hot"), KEY_ORDER, MAX_BYTES);
        driver.cancel();

        assertThat(request.get(10, SECONDS).status()).isEqualTo(UNAVAILABLE);
        assertThat(salting.installKey(rows)).isEqualTo(REFUSED);
        harness.assertReservation(0);
    }

    @Test
    void testInstalledKeysTakeSmallPartOfQueryMemory()
            throws Exception
    {
        Slice smallKey = hotKeyRows(1, false);
        Slice largeKey = hotKeyRows(3_000, false);
        long queryMemoryLimit = DataSize.of(1, MEGABYTE).toBytes();
        HashJoin join = join(false, Optional.empty());
        HashJoinSalting salting = enableSalting(join, harness.task(), queryMemoryLimit);
        assertThat(salting.installKey(largeKey)).isEqualTo(REFUSED);
        harness.assertReservation(0);
        assertThat(salting.installKey(smallKey)).isEqualTo(ACCEPTED);
        assertThat(harness.task().getMemoryReservation().toBytes()).isBetween(1L, queryMemoryLimit / 16);
        join.noMoreProbes();
        harness.assertReservation(0);

        // The home task declines a key that is too large for the others
        HashJoin home = join(false, Optional.empty());
        ListenableFuture<ExtractedKey> request = enableSalting(home, harness.task(), queryMemoryLimit).extractKey(key(0.0, "hot"), KEY_ORDER, MAX_BYTES);
        build(home, harness.task(), ImmutableList.of(hotBuildPage(3_000)));
        probe(home, harness.task(), INNER, ImmutableList.of(page(new Row(77.0, "none", 0L, 0L))), ImmutableMap.of(), new ArrayList<>(), true).awaitSuccess();
        assertThat(request.get(10, SECONDS).status()).isEqualTo(TOO_LARGE);
    }

    @Test
    void testInstallNeverExceedsMemory()
            throws Exception
    {
        Slice rows = hotKeyRows(3_000, false);
        try (V2DriverHarness small = V2DriverHarness.create(DataSize.of(1, MEGABYTE))) {
            HashJoin join = join(false, Optional.empty());
            HashJoinSalting salting = enableSalting(join, small.task(), DataSize.of(64, MEGABYTE).toBytes());
            LocalMemoryContext pressure = small.task().aggregateUserMemoryContext().newLocalMemoryContext("pressure");
            pressure.setBytes(DataSize.of(924, KILOBYTE).toBytes());
            assertThat(salting.installKey(rows)).isEqualTo(NOT_READY);
            small.assertReservation(pressure.getBytes());

            // The same rows fit once other operators have released their memory
            pressure.close();
            assertThat(salting.installKey(rows)).isEqualTo(ACCEPTED);
            join.noMoreProbes();
            small.assertReservation(0);
        }
    }

    private Slice hotKeyRows(int count, boolean filtered)
            throws Exception
    {
        HashJoin home = join(filtered, Optional.empty());
        ListenableFuture<ExtractedKey> request = enableSalting(home, harness.task()).extractKey(key(0.0, "hot"), KEY_ORDER, MAX_BYTES);
        build(home, harness.task(), ImmutableList.of(hotBuildPage(count)));
        probe(home, harness.task(), INNER, ImmutableList.of(page(new Row(77.0, "none", 0L, 0L))), ImmutableMap.of(), new ArrayList<>(), true).awaitSuccess();
        assertThat(request.get(10, SECONDS).status()).isEqualTo(EXTRACTED);
        return request.get().rows();
    }

    // The bytes a probe task reports: the second join key, then the first
    private static Slice key(Double key, String name)
    {
        return new PartitioningKeySerde(ImmutableList.of(VARCHAR, DOUBLE), TESTING_BLOCK_ENCODING_SERDE)
                .encode(new Page(createStringsBlock(name), createDoublesBlock(key)), 0);
    }

    private static Page hotBuildPage(int rows)
    {
        return rowsPage(rows, i -> new Row(i % 2 == 0 ? 0.0 : -0.0, "hot", (long) i, (long) i));
    }

    // Each row shares at most one of its two keys with the hot key
    private static Page coldBuildPage()
    {
        return page(
                new Row(1.0, "hot", 100L, 5L),
                new Row(0.0, "cold", 101L, 5L),
                new Row(0.0, "cold", 102L, 6L),
                new Row(2.0, "x", 103L, 5L),
                new Row(null, "hot", 104L, 5L),
                new Row(0.0, null, 105L, 5L));
    }

    private static List<Page> probePages(int hotRows)
    {
        Page cold = page(
                new Row(1.0, "hot", 1L, 0L),
                new Row(0.0, "cold", 2L, 6L),
                new Row(9.0, "none", 3L, 0L),
                new Row(null, "hot", 4L, 0L),
                new Row(0.0, null, 5L, 0L));
        Page mixed = page(
                new Row(0.0, "hot", 10L, 0L),
                new Row(0.0, "cold", 11L, 0L),
                new Row(-0.0, "hot", 12L, hotRows / 2L),
                new Row(null, "hot", 13L, 0L),
                new Row(0.0, "hot", 14L, REJECT_ALL),
                new Row(0.0, null, 15L, 0L),
                new Row(9.0, "none", 16L, 0L),
                new Row(2.0, "x", 17L, 0L),
                new Row(0.0, "hot", 18L, 0L));
        Page hot = page(
                new Row(0.0, "hot", 20L, REJECT_ALL),
                new Row(-0.0, "hot", 21L, 0L),
                new Row(0.0, "hot", 22L, hotRows / 2L));
        Page run = new Page(
                RunLengthEncodedBlock.create(createDoublesBlock(0.0), 3),
                RunLengthEncodedBlock.create(createStringsBlock("hot"), 3),
                createLongsBlock(30L, 31L, 32L),
                createLongsBlock(0L, REJECT_ALL, hotRows / 2L));
        Page coldRun = new Page(
                RunLengthEncodedBlock.create(createDoublesBlock(0.0), 2),
                RunLengthEncodedBlock.create(createStringsBlock("cold"), 2),
                createLongsBlock(40L, 41L),
                createLongsBlock(0L, 0L));
        return ImmutableList.of(cold, mixed, hot, run, coldRun, page(new Row(2.0, "x", 50L, 0L), new Row(8.0, "none", 51L, 0L)));
    }

    private interface RowFactory
    {
        Row row(int index);
    }

    private static Page rowsPage(int count, RowFactory factory)
    {
        return page(IntStream.range(0, count).mapToObj(factory::row).toArray(Row[]::new));
    }

    private static Page page(Row... rows)
    {
        List<Row> list = Arrays.asList(rows);
        return new Page(
                createDoublesBlock(list.stream().map(Row::key).toList()),
                createStringsBlock(list.stream().map(Row::name).toList()),
                createLongsBlock(list.stream().map(Row::id).toList()),
                createLongsBlock(list.stream().map(Row::bound).toList()));
    }

    private HashJoin join(boolean filtered, Optional<LocalSpillStorage> storage)
    {
        return join(filtered ? Optional.of(filter(() -> {})) : Optional.empty(), storage);
    }

    private static HashJoin join(Optional<JoinFilterFunctionFactory> filter, Optional<LocalSpillStorage> storage)
    {
        return hashJoin(
                STRATEGY_COMPILER,
                1,
                BUILD_TYPES,
                ImmutableList.of(0, 1),
                ImmutableList.of(0, 2),
                Optional.empty(),
                filter,
                filter.isPresent() ? ImmutableList.of(3) : ImmutableList.of(),
                false,
                storage.map(SpillStorage.class::cast));
    }

    private static JoinFilterFunctionFactory filter(Runnable onFirstRow)
    {
        AtomicBoolean first = new AtomicBoolean(true);
        return (_, _, pages) -> (leftPosition, rightPosition, rightPage) -> {
            if (first.getAndSet(false)) {
                onFirstRow.run();
            }
            return BIGINT.getLong(pages.getFirst().getBlock(3), leftPosition) >= BIGINT.getLong(rightPage.getBlock(0), rightPosition);
        };
    }

    private static HashJoinSalting enableSalting(HashJoin join, TaskContext task)
    {
        long hardCap = task.getQueryContext().getDynamicQueryBudget().orElseThrow().hardCapBytes();
        return enableSalting(join, task, hardCap);
    }

    private static HashJoinSalting enableSalting(HashJoin join, TaskContext task, long queryMemoryLimit)
    {
        return join.enableSalting(new SaltedKeyExchange(queryMemoryLimit, task.aggregateUserMemoryContext(), TESTING_BLOCK_ENCODING_SERDE, task.getSession()));
    }

    // Returns once the build is ready. Its driver then waits until a probe asks for the table.
    private void build(HashJoin join, TaskContext task, List<Page> pages)
            throws Exception
    {
        EndpointFactory<Source> source = V2DriverHarness.values(pages);
        harness.submit(task.addPipelineContext(0, true, false, false).addDriverContext(), source, ImmutableList.of(), join.buildFactory(1, ID), Optional.empty());
        join.localBuildReady().get(10, SECONDS);
    }

    private static OperatorFactory probeFactory(HashJoin join, JoinType joinType)
    {
        return join.probeFactory(1, ID, joinType, PROBE_TYPES, ImmutableList.of(0, 1), join.filterTypes().isEmpty() ? ImmutableList.of() : ImmutableList.of(3), ImmutableList.of(2));
    }

    private TestingExchangeDriver probe(HashJoin join, TaskContext task, JoinType joinType, List<Page> pages, Map<Integer, Runnable> beforePage, List<JoinedRow> output, boolean last)
    {
        return probe(join, task, joinType, pages, beforePage, output, last, _ -> {});
    }

    private interface OutputHook
    {
        void beforeOutput(ExecutionContext context);
    }

    private TestingExchangeDriver probe(HashJoin join, TaskContext task, JoinType joinType, List<Page> pages, Map<Integer, Runnable> beforePage, List<JoinedRow> output, boolean last, OutputHook hook)
    {
        EndpointFactory<Source> source = V2DriverHarness.source(context -> consumer -> {
            for (int i = 0; i < pages.size(); i++) {
                beforePage.getOrDefault(i, () -> {}).run();
                NarrowingReader reader = new NarrowingReader(pages.get(i));
                Batch batch = Batch.source(reader.page.getPositionCount(), PROBE_TYPES.size(), reader::select, channel -> reader.page.getBlock(channel));
                try {
                    if (!consumer.emitFinal(batch)) {
                        return;
                    }
                }
                finally {
                    batch.release();
                }
                context.checkpoint();
            }
        });
        return submitProbe(join, task, joinType, source, output, last, hook);
    }

    private TestingExchangeDriver submitProbe(HashJoin join, TaskContext task, JoinType joinType, EndpointFactory<Source> source, List<JoinedRow> output, boolean last, OutputHook hook)
    {
        EndpointFactory<Sink> sink = V2DriverHarness.sink(2, context -> batch -> {
            hook.beforeOutput(context);
            Page page = TestingBatches.copy(batch);
            for (int position = 0; position < page.getPositionCount(); position++) {
                output.add(new JoinedRow(
                        (Long) BIGINT.getObjectValue(page.getBlock(0), position),
                        (Double) DOUBLE.getObjectValue(page.getBlock(1), position),
                        (Long) BIGINT.getObjectValue(page.getBlock(2), position)));
            }
            return true;
        });
        return TestingExchangeDriver.submit(
                harness.scheduler(),
                task.addPipelineContext(1, true, true, true).addDriverContext(),
                source,
                ImmutableList.of(probeFactory(join, joinType)),
                sink,
                () -> {
                    source.close();
                    sink.close();
                    if (last) {
                        join.noMoreProbes();
                    }
                });
    }

    // Like a columnar reader, it drops the rows that a final consumer does not select
    private static final class NarrowingReader
    {
        private Page page;

        private NarrowingReader(Page page)
        {
            this.page = page;
        }

        public boolean select(SelectedPositions positions)
        {
            Block[] blocks = new Block[page.getChannelCount()];
            for (int channel = 0; channel < blocks.length; channel++) {
                blocks[channel] = positions.select(page.getBlock(channel));
            }
            page = new Page(positions.size(), blocks);
            return true;
        }
    }

    private static void awaitLatch(CountDownLatch latch)
    {
        try {
            assertThat(latch.await(10, SECONDS)).isTrue();
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        }
    }

    // A task whose joins leave memory when the query budget shrinks
    private final class SpillTask
    {
        private final MaintenanceHeadroom headroom = new MaintenanceHeadroom(DataSize.of(2, MEGABYTE).toBytes());
        private final SpillSpaceTracker spillSpace = new SpillSpaceTracker(DataSize.of(1, GIGABYTE));
        private final LocalSpillStorage storage = new LocalSpillStorage(newDirectExecutorService(), TESTING_BLOCK_ENCODING_SERDE, new SpillerStats(), ImmutableList.of(spillPath), 1.0, NONE, false);
        private final TaskContext task = harness.budgetedTask(DataSize.of(16, MEGABYTE), DataSize.of(16, MEGABYTE), headroom, spillSpace);

        public DynamicQueryBudget budget()
        {
            return task.getQueryContext().getDynamicQueryBudget().orElseThrow();
        }

        public void assertReleased()
                throws Exception
        {
            assertThat(listFiles(spillPath)).isEmpty();
            assertThat(headroom.availableBytes()).isEqualTo(headroom.maxBytes());
            assertEventually(() -> assertThat(task.getMemoryReservation().toBytes()).isZero());
        }
    }
}
