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
package io.trino.execution.progress;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import io.airlift.json.JsonCodec;
import io.airlift.testing.TestingTicker;
import io.airlift.units.Duration;
import io.trino.execution.progress.QueryProgressEstimate.State;
import io.trino.execution.progress.StageWorkPlan.Source;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;
import java.util.Optional;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.json.JsonCodec.jsonCodec;
import static io.trino.execution.progress.QueryProgressEstimate.State.CALIBRATING;
import static io.trino.execution.progress.QueryProgressEstimate.State.ESTIMATING;
import static io.trino.execution.progress.QueryProgressEstimate.State.RUNNING;
import static io.trino.execution.progress.QueryProgressEstimate.State.STALLED;
import static io.trino.execution.progress.QueryProgressEstimate.StatusFlag.REPLANNING;
import static io.trino.execution.progress.QueryProgressEstimate.StatusFlag.RETRYING;
import static io.trino.execution.progress.QueryProgressEstimate.StatusFlag.SPILLING;
import static java.lang.Double.NaN;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

final class TestQueryProgressEstimator
{
    private static final int SPLIT_WEIGHT = 100;

    private final TestingTicker ticker = new TestingTicker();
    private final QueryProgressEstimator estimator = new QueryProgressEstimator(ticker);

    @Test
    void testSteadyScan()
    {
        QueryProgressEstimate first = advance(scan(1_000_000, 0));
        assertThat(first.state()).isEqualTo(ESTIMATING);
        assertThat(first.remainingTimeHigh()).isEmpty();
        assertThat(first.estimatedTotalCpuTime().toMillis()).isPositive();

        double previousProgress = 0;
        double previousWidth = Double.MAX_VALUE;
        for (int second = 1; second < 100; second++) {
            QueryProgressEstimate estimate = advance(scan(1_000_000, second / 100.0));
            assertThat(estimate.progressPercentage()).isBetween(previousProgress, 100.0);
            previousProgress = estimate.progressPercentage();
            if (second >= 20) {
                assertThat(estimate.state()).isEqualTo(RUNNING);
                assertThat(estimate.confidenceLevel()).isEqualTo(0.95);
                assertThat(seconds(estimate.remainingTimeLow().orElseThrow())).isLessThanOrEqualTo(100 - second);
                assertThat(seconds(estimate.remainingTimeHigh().orElseThrow())).isGreaterThanOrEqualTo(100 - second);
                assertThat(seconds(estimate.remainingTimeMedian().orElseThrow())).isCloseTo(100 - second, within(10.0));
            }
            if (second % 20 == 0) {
                assertThat(width(estimate)).isLessThan(previousWidth);
                previousWidth = width(estimate);
            }
        }
    }

    @Test
    void testRangeNeedsTimeAndProgress()
    {
        // much progress after a short time
        assertThat(advance(scan(1_000_000, 0.2)).state()).isEqualTo(ESTIMATING);
        ticker.increment(2, SECONDS);
        assertThat(advance(scan(1_000_000, 0.4)).state()).isEqualTo(RUNNING);

        // little progress after a long time
        QueryProgressEstimator slow = new QueryProgressEstimator(ticker);
        for (int second = 1; second <= 29; second++) {
            StageProgress scan = scan(1_000_000, second / 1000.0);
            ticker.increment(1, SECONDS);
            QueryProgressEstimate estimate = slow.estimate(0, () -> ImmutableList.of(scan));
            assertThat(estimate.state()).isEqualTo(ESTIMATING);
            assertThat(estimate.remainingTimeHigh()).isEmpty();
        }
    }

    @Test
    void testFirstEstimateLongAfterQueryStarted()
    {
        ticker.increment(49, SECONDS);
        QueryProgressEstimate estimate = advance(scan(1_000_000, 0.5));
        assertThat(estimate.state()).isEqualTo(RUNNING);
        assertThat(seconds(estimate.remainingTimeMedian().orElseThrow())).isCloseTo(50, within(5.0));
        assertThat(seconds(estimate.remainingTimeLow().orElseThrow())).isLessThan(50);
        assertThat(seconds(estimate.remainingTimeHigh().orElseThrow())).isGreaterThan(50);
    }

    @Test
    void testUnknownStatisticsWidenTheRange()
    {
        assertThat(relativeWidth(run(scanWithQueuedSplits(NaN, true)))).isGreaterThan(relativeWidth(run(scanWithQueuedSplits(1_000_000, true))));

        // until the table has all its splits, nobody knows how large it is
        assertThat(run(scanWithQueuedSplits(1_000_000, false)).state()).isEqualTo(RUNNING);
        assertThat(run(scanWithQueuedSplits(NaN, false)).state()).isEqualTo(ESTIMATING);
    }

    @Test
    void testSurprisingRowCountMakesTheRangeUseless()
    {
        // the filter keeps 1% of the rows according to the plan
        StageWorkPlan filter = new StageWorkPlan(ImmutableList.of(new Source(ImmutableSet.of(), 1_000_000, 1e9, true, false)), 0, 10_000, 0.5, false);
        StageWorkPlan aggregation = new StageWorkPlan(ImmutableList.of(new Source(ImmutableSet.of(1), 10_000, 1e8, true, false)), 0, 1, 0, true);

        QueryProgressEstimate expected = run(stage(1, filter, 0.3, 3_000), stage(0, aggregation, 0, 0));
        QueryProgressEstimate surprising = run(stage(1, filter, 0.3, 300_000), stage(0, aggregation, 0, 0));

        assertThat(surprising.estimatedTotalCpuTime().toMillis()).isGreaterThan(2 * expected.estimatedTotalCpuTime().toMillis());
        assertThat(surprising.progressPercentage()).isLessThan(expected.progressPercentage());
        assertThat(expected.state()).isEqualTo(RUNNING);
        assertThat(surprising.state()).isEqualTo(ESTIMATING);
        assertThat(surprising.remainingTimeHigh()).isEmpty();
    }

    @Test
    void testBlockingStageIsNotAlmostDoneBeforeItReturnsRows()
    {
        StageWorkPlan scan = new StageWorkPlan(ImmutableList.of(new Source(ImmutableSet.of(), 1_000, 1e8, true, false)), 0, 1_000, 0, false);
        StageWorkPlan sort = new StageWorkPlan(ImmutableList.of(new Source(ImmutableSet.of(1), 1_000, 1e9, false, false)), 1e9, 1_000, 0, true);
        StageProgress finishedScan = finishedScan(scan, 1);

        advance(finishedScan, reader(sort, 1, 1, 0, 0));
        QueryProgressEstimate allInputRead = advance(finishedScan, reader(sort, 1, 10, 1_000, 0));
        assertThat(allInputRead.progressPercentage()).isBetween(30.0, 80.0);

        QueryProgressEstimate halfReturned = advance(finishedScan, reader(sort, 1, 15, 1_000, 500));
        assertThat(halfReturned.progressPercentage()).isBetween(allInputRead.progressPercentage(), 90.0);
    }

    @Test
    void testRowsThatWaitForTheirReaderAreNotDone()
    {
        StageWorkPlan scan = new StageWorkPlan(ImmutableList.of(new Source(ImmutableSet.of(), 1_000, 1e9, true, false)), 0, 1_000, 0, false);
        StageWorkPlan join = new StageWorkPlan(ImmutableList.of(new Source(ImmutableSet.of(1), 1_000, 1e9, true, false)), 0, 1, 0, false);
        StageProgress finishedScan = finishedScan(scan, 10);

        assertThat(run(finishedScan, reader(join, 1, 1, 100, 0)).progressPercentage()).isBetween(50.0, 65.0);
        assertThat(run(finishedScan, reader(join, 1, 9, 900, 0)).progressPercentage()).isBetween(85.0, 99.0);
    }

    @Test
    void testReaderWithoutReportedRowsIsNotDone()
    {
        // workers report the rows that a stage has read less often than the splits
        StageWorkPlan scan = new StageWorkPlan(ImmutableList.of(new Source(ImmutableSet.of(), 1_000, 1e9, true, false)), 0, 1_000, 0, false);
        StageWorkPlan join = new StageWorkPlan(ImmutableList.of(new Source(ImmutableSet.of(1), 1_000, 1e9, true, false)), 0, 1, 0, false);
        StageProgress finishedScan = finishedScan(scan, 10);

        QueryProgressEstimate estimate = run(finishedScan, reader(join, 1, 0, 0, 0));
        assertThat(estimate.stages().getLast().progressPercentage()).isZero();
    }

    @Test
    void testEveryTaskReadsReplicatedRows()
    {
        StageWorkPlan scan = new StageWorkPlan(ImmutableList.of(new Source(ImmutableSet.of(), 1_000, 1e9, true, false)), 0, 1_000, 0, false);
        StageWorkPlan join = new StageWorkPlan(ImmutableList.of(new Source(ImmutableSet.of(1), 1_000, 1e9, true, true)), 0, 1, 0, false);
        StageProgress finishedScan = finishedScan(scan, 10);

        QueryProgressEstimate notStarted = run(finishedScan, StageProgress.notStarted(0, join));
        assertThat(notStarted.stages().getLast().progressPercentage()).isZero();

        // four tasks have to read 1,000 rows each
        QueryProgressEstimate estimate = run(finishedScan, reader(join, 4, 5, 2_000, 0));
        assertThat(estimate.stages().getLast().progressPercentage()).isCloseTo(50, within(5.0));
    }

    @Test
    void testLateSplitsDoNotMoveProgressBack()
    {
        double previousProgress = 0;
        for (int second = 0; second < 30; second++) {
            // always as many queued as running and finished splits
            long assigned = 100L * (second + 1);
            StageProgress stage = new StageProgress(0, scanPlan(NaN), 1, false, false, SECONDS.toNanos(second), 1_000L * second, assigned, assigned / 4, assigned / 2, 0, 1_000L * second, 0, false);
            QueryProgressEstimate estimate = advance(stage);
            assertThat(estimate.progressPercentage()).isBetween(previousProgress, 99.0);
            previousProgress = estimate.progressPercentage();
        }
    }

    @Test
    void testProgressGoesBackWhenStageStartsToSpill()
    {
        StageWorkPlan plan = scanPlan(1_000_000);
        StageProgress finished = new StageProgress(1, plan, 1, true, true, SECONDS.toNanos(50), 1_000_000, 100 * SPLIT_WEIGHT, 0, 0, 0, 1_000_000, 0, false);
        for (int second = 1; second <= 40; second++) {
            assertThat(advance(finished, scan(1_000_000, second / 100.0)).statusFlags()).isEmpty();
        }
        double progressBefore = advance(finished, scan(1_000_000, 0.41)).progressPercentage();

        // writing the rows to disk makes the unfinished stage a larger part of the query
        QueryProgressEstimate spilling = advance(finished, new StageProgress(0, plan, 1, true, false, SECONDS.toNanos(200), 420_000, 100 * SPLIT_WEIGHT, 0, 58 * SPLIT_WEIGHT, 0, 0, 1_000_000_000, false));
        assertThat(spilling.statusFlags()).containsExactly(SPILLING);
        assertThat(spilling.progressPercentage()).isLessThan(progressBefore - 5);
    }

    @Test
    void testProgressGoesBackWhenQueryIsPlannedAgain()
    {
        for (int second = 1; second <= 40; second++) {
            advance(scan(1_000_000, second / 100.0), stage(1, scanPlan(1_000_000), 0, 0));
        }
        double progressBefore = advance(scan(1_000_000, 0.41), stage(1, scanPlan(1_000_000), 0, 0)).progressPercentage();

        StageProgress newStage = stage(2, new StageWorkPlan(ImmutableList.of(new Source(ImmutableSet.of(), 5_000_000, 5e9, true, false)), 0, 5_000_000, 0, false), 0, 0);
        QueryProgressEstimate replanned = advance(scan(1_000_000, 0.42), newStage);
        assertThat(replanned.statusFlags()).containsExactly(REPLANNING);
        assertThat(replanned.progressPercentage()).isLessThan(progressBefore / 2);

        for (int second = 43; second <= 53; second++) {
            replanned = advance(scan(1_000_000, second / 100.0), newStage);
        }
        assertThat(replanned.statusFlags()).isEmpty();
    }

    @Test
    void testProgressStartsAgainWhenQueryIsRetried()
    {
        for (int second = 1; second <= 50; second++) {
            advance(scan(1_000_000, second / 100.0));
        }
        ticker.increment(1, SECONDS);
        QueryProgressEstimate retried = estimator.estimate(1, () -> ImmutableList.of(scan(1_000_000, 0.01)));
        assertThat(retried.statusFlags()).containsExactly(RETRYING);
        assertThat(retried.state()).isEqualTo(ESTIMATING);
        assertThat(retried.progressPercentage()).isLessThan(5);

        // the new attempt is ten times faster, and nothing remembers the speed of the first one
        for (int second = 1; second <= 5; second++) {
            StageProgress scan = scan(1_000_000, 0.01 + second / 10.0);
            ticker.increment(1, SECONDS);
            retried = estimator.estimate(1, () -> ImmutableList.of(scan));
        }
        assertThat(seconds(retried.remainingTimeMedian().orElseThrow())).isCloseTo(5, within(1.0));
    }

    @Test
    void testFailedTask()
    {
        assertThat(advance(scan(1_000_000, 0.3)).statusFlags()).isEmpty();
        StageProgress scan = scan(1_000_000, 0.2);
        StageProgress withFailedTask = new StageProgress(0, scan.plan(), 1, true, false, scan.cpuNanos(), scan.scannedRows(), scan.assignedSplitWeight(), 0, scan.queuedSplitWeight(), 0, scan.outputRows(), 0, true);
        QueryProgressEstimate estimate = advance(withFailedTask);
        assertThat(estimate.statusFlags()).containsExactly(RETRYING);
        assertThat(estimate.progressPercentage()).isCloseTo(20, within(5.0));
    }

    @Test
    void testUselessRangeIsNotReturned()
    {
        // most splits are still queued, and nobody knows how much work the next stage has
        StageWorkPlan scan = new StageWorkPlan(ImmutableList.of(new Source(ImmutableSet.of(), NaN, 1e9, true, false)), 0, NaN, 1.2, false);
        StageWorkPlan aggregation = new StageWorkPlan(ImmutableList.of(new Source(ImmutableSet.of(1), NaN, 1e9, false, false)), 1e9, NaN, 1.2, true);
        for (int second = 1; second <= 40; second++) {
            QueryProgressEstimate estimate = advance(
                    new StageProgress(1, scan, 1, true, false, SECONDS.toNanos(second), 3_000L * second, 50_000, 1_000, 49_000 - 300L * second, 0, 0, 0, false),
                    stage(0, aggregation, 0, 0));
            assertThat(estimate.state()).isEqualTo(second < 15 ? ESTIMATING : CALIBRATING);
            assertThat(estimate.progressPercentage()).isPositive();
            assertThat(estimate.remainingTimeLow()).isEmpty();
            assertThat(estimate.remainingTimeHigh()).isEmpty();
        }
    }

    @Test
    void testStalledQuery()
    {
        for (int second = 1; second <= 30; second++) {
            advance(scan(1_000_000, second / 100.0));
        }
        assertThat(advance(scan(1_000_000, 0.3)).state()).isEqualTo(RUNNING);
        ticker.increment(10, SECONDS);
        QueryProgressEstimate stalled = advance(scan(1_000_000, 0.3));
        assertThat(stalled.state()).isEqualTo(STALLED);
        assertThat(stalled.remainingTimeLow()).isEmpty();
        assertThat(stalled.remainingTimeMedian()).isEmpty();
        assertThat(stalled.remainingTimeHigh()).isEmpty();

        QueryProgressEstimate resumed = advance(scan(1_000_000, 0.35));
        assertThat(resumed.state()).isEqualTo(RUNNING);
        assertThat(resumed.remainingTimeHigh()).isPresent();
    }

    @Test
    void testEmptyTable()
    {
        StageProgress scan = new StageProgress(1, scanPlan(0), 1, true, true, 0, 0, 0, 0, 0, 0, 0, 0, false);
        StageWorkPlan aggregation = new StageWorkPlan(ImmutableList.of(new Source(ImmutableSet.of(1), 0, 0, false, false)), 0, 1, 0, true);
        QueryProgressEstimate running = advance(scan, stage(0, aggregation, 0, 0));
        assertThat(running.state()).isEqualTo(ESTIMATING);
        QueryProgressEstimate finished = advance(scan, new StageProgress(0, aggregation, 1, true, true, 0, 0, 0, 0, 0, 0, 1, 0, false));
        assertThat(finished.progressPercentage()).isEqualTo(100);
    }

    @Test
    void testUpdatesAreThrottled()
    {
        QueryProgressEstimate estimate = estimator.estimate(0, () -> ImmutableList.of(scan(1_000, 0.1)));
        assertThat(estimator.estimate(0, () -> {
            throw new AssertionError("The stages are only read again after a while");
        })).isSameAs(estimate);
    }

    @Test
    void testJsonRoundTrip()
    {
        JsonCodec<QueryProgressEstimate> codec = jsonCodec(QueryProgressEstimate.class);
        for (State state : State.values()) {
            QueryProgressEstimate estimate = new QueryProgressEstimate(state, 42, 0.95, Optional.of(new Duration(2, SECONDS)), Optional.empty(), Optional.of(new Duration(5, SECONDS)), new Duration(3, SECONDS), ImmutableSet.of(SPILLING), ImmutableList.of(new QueryProgressEstimate.StageEstimate(0, 100, 42)));
            assertThat(codec.fromJson(codec.toJson(estimate))).isEqualTo(estimate);
        }
    }

    /**
     * Estimates with a new estimator, for a query that had the same speed for a while
     */
    private static QueryProgressEstimate run(StageProgress... stages)
    {
        TestingTicker ticker = new TestingTicker();
        QueryProgressEstimator estimator = new QueryProgressEstimator(ticker);
        QueryProgressEstimate estimate = null;
        for (int step = 1; step <= 10; step++) {
            ticker.increment(1, SECONDS);
            double share = step / 10.0;
            List<StageProgress> current = Arrays.stream(stages)
                    .map(stage -> new StageProgress(
                            stage.stageId(),
                            stage.plan(),
                            stage.tasks(),
                            stage.scheduled(),
                            stage.done(),
                            (long) (stage.cpuNanos() * share),
                            (long) (stage.scannedRows() * share),
                            stage.assignedSplitWeight(),
                            stage.runningSplitWeight(),
                            stage.assignedSplitWeight() - stage.runningSplitWeight() - (long) ((stage.assignedSplitWeight() - stage.runningSplitWeight() - stage.queuedSplitWeight()) * share),
                            (long) (stage.readRows() * share),
                            (long) (stage.outputRows() * share),
                            stage.spilledBytes(),
                            stage.taskFailed()))
                    .collect(toImmutableList());
            estimate = estimator.estimate(0, () -> current);
        }
        return estimate;
    }

    private QueryProgressEstimate advance(StageProgress... stages)
    {
        ticker.increment(1, SECONDS);
        return estimator.estimate(0, () -> ImmutableList.copyOf(stages));
    }

    private static StageWorkPlan scanPlan(double rows)
    {
        return new StageWorkPlan(ImmutableList.of(new Source(ImmutableSet.of(), rows, 1e9, true, false)), 0, rows, 0, false);
    }

    private static StageProgress scan(long rows, double share)
    {
        return stage(0, scanPlan(rows), share, (long) (rows * share));
    }

    private static StageProgress scanWithQueuedSplits(double plannedRows, boolean scheduled)
    {
        return new StageProgress(0, scanPlan(plannedRows), 1, scheduled, false, SECONDS.toNanos(30), 300_000, 10_000, 1_000, 6_000, 0, 300_000, 0, false);
    }

    private static StageProgress finishedScan(StageWorkPlan plan, int cpuSeconds)
    {
        return new StageProgress(1, plan, 1, true, true, SECONDS.toNanos(cpuSeconds), 1_000, SPLIT_WEIGHT, 0, 0, 0, 1_000, 0, false);
    }

    private static StageProgress reader(StageWorkPlan plan, int tasks, int cpuSeconds, long readRows, long outputRows)
    {
        return new StageProgress(0, plan, tasks, true, false, SECONDS.toNanos(cpuSeconds), 0, 0, 0, 0, readRows, outputRows, 0, false);
    }

    private static StageProgress stage(int id, StageWorkPlan plan, double share, long outputRows)
    {
        long weight = 100 * SPLIT_WEIGHT;
        long scannedRows = plan.sources().getFirst().stageIds().isEmpty() ? (long) (plan.sources().getFirst().rows() * share) : 0;
        return new StageProgress(id, plan, 1, true, false, (long) (share * SECONDS.toNanos(400)), scannedRows, weight, 0, weight - (long) (weight * share), 0, outputRows, 0, false);
    }

    private static double seconds(Duration duration)
    {
        return duration.getValue(SECONDS);
    }

    private static double width(QueryProgressEstimate estimate)
    {
        return seconds(estimate.remainingTimeHigh().orElseThrow()) - seconds(estimate.remainingTimeLow().orElseThrow());
    }

    private static double relativeWidth(QueryProgressEstimate estimate)
    {
        return width(estimate) / seconds(estimate.remainingTimeMedian().orElseThrow());
    }
}
