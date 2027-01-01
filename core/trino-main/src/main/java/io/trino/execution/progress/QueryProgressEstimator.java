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

import com.google.common.base.Ticker;
import com.google.common.collect.ImmutableMap;
import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.units.Duration;
import io.trino.execution.progress.QueryProgressEstimate.StageEstimate;
import io.trino.execution.progress.QueryProgressEstimate.State;
import io.trino.execution.progress.QueryProgressEstimate.StatusFlag;
import io.trino.execution.progress.StageWorkPlan.Source;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.airlift.units.Duration.succinctDuration;
import static io.trino.execution.progress.QueryProgressEstimate.CONFIDENCE_LEVEL;
import static io.trino.execution.progress.StageWorkPlan.UNKNOWN_UNCERTAINTY;
import static io.trino.execution.progress.StageWorkPlan.knownRows;
import static java.lang.Double.isNaN;
import static java.lang.Math.clamp;
import static java.lang.Math.exp;
import static java.lang.Math.log;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.lang.Math.sqrt;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.DAYS;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static java.util.function.Function.identity;

/**
 * Estimates the progress of a running query from the plan and from what its stages did so far, which the coordinator knows anyway.
 * <p>
 * The plan says how much work each stage has, see {@link StageWorkPlan}. That is corrected from the leaves to the root while the
 * query runs: what a stage has returned for the input it has read so far tells how much the stages above it have to read, and the
 * CPU time it has used tells what the rest of its input costs.
 * <p>
 * The remaining time is the remaining work divided by the speed of the query. Both are uncertain, and the logarithm of their errors
 * is roughly normal, so the range is {@code [median * exp(-low * sigma), median * exp(high * sigma)]}. Queries that are
 * faster than expected are often much faster, so the low side is wider. The constants come from recorded queries. Ranges that are
 * too wide to be useful are not returned.
 * <p>
 * The progress only goes back when the execution changes: a stage starts to spill, fails, or is planned again.
 */
@ThreadSafe
public class QueryProgressEstimator
{
    private static final long MIN_UPDATE_INTERVAL_NANOS = MILLISECONDS.toNanos(250);
    /// Time until the first splits return rows
    private static final long STARTUP_NANOS = MILLISECONDS.toNanos(700);
    private static final long WARM_UP_NANOS = SECONDS.toNanos(2);
    /// After this time, a query without a useful range is not just starting anymore
    private static final long CALIBRATION_NANOS = SECONDS.toNanos(15);
    /// Execution changes show up in the progress for a while, because workers report CPU time and spilled data every few seconds
    private static final long REVISION_NANOS = SECONDS.toNanos(6);
    private static final long REPLANNING_NANOS = SECONDS.toNanos(10);
    private static final long MIN_INPUT_NANOS = SECONDS.toNanos(1);
    private static final long STALL_NANOS = SECONDS.toNanos(10);
    private static final double MAX_DURATION_NANOS = DAYS.toNanos(365);

    private static final double PLAN_COST_WEIGHT = 0.02;
    private static final double PLAN_EVIDENCE = 0.05;
    private static final double MIN_PROGRESS = 0.03;
    /// A range is useful if its ends are at most an order of magnitude apart, or if waiting for the high end is no big deal
    private static final double MAX_RANGE_RATIO = 10.0;
    private static final double MAX_SHORT_RANGE_NANOS = SECONDS.toNanos(20);
    private static final double MAX_RUNNING_SHARE = 0.98;
    private static final double ALL_SPLITS_UNCERTAINTY = 0.1;
    private static final double KNOWN_TABLE_UNCERTAINTY = 0.3;
    private static final double UNKNOWN_TABLE_UNCERTAINTY = 0.5;
    private static final double COST_UNCERTAINTY = 0.6;
    private static final double STEPS_UNCERTAINTY = 1.1;
    /// The time that steps take is log-normal, so the median of the time left hardly depends on how long they have run already
    private static final double REMAINING_STEPS = 0.75;
    /// Largest expected work of the steps, relative to the work of reading the input
    private static final double MAX_STEPS = 3.0;
    /// How much slower a stage gets after it has started to spill depends on how much still spills, and on the disks
    private static final double SPILL_UNCERTAINTY = 0.3;
    private static final double INPUT_COMPLETE = 0.97;
    private static final double BACKLOG = 0.75;
    private static final double MIN_STALE_SHARE = 0.3;
    private static final double BASE_UNCERTAINTY = 0.25;
    private static final double RECENT_RATE_WEIGHT = 0.1;
    private static final double RATE_UNCERTAINTY_WEIGHT = 0.3;
    private static final double LOW_QUANTILE = 3.0;
    private static final double HIGH_QUANTILE = 1.7;
    /// Part of the elapsed time that the query may take longer than the plan can tell, which matters when almost nothing is left
    private static final double OVERRUN = 0.1;
    private static final int MIN_SAMPLES = 4;
    private static final long WINDOW_NANOS = SECONDS.toNanos(15);

    private final Ticker ticker;
    /// All times are relative to this, because the time of a ticker can be negative
    private final long startNanos;

    @GuardedBy("this")
    private final Map<Integer, StageHistory> histories = new HashMap<>();
    @GuardedBy("this")
    private BurnRate burnRate = new BurnRate();
    @GuardedBy("this")
    private Optional<QueryProgressEstimate> lastEstimate = Optional.empty();
    @GuardedBy("this")
    private long lastUpdateNanos;
    /// Planning and starting the query say nothing about its speed
    @GuardedBy("this")
    private long workStartNanos = -1;
    @GuardedBy("this")
    private long lastActivity;
    @GuardedBy("this")
    private long lastActivityNanos;
    @GuardedBy("this")
    private double lastProgress;
    /// Workers report their progress about once per second, so it is often a little old
    @GuardedBy("this")
    private long progressNanos;
    @GuardedBy("this")
    private double reportedProgress;
    @GuardedBy("this")
    private double rowsPerSplitWeight;
    @GuardedBy("this")
    private int attempt;
    @GuardedBy("this")
    private Map<Integer, StageWorkPlan> plans = ImmutableMap.of();
    @GuardedBy("this")
    private long revisedSpilledBytes;
    @GuardedBy("this")
    private final Set<Integer> retriedStages = new HashSet<>();
    @GuardedBy("this")
    private long replannedNanos;
    @GuardedBy("this")
    private long executionChangedNanos;

    public QueryProgressEstimator(Ticker ticker)
    {
        this.ticker = requireNonNull(ticker, "ticker is null");
        this.startNanos = ticker.read();
        this.replannedNanos = -REPLANNING_NANOS;
        this.executionChangedNanos = -REVISION_NANOS;
    }

    /**
     * @param attempt how many times the whole query has started again, which makes earlier observations useless
     * @param stages supplies all stages of the query, including those that have not started
     */
    public synchronized QueryProgressEstimate estimate(int attempt, Supplier<List<StageProgress>> stages)
    {
        long now = ticker.read() - startNanos;
        if (lastEstimate.isEmpty() || now - lastUpdateNanos >= MIN_UPDATE_INTERVAL_NANOS) {
            lastEstimate = Optional.of(update(now, attempt, stages.get()));
            lastUpdateNanos = now;
        }
        return lastEstimate.orElseThrow();
    }

    @GuardedBy("this")
    private QueryProgressEstimate update(long now, int attempt, List<StageProgress> stages)
    {
        Set<StatusFlag> statusFlags = updateStatusFlags(now, attempt, stages);
        Map<Integer, StageWork> works = estimateWork(now, stages);

        double observedCpu = 0;
        double observedWork = 0;
        double totalWork = 0;
        long cpuNanos = 0;
        long activity = 0;
        for (StageWork work : works.values()) {
            StageProgress stage = work.stage();
            CpuCalibration calibration = histories.get(stage.stageId()).calibration;
            calibration.update(stage.cpuNanos(), work.done(), work.total());
            if (stage.spilledBytes() == 0 && calibration.work > 0) {
                // spilling makes a stage expensive, but not the others
                observedCpu += calibration.cpuNanos;
                observedWork += calibration.work;
            }
            totalWork += work.total();
            cpuNanos += stage.cpuNanos();
            activity += stage.cpuNanos() + stage.scannedRows() + stage.readRows() + stage.outputRows();
        }
        // The costs in the plan are in nanoseconds too, so they count a little until the query has used enough CPU time
        double priorWork = totalWork * PLAN_COST_WEIGHT;
        double cpuPerWork = (observedCpu + priorWork) / (observedWork + priorWork);

        double totalCpu = 0;
        double doneCpu = 0;
        double remainingVariance = 0;
        List<StageWork> calibratedWorks = new ArrayList<>(works.size());
        for (StageWork work : works.values()) {
            StageWork calibrated = histories.get(work.stage().stageId()).calibration.apply(work, cpuPerWork);
            calibratedWorks.add(calibrated);
            totalCpu += calibrated.total();
            doneCpu += calibrated.done();
            remainingVariance += square(calibrated.remaining() * calibrated.uncertainty());
        }
        double remainingCpu = max(0, totalCpu - doneCpu);
        double progress = totalCpu > 0 ? clamp(doneCpu / totalCpu, 0, 1) : 0;
        if (progress != lastProgress) {
            progressNanos = now;
        }
        updateReportedProgress(progress, now - executionChangedNanos < REVISION_NANOS);

        if (workStartNanos < 0 && activity > 0) {
            // the first estimate may be made long after the query started
            workStartNanos = lastUpdateNanos;
        }
        if (activity != lastActivity) {
            lastActivity = activity;
            lastActivityNanos = now;
        }
        burnRate.update(now, cpuNanos);

        State state = State.RUNNING;
        Optional<Range> range = Optional.empty();
        if (now - lastActivityNanos >= STALL_NANOS) {
            state = State.STALLED;
        }
        else if (workStartNanos < 0 || now - workStartNanos < WARM_UP_NANOS || progress < MIN_PROGRESS) {
            state = State.ESTIMATING;
        }
        else {
            double workUncertainty = remainingCpu > 0 ? sqrt(remainingVariance) / remainingCpu : 0;
            double longestStageNanos = works.values().stream().mapToDouble(StageWork::remainingNanos).max().orElse(0);
            Range estimatedRange = estimateRemainingTime(now, remainingCpu, progress, workUncertainty, longestStageNanos);
            if (estimatedRange.isUseful()) {
                range = Optional.of(estimatedRange);
            }
            else {
                state = now - workStartNanos < CALIBRATION_NANOS ? State.ESTIMATING : State.CALIBRATING;
            }
        }
        double total = totalCpu;
        return new QueryProgressEstimate(
                state,
                100 * reportedProgress,
                CONFIDENCE_LEVEL,
                range.map(Range::low).map(QueryProgressEstimator::toDuration),
                range.map(Range::median).map(QueryProgressEstimator::toDuration),
                range.map(Range::high).map(QueryProgressEstimator::toDuration),
                toDuration(totalCpu),
                statusFlags,
                calibratedWorks.stream()
                        .map(work -> new StageEstimate(work.stage().stageId(), total > 0 ? 100 * work.total() / total : 0, 100 * work.doneShare()))
                        .collect(toImmutableList()));
    }

    @GuardedBy("this")
    private Map<Integer, StageWork> estimateWork(long now, List<StageProgress> stages)
    {
        Map<Integer, StageProgress> stagesById = stages.stream()
                .collect(toImmutableMap(StageProgress::stageId, identity()));
        Map<Integer, StageWork> works = new LinkedHashMap<>();
        rowsPerSplitWeight = rowsPerSplitWeight(stages);
        stages.forEach(stage -> estimateWork(now, stage, stagesById, works));
        return works;
    }

    @GuardedBy("this")
    private StageWork estimateWork(long now, StageProgress stage, Map<Integer, StageProgress> stagesById, Map<Integer, StageWork> works)
    {
        StageWork known = works.get(stage.stageId());
        if (known != null) {
            return known;
        }
        StageWorkPlan plan = stage.plan();
        double plannedTableRows = plan.sources().stream()
                .filter(Source::isTable)
                .mapToDouble(source -> knownRows(source.rows()))
                .sum();
        boolean tableRowsKnown = plan.sources().stream()
                .filter(Source::isTable)
                .noneMatch(source -> isNaN(source.rows()));
        Input tables = readTables(stage, plannedTableRows, tableRowsKnown);

        StageHistory history = histories.computeIfAbsent(stage.stageId(), _ -> new StageHistory());
        double returnedRows = 0;
        for (Source source : plan.sources()) {
            int readers = source.replicated() ? max(1, stage.tasks()) : 1;
            for (int sourceStageId : source.stageIds()) {
                StageProgress sourceStage = stagesById.get(sourceStageId);
                if (sourceStage != null) {
                    returnedRows += (double) sourceStage.outputRows() * readers;
                }
            }
        }
        double readShare = history.reads.readShare(now, lastUpdateNanos, stage.readRows(), returnedRows);

        double total = 0;
        double done = 0;
        double variance = 0;
        // what the stage reads while it returns rows, or everything if it returns rows only after that
        double plannedInput = 0;
        double input = 0;
        double inputDone = 0;
        double inputVariance = 0;
        double largestInputRows = 1;
        for (Source source : plan.sources()) {
            Input sourceInput = tables;
            if (!source.isTable()) {
                sourceInput = readStages(now, source, stagesById, works);
                sourceInput = new Input(sourceInput.size(), sourceInput.doneShare() * readShare, sourceInput.uncertainty());
            }
            largestInputRows = max(largestInputRows, knownRows(source.rows()) * sourceInput.size());
            double work = source.work() * sourceInput.size();
            total += work;
            done += work * sourceInput.doneShare();
            variance += square(work * (1 - sourceInput.doneShare()) * sourceInput.uncertainty());
            if (source.streaming() || plan.blocking()) {
                plannedInput += source.work();
                input += work;
                inputDone += work * sourceInput.doneShare();
                inputVariance += square(work * sourceInput.uncertainty());
            }
        }
        boolean backlog = false;
        double remainingNanos = 0;
        if (!stage.done() && !plan.blocking() && stage.assignedSplitWeight() == 0) {
            // operators such as joins buffer their input, so a stage that is not done after it has read all rows still has work
            double processedShare = history.reads.processedShare(now, done >= total * INPUT_COMPLETE);
            backlog = processedShare < 1;
            remainingNanos = history.reads.remainingNanos(now);
            done *= processedShare;
            inputDone *= processedShare;
            variance += square(total * (1 - processedShare) * STEPS_UNCERTAINTY);
        }
        double inputSize = plannedInput > 0 ? input / plannedInput : 1;
        double inputUncertainty = input > 0 ? sqrt(inputVariance) / input : 0;
        double inputDoneShare = input > 0 ? inputDone / input : 1;

        double plannedRows = plan.outputRows();
        if (isNaN(plannedRows)) {
            plannedRows = largestInputRows;
        }
        else if (plannedRows > 1) {
            plannedRows = max(1, plannedRows * inputSize);
        }
        Output output = estimateOutput(stage, max(1, plannedRows), inputDoneShare, inputUncertainty, backlog);
        // Plans with several joins can expect absurd numbers of rows between the joins
        double stepWork = min(plan.outputWork() * inputSize, total * MAX_STEPS);
        if (stage.done()) {
            total = max(1, total + stepWork);
            StageWork work = new StageWork(stage, total, total, 0, 0, output);
            works.put(stage.stageId(), work);
            return work;
        }
        if (stepWork > 0) {
            double steps = history.steps.stepShare(now, lastUpdateNanos, done, total, stepWork);
            double remainingSteps = REMAINING_STEPS;
            double stepsUncertainty = sqrt(square(inputUncertainty) + square(STEPS_UNCERTAINTY));
            double returned = output.doneShare();
            if (plan.blocking() && returned > 0 && steps > 0) {
                remainingSteps = blend(steps * (1 - returned) / returned, returned, REMAINING_STEPS);
                stepsUncertainty = (1 - evidence(returned)) * stepsUncertainty + evidence(returned) * output.uncertainty();
            }
            if (steps > 0) {
                remainingNanos = history.steps.expectedNanos * remainingSteps;
            }
            total += stepWork * (steps + remainingSteps);
            done += stepWork * steps;
            variance += square(stepWork * remainingSteps * stepsUncertainty);
        }

        total = max(1, total);
        done = min(done, total * MAX_RUNNING_SHARE);
        double uncertainty = sqrt(variance) / (total - done);
        if (stage.spilledBytes() > 0) {
            uncertainty = sqrt(square(uncertainty) + square(SPILL_UNCERTAINTY));
        }
        StageWork work = new StageWork(stage, total, done, uncertainty, remainingNanos, output);
        works.put(stage.stageId(), work);
        return work;
    }

    private static double rowsPerSplitWeight(List<StageProgress> stages)
    {
        double rows = 0;
        double weight = 0;
        for (StageProgress stage : stages) {
            rows += stage.scannedRows();
            weight += stage.assignedSplitWeight() - stage.queuedSplitWeight() - stage.runningSplitWeight() / 2.0;
        }
        return weight > 0 ? rows / weight : 0;
    }

    @GuardedBy("this")
    private Input readTables(StageProgress stage, double plannedRows, boolean plannedRowsKnown)
    {
        if (!plannedRowsKnown && !stage.done() && rowsPerSplitWeight > 0 && stage.assignedSplitWeight() > 0) {
            // expect that the splits are as large as those of the other tables, which is a lot better than nothing
            double expectedRows = max(1, stage.assignedSplitWeight() * rowsPerSplitWeight);
            Input input = readTables(stage, expectedRows, true);
            // until all splits are known, the table can have any number of them
            double uncertainty = UNKNOWN_UNCERTAINTY;
            if (stage.scheduled()) {
                uncertainty = input.uncertainty() + (1 - evidence(input.doneShare())) * UNKNOWN_TABLE_UNCERTAINTY;
            }
            return new Input(input.size() * expectedRows / plannedRows, input.doneShare(), uncertainty);
        }
        if (stage.done()) {
            return new Input(max(1, stage.scannedRows()) / max(1, plannedRows), 1, 0);
        }
        double plannedShare = stage.scannedRows() / max(1, plannedRows);
        double assigned = stage.assignedSplitWeight();
        if (assigned > 0) {
            double finished = clamp((assigned - stage.queuedSplitWeight() - stage.runningSplitWeight()) / assigned, 0, 1);
            double started = clamp((assigned - stage.queuedSplitWeight()) / assigned, 0, 1);
            if (stage.scheduled()) {
                // Splits are exact about how much is left, except for those that are running
                double share = (finished + started) / 2;
                if (plannedRowsKnown) {
                    share = clamp(plannedShare, finished, started);
                }
                double size = 1;
                if (stage.scannedRows() > 0 && share > 0) {
                    size = blend(plannedShare / share, finished, 1);
                }
                double uncertainty = ALL_SPLITS_UNCERTAINTY + (1 - evidence(finished)) * (plannedRowsKnown ? KNOWN_TABLE_UNCERTAINTY : UNKNOWN_UNCERTAINTY);
                return new Input(size, min(share, MAX_RUNNING_SHARE), uncertainty);
            }
            if (!plannedRowsKnown) {
                // the table has more splits, but nobody knows how many
                return new Input(max(1, 2 * plannedShare), (finished + started) / 4, UNKNOWN_UNCERTAINTY);
            }
        }
        double size = max(1, plannedShare / MAX_RUNNING_SHARE);
        return new Input(size, plannedShare / size, plannedRowsKnown ? KNOWN_TABLE_UNCERTAINTY : UNKNOWN_UNCERTAINTY);
    }

    @GuardedBy("this")
    private Input readStages(long now, Source source, Map<Integer, StageProgress> stagesById, Map<Integer, StageWork> works)
    {
        double rows = 0;
        double returnedRows = 0;
        double variance = 0;
        for (int stageId : source.stageIds()) {
            StageProgress stage = stagesById.get(stageId);
            if (stage == null) {
                continue;
            }
            Output output = estimateWork(now, stage, stagesById, works).output();
            rows += output.rows();
            returnedRows += output.rows() * output.doneShare();
            variance += square(output.rows() * output.uncertainty());
        }
        if (rows == 0) {
            return new Input(1, 0, UNKNOWN_UNCERTAINTY);
        }
        return new Input(rows / knownRows(source.rows()), returnedRows / rows, sqrt(variance) / rows);
    }

    private static Output estimateOutput(StageProgress stage, double plannedRows, double inputDoneShare, double inputUncertainty, boolean backlog)
    {
        if (stage.done()) {
            return new Output(max(1, stage.outputRows()), 1, 0);
        }
        StageWorkPlan plan = stage.plan();
        double uncertainty = sqrt(square(plan.outputUncertainty()) + square(inputUncertainty));
        // a stage that starts to return rows after it has read its input can return any number of them
        if (plan.blocking() || backlog || stage.outputRows() == 0) {
            double rows = max(plannedRows, stage.outputRows() / MAX_RUNNING_SHARE);
            return new Output(rows, stage.outputRows() / rows, uncertainty);
        }
        double observedRows = stage.outputRows() / max(inputDoneShare, 0.001);
        double evidence = evidence(inputDoneShare);
        double rows = max(blend(observedRows, inputDoneShare, plannedRows), stage.outputRows());
        // the more the plan was wrong, the less the rest of the plan is worth
        double surprise = log(observedRows / plannedRows);
        // a stage without an operator that keeps all rows returns them as fast as it reads
        return new Output(rows, min(inputDoneShare, MAX_RUNNING_SHARE), sqrt(square((1 - evidence) * uncertainty) + square((1 - evidence) * surprise / 2) + square((1 - inputDoneShare) * inputUncertainty)));
    }

    /**
     * Returns how much to trust an observation of a part of the work, compared to the plan.
     */
    private static double evidence(double observedShare)
    {
        return observedShare / (observedShare + PLAN_EVIDENCE);
    }

    private static double blend(double observed, double observedShare, double planned)
    {
        double evidence = evidence(observedShare);
        return exp(evidence * log(observed) + (1 - evidence) * log(planned));
    }

    /**
     * Returns what is different from the plan. When anything of that is new, the progress may go back.
     */
    @GuardedBy("this")
    private Set<StatusFlag> updateStatusFlags(long now, int attempt, List<StageProgress> stages)
    {
        boolean changed = false;
        if (attempt != this.attempt) {
            this.attempt = attempt;
            histories.clear();
            retriedStages.clear();
            revisedSpilledBytes = 0;
            burnRate = new BurnRate();
            workStartNanos = -1;
            lastActivity = 0;
            lastActivityNanos = now;
            changed = true;
        }
        Map<Integer, StageWorkPlan> plans = stages.stream()
                .collect(toImmutableMap(StageProgress::stageId, StageProgress::plan));
        if (!this.plans.isEmpty() && !plans.equals(this.plans)) {
            replannedNanos = now;
            changed = true;
        }
        this.plans = plans;

        Set<StatusFlag> statusFlags = EnumSet.noneOf(StatusFlag.class);
        long spilledBytes = 0;
        for (StageProgress stage : stages) {
            if (stage.done()) {
                continue;
            }
            if (stage.spilledBytes() > 0) {
                statusFlags.add(StatusFlag.SPILLING);
                spilledBytes += stage.spilledBytes();
            }
            if (stage.taskFailed()) {
                statusFlags.add(StatusFlag.RETRYING);
                changed |= retriedStages.add(stage.stageId());
            }
        }
        if (spilledBytes > 2 * revisedSpilledBytes) {
            // the query has just started to spill, or a lot more than it seemed
            revisedSpilledBytes = spilledBytes;
            changed = true;
        }
        if (attempt > 0) {
            statusFlags.add(StatusFlag.RETRYING);
        }
        if (now - replannedNanos < REPLANNING_NANOS) {
            statusFlags.add(StatusFlag.REPLANNING);
        }
        if (changed) {
            executionChangedNanos = now;
        }
        return statusFlags;
    }

    /**
     * The progress only goes back when the execution of the query has just changed, such as when it starts to spill. Otherwise,
     * when the query turns out to be larger than expected, the rest of the reported progress is for the rest of the work, so it
     * slows down instead of stopping until the estimate has caught up.
     */
    @GuardedBy("this")
    private void updateReportedProgress(double progress, boolean revise)
    {
        if (revise) {
            reportedProgress = progress;
        }
        else if (progress > lastProgress) {
            double completedRest = (progress - lastProgress) / (1 - lastProgress);
            reportedProgress = max(progress, reportedProgress + (1 - reportedProgress) * completedRest);
        }
        lastProgress = progress;
    }

    @GuardedBy("this")
    private Range estimateRemainingTime(long now, double remainingCpu, double progress, double workUncertainty, double longestStageNanos)
    {
        double elapsed = max(MIN_UPDATE_INTERVAL_NANOS, progressNanos - workStartNanos - STARTUP_NANOS);
        double byProgress = elapsed * (1 - progress) / progress;
        double byRate = burnRate.isKnown() ? remainingCpu / burnRate.rate() : byProgress;
        double median = exp(RECENT_RATE_WEIGHT * log(byRate) + (1 - RECENT_RATE_WEIGHT) * log(byProgress));
        median = max(median * MIN_STALE_SHARE, median - (now - progressNanos));
        if (longestStageNanos > median) {
            // few stages are left, so the query is slower than it was
            median = longestStageNanos;
            workUncertainty = max(workUncertainty, STEPS_UNCERTAINTY);
        }
        double sigma = sqrt(square(workUncertainty) + square(RATE_UNCERTAINTY_WEIGHT * burnRate.uncertainty()) + square(BASE_UNCERTAINTY));
        double margin = MILLISECONDS.toNanos(500);
        return new Range(
                max(0, median * exp(-LOW_QUANTILE * sigma) - margin),
                median,
                median * exp(HIGH_QUANTILE * sigma) + margin + OVERRUN * elapsed);
    }

    private static Duration toDuration(double nanos)
    {
        return succinctDuration(min(nanos, MAX_DURATION_NANOS), NANOSECONDS);
    }

    private static double square(double value)
    {
        return value * value;
    }

    private record Range(double low, double median, double high)
    {
        public boolean isUseful()
        {
            return high <= MAX_RANGE_RATIO * max(low, SECONDS.toNanos(1)) || high - low <= MAX_SHORT_RANGE_NANOS;
        }
    }

    /**
     * @param size relative to what the plan expects
     */
    private record Input(double size, double doneShare, double uncertainty) {}

    /**
     * @param rows how many rows the stage returns in total
     */
    private record Output(double rows, double doneShare, double uncertainty) {}

    /**
     * @param uncertainty relative error of the remaining work
     * @param remainingNanos the time that the stage still needs, if it has read all input
     */
    private record StageWork(StageProgress stage, double total, double done, double uncertainty, double remainingNanos, Output output)
    {
        public double remaining()
        {
            return total - done;
        }

        public double doneShare()
        {
            return done / total;
        }
    }

    private static class StageHistory
    {
        private final CpuCalibration calibration = new CpuCalibration();
        private final ReadClock reads = new ReadClock();
        private final PhaseClock steps = new PhaseClock();
    }

    /**
     * How many of the rows that the sources have returned the stage has read. Rows can wait for long, for example until the
     * other side of a join is ready. The number of read rows arrives less often than the number of returned rows, so in between
     * this expects that the stage reads as fast as before.
     */
    private static class ReadClock
    {
        private static final double MAX_EXTRAPOLATION = 3;

        private long startNanos = -1;
        private long readRows;
        private long observedNanos;
        private long completeNanos = -1;

        public double readShare(long now, long lastUpdateNanos, long readRows, double returnedRows)
        {
            if (returnedRows > 0 && startNanos < 0) {
                startNanos = lastUpdateNanos;
            }
            if (readRows != this.readRows) {
                this.readRows = readRows;
                observedNanos = now;
            }
            if (returnedRows == 0) {
                return 1;
            }
            if (readRows == 0) {
                return 0;
            }
            double extrapolation = clamp((double) (now - startNanos) / max(1, observedNanos - startNanos), 1, MAX_EXTRAPOLATION);
            return min(1, readRows * extrapolation / returnedRows);
        }

        /**
         * Returns how much of the work is done if the stage has read all rows, but is not done. The longer that takes, the longer
         * it is likely to go on.
         */
        public double processedShare(long now, boolean complete)
        {
            if (!complete || startNanos < 0) {
                completeNanos = -1;
                return 1;
            }
            if (completeNanos < 0) {
                completeNanos = now;
            }
            double elapsed = max(MIN_INPUT_NANOS, now - startNanos);
            return elapsed / (elapsed + remainingNanos(now));
        }

        public double remainingNanos(long now)
        {
            return completeNanos < 0 ? 0 : BACKLOG * max(MIN_UPDATE_INTERVAL_NANOS, now - completeNanos);
        }
    }

    /**
     * What the work of a stage really costs. The CPU time of a stage arrives less often than its row counts, so this remembers
     * the work that belongs to the last CPU time.
     */
    private static class CpuCalibration
    {
        private long cpuNanos;
        private double work;
        private double doneShare;

        public void update(long cpuNanos, double doneWork, double totalWork)
        {
            if (cpuNanos != this.cpuNanos) {
                this.cpuNanos = cpuNanos;
                this.work = doneWork;
                this.doneShare = doneWork / totalWork;
            }
        }

        public StageWork apply(StageWork stageWork, double averageCpuPerWork)
        {
            if (stageWork.stage().done()) {
                return new StageWork(stageWork.stage(), max(1, cpuNanos), max(1, cpuNanos), 0, 0, stageWork.output());
            }
            double cpuPerWork = averageCpuPerWork;
            double evidence = 0;
            if (cpuNanos > 0 && work > 0) {
                evidence = evidence(doneShare);
                cpuPerWork = blend(cpuNanos / work, doneShare, averageCpuPerWork);
            }
            double done = stageWork.done() * cpuPerWork;
            if (cpuNanos > 0 && cpuPerWork < averageCpuPerWork && stageWork.stage().readRows() > 0 && stageWork.stage().outputRows() == 0) {
                // to keep rows is cheap, so as long as the stage returns nothing, its expensive work is rather still to come
                done = min(stageWork.done() * averageCpuPerWork, cpuNanos);
                cpuPerWork = averageCpuPerWork;
                evidence = 0;
            }
            return new StageWork(
                    stageWork.stage(),
                    stageWork.total() * cpuPerWork,
                    done,
                    sqrt(square(stageWork.uncertainty()) + square((1 - evidence) * COST_UNCERTAINTY)),
                    stageWork.remainingNanos(),
                    stageWork.output());
        }
    }

    /**
     * The coordinator sees nothing of the work that a stage does after it has read its input, for example to sort it, until the
     * stage returns rows. So this expects that the stage works as fast as it did while it read its input.
     */
    private static class PhaseClock
    {
        private long inputStartNanos = -1;
        private long stepsStartNanos = -1;
        private double expectedNanos;

        /**
         * Returns how long the stage has worked since it has read its input, relative to how long that is expected to take
         */
        public double stepShare(long now, long lastUpdateNanos, double inputDone, double inputTotal, double stepWork)
        {
            if (inputDone > 0 && inputStartNanos < 0) {
                inputStartNanos = lastUpdateNanos;
            }
            if (inputDone < inputTotal * INPUT_COMPLETE || inputTotal <= 0) {
                stepsStartNanos = -1;
                return 0;
            }
            if (stepsStartNanos < 0) {
                stepsStartNanos = now;
            }
            expectedNanos = max(MIN_INPUT_NANOS, stepsStartNanos - inputStartNanos) * stepWork / inputTotal;
            return (now - stepsStartNanos) / max(1, expectedNanos);
        }
    }

    /**
     * CPU time per time of the query, in the recent past.
     */
    private static class BurnRate
    {
        private final Deque<Sample> samples = new ArrayDeque<>();

        private record Sample(long timeNanos, long cpuNanos) {}

        public void update(long now, long cpuNanos)
        {
            if (samples.isEmpty() || samples.getLast().cpuNanos() != cpuNanos) {
                samples.addLast(new Sample(now, cpuNanos));
            }
            while (samples.size() > MIN_SAMPLES && now - samples.getFirst().timeNanos() > WINDOW_NANOS) {
                samples.removeFirst();
            }
        }

        public boolean isKnown()
        {
            return samples.size() >= 2 && samples.getLast().cpuNanos() > samples.getFirst().cpuNanos();
        }

        public double rate()
        {
            return rate(samples.getFirst(), samples.getLast());
        }

        private static double rate(Sample first, Sample last)
        {
            return max(1e-6, (double) (last.cpuNanos() - first.cpuNanos()) / (last.timeNanos() - first.timeNanos()));
        }

        public double uncertainty()
        {
            if (!isKnown()) {
                return 1;
            }
            double average = rate();
            double duration = samples.getLast().timeNanos() - samples.getFirst().timeNanos();
            double variance = 0;
            Sample previous = null;
            for (Sample sample : samples) {
                if (previous != null) {
                    double weight = (sample.timeNanos() - previous.timeNanos()) / duration;
                    variance += weight * square(log(max(0.05, rate(previous, sample) / average)));
                }
                previous = sample;
            }
            return sqrt(variance / (samples.size() - 1)) + 1.0 / samples.size();
        }
    }
}
