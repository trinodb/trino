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
package io.trino.sql.planner.v2.cascades.cost;

import com.google.common.annotations.VisibleForTesting;
import io.trino.sql.planner.PartitioningHandle;
import io.trino.sql.planner.v2.cascades.operator.EnforceRemoteBroadcast;
import io.trino.sql.planner.v2.cascades.operator.EnforceRemoteGather;
import io.trino.sql.planner.v2.cascades.operator.EnforceRemoteHash;
import io.trino.sql.planner.v2.cascades.operator.EnforceRemoteMerge;
import io.trino.sql.planner.v2.cascades.operator.EnforceRemoteRoundRobin;
import io.trino.sql.planner.v2.cascades.operator.LogicalAggregation;
import io.trino.sql.planner.v2.cascades.operator.LogicalJoin;
import io.trino.sql.planner.v2.cascades.operator.LogicalOpaque;
import io.trino.sql.planner.v2.cascades.operator.LogicalOpaque.TaskInput.WholeGroups;
import io.trino.sql.planner.v2.cascades.operator.LogicalTopNRanking;
import io.trino.sql.planner.v2.cascades.operator.PhysicalAggregation;
import io.trino.sql.planner.v2.cascades.operator.PhysicalDistinctLimit;
import io.trino.sql.planner.v2.cascades.operator.PhysicalExchangeTableWriter;
import io.trino.sql.planner.v2.cascades.operator.PhysicalExchangeUnion;
import io.trino.sql.planner.v2.cascades.operator.PhysicalFilter;
import io.trino.sql.planner.v2.cascades.operator.PhysicalGroupId;
import io.trino.sql.planner.v2.cascades.operator.PhysicalHashJoin;
import io.trino.sql.planner.v2.cascades.operator.PhysicalLimit;
import io.trino.sql.planner.v2.cascades.operator.PhysicalMarkIn;
import io.trino.sql.planner.v2.cascades.operator.PhysicalOpaque;
import io.trino.sql.planner.v2.cascades.operator.PhysicalOpaqueLeaf;
import io.trino.sql.planner.v2.cascades.operator.PhysicalOperator;
import io.trino.sql.planner.v2.cascades.operator.PhysicalOutput;
import io.trino.sql.planner.v2.cascades.operator.PhysicalProject;
import io.trino.sql.planner.v2.cascades.operator.PhysicalSecurityBarrier;
import io.trino.sql.planner.v2.cascades.operator.PhysicalSort;
import io.trino.sql.planner.v2.cascades.operator.PhysicalSpatialJoin;
import io.trino.sql.planner.v2.cascades.operator.PhysicalTableScan;
import io.trino.sql.planner.v2.cascades.operator.PhysicalTableWriter;
import io.trino.sql.planner.v2.cascades.operator.PhysicalTopN;
import io.trino.sql.planner.v2.cascades.operator.PhysicalTopNRanking;
import io.trino.sql.planner.v2.cascades.operator.PhysicalUnion;
import io.trino.sql.planner.v2.cascades.operator.PhysicalValues;
import io.trino.sql.planner.v2.cascades.operator.RemoteExchangeOperator;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Broadcast;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Hash;
import io.trino.sql.planner.v2.cascades.property.GroupProperties;
import io.trino.sql.planner.v2.cascades.property.InputGoals;
import io.trino.sql.planner.v2.cascades.property.LocalGroupingSpec.Grouped;
import io.trino.sql.planner.v2.cascades.property.OptimizationGoal;
import io.trino.sql.planner.v2.cascades.property.RowEstimate;
import io.trino.sql.planner.v2.cascades.property.SymbolTable;
import it.unimi.dsi.fastutil.ints.IntImmutableList;

import static io.trino.sql.planner.plan.JoinType.FULL;
import static io.trino.sql.planner.v2.cascades.cost.JoinDistributionPolicy.canPartition;
import static io.trino.sql.planner.v2.cascades.cost.JoinDistributionPolicy.replication;
import static io.trino.sql.planner.v2.cascades.cost.JoinDistributionPolicy.replicationRisk;
import static io.trino.sql.planner.v2.cascades.operator.LogicalOpaque.Trait.SORTS_PARTITIONS;
import static java.lang.Double.POSITIVE_INFINITY;
import static java.util.Objects.requireNonNull;

/**
 * Estimates the time every operator spends, which depends much more on what the operator does with
 * a row than on the size of the row. One unit of CPU cost is very roughly one nanosecond of one core. The unit itself does
 * not matter, since costs are only compared with each other.
 * <p>
 * The costs per row and per byte are rough averages. They do not depend on the types of the keys, on how much of a hash
 * table fits into the CPU caches, or on how many rows a top N keeps, so a small difference in cost means little.
 * <p>
 * Two effects are modeled as extra work, because they make a query slower without using more
 * resources in total:
 * <ul>
 *     <li>Work on a single task counts once for every task that sits idle meanwhile.</li>
 *     <li>Hashing on a key with few distinct values gives some tasks and drivers more work than others, so an exchange
 *     and an aggregation count for more.</li>
 * </ul>
 * A join sends a dynamic filter to the table scans of its probe side. The rows it removes there never reach
 * the operators below the join, so the join gives back a part of their cost, and its own cost can be negative.
 * <p>
 * A hash table that does not fit into the memory of a task is not ruled out, since the estimate may
 * be wrong. The part that does not fit is charged as if it had to be spilled, which makes the cost
 * rise steeply past the limit.
 */
public final class CascadesCostModel
        implements CostModel
{
    // CPU cost per row
    private static final double SCAN_ROW = 2;
    private static final double FILTER_ROW = 4;
    private static final double PROJECT_ROW = 2;
    private static final double LIMIT_ROW = 1;
    private static final double JOIN_BUILD_ROW = 40;
    private static final double JOIN_PROBE_ROW = 15;
    private static final double NESTED_LOOP_PAIR = 1;
    private static final double JOIN_FILTER_PAIR = 10;
    private static final double GROUP_ROW = 20;
    private static final double STREAMING_GROUP_ROW = 5;
    private static final double AGGREGATION_ROW = 3;
    private static final double COMPARE_ROW = 4;
    private static final double PARTITION_ROW = 3;
    private static final double LOCAL_EXCHANGE_ROW = 5;
    private static final double READ_OR_RETURN_ROW = 10;

    // CPU cost per byte
    private static final double SCAN_BYTE = 0.25;
    private static final double JOIN_OUTPUT_BYTE = 0.2;
    private static final double SERIALIZE_BYTE = 0.5;
    private static final double DESERIALIZE_BYTE = 0.5;

    // Starting the tasks of another stage. This only matters for very small inputs.
    private static final double EXCHANGE_SETUP = 100_000;

    // Running a stage where the buckets of a table are. There may be fewer buckets than tasks, so this is only
    // worth it to save an exchange, and must cost less than one.
    private static final double BUCKETED_STAGE = EXCHANGE_SETUP / 10;

    // Hash of the row, pointer and slack in the hash table
    private static final double HASH_TABLE_ROW_BYTES = 16;

    // These are assumptions and not measurements:
    // - A byte sent to another task costs as much as a nanosecond of a core, on top of the CPU cost to serialize it.
    // - Memory costs nothing until it runs out, but then it is worse than all else, so a held byte counts for a little.
    // - Spilled bytes are written and read again on disks that all drivers of a task share, so this should be a last resort.
    static final CostWeights WEIGHTS = new CostWeights(1, 0.1, 1, 8);

    private final SymbolTable symbols;
    private final CostWeights weights;
    private final DynamicFilterEstimator dynamicFilterEstimator;

    public CascadesCostModel(SymbolTable symbols)
    {
        this(symbols, WEIGHTS);
    }

    @VisibleForTesting
    CascadesCostModel(SymbolTable symbols, CostWeights weights)
    {
        this.symbols = requireNonNull(symbols, "symbols is null");
        this.weights = requireNonNull(weights, "weights is null");
        this.dynamicFilterEstimator = new DynamicFilterEstimator(symbols, weights);
    }

    @Override
    public double localCost(PhysicalOperator operator, InputGoals inputGoals, OperatorContext context)
    {
        double cost = weights.apply(operatorCost(operator, inputGoals, context));
        // The plans for the input are compared without knowing which of their work this operator saves, so this takes back what they were charged
        return switch (operator) {
            case PhysicalHashJoin(LogicalJoin join) -> cost - dynamicFilterEstimator.savedWork(join, context);
            default -> cost;
        };
    }

    private LocalCost operatorCost(PhysicalOperator operator, InputGoals inputGoals, OperatorContext context)
    {
        return switch (operator) {
            case PhysicalTableScan(_, DistributionSpec distribution) -> scanCost(distribution instanceof Hash, context);
            // The same rows are written by every plan
            case PhysicalValues _, PhysicalOpaqueLeaf _, PhysicalUnion _, PhysicalOutput _, PhysicalTableWriter _ -> LocalCost.ZERO;
            // Dropping rows is free, unless they were all sent to a single task before
            case PhysicalLimit _ -> isSingleTask(inputGoals) ? perRow(LIMIT_ROW, inputGoals, context) : LocalCost.ZERO;
            case PhysicalFilter _ -> perRow(FILTER_ROW, inputGoals, context);
            case PhysicalProject _ -> perRow(PROJECT_ROW, inputGoals, context);
            case PhysicalTopN _ -> perRow(COMPARE_ROW, inputGoals, context);
            case PhysicalTopNRanking(LogicalTopNRanking ranking) -> topNRankingCost(ranking, inputGoals, context);
            case PhysicalSecurityBarrier _, PhysicalGroupId _, PhysicalDistinctLimit _ -> readAndReturnRowsCost(inputGoals, context);
            case PhysicalOpaque(LogicalOpaque opaque) -> opaqueCost(opaque, inputGoals, context);
            case PhysicalHashJoin(LogicalJoin join) -> joinCost(comparisonCpu(join, context.input(0), context.input(1), context.output()), inputGoals, context)
                    .plus(isReplicated(inputGoals) ? replicationRiskCost(replicationRisk(join, context.input(1), context.settings()), context.input(1), context.settings()) : LocalCost.ZERO);
            case PhysicalMarkIn _ -> joinCost(0, inputGoals, context)
                    .plus(isReplicated(inputGoals) ? replicationRiskCost(replicationRisk(context.input(1), context.settings()), context.input(1), context.settings()) : LocalCost.ZERO);
            // The index finds few pairs that do not match, but the predicate is evaluated for each pair
            case PhysicalSpatialJoin _ -> joinCost(context.output().outputRowCount() * JOIN_FILTER_PAIR, inputGoals, context);
            case PhysicalAggregation(LogicalAggregation aggregation) -> aggregationCost(aggregation, inputGoals, context);
            case PhysicalSort _ -> sortCost(inputGoals, context);
            case PhysicalExchangeTableWriter _ -> withSetup(repartitionCost(context.input(0), PARTITION_ROW, 1));
            case RemoteExchangeOperator exchange -> withSetup(exchangeCost(exchange, context));
        };
    }

    /**
     * Returns the cost of sending the rows of the output, without that of starting the tasks that send them.
     */
    private LocalCost exchangeCost(RemoteExchangeOperator exchange, OperatorContext context)
    {
        return switch (exchange) {
            case PhysicalExchangeUnion _, EnforceRemoteRoundRobin _ -> repartitionCost(context.output(), 0, 1);
            case EnforceRemoteGather _ -> gatherCost(0, context);
            case EnforceRemoteMerge _ -> gatherCost(log2(context.settings().taskCount()) * COMPARE_ROW, context);
            case EnforceRemoteBroadcast _ -> broadcastCost(context.output(), context.settings());
            case EnforceRemoteHash(IntImmutableList keys, PartitioningHandle function, _) -> repartitionCost(context.output(), PARTITION_ROW, skewFactor(keys, context.output(), context.settings().taskCount()))
                    .plus(bucketedStageCost(function.getCatalogHandle().isPresent()));
        };
    }

    private static LocalCost withSetup(LocalCost exchange)
    {
        return exchange.plus(LocalCost.ofCpu(EXCHANGE_SETUP));
    }

    private static LocalCost scanCost(boolean bucketed, OperatorContext context)
    {
        return LocalCost.ofCpu(context.output().outputRowCount() * SCAN_ROW + context.output().outputSizeInBytes() * SCAN_BYTE)
                .plus(bucketedStageCost(bucketed));
    }

    private static LocalCost bucketedStageCost(boolean bucketed)
    {
        return bucketed ? LocalCost.ofCpu(BUCKETED_STAGE) : LocalCost.ZERO;
    }

    private static LocalCost perRow(double cpu, InputGoals inputGoals, OperatorContext context)
    {
        return LocalCost.ofCpu(context.input(0).outputRowCount() * cpu).times(idleFactor(inputGoals, context.settings()));
    }

    private static LocalCost opaqueCost(LogicalOpaque opaque, InputGoals inputGoals, OperatorContext context)
    {
        double inputRows = context.input(0).outputRowCount();
        double cpu = readAndReturnRowsCpu(inputRows, context.output().outputRowCount());
        if (opaque.taskInput() instanceof WholeGroups) {
            cpu += inputRows * LOCAL_EXCHANGE_ROW;
        }
        if (opaque.has(SORTS_PARTITIONS)) {
            cpu += sortCpu(inputRows);
        }
        return LocalCost.ofCpu(cpu).times(idleFactor(inputGoals, context.settings()));
    }

    private static LocalCost topNRankingCost(LogicalTopNRanking ranking, InputGoals inputGoals, OperatorContext context)
    {
        double inputRows = context.input(0).outputRowCount();
        double cpu = readAndReturnRowsCpu(inputRows, context.output().outputRowCount());
        // The drivers of a task send each other the rows of a partition
        if (!ranking.partial() && !ranking.partitionBy().isEmpty()) {
            cpu += inputRows * LOCAL_EXCHANGE_ROW;
        }
        return LocalCost.ofCpu(cpu).times(idleFactor(inputGoals, context.settings()));
    }

    private static LocalCost readAndReturnRowsCost(InputGoals inputGoals, OperatorContext context)
    {
        return LocalCost.ofCpu(readAndReturnRowsCpu(context.input(0).outputRowCount(), context.output().outputRowCount())).times(idleFactor(inputGoals, context.settings()));
    }

    /**
     * Returns the CPU cost of an operator about which only the number of rows is taken into account.
     */
    private static double readAndReturnRowsCpu(double inputRows, double outputRows)
    {
        return (inputRows + outputRows) * READ_OR_RETURN_ROW;
    }

    /**
     * Returns the cost of looking up rows in the hash table of a join.
     */
    static LocalCost probeCost(double rows)
    {
        return LocalCost.ofCpu(rows * JOIN_PROBE_ROW);
    }

    /**
     * Returns the cost of adding rows to the hash table of a join, without that of the memory.
     */
    static LocalCost buildCost(double rows)
    {
        return LocalCost.ofCpu(rows * JOIN_BUILD_ROW);
    }

    /**
     * Returns the CPU cost of looking at pairs of rows one by one, which a join on nothing but keys can avoid.
     */
    private double comparisonCpu(LogicalJoin join, GroupProperties left, GroupProperties right, GroupProperties output)
    {
        double pairs = left.outputRowCount() * right.outputRowCount();
        if (join.isWithoutKeys()) {
            return pairs * NESTED_LOOP_PAIR;
        }
        if (join.filter().isEmpty()) {
            return 0;
        }
        for (int i = 0; i < join.leftKeys().size(); i++) {
            pairs /= Math.max(1, Math.max(distinctValues(join.leftKeys().getInt(i), left), distinctValues(join.rightKeys().getInt(i), right)));
        }
        return Math.max(pairs, output.outputRowCount()) * JOIN_FILTER_PAIR;
    }

    private double distinctValues(int symbol, GroupProperties rows)
    {
        double distinctValues = rows.stats().getSymbolStatistics(symbols.symbol(symbol)).getDistinctValuesCount();
        // Most joins are on the key of one of the sides
        return Double.isNaN(distinctValues) ? rows.outputRowCount() : distinctValues;
    }

    private static LocalCost joinCost(double comparisonCpu, InputGoals inputGoals, OperatorContext context)
    {
        double buildCopies = isReplicated(inputGoals) ? context.settings().taskCount() : 1;
        return joinCost(comparisonCpu, context.input(0), context.input(1), context.output(), buildCopies, idleFactor(inputGoals, context.settings()), context.settings());
    }

    private static boolean isReplicated(InputGoals inputGoals)
    {
        return inputGoals.distribution(1) instanceof Broadcast;
    }

    /**
     * Returns what to add to the cost of a join that gets a copy of the build side on every task, so that it is chosen for
     * a build side over the limit only if partitioning both sides costs far more.
     * <p>
     * This does not depend on the probe side. Otherwise, the search would move the join to where the probe side is largest.
     *
     * @param risk how many times the copies have to pay off
     */
    private static LocalCost replicationRiskCost(double risk, GroupProperties build, CascadesSettings settings)
    {
        return broadcastCost(build, settings).times(risk - 1);
    }

    private static LocalCost joinCost(
            double comparisonCpu,
            GroupProperties probe,
            GroupProperties build,
            GroupProperties output,
            double buildCopies,
            double idleFactor,
            CascadesSettings settings)
    {
        double cpu = build.outputRowCount() * buildCopies * JOIN_BUILD_ROW
                + probe.outputRowCount() * JOIN_PROBE_ROW
                + comparisonCpu
                + output.outputSizeInBytes() * JOIN_OUTPUT_BYTE;
        return withHashTable(cpu, build, buildCopies, idleFactor, settings);
    }

    /**
     * Returns about what a join costs, including the exchanges below it, with the cheapest build side and distribution that
     * the search may choose. This takes nothing into account that depends on the rest of the plan, such as an exchange that is
     * not needed, the work that a dynamic filter saves, or an aggregation that can run below the join.
     *
     * @param largeBroadcasts whether to count on a broadcast that is only allowed because it pays off
     */
    public double roughJoinCost(LogicalJoin join, GroupProperties left, GroupProperties right, GroupProperties output, boolean largeBroadcasts, CascadesSettings settings)
    {
        double comparisonCpu = comparisonCpu(join, left, right, output);
        double partitioning = weights.apply(withSetup(repartitionCost(left, PARTITION_ROW, 1))) + weights.apply(withSetup(repartitionCost(right, PARTITION_ROW, 1)));
        return Math.min(
                roughHashJoinCost(join, left, right, output, comparisonCpu, partitioning, largeBroadcasts, settings),
                roughHashJoinCost(join.flip(), right, left, output, comparisonCpu, partitioning, largeBroadcasts, settings));
    }

    /**
     * Returns what a filter above a join costs.
     */
    public double roughFilterCost(GroupProperties input)
    {
        return weights.apply(LocalCost.ofCpu(input.outputRowCount() * FILTER_ROW));
    }

    private double roughHashJoinCost(
            LogicalJoin join,
            GroupProperties probe,
            GroupProperties build,
            GroupProperties output,
            double comparisonCpu,
            double partitioning,
            boolean largeBroadcasts,
            CascadesSettings settings)
    {
        double cost = POSITIVE_INFINITY;
        // A full join without keys needs all rows on a single task, which is not cheaper than partitioning them
        if (canPartition(join, settings) || join.type() == FULL) {
            cost = partitioning + weights.apply(joinCost(comparisonCpu, probe, build, output, 1, 1, settings));
        }
        boolean replicate = switch (replication(join, build, settings)) {
            case NOT_ALLOWED -> false;
            case ALLOWED -> true;
            case ONLY_IF_MUCH_CHEAPER -> largeBroadcasts;
        };
        if (replicate) {
            double replicated = weights.apply(withSetup(broadcastCost(build, settings)))
                    + weights.apply(replicationRiskCost(replicationRisk(join, build, settings), build, settings))
                    + weights.apply(joinCost(comparisonCpu, probe, build, output, settings.taskCount(), 1, settings));
            cost = Math.min(cost, replicated);
        }
        return cost;
    }

    private LocalCost aggregationCost(LogicalAggregation aggregation, InputGoals inputGoals, OperatorContext context)
    {
        double idleFactor = idleFactor(inputGoals, context.settings());
        if (inputGoals.goal(0).properties().grouping() instanceof Grouped) {
            double rows = context.input(0).outputRowCount();
            return LocalCost.ofCpu(rows * (aggregation.aggregations().size() * AGGREGATION_ROW + STREAMING_GROUP_ROW)).times(idleFactor);
        }
        double drivers = drivers(context.settings()) / idleFactor;
        return hashAggregationCost(aggregation, idleFactor, skewFactor(aggregation.groupingKeys(), context.input(0), drivers), context);
    }

    /**
     * @param skewFactor how much longer the busiest driver of the last step works than the average one
     */
    private static LocalCost hashAggregationCost(LogicalAggregation aggregation, double idleFactor, double skewFactor, OperatorContext context)
    {
        double rows = context.input(0).outputRowCount();
        double cpu = rows * aggregation.aggregations().size() * AGGREGATION_ROW;
        if (!aggregation.groupingKeys().isEmpty()) {
            cpu += rows * GROUP_ROW;
        }
        if (!aggregation.isComplete()) {
            // a partial aggregation flushes its hash table when it gets too large
            return LocalCost.ofCpu(cpu).times(idleFactor);
        }
        if (!aggregation.groupingKeys().isEmpty()) {
            cpu += rows * LOCAL_EXCHANGE_ROW;
            cpu *= skewFactor;
        }
        return withHashTable(cpu, context.output(), 1, idleFactor, context.settings());
    }

    /**
     * Returns the cost of an aggregation that runs on all tasks and gets its input in any order.
     */
    static LocalCost distributedAggregationCost(LogicalAggregation aggregation, OperatorContext context)
    {
        return hashAggregationCost(aggregation, 1, 1, context);
    }

    /**
     * Returns the cost of an operator that keeps {@code copies} of the given rows in hash tables.
     */
    private static LocalCost withHashTable(double cpu, GroupProperties rows, double copies, double idleFactor, CascadesSettings settings)
    {
        double bytes = copies * hashTableSizeInBytes(rows.estimate());
        double tasks = settings.taskCount() / idleFactor;
        double spilledBytes = Math.max(0, bytes - tasks * settings.maxTaskMemoryInBytes());
        return new LocalCost(cpu, bytes, 0, spilledBytes).times(idleFactor);
    }

    /**
     * Returns the memory that a hash table with all of the rows needs.
     */
    static double hashTableSizeInBytes(RowEstimate rows)
    {
        return rows.outputSizeInBytes() + rows.outputRowCount() * HASH_TABLE_ROW_BYTES;
    }

    private static LocalCost sortCost(InputGoals inputGoals, OperatorContext context)
    {
        double rowsPerTask = context.input(0).outputRowCount() * idleFactor(inputGoals, context.settings()) / context.settings().taskCount();
        double cpu = sortCpu(rowsPerTask) * context.settings().taskCount();
        double memory = context.input(0).outputSizeInBytes() * idleFactor(inputGoals, context.settings());
        return new LocalCost(cpu, memory, 0, 0);
    }

    private static double sortCpu(double rows)
    {
        return rows * log2(rows) * COMPARE_ROW;
    }

    private static LocalCost gatherCost(double cpuPerRow, OperatorContext context)
    {
        GroupProperties rows = context.output();
        // all rows are received by a single task
        double receive = rows.outputSizeInBytes() * DESERIALIZE_BYTE + rows.outputRowCount() * cpuPerRow;
        double cpu = rows.outputSizeInBytes() * SERIALIZE_BYTE + receive * context.settings().taskCount();
        return LocalCost.ofCpuAndNetwork(cpu, rows.outputSizeInBytes());
    }

    private static LocalCost broadcastCost(GroupProperties rows, CascadesSettings settings)
    {
        double receivedBytes = rows.outputSizeInBytes() * settings.taskCount();
        double cpu = rows.outputSizeInBytes() * SERIALIZE_BYTE + receivedBytes * DESERIALIZE_BYTE;
        return LocalCost.ofCpuAndNetwork(cpu, receivedBytes);
    }

    private static LocalCost repartitionCost(GroupProperties rows, double cpuPerRow, double skewFactor)
    {
        double cpu = rows.outputRowCount() * cpuPerRow + rows.outputSizeInBytes() * (SERIALIZE_BYTE + DESERIALIZE_BYTE);
        return LocalCost.ofCpuAndNetwork(cpu, rows.outputSizeInBytes()).times(skewFactor);
    }

    /**
     * Returns the number of tasks that wait for each task that has work.
     */
    private static double idleFactor(InputGoals inputGoals, CascadesSettings settings)
    {
        return isSingleTask(inputGoals) ? settings.taskCount() : 1;
    }

    private static boolean isSingleTask(InputGoals inputGoals)
    {
        for (OptimizationGoal inputGoal : inputGoals.goals()) {
            if (inputGoal.properties().distribution().isSingleTask()) {
                return true;
            }
        }
        return false;
    }

    /**
     * Returns how much longer the busiest worker, which is a task or a driver, works than the average one, when rows
     * are hashed on some keys.
     * <p>
     * This is the expected maximum when all values have the same number of rows, and a worker gets each of them by
     * chance. Real data is more uneven, but by how much is unknown.
     */
    private double skewFactor(IntImmutableList keys, GroupProperties rows, double workers)
    {
        double distinctValues = 1;
        for (int i = 0; i < keys.size(); i++) {
            int symbol = rows.outputSymbolFor(keys.getInt(i));
            double distinctKeys = symbol < 0 ? Double.NaN : rows.stats().getSymbolStatistics(symbols.symbol(symbol)).getDistinctValuesCount();
            if (Double.isNaN(distinctKeys)) {
                return 1;
            }
            distinctValues *= Math.max(1, distinctKeys);
        }
        double deviation = Math.sqrt(2 * Math.log(workers) * workers / distinctValues);
        // With fewer values than workers, some have nothing to do
        return Math.min(Math.max(1 + deviation, workers / distinctValues), workers);
    }

    private static double drivers(CascadesSettings settings)
    {
        return (double) settings.taskCount() * settings.taskConcurrency();
    }

    private static double log2(double value)
    {
        return Math.log(Math.max(2, value)) / Math.log(2);
    }
}
