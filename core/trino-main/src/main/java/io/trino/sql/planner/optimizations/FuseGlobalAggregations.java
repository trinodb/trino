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
package io.trino.sql.planner.optimizations;

import com.google.common.collect.ImmutableBiMap;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Sets;
import io.trino.Session;
import io.trino.cost.CachingStatsProvider;
import io.trino.cost.StatsCalculator;
import io.trino.cost.StatsProvider;
import io.trino.metadata.Metadata;
import io.trino.metadata.TableHandle;
import io.trino.spi.connector.AggregateFunction;
import io.trino.spi.connector.Assignment;
import io.trino.spi.connector.CatalogSchemaTableName;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.Constraint;
import io.trino.spi.connector.ConstraintApplicationResult;
import io.trino.spi.connector.ProjectionApplicationResult;
import io.trino.spi.expression.ConnectorExpression;
import io.trino.spi.expression.Variable;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.type.TimeType;
import io.trino.spi.type.TimeWithTimeZoneType;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.TimestampWithTimeZoneType;
import io.trino.spi.type.Type;
import io.trino.spi.type.VariantType;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.FieldReference;
import io.trino.sql.ir.Logical;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.DomainTranslator.ExtractionResult;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;
import io.trino.sql.planner.optimizations.ScanTree.Join;
import io.trino.sql.planner.optimizations.ScanTree.Scan;
import io.trino.sql.planner.optimizations.ScanTree.Shape;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.AggregationNode.Aggregation;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinNode.DistributionType;
import io.trino.sql.planner.plan.JoinNode.EquiJoinClause;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.SimplePlanRewriter;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.type.CharVarcharCoercion;
import io.trino.type.JsonType;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.Set;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.SystemSessionProperties.distinctAggregationsStrategy;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.SystemSessionProperties.isAllowPushdownIntoConnectors;
import static io.trino.SystemSessionProperties.isFuseGlobalAggregationsEnabled;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.TypeUtils.isStructural;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.IrExpressions.ifExpression;
import static io.trino.sql.ir.IrExpressions.mayFail;
import static io.trino.sql.ir.IrUtils.and;
import static io.trino.sql.ir.IrUtils.preOrder;
import static io.trino.sql.planner.DomainTranslator.getExtractionResult;
import static io.trino.sql.planner.SymbolsExtractor.extractUnique;
import static io.trino.sql.planner.iterative.rule.DistinctAggregationStrategyChooser.prefersPreAggregate;
import static io.trino.sql.planner.iterative.rule.OptimizeMixedDistinctAggregations.distinctAggregationsUniqueArgumentCount;
import static io.trino.sql.planner.plan.AggregationNode.Step.SINGLE;
import static io.trino.sql.planner.plan.AggregationNode.globalAggregation;
import static io.trino.sql.planner.plan.AggregationNode.singleAggregation;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static java.util.Comparator.comparing;
import static java.util.Objects.requireNonNull;
import static java.util.function.Function.identity;

/**
 * Computes several global aggregations over the same table with a single scan of the table.
 * Uncorrelated scalar subqueries are planned as such a cross join. Transforms:
 * <pre> {@code
 * - CrossJoin
 *   - Aggregation[global]: a = avg(x)
 *     - Filter: c1
 *       - TableScan: t
 *   - Aggregation[global]: b = sum(expr)
 *     - Project: expr
 *       - Filter: c2
 *         - TableScan: t
 * }
 * </pre>
 * into:
 * <pre> {@code
 * - Aggregation[global]: a = avg(x) mask m1, b = sum(expr) mask m2
 *   - Project: m1 = c1, m2 = c2, expr
 *     - Filter: c1 OR c2
 *       - TableScan: t
 * }
 * </pre>
 * The scan can also be a tree of inner joins with equal keys and filters, except for the filter of one table. Transforms:
 * <pre> {@code
 * - CrossJoin
 *   - Aggregation[global]: a = count(*)
 *     - InnerJoin: t.k = d.k
 *       - TableScan: t
 *       - Filter: c1
 *         - TableScan: d
 *   - Aggregation[global]: b = count(*)
 *     - InnerJoin: t.k = d.k
 *       - TableScan: t
 *       - Filter: c2
 *         - TableScan: d
 * }
 * </pre>
 * into:
 * <pre> {@code
 * - Aggregation[global]: a = count(*) mask m1, b = count(*) mask m2
 *   - InnerJoin: t.k = d.k
 *     - TableScan: t
 *     - Project: m1 = c1, m2 = c2
 *       - Filter: c1 OR c2
 *         - TableScan: d
 * }
 * </pre>
 * Inputs of the cross join that are not such aggregations stay joined to the result. This includes an input that has only
 * distinct aggregations of one argument without a filter, because it was already rewritten to an aggregation over a GROUP BY.
 */
public class FuseGlobalAggregations
        implements PlanOptimizer
{
    // Lake connectors compare partitions with the exact values of a dynamic filter. The engine keeps several thousand values per driver,
    // depending on their size, before it turns them into a range. This limit is lower, because the number of values is an estimate.
    private static final int MAX_PARTITION_FILTER_VALUES = 1000;

    private final PlannerContext plannerContext;
    private final StatsCalculator statsCalculator;

    public FuseGlobalAggregations(PlannerContext plannerContext, StatsCalculator statsCalculator)
    {
        this.plannerContext = requireNonNull(plannerContext, "plannerContext is null");
        this.statsCalculator = requireNonNull(statsCalculator, "statsCalculator is null");
    }

    @Override
    public PlanNode optimize(PlanNode plan, Context context)
    {
        if (!isFuseGlobalAggregationsEnabled(context.session())) {
            return plan;
        }
        return SimplePlanRewriter.rewriteWith(new Rewriter(plannerContext, statsCalculator, context), plan);
    }

    private static class Rewriter
            extends SimplePlanRewriter<Void>
    {
        private final PlannerContext plannerContext;
        private final Metadata metadata;
        private final Session session;
        private final CharVarcharCoercion charVarcharCoercion;
        private final SymbolAllocator symbolAllocator;
        private final PlanNodeIdAllocator idAllocator;
        private final StatsProvider statsProvider;

        // A table is typically scanned by many branches, which are compared with each other
        private final Map<AggregationProbe, Boolean> acceptsAggregation = new HashMap<>();
        private final Map<TableHandle, CatalogSchemaTableName> tableNames = new HashMap<>();
        private final Map<TableHandle, Set<ColumnHandle>> partitionColumns = new HashMap<>();
        private final Map<TableColumns, Optional<TableHandle>> widenedHandles = new HashMap<>();
        // A table handle can keep the order of the columns, so equal sets of columns are always requested in the same order
        private final Map<ColumnHandle, Integer> columnOrder = new HashMap<>();

        private Rewriter(PlannerContext plannerContext, StatsCalculator statsCalculator, Context context)
        {
            this.plannerContext = plannerContext;
            this.metadata = plannerContext.getMetadata();
            this.session = context.session();
            this.charVarcharCoercion = getCharVarcharCoercion(session);
            this.symbolAllocator = context.symbolAllocator();
            this.idAllocator = context.idAllocator();
            this.statsProvider = new CachingStatsProvider(statsCalculator, session, context.tableStatsProvider());
        }

        @Override
        public PlanNode visitJoin(JoinNode root, RewriteContext<Void> context)
        {
            if (!root.isCrossJoin()) {
                return context.defaultRewrite(root);
            }

            // The nested cross joins are part of this one, so only the leaves are visited
            List<PlanNode> leaves = extractLeaves(root);
            Map<PlanNodeId, PlanNode> rewrittenLeaves = new HashMap<>();
            ImmutableList.Builder<Branch> branches = ImmutableList.builder();
            for (PlanNode leaf : leaves) {
                PlanNode rewritten = context.rewrite(leaf);
                rewrittenLeaves.put(leaf.getId(), rewritten);
                matchBranch(leaf.getId(), rewritten).ifPresent(branches::add);
            }

            // The first branch of a set is replaced with the fused aggregation, the others are removed
            for (BranchSet set : fuseBranches(branches.build())) {
                if (set.branches().size() > 1) {
                    set.branches().forEach(branch -> rewrittenLeaves.remove(branch.id()));
                    rewrittenLeaves.put(set.branches().getFirst().id(), createFusedPlan(set));
                }
            }

            if (leaves.stream().allMatch(leaf -> rewrittenLeaves.get(leaf.getId()) == leaf)) {
                return root;
            }
            PlanNode result = replaceLeaves(root, rewrittenLeaves, ImmutableSet.copyOf(root.getOutputSymbols())).orElseThrow();
            if (!result.getOutputSymbols().equals(root.getOutputSymbols())) {
                result = new ProjectNode(idAllocator.getNextId(), result, Assignments.identity(root.getOutputSymbols()));
            }
            return result;
        }

        /**
         * Merges sets of branches until no two of them can share their scans.
         */
        private List<BranchSet> fuseBranches(List<Branch> branches)
        {
            List<BranchSet> sets = branches.stream()
                    .map(BranchSet::create)
                    .collect(toImmutableList());
            // Branches with equal filters never read more data together, so they are not subject to the order of the merges
            return mergeSets(mergeSets(sets, true), false);
        }

        /**
         * A set can become acceptable for another set only after it was merged with a third one, so the result of a merge
         * is compared with all the other sets again.
         */
        private List<BranchSet> mergeSets(List<BranchSet> sets, boolean requireEqualFilters)
        {
            List<BranchSet> result = new ArrayList<>();
            for (BranchSet set : sets) {
                BranchSet current = set;
                for (int i = 0; i < result.size(); ) {
                    Optional<BranchSet> merged = merge(result.get(i), current, requireEqualFilters);
                    if (merged.isPresent()) {
                        current = merged.get();
                        result.remove(i);
                        i = 0;
                    }
                    else {
                        i++;
                    }
                }
                result.add(current);
            }
            return result;
        }

        /**
         * Returns the set that computes the branches of both sets from the same scans, when that does not read more data
         * than the scans of the two sets, and does not lose parallelism. With joins, the scans can read more, which is
         * limited by {@link #savesMoreRows} and {@link #keepsPartitionPruning}. The conditions that need statistics or the
         * connector are checked last.
         */
        private Optional<BranchSet> merge(BranchSet left, BranchSet right, boolean requireEqualFilters)
        {
            List<Branch> branches = ImmutableList.<Branch>builder()
                    .addAll(left.branches())
                    .addAll(right.branches())
                    .build();

            Optional<FusedScanTree> fusedSource = FusedScanTree.create(branches.stream()
                    .map(Branch::source)
                    .collect(toImmutableList()));
            if (fusedSource.isEmpty()) {
                return Optional.empty();
            }
            FusedScanTree source = fusedSource.get();
            if (requireEqualFilters && !source.hasEqualFilters()) {
                return Optional.empty();
            }

            BranchSet candidate = new BranchSet(branches, source, left.tables());
            if (!canPlanDistinct(candidate)) {
                return Optional.empty();
            }
            boolean onlyDomains = true;
            boolean oneReadsAllRows = true;
            boolean canSkipRows = true;
            if (!source.hasEqualFilters()) {
                List<ExtractionResult> extractions = source.conditions().stream()
                        .map(filter -> getExtractionResult(plannerContext, session, filter))
                        .collect(toImmutableList());
                List<TupleDomain<Symbol>> domains = extractions.stream()
                        .map(ExtractionResult::tupleDomain)
                        .collect(toImmutableList());
                onlyDomains = extractions.stream().allMatch(extraction -> extraction.remainingExpression().equals(TRUE));
                oneReadsAllRows = oneContainsAll(domains, domains);
                // The domain that contains all the others is searched for separately, because strictUnion can miss it depending
                // on the order of the domains
                canSkipRows = oneReadsAllRows || TupleDomain.strictUnion(domains).isPresent();
                if (!canCombineFilters(source, domains, onlyDomains, canSkipRows)) {
                    return Optional.empty();
                }
                // Otherwise, the fused scan could read a column for rows that only the scan without the column reads
                if (!left.source().columns().keySet().equals(right.source().columns().keySet()) && !(onlyDomains && oneReadsAllData(left, right, domains))) {
                    return Optional.empty();
                }
            }

            // A connector must not be asked for the columns of one table with the handle of another
            List<Set<TableHandle>> handles = IntStream.range(0, source.filters().size())
                    .mapToObj(scan -> branches.stream()
                            .map(branch -> branch.source().scans().get(scan).getTable())
                            .collect(toImmutableSet()))
                    .collect(toImmutableList());
            if (handles.stream().anyMatch(scanHandles -> scanHandles.stream().map(this::tableName).distinct().count() > 1)) {
                return Optional.empty();
            }
            if (branches.stream().anyMatch(this::connectorAcceptsAggregation)) {
                return Optional.empty();
            }
            // The connector may read the rows between the domains. Connectors that do so have no statistics.
            if (!oneReadsAllRows && statsProvider.getStats(branches.getFirst().source().scans().get(source.filteredScan())).isOutputRowCountUnknown()) {
                return Optional.empty();
            }
            ImmutableList.Builder<TableHandle> tables = ImmutableList.builder();
            for (int scan = 0; scan < handles.size(); scan++) {
                Optional<TableHandle> table = findCommonTableHandle(handles.get(scan), source.columns(scan));
                if (table.isEmpty()) {
                    return Optional.empty();
                }
                tables.add(table.get());
            }
            BranchSet merged = new BranchSet(branches, source, tables.build());
            if (!canSkipRows && !savesMoreRows(merged)) {
                return Optional.empty();
            }
            // The dynamic filters do not become wider when one branch already reads all the rows
            if (!(onlyDomains && oneReadsAllRows) && !keepsPartitionPruning(merged)) {
                return Optional.empty();
            }
            return Optional.of(merged);
        }

        // Matching

        private static List<PlanNode> extractLeaves(PlanNode node)
        {
            Optional<JoinNode> crossJoin = matchCrossJoin(node);
            if (crossJoin.isEmpty()) {
                return ImmutableList.of(node);
            }
            return ImmutableList.<PlanNode>builder()
                    .addAll(extractLeaves(crossJoin.get().getLeft()))
                    .addAll(extractLeaves(crossJoin.get().getRight()))
                    .build();
        }

        /**
         * Looks through projections that only prune the output of the cross join.
         */
        private static Optional<JoinNode> matchCrossJoin(PlanNode node)
        {
            while (node instanceof ProjectNode project && project.isIdentity()) {
                node = project.getSource();
            }
            if (node instanceof JoinNode join && join.isCrossJoin()) {
                return Optional.of(join);
            }
            return Optional.empty();
        }

        private Optional<Branch> matchBranch(PlanNodeId id, PlanNode node)
        {
            ImmutableList.Builder<Assignments> projections = ImmutableList.builder();
            while (node instanceof ProjectNode project) {
                projections.add(project.getAssignments());
                node = project.getSource();
            }
            if (!(node instanceof AggregationNode aggregation)
                    || aggregation.getStep() != SINGLE
                    || !aggregation.hasSingleGlobalAggregation()
                    || aggregation.getGroupIdSymbol().isPresent()
                    || !aggregation.getAggregations().values().stream().allMatch(this::canFuse)) {
                return Optional.empty();
            }
            return ScanTree.match(aggregation.getSource())
                    .map(source -> new Branch(id, projections.build().reverse(), aggregation, source));
        }

        private boolean canFuse(Aggregation aggregation)
        {
            // Partial aggregation is not possible with an ordering or with a function that is not decomposable,
            // and an aggregation of another branch would lose it
            return aggregation.getFilter().isEmpty()
                    && aggregation.getOrderingScheme().isEmpty()
                    && metadata.getAggregationFunctionMetadata(session, aggregation.getResolvedFunction()).isDecomposable();
        }

        // Decisions based on the plan

        /**
         * Without a strategy for the distinct aggregations of the fused aggregation, or with more distinct arguments than
         * any of the branches has, the fused aggregation is slower than the separate ones. The mark-distinct strategy is
         * refused on purpose. It is parallel, but repartitions all the rows.
         */
        private boolean canPlanDistinct(BranchSet candidate)
        {
            if (candidate.branches().stream()
                    .flatMap(branch -> branch.aggregation().getAggregations().values().stream())
                    .noneMatch(Aggregation::isDistinct)) {
                return true;
            }
            AggregationNode fused = createFusedAggregation(candidate);
            long distinctArguments = distinctAggregationsUniqueArgumentCount(fused);
            if (distinctArguments > candidate.branches().stream()
                    .mapToLong(branch -> distinctAggregationsUniqueArgumentCount(branch.aggregation()))
                    .max().orElseThrow()) {
                return false;
            }
            return prefersPreAggregate(fused, distinctAggregationsStrategy(session));
        }

        /**
         * Checks that the connector can use the fused filter to skip the data that it skips with the separate filters,
         * and that no filter can fail for the rows of another branch. With joins, the table with different filters may be
         * read in full.
         *
         * @param domains domains of the remaining filters
         * @param onlyDomains whether the domains are equivalent to the remaining filters
         * @param canSkipRows whether the connector can skip the rows that none of the branches reads
         */
        private boolean canCombineFilters(FusedScanTree source, List<TupleDomain<Symbol>> domains, boolean onlyDomains, boolean canSkipRows)
        {
            // The domains and the columns do not tell which fields of a row are read
            if (source.trees().stream()
                    .flatMap(tree -> Stream.concat(tree.predicates().stream(), tree.outputs().values().stream()))
                    .anyMatch(Rewriter::containsFieldReference)) {
                return false;
            }
            // The filter of a branch would be evaluated for rows that the separate scan of the branch may never read
            if (source.trees().stream().flatMap(tree -> tree.predicates().stream()).anyMatch(this::canFail)) {
                return false;
            }
            // Without joins, the merge does not save scans of other tables
            if (!canSkipRows && source.shape() instanceof Scan) {
                return false;
            }
            // The connector may use a filter that is not a domain to skip data, but may not skip it in combination with a different domain
            return onlyDomains
                    || domains.stream().distinct().count() == 1
                    || source.conditions().stream().allMatch(this::hasOnlyDomainTerms);
        }

        /**
         * Tests whether one of the sets already reads all the rows and columns that the merged set reads.
         *
         * @param domains domains of the branches of the left set, followed by those of the right set
         */
        private static boolean oneReadsAllData(BranchSet left, BranchSet right, List<TupleDomain<Symbol>> domains)
        {
            int leftSize = left.branches().size();
            boolean leftHasAllColumns = left.source().columns().keySet().containsAll(right.source().columns().keySet());
            boolean rightHasAllColumns = right.source().columns().keySet().containsAll(left.source().columns().keySet());
            return (leftHasAllColumns && oneContainsAll(domains.subList(0, leftSize), domains))
                    || (rightHasAllColumns && oneContainsAll(domains.subList(leftSize, domains.size()), domains));
        }

        /**
         * Tests whether one of the candidates contains all the domains.
         */
        private static boolean oneContainsAll(List<TupleDomain<Symbol>> candidates, List<TupleDomain<Symbol>> domains)
        {
            return candidates.stream().anyMatch(candidate -> domains.stream().allMatch(candidate::contains));
        }

        private static boolean containsFieldReference(Expression expression)
        {
            return preOrder(expression).anyMatch(FieldReference.class::isInstance);
        }

        /**
         * Tests whether all the terms of a filter are domains of columns, although their combination may not be a domain.
         */
        private boolean hasOnlyDomainTerms(Expression filter)
        {
            if (filter instanceof Logical logical) {
                return logical.terms().stream().allMatch(this::hasOnlyDomainTerms);
            }
            return getExtractionResult(plannerContext, session, filter).remainingExpression().equals(TRUE);
        }

        /**
         * Extends {@code IrExpressions.mayFail} with the casts that fail for some values, although the source type can be coerced to the target type.
         */
        private boolean canFail(Expression expression)
        {
            return mayFail(plannerContext, charVarcharCoercion, expression)
                    || preOrder(expression).anyMatch(node -> node instanceof Cast cast && !isSafeCast(cast));
        }

        private boolean isSafeCast(Cast cast)
        {
            Type source = cast.expression().type();
            Type target = cast.type();
            if (metadata.getCoercion(charVarcharCoercion, source, target).neverFails()) {
                return true;
            }
            if (target.equals(VARCHAR)) {
                return !isStructural(source) && !(source instanceof JsonType) && !(source instanceof VariantType);
            }
            return switch (source) {
                case TimeType sourceTime -> target instanceof TimeType targetTime && sourceTime.getPrecision() <= targetTime.getPrecision();
                case TimeWithTimeZoneType sourceTime -> target instanceof TimeWithTimeZoneType targetTime && sourceTime.getPrecision() <= targetTime.getPrecision();
                case TimestampType sourceTimestamp -> target instanceof TimestampType targetTimestamp && sourceTimestamp.getPrecision() <= targetTimestamp.getPrecision();
                case TimestampWithTimeZoneType sourceTimestamp -> target instanceof TimestampWithTimeZoneType targetTimestamp && sourceTimestamp.getPrecision() <= targetTimestamp.getPrecision();
                default -> false;
            };
        }

        // Decisions based on the connector

        /**
         * Tests whether the merge saves at least as many rows as the table with different filters has, because the fused
         * scan may read that table in full. The merge removes one scan of each other table.
         */
        private boolean savesMoreRows(BranchSet set)
        {
            int filteredScan = set.source().filteredScan();
            double savedRows = IntStream.range(0, set.tables().size())
                    .filter(scan -> scan != filteredScan)
                    .mapToDouble(scan -> estimateSavedRows(set, scan))
                    .sum();
            // An unknown row count is NaN, for which the comparison is false
            return statsProvider.getStats(set.branches().getFirst().source().scans().get(filteredScan)).getOutputRowCount() <= savedRows;
        }

        /**
         * Estimates the rows that a scan of a table with equal filters reads. The estimate is 0 when the number is unknown, which
         * includes a scan that skips partitions depending on the different filters. The estimate can be too high, because it does
         * not count the partitions that are skipped only by several tables or several clauses together.
         */
        private double estimateSavedRows(BranchSet set, int scan)
        {
            FusedScanTree source = set.source();
            List<EquiJoinClause> partitionClauses = partitionClauses(set, scan);
            if (partitionClauses.stream().anyMatch(source::dependsOnFilteredScan)) {
                return 0;
            }
            PlanNode filtered = createScan(set, scan);
            double rows = statsProvider.getStats(filtered).getOutputRowCount();
            for (EquiJoinClause clause : partitionClauses) {
                PlanNode other = createScan(set, source.column(clause.getRight()).scan());
                PlanNode join = createInnerJoin(filtered, other, ImmutableList.of(clause), ImmutableSet.of(), Optional.empty(), Optional.empty());
                rows = Math.min(rows, statsProvider.getStats(join).getOutputRowCount());
            }
            return Double.isNaN(rows) ? 0 : rows;
        }

        /**
         * Tests that no table loses the pruning of partitions. A table that is joined to the one with different filters
         * receives a dynamic filter from it in every branch. The fused plan has a single dynamic filter for all the branches, which
         * becomes a range when it has too many values, and then also selects the partitions between those of the branches.
         * The same can happen within the partitions or for a table without partitions, but that is not known here.
         */
        private boolean keepsPartitionPruning(BranchSet set)
        {
            FusedScanTree source = set.source();
            int filteredScan = source.filteredScan();
            PlanNode filtered = createScan(set, filteredScan);
            return IntStream.range(0, set.tables().size())
                    .filter(scan -> scan != filteredScan)
                    .mapToObj(scan -> partitionClauses(set, scan))
                    .flatMap(List::stream)
                    .filter(source::dependsOnFilteredScan)
                    .allMatch(clause -> source.column(clause.getRight()).scan() == filteredScan && hasFewValues(filtered, clause.getRight()));
        }

        private boolean hasFewValues(PlanNode node, Symbol symbol)
        {
            // An unknown number is NaN, for which the comparison is false
            return statsProvider.getStats(node).getSymbolStatistics(symbol).getDistinctValuesCount() <= MAX_PARTITION_FILTER_VALUES;
        }

        /**
         * Returns the clauses that join a partition column of a scan, which is on the left side of the clause.
         */
        private List<EquiJoinClause> partitionClauses(BranchSet set, int scan)
        {
            return set.source().clauses(scan, partitionColumns(set.tables().get(scan)));
        }

        private Set<ColumnHandle> partitionColumns(TableHandle table)
        {
            return partitionColumns.computeIfAbsent(table, _ -> metadata.getPartitionColumns(session, table));
        }

        private boolean connectorAcceptsAggregation(Branch branch)
        {
            if (!isAllowPushdownIntoConnectors(session)) {
                return false;
            }
            ScanTree source = branch.source();
            // Below joins, an aggregation reaches a table as a partial aggregation grouped by the join keys of the table
            Set<Symbol> joinKeys = source.shape().criteria()
                    .flatMap(clause -> Stream.of(clause.getLeft(), clause.getRight()))
                    .collect(toImmutableSet());
            return IntStream.range(0, source.scans().size())
                    .anyMatch(scan -> connectorAcceptsAggregation(source.scans().get(scan), source.predicates().get(scan), joinKeys));
        }

        /**
         * Tests whether the connector computes an aggregation of the scan with its filter, grouped by the join keys of the
         * scan. The connector can only do so when it enforces the whole filter.
         */
        private boolean connectorAcceptsAggregation(TableScanNode scan, Expression predicate, Set<Symbol> joinKeys)
        {
            ExtractionResult extraction = getExtractionResult(plannerContext, session, predicate);
            TupleDomain<Symbol> domain = extraction.tupleDomain();
            if (!extraction.remainingExpression().equals(TRUE)
                    || domain.isNone()
                    || !scan.getAssignments().keySet().containsAll(domain.getDomains().orElseThrow().keySet())) {
                return false;
            }
            TupleDomain<ColumnHandle> columnDomain = domain.transformKeys(scan.getAssignments()::get);
            List<ColumnHandle> grouping = scan.getAssignments().entrySet().stream()
                    .filter(entry -> joinKeys.contains(entry.getKey()))
                    .map(Entry::getValue)
                    .distinct()
                    .collect(toImmutableList());
            return acceptsAggregation.computeIfAbsent(new AggregationProbe(scan.getTable(), columnDomain, grouping), _ -> {
                TableHandle table = scan.getTable();
                if (!columnDomain.isAll()) {
                    Optional<ConstraintApplicationResult<TableHandle>> result = metadata.applyFilter(session, table, new Constraint(columnDomain));
                    if (result.isEmpty() || !result.get().getRemainingFilter().isAll()) {
                        return false;
                    }
                    table = result.get().getHandle();
                }
                AggregateFunction count = new AggregateFunction("count", BIGINT, ImmutableList.of(), ImmutableList.of(), false, Optional.empty());
                Map<String, ColumnHandle> assignments = scan.getAssignments().entrySet().stream()
                        .collect(toImmutableMap(entry -> entry.getKey().name(), Entry::getValue));
                return metadata.applyAggregation(session, table, ImmutableList.of(count), assignments, ImmutableList.of(grouping)).isPresent();
            });
        }

        private CatalogSchemaTableName tableName(TableHandle table)
        {
            return tableNames.computeIfAbsent(table, _ -> metadata.getTableName(session, table));
        }

        /**
         * Returns the handle that reads all the columns, when it is the same for all the scans. A connector may keep the
         * columns of the scan in the handle, so the handles of two scans of a table differ after column pruning.
         */
        private Optional<TableHandle> findCommonTableHandle(Set<TableHandle> handles, Map<ColumnHandle, Symbol> columns)
        {
            if (handles.size() == 1) {
                return Optional.of(getOnlyElement(handles));
            }
            TableHandle common = null;
            for (TableHandle handle : handles) {
                Optional<TableHandle> widened = widenedHandles.computeIfAbsent(new TableColumns(handle, columns.keySet()), _ -> widen(handle, columns));
                if (widened.isEmpty() || (common != null && !common.equals(widened.get()))) {
                    return Optional.empty();
                }
                common = widened.get();
            }
            return Optional.of(common);
        }

        private Optional<TableHandle> widen(TableHandle handle, Map<ColumnHandle, Symbol> columns)
        {
            columns.keySet().forEach(column -> columnOrder.putIfAbsent(column, columnOrder.size()));
            List<ColumnHandle> orderedColumns = columns.keySet().stream()
                    .sorted(comparing(columnOrder::get))
                    .collect(toImmutableList());
            List<ConnectorExpression> projections = orderedColumns.stream()
                    .map(columns::get)
                    .map(symbol -> new Variable(symbol.name(), symbol.type()))
                    .collect(toImmutableList());
            Map<String, ColumnHandle> assignments = orderedColumns.stream()
                    .collect(toImmutableMap(column -> columns.get(column).name(), identity()));
            Optional<ProjectionApplicationResult<TableHandle>> result = metadata.applyProjection(session, handle, projections, assignments);
            if (result.isEmpty()) {
                // Only used when the other handles become equal to this one, which means that it already has the columns
                return Optional.of(handle);
            }
            ProjectionApplicationResult<TableHandle> projection = result.orElseThrow();
            if (!returnsColumns(projection, orderedColumns)) {
                return Optional.empty();
            }
            return Optional.of(projection.getHandle());
        }

        private static boolean returnsColumns(ProjectionApplicationResult<TableHandle> result, List<ColumnHandle> columns)
        {
            Map<String, ColumnHandle> assignments = result.getAssignments().stream()
                    .collect(toImmutableMap(Assignment::getVariable, Assignment::getColumn));
            List<ConnectorExpression> projections = result.getProjections();
            if (projections.size() != columns.size()) {
                return false;
            }
            for (int i = 0; i < columns.size(); i++) {
                if (!(projections.get(i) instanceof Variable variable) || !columns.get(i).equals(assignments.get(variable.getName()))) {
                    return false;
                }
            }
            return true;
        }

        // Construction of the fused plan

        private AggregationNode createFusedAggregation(BranchSet set)
        {
            List<Branch> branches = set.branches();
            List<Expression> filters = set.source().conditions();
            Set<Expression> conditions = ImmutableSet.copyOf(filters);

            // A branch needs a mask only when the fused source has rows that do not belong to the branch
            Map<Expression, Symbol> conditionSymbols = ImmutableMap.of();
            if (conditions.size() > 1) {
                conditionSymbols = conditions.stream()
                        .filter(condition -> !condition.equals(TRUE))
                        .collect(toImmutableMap(identity(), symbolAllocator::newSymbol));
            }

            // Equal expressions of different branches share a symbol
            Map<Expression, Symbol> expressionSymbols = new LinkedHashMap<>();
            ImmutableMap.Builder<Symbol, Aggregation> aggregationsBuilder = ImmutableMap.builder();
            for (int i = 0; i < branches.size(); i++) {
                Map<Symbol, Expression> inputs = set.source().trees().get(i).outputs();
                Optional<Expression> condition = Optional.ofNullable(conditionSymbols.get(filters.get(i)))
                        .map(Symbol::toSymbolReference);
                SymbolMapper inputMapper = new SymbolMapper(symbol -> {
                    Expression input = inputs.get(symbol);
                    if (input == null) {
                        // bound within the argument of the aggregation, as a lambda argument or by a let expression
                        return symbol;
                    }
                    return symbolFor(guardFailure(condition, input), expressionSymbols);
                });
                for (Entry<Symbol, Aggregation> entry : branches.get(i).aggregation().getAggregations().entrySet()) {
                    Aggregation aggregation = entry.getValue();
                    Optional<Expression> mask = aggregation.getMask()
                            .map(inputs::get)
                            .map(existingMask -> restrictMask(condition, existingMask))
                            .or(() -> condition);
                    aggregationsBuilder.put(entry.getKey(), new Aggregation(
                            aggregation.getResolvedFunction(),
                            aggregation.getArguments().stream()
                                    .map(inputMapper::map)
                                    .collect(toImmutableList()),
                            aggregation.isDistinct(),
                            Optional.empty(),
                            Optional.empty(),
                            mask.map(expression -> symbolFor(expression, expressionSymbols))));
                }
            }
            Map<Symbol, Aggregation> aggregations = aggregationsBuilder.buildOrThrow();

            // The conditions are computed directly above the scan with different filters. Without joins, the expressions that do not
            // use a condition are computed in the same projection. All the others are computed in a second projection, which is
            // above the joins.
            boolean hasJoins = set.source().shape() instanceof Join;
            Set<Symbol> conditionOutputs = ImmutableSet.copyOf(conditionSymbols.values());
            ImmutableMap.Builder<Symbol, Expression> lowerExpressions = ImmutableMap.builder();
            conditionSymbols.forEach((condition, symbol) -> lowerExpressions.put(symbol, condition));
            ImmutableMap.Builder<Symbol, Expression> upperExpressions = ImmutableMap.builder();
            expressionSymbols.forEach((expression, symbol) -> {
                if (hasJoins || extractUnique(expression).stream().anyMatch(conditionOutputs::contains)) {
                    upperExpressions.put(symbol, expression);
                }
                else {
                    lowerExpressions.put(symbol, expression);
                }
            });

            Set<Symbol> aggregationInputs = aggregations.values().stream()
                    .flatMap(aggregation -> extractUnique(aggregation).stream())
                    .collect(toImmutableSet());
            Assignments upperAssignments = createAssignments(aggregationInputs, upperExpressions.buildOrThrow());
            PlanNode source = createSource(set, set.source().shape(), extractUnique(upperAssignments.expressions()), lowerExpressions.buildOrThrow());
            if (!upperAssignments.isIdentity()) {
                source = new ProjectNode(idAllocator.getNextId(), source, upperAssignments);
            }

            return singleAggregation(idAllocator.getNextId(), source, aggregations, globalAggregation());
        }

        /**
         * @param expressions expressions that are computed above the scan with different filters
         */
        private PlanNode createSource(BranchSet set, Shape shape, Set<Symbol> outputs, Map<Symbol, Expression> expressions)
        {
            return switch (shape) {
                case Scan(int position) -> {
                    Map<Symbol, Expression> scanExpressions = position == set.source().filteredScan() ? expressions : ImmutableMap.of();
                    Set<Symbol> scanOutputs = Sets.union(ImmutableSet.copyOf(set.source().columns(position).values()), scanExpressions.keySet());
                    PlanNode scan = createScan(set, position);
                    Assignments assignments = createAssignments(Sets.intersection(outputs, scanOutputs), scanExpressions);
                    if (assignments.isIdentity()) {
                        yield scan;
                    }
                    yield new ProjectNode(idAllocator.getNextId(), scan, assignments);
                }
                case Join(Shape leftShape, Shape rightShape, Set<EquiJoinClause> clauses) -> {
                    Set<Symbol> inputs = ImmutableSet.<Symbol>builder()
                            .addAll(outputs)
                            .addAll(clauses.stream().map(EquiJoinClause::getLeft).iterator())
                            .addAll(clauses.stream().map(EquiJoinClause::getRight).iterator())
                            .build();
                    PlanNode left = createSource(set, leftShape, inputs, expressions);
                    PlanNode right = createSource(set, rightShape, inputs, expressions);
                    yield createInnerJoin(left, right, ImmutableList.copyOf(clauses), outputs, Optional.empty(), Optional.empty());
                }
            };
        }

        private PlanNode createScan(BranchSet set, int scan)
        {
            ImmutableBiMap<ColumnHandle, Symbol> columns = set.source().columns(scan);
            PlanNode source = new TableScanNode(
                    idAllocator.getNextId(),
                    set.tables().get(scan),
                    ImmutableList.copyOf(columns.values()),
                    columns.inverse(),
                    TupleDomain.all(),
                    Optional.empty(),
                    false,
                    Optional.empty());
            Expression predicate = set.source().filters().get(scan).combined();
            if (!predicate.equals(TRUE)) {
                source = new FilterNode(idAllocator.getNextId(), source, predicate);
            }
            return source;
        }

        private Symbol symbolFor(Expression expression, Map<Expression, Symbol> expressionSymbols)
        {
            if (expression instanceof Reference) {
                return Symbol.from(expression);
            }
            return expressionSymbols.computeIfAbsent(expression, symbolAllocator::newSymbol);
        }

        private Expression guardFailure(Optional<Expression> condition, Expression expression)
        {
            // The fused source has rows that the branch never evaluated the expression for
            if (condition.isPresent() && canFail(expression)) {
                return ifExpression(condition.get(), expression);
            }
            return expression;
        }

        private Expression restrictMask(Optional<Expression> condition, Expression mask)
        {
            if (condition.isEmpty()) {
                return mask;
            }
            if (canFail(mask)) {
                // AND would evaluate the mask for a condition that is NULL
                return ifExpression(condition.get(), mask);
            }
            return and(condition.get(), mask);
        }

        private static Assignments createAssignments(Set<Symbol> outputs, Map<Symbol, Expression> expressions)
        {
            Assignments.Builder assignments = Assignments.builder();
            outputs.forEach(symbol -> assignments.put(symbol, expressions.getOrDefault(symbol, symbol.toSymbolReference())));
            return assignments.build();
        }

        private PlanNode createFusedPlan(BranchSet set)
        {
            List<Branch> branches = set.branches();
            PlanNode node = createFusedAggregation(set);

            // Restore the projections above the aggregations of the individual branches
            int projectionCount = branches.stream()
                    .mapToInt(branch -> branch.projections().size())
                    .max().orElseThrow();
            for (int i = 0; i < projectionCount; i++) {
                Assignments.Builder assignments = Assignments.builder();
                for (Branch branch : branches) {
                    if (i < branch.projections().size()) {
                        assignments.putAll(branch.projections().get(i));
                    }
                    else if (branch.projections().isEmpty()) {
                        assignments.putIdentities(branch.aggregation().getOutputSymbols());
                    }
                    else {
                        assignments.putIdentities(branch.projections().getLast().outputs());
                    }
                }
                node = new ProjectNode(idAllocator.getNextId(), node, assignments.build());
            }
            return node;
        }

        /**
         * Rebuilds the tree of cross joins, without the leaves that have no replacement.
         */
        private Optional<PlanNode> replaceLeaves(PlanNode node, Map<PlanNodeId, PlanNode> replacements, Set<Symbol> requiredOutputs)
        {
            Optional<JoinNode> crossJoin = matchCrossJoin(node);
            if (crossJoin.isEmpty()) {
                return Optional.ofNullable(replacements.get(node.getId()));
            }
            JoinNode join = crossJoin.get();
            Optional<PlanNode> left = replaceLeaves(join.getLeft(), replacements, requiredOutputs);
            Optional<PlanNode> right = replaceLeaves(join.getRight(), replacements, requiredOutputs);
            if (left.isEmpty() || right.isEmpty()) {
                return left.or(() -> right);
            }
            return Optional.of(createInnerJoin(left.get(), right.get(), ImmutableList.of(), requiredOutputs, join.getDistributionType(), join.isSpillable()));
        }

        private JoinNode createInnerJoin(
                PlanNode left,
                PlanNode right,
                List<EquiJoinClause> criteria,
                Set<Symbol> outputs,
                Optional<DistributionType> distributionType,
                Optional<Boolean> spillable)
        {
            return new JoinNode(
                    idAllocator.getNextId(),
                    INNER,
                    left,
                    right,
                    criteria,
                    left.getOutputSymbols().stream().filter(outputs::contains).collect(toImmutableList()),
                    right.getOutputSymbols().stream().filter(outputs::contains).collect(toImmutableList()),
                    false,
                    Optional.empty(),
                    distributionType,
                    spillable,
                    ImmutableMap.of(),
                    Optional.empty());
        }
    }

    /**
     * An input of the cross join that computes a global aggregation.
     *
     * @param projections projections above the aggregation, bottom first
     */
    private record Branch(PlanNodeId id, List<Assignments> projections, AggregationNode aggregation, ScanTree source)
    {
        private Branch
        {
            requireNonNull(id, "id is null");
            projections = ImmutableList.copyOf(projections);
            requireNonNull(aggregation, "aggregation is null");
            requireNonNull(source, "source is null");
        }
    }

    /**
     * Branches that are computed from the same scans.
     *
     * @param tables the table of each scan
     */
    private record BranchSet(List<Branch> branches, FusedScanTree source, List<TableHandle> tables)
    {
        private BranchSet
        {
            branches = ImmutableList.copyOf(branches);
            requireNonNull(source, "source is null");
            tables = ImmutableList.copyOf(tables);
        }

        public static BranchSet create(Branch branch)
        {
            return new BranchSet(
                    ImmutableList.of(branch),
                    FusedScanTree.create(ImmutableList.of(branch.source())).orElseThrow(),
                    branch.source().scans().stream()
                            .map(TableScanNode::getTable)
                            .collect(toImmutableList()));
        }
    }

    private record TableColumns(TableHandle table, Set<ColumnHandle> columns)
    {
        private TableColumns
        {
            requireNonNull(table, "table is null");
            columns = ImmutableSet.copyOf(columns);
        }
    }

    private record AggregationProbe(TableHandle table, TupleDomain<ColumnHandle> domain, List<ColumnHandle> grouping)
    {
        private AggregationProbe
        {
            requireNonNull(table, "table is null");
            requireNonNull(domain, "domain is null");
            grouping = ImmutableList.copyOf(grouping);
        }
    }
}
