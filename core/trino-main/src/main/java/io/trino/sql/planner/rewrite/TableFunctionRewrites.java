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
package io.trino.sql.planner.rewrite;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Streams;
import io.trino.Session;
import io.trino.metadata.Metadata;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.TableHandle;
import io.trino.operator.table.ExcludeColumnsFunction.ExcludeColumnsFunctionHandle;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.TableFunctionApplicationResult;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.type.Type;
import io.trino.sql.ir.Coalesce;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Logical;
import io.trino.sql.planner.OrderingScheme;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.DataOrganizationSpecification;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinType;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.TableFunctionNode;
import io.trino.sql.planner.plan.TableFunctionNode.PassThroughSpecification;
import io.trino.sql.planner.plan.TableFunctionNode.TableArgumentProperties;
import io.trino.sql.planner.plan.TableFunctionProcessorNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.WindowNode;
import io.trino.sql.planner.plan.WindowNode.Frame;

import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.spi.connector.SortOrder.ASC_NULLS_LAST;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN;
import static io.trino.sql.ir.ComparisonOperator.IDENTICAL;
import static io.trino.sql.ir.IrExpressions.comparison;
import static io.trino.sql.ir.IrExpressions.ifExpression;
import static io.trino.sql.ir.Logical.Operator.AND;
import static io.trino.sql.ir.Logical.Operator.OR;
import static io.trino.sql.planner.plan.FrameBoundType.UNBOUNDED_FOLLOWING;
import static io.trino.sql.planner.plan.FrameBoundType.UNBOUNDED_PRECEDING;
import static io.trino.sql.planner.plan.FrameExclusion.NO_OTHERS;
import static io.trino.sql.planner.plan.JoinType.FULL;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.JoinType.LEFT;
import static io.trino.sql.planner.plan.JoinType.RIGHT;
import static io.trino.sql.planner.plan.WindowFrameType.ROWS;
import static java.util.Objects.requireNonNull;
import static java.util.function.Function.identity;

/**
 * Replaces table functions with the operators that run them.
 */
public final class TableFunctionRewrites
{
    private static final Frame FULL_FRAME = new Frame(
            ROWS,
            UNBOUNDED_PRECEDING,
            Optional.empty(),
            Optional.empty(),
            UNBOUNDED_FOLLOWING,
            Optional.empty(),
            Optional.empty(),
            NO_OTHERS);

    private static final DataOrganizationSpecification UNORDERED_SINGLE_PARTITION = new DataOrganizationSpecification(ImmutableList.of(), Optional.empty());

    private TableFunctionRewrites() {}

    /**
     * Prepares cartesian product of partitions
     * from all inputs of table function.
     * <p>
     * It rewrites TableFunctionNode with potentially many sources
     * into a TableFunctionProcessorNode. The new node has one
     * source being a combination of the original sources.
     * <p>
     * The original sources are combined with joins. The join
     * conditions depend on the prune when empty property, and on
     * the co-partitioning of sources.
     * <p>
     * The resulting source should be partitioned and ordered
     * according to combined schemas from the component sources.
     * <p>
     * Example transformation for two sources, both with set semantics
     * and KEEP WHEN EMPTY property:
     * <pre>{@code
     * - TableFunction foo
     *      - source T1(a1, b1) PARTITION BY a1 ORDER BY b1
     *      - source T2(a2, b2) PARTITION BY a2
     * }</pre>
     * Is transformed into:
     * <pre>{@code
     * - TableFunctionProcessor foo
     *      PARTITION BY (a1, a2), ORDER BY combined_row_number
     *      - Project
     *          marker_1 <= IF(table1_row_number = combined_row_number, table1_row_number, CAST(null AS bigint))
     *          marker_2 <= IF(table2_row_number = combined_row_number, table2_row_number, CAST(null AS bigint))
     *          - Project
     *              combined_row_number <= IF(COALESCE(table1_row_number, BIGINT '-1') > COALESCE(table2_row_number, BIGINT '-1'), table1_row_number, table2_row_number)
     *              combined_partition_size <= IF(COALESCE(table1_partition_size, BIGINT '-1') > COALESCE(table2_partition_size, BIGINT '-1'), table1_partition_size, table2_partition_size)
     *              - FULL Join
     *                  [table1_row_number = table2_row_number OR
     *                   table1_row_number > table2_partition_size AND table2_row_number = BIGINT '1' OR
     *                   table2_row_number > table1_partition_size AND table1_row_number = BIGINT '1']
     *                  - Window [PARTITION BY a1 ORDER BY b1]
     *                      table1_row_number <= row_number()
     *                      table1_partition_size <= count()
     *                          - source T1(a1, b1)
     *                  - Window [PARTITION BY a2]
     *                      table2_row_number <= row_number()
     *                      table2_partition_size <= count()
     *                          - source T2(a2, b2)
     * }</pre>
     */
    public static Optional<PlanNode> implement(TableFunctionNode node, Metadata metadata, Session session, SymbolAllocator symbolAllocator, PlanNodeIdAllocator idAllocator)
    {
        if (node.getSources().isEmpty()) {
            return Optional.of(new TableFunctionProcessorNode(
                    node.getId(),
                    node.getName(),
                    node.getProperOutputs(),
                    Optional.empty(),
                    false,
                    ImmutableList.of(),
                    ImmutableList.of(),
                    Optional.empty(),
                    Optional.empty(),
                    ImmutableSet.of(),
                    0,
                    node.getHandle()));
        }

        if (node.getSources().size() == 1) {
            // Single source does not require pre-processing.
            // If the source has row semantics, its specification is empty.
            // If the source has set semantics, its specification is present, even if there is no partitioning or ordering specified.
            // This property can be used later to choose optimal distribution.
            TableArgumentProperties sourceProperties = getOnlyElement(node.getTableArgumentProperties());
            return Optional.of(new TableFunctionProcessorNode(
                    node.getId(),
                    node.getName(),
                    node.getProperOutputs(),
                    Optional.of(getOnlyElement(node.getSources())),
                    sourceProperties.pruneWhenEmpty(),
                    ImmutableList.of(sourceProperties.passThroughSpecification()),
                    ImmutableList.of(sourceProperties.requiredColumns()),
                    Optional.empty(),
                    sourceProperties.specification(),
                    ImmutableSet.of(),
                    0,
                    node.getHandle()));
        }
        Map<String, SourceWithProperties> sources = mapSourcesByName(node.getSources(), node.getTableArgumentProperties());
        ImmutableList.Builder<NodeWithSymbols> intermediateResultsBuilder = ImmutableList.builder();
        ResolvedFunction rowNumberFunction = metadata.resolveBuiltinFunction(getCharVarcharCoercion(session), "row_number", ImmutableList.of());
        ResolvedFunction countFunction = metadata.resolveBuiltinFunction(getCharVarcharCoercion(session), "count", ImmutableList.of());

        // handle co-partitioned sources
        for (List<String> copartitioningList : node.getCopartitioningLists()) {
            List<SourceWithProperties> sourceList = copartitioningList.stream()
                    .map(sources::get)
                    .collect(toImmutableList());
            intermediateResultsBuilder.add(copartition(sourceList, rowNumberFunction, countFunction, metadata, session, symbolAllocator, idAllocator));
        }

        // prepare non-co-partitioned sources
        Set<String> copartitionedSources = node.getCopartitioningLists().stream()
                .flatMap(Collection::stream)
                .collect(toImmutableSet());
        sources.entrySet().stream()
                .filter(entry -> !copartitionedSources.contains(entry.getKey()))
                .map(entry -> planWindowFunctionsForSource(entry.getValue().source(), entry.getValue().properties(), rowNumberFunction, countFunction, symbolAllocator, idAllocator))
                .forEach(intermediateResultsBuilder::add);

        NodeWithSymbols finalResultSource;

        List<NodeWithSymbols> intermediateResultSources = intermediateResultsBuilder.build();
        if (intermediateResultSources.size() == 1) {
            finalResultSource = getOnlyElement(intermediateResultSources);
        }
        else {
            NodeWithSymbols first = intermediateResultSources.get(0);
            NodeWithSymbols second = intermediateResultSources.get(1);
            JoinedNodes joined = join(first, second, metadata, session, idAllocator);

            for (int i = 2; i < intermediateResultSources.size(); i++) {
                NodeWithSymbols joinedWithSymbols = appendHelperSymbolsForJoinedNodes(joined, metadata, session, symbolAllocator, idAllocator);
                joined = join(joinedWithSymbols, intermediateResultSources.get(i), metadata, session, idAllocator);
            }

            finalResultSource = appendHelperSymbolsForJoinedNodes(joined, metadata, session, symbolAllocator, idAllocator);
        }

        // For each source, all source's output symbols are mapped to the source's row number symbol.
        // The row number symbol will be later converted to a marker of "real" input rows vs "filler" input rows of the source.
        // The "filler" input rows are the rows appended while joining partitions of different lengths,
        // to fill the smaller partition up to the bigger partition's size. They are a side effect of the algorithm,
        // and should not be processed by the table function.
        Map<Symbol, Symbol> rowNumberSymbols = finalResultSource.rowNumberSymbolsMapping();

        // The max row number symbol from all joined partitions.
        Symbol finalRowNumberSymbol = finalResultSource.rowNumber();
        // Combined partitioning lists from all sources.
        List<Symbol> finalPartitionBy = finalResultSource.partitionBy();

        NodeWithMarkers marked = appendMarkerSymbols(finalResultSource.node(), ImmutableSet.copyOf(rowNumberSymbols.values()), finalRowNumberSymbol, metadata, session, symbolAllocator, idAllocator);

        // Remap the symbol mapping: replace the row number symbol with the corresponding marker symbol.
        // In the new map, every source symbol is associated with the corresponding marker symbol.
        // Null value of the marker indicates that the source value should be ignored by the table function.
        Map<Symbol, Symbol> markerSymbols = rowNumberSymbols.entrySet().stream()
                .collect(toImmutableMap(Map.Entry::getKey, entry -> marked.symbolToMarker().get(entry.getValue())));

        // Use the final row number symbol for ordering the combined sources.
        // It runs along each partition in the cartesian product, numbering the partition's rows according to the expected ordering / orderings.
        // note: ordering is necessary even if all the source tables are not ordered. Thanks to the ordering, the original rows
        // of each input table come before the "filler" rows.
        Optional<OrderingScheme> finalOrderBy = Optional.of(new OrderingScheme(ImmutableList.of(finalRowNumberSymbol), ImmutableMap.of(finalRowNumberSymbol, ASC_NULLS_LAST)));

        // derive the prune when empty property
        boolean pruneWhenEmpty = node.getTableArgumentProperties().stream().anyMatch(TableArgumentProperties::pruneWhenEmpty);

        // Combine the pass through specifications from all sources
        List<PassThroughSpecification> passThroughSpecifications = node.getTableArgumentProperties().stream()
                .map(TableArgumentProperties::passThroughSpecification)
                .collect(toImmutableList());

        // Combine the required symbols from all sources
        List<List<Symbol>> requiredSymbols = node.getTableArgumentProperties().stream()
                .map(TableArgumentProperties::requiredColumns)
                .collect(toImmutableList());

        return Optional.of(new TableFunctionProcessorNode(
                node.getId(),
                node.getName(),
                node.getProperOutputs(),
                Optional.of(marked.node()),
                pruneWhenEmpty,
                passThroughSpecifications,
                requiredSymbols,
                Optional.of(markerSymbols),
                Optional.of(new DataOrganizationSpecification(finalPartitionBy, finalOrderBy)),
                ImmutableSet.of(),
                0,
                node.getHandle()));
    }

    /**
     * Replaces the function that excludes columns with a projection.
     */
    public static Optional<PlanNode> excludeColumns(TableFunctionProcessorNode node)
    {
        if (!(node.getHandle().functionHandle() instanceof ExcludeColumnsFunctionHandle)) {
            return Optional.empty();
        }

        List<Symbol> inputSymbols = getOnlyElement(node.getRequiredSymbols());
        List<Symbol> outputSymbols = node.getOutputSymbols();

        checkState(inputSymbols.size() == outputSymbols.size(), "inputSymbols size differs from outputSymbols size");
        Assignments.Builder assignments = Assignments.builder();
        for (int i = 0; i < outputSymbols.size(); i++) {
            assignments.put(outputSymbols.get(i), inputSymbols.get(i).toSymbolReference());
        }

        return Optional.of(new ProjectNode(
                node.getId(),
                node.getSource().orElseThrow(),
                assignments.build()));
    }

    /**
     * Replaces a function without inputs with a table scan, when the connector can compute it as one.
     */
    public static Optional<PlanNode> pushIntoTableScan(TableFunctionProcessorNode node, Metadata metadata, Session session)
    {
        Optional<TableFunctionApplicationResult<TableHandle>> result = metadata.applyTableFunction(session, node.getHandle());

        if (result.isEmpty()) {
            return Optional.empty();
        }

        List<ColumnHandle> columnHandles = result.get().getColumnHandles();
        checkState(node.getOutputSymbols().size() == columnHandles.size(), "returned table does not match the node's output");
        ImmutableMap.Builder<Symbol, ColumnHandle> assignments = ImmutableMap.builder();
        for (int i = 0; i < columnHandles.size(); i++) {
            assignments.put(node.getOutputSymbols().get(i), columnHandles.get(i));
        }

        return Optional.of(new TableScanNode(
                node.getId(),
                result.get().getTableHandle(),
                node.getOutputSymbols(),
                assignments.buildOrThrow(),
                TupleDomain.all(),
                Optional.empty(),
                false,
                Optional.empty()));
    }

    private static Map<String, SourceWithProperties> mapSourcesByName(List<PlanNode> sources, List<TableArgumentProperties> properties)
    {
        return Streams.zip(sources.stream(), properties.stream(), SourceWithProperties::new)
                .collect(toImmutableMap(entry -> entry.properties().argumentName(), identity()));
    }

    private static NodeWithSymbols planWindowFunctionsForSource(
            PlanNode source,
            TableArgumentProperties argumentProperties,
            ResolvedFunction rowNumberFunction,
            ResolvedFunction countFunction,
            SymbolAllocator symbolAllocator,
            PlanNodeIdAllocator idAllocator)
    {
        String argumentName = argumentProperties.argumentName();

        Symbol rowNumber = symbolAllocator.newSymbol(argumentName + "_row_number", BIGINT);
        Map<Symbol, Symbol> rowNumberSymbolMapping = source.getOutputSymbols().stream()
                .collect(toImmutableMap(identity(), _ -> rowNumber));

        Symbol partitionSize = symbolAllocator.newSymbol(argumentName + "_partition_size", BIGINT);

        // If the source has set semantics, its specification is present, even if there is no partitioning or ordering specified.
        // If the source has row semantics, its specification is empty. Currently, such source is processed
        // as if it was a single partition. Alternatively, it could be split into smaller partitions of arbitrary size.
        DataOrganizationSpecification specification = argumentProperties.specification().orElse(UNORDERED_SINGLE_PARTITION);

        PlanNode window = new WindowNode(
                idAllocator.getNextId(),
                source,
                specification,
                ImmutableMap.of(
                        rowNumber, new WindowNode.Function(rowNumberFunction, ImmutableList.of(), Optional.empty(), FULL_FRAME, false, false),
                        partitionSize, new WindowNode.Function(countFunction, ImmutableList.of(), Optional.empty(), FULL_FRAME, false, false)),
                ImmutableSet.of(),
                0);

        return new NodeWithSymbols(window, rowNumber, partitionSize, specification.partitionBy(), argumentProperties.pruneWhenEmpty(), rowNumberSymbolMapping);
    }

    private static NodeWithSymbols copartition(
            List<SourceWithProperties> sourceList,
            ResolvedFunction rowNumberFunction,
            ResolvedFunction countFunction,
            Metadata metadata,
            Session session,
            SymbolAllocator symbolAllocator,
            PlanNodeIdAllocator idAllocator)
    {
        checkArgument(sourceList.size() >= 2, "co-partitioning list should contain at least two tables");

        // Reorder the co-partitioned sources to process the sources with prune when empty property first.
        // It allows to use inner or side joins instead of outer joins.
        sourceList = sourceList.stream()
                .sorted(Comparator.comparingInt(source -> source.properties().pruneWhenEmpty() ? -1 : 1))
                .collect(toImmutableList());

        NodeWithSymbols first = planWindowFunctionsForSource(sourceList.get(0).source(), sourceList.get(0).properties(), rowNumberFunction, countFunction, symbolAllocator, idAllocator);
        NodeWithSymbols second = planWindowFunctionsForSource(sourceList.get(1).source(), sourceList.get(1).properties(), rowNumberFunction, countFunction, symbolAllocator, idAllocator);
        JoinedNodes copartitioned = copartition(first, second, metadata, session, idAllocator);

        for (int i = 2; i < sourceList.size(); i++) {
            NodeWithSymbols copartitionedWithSymbols = appendHelperSymbolsForCopartitionedNodes(copartitioned, metadata, session, symbolAllocator, idAllocator);
            NodeWithSymbols next = planWindowFunctionsForSource(sourceList.get(i).source(), sourceList.get(i).properties(), rowNumberFunction, countFunction, symbolAllocator, idAllocator);
            copartitioned = copartition(copartitionedWithSymbols, next, metadata, session, idAllocator);
        }

        return appendHelperSymbolsForCopartitionedNodes(copartitioned, metadata, session, symbolAllocator, idAllocator);
    }

    private static JoinedNodes copartition(NodeWithSymbols left, NodeWithSymbols right, Metadata metadata, Session session, PlanNodeIdAllocator idAllocator)
    {
        checkArgument(left.partitionBy().size() == right.partitionBy().size(), "co-partitioning lists do not match");

        // In StatementAnalyzer we require that co-partitioned tables have non-empty partitioning column lists.
        // Co-partitioning tables with empty partition by would be ineffective.
        checkState(!left.partitionBy().isEmpty(), "co-partitioned tables must have partitioning columns");

        Expression leftRowNumber = left.rowNumber().toSymbolReference();
        Expression leftPartitionSize = left.partitionSize().toSymbolReference();
        List<Expression> leftPartitionBy = left.partitionBy().stream()
                .map(Symbol::toSymbolReference)
                .collect(toImmutableList());
        Expression rightRowNumber = right.rowNumber().toSymbolReference();
        Expression rightPartitionSize = right.partitionSize().toSymbolReference();
        List<Expression> rightPartitionBy = right.partitionBy().stream()
                .map(Symbol::toSymbolReference)
                .collect(toImmutableList());

        List<Expression> copartitionConjuncts = Streams.zip(
                        leftPartitionBy.stream(),
                        rightPartitionBy.stream(),
                        (leftColumn, rightColumn) -> comparison(metadata, getCharVarcharCoercion(session), IDENTICAL, leftColumn, rightColumn))
                .collect(toImmutableList());

        // Align matching partitions (co-partitions) from left and right source, according to row number.
        // Matching partitions are identified by their corresponding partitioning columns being NOT DISTINCT from each other.
        // If one or both sources are ordered, the row number reflects the ordering.
        // The second and third disjunct in the join condition account for the situation when partitions have different sizes.
        // It preserves the outstanding rows from the bigger partition, matching them to the first row from the smaller partition.
        //
        // (P1_1 IS NOT DISTINCT FROM P2_1) AND (P1_2 IS NOT DISTINCT FROM P2_2) AND ...
        // AND (
        //      R1 = R2
        //      OR
        //      (R1 > S2 AND R2 = 1)
        //      OR
        //      (R2 > S1 AND R1 = 1))
        Expression joinCondition = new Logical(
                AND,
                ImmutableList.<Expression>builder()
                        .addAll(copartitionConjuncts)
                        .add(new Logical(OR, ImmutableList.of(
                                comparison(metadata, getCharVarcharCoercion(session), EQUAL, leftRowNumber, rightRowNumber),
                                new Logical(AND, ImmutableList.of(
                                        comparison(metadata, getCharVarcharCoercion(session), GREATER_THAN, leftRowNumber, rightPartitionSize),
                                        comparison(metadata, getCharVarcharCoercion(session), EQUAL, rightRowNumber, new Constant(BIGINT, 1L)))),
                                new Logical(AND, ImmutableList.of(
                                        comparison(metadata, getCharVarcharCoercion(session), GREATER_THAN, rightRowNumber, leftPartitionSize),
                                        comparison(metadata, getCharVarcharCoercion(session), EQUAL, leftRowNumber, new Constant(BIGINT, 1L)))))))
                        .build());

        // The join type depends on the prune when empty property of the sources.
        // If a source is prune when empty, we should not process any co-partition which is not present in this source,
        // so effectively the other source becomes inner side of the join.
        //
        // example:
        // table T1 partition by P1              table T2 partition by P2
        //   P1     C1                             P2     C2
        //  ----------                            ----------
        //   1     'a'                             2     'c'
        //   2     'b'                             3     'd'
        //
        // co-partitioning results:
        // 1) T1 is prune when empty: do LEFT JOIN to drop co-partition '3'
        //   P1     C1     P2     C2
        //  ------------------------
        //   1      'a'    null   null
        //   2      'b'    2      'c'
        //
        // 2) T2 is prune when empty: do RIGHT JOIN to drop co-partition '1'
        //   P1     C1     P2     C2
        //  ------------------------
        //   2      'b'     2     'c'
        //   null   null    3     'd'
        //
        // 3) T1 and T2 are both prune when empty: do INNER JOIN to drop co-partitions '1' and '3'
        //   P1     C1     P2     C2
        //  ------------------------
        //   2      'b'    2      'c'
        //
        // 4) neither table is prune when empty: do FULL JOIN to preserve all co-partitions
        //   P1     C1     P2     C2
        //  ------------------------
        //   1      'a'    null   null
        //   2      'b'    2      'c'
        //   null   null   3      'd'
        JoinType joinType;
        if (left.pruneWhenEmpty() && right.pruneWhenEmpty()) {
            joinType = INNER;
        }
        else if (left.pruneWhenEmpty()) {
            joinType = LEFT;
        }
        else if (right.pruneWhenEmpty()) {
            joinType = RIGHT;
        }
        else {
            joinType = FULL;
        }

        return new JoinedNodes(
                new JoinNode(
                        idAllocator.getNextId(),
                        joinType,
                        left.node(),
                        right.node(),
                        ImmutableList.of(),
                        left.node().getOutputSymbols(),
                        right.node().getOutputSymbols(),
                        false,
                        Optional.of(joinCondition),
                        Optional.empty(),
                        Optional.empty(),
                        ImmutableMap.of(),
                        Optional.empty()),
                left.rowNumber(),
                left.partitionSize(),
                left.partitionBy(),
                left.pruneWhenEmpty(),
                left.rowNumberSymbolsMapping(),
                right.rowNumber(),
                right.partitionSize(),
                right.partitionBy(),
                right.pruneWhenEmpty(),
                right.rowNumberSymbolsMapping());
    }

    private static NodeWithSymbols appendHelperSymbolsForCopartitionedNodes(
            JoinedNodes copartitionedNodes,
            Metadata metadata,
            Session session,
            SymbolAllocator symbolAllocator,
            PlanNodeIdAllocator idAllocator)
    {
        checkArgument(copartitionedNodes.leftPartitionBy().size() == copartitionedNodes.rightPartitionBy().size(), "co-partitioning lists do not match");

        Expression leftRowNumber = copartitionedNodes.leftRowNumber().toSymbolReference();
        Expression leftPartitionSize = copartitionedNodes.leftPartitionSize().toSymbolReference();
        Expression rightRowNumber = copartitionedNodes.rightRowNumber().toSymbolReference();
        Expression rightPartitionSize = copartitionedNodes.rightPartitionSize().toSymbolReference();

        // Derive row number for joined partitions: this is the bigger partition's row number. One of the combined values might be null as a result of outer join.
        Symbol joinedRowNumber = symbolAllocator.newSymbol("combined_row_number", BIGINT);
        Expression rowNumberExpression = ifExpression(
                comparison(
                        metadata,
                        getCharVarcharCoercion(session),
                        GREATER_THAN,
                        new Coalesce(leftRowNumber, new Constant(BIGINT, -1L)),
                        new Coalesce(rightRowNumber, new Constant(BIGINT, -1L))),
                leftRowNumber,
                rightRowNumber);

        // Derive partition size for joined partitions: this is the bigger partition's size. One of the combined values might be null as a result of outer join.
        Symbol joinedPartitionSize = symbolAllocator.newSymbol("combined_partition_size", BIGINT);
        Expression partitionSizeExpression = ifExpression(
                comparison(
                        metadata,
                        getCharVarcharCoercion(session),
                        GREATER_THAN,
                        new Coalesce(leftPartitionSize, new Constant(BIGINT, -1L)),
                        new Coalesce(rightPartitionSize, new Constant(BIGINT, -1L))),
                leftPartitionSize,
                rightPartitionSize);

        // Derive partitioning columns for joined partitions.
        // Either the combined partitioning columns are pairwise NOT DISTINCT (this is the co-partitioning rule),
        // or one of them is null as a result of outer join.
        ImmutableList.Builder<Symbol> joinedPartitionBy = ImmutableList.builder();
        Assignments.Builder joinedPartitionByAssignments = Assignments.builder();
        for (int i = 0; i < copartitionedNodes.leftPartitionBy().size(); i++) {
            Symbol leftColumn = copartitionedNodes.leftPartitionBy().get(i);
            Symbol rightColumn = copartitionedNodes.rightPartitionBy().get(i);
            Type type = leftColumn.type();

            Symbol joinedColumn = symbolAllocator.newSymbol("combined_partition_column", type);
            joinedPartitionByAssignments.put(joinedColumn, new Coalesce(leftColumn.toSymbolReference(), rightColumn.toSymbolReference()));
            joinedPartitionBy.add(joinedColumn);
        }

        PlanNode project = new ProjectNode(
                idAllocator.getNextId(),
                copartitionedNodes.joinedNode(),
                Assignments.builder()
                        .putIdentities(copartitionedNodes.joinedNode().getOutputSymbols())
                        .put(joinedRowNumber, rowNumberExpression)
                        .put(joinedPartitionSize, partitionSizeExpression)
                        .putAll(joinedPartitionByAssignments.build())
                        .build());

        boolean joinedPruneWhenEmpty = copartitionedNodes.leftPruneWhenEmpty() || copartitionedNodes.rightPruneWhenEmpty();

        Map<Symbol, Symbol> joinedRowNumberSymbolsMapping = ImmutableMap.<Symbol, Symbol>builder()
                .putAll(copartitionedNodes.leftRowNumberSymbolsMapping())
                .putAll(copartitionedNodes.rightRowNumberSymbolsMapping())
                .buildOrThrow();

        return new NodeWithSymbols(project, joinedRowNumber, joinedPartitionSize, joinedPartitionBy.build(), joinedPruneWhenEmpty, joinedRowNumberSymbolsMapping);
    }

    private static JoinedNodes join(NodeWithSymbols left, NodeWithSymbols right, Metadata metadata, Session session, PlanNodeIdAllocator idAllocator)
    {
        Expression leftRowNumber = left.rowNumber().toSymbolReference();
        Expression leftPartitionSize = left.partitionSize().toSymbolReference();
        Expression rightRowNumber = right.rowNumber().toSymbolReference();
        Expression rightPartitionSize = right.partitionSize().toSymbolReference();

        // Align rows from left and right source according to row number. Because every partition is row-numbered, this produces cartesian product of partitions.
        // If one or both sources are ordered, the row number reflects the ordering.
        // The second and third disjunct in the join condition account for the situation when partitions have different sizes. It preserves the outstanding rows
        // from the bigger partition, matching them to the first row from the smaller partition.
        //
        // R1 = R2
        // OR
        // (R1 > S2 AND R2 = 1)
        // OR
        // (R2 > S1 AND R1 = 1)
        Expression joinCondition = new Logical(OR, ImmutableList.of(
                comparison(metadata, getCharVarcharCoercion(session), EQUAL, leftRowNumber, rightRowNumber),
                new Logical(AND, ImmutableList.of(
                        comparison(metadata, getCharVarcharCoercion(session), GREATER_THAN, leftRowNumber, rightPartitionSize),
                        comparison(metadata, getCharVarcharCoercion(session), EQUAL, rightRowNumber, new Constant(BIGINT, 1L)))),
                new Logical(AND, ImmutableList.of(
                        comparison(metadata, getCharVarcharCoercion(session), GREATER_THAN, rightRowNumber, leftPartitionSize),
                        comparison(metadata, getCharVarcharCoercion(session), EQUAL, leftRowNumber, new Constant(BIGINT, 1L))))));

        JoinType joinType;
        if (left.pruneWhenEmpty() && right.pruneWhenEmpty()) {
            joinType = INNER;
        }
        else if (left.pruneWhenEmpty()) {
            joinType = LEFT;
        }
        else if (right.pruneWhenEmpty()) {
            joinType = RIGHT;
        }
        else {
            joinType = FULL;
        }

        return new JoinedNodes(
                new JoinNode(
                        idAllocator.getNextId(),
                        joinType,
                        left.node(),
                        right.node(),
                        ImmutableList.of(),
                        left.node().getOutputSymbols(),
                        right.node().getOutputSymbols(),
                        false,
                        Optional.of(joinCondition),
                        Optional.empty(),
                        Optional.empty(),
                        ImmutableMap.of(),
                        Optional.empty()),
                left.rowNumber(),
                left.partitionSize(),
                left.partitionBy(),
                left.pruneWhenEmpty(),
                left.rowNumberSymbolsMapping(),
                right.rowNumber(),
                right.partitionSize(),
                right.partitionBy(),
                right.pruneWhenEmpty(),
                right.rowNumberSymbolsMapping());
    }

    private static NodeWithSymbols appendHelperSymbolsForJoinedNodes(JoinedNodes joinedNodes, Metadata metadata, Session session, SymbolAllocator symbolAllocator, PlanNodeIdAllocator idAllocator)
    {
        Expression leftRowNumber = joinedNodes.leftRowNumber().toSymbolReference();
        Expression leftPartitionSize = joinedNodes.leftPartitionSize().toSymbolReference();
        Expression rightRowNumber = joinedNodes.rightRowNumber().toSymbolReference();
        Expression rightPartitionSize = joinedNodes.rightPartitionSize().toSymbolReference();

        // Derive row number for joined partitions: this is the bigger partition's row number. One of the combined values might be null as a result of outer join.
        Symbol joinedRowNumber = symbolAllocator.newSymbol("combined_row_number", BIGINT);
        Expression rowNumberExpression = ifExpression(
                comparison(
                        metadata,
                        getCharVarcharCoercion(session),
                        GREATER_THAN,
                        new Coalesce(leftRowNumber, new Constant(BIGINT, -1L)),
                        new Coalesce(rightRowNumber, new Constant(BIGINT, -1L))),
                leftRowNumber,
                rightRowNumber);

        // Derive partition size for joined partitions: this is the bigger partition's size. One of the combined values might be null as a result of outer join.
        Symbol joinedPartitionSize = symbolAllocator.newSymbol("combined_partition_size", BIGINT);
        Expression partitionSizeExpression = ifExpression(
                comparison(
                        metadata,
                        getCharVarcharCoercion(session),
                        GREATER_THAN,
                        new Coalesce(leftPartitionSize, new Constant(BIGINT, -1L)),
                        new Coalesce(rightPartitionSize, new Constant(BIGINT, -1L))),
                leftPartitionSize,
                rightPartitionSize);

        PlanNode project = new ProjectNode(
                idAllocator.getNextId(),
                joinedNodes.joinedNode(),
                Assignments.builder()
                        .putIdentities(joinedNodes.joinedNode().getOutputSymbols())
                        .put(joinedRowNumber, rowNumberExpression)
                        .put(joinedPartitionSize, partitionSizeExpression)
                        .build());

        List<Symbol> joinedPartitionBy = ImmutableList.<Symbol>builder()
                .addAll(joinedNodes.leftPartitionBy())
                .addAll(joinedNodes.rightPartitionBy())
                .build();

        boolean joinedPruneWhenEmpty = joinedNodes.leftPruneWhenEmpty() || joinedNodes.rightPruneWhenEmpty();

        Map<Symbol, Symbol> joinedRowNumberSymbolsMapping = ImmutableMap.<Symbol, Symbol>builder()
                .putAll(joinedNodes.leftRowNumberSymbolsMapping())
                .putAll(joinedNodes.rightRowNumberSymbolsMapping())
                .buildOrThrow();

        return new NodeWithSymbols(project, joinedRowNumber, joinedPartitionSize, joinedPartitionBy, joinedPruneWhenEmpty, joinedRowNumberSymbolsMapping);
    }

    private static NodeWithMarkers appendMarkerSymbols(PlanNode node, Set<Symbol> symbols, Symbol referenceSymbol, Metadata metadata, Session session, SymbolAllocator symbolAllocator, PlanNodeIdAllocator idAllocator)
    {
        Assignments.Builder assignments = Assignments.builder();
        assignments.putIdentities(node.getOutputSymbols());

        ImmutableMap.Builder<Symbol, Symbol> symbolsToMarkers = ImmutableMap.builder();

        for (Symbol symbol : symbols) {
            Symbol marker = symbolAllocator.newSymbol("marker", BIGINT);
            symbolsToMarkers.put(symbol, marker);
            Expression actual = symbol.toSymbolReference();
            Expression reference = referenceSymbol.toSymbolReference();
            assignments.put(marker, ifExpression(comparison(metadata, getCharVarcharCoercion(session), EQUAL, actual, reference), actual, new Constant(BIGINT, null)));
        }

        PlanNode project = new ProjectNode(
                idAllocator.getNextId(),
                node,
                assignments.build());

        return new NodeWithMarkers(project, symbolsToMarkers.buildOrThrow());
    }

    private record SourceWithProperties(PlanNode source, TableArgumentProperties properties)
    {
        SourceWithProperties
        {
            requireNonNull(source, "source is null");
            requireNonNull(properties, "properties is null");
        }
    }

    private record NodeWithSymbols(PlanNode node, Symbol rowNumber, Symbol partitionSize, List<Symbol> partitionBy, boolean pruneWhenEmpty, Map<Symbol, Symbol> rowNumberSymbolsMapping)
    {
        NodeWithSymbols
        {
            requireNonNull(node, "node is null");
            requireNonNull(rowNumber, "rowNumber is null");
            requireNonNull(partitionSize, "partitionSize is null");
            partitionBy = ImmutableList.copyOf(partitionBy);
            rowNumberSymbolsMapping = ImmutableMap.copyOf(rowNumberSymbolsMapping);
        }
    }

    private record JoinedNodes(
            PlanNode joinedNode,
            Symbol leftRowNumber,
            Symbol leftPartitionSize,
            List<Symbol> leftPartitionBy,
            boolean leftPruneWhenEmpty,
            Map<Symbol, Symbol> leftRowNumberSymbolsMapping,
            Symbol rightRowNumber,
            Symbol rightPartitionSize,
            List<Symbol> rightPartitionBy,
            boolean rightPruneWhenEmpty,
            Map<Symbol, Symbol> rightRowNumberSymbolsMapping)
    {
        JoinedNodes
        {
            requireNonNull(joinedNode, "joinedNode is null");
            requireNonNull(leftRowNumber, "leftRowNumber is null");
            requireNonNull(leftPartitionSize, "leftPartitionSize is null");
            leftPartitionBy = ImmutableList.copyOf(leftPartitionBy);
            leftRowNumberSymbolsMapping = ImmutableMap.copyOf(leftRowNumberSymbolsMapping);
            requireNonNull(rightRowNumber, "rightRowNumber is null");
            requireNonNull(rightPartitionSize, "rightPartitionSize is null");
            rightPartitionBy = ImmutableList.copyOf(rightPartitionBy);
            rightRowNumberSymbolsMapping = ImmutableMap.copyOf(rightRowNumberSymbolsMapping);
        }
    }

    private record NodeWithMarkers(PlanNode node, Map<Symbol, Symbol> symbolToMarker)
    {
        NodeWithMarkers
        {
            requireNonNull(node, "node is null");
            symbolToMarker = ImmutableMap.copyOf(symbolToMarker);
        }
    }
}
