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
package io.trino.sql.planner;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableListMultimap;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import com.google.common.collect.Sets;
import io.trino.Session;
import io.trino.metadata.Metadata;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.TableHandle;
import io.trino.metadata.TableLayout;
import io.trino.metadata.TableMetadata;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ColumnSchema;
import io.trino.spi.connector.RowChangeParadigm;
import io.trino.spi.connector.SortOrder;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Int128;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeManager;
import io.trino.sql.NodeUtils;
import io.trino.sql.PlannerContext;
import io.trino.sql.analyzer.Analysis;
import io.trino.sql.analyzer.Analysis.GroupingSetAnalysis;
import io.trino.sql.analyzer.Analysis.MergeAnalysis;
import io.trino.sql.analyzer.Analysis.PivotAnalysis;
import io.trino.sql.analyzer.Analysis.PivotOutputColumn;
import io.trino.sql.analyzer.Analysis.ResolvedWindow;
import io.trino.sql.analyzer.Analysis.SelectExpression;
import io.trino.sql.analyzer.FieldId;
import io.trino.sql.analyzer.RelationType;
import io.trino.sql.analyzer.ResolvedField;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Case;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Coalesce;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.FieldReference;
import io.trino.sql.ir.IsNull;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.Row;
import io.trino.sql.ir.WhenClause;
import io.trino.sql.planner.RelationPlanner.PatternRecognitionComponents;
import io.trino.sql.planner.optimizations.PlanNodeSearcher;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.AggregationNode.Aggregation;
import io.trino.sql.planner.plan.AssignUniqueId;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.DataOrganizationSpecification;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.FrameBoundType;
import io.trino.sql.planner.plan.FrameExclusion;
import io.trino.sql.planner.plan.GroupIdNode;
import io.trino.sql.planner.plan.LimitNode;
import io.trino.sql.planner.plan.MarkDistinctNode;
import io.trino.sql.planner.plan.MergeProcessorNode;
import io.trino.sql.planner.plan.MergeWriterNode;
import io.trino.sql.planner.plan.OffsetNode;
import io.trino.sql.planner.plan.PatternRecognitionNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.SimplePlanRewriter;
import io.trino.sql.planner.plan.SortNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.TableWriterNode.MergeParadigmAndTypes;
import io.trino.sql.planner.plan.TableWriterNode.MergeTarget;
import io.trino.sql.planner.plan.UnionNode;
import io.trino.sql.planner.plan.ValuesNode;
import io.trino.sql.planner.plan.WindowFrameType;
import io.trino.sql.planner.plan.WindowNode;
import io.trino.sql.tree.CallArgument;
import io.trino.sql.tree.CollateExpression;
import io.trino.sql.tree.Delete;
import io.trino.sql.tree.FetchFirst;
import io.trino.sql.tree.FrameBound;
import io.trino.sql.tree.FunctionCall;
import io.trino.sql.tree.FunctionCall.NullTreatment;
import io.trino.sql.tree.Join;
import io.trino.sql.tree.LambdaArgumentDeclaration;
import io.trino.sql.tree.LambdaExpression;
import io.trino.sql.tree.MeasureDefinition;
import io.trino.sql.tree.Merge;
import io.trino.sql.tree.MergeCase;
import io.trino.sql.tree.MergeDelete;
import io.trino.sql.tree.MergeInsert;
import io.trino.sql.tree.MergeUpdate;
import io.trino.sql.tree.Node;
import io.trino.sql.tree.NodeRef;
import io.trino.sql.tree.Offset;
import io.trino.sql.tree.OrderBy;
import io.trino.sql.tree.Pivot;
import io.trino.sql.tree.PivotAggregation;
import io.trino.sql.tree.PivotValueGroup;
import io.trino.sql.tree.Query;
import io.trino.sql.tree.QuerySpecification;
import io.trino.sql.tree.Relation;
import io.trino.sql.tree.SortItem;
import io.trino.sql.tree.Table;
import io.trino.sql.tree.Union;
import io.trino.sql.tree.Update;
import io.trino.sql.tree.VariableDefinition;
import io.trino.sql.tree.WindowFrame;
import io.trino.sql.tree.WindowOperation;
import io.trino.type.CharVarcharCoercion;
import io.trino.type.IntervalDayTimeType;
import io.trino.type.IntervalYearMonthType;
import io.trino.type.LongInterval;
import io.trino.type.Reals;
import io.trino.type.TypeCoercion;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.SystemSessionProperties.getMaxRecursionDepth;
import static io.trino.SystemSessionProperties.isSkipRedundantSort;
import static io.trino.spi.StandardErrorCode.CONSTRAINT_VIOLATION;
import static io.trino.spi.StandardErrorCode.INVALID_ARGUMENTS;
import static io.trino.spi.StandardErrorCode.INVALID_WINDOW_FRAME;
import static io.trino.spi.StandardErrorCode.MERGE_TARGET_ROW_MULTIPLE_MATCHES;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.connector.ConnectorMergeSink.DELETE_OPERATION_NUMBER;
import static io.trino.spi.connector.ConnectorMergeSink.INSERT_OPERATION_NUMBER;
import static io.trino.spi.connector.ConnectorMergeSink.UPDATE_OPERATION_NUMBER;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.sql.NodeUtils.getSortItemsFromOrderBy;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN_OR_EQUAL;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN_OR_EQUAL;
import static io.trino.sql.ir.IrExpressions.cast;
import static io.trino.sql.ir.IrExpressions.comparison;
import static io.trino.sql.ir.IrExpressions.ifExpression;
import static io.trino.sql.ir.IrExpressions.not;
import static io.trino.sql.ir.IrUtils.and;
import static io.trino.sql.planner.GroupingOperationRewriter.rewriteGroupingOperation;
import static io.trino.sql.planner.LogicalPlanner.failFunction;
import static io.trino.sql.planner.LogicalPlanner.noTruncationCast;
import static io.trino.sql.planner.OrderingTranslator.sortItemToSortOrder;
import static io.trino.sql.planner.PlanBuilder.newPlanBuilder;
import static io.trino.sql.planner.ScopeAware.scopeAwareKey;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_HASH_DISTRIBUTION;
import static io.trino.sql.planner.plan.AggregationNode.groupingSets;
import static io.trino.sql.planner.plan.AggregationNode.singleAggregation;
import static io.trino.sql.planner.plan.AggregationNode.singleGroupingSet;
import static io.trino.sql.planner.plan.FrameBoundType.CURRENT_ROW;
import static io.trino.sql.planner.plan.RowsPerMatch.WINDOW;
import static io.trino.sql.planner.plan.WindowNode.Frame.DEFAULT_FRAME;
import static io.trino.sql.tree.WindowFrame.Type.GROUPS;
import static io.trino.sql.tree.WindowFrame.Type.RANGE;
import static io.trino.sql.tree.WindowFrame.Type.ROWS;
import static java.lang.String.format;
import static java.util.Locale.ENGLISH;
import static java.util.Objects.requireNonNull;
import static java.util.stream.Collectors.toUnmodifiableList;

class QueryPlanner
{
    private static final int MAX_BIGINT_PRECISION = 19;
    private final Analysis analysis;
    private final SymbolAllocator symbolAllocator;
    private final PlanNodeIdAllocator idAllocator;
    private final Map<NodeRef<LambdaArgumentDeclaration>, Symbol> lambdaDeclarationToSymbolMap;
    private final PlannerContext plannerContext;
    private final Session session;
    private final SubqueryPlanner subqueryPlanner;
    private final Optional<TranslationMap> outerContext;
    private final Map<NodeRef<Node>, RelationPlan> recursiveSubqueries;

    QueryPlanner(
            Analysis analysis,
            SymbolAllocator symbolAllocator,
            PlanNodeIdAllocator idAllocator,
            Map<NodeRef<LambdaArgumentDeclaration>, Symbol> lambdaDeclarationToSymbolMap,
            PlannerContext plannerContext,
            Optional<TranslationMap> outerContext,
            Session session,
            Map<NodeRef<Node>, RelationPlan> recursiveSubqueries)
    {
        requireNonNull(analysis, "analysis is null");
        requireNonNull(symbolAllocator, "symbolAllocator is null");
        requireNonNull(idAllocator, "idAllocator is null");
        requireNonNull(lambdaDeclarationToSymbolMap, "lambdaDeclarationToSymbolMap is null");
        requireNonNull(plannerContext, "plannerContext is null");
        requireNonNull(session, "session is null");
        requireNonNull(outerContext, "outerContext is null");
        requireNonNull(recursiveSubqueries, "recursiveSubqueries is null");

        this.analysis = analysis;
        this.symbolAllocator = symbolAllocator;
        this.idAllocator = idAllocator;
        this.lambdaDeclarationToSymbolMap = lambdaDeclarationToSymbolMap;
        this.plannerContext = plannerContext;
        this.session = session;
        this.outerContext = outerContext;
        this.subqueryPlanner = new SubqueryPlanner(analysis, symbolAllocator, idAllocator, lambdaDeclarationToSymbolMap, plannerContext, outerContext, session, recursiveSubqueries);
        this.recursiveSubqueries = recursiveSubqueries;
    }

    public RelationPlan plan(Query query)
    {
        PlanBuilder builder = planQueryBody(query);

        List<io.trino.sql.tree.Expression> orderBy = analysis.getOrderByExpressions(query);
        builder = subqueryPlanner.handleSubqueries(builder, orderBy, analysis.getSubqueries(query));

        List<SelectExpression> selectExpressions = analysis.getSelectExpressions(query);
        List<io.trino.sql.tree.Expression> outputs = selectExpressions.stream()
                .map(SelectExpression::getExpression)
                .collect(toImmutableList());
        builder = builder.appendProjections(Iterables.concat(orderBy, outputs), symbolAllocator, idAllocator);

        Map<NodeRef<io.trino.sql.tree.Expression>, Symbol> sortKeys = new HashMap<>();
        builder = relabelKeys(builder, analysis.getOrderByExpressions(query), sortKeys);
        Optional<OrderingScheme> orderingScheme = orderingScheme(builder, query.getOrderBy(), analysis.getOrderByExpressions(query), sortKeys);
        builder = sort(builder, orderingScheme);
        builder = offset(builder, query.getOffset());
        builder = limit(builder, query.getLimit(), orderingScheme);
        builder = builder.appendProjections(outputs, symbolAllocator, idAllocator);

        return new RelationPlan(
                builder.getRoot(),
                analysis.getScope(query),
                computeOutputs(builder, outputs),
                outerContext);
    }

    public RelationPlan planExpand(Query query)
    {
        checkArgument(analysis.isExpandableQuery(query), "query is not registered as expandable");

        Union union = (Union) query.getQueryBody();
        ImmutableList.Builder<NodeAndMappings> recursionSteps = ImmutableList.builder();

        // plan anchor relation
        Relation anchorNode = union.getRelations().getFirst();
        RelationPlan anchorPlan = new RelationPlanner(analysis, symbolAllocator, idAllocator, lambdaDeclarationToSymbolMap, plannerContext, outerContext, session, recursiveSubqueries)
                .process(anchorNode, null);

        // prune anchor plan outputs to contain only the symbols exposed in the scope
        NodeAndMappings prunedAnchorPlan = pruneInvisibleFields(anchorPlan, idAllocator);

        // if the anchor plan has duplicate output symbols, add projection on top to make the symbols unique
        // This is necessary to successfully unroll recursion: the recursion step relation must follow
        // the same layout while it might not have duplicate outputs where the anchor plan did
        NodeAndMappings disambiguatedAnchorPlan = disambiguateOutputs(prunedAnchorPlan, symbolAllocator, idAllocator);
        anchorPlan = new RelationPlan(disambiguatedAnchorPlan.getNode(), analysis.getScope(query), disambiguatedAnchorPlan.getFields(), outerContext);

        recursionSteps.add(copy(anchorPlan.getRoot(), anchorPlan.getFieldMappings()));

        // plan recursion step
        Relation recursionStepRelation = union.getRelations().get(1);
        RelationPlan recursionStepPlan = new RelationPlanner(
                analysis,
                symbolAllocator,
                idAllocator,
                lambdaDeclarationToSymbolMap,
                plannerContext,
                outerContext,
                session,
                ImmutableMap.of(NodeRef.of(analysis.getRecursiveReference(query)), anchorPlan))
                .process(recursionStepRelation, null);

        // coerce recursion step outputs and prune them to contain only the symbols exposed in the scope
        NodeAndMappings coercedRecursionStep;
        List<Type> types = analysis.getRelationCoercion(recursionStepRelation);
        if (types == null) {
            coercedRecursionStep = pruneInvisibleFields(recursionStepPlan, idAllocator);
        }
        else {
            coercedRecursionStep = coerce(plannerContext.getTypeManager(), getCharVarcharCoercion(session), recursionStepPlan, types, symbolAllocator, idAllocator);
        }

        NodeAndMappings replacementSpot = new NodeAndMappings(anchorPlan.getRoot(), anchorPlan.getFieldMappings());
        PlanNode recursionStep = coercedRecursionStep.getNode();
        List<Symbol> mappings = coercedRecursionStep.getFields();

        // unroll recursion
        int maxRecursionDepth = getMaxRecursionDepth(session);
        for (int i = 0; i < maxRecursionDepth; i++) {
            recursionSteps.add(copy(recursionStep, mappings));
            NodeAndMappings replacement = copy(recursionStep, mappings);

            // if the recursion step plan has duplicate output symbols, add projection on top to make the symbols unique
            // This is necessary to successfully unroll recursion: the relation on the next recursion step must follow
            // the same layout while it might not have duplicate outputs where the plan for this step did
            replacement = disambiguateOutputs(replacement, symbolAllocator, idAllocator);
            recursionStep = replace(recursionStep, replacementSpot, replacement);
            replacementSpot = replacement;
        }

        // after the last recursion step, check if the recursion converged. the last step is expected to return empty result
        // 1. append window to count rows
        NodeAndMappings checkConvergenceStep = copy(recursionStep, mappings);
        Symbol countSymbol = symbolAllocator.newSymbol("count", BIGINT);
        ResolvedFunction function = plannerContext.getMetadata().resolveBuiltinFunction(getCharVarcharCoercion(session), "count", ImmutableList.of());
        WindowNode.Function countFunction = new WindowNode.Function(function, ImmutableList.of(), Optional.empty(), DEFAULT_FRAME, false, false);

        WindowNode windowNode = new WindowNode(
                idAllocator.getNextId(),
                checkConvergenceStep.getNode(),
                new DataOrganizationSpecification(ImmutableList.of(), Optional.empty()),
                ImmutableMap.of(countSymbol, countFunction),
                ImmutableSet.of(),
                0);

        // 2. append filter to fail on non-empty result
        String recursionLimitExceededMessage = format("Recursion depth limit exceeded (%s). Use 'max_recursion_depth' session property to modify the limit.", maxRecursionDepth);
        Expression predicate = ifExpression(
                comparison(plannerContext.getMetadata(),
                        getCharVarcharCoercion(session),
                        GREATER_THAN_OR_EQUAL,
                        countSymbol.toSymbolReference(),
                        new Constant(BIGINT, 0L)),
                new Cast(
                        failFunction(plannerContext.getMetadata(), getCharVarcharCoercion(session), NOT_SUPPORTED, recursionLimitExceededMessage),
                        BOOLEAN),
                TRUE);
        FilterNode filterNode = new FilterNode(idAllocator.getNextId(), windowNode, predicate);

        recursionSteps.add(new NodeAndMappings(filterNode, checkConvergenceStep.getFields()));

        // union all the recursion steps
        List<NodeAndMappings> recursionStepsToUnion = recursionSteps.build();

        List<Symbol> unionOutputSymbols = anchorPlan.getFieldMappings().stream()
                .map(symbol -> symbolAllocator.newSymbol("expanded_" + symbol.name(), symbol.type()))
                .collect(toImmutableList());

        ImmutableListMultimap.Builder<Symbol, Symbol> unionSymbolMapping = ImmutableListMultimap.builder();
        for (NodeAndMappings plan : recursionStepsToUnion) {
            for (int i = 0; i < unionOutputSymbols.size(); i++) {
                unionSymbolMapping.put(unionOutputSymbols.get(i), plan.getFields().get(i));
            }
        }

        List<PlanNode> nodesToUnion = recursionStepsToUnion.stream()
                .map(NodeAndMappings::getNode)
                .collect(toImmutableList());

        PlanNode result = new UnionNode(idAllocator.getNextId(), nodesToUnion, unionSymbolMapping.build(), unionOutputSymbols);

        if (union.isDistinct()) {
            result = singleAggregation(
                    idAllocator.getNextId(),
                    result,
                    ImmutableMap.of(),
                    singleGroupingSet(result.getOutputSymbols()));
        }

        return new RelationPlan(result, anchorPlan.getScope(), unionOutputSymbols, outerContext);
    }

    // Return a copy of the plan and remapped field mappings. In the copied plan:
    // - all PlanNodeIds are replaced with new values,
    // - all symbols are replaced with new symbols.
    // Copying the plan might reorder symbols. The returned field mappings keep the original
    // order and might be used to identify the original output symbols with their copies.
    private NodeAndMappings copy(PlanNode plan, List<Symbol> fields)
    {
        return PlanCopier.copyPlan(plan, fields, symbolAllocator, idAllocator);
    }

    private PlanNode replace(PlanNode plan, NodeAndMappings replacementSpot, NodeAndMappings replacement)
    {
        checkArgument(
                replacementSpot.getFields().size() == replacement.getFields().size(),
                "mismatching outputs in replacement, expected: %s, got: %s",
                replacementSpot.getFields().size(),
                replacement.getFields().size());

        return SimplePlanRewriter.rewriteWith(new SimplePlanRewriter<Void>()
        {
            @Override
            protected PlanNode visitPlan(PlanNode node, RewriteContext<Void> context)
            {
                return node.replaceChildren(node.getSources().stream()
                        .map(child -> {
                            if (child == replacementSpot.getNode()) {
                                // add projection to adjust symbols
                                Assignments.Builder assignments = Assignments.builder();
                                for (int i = 0; i < replacementSpot.getFields().size(); i++) {
                                    assignments.put(replacementSpot.getFields().get(i), replacement.getFields().get(i).toSymbolReference());
                                }
                                return new ProjectNode(idAllocator.getNextId(), replacement.getNode(), assignments.build());
                            }
                            return context.rewrite(child);
                        })
                        .collect(toImmutableList()));
            }
        }, plan, null);
    }

    public RelationPlan plan(QuerySpecification node)
    {
        PlanBuilder builder = planFrom(node);

        builder = filter(builder, analysis.getWhere(node), node);
        builder = aggregate(builder, node);
        builder = filter(builder, analysis.getHaving(node), node);
        builder = planWindowFunctions(node, builder, ImmutableList.copyOf(analysis.getWindowFunctions(node)));
        builder = planWindowMeasures(node, builder, ImmutableList.copyOf(analysis.getWindowMeasures(node)));

        List<SelectExpression> selectExpressions = analysis.getSelectExpressions(node);
        List<io.trino.sql.tree.Expression> expressions = selectExpressions.stream()
                .map(SelectExpression::getExpression)
                .collect(toImmutableList());
        builder = subqueryPlanner.handleSubqueries(builder, expressions, analysis.getSubqueries(node));

        if (hasExpressionsToUnfold(selectExpressions)) {
            // pre-project the folded expressions to preserve any non-deterministic semantics of functions that might be referenced
            builder = builder.appendProjections(expressions, symbolAllocator, idAllocator);
        }

        List<io.trino.sql.tree.Expression> outputs = outputExpressions(selectExpressions);
        if (node.getOrderBy().isPresent()) {
            // ORDER BY requires outputs of SELECT to be visible.
            // For queries with aggregation, it also requires grouping keys and translated aggregations.
            if (analysis.isAggregation(node)) {
                // Add projections for aggregations required by ORDER BY. After this step, grouping keys and translated
                // aggregations are visible.
                List<io.trino.sql.tree.Expression> orderByAggregates = analysis.getOrderByAggregates(node.getOrderBy().get());
                builder = builder.appendProjections(orderByAggregates, symbolAllocator, idAllocator);
            }

            // Add projections for the outputs of SELECT, but stack them on top of the ones from the FROM clause so both are visible
            // when resolving the ORDER BY clause.
            builder = builder.appendProjections(outputs, symbolAllocator, idAllocator);

            // The new scope is the composite of the fields from the FROM and SELECT clause (local nested scopes). Fields from the bottom of
            // the scope stack need to be placed first to match the expected layout for nested scopes.
            List<Symbol> newFields = new ArrayList<>();
            newFields.addAll(builder.getTranslations().getFieldSymbols());

            outputs.stream()
                    .map(builder::translate)
                    .forEach(newFields::add);

            builder = builder.withScope(analysis.getScope(node.getOrderBy().get()), newFields);

            builder = planWindowFunctions(node, builder, ImmutableList.copyOf(analysis.getOrderByWindowFunctions(node.getOrderBy().get())));
            builder = planWindowMeasures(node, builder, ImmutableList.copyOf(analysis.getOrderByWindowMeasures(node.getOrderBy().get())));
        }

        List<io.trino.sql.tree.Expression> orderBy = analysis.getOrderByExpressions(node);
        builder = subqueryPlanner.handleSubqueries(builder, orderBy, analysis.getSubqueries(node));
        builder = builder.appendProjections(Iterables.concat(orderBy, outputs), symbolAllocator, idAllocator);

        builder = distinct(builder, node, outputs);
        Map<NodeRef<io.trino.sql.tree.Expression>, Symbol> sortKeys = new HashMap<>();
        builder = relabelKeys(builder, analysis.getOrderByExpressions(node), sortKeys);
        Optional<OrderingScheme> orderingScheme = orderingScheme(builder, node.getOrderBy(), analysis.getOrderByExpressions(node), sortKeys);
        builder = sort(builder, orderingScheme);
        builder = offset(builder, node.getOffset());
        builder = limit(builder, node.getLimit(), orderingScheme);
        builder = builder.appendProjections(outputs, symbolAllocator, idAllocator);

        return new RelationPlan(
                builder.getRoot(),
                analysis.getScope(node),
                computeOutputs(builder, outputs),
                outerContext);
    }

    public RelationPlan planPivot(Pivot node, RelationPlan inputPlan)
    {
        PivotAnalysis pivotAnalysis = analysis.getPivotAnalysis(node);
        GroupingSetAnalysis groupingSetAnalysis = pivotAnalysis.groupingSetAnalysis();
        List<FunctionCall> aggregateCalls = pivotAnalysis.aggregates();

        PlanBuilder subPlan = newPlanBuilder(inputPlan, analysis, lambdaDeclarationToSymbolMap, session, plannerContext, symbolAllocator);

        // Project everything the aggregation predicate and arguments need: aggregate
        // arguments, aggregate ORDER BY sort keys, aggregate FILTER expressions, complex
        // grouping expressions, pivot column references, and pivot value expressions.
        ImmutableList.Builder<io.trino.sql.tree.Expression> inputBuilder = ImmutableList.builder();
        for (FunctionCall aggregate : aggregateCalls) {
            argumentsInSignatureOrder(aggregate).stream()
                    .filter(argument -> !(argument instanceof LambdaExpression))
                    .forEach(inputBuilder::add);
            getSortItemsFromOrderBy(aggregate.getOrderBy()).stream()
                    .map(SortItem::getSortKey)
                    .forEach(inputBuilder::add);
            aggregate.getFilter().ifPresent(inputBuilder::add);
        }
        inputBuilder.addAll(groupingSetAnalysis.getComplexExpressions());
        inputBuilder.addAll(node.getPivotColumns());
        for (PivotValueGroup valueGroup : node.getValueGroups()) {
            inputBuilder.addAll(valueGroup.getValues());
        }
        List<io.trino.sql.tree.Expression> inputs = inputBuilder.build();

        subPlan = subqueryPlanner.handleSubqueries(subPlan, inputs, analysis.getSubqueries(node));
        subPlan = subPlan.appendProjections(inputs, symbolAllocator, idAllocator);

        PlanAndMappings coercions = coerce(plannerContext.getTypeManager(), session, subPlan, inputs, analysis, idAllocator, symbolAllocator);
        subPlan = coercions.getSubPlan();

        // Build a boolean predicate symbol per (value group, aggregate): the value group's
        // match pivot_col_1 = value_1 AND ... combined with that aggregate's FILTER, if any.
        // Each comparison runs at the common supertype of the column and value types, so a
        // Cast is inserted on whichever side is narrower (this also covers the unknown-typed
        // NULL literal). Aggregates without a FILTER share the value group's match symbol.
        TypeCoercion typeCoercion = new TypeCoercion(plannerContext.getTypeManager()::getType, getCharVarcharCoercion(session));
        boolean hasUnfilteredAggregate = aggregateCalls.stream().anyMatch(function -> function.getFilter().isEmpty());
        Map<NodeRef<PivotValueGroup>, Map<NodeRef<FunctionCall>, Symbol>> predicateSymbols = new LinkedHashMap<>();
        Assignments.Builder predicateAssignments = Assignments.builder();
        predicateAssignments.putIdentities(subPlan.getRoot().getOutputSymbols());
        for (PivotValueGroup valueGroup : node.getValueGroups()) {
            ImmutableList.Builder<Expression> matchConjuncts = ImmutableList.builder();
            for (int i = 0; i < node.getPivotColumns().size(); i++) {
                Symbol columnSymbol = coercions.get(node.getPivotColumns().get(i));
                Symbol valueSymbol = coercions.get(valueGroup.getValues().get(i));
                // the column relabeled to the collation this value compares under
                Type columnType = analysis.getPivotColumnComparisonType(valueGroup.getValues().get(i)).orElse(columnSymbol.type());
                Type commonType = typeCoercion.getCommonSuperType(columnType, valueSymbol.type()).orElseThrow();
                Expression columnExpression = columnSymbol.toSymbolReference();
                if (!columnSymbol.type().equals(commonType)) {
                    columnExpression = cast(plannerContext.getTypeManager(), getCharVarcharCoercion(session), columnExpression, commonType);
                }
                Expression valueExpression = valueSymbol.toSymbolReference();
                if (!valueSymbol.type().equals(commonType)) {
                    valueExpression = cast(plannerContext.getTypeManager(), getCharVarcharCoercion(session), valueExpression, commonType);
                }
                matchConjuncts.add(comparison(plannerContext.getMetadata(), getCharVarcharCoercion(session), EQUAL, columnExpression, valueExpression));
            }
            List<Expression> valueGroupMatch = matchConjuncts.build();

            Optional<Symbol> valueGroupSymbol = Optional.empty();
            if (hasUnfilteredAggregate) {
                Symbol symbol = symbolAllocator.newSymbol("pivot_match", BOOLEAN);
                predicateAssignments.put(symbol, and(valueGroupMatch));
                valueGroupSymbol = Optional.of(symbol);
            }

            Map<NodeRef<FunctionCall>, Symbol> aggregatePredicates = new LinkedHashMap<>();
            for (FunctionCall function : aggregateCalls) {
                if (function.getFilter().isEmpty()) {
                    aggregatePredicates.put(NodeRef.of(function), valueGroupSymbol.orElseThrow());
                    continue;
                }
                // AND the user-written FILTER into this aggregate's value-group match.
                Symbol filteredSymbol = symbolAllocator.newSymbol("pivot_match", BOOLEAN);
                predicateAssignments.put(filteredSymbol, and(ImmutableList.<Expression>builder()
                        .addAll(valueGroupMatch)
                        .add(coercions.get(function.getFilter().get()).toSymbolReference())
                        .build()));
                aggregatePredicates.put(NodeRef.of(function), filteredSymbol);
            }
            predicateSymbols.put(NodeRef.of(valueGroup), aggregatePredicates);
        }
        subPlan = subPlan.withNewRoot(new ProjectNode(idAllocator.getNextId(), subPlan.getRoot(), predicateAssignments.build()));

        GroupingSetsPlan groupingSets = planGroupingSets(subPlan, pivotAnalysis.distinctGroupingSets(), groupingSetAnalysis);
        subPlan = groupingSets.getSubPlan();

        // Build one Aggregation per (value group, aggregate call) with FILTER set to that
        // aggregate's value-group predicate symbol. Each (value group, call) pair gets its
        // own output Symbol so the slot expressions can be projected per group.
        Map<PivotValueGroup, Map<NodeRef<FunctionCall>, Symbol>> aggregateSymbolsByGroup = new LinkedHashMap<>();
        ImmutableMap.Builder<Symbol, Aggregation> aggregations = ImmutableMap.builder();
        PlanBuilder finalSubPlan = subPlan;
        for (PivotValueGroup valueGroup : node.getValueGroups()) {
            Map<NodeRef<FunctionCall>, Symbol> perGroup = new LinkedHashMap<>();
            Map<NodeRef<FunctionCall>, Symbol> groupPredicates = predicateSymbols.get(NodeRef.of(valueGroup));
            for (FunctionCall function : aggregateCalls) {
                Symbol output = symbolAllocator.newSymbol(function.getName().toString(), resultType(function));
                Aggregation aggregation = new Aggregation(
                        analysis.getResolvedFunction(function).orElseThrow(),
                        argumentsInSignatureOrder(function).stream()
                                .map(argument -> {
                                    if (argument instanceof LambdaExpression) {
                                        return finalSubPlan.rewrite(argument);
                                    }
                                    return coercions.get(argument).toSymbolReference();
                                })
                                .collect(toImmutableList()),
                        function.isDistinct(),
                        Optional.of(groupPredicates.get(NodeRef.of(function))),
                        function.getOrderBy().map(orderBy -> translateOrderingScheme(orderBy.getSortItems(), coercions::get)),
                        Optional.empty());
                aggregations.put(output, aggregation);
                perGroup.put(NodeRef.of(function), output);
            }
            aggregateSymbolsByGroup.put(valueGroup, perGroup);
        }

        ImmutableSet.Builder<Integer> globalGroupingSets = ImmutableSet.builder();
        for (int i = 0; i < groupingSets.getGroupingSets().size(); i++) {
            if (groupingSets.getGroupingSets().get(i).isEmpty()) {
                globalGroupingSets.add(i);
            }
        }
        ImmutableSet.Builder<Symbol> groupingKeys = ImmutableSet.builder();
        groupingSets.getGroupingSets().stream()
                .flatMap(List::stream)
                .distinct()
                .forEach(groupingKeys::add);
        groupingSets.getGroupIdSymbol().ifPresent(groupingKeys::add);

        AggregationNode aggregationNode = new AggregationNode(
                idAllocator.getNextId(),
                subPlan.getRoot(),
                aggregations.buildOrThrow(),
                groupingSets(
                        groupingKeys.build(),
                        groupingSets.getGroupingSets().size(),
                        globalGroupingSets.build()),
                ImmutableList.of(),
                AggregationNode.Step.SINGLE,
                groupingSets.getGroupIdSymbol());
        // relabel string results whose analyzed type has their arguments' collation
        Map<Symbol, Symbol> relabeledSymbols = new LinkedHashMap<>();
        Map<Symbol, io.trino.sql.tree.Expression> calls = new LinkedHashMap<>();
        aggregateSymbolsByGroup.values().forEach(perGroup -> perGroup.forEach((function, symbol) -> calls.put(symbol, function.getNode())));
        PlanNode relabeled = relabelCollations(aggregationNode, calls, (_, _) -> {});
        if (relabeled != aggregationNode) {
            for (Map.Entry<Symbol, io.trino.sql.ir.Expression> assignment : ((ProjectNode) relabeled).getAssignments().entrySet()) {
                if (assignment.getValue() instanceof Cast cast && cast.expression() instanceof Reference reference) {
                    relabeledSymbols.put(Symbol.from(reference), assignment.getKey());
                }
            }
        }
        subPlan = relabelBack(new PlanBuilder(subPlan.getTranslations(), relabeled), groupingSets.getRestoredKeys());
        subPlan = projectCollatedColumns(subPlan, groupingSets.getCollatedColumns());

        // Subqueries in the non-aggregate part of a slot are rejected during analysis, and the ones
        // inside aggregate calls were planned with the inputs; nothing more to plan here.

        // Final projection: grouping expressions identity-projected, then for each
        // (value group, slot) translate the user's slot expression with a per-group
        // aggregate-call -> aggregation-symbol mapping, producing the synthesized output
        // column.
        Assignments.Builder outputAssignments = Assignments.builder();
        ImmutableList.Builder<Symbol> outputSymbols = ImmutableList.builder();

        for (io.trino.sql.tree.Expression groupingExpression : groupingSetAnalysis.getOriginalExpressions()) {
            Symbol symbol = subPlan.translate(groupingExpression);
            outputAssignments.putIdentity(symbol);
            outputSymbols.add(symbol);
        }

        int outputColumnIndex = 0;
        List<PivotOutputColumn> outputColumnMetadata = pivotAnalysis.outputColumns();
        for (PivotValueGroup valueGroup : node.getValueGroups()) {
            Map<NodeRef<FunctionCall>, Symbol> perGroupSymbols = aggregateSymbolsByGroup.get(valueGroup);
            ImmutableMap.Builder<ScopeAware<io.trino.sql.tree.Expression>, Symbol> mappings = ImmutableMap.builder();
            for (FunctionCall function : aggregateCalls) {
                Symbol symbol = perGroupSymbols.get(NodeRef.of(function));
                mappings.put(scopeAwareKey(function, analysis, subPlan.getScope()), relabeledSymbols.getOrDefault(symbol, symbol));
            }
            TranslationMap groupTranslations = subPlan.getTranslations().withAdditionalMappings(mappings.buildKeepingLast());

            for (PivotAggregation aggregation : node.getAggregations()) {
                Expression slotIr = groupTranslations.rewrite(aggregation.getExpression());
                PivotOutputColumn column = outputColumnMetadata.get(outputColumnIndex++);
                Symbol output = symbolAllocator.newSymbol(column.name(), column.type());
                outputAssignments.put(output, slotIr);
                outputSymbols.add(output);
            }
        }

        ProjectNode outputProject = new ProjectNode(idAllocator.getNextId(), subPlan.getRoot(), outputAssignments.build());

        return new RelationPlan(outputProject, analysis.getScope(node), outputSymbols.build(), outerContext);
    }

    private static boolean hasExpressionsToUnfold(List<SelectExpression> selectExpressions)
    {
        return selectExpressions.stream()
                .map(SelectExpression::getUnfoldedExpressions)
                .anyMatch(Optional::isPresent);
    }

    private static List<io.trino.sql.tree.Expression> outputExpressions(List<SelectExpression> selectExpressions)
    {
        ImmutableList.Builder<io.trino.sql.tree.Expression> result = ImmutableList.builder();
        for (SelectExpression selectExpression : selectExpressions) {
            if (selectExpression.getUnfoldedExpressions().isPresent()) {
                result.addAll(selectExpression.getUnfoldedExpressions().get());
            }
            else {
                result.add(selectExpression.getExpression());
            }
        }
        return result.build();
    }

    /// Argument values in resolved-signature order. For positional calls the binding is
    /// the identity; for named calls it reorders so values land at their declared positions.
    private List<io.trino.sql.tree.Expression> argumentsInSignatureOrder(FunctionCall function)
    {
        List<CallArgument> arguments = function.getArguments();
        return analysis.getArgumentBinding(function).stream()
                .map(arguments::get)
                .map(CallArgument::getValue)
                .collect(toImmutableList());
    }

    public PlanNode plan(Delete node)
    {
        Table table = node.getTable();
        TableHandle handle = analysis.getTableHandle(table);

        // create table scan
        RelationPlan relationPlan = new RelationPlanner(analysis, symbolAllocator, idAllocator, lambdaDeclarationToSymbolMap, plannerContext, outerContext, session, recursiveSubqueries)
                .process(table, null);

        PlanBuilder builder = newPlanBuilder(relationPlan, analysis, lambdaDeclarationToSymbolMap, session, plannerContext, symbolAllocator);
        if (node.getWhere().isPresent()) {
            builder = filter(builder, node.getWhere().get(), node);
        }

        io.trino.sql.tree.FieldReference reference = analysis.getRowIdField(table);
        Symbol rowIdSymbol = builder.translate(reference);
        List<Symbol> outputs = ImmutableList.of(
                symbolAllocator.newSymbol("partialrows", BIGINT),
                symbolAllocator.newSymbol("fragment", VARBINARY));

        TableMetadata tableMetadata = plannerContext.getMetadata().getTableMetadata(session, handle);
        ImmutableList.Builder<Type> typeBuilder = ImmutableList.builder();
        ImmutableList.Builder<String> namesBuilder = ImmutableList.builder();
        tableMetadata.metadata().getColumns().stream()
                .filter(column -> !column.isHidden())
                .forEach(columnMetadata -> {
                    typeBuilder.add(columnMetadata.getType());
                    namesBuilder.add(columnMetadata.getName());
                });

        Type rowIdType = analysis.getType(analysis.getRowIdField(table));
        MergeParadigmAndTypes paradigmAndTypes = new MergeParadigmAndTypes(Optional.empty(), typeBuilder.build(), namesBuilder.build(), rowIdType);
        MergeAnalysis mergeAnalysis = analysis.getMergeAnalysis().orElseThrow(() -> new IllegalArgumentException("Didn't find mergeAnalysis in analysis"));

        // Create a ProjectNode with the references
        Assignments.Builder assignmentsBuilder = new Assignments.Builder();
        ImmutableList.Builder<Symbol> columnSymbolsBuilder = ImmutableList.builder();
        for (ColumnHandle columnHandle : mergeAnalysis.getDataColumnHandles()) {
            int fieldIndex = requireNonNull(mergeAnalysis.getColumnHandleFieldNumbers().get(columnHandle), "Could not find field number for column handle");
            Symbol symbol = relationPlan.getFieldMappings().get(fieldIndex);
            columnSymbolsBuilder.add(symbol);
            if (mergeAnalysis.getRedistributionColumnHandles().contains(columnHandle)) {
                assignmentsBuilder.putIdentity(symbol);
            }
            else {
                assignmentsBuilder.put(symbol, new Constant(symbol.type(), null));
            }
        }
        List<Symbol> columnSymbols = columnSymbolsBuilder.build();
        Symbol operationSymbol = symbolAllocator.newSymbol("operation", TINYINT);
        assignmentsBuilder.put(operationSymbol, new Constant(TINYINT, (long) DELETE_OPERATION_NUMBER));
        Symbol caseNumberSymbol = symbolAllocator.newSymbol("case_number", INTEGER);
        assignmentsBuilder.put(caseNumberSymbol, new Constant(INTEGER, 0L));
        Symbol projectedRowIdSymbol = symbolAllocator.newSymbol(rowIdSymbol.name(), rowIdType);
        assignmentsBuilder.put(projectedRowIdSymbol, rowIdSymbol.toSymbolReference());
        assignmentsBuilder.put(symbolAllocator.newSymbol("insert_from_update", TINYINT), new Constant(TINYINT, 0L));
        Assignments assignments = assignmentsBuilder.build();
        ProjectNode projectNode = new ProjectNode(idAllocator.getNextId(), builder.getRoot(), assignments);

        Optional<PartitioningScheme> partitioningScheme = createMergePartitioningScheme(
                mergeAnalysis.getInsertLayout(),
                columnSymbols,
                mergeAnalysis.getInsertPartitioningArgumentIndexes(),
                mergeAnalysis.getUpdateLayout(),
                projectedRowIdSymbol,
                operationSymbol);

        return new MergeWriterNode(
                idAllocator.getNextId(),
                projectNode,
                new MergeTarget(
                        handle,
                        Optional.empty(),
                        tableMetadata.table(),
                        paradigmAndTypes,
                        findSourceTableHandles(projectNode),
                        ImmutableListMultimap.of()),
                projectNode.getOutputSymbols(),
                partitioningScheme,
                outputs);
    }

    public PlanNode plan(Update node)
    {
        MergeAnalysis mergeAnalysis = analysis.getMergeAnalysis().orElseThrow();
        Table table = mergeAnalysis.getTargetTable();

        List<ColumnSchema> dataColumnSchemas = mergeAnalysis.getDataColumnSchemas();
        List<ColumnHandle> dataColumnHandles = mergeAnalysis.getDataColumnHandles();
        List<ColumnHandle> updatedColumnHandles = mergeAnalysis.getMergeCaseColumnHandles().getFirst();

        ImmutableMap.Builder<String, ColumnHandle> nameToHandleBuilder = ImmutableMap.builder();
        for (int columnIndex = 0; columnIndex < mergeAnalysis.getDataColumnSchemas().size(); columnIndex++) {
            nameToHandleBuilder.put(dataColumnSchemas.get(columnIndex).getName(), dataColumnHandles.get(columnIndex));
        }
        Map<String, ColumnHandle> nameToHandle = nameToHandleBuilder.buildOrThrow();

        io.trino.sql.tree.Expression[] orderedColumnValuesArray = new io.trino.sql.tree.Expression[updatedColumnHandles.size()];
        node.getAssignments().forEach(assignment -> {
            String name = assignment.getName().getValue().toLowerCase(ENGLISH);
            ColumnHandle handle = nameToHandle.get(name);
            int index = updatedColumnHandles.indexOf(handle);
            if (index >= 0) {
                orderedColumnValuesArray[index] = assignment.getValue();
            }
        });
        List<io.trino.sql.tree.Expression> orderedColumnValues = Arrays.stream(orderedColumnValuesArray).toList();

        // create table scan
        RelationPlan relationPlan = new RelationPlanner(analysis, symbolAllocator, idAllocator, lambdaDeclarationToSymbolMap, plannerContext, outerContext, session, recursiveSubqueries)
                .process(table, null);

        PlanBuilder subPlanBuilder = newPlanBuilder(relationPlan, analysis, lambdaDeclarationToSymbolMap, session, plannerContext, symbolAllocator);

        // Add the WHERE clause, if any
        if (node.getWhere().isPresent()) {
            subPlanBuilder = filter(subPlanBuilder, node.getWhere().get(), node);
        }

        // Handle subqueries in the update SET expression values
        subPlanBuilder = subqueryPlanner.handleSubqueries(subPlanBuilder, orderedColumnValues, analysis.getSubqueries(node));

        // Build the merge rowblock, containing
        // All data columns in table order
        // The boolean present field, always TRUE for update
        // The tinyint operation number, always UPDATE_OPERATION_NUMBER for update
        // The integer merge case number, always 0 for update
        Metadata metadata = plannerContext.getMetadata();
        ImmutableList.Builder<Expression> rowBuilder = ImmutableList.builder();
        Assignments.Builder assignments = Assignments.builder();

        // Add column values to the rowBuilder - - the SET expression value for updated
        // columns, and the existing column value for non-updated columns
        for (int columnIndex = 0; columnIndex < mergeAnalysis.getDataColumnHandles().size(); columnIndex++) {
            ColumnHandle dataColumnHandle = mergeAnalysis.getDataColumnHandles().get(columnIndex);
            ColumnSchema columnSchema = mergeAnalysis.getDataColumnSchemas().get(columnIndex);
            int fieldNumber = mergeAnalysis.getColumnHandleFieldNumbers().get(dataColumnHandle);
            Symbol field = relationPlan.getFieldMappings().get(fieldNumber);
            int index = updatedColumnHandles.indexOf(dataColumnHandle);
            if (index >= 0) {
                // This column is updated...
                io.trino.sql.tree.Expression original = orderedColumnValues.get(index);
                subPlanBuilder = subqueryPlanner.handleSubqueries(subPlanBuilder, original, analysis.getSubqueries(node));
                Expression rewritten = coerceIfNecessary(plannerContext, getCharVarcharCoercion(session), analysis, original, subPlanBuilder.rewrite(original));

                // If the updated column is non-null, check that the value is not null
                if (mergeAnalysis.getNonNullableColumnHandles().contains(dataColumnHandle)) {
                    String columnName = columnSchema.getName();
                    rewritten = new Coalesce(rewritten, new Cast(failFunction(metadata, getCharVarcharCoercion(session), INVALID_ARGUMENTS, "NULL value not allowed for NOT NULL column: " + columnName), columnSchema.getType()));
                }
                rowBuilder.add(rewritten);
                assignments.put(field, rewritten);
            }
            else {
                // Get the non-updated column value from the table
                rowBuilder.add(field.toSymbolReference());
                assignments.putIdentity(field);
            }
        }

        io.trino.sql.tree.FieldReference rowIdReference = analysis.getRowIdField(mergeAnalysis.getTargetTable());
        assignments.putIdentity(relationPlan.getFieldMappings().get(rowIdReference.getFieldIndex()));

        // Add the "present" field
        rowBuilder.add(TRUE);

        // Add the operation number
        rowBuilder.add(new Constant(TINYINT, (long) UPDATE_OPERATION_NUMBER));

        // Add the merge case number
        rowBuilder.add(new Constant(INTEGER, 0L));

        // Finally, the merge row is complete
        Expression mergeRow = new Row(rowBuilder.build());

        List<io.trino.sql.tree.Expression> constraints = analysis.getCheckConstraints(table);
        if (!constraints.isEmpty()) {
            subPlanBuilder = subPlanBuilder.withNewRoot(new ProjectNode(
                    idAllocator.getNextId(),
                    subPlanBuilder.getRoot(),
                    assignments.build()));
            subPlanBuilder = addCheckConstraints(constraints, subPlanBuilder);
        }

        // Build the page, containing:
        // The write redistribution columns if any
        // For partitioned or bucketed tables, a long hash value column.
        // The rowId column for the row to be updated
        // The merge case RowBlock
        // The integer case number block, always 0 for update
        // The byte is_distinct block, always true for update
        Symbol rowIdSymbol = relationPlan.getFieldMappings().get(rowIdReference.getFieldIndex());
        Symbol mergeRowSymbol = symbolAllocator.newSymbol("merge_row", mergeAnalysis.getMergeRowType());
        Symbol caseNumberSymbol = symbolAllocator.newSymbol("case_number", INTEGER);
        Symbol isDistinctSymbol = symbolAllocator.newSymbol("is_distinct", BOOLEAN);

        Assignments.Builder projectionAssignmentsBuilder = Assignments.builder();

        // Copy the redistribution columns
        for (ColumnHandle column : mergeAnalysis.getRedistributionColumnHandles()) {
            int fieldIndex = requireNonNull(mergeAnalysis.getColumnHandleFieldNumbers().get(column), "Could not find fieldIndex for redistribution column");
            Symbol symbol = relationPlan.getFieldMappings().get(fieldIndex);
            projectionAssignmentsBuilder.putIdentity(symbol);
        }

        // Add the rest of the page columns: rowId, merge row, case number and is_distinct
        projectionAssignmentsBuilder.putIdentity(rowIdSymbol);
        projectionAssignmentsBuilder.put(mergeRowSymbol, mergeRow);
        projectionAssignmentsBuilder.put(caseNumberSymbol, new Constant(INTEGER, 0L));
        projectionAssignmentsBuilder.put(isDistinctSymbol, TRUE);

        ProjectNode projectNode = new ProjectNode(idAllocator.getNextId(), subPlanBuilder.getRoot(), projectionAssignmentsBuilder.build());

        return createMergePipeline(table, relationPlan, projectNode, rowIdSymbol, mergeRowSymbol);
    }

    private PlanBuilder addCheckConstraints(List<io.trino.sql.tree.Expression> constraints, PlanBuilder subPlanBuilder)
    {
        PlanBuilder constraintBuilder = subPlanBuilder.appendProjections(constraints, symbolAllocator, idAllocator);

        List<Expression> predicates = new ArrayList<>();
        for (io.trino.sql.tree.Expression constraint : constraints) {
            Expression symbol = constraintBuilder.translate(constraint).toSymbolReference();

            Expression predicate = ifExpression(
                    // When predicate evaluates to UNKNOWN (e.g. NULL > 100), it should not violate the check constraint.
                    new Coalesce(coerceIfNecessary(plannerContext, getCharVarcharCoercion(session), analysis, constraint, symbol), TRUE),
                    TRUE,
                    new Cast(failFunction(plannerContext.getMetadata(), getCharVarcharCoercion(session), CONSTRAINT_VIOLATION, "Check constraint violation: " + constraint), BOOLEAN));

            predicates.add(predicate);
        }

        return subPlanBuilder.withNewRoot(new FilterNode(idAllocator.getNextId(), constraintBuilder.getRoot(), and(predicates)));
    }

    public MergeWriterNode plan(Merge merge)
    {
        MergeAnalysis mergeAnalysis = analysis.getMergeAnalysis().orElseThrow(() -> new IllegalArgumentException("analysis.getMergeAnalysis() isn't present"));

        List<List<ColumnHandle>> mergeCaseColumnsHandles = mergeAnalysis.getMergeCaseColumnHandles();

        // Make the plan for the merge target table scan
        RelationPlan targetTablePlan = new RelationPlanner(analysis, symbolAllocator, idAllocator, lambdaDeclarationToSymbolMap, plannerContext, outerContext, session, recursiveSubqueries)
                .process(merge.getTarget());

        // Assign a unique id to every target table row
        Symbol targetUniqueIdSymbol = symbolAllocator.newSymbol("target_unique_id", BIGINT);
        RelationPlan planWithUniqueId = new RelationPlan(
                new AssignUniqueId(idAllocator.getNextId(), targetTablePlan.getRoot(), targetUniqueIdSymbol),
                mergeAnalysis.getTargetTableScope(),
                targetTablePlan.getFieldMappings(),
                outerContext);

        // Project the "present" column
        Assignments.Builder projections = Assignments.builder();
        projections.putIdentities(planWithUniqueId.getRoot().getOutputSymbols());

        Symbol presentColumn = symbolAllocator.newSymbol("present", BOOLEAN);
        projections.put(presentColumn, TRUE);

        RelationPlan planWithPresentColumn = new RelationPlan(
                new ProjectNode(idAllocator.getNextId(), planWithUniqueId.getRoot(), projections.build()),
                mergeAnalysis.getTargetTableScope(),
                planWithUniqueId.getFieldMappings(),
                outerContext);

        RelationPlan source = new RelationPlanner(analysis, symbolAllocator, idAllocator, lambdaDeclarationToSymbolMap, plannerContext, outerContext, session, recursiveSubqueries)
                .process(merge.getSource());

        // Assign a unique id to every source table row
        Symbol sourceUniqueIdSymbol = symbolAllocator.newSymbol("source_unique_id", BIGINT);
        RelationPlan sourcePlanWithUniqueId = new RelationPlan(
                new AssignUniqueId(idAllocator.getNextId(), source.getRoot(), sourceUniqueIdSymbol),
                source.getScope(),
                source.getFieldMappings(),
                outerContext);

        RelationPlan joinPlan = new RelationPlanner(analysis, symbolAllocator, idAllocator, lambdaDeclarationToSymbolMap, plannerContext, outerContext, session, recursiveSubqueries)
                .planJoin(merge.getPredicate(), Join.Type.RIGHT, mergeAnalysis.getJoinScope(), planWithPresentColumn, sourcePlanWithUniqueId, analysis.getSubqueries(merge)); // TODO: ir

        PlanBuilder subPlan = newPlanBuilder(joinPlan, analysis, lambdaDeclarationToSymbolMap, session, plannerContext, symbolAllocator);

        io.trino.sql.tree.FieldReference rowIdReference = analysis.getRowIdField(mergeAnalysis.getTargetTable());
        Symbol rowIdSymbol = planWithPresentColumn.getFieldMappings().get(rowIdReference.getFieldIndex());

        // Build the SearchedCaseExpression that creates the project merge_row
        Metadata metadata = plannerContext.getMetadata();
        List<ColumnSchema> dataColumnSchemas = mergeAnalysis.getDataColumnSchemas();
        ImmutableList.Builder<WhenClause> whenClauses = ImmutableList.builder();
        Map<ColumnHandle, io.trino.sql.tree.Expression> defaultColumnValues = mergeAnalysis.getDefaultColumnValues();
        Set<ColumnHandle> nonNullableColumnHandles = mergeAnalysis.getNonNullableColumnHandles();
        for (int caseNumber = 0; caseNumber < merge.getMergeCases().size(); caseNumber++) {
            MergeCase mergeCase = merge.getMergeCases().get(caseNumber);

            Optional<io.trino.sql.tree.Expression> casePredicate = Optional.empty();
            if (mergeCase.getExpression().isPresent()) {
                io.trino.sql.tree.Expression original = mergeCase.getExpression().get();
                casePredicate = Optional.of(original);
                subPlan = subqueryPlanner.handleSubqueries(subPlan, original, analysis.getSubqueries(merge));
            }

            ImmutableList.Builder<Expression> rowBuilder = ImmutableList.builder();
            Assignments.Builder assignments = Assignments.builder();
            List<ColumnHandle> mergeCaseSetColumns = mergeCaseColumnsHandles.get(caseNumber);
            for (ColumnHandle dataColumnHandle : mergeAnalysis.getDataColumnHandles()) {
                int index = mergeCaseSetColumns.indexOf(dataColumnHandle);
                int fieldNumber = mergeAnalysis.getColumnHandleFieldNumbers().get(dataColumnHandle);
                Symbol field = planWithPresentColumn.getFieldMappings().get(fieldNumber);
                if (index >= 0) {
                    io.trino.sql.tree.Expression setExpression = mergeCase.getSetExpressions().get(index);
                    subPlan = subqueryPlanner.handleSubqueries(subPlan, setExpression, analysis.getSubqueries(merge));
                    Expression rewritten = subPlan.rewrite(setExpression);
                    rewritten = coerceIfNecessary(plannerContext, getCharVarcharCoercion(session), analysis, setExpression, rewritten);
                    if (nonNullableColumnHandles.contains(dataColumnHandle)) {
                        ColumnSchema columnSchema = dataColumnSchemas.get(fieldNumber);
                        String columnName = columnSchema.getName();
                        rewritten = new Coalesce(rewritten, new Cast(failFunction(metadata, getCharVarcharCoercion(session), CONSTRAINT_VIOLATION, "NULL value not allowed for NOT NULL column: " + columnName), columnSchema.getType()));
                    }
                    rowBuilder.add(rewritten);
                    assignments.put(field, rewritten);
                }
                else {
                    Expression expression = field.toSymbolReference();
                    if (mergeCase instanceof MergeInsert) {
                        ColumnSchema columnSchema = dataColumnSchemas.get(fieldNumber);
                        if (defaultColumnValues.containsKey(dataColumnHandle)) {
                            io.trino.sql.tree.Expression defaultExpression = defaultColumnValues.get(dataColumnHandle);
                            expression = subPlan.rewrite(defaultExpression);
                            expression = noTruncationCast(metadata, plannerContext.getTypeManager(), getCharVarcharCoercion(session), symbolAllocator, expression, expression.type(), columnSchema.getType());
                        }
                        if (nonNullableColumnHandles.contains(dataColumnHandle)) {
                            String columnName = columnSchema.getName();
                            expression = new Coalesce(expression, new Cast(failFunction(metadata, getCharVarcharCoercion(session), CONSTRAINT_VIOLATION, "NULL value not allowed for NOT NULL column: " + columnName), columnSchema.getType()));
                        }
                    }

                    rowBuilder.add(expression);
                    assignments.put(field, expression);
                }
            }

            // Build the match condition for the MERGE case

            // Add a boolean column which is true if a target table row was matched
            rowBuilder.add(not(metadata, getCharVarcharCoercion(session), new IsNull(presentColumn.toSymbolReference())));

            // Add the operation number
            rowBuilder.add(new Constant(TINYINT, (long) getMergeCaseOperationNumber(mergeCase)));

            // Add the merge case number, needed by MarkDistinct
            rowBuilder.add(new Constant(INTEGER, (long) caseNumber));

            Expression condition = presentColumn.toSymbolReference();
            if (mergeCase instanceof MergeInsert) {
                condition = new IsNull(presentColumn.toSymbolReference());
            }

            if (casePredicate.isPresent()) {
                condition = and(
                        condition,
                        coerceIfNecessary(plannerContext, getCharVarcharCoercion(session), analysis, casePredicate.get(), subPlan.rewrite(casePredicate.get())));
            }

            whenClauses.add(new WhenClause(condition, new Row(rowBuilder.build())));

            List<io.trino.sql.tree.Expression> constraints = analysis.getCheckConstraints(mergeAnalysis.getTargetTable());
            if (!constraints.isEmpty()) {
                assignments.putIdentity(targetUniqueIdSymbol);
                assignments.putIdentity(sourceUniqueIdSymbol);
                assignments.putIdentity(presentColumn);
                assignments.putIdentity(rowIdSymbol);
                assignments.putIdentities(sourcePlanWithUniqueId.getFieldMappings());
                subPlan = subPlan.withNewRoot(new ProjectNode(
                        idAllocator.getNextId(),
                        subPlan.getRoot(),
                        assignments.build()));
                subPlan = addCheckConstraints(constraints, subPlan.withScope(targetTablePlan.getScope(), targetTablePlan.getFieldMappings()));
            }
        }

        Expression caseExpression = new Case(
                whenClauses.build(),
                new Constant(
                        RowType.anonymous(ImmutableList.<Type>builder()
                                .addAll(dataColumnSchemas.stream().map(ColumnSchema::getType).collect(toImmutableList()))
                                .add(BOOLEAN)
                                .add(TINYINT)
                                .add(INTEGER)
                                .build()),
                        null));

        Symbol mergeRowSymbol = symbolAllocator.newSymbol("merge_row", mergeAnalysis.getMergeRowType());
        Symbol caseNumberSymbol = symbolAllocator.newSymbol("case_number", INTEGER);

        // Project the partition symbols, the merge_row, the rowId, and the unique_id symbol
        Assignments.Builder projectionAssignmentsBuilder = Assignments.builder();
        for (ColumnHandle column : mergeAnalysis.getRedistributionColumnHandles()) {
            int fieldIndex = requireNonNull(mergeAnalysis.getColumnHandleFieldNumbers().get(column), "Could not find fieldIndex for redistribution column");
            Symbol symbol = planWithPresentColumn.getFieldMappings().get(fieldIndex);
            projectionAssignmentsBuilder.putIdentity(symbol);
        }

        // Assigns a unique id to each joined row
        // The target table unique_id for matches, and the source table unique_id for non-matches
        // Avoid the scenario where unique_id values become null after right join due to unmatched rows.
        // It can improve performance and parallelism when handling non-matches in a mark distinct operation.
        Symbol uniqueIdSymbol = symbolAllocator.newSymbol("unique_id", BIGINT);
        Expression uniqueIdExpression = new Coalesce(targetUniqueIdSymbol.toSymbolReference(), sourceUniqueIdSymbol.toSymbolReference());

        projectionAssignmentsBuilder.put(uniqueIdSymbol, uniqueIdExpression);
        projectionAssignmentsBuilder.putIdentity(rowIdSymbol);
        projectionAssignmentsBuilder.put(mergeRowSymbol, caseExpression);

        ProjectNode subPlanProject = new ProjectNode(
                idAllocator.getNextId(),
                subPlan.getRoot(),
                projectionAssignmentsBuilder.build());

        // Now add a column for the case_number, gotten from the merge_row
        ProjectNode project = new ProjectNode(
                idAllocator.getNextId(),
                subPlanProject,
                Assignments.builder()
                        .putIdentities(subPlanProject.getOutputSymbols())
                        .put(caseNumberSymbol, new FieldReference(mergeRowSymbol.toSymbolReference(), mergeAnalysis.getMergeRowType().getFields().size() - 1))
                        .build());

        // Mark distinct combinations of the unique_id value and the case_number
        Symbol isDistinctSymbol = symbolAllocator.newSymbol("is_distinct", BOOLEAN);
        MarkDistinctNode markDistinctNode = new MarkDistinctNode(idAllocator.getNextId(), project, isDistinctSymbol, ImmutableList.of(uniqueIdSymbol, caseNumberSymbol));

        // The unique_id which originates from either the source or target table will not be null
        // Raise an error if the unique_id/case_number combination was not distinct
        Expression filter = ifExpression(
                not(metadata, getCharVarcharCoercion(session), isDistinctSymbol.toSymbolReference()),
                new Cast(
                        failFunction(metadata, getCharVarcharCoercion(session), MERGE_TARGET_ROW_MULTIPLE_MATCHES, "One MERGE target table row matched more than one source row"),
                        BOOLEAN),
                TRUE);

        FilterNode filterNode = new FilterNode(idAllocator.getNextId(), markDistinctNode, filter);

        return createMergePipeline(merge.getTargetTable(), planWithPresentColumn, filterNode, rowIdSymbol, mergeRowSymbol);
    }

    private MergeWriterNode createMergePipeline(Table table, RelationPlan relationPlan, PlanNode planNode, Symbol rowIdSymbol, Symbol mergeRowSymbol)
    {
        TableHandle handle = analysis.getTableHandle(table);
        MergeAnalysis mergeAnalysis = analysis.getMergeAnalysis().orElseThrow();

        Metadata metadata = plannerContext.getMetadata();
        RowChangeParadigm paradigm = metadata.getRowChangeParadigm(session, handle);
        Type rowIdType = analysis.getType(analysis.getRowIdField(table));
        ImmutableList.Builder<Type> typesBuilder = ImmutableList.builder();
        ImmutableList.Builder<String> columnNamesBuilder = ImmutableList.builder();
        mergeAnalysis.getDataColumnSchemas().stream()
                .filter(columnSchema -> !columnSchema.isHidden())
                .forEach(columnSchema -> {
                    typesBuilder.add(columnSchema.getType());
                    columnNamesBuilder.add(columnSchema.getName());
                });
        MergeParadigmAndTypes mergeParadigmAndTypes = new MergeParadigmAndTypes(Optional.of(paradigm), typesBuilder.build(), columnNamesBuilder.build(), rowIdType);
        MergeTarget mergeTarget = new MergeTarget(
                handle,
                Optional.empty(),
                metadata.getTableName(session, handle).getSchemaTableName(),
                mergeParadigmAndTypes,
                findSourceTableHandles(planNode),
                mergeAnalysis.getUpdateCaseColumnHandles());

        ImmutableList.Builder<Symbol> columnSymbolsBuilder = ImmutableList.builder();
        for (ColumnHandle columnHandle : mergeAnalysis.getDataColumnHandles()) {
            int fieldIndex = requireNonNull(mergeAnalysis.getColumnHandleFieldNumbers().get(columnHandle), "Could not find field number for column handle");
            columnSymbolsBuilder.add(relationPlan.getFieldMappings().get(fieldIndex));
        }
        List<Symbol> columnSymbols = columnSymbolsBuilder.build();
        ImmutableList.Builder<Symbol> redistributionSymbolsBuilder = ImmutableList.builder();
        for (ColumnHandle columnHandle : mergeAnalysis.getRedistributionColumnHandles()) {
            int fieldIndex = requireNonNull(mergeAnalysis.getColumnHandleFieldNumbers().get(columnHandle), "Could not find field number for column handle");
            redistributionSymbolsBuilder.add(relationPlan.getFieldMappings().get(fieldIndex));
        }

        Symbol operationSymbol = symbolAllocator.newSymbol("operation", TINYINT);
        Symbol caseNumberSymbol = symbolAllocator.newSymbol("case_number", INTEGER);
        Symbol insertFromUpdateSymbol = symbolAllocator.newSymbol("insert_from_update", TINYINT);

        List<Symbol> projectedSymbols = ImmutableList.<Symbol>builder()
                .addAll(columnSymbols)
                .add(operationSymbol)
                .add(caseNumberSymbol)
                .add(rowIdSymbol)
                .add(insertFromUpdateSymbol)
                .build();

        MergeProcessorNode mergeProcessorNode = new MergeProcessorNode(
                idAllocator.getNextId(),
                planNode,
                mergeTarget,
                rowIdSymbol,
                mergeRowSymbol,
                columnSymbols,
                redistributionSymbolsBuilder.build(),
                projectedSymbols);

        Optional<PartitioningScheme> partitioningScheme = createMergePartitioningScheme(
                mergeAnalysis.getInsertLayout(),
                columnSymbols,
                mergeAnalysis.getInsertPartitioningArgumentIndexes(),
                mergeAnalysis.getUpdateLayout(),
                rowIdSymbol,
                operationSymbol);

        List<Symbol> outputs = ImmutableList.of(
                symbolAllocator.newSymbol("partialrows", BIGINT),
                symbolAllocator.newSymbol("fragment", VARBINARY));

        return new MergeWriterNode(
                idAllocator.getNextId(),
                mergeProcessorNode,
                mergeTarget,
                projectedSymbols,
                partitioningScheme,
                outputs);
    }

    private static List<TableHandle> findSourceTableHandles(PlanNode startNode)
    {
        return PlanNodeSearcher.searchFrom(startNode)
                .where(TableScanNode.class::isInstance)
                .findAll()
                .stream()
                .map(TableScanNode.class::cast)
                .map(TableScanNode::getTable)
                .collect(toImmutableList());
    }

    private static int getMergeCaseOperationNumber(MergeCase mergeCase)
    {
        if (mergeCase instanceof MergeInsert) {
            return INSERT_OPERATION_NUMBER;
        }
        if (mergeCase instanceof MergeUpdate) {
            return UPDATE_OPERATION_NUMBER;
        }
        if (mergeCase instanceof MergeDelete) {
            return DELETE_OPERATION_NUMBER;
        }
        throw new IllegalArgumentException("Unrecognized MergeCase: " + mergeCase);
    }

    public static Optional<PartitioningScheme> createMergePartitioningScheme(
            Optional<TableLayout> insertLayout,
            List<Symbol> symbols,
            List<Integer> insertPartitioningArgumentIndexes,
            Optional<PartitioningHandle> updateLayout,
            Symbol rowIdSymbol,
            Symbol operationSymbol)
    {
        if (insertLayout.isEmpty() && updateLayout.isEmpty()) {
            return Optional.empty();
        }

        Optional<PartitioningScheme> insertPartitioning = insertLayout.map(layout -> {
            List<Symbol> arguments = insertPartitioningArgumentIndexes.stream()
                    .map(symbols::get)
                    .collect(toImmutableList());

            return layout.getPartitioning()
                    .map(handle -> new PartitioningScheme(Partitioning.create(handle, arguments), symbols))
                    // empty connector partitioning handle means evenly partitioning on partitioning columns
                    .orElseGet(() -> new PartitioningScheme(Partitioning.create(FIXED_HASH_DISTRIBUTION, arguments), symbols));
        });

        Optional<PartitioningScheme> updatePartitioning = updateLayout.map(handle ->
                new PartitioningScheme(Partitioning.create(handle, ImmutableList.of(rowIdSymbol)), ImmutableList.of(rowIdSymbol)));

        PartitioningHandle partitioningHandle = new PartitioningHandle(
                Optional.empty(),
                Optional.empty(),
                new MergePartitioningHandle(insertPartitioning, updatePartitioning));

        List<Symbol> combinedSymbols = new ArrayList<>();
        combinedSymbols.add(operationSymbol);
        insertPartitioning.ifPresent(scheme -> combinedSymbols.addAll(partitioningSymbols(scheme)));
        updatePartitioning.ifPresent(scheme -> combinedSymbols.addAll(partitioningSymbols(scheme)));

        return Optional.of(new PartitioningScheme(Partitioning.create(partitioningHandle, combinedSymbols), combinedSymbols));
    }

    private static List<Symbol> partitioningSymbols(PartitioningScheme scheme)
    {
        return scheme.getPartitioning().getArguments().stream()
                .map(Partitioning.ArgumentBinding::getColumn)
                .collect(toImmutableList());
    }

    private static List<Symbol> computeOutputs(PlanBuilder builder, List<io.trino.sql.tree.Expression> outputExpressions)
    {
        ImmutableList.Builder<Symbol> outputSymbols = ImmutableList.builder();
        for (io.trino.sql.tree.Expression expression : outputExpressions) {
            outputSymbols.add(builder.translate(expression));
        }
        return outputSymbols.build();
    }

    private PlanBuilder planQueryBody(Query query)
    {
        RelationPlan relationPlan = new RelationPlanner(analysis, symbolAllocator, idAllocator, lambdaDeclarationToSymbolMap, plannerContext, outerContext, session, recursiveSubqueries)
                .process(query.getQueryBody(), null);

        return newPlanBuilder(relationPlan, analysis, lambdaDeclarationToSymbolMap, session, plannerContext, symbolAllocator);
    }

    private PlanBuilder planFrom(QuerySpecification node)
    {
        if (node.getFrom().isPresent()) {
            RelationPlan relationPlan = new RelationPlanner(analysis, symbolAllocator, idAllocator, lambdaDeclarationToSymbolMap, plannerContext, outerContext, session, recursiveSubqueries)
                    .process(node.getFrom().get(), null);
            return newPlanBuilder(relationPlan, analysis, lambdaDeclarationToSymbolMap, session, plannerContext, symbolAllocator);
        }

        return new PlanBuilder(
                new TranslationMap(outerContext, analysis.getImplicitFromScope(node), analysis, lambdaDeclarationToSymbolMap, ImmutableList.of(), session, plannerContext, symbolAllocator),
                new ValuesNode(idAllocator.getNextId(), 1));
    }

    private PlanBuilder filter(PlanBuilder subPlan, io.trino.sql.tree.Expression predicate, Node node)
    {
        if (predicate == null) {
            return subPlan;
        }

        subPlan = subqueryPlanner.handleSubqueries(subPlan, predicate, analysis.getSubqueries(node));

        return subPlan.withNewRoot(new FilterNode(idAllocator.getNextId(), subPlan.getRoot(), coerceIfNecessary(plannerContext, getCharVarcharCoercion(session), analysis, predicate, subPlan.rewrite(predicate))));
    }

    private PlanBuilder aggregate(PlanBuilder subPlan, QuerySpecification node)
    {
        if (!analysis.isAggregation(node)) {
            return subPlan;
        }

        ImmutableList.Builder<io.trino.sql.tree.Expression> inputBuilder = ImmutableList.builder();
        analysis.getAggregates(node).stream()
                .map(FunctionCall::getArguments)
                .flatMap(List::stream)
                .map(CallArgument::getValue)
                .filter(expression -> !(expression instanceof LambdaExpression)) // lambda expression is generated at execution time
                .forEach(inputBuilder::add);

        analysis.getAggregates(node).stream()
                .map(FunctionCall::getOrderBy)
                .map(NodeUtils::getSortItemsFromOrderBy)
                .flatMap(List::stream)
                .map(SortItem::getSortKey)
                .forEach(inputBuilder::add);

        // filter expressions need to be projected first
        analysis.getAggregates(node).stream()
                .map(FunctionCall::getFilter)
                .filter(Optional::isPresent)
                .map(Optional::get)
                .forEach(inputBuilder::add);

        GroupingSetAnalysis groupingSetAnalysis = analysis.getGroupingSets(node);
        inputBuilder.addAll(groupingSetAnalysis.getComplexExpressions());

        List<io.trino.sql.tree.Expression> inputs = inputBuilder.build();
        subPlan = subqueryPlanner.handleSubqueries(subPlan, inputs, analysis.getSubqueries(node));
        subPlan = subPlan.appendProjections(inputs, symbolAllocator, idAllocator);

        // Add projection to coerce inputs to their site-specific types.
        // This is important because the same lexical expression may need to be coerced
        // in different ways if it's referenced by multiple arguments to the window function.
        // For example, given v::integer,
        //    avg(v)
        // Needs to be rewritten as
        //    avg(CAST(v AS double))
        PlanAndMappings coercions = coerce(plannerContext.getTypeManager(), session, subPlan, inputs, analysis, idAllocator, symbolAllocator);
        subPlan = coercions.getSubPlan();

        boolean distinctGroupingSets = node.getGroupBy().isPresent() && node.getGroupBy().get().isDistinct();
        GroupingSetsPlan groupingSets = planGroupingSets(subPlan, distinctGroupingSets, groupingSetAnalysis);

        subPlan = planAggregation(groupingSets.getSubPlan(), groupingSets.getGroupingSets(), groupingSets.getGroupIdSymbol(), analysis.getAggregates(node), coercions::get);
        subPlan = relabelBack(subPlan, groupingSets.getRestoredKeys());
        subPlan = projectCollatedColumns(subPlan, groupingSets.getCollatedColumns());

        return planGroupingOperations(subPlan, node, groupingSets.getGroupIdSymbol(), groupingSets.getColumnOnlyGroupingSets());
    }

    private GroupingSetsPlan planGroupingSets(PlanBuilder subPlan, boolean distinctGroupingSets, GroupingSetAnalysis groupingSetAnalysis)
    {
        Map<Symbol, Symbol> groupingSetMappings = new LinkedHashMap<>();

        // A key compared under a SQL-session collation is grouped by a copy relabeled to it, and
        // the grouping column, which keeps its type, is the grouped copy relabeled back
        Map<FieldId, Type> fieldComparisonTypes = new HashMap<>();
        for (io.trino.sql.tree.Expression expression : groupingSetAnalysis.getOriginalExpressions()) {
            ResolvedField field = analysis.getColumnReferenceFields().get(NodeRef.of(expression));
            if (field != null) {
                analysis.getKeyComparisonType(expression).ifPresent(type -> fieldComparisonTypes.put(field.getFieldId(), type));
            }
        }
        Map<Symbol, io.trino.sql.ir.Expression> relabelings = new LinkedHashMap<>();
        Map<Symbol, Symbol> groupedKeys = new LinkedHashMap<>();

        // Compute a set of artificial columns that will contain the values of the original columns
        // filtered by whether the column is included in the grouping set
        // This will become the basis for the scope for any column references
        Symbol[] fields = new Symbol[subPlan.getTranslations().getFieldSymbols().size()];
        for (FieldId field : groupingSetAnalysis.getAllFields()) {
            Symbol input = subPlan.getTranslations().getFieldSymbols().get(field.getFieldIndex());
            Symbol output = symbolAllocator.newSymbol(input.name() + "_gid", input.type());
            fields[field.getFieldIndex()] = output;
            Type comparisonType = fieldComparisonTypes.get(field);
            if (comparisonType == null) {
                groupingSetMappings.put(output, input);
            }
            else {
                Symbol grouped = symbolAllocator.newSymbol(output.name(), comparisonType);
                groupingSetMappings.put(grouped, relabel(input, comparisonType, relabelings));
                groupedKeys.put(output, grouped);
            }
        }

        Map<ScopeAware<io.trino.sql.tree.Expression>, Symbol> complexExpressions = new LinkedHashMap<>();
        for (io.trino.sql.tree.Expression expression : groupingSetAnalysis.getComplexExpressions()) {
            if (!complexExpressions.containsKey(scopeAwareKey(expression, analysis, subPlan.getScope()))) {
                Symbol input = subPlan.translate(expression);
                Symbol output = symbolAllocator.newSymbol("gid", analysis.getType(expression));
                complexExpressions.put(scopeAwareKey(expression, analysis, subPlan.getScope()), output);
                Optional<Type> comparisonType = analysis.getKeyComparisonType(expression);
                if (comparisonType.isEmpty()) {
                    groupingSetMappings.put(output, input);
                }
                else {
                    Symbol grouped = symbolAllocator.newSymbol(output.name(), comparisonType.get());
                    groupingSetMappings.put(grouped, relabel(input, comparisonType.get(), relabelings));
                    groupedKeys.put(output, grouped);
                }
            }
        }

        // A column grouped only under a collation, as in GROUP BY x COLLATE c, is a grouping column:
        // its rows' keys are equal, so the group's key is one of its values, which, relabeled to the
        // column's type after the aggregation, is the column's value for the group (ISO/IEC 9075-2
        // 6.7)
        Map<Symbol, Symbol> collatedColumns = new LinkedHashMap<>();
        for (io.trino.sql.tree.Expression expression : groupingSetAnalysis.getComplexExpressions()) {
            if (expression instanceof CollateExpression collate) {
                ResolvedField field = analysis.getColumnReferenceFields().get(NodeRef.of(collate.getValue()));
                if (field != null && field.isLocal() && fields[field.getFieldId().getFieldIndex()] == null) {
                    int index = field.getFieldId().getFieldIndex();
                    Symbol input = subPlan.getTranslations().getFieldSymbols().get(index);
                    Symbol column = symbolAllocator.newSymbol(input.name() + "_gid", input.type());
                    fields[index] = column;
                    collatedColumns.put(column, complexExpressions.get(scopeAwareKey(expression, analysis, subPlan.getScope())));
                }
            }
        }
        if (!relabelings.isEmpty()) {
            subPlan = subPlan.withNewRoot(new ProjectNode(
                    idAllocator.getNextId(),
                    subPlan.getRoot(),
                    Assignments.builder().putIdentities(subPlan.getRoot().getOutputSymbols()).putAll(relabelings).build()));
        }

        // For the purpose of "distinct", we need to canonicalize column references that may have varying
        // syntactic forms (e.g., "t.a" vs "a"). Thus we need to enumerate grouping sets based on the underlying
        // fieldId associated with each column reference expression.

        // The catch is that simple group-by expressions can be arbitrary expressions (this is a departure from the SQL specification).
        // But, they don't affect the number of grouping sets or the behavior of "distinct" . We can compute all the candidate
        // grouping sets in terms of fieldId, dedup as appropriate and then cross-join them with the complex expressions.

        // This tracks the grouping sets before complex expressions are considered.
        // It's also used to compute the descriptors needed to implement grouping()
        List<Set<FieldId>> columnOnlyGroupingSets = enumerateGroupingSets(groupingSetAnalysis);
        if (distinctGroupingSets) {
            columnOnlyGroupingSets = columnOnlyGroupingSets.stream()
                    .distinct()
                    .collect(toImmutableList());
        }

        // translate from FieldIds to Symbols, grouped by the relabeled copies
        List<List<Symbol>> sets = columnOnlyGroupingSets.stream()
                .map(set -> set.stream()
                        .map(FieldId::getFieldIndex)
                        .map(index -> groupedKeys.getOrDefault(fields[index], fields[index]))
                        .collect(toImmutableList()))
                .collect(toImmutableList());

        // combine (cartesian product) with complex expressions
        List<Symbol> complexKeys = complexExpressions.values().stream()
                .map(symbol -> groupedKeys.getOrDefault(symbol, symbol))
                .collect(toImmutableList());
        List<List<Symbol>> groupingSets = sets.stream()
                .map(set -> ImmutableList.<Symbol>builder()
                        .addAll(set)
                        .addAll(complexKeys)
                        .build())
                .collect(toImmutableList());

        // Generate GroupIdNode (multiple grouping sets) or ProjectNode (single grouping set)
        PlanNode groupId;
        Optional<Symbol> groupIdSymbol = Optional.empty();
        if (groupingSets.size() > 1) {
            groupIdSymbol = Optional.of(symbolAllocator.newSymbol("groupId", BIGINT));
            groupId = new GroupIdNode(
                    idAllocator.getNextId(),
                    subPlan.getRoot(),
                    groupingSets,
                    groupingSetMappings,
                    subPlan.getRoot().getOutputSymbols(),
                    groupIdSymbol.get());
        }
        else {
            Assignments.Builder assignments = Assignments.builder();
            assignments.putIdentities(subPlan.getRoot().getOutputSymbols());
            groupingSetMappings.forEach((key, value) -> assignments.put(key, value.toSymbolReference()));

            groupId = new ProjectNode(idAllocator.getNextId(), subPlan.getRoot(), assignments.build());
        }

        subPlan = new PlanBuilder(
                subPlan.getTranslations()
                        .withNewMappings(complexExpressions, Arrays.asList(fields)),
                groupId);

        // the grouping columns are the grouped copies relabeled back, after the aggregation
        Map<Symbol, Symbol> restoredKeys = new LinkedHashMap<>();
        groupedKeys.forEach((output, grouped) -> restoredKeys.put(grouped, output));
        return new GroupingSetsPlan(subPlan, columnOnlyGroupingSets, groupingSets, groupIdSymbol, restoredKeys, collatedColumns);
    }

    private PlanBuilder planAggregation(PlanBuilder subPlan, List<List<Symbol>> groupingSets, Optional<Symbol> groupIdSymbol, List<FunctionCall> aggregates, Function<io.trino.sql.tree.Expression, Symbol> coercions)
    {
        ImmutableList.Builder<AggregationAssignment> aggregateMappingBuilder = ImmutableList.builder();

        // deduplicate based on scope-aware equality
        for (FunctionCall function : scopeAwareDistinct(subPlan, aggregates)) {
            Symbol symbol = symbolAllocator.newSymbol(function.getName().toString(), resultType(function));

            // TODO: for ORDER BY arguments, rewrite them such that they match the actual arguments to the function. This is necessary to maintain the semantics of DISTINCT + ORDER BY,
            //   which requires that ORDER BY be a subset of arguments
            //   What can happen currently is that if the argument requires a coercion, the argument will take a different input that the ORDER BY clause, which is undefined behavior
            Aggregation aggregation = new Aggregation(
                    analysis.getResolvedFunction(function).get(),
                    argumentsInSignatureOrder(function).stream()
                            .map(argument -> {
                                if (argument instanceof LambdaExpression) {
                                    return subPlan.rewrite(argument);
                                }
                                return coercions.apply(argument).toSymbolReference();
                            })
                            .collect(toImmutableList()),
                    function.isDistinct(),
                    function.getFilter().map(coercions),
                    function.getOrderBy().map(orderBy -> translateOrderingScheme(orderBy.getSortItems(), coercions)),
                    Optional.empty());

            aggregateMappingBuilder.add(new AggregationAssignment(symbol, function, aggregation));
        }
        List<AggregationAssignment> aggregateMappings = aggregateMappingBuilder.build();

        ImmutableSet.Builder<Integer> globalGroupingSets = ImmutableSet.builder();
        for (int i = 0; i < groupingSets.size(); i++) {
            if (groupingSets.get(i).isEmpty()) {
                globalGroupingSets.add(i);
            }
        }

        ImmutableSet.Builder<Symbol> groupingKeys = ImmutableSet.builder();
        groupingSets.stream()
                .flatMap(List::stream)
                .distinct()
                .forEach(groupingKeys::add);
        groupIdSymbol.ifPresent(groupingKeys::add);

        AggregationNode aggregationNode = new AggregationNode(
                idAllocator.getNextId(),
                subPlan.getRoot(),
                aggregateMappings.stream()
                        .collect(toImmutableMap(AggregationAssignment::getSymbol, AggregationAssignment::getRewritten)),
                groupingSets(
                        groupingKeys.build(),
                        groupingSets.size(),
                        globalGroupingSets.build()),
                ImmutableList.of(),
                AggregationNode.Step.SINGLE,
                groupIdSymbol);

        Map<ScopeAware<io.trino.sql.tree.Expression>, Symbol> mappings = new LinkedHashMap<>();
        PlanNode root = relabelCollations(
                aggregationNode,
                aggregateMappings.stream()
                        .collect(toImmutableMap(AggregationAssignment::getSymbol, AggregationAssignment::getAstExpression)),
                (expression, symbol) -> mappings.put(scopeAwareKey(expression, analysis, subPlan.getScope()), symbol));
        return new PlanBuilder(
                subPlan.getTranslations()
                        .withAdditionalMappings(ImmutableMap.copyOf(mappings)),
                root);
    }

    private <T extends io.trino.sql.tree.Expression> List<T> scopeAwareDistinct(PlanBuilder subPlan, List<T> expressions)
    {
        return expressions.stream()
                .map(function -> scopeAwareKey(function, analysis, subPlan.getScope()))
                .distinct()
                .map(ScopeAware::getNode)
                .collect(toImmutableList());
    }

    public static OrderingScheme translateOrderingScheme(List<SortItem> items, Function<io.trino.sql.tree.Expression, Symbol> coercions)
    {
        List<Symbol> coerced = items.stream()
                .map(SortItem::getSortKey)
                .map(coercions)
                .collect(toImmutableList());

        ImmutableList.Builder<Symbol> symbols = ImmutableList.builder();
        Map<Symbol, SortOrder> orders = new HashMap<>();
        for (int i = 0; i < coerced.size(); i++) {
            Symbol symbol = coerced.get(i);
            // for multiple sort items based on the same expression, retain the first one:
            // ORDER BY x DESC, x ASC, y --> ORDER BY x DESC, y
            if (!orders.containsKey(symbol)) {
                symbols.add(symbol);
                orders.put(symbol, sortItemToSortOrder(items.get(i)));
            }
        }

        return new OrderingScheme(symbols.build(), orders);
    }

    private static List<Set<FieldId>> enumerateGroupingSets(GroupingSetAnalysis groupingSetAnalysis)
    {
        List<List<Set<FieldId>>> partialSets = new ArrayList<>();

        for (List<Set<FieldId>> cube : groupingSetAnalysis.getCubes()) {
            List<Set<FieldId>> sets = Sets.powerSet(ImmutableSet.copyOf(cube)).stream()
                    .map(set -> set.stream()
                            .flatMap(Collection::stream)
                            .collect(toImmutableSet()))
                    .collect(toImmutableList());

            partialSets.add(sets);
        }

        for (List<Set<FieldId>> rollup : groupingSetAnalysis.getRollups()) {
            List<Set<FieldId>> sets = IntStream.rangeClosed(0, rollup.size())
                    .mapToObj(prefixLength -> rollup.subList(0, prefixLength).stream()
                            .flatMap(Collection::stream)
                            .collect(toImmutableSet()))
                    .collect(toImmutableList());

            partialSets.add(sets);
        }

        partialSets.addAll(groupingSetAnalysis.getOrdinarySets());

        if (partialSets.isEmpty()) {
            return ImmutableList.of(ImmutableSet.of());
        }

        // compute the cross product of the partial sets
        List<Set<FieldId>> allSets = new ArrayList<>();
        partialSets.getFirst()
                .stream()
                .map(ImmutableSet::copyOf)
                .forEach(allSets::add);

        for (int i = 1; i < partialSets.size(); i++) {
            List<Set<FieldId>> groupingSets = partialSets.get(i);
            List<Set<FieldId>> oldGroupingSetsCrossProduct = ImmutableList.copyOf(allSets);
            allSets.clear();
            for (Set<FieldId> existingSet : oldGroupingSetsCrossProduct) {
                for (Set<FieldId> groupingSet : groupingSets) {
                    Set<FieldId> concatenatedSet = ImmutableSet.<FieldId>builder()
                            .addAll(existingSet)
                            .addAll(groupingSet)
                            .build();
                    allSets.add(concatenatedSet);
                }
            }
        }

        return allSets;
    }

    private PlanBuilder planGroupingOperations(PlanBuilder subPlan, QuerySpecification node, Optional<Symbol> groupIdSymbol, List<Set<FieldId>> groupingSets)
    {
        if (analysis.getGroupingOperations(node).isEmpty()) {
            return subPlan;
        }

        List<Set<Integer>> descriptor = groupingSets.stream()
                .map(set -> set.stream()
                        .map(FieldId::getFieldIndex)
                        .collect(toImmutableSet()))
                .collect(toImmutableList());

        return subPlan.appendProjections(
                analysis.getGroupingOperations(node),
                symbolAllocator,
                idAllocator,
                (_, groupingOperation) -> rewriteGroupingOperation(groupingOperation, analysis.getType(groupingOperation), descriptor, analysis.getColumnReferenceFields(), groupIdSymbol, plannerContext.getMetadata(), session),
                (_, _) -> false);
    }

    private PlanBuilder planWindowFunctions(Node node, PlanBuilder subPlan, List<FunctionCall> windowFunctions)
    {
        if (windowFunctions.isEmpty()) {
            return subPlan;
        }

        // Need to preserve order of windows and window functions in each window to ensure deterministic query plans
        Map<ResolvedWindow, List<FunctionCall>> functions = scopeAwareDistinct(subPlan, windowFunctions)
                .stream()
                .collect(Collectors.groupingBy(analysis::getWindow, LinkedHashMap::new, toUnmodifiableList()));

        for (Entry<ResolvedWindow, List<FunctionCall>> entry : functions.entrySet()) {
            ResolvedWindow window = entry.getKey();
            List<FunctionCall> functionCalls = entry.getValue();

            // Pre-project inputs.
            // Predefined window parts (specified in WINDOW clause) can only use source symbols, and no output symbols.
            // It matters in case when this window planning takes place in ORDER BY clause, where both source and output
            // symbols are visible.
            // This issue is solved by analyzing window definitions in the source scope. After analysis, the expressions
            // are recorded as belonging to the source scope, and consequentially source symbols will be used to plan them.
            ImmutableList.Builder<io.trino.sql.tree.Expression> inputsBuilder = ImmutableList.<io.trino.sql.tree.Expression>builder()
                    .addAll(window.getPartitionBy())
                    .addAll(getSortItemsFromOrderBy(window.getOrderBy()).stream()
                            .map(SortItem::getSortKey)
                            .iterator());

            if (window.getFrame().isPresent()) {
                WindowFrame frame = window.getFrame().get();
                frame.getStart().getValue().ifPresent(inputsBuilder::add);

                if (frame.getEnd().isPresent()) {
                    frame.getEnd().get().getValue().ifPresent(inputsBuilder::add);
                }
            }

            for (FunctionCall windowFunction : functionCalls) {
                inputsBuilder.addAll(windowFunction.argumentValues().stream()
                        .filter(argument -> !(argument instanceof LambdaExpression)) // lambda expression is generated at execution time
                        .collect(Collectors.toList()));
                inputsBuilder.addAll(getSortItemsFromOrderBy(windowFunction.getOrderBy()).stream()
                        .map(SortItem::getSortKey)
                        .iterator());
            }

            List<io.trino.sql.tree.Expression> inputs = inputsBuilder.build();

            subPlan = subqueryPlanner.handleSubqueries(subPlan, inputs, analysis.getSubqueries(node));
            subPlan = subPlan.appendProjections(inputs, symbolAllocator, idAllocator);

            // Add projection to coerce inputs to their site-specific types.
            // This is important because the same lexical expression may need to be coerced
            // in different ways if it's referenced by multiple arguments to the window function.
            // For example, given v::integer,
            //    avg(v) OVER (ORDER BY v)
            // Needs to be rewritten as
            //    avg(CAST(v AS double)) OVER (ORDER BY v)
            PlanAndMappings coercions = coerce(plannerContext.getTypeManager(), session, subPlan, inputs, analysis, idAllocator, symbolAllocator);
            subPlan = coercions.getSubPlan();

            // For frame of type RANGE, append casts and functions necessary for frame bound calculations
            Optional<Symbol> frameStart = Optional.empty();
            Optional<Symbol> frameEnd = Optional.empty();
            Optional<Symbol> sortKeyCoercedForFrameStartComparison = Optional.empty();
            Optional<Symbol> sortKeyCoercedForFrameEndComparison = Optional.empty();

            if (window.getFrame().isPresent() && window.getFrame().get().getType() == RANGE) {
                Optional<io.trino.sql.tree.Expression> startValue = window.getFrame().get().getStart().getValue();
                Optional<io.trino.sql.tree.Expression> endValue = window.getFrame().get().getEnd().flatMap(FrameBound::getValue);
                // record sortKey coercions for reuse
                Map<Type, Symbol> sortKeyCoercions = new HashMap<>();

                // process frame start
                FrameBoundPlanAndSymbols plan = planFrameBound(subPlan, coercions, startValue, window, sortKeyCoercions);
                subPlan = plan.getSubPlan();
                frameStart = plan.getFrameBoundSymbol();
                sortKeyCoercedForFrameStartComparison = plan.getSortKeyCoercedForFrameBoundComparison();

                // process frame end
                plan = planFrameBound(subPlan, coercions, endValue, window, sortKeyCoercions);
                subPlan = plan.getSubPlan();
                frameEnd = plan.getFrameBoundSymbol();
                sortKeyCoercedForFrameEndComparison = plan.getSortKeyCoercedForFrameBoundComparison();
            }
            else if (window.getFrame().isPresent() && (window.getFrame().get().getType() == ROWS || window.getFrame().get().getType() == GROUPS)) {
                Optional<io.trino.sql.tree.Expression> startValue = window.getFrame().get().getStart().getValue();
                Optional<io.trino.sql.tree.Expression> endValue = window.getFrame().get().getEnd().flatMap(FrameBound::getValue);

                // process frame start
                FrameOffsetPlanAndSymbol plan = planFrameOffset(subPlan, startValue.map(coercions::get));
                subPlan = plan.getSubPlan();
                frameStart = plan.getFrameOffsetSymbol();

                // process frame end
                plan = planFrameOffset(subPlan, endValue.map(coercions::get));
                subPlan = plan.getSubPlan();
                frameEnd = plan.getFrameOffsetSymbol();
            }
            else if (window.getFrame().isPresent()) {
                throw new IllegalArgumentException("unexpected window frame type: " + window.getFrame().get().getType());
            }

            if (window.getFrame().isPresent() && window.getFrame().get().getPattern().isPresent()) {
                WindowFrame frame = window.getFrame().get();
                subPlan = subqueryPlanner.handleSubqueries(subPlan, extractPatternRecognitionExpressions(frame.getVariableDefinitions(), frame.getMeasures()), analysis.getSubqueries(node));
                subPlan = planPatternRecognition(subPlan, functionCalls, window, coercions, frameEnd);
            }
            else {
                subPlan = planWindow(subPlan, functionCalls, window, coercions, frameStart, sortKeyCoercedForFrameStartComparison, frameEnd, sortKeyCoercedForFrameEndComparison);
            }
        }

        return subPlan;
    }

    private FrameBoundPlanAndSymbols planFrameBound(PlanBuilder subPlan, PlanAndMappings coercions, Optional<io.trino.sql.tree.Expression> frameOffset, ResolvedWindow window, Map<Type, Symbol> sortKeyCoercions)
    {
        Optional<ResolvedFunction> frameBoundCalculationFunction = frameOffset.map(analysis::getFrameBoundCalculation);

        // Empty frameBoundCalculationFunction indicates that frame bound type is CURRENT ROW or UNBOUNDED.
        // Handling it doesn't require any additional symbols.
        if (frameBoundCalculationFunction.isEmpty()) {
            return new FrameBoundPlanAndSymbols(subPlan, Optional.empty(), Optional.empty());
        }

        // Present frameBoundCalculationFunction indicates that frame bound type is <expression> PRECEDING or <expression> FOLLOWING.
        // It requires adding certain projections to the plan so that the operator can determine frame bounds.

        // First, append filter to validate offset values. They mustn't be negative or null.
        Symbol offsetSymbol = coercions.get(frameOffset.get());
        Expression zeroOffset = zeroOfType(offsetSymbol.type());
        Expression predicate = ifExpression(
                comparison(plannerContext.getMetadata(),
                        getCharVarcharCoercion(session),
                        GREATER_THAN_OR_EQUAL,
                        offsetSymbol.toSymbolReference(),
                        zeroOffset),
                TRUE,
                new Cast(
                        failFunction(plannerContext.getMetadata(), getCharVarcharCoercion(session), INVALID_WINDOW_FRAME, "Window frame offset value must not be negative or null"),
                        BOOLEAN));
        subPlan = subPlan.withNewRoot(new FilterNode(
                idAllocator.getNextId(),
                subPlan.getRoot(),
                predicate));

        // Then, coerce the sortKey so that we can add / subtract the offset.
        // Note: for that we cannot rely on the usual mechanism of using the coerce() method. The coerce() method can only handle one coercion for a node,
        // while the sortKey node might require several different coercions, e.g. one for frame start and one for frame end.
        io.trino.sql.tree.Expression sortKey = getOnlyElement(window.getOrderBy().orElseThrow().getSortItems()).getSortKey();
        Symbol sortKeyCoercedForFrameBoundCalculation = coercions.get(sortKey);
        Optional<Type> coercion = frameOffset.map(analysis::getSortKeyCoercionForFrameBoundCalculation);
        if (coercion.isPresent()) {
            Type expectedType = coercion.get();
            Symbol alreadyCoerced = sortKeyCoercions.get(expectedType);
            if (alreadyCoerced != null) {
                sortKeyCoercedForFrameBoundCalculation = alreadyCoerced;
            }
            else {
                Expression cast = cast(plannerContext.getTypeManager(), getCharVarcharCoercion(session), coercions.get(sortKey).toSymbolReference(), expectedType);
                sortKeyCoercedForFrameBoundCalculation = symbolAllocator.newSymbol(cast);
                sortKeyCoercions.put(expectedType, sortKeyCoercedForFrameBoundCalculation);
                subPlan = subPlan.withNewRoot(new ProjectNode(
                        idAllocator.getNextId(),
                        subPlan.getRoot(),
                        Assignments.builder()
                                .putIdentities(subPlan.getRoot().getOutputSymbols())
                                .put(sortKeyCoercedForFrameBoundCalculation, cast)
                                .build()));
            }
        }

        // Next, pre-project the function which combines sortKey with the offset.
        // Note: if frameOffset needs a coercion, it was added before by a call to coerce() method.
        ResolvedFunction function = frameBoundCalculationFunction.get();
        Expression functionCall = new Call(
                function,
                ImmutableList.of(
                        sortKeyCoercedForFrameBoundCalculation.toSymbolReference(),
                        offsetSymbol.toSymbolReference()));
        Symbol frameBoundSymbol = symbolAllocator.newSymbol(functionCall);
        subPlan = subPlan.withNewRoot(new ProjectNode(
                idAllocator.getNextId(),
                subPlan.getRoot(),
                Assignments.builder()
                        .putIdentities(subPlan.getRoot().getOutputSymbols())
                        .put(frameBoundSymbol, functionCall)
                        .build()));

        // Finally, coerce the sortKey to the type of frameBound so that the operator can perform comparisons on them
        Optional<Symbol> sortKeyCoercedForFrameBoundComparison = Optional.of(coercions.get(sortKey));
        coercion = frameOffset.map(analysis::getSortKeyCoercionForFrameBoundComparison);
        if (coercion.isPresent()) {
            Type expectedType = coercion.get();
            Symbol alreadyCoerced = sortKeyCoercions.get(expectedType);
            if (alreadyCoerced != null) {
                sortKeyCoercedForFrameBoundComparison = Optional.of(alreadyCoerced);
            }
            else {
                Expression cast = cast(plannerContext.getTypeManager(), getCharVarcharCoercion(session), coercions.get(sortKey).toSymbolReference(), expectedType);
                Symbol castSymbol = symbolAllocator.newSymbol(cast);
                sortKeyCoercions.put(expectedType, castSymbol);
                subPlan = subPlan.withNewRoot(new ProjectNode(
                        idAllocator.getNextId(),
                        subPlan.getRoot(),
                        Assignments.builder()
                                .putIdentities(subPlan.getRoot().getOutputSymbols())
                                .put(castSymbol, cast)
                                .build()));
                sortKeyCoercedForFrameBoundComparison = Optional.of(castSymbol);
            }
        }

        return new FrameBoundPlanAndSymbols(subPlan, Optional.of(frameBoundSymbol), sortKeyCoercedForFrameBoundComparison);
    }

    private FrameOffsetPlanAndSymbol planFrameOffset(PlanBuilder subPlan, Optional<Symbol> frameOffset)
    {
        if (frameOffset.isEmpty()) {
            return new FrameOffsetPlanAndSymbol(subPlan, Optional.empty());
        }

        Symbol offsetSymbol = frameOffset.get();
        Type offsetType = offsetSymbol.type();

        // Append filter to validate offset values. They mustn't be negative or null.
        Expression zeroOffset = zeroOfType(offsetType);
        Expression predicate = ifExpression(
                comparison(plannerContext.getMetadata(), getCharVarcharCoercion(session), GREATER_THAN_OR_EQUAL, offsetSymbol.toSymbolReference(), zeroOffset),
                TRUE,
                new Cast(
                        failFunction(plannerContext.getMetadata(), getCharVarcharCoercion(session), INVALID_WINDOW_FRAME, "Window frame offset value must not be negative or null"),
                        BOOLEAN));
        subPlan = subPlan.withNewRoot(new FilterNode(
                idAllocator.getNextId(),
                subPlan.getRoot(),
                predicate));

        if (offsetType.equals(BIGINT)) {
            return new FrameOffsetPlanAndSymbol(subPlan, Optional.of(offsetSymbol));
        }

        Expression offsetToBigint;

        if (offsetType instanceof DecimalType decimalType && !decimalType.isShort()) {
            int actualPrecision = decimalType.getPrecision();

            if (actualPrecision < MAX_BIGINT_PRECISION) {
                offsetToBigint = cast(plannerContext.getTypeManager(), getCharVarcharCoercion(session), offsetSymbol.toSymbolReference(), BIGINT);
            }
            else if (actualPrecision > MAX_BIGINT_PRECISION) {
                // If the offset value exceeds max bigint, it implies that the frame bound falls beyond the partition bound.
                // In such case, the frame bound is set to the partition bound. Passing max bigint as the offset value has
                // the same effect. The offset value can be truncated to max bigint for the purpose of cast.
                offsetToBigint = new Constant(BIGINT, Long.MAX_VALUE);
            }
            else {
                offsetToBigint = ifExpression(
                        comparison(plannerContext.getMetadata(), getCharVarcharCoercion(session), LESS_THAN_OR_EQUAL, offsetSymbol.toSymbolReference(), new Constant(decimalType, Int128.valueOf(Long.MAX_VALUE))),
                        cast(plannerContext.getTypeManager(), getCharVarcharCoercion(session), offsetSymbol.toSymbolReference(), BIGINT),
                        new Constant(BIGINT, Long.MAX_VALUE));
            }
        }
        else {
            offsetToBigint = cast(plannerContext.getTypeManager(), getCharVarcharCoercion(session), offsetSymbol.toSymbolReference(), BIGINT);
        }

        Symbol coercedOffsetSymbol = symbolAllocator.newSymbol(offsetToBigint);
        subPlan = subPlan.withNewRoot(new ProjectNode(
                idAllocator.getNextId(),
                subPlan.getRoot(),
                Assignments.builder()
                        .putIdentities(subPlan.getRoot().getOutputSymbols())
                        .put(coercedOffsetSymbol, offsetToBigint)
                        .build()));

        return new FrameOffsetPlanAndSymbol(subPlan, Optional.of(coercedOffsetSymbol));
    }

    private static Expression zeroOfType(Type type)
    {
        if (type instanceof IntervalDayTimeType intervalType) {
            return intervalType.isShort() ? new Constant(type, 0L) : new Constant(type, new LongInterval(0, 0));
        }

        if (type.equals(BIGINT) ||
                type.equals(INTEGER) ||
                type.equals(SMALLINT) ||
                type.equals(TINYINT) ||
                type instanceof IntervalYearMonthType) {
            return new Constant(type, 0L);
        }

        if (type.equals(DOUBLE)) {
            return new Constant(DOUBLE, 0.0);
        }

        if (type instanceof DecimalType decimal) {
            if (decimal.isShort()) {
                return new Constant(type, 0L);
            }

            return new Constant(type, Int128.valueOf(0));
        }

        if (type.equals(REAL)) {
            return new Constant(type, Reals.toReal(0));
        }

        throw new IllegalArgumentException("unexpected type: " + type);
    }

    private PlanBuilder planWindow(
            PlanBuilder subPlan,
            List<FunctionCall> windowFunctions,
            ResolvedWindow window,
            PlanAndMappings coercions,
            Optional<Symbol> frameStartSymbol,
            Optional<Symbol> sortKeyCoercedForFrameStartComparison,
            Optional<Symbol> frameEndSymbol,
            Optional<Symbol> sortKeyCoercedForFrameEndComparison)
    {
        WindowFrameType frameType = WindowFrameType.RANGE;
        FrameBoundType frameStartType = FrameBoundType.UNBOUNDED_PRECEDING;
        FrameBoundType frameEndType = CURRENT_ROW;
        FrameExclusion frameExclusion = FrameExclusion.NO_OTHERS;

        if (window.getFrame().isPresent()) {
            WindowFrame frame = window.getFrame().get();
            frameType = mapWindowFrameType(frame.getType());

            frameStartType = mapFrameBoundType(frame.getStart().getType());

            if (frame.getEnd().isPresent()) {
                frameEndType = mapFrameBoundType(frame.getEnd().get().getType());
            }

            frameExclusion = mapFrameExclusion(frame.getExclusion());
        }

        DataOrganizationSpecification specification = planWindowSpecification(window.getPartitionBy(), window.getOrderBy(), coercions::get);

        // Rewrite frame bounds in terms of pre-projected inputs
        WindowNode.Frame frame = new WindowNode.Frame(
                frameType,
                frameStartType,
                frameStartSymbol,
                sortKeyCoercedForFrameStartComparison,
                frameEndType,
                frameEndSymbol,
                sortKeyCoercedForFrameEndComparison,
                frameExclusion);

        ImmutableMap.Builder<ScopeAware<io.trino.sql.tree.Expression>, Symbol> mappings = ImmutableMap.builder();
        ImmutableMap.Builder<Symbol, WindowNode.Function> functions = ImmutableMap.builder();
        ImmutableMap.Builder<Symbol, io.trino.sql.tree.Expression> calls = ImmutableMap.builder();

        for (FunctionCall windowFunction : windowFunctions) {
            Symbol newSymbol = symbolAllocator.newSymbol(windowFunction.getName().toString(), resultType(windowFunction));

            NullTreatment nullTreatment = windowFunction.getNullTreatment()
                    .orElse(NullTreatment.RESPECT);

            WindowNode.Function function = new WindowNode.Function(
                    analysis.getResolvedFunction(windowFunction).get(),
                    argumentsInSignatureOrder(windowFunction).stream()
                            .map(argument -> {
                                if (argument instanceof LambdaExpression) {
                                    return subPlan.rewrite(argument);
                                }
                                return coercions.get(argument).toSymbolReference();
                            })
                            .collect(toImmutableList()),
                    windowFunction.getOrderBy().map(orderBy -> translateOrderingScheme(orderBy.getSortItems(), coercions::get)),
                    frame,
                    nullTreatment == NullTreatment.IGNORE,
                    windowFunction.isDistinct());

            functions.put(newSymbol, function);
            calls.put(newSymbol, windowFunction);
        }

        // create window node
        WindowNode windowNode = new WindowNode(
                idAllocator.getNextId(),
                subPlan.getRoot(),
                specification,
                functions.buildOrThrow(),
                ImmutableSet.of(),
                0);
        PlanNode root = relabelCollations(windowNode, calls.buildOrThrow(), (expression, symbol) -> mappings.put(scopeAwareKey(expression, analysis, subPlan.getScope()), symbol));
        return new PlanBuilder(
                subPlan.getTranslations()
                        .withAdditionalMappings(mappings.buildOrThrow()),
                root);
    }

    private static WindowFrameType mapWindowFrameType(WindowFrame.Type type)
    {
        return switch (type) {
            case RANGE -> WindowFrameType.RANGE;
            case ROWS -> WindowFrameType.ROWS;
            case GROUPS -> WindowFrameType.GROUPS;
        };
    }

    private static FrameBoundType mapFrameBoundType(FrameBound.Type type)
    {
        return switch (type) {
            case UNBOUNDED_PRECEDING -> FrameBoundType.UNBOUNDED_PRECEDING;
            case PRECEDING -> FrameBoundType.PRECEDING;
            case CURRENT_ROW -> CURRENT_ROW;
            case FOLLOWING -> FrameBoundType.FOLLOWING;
            case UNBOUNDED_FOLLOWING -> FrameBoundType.UNBOUNDED_FOLLOWING;
        };
    }

    private static FrameExclusion mapFrameExclusion(WindowFrame.Exclusion exclusion)
    {
        return switch (exclusion) {
            case CURRENT_ROW -> FrameExclusion.CURRENT_ROW;
            case GROUP -> FrameExclusion.GROUP;
            case TIES -> FrameExclusion.TIES;
            case NO_OTHERS -> FrameExclusion.NO_OTHERS;
        };
    }

    private PlanBuilder planPatternRecognition(
            PlanBuilder subPlan,
            List<FunctionCall> windowFunctions,
            ResolvedWindow window,
            PlanAndMappings coercions,
            Optional<Symbol> frameEndSymbol)
    {
        DataOrganizationSpecification specification = planWindowSpecification(window.getPartitionBy(), window.getOrderBy(), coercions::get);

        // in window frame with pattern recognition, the frame extent is specified as `ROWS BETWEEN CURRENT ROW AND ... `
        WindowFrame frame = window.getFrame().orElseThrow();
        FrameBound frameEnd = frame.getEnd().orElseThrow();
        WindowNode.Frame baseFrame = new WindowNode.Frame(
                WindowFrameType.ROWS,
                CURRENT_ROW,
                Optional.empty(),
                Optional.empty(),
                mapFrameBoundType(frameEnd.getType()),
                frameEndSymbol,
                Optional.empty(),
                // pattern recognition does not allow frame exclusion
                FrameExclusion.NO_OTHERS);

        ImmutableMap.Builder<ScopeAware<io.trino.sql.tree.Expression>, Symbol> mappings = ImmutableMap.builder();
        ImmutableMap.Builder<Symbol, WindowNode.Function> functions = ImmutableMap.builder();
        ImmutableMap.Builder<Symbol, io.trino.sql.tree.Expression> calls = ImmutableMap.builder();

        for (FunctionCall windowFunction : windowFunctions) {
            Symbol newSymbol = symbolAllocator.newSymbol(windowFunction.getName().toString(), resultType(windowFunction));

            NullTreatment nullTreatment = windowFunction.getNullTreatment()
                    .orElse(NullTreatment.RESPECT);

            WindowNode.Function function = new WindowNode.Function(
                    analysis.getResolvedFunction(windowFunction).get(),
                    argumentsInSignatureOrder(windowFunction).stream()
                            .map(argument -> {
                                if (argument instanceof LambdaExpression) {
                                    return subPlan.rewrite(argument);
                                }
                                return coercions.get(argument).toSymbolReference();
                            })
                            .collect(toImmutableList()),
                    Optional.empty(),
                    baseFrame,
                    nullTreatment == NullTreatment.IGNORE,
                    false);

            functions.put(newSymbol, function);
            calls.put(newSymbol, windowFunction);
        }

        PatternRecognitionComponents components = new RelationPlanner(analysis, symbolAllocator, idAllocator, lambdaDeclarationToSymbolMap, plannerContext, outerContext, session, recursiveSubqueries)
                .planPatternRecognitionComponents(
                        subPlan.getTranslations(),
                        frame.getSubsets(),
                        ImmutableList.of(),
                        frame.getAfterMatchSkipTo(),
                        frame.getPatternSearchMode(),
                        frame.getPattern().orElseThrow(),
                        frame.getVariableDefinitions());

        // create pattern recognition node
        PlanNode patternRecognition = new PatternRecognitionNode(
                idAllocator.getNextId(),
                subPlan.getRoot(),
                specification,
                ImmutableSet.of(),
                0,
                functions.buildOrThrow(),
                components.getMeasures(),
                Optional.of(baseFrame),
                WINDOW,
                components.getSkipToLabels(),
                components.getSkipToPosition(),
                components.isInitial(),
                components.getPattern(),
                components.getVariableDefinitions());
        PlanNode root = relabelCollations(patternRecognition, calls.buildOrThrow(), (expression, symbol) -> mappings.put(scopeAwareKey(expression, analysis, subPlan.getScope()), symbol));
        return new PlanBuilder(
                subPlan.getTranslations()
                        .withAdditionalMappings(mappings.buildOrThrow()),
                root);
    }

    // The type an aggregation or window function returns. The analysis types a string result in
    // the collation of its arguments, while the function returns its declared type.
    private Type resultType(FunctionCall call)
    {
        return analysis.getResolvedFunction(call).orElseThrow().signature().getReturnType();
    }

    // Projects the results of aggregation or window functions whose analyzed type is in another
    // collation than the function returns, by relabeling them, and maps each call to its result
    private PlanNode relabelCollations(PlanNode node, Map<Symbol, io.trino.sql.tree.Expression> calls, BiConsumer<io.trino.sql.tree.Expression, Symbol> mapping)
    {
        Assignments.Builder assignments = Assignments.builder().putIdentities(node.getOutputSymbols());
        boolean relabeled = false;
        for (Map.Entry<Symbol, io.trino.sql.tree.Expression> entry : calls.entrySet()) {
            Symbol symbol = entry.getKey();
            Type analyzed = analysis.getType(entry.getValue());
            if (analyzed.equals(symbol.type())) {
                mapping.accept(entry.getValue(), symbol);
                continue;
            }
            Symbol result = symbolAllocator.newSymbol(symbol.name(), analyzed);
            assignments.put(result, cast(plannerContext.getTypeManager(), getCharVarcharCoercion(session), symbol.toSymbolReference(), analyzed));
            mapping.accept(entry.getValue(), result);
            relabeled = true;
        }
        if (!relabeled) {
            return node;
        }
        return new ProjectNode(idAllocator.getNextId(), node, assignments.build());
    }

    public static DataOrganizationSpecification planWindowSpecification(List<io.trino.sql.tree.Expression> partitionBy, Optional<OrderBy> orderBy, Function<io.trino.sql.tree.Expression, Symbol> expressionRewrite)
    {
        // Rewrite PARTITION BY
        ImmutableList.Builder<Symbol> partitionBySymbols = ImmutableList.builder();
        for (io.trino.sql.tree.Expression expression : partitionBy) {
            partitionBySymbols.add(expressionRewrite.apply(expression));
        }

        // Rewrite ORDER BY
        LinkedHashMap<Symbol, SortOrder> orderings = new LinkedHashMap<>();
        for (SortItem item : getSortItemsFromOrderBy(orderBy)) {
            Symbol symbol = expressionRewrite.apply(item.getSortKey());
            // don't override existing keys, i.e. when "ORDER BY a ASC, a DESC" is specified
            orderings.putIfAbsent(symbol, sortItemToSortOrder(item));
        }

        Optional<OrderingScheme> orderingScheme = Optional.empty();
        if (!orderings.isEmpty()) {
            orderingScheme = Optional.of(new OrderingScheme(ImmutableList.copyOf(orderings.keySet()), orderings));
        }

        return new DataOrganizationSpecification(partitionBySymbols.build(), orderingScheme);
    }

    private PlanBuilder planWindowMeasures(Node node, PlanBuilder subPlan, List<WindowOperation> windowMeasures)
    {
        if (windowMeasures.isEmpty()) {
            return subPlan;
        }

        for (WindowOperation windowMeasure : scopeAwareDistinct(subPlan, windowMeasures)) {
            ResolvedWindow window = analysis.getWindow(windowMeasure);
            checkState(window != null, "no resolved window for: %s", windowMeasure);

            // pre-project inputs
            ImmutableList.Builder<io.trino.sql.tree.Expression> inputsBuilder = ImmutableList.<io.trino.sql.tree.Expression>builder()
                    .addAll(window.getPartitionBy())
                    .addAll(getSortItemsFromOrderBy(window.getOrderBy()).stream()
                            .map(SortItem::getSortKey)
                            .iterator());
            WindowFrame frame = window.getFrame().orElseThrow();
            Optional<io.trino.sql.tree.Expression> endValue = frame.getEnd().orElseThrow().getValue();

            List<io.trino.sql.tree.Expression> inputs = inputsBuilder.build();

            subPlan = subqueryPlanner.handleSubqueries(subPlan, inputs, analysis.getSubqueries(node));
            subPlan = subPlan.appendProjections(inputs, symbolAllocator, idAllocator);

            // Add projection to coerce the keys, such as to a SQL-session collation they are compared under
            PlanAndMappings coercions = coerce(plannerContext.getTypeManager(), session, subPlan, inputs, analysis, idAllocator, symbolAllocator);
            subPlan = coercions.getSubPlan();

            // Add projection for frame end, since WindowNode expects a symbol and does not support literals
            // We don't use appendProjects because we don't want a mapping to be added for the literal
            Optional<Symbol> endValueSymbol = Optional.empty();
            if (endValue.isPresent()) {
                io.trino.sql.tree.Expression expression = endValue.get();
                Assignments.Builder assignments = Assignments.builder();
                assignments.putIdentities(subPlan.getRoot().getOutputSymbols());
                Symbol symbol = symbolAllocator.newSymbol("end", analysis.getType(expression));
                assignments.put(symbol, subPlan.rewrite(expression));

                endValueSymbol = Optional.of(symbol);
                subPlan = subPlan.withNewRoot(new ProjectNode(idAllocator.getNextId(), subPlan.getRoot(), assignments.build()));
            }

            // process frame end
            FrameOffsetPlanAndSymbol plan = planFrameOffset(subPlan, endValueSymbol);
            subPlan = plan.getSubPlan();
            Optional<Symbol> frameEnd = plan.getFrameOffsetSymbol();

            subPlan = subqueryPlanner.handleSubqueries(subPlan, extractPatternRecognitionExpressions(frame.getVariableDefinitions(), frame.getMeasures()), analysis.getSubqueries(node));
            subPlan = planPatternRecognition(subPlan, windowMeasure, window, coercions, frameEnd);
        }

        return subPlan;
    }

    public static List<io.trino.sql.tree.Expression> extractPatternRecognitionExpressions(List<VariableDefinition> variableDefinitions, List<MeasureDefinition> measureDefinitions)
    {
        ImmutableList.Builder<io.trino.sql.tree.Expression> expressions = ImmutableList.builder();

        variableDefinitions.stream()
                .map(VariableDefinition::getExpression)
                .forEach(expressions::add);

        measureDefinitions.stream()
                .map(MeasureDefinition::getExpression)
                .forEach(expressions::add);

        return expressions.build();
    }

    private PlanBuilder planPatternRecognition(
            PlanBuilder subPlan,
            WindowOperation windowMeasure,
            ResolvedWindow window,
            PlanAndMappings coercions,
            Optional<Symbol> frameEndSymbol)
    {
        DataOrganizationSpecification specification = planWindowSpecification(window.getPartitionBy(), window.getOrderBy(), coercions::get);

        // in window frame with pattern recognition, the frame extent is specified as `ROWS BETWEEN CURRENT ROW AND ... `
        WindowFrame frame = window.getFrame().orElseThrow();
        FrameBound frameEnd = frame.getEnd().orElseThrow();
        WindowNode.Frame baseFrame = new WindowNode.Frame(
                WindowFrameType.ROWS,
                CURRENT_ROW,
                Optional.empty(),
                Optional.empty(),
                mapFrameBoundType(frameEnd.getType()),
                frameEndSymbol,
                Optional.empty(),
                // pattern recognition does not allow frame exclusion
                FrameExclusion.NO_OTHERS);

        PatternRecognitionComponents components = new RelationPlanner(analysis, symbolAllocator, idAllocator, lambdaDeclarationToSymbolMap, plannerContext, outerContext, session, recursiveSubqueries)
                .planPatternRecognitionComponents(
                        subPlan.getTranslations(),
                        frame.getSubsets(),
                        ImmutableList.of(analysis.getMeasureDefinition(windowMeasure)),
                        frame.getAfterMatchSkipTo(),
                        frame.getPatternSearchMode(),
                        frame.getPattern().orElseThrow(),
                        frame.getVariableDefinitions());

        Symbol measureSymbol = getOnlyElement(components.getMeasures().keySet());

        // create pattern recognition node
        return new PlanBuilder(
                subPlan.getTranslations()
                        .withAdditionalMappings(ImmutableMap.of(scopeAwareKey(windowMeasure, analysis, subPlan.getScope()), measureSymbol)),
                new PatternRecognitionNode(
                        idAllocator.getNextId(),
                        subPlan.getRoot(),
                        specification,
                        ImmutableSet.of(),
                        0,
                        ImmutableMap.of(),
                        components.getMeasures(),
                        Optional.of(baseFrame),
                        WINDOW,
                        components.getSkipToLabels(),
                        components.getSkipToPosition(),
                        components.isInitial(),
                        components.getPattern(),
                        components.getVariableDefinitions()));
    }

    /**
     * Creates a projection with any additional coercions by identity of the provided expressions.
     *
     * @return the new subplan and a mapping of each expression to the symbol representing the coercion or an existing symbol if a coercion wasn't needed
     */
    public static PlanAndMappings coerce(TypeManager typeManager, Session session, PlanBuilder subPlan, List<io.trino.sql.tree.Expression> expressions, Analysis analysis, PlanNodeIdAllocator idAllocator, SymbolAllocator symbolAllocator)
    {
        Assignments.Builder assignments = Assignments.builder();
        assignments.putIdentities(subPlan.getRoot().getOutputSymbols());

        Map<NodeRef<io.trino.sql.tree.Expression>, Symbol> mappings = new HashMap<>();
        for (io.trino.sql.tree.Expression expression : expressions) {
            Type coercion = analysis.getCoercion(expression);

            // expressions may be repeated, for example, when resolving ordinal references in a GROUP BY clause
            if (!mappings.containsKey(NodeRef.of(expression))) {
                if (coercion != null) {
                    Symbol symbol = symbolAllocator.newSymbol("expr", coercion);

                    assignments.put(symbol, cast(typeManager, getCharVarcharCoercion(session), subPlan.rewrite(expression), coercion));

                    mappings.put(NodeRef.of(expression), symbol);
                }
                else {
                    mappings.put(NodeRef.of(expression), subPlan.translate(expression));
                }
            }
        }

        subPlan = subPlan.withNewRoot(
                new ProjectNode(
                        idAllocator.getNextId(),
                        subPlan.getRoot(),
                        assignments.build()));

        return new PlanAndMappings(subPlan, mappings);
    }

    public static Expression coerceIfNecessary(PlannerContext plannerContext, CharVarcharCoercion charVarcharCoercion, Analysis analysis, io.trino.sql.tree.Expression original, Expression rewritten)
    {
        Type coercion = analysis.getCoercion(original);
        if (coercion == null) {
            return rewritten;
        }

        return cast(plannerContext.getTypeManager(), charVarcharCoercion, rewritten, coercion);
    }

    public static NodeAndMappings coerce(TypeManager typeManager, CharVarcharCoercion charVarcharCoercion, RelationPlan plan, List<Type> types, SymbolAllocator symbolAllocator, PlanNodeIdAllocator idAllocator)
    {
        List<Symbol> visibleFields = visibleFields(plan);
        checkArgument(visibleFields.size() == types.size());

        Assignments.Builder assignments = Assignments.builder();
        ImmutableList.Builder<Symbol> mappings = ImmutableList.builder();
        for (int i = 0; i < types.size(); i++) {
            Symbol input = visibleFields.get(i);
            Type type = types.get(i);

            if (!input.type().equals(type)) {
                Symbol coerced = symbolAllocator.newSymbol(input.name(), type);
                assignments.put(coerced, cast(typeManager, charVarcharCoercion, input.toSymbolReference(), type));
                mappings.add(coerced);
            }
            else {
                assignments.putIdentity(input);
                mappings.add(input);
            }
        }

        ProjectNode coerced = new ProjectNode(idAllocator.getNextId(), plan.getRoot(), assignments.build());
        return new NodeAndMappings(coerced, mappings.build());
    }

    public static List<Symbol> visibleFields(RelationPlan subPlan)
    {
        RelationType descriptor = subPlan.getDescriptor();
        return descriptor.getAllFields().stream()
                .filter(field -> !field.isHidden())
                .map(descriptor::indexOf)
                .map(subPlan.getFieldMappings()::get)
                .collect(toImmutableList());
    }

    public static NodeAndMappings pruneInvisibleFields(RelationPlan plan, PlanNodeIdAllocator idAllocator)
    {
        List<Symbol> visibleFields = visibleFields(plan);
        ProjectNode pruned = new ProjectNode(idAllocator.getNextId(), plan.getRoot(), Assignments.identity(visibleFields));
        return new NodeAndMappings(pruned, visibleFields);
    }

    public static NodeAndMappings disambiguateOutputs(NodeAndMappings plan, SymbolAllocator symbolAllocator, PlanNodeIdAllocator idAllocator)
    {
        Set<Symbol> distinctOutputs = ImmutableSet.copyOf(plan.getFields());

        if (distinctOutputs.size() < plan.getFields().size()) {
            Assignments.Builder assignments = Assignments.builder();
            ImmutableList.Builder<Symbol> newOutputs = ImmutableList.builder();
            Set<Symbol> uniqueOutputs = new HashSet<>();

            for (Symbol output : plan.getFields()) {
                if (uniqueOutputs.add(output)) {
                    assignments.putIdentity(output);
                    newOutputs.add(output);
                }
                else {
                    Symbol newOutput = symbolAllocator.newSymbol(output);
                    assignments.put(newOutput, output.toSymbolReference());
                    newOutputs.add(newOutput);
                }
            }

            return new NodeAndMappings(new ProjectNode(idAllocator.getNextId(), plan.getNode(), assignments.build()), newOutputs.build());
        }

        return plan;
    }

    private PlanBuilder distinct(PlanBuilder subPlan, QuerySpecification node, List<io.trino.sql.tree.Expression> expressions)
    {
        if (node.getSelect().isDistinct()) {
            Map<NodeRef<io.trino.sql.tree.Expression>, Symbol> relabeledKeys = new HashMap<>();
            PlanBuilder keyed = relabelKeys(subPlan, expressions, relabeledKeys);
            List<Symbol> symbols = expressions.stream()
                    .map(expression -> Optional.ofNullable(relabeledKeys.get(NodeRef.of(expression)))
                            .orElseGet(() -> keyed.translate(expression)))
                    .collect(Collectors.toList());

            PlanBuilder distinct = keyed.withNewRoot(
                    singleAggregation(
                            idAllocator.getNextId(),
                            keyed.getRoot(),
                            ImmutableMap.of(),
                            singleGroupingSet(symbols)));
            if (relabeledKeys.isEmpty()) {
                return distinct;
            }
            // the outputs keep their types: each relabeled key is relabeled back, and the
            // expressions are mapped to it
            Map<Symbol, Symbol> restored = new LinkedHashMap<>();
            Map<Symbol, Symbol> replacements = new HashMap<>();
            for (io.trino.sql.tree.Expression expression : expressions) {
                Symbol key = relabeledKeys.get(NodeRef.of(expression));
                if (key != null && !restored.containsKey(key)) {
                    Symbol original = subPlan.translate(expression);
                    Symbol output = symbolAllocator.newSymbol(original.name(), original.type());
                    restored.put(key, output);
                    replacements.put(original, output);
                }
            }
            PlanBuilder relabeled = relabelBack(distinct, restored);
            return new PlanBuilder(relabeled.getTranslations().withReplacedSymbols(replacements), relabeled.getRoot());
        }

        return subPlan;
    }

    // Projects copies of the keys compared under a SQL-session collation, relabeled to it, and
    // maps each such key to its copy; the keys keep their values and types
    private PlanBuilder relabelKeys(PlanBuilder subPlan, List<io.trino.sql.tree.Expression> keys, Map<NodeRef<io.trino.sql.tree.Expression>, Symbol> relabeledKeys)
    {
        return relabelKeys(plannerContext, session, analysis, symbolAllocator, idAllocator, subPlan, keys, relabeledKeys);
    }

    public static PlanBuilder relabelKeys(
            PlannerContext plannerContext,
            Session session,
            Analysis analysis,
            SymbolAllocator symbolAllocator,
            PlanNodeIdAllocator idAllocator,
            PlanBuilder subPlan,
            List<io.trino.sql.tree.Expression> keys,
            Map<NodeRef<io.trino.sql.tree.Expression>, Symbol> relabeledKeys)
    {
        record Relabeling(Symbol symbol, Type type) {}

        Map<Relabeling, Symbol> copies = new LinkedHashMap<>();
        for (io.trino.sql.tree.Expression key : keys) {
            Optional<Type> comparisonType = analysis.getKeyComparisonType(key);
            if (comparisonType.isPresent()) {
                Symbol symbol = subPlan.translate(key);
                Symbol copy = copies.computeIfAbsent(new Relabeling(symbol, comparisonType.get()), relabeling -> symbolAllocator.newSymbol(symbol.name(), relabeling.type()));
                relabeledKeys.put(NodeRef.of(key), copy);
            }
        }
        if (copies.isEmpty()) {
            return subPlan;
        }
        // the identities are projected only once a key is relabeled
        Assignments.Builder assignments = Assignments.builder().putIdentities(subPlan.getRoot().getOutputSymbols());
        copies.forEach((relabeling, copy) -> assignments.put(copy, cast(plannerContext.getTypeManager(), getCharVarcharCoercion(session), relabeling.symbol().toSymbolReference(), relabeling.type())));
        return subPlan.withNewRoot(new ProjectNode(idAllocator.getNextId(), subPlan.getRoot(), assignments.build()));
    }

    // Adds a copy of a key relabeled to the type it is compared in
    private Symbol relabel(Symbol key, Type type, Map<Symbol, io.trino.sql.ir.Expression> assignments)
    {
        Symbol relabeled = symbolAllocator.newSymbol(key.name(), type);
        assignments.put(relabeled, cast(plannerContext.getTypeManager(), getCharVarcharCoercion(session), key.toSymbolReference(), type));
        return relabeled;
    }

    // Projects each relabeled key's target, the key relabeled back to the target's type, in place
    // of the key
    // projects each column grouped under a collation as its group's key relabeled to the column's type
    private PlanBuilder projectCollatedColumns(PlanBuilder subPlan, Map<Symbol, Symbol> columns)
    {
        if (columns.isEmpty()) {
            return subPlan;
        }
        Assignments.Builder assignments = Assignments.builder().putIdentities(subPlan.getRoot().getOutputSymbols());
        columns.forEach((column, key) -> assignments.put(column, cast(plannerContext.getTypeManager(), getCharVarcharCoercion(session), key.toSymbolReference(), column.type())));
        return subPlan.withNewRoot(new ProjectNode(idAllocator.getNextId(), subPlan.getRoot(), assignments.build()));
    }

    private PlanBuilder relabelBack(PlanBuilder subPlan, Map<Symbol, Symbol> targets)
    {
        if (targets.isEmpty()) {
            return subPlan;
        }
        Assignments.Builder assignments = Assignments.builder();
        for (Symbol symbol : subPlan.getRoot().getOutputSymbols()) {
            Symbol target = targets.get(symbol);
            if (target == null) {
                assignments.putIdentity(symbol);
            }
            else {
                assignments.put(target, cast(plannerContext.getTypeManager(), getCharVarcharCoercion(session), symbol.toSymbolReference(), target.type()));
            }
        }
        return subPlan.withNewRoot(new ProjectNode(idAllocator.getNextId(), subPlan.getRoot(), assignments.build()));
    }

    private Optional<OrderingScheme> orderingScheme(PlanBuilder subPlan, Optional<OrderBy> orderBy, List<io.trino.sql.tree.Expression> orderByExpressions, Map<NodeRef<io.trino.sql.tree.Expression>, Symbol> relabeledKeys)
    {
        if (orderBy.isEmpty() || (isSkipRedundantSort(session) && analysis.isOrderByRedundant(orderBy.get()))) {
            return Optional.empty();
        }

        Iterator<SortItem> sortItems = orderBy.get().getSortItems().iterator();

        ImmutableList.Builder<Symbol> orderBySymbols = ImmutableList.builder();
        Map<Symbol, SortOrder> orderings = new HashMap<>();
        for (io.trino.sql.tree.Expression fieldOrExpression : orderByExpressions) {
            Symbol symbol = Optional.ofNullable(relabeledKeys.get(NodeRef.of(fieldOrExpression)))
                    .orElseGet(() -> subPlan.translate(fieldOrExpression));

            SortItem sortItem = sortItems.next();
            if (!orderings.containsKey(symbol)) {
                orderBySymbols.add(symbol);
                orderings.put(symbol, sortItemToSortOrder(sortItem));
            }
        }
        return Optional.of(new OrderingScheme(orderBySymbols.build(), orderings));
    }

    private PlanBuilder sort(PlanBuilder subPlan, Optional<OrderingScheme> orderingScheme)
    {
        if (orderingScheme.isEmpty()) {
            return subPlan;
        }

        return subPlan.withNewRoot(
                new SortNode(
                        idAllocator.getNextId(),
                        subPlan.getRoot(),
                        orderingScheme.get(),
                        false));
    }

    private PlanBuilder offset(PlanBuilder subPlan, Optional<Offset> offset)
    {
        if (offset.isEmpty()) {
            return subPlan;
        }

        return subPlan.withNewRoot(
                new OffsetNode(
                        idAllocator.getNextId(),
                        subPlan.getRoot(),
                        analysis.getOffset(offset.get())));
    }

    private PlanBuilder limit(PlanBuilder subPlan, Optional<Node> limit, Optional<OrderingScheme> orderingScheme)
    {
        if (limit.isPresent() && analysis.getLimit(limit.get()).isPresent()) {
            Optional<OrderingScheme> tiesResolvingScheme = Optional.empty();
            if (limit.get() instanceof FetchFirst fetchFirst && fetchFirst.isWithTies()) {
                tiesResolvingScheme = orderingScheme;
            }
            return subPlan.withNewRoot(
                    new LimitNode(
                            idAllocator.getNextId(),
                            subPlan.getRoot(),
                            analysis.getLimit(limit.get()).orElseThrow(),
                            tiesResolvingScheme,
                            false,
                            ImmutableList.of()));
        }
        return subPlan;
    }

    private static class GroupingSetsPlan
    {
        private final PlanBuilder subPlan;
        private final List<Set<FieldId>> columnOnlyGroupingSets;
        private final List<List<Symbol>> groupingSets;
        private final Optional<Symbol> groupIdSymbol;
        private final Map<Symbol, Symbol> restoredKeys;
        private final Map<Symbol, Symbol> collatedColumns;

        public GroupingSetsPlan(PlanBuilder subPlan, List<Set<FieldId>> columnOnlyGroupingSets, List<List<Symbol>> groupingSets, Optional<Symbol> groupIdSymbol, Map<Symbol, Symbol> restoredKeys, Map<Symbol, Symbol> collatedColumns)
        {
            this.columnOnlyGroupingSets = columnOnlyGroupingSets;
            this.groupingSets = groupingSets;
            this.groupIdSymbol = groupIdSymbol;
            this.subPlan = subPlan;
            this.restoredKeys = ImmutableMap.copyOf(restoredKeys);
            this.collatedColumns = ImmutableMap.copyOf(collatedColumns);
        }

        /// The key each column grouped only under a collation is projected from after the
        /// aggregation.
        public Map<Symbol, Symbol> getCollatedColumns()
        {
            return collatedColumns;
        }

        /// The grouping columns each key grouped under a SQL-session collation is relabeled back
        /// to after the aggregation.
        public Map<Symbol, Symbol> getRestoredKeys()
        {
            return restoredKeys;
        }

        public PlanBuilder getSubPlan()
        {
            return subPlan;
        }

        public List<Set<FieldId>> getColumnOnlyGroupingSets()
        {
            return columnOnlyGroupingSets;
        }

        public List<List<Symbol>> getGroupingSets()
        {
            return groupingSets;
        }

        public Optional<Symbol> getGroupIdSymbol()
        {
            return groupIdSymbol;
        }
    }

    public static class PlanAndMappings
    {
        private final PlanBuilder subPlan;
        private final Map<NodeRef<io.trino.sql.tree.Expression>, Symbol> mappings;

        public PlanAndMappings(PlanBuilder subPlan, Map<NodeRef<io.trino.sql.tree.Expression>, Symbol> mappings)
        {
            this.subPlan = subPlan;
            this.mappings = ImmutableMap.copyOf(mappings);
        }

        public PlanBuilder getSubPlan()
        {
            return subPlan;
        }

        public Symbol get(io.trino.sql.tree.Expression expression)
        {
            return tryGet(expression)
                    .orElseThrow(() -> new IllegalArgumentException(format("No mapping for expression: %s (%s)", expression, System.identityHashCode(expression))));
        }

        public Optional<Symbol> tryGet(io.trino.sql.tree.Expression expression)
        {
            Symbol result = mappings.get(NodeRef.of(expression));

            if (result != null) {
                return Optional.of(result);
            }

            return Optional.empty();
        }
    }

    private static class AggregationAssignment
    {
        private final Symbol symbol;
        private final io.trino.sql.tree.Expression astExpression;
        private final Aggregation aggregation;

        public AggregationAssignment(Symbol symbol, io.trino.sql.tree.Expression astExpression, Aggregation aggregation)
        {
            this.astExpression = astExpression;
            this.symbol = symbol;
            this.aggregation = aggregation;
        }

        public Symbol getSymbol()
        {
            return symbol;
        }

        public io.trino.sql.tree.Expression getAstExpression()
        {
            return astExpression;
        }

        public Aggregation getRewritten()
        {
            return aggregation;
        }
    }

    private static class FrameBoundPlanAndSymbols
    {
        private final PlanBuilder subPlan;
        private final Optional<Symbol> frameBoundSymbol;
        private final Optional<Symbol> sortKeyCoercedForFrameBoundComparison;

        public FrameBoundPlanAndSymbols(PlanBuilder subPlan, Optional<Symbol> frameBoundSymbol, Optional<Symbol> sortKeyCoercedForFrameBoundComparison)
        {
            this.subPlan = subPlan;
            this.frameBoundSymbol = frameBoundSymbol;
            this.sortKeyCoercedForFrameBoundComparison = sortKeyCoercedForFrameBoundComparison;
        }

        public PlanBuilder getSubPlan()
        {
            return subPlan;
        }

        public Optional<Symbol> getFrameBoundSymbol()
        {
            return frameBoundSymbol;
        }

        public Optional<Symbol> getSortKeyCoercedForFrameBoundComparison()
        {
            return sortKeyCoercedForFrameBoundComparison;
        }
    }

    private static class FrameOffsetPlanAndSymbol
    {
        private final PlanBuilder subPlan;
        private final Optional<Symbol> frameOffsetSymbol;

        public FrameOffsetPlanAndSymbol(PlanBuilder subPlan, Optional<Symbol> frameOffsetSymbol)
        {
            this.subPlan = subPlan;
            this.frameOffsetSymbol = frameOffsetSymbol;
        }

        public PlanBuilder getSubPlan()
        {
            return subPlan;
        }

        public Optional<Symbol> getFrameOffsetSymbol()
        {
            return frameOffsetSymbol;
        }
    }
}
