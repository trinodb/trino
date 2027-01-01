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
package io.trino.sql.planner.verifier;

import com.google.common.collect.ImmutableList;
import com.microsoft.z3.BitVecExpr;
import com.microsoft.z3.BoolExpr;
import com.microsoft.z3.Expr;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.SortOrder;
import io.trino.spi.type.Type;
import io.trino.sql.ir.Expression;
import io.trino.sql.planner.OrderingScheme;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.AggregationNode.Aggregation;
import io.trino.sql.planner.plan.ApplyNode;
import io.trino.sql.planner.plan.AssignUniqueId;
import io.trino.sql.planner.plan.CorrelatedJoinNode;
import io.trino.sql.planner.plan.DistinctLimitNode;
import io.trino.sql.planner.plan.EnforceSingleRowNode;
import io.trino.sql.planner.plan.ExceptNode;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.GroupIdNode;
import io.trino.sql.planner.plan.IntersectNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinNode.EquiJoinClause;
import io.trino.sql.planner.plan.JoinType;
import io.trino.sql.planner.plan.LimitNode;
import io.trino.sql.planner.plan.MarkDistinctNode;
import io.trino.sql.planner.plan.OutputNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.RowNumberNode;
import io.trino.sql.planner.plan.SemiJoinNode;
import io.trino.sql.planner.plan.SetOperationNode;
import io.trino.sql.planner.plan.SortNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.TopNNode;
import io.trino.sql.planner.plan.TopNRankingNode;
import io.trino.sql.planner.plan.UnionNode;
import io.trino.sql.planner.plan.ValuesNode;
import io.trino.sql.planner.plan.WindowNode;
import io.trino.sql.planner.verifier.SymbolicRelation.Row;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.function.Function;
import java.util.stream.IntStream;

import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.planner.plan.FrameBoundType.CURRENT_ROW;
import static io.trino.sql.planner.plan.FrameBoundType.UNBOUNDED_FOLLOWING;
import static io.trino.sql.planner.plan.FrameBoundType.UNBOUNDED_PRECEDING;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.JoinType.LEFT;
import static io.trino.sql.planner.plan.WindowFrameType.RANGE;

/**
 * Translates a plan into formulas for the bag of rows that it returns, and for whether it fails.
 * <p>
 * All tables have a limited number of rows with any values. A plan can leave something open, such as which rows a limit
 * returns, or how many partial results a partial aggregation has for a group. These choices are free, so a proof covers all
 * of them.
 */
final class PlanEncoder
{
    private final Formulas formulas;
    private final ExpressionEncoder expressions;
    private final int tableRows;
    private final Map<String, SymbolicTable> tables = new TreeMap<>();

    PlanEncoder(Formulas formulas, int tableRows)
    {
        this.formulas = formulas;
        this.expressions = new ExpressionEncoder(formulas);
        this.tableRows = tableRows;
    }

    /**
     * @param columns the values of each column, for all rows
     */
    record SymbolicTable(List<BoolExpr> present, Map<String, List<SymbolicValue>> columns) {}

    /**
     * Returns the tables that the plans read. All plans see the same rows.
     */
    public Map<String, SymbolicTable> tables()
    {
        return tables;
    }

    public SymbolicRelation encode(PlanNode plan)
    {
        return encode(plan, Map.of());
    }

    /**
     * @param outerRow the row of the outer query that a subquery runs for
     */
    private SymbolicRelation encode(PlanNode node, Map<Symbol, SymbolicValue> outerRow)
    {
        return switch (node) {
            case OutputNode output -> encode(output.getSource(), outerRow);
            case TableScanNode scan -> scan(scan, outerRow);
            case ValuesNode values -> values(values, outerRow);
            case FilterNode filter -> filter(encode(filter.getSource(), outerRow), filter.getPredicate());
            case ProjectNode project -> project(encode(project.getSource(), outerRow), project.getAssignments().assignments(), outerRow);
            case JoinNode join -> join(join, outerRow);
            case SemiJoinNode semiJoin -> semiJoin(semiJoin, outerRow);
            case AggregationNode aggregation -> aggregation(aggregation, outerRow);
            case GroupIdNode groupId -> groupId(groupId, outerRow);
            case MarkDistinctNode markDistinct -> markDistinct(markDistinct, outerRow);
            case UnionNode union -> union(union.getSources(), IntStream.range(0, union.getSources().size()).mapToObj(union::sourceOutputLayout).toList(), union.getOutputSymbols(), outerRow);
            case IntersectNode intersect -> setOperation(intersect, intersect.isDistinct(), false, outerRow);
            case ExceptNode except -> setOperation(except, except.isDistinct(), true, outerRow);
            case ExchangeNode exchange -> union(exchange.getSources(), exchange.getInputs(), exchange.getOutputSymbols(), outerRow);
            case SortNode sort -> encode(sort.getSource(), outerRow);
            case EnforceSingleRowNode enforce -> enforceSingleRow(enforce, outerRow);
            case AssignUniqueId assignUniqueId -> assignUniqueId(assignUniqueId, outerRow);
            case ApplyNode apply -> apply(apply, outerRow);
            case CorrelatedJoinNode join -> correlatedJoin(join, outerRow);
            // May return any rows as long as the final limit gets enough of them
            case LimitNode limit when limit.isPartial() -> encode(limit.getSource(), outerRow);
            case LimitNode limit when !limit.isWithTies() && limit.getSource() instanceof SortNode sort -> topN(encode(sort.getSource(), outerRow), sort.getOrderingScheme(), limit.getCount());
            case LimitNode limit when !limit.isWithTies() -> limit(encode(limit.getSource(), outerRow), limit.getCount());
            case LimitNode limit -> limitWithTies(encode(limit.getSource(), outerRow), limit.getTiesResolvingScheme().orElseThrow(), limit.getCount());
            case DistinctLimitNode limit -> {
                SymbolicRelation distinct = distinct(encode(limit.getSource(), outerRow), limit.getDistinctSymbols());
                yield limit.isPartial() ? distinct : limit(distinct, limit.getLimit());
            }
            case TopNNode topN when topN.getStep() == TopNNode.Step.PARTIAL -> encode(topN.getSource(), outerRow);
            case TopNNode topN -> topN(encode(topN.getSource(), outerRow), topN.getOrderingScheme(), topN.getCount());
            case WindowNode window -> window(window, outerRow);
            case RowNumberNode rowNumber -> rowNumber(rowNumber, outerRow);
            case TopNRankingNode ranking -> topNRanking(ranking, outerRow);
            default -> throw new UnsupportedPlanException(node.getClass().getSimpleName());
        };
    }

    private SymbolicRelation scan(TableScanNode scan, Map<Symbol, SymbolicValue> outerRow)
    {
        if (!scan.getEnforcedConstraint().isAll()) {
            throw new UnsupportedPlanException("filter in a table scan");
        }
        SymbolicTable table = tables.computeIfAbsent(scan.getTable().connectorHandle().toString(), _ -> newTable());
        List<Row> rows = new ArrayList<>();
        for (int i = 0; i < tableRows; i++) {
            Map<Symbol, SymbolicValue> values = new HashMap<>(outerRow);
            for (Map.Entry<Symbol, ColumnHandle> column : scan.getAssignments().entrySet()) {
                values.put(column.getKey(), column(table, column.getValue().toString(), column.getKey().type()).get(i));
            }
            rows.add(new Row(table.present().get(i), values));
        }
        return new SymbolicRelation(rows, formulas.constant(false));
    }

    private SymbolicTable newTable()
    {
        List<BoolExpr> present = IntStream.range(0, tableRows)
                .mapToObj(_ -> formulas.anyBoolean("present"))
                .toList();
        for (int i = 1; i < tableRows; i++) {
            formulas.assume(formulas.implies(present.get(i), present.get(i - 1)));
        }
        return new SymbolicTable(present, new TreeMap<>());
    }

    private List<SymbolicValue> column(SymbolicTable table, String name, Type type)
    {
        List<SymbolicValue> column = table.columns().get(name);
        if (column != null) {
            return column;
        }
        column = IntStream.range(0, tableRows)
                .mapToObj(_ -> new SymbolicValue(formulas.anyColumnValue(name, type), formulas.anyBoolean("null"), formulas.constant(false)))
                .toList();
        for (SymbolicValue value : column) {
            formulas.assume(formulas.implies(value.isNull(), formulas.equal(value.value(), formulas.defaultValue(type))));
        }
        if (table.columns().isEmpty()) {
            // The position of a row does not matter, so looking at the rows in one order is enough
            for (int i = 1; i < tableRows; i++) {
                formulas.assume(formulas.implies(table.present().get(i), formulas.not(formulas.lessThan(column.get(i).value(), column.get(i - 1).value()))));
            }
        }
        table.columns().put(name, column);
        return column;
    }

    private SymbolicRelation values(ValuesNode node, Map<Symbol, SymbolicValue> outerRow)
    {
        List<Row> rows = new ArrayList<>();
        List<BoolExpr> failures = new ArrayList<>();
        for (int i = 0; i < node.getRowCount(); i++) {
            Map<Symbol, SymbolicValue> values = new HashMap<>(outerRow);
            if (node.getRows().isPresent()) {
                if (!(node.getRows().get().get(i) instanceof io.trino.sql.ir.Row(List<Expression> items, _))) {
                    throw new UnsupportedPlanException("row " + node.getRows().get().get(i));
                }
                for (int column = 0; column < items.size(); column++) {
                    SymbolicValue value = expressions.encode(items.get(column), outerRow);
                    values.put(node.getOutputSymbols().get(column), value);
                    failures.add(value.fails());
                }
            }
            rows.add(new Row(formulas.constant(true), values));
        }
        return new SymbolicRelation(rows, formulas.or(failures));
    }

    private SymbolicRelation filter(SymbolicRelation source, Expression predicate)
    {
        List<Row> rows = new ArrayList<>();
        List<BoolExpr> failures = new ArrayList<>();
        failures.add(source.fails());
        for (Row row : source.rows()) {
            SymbolicValue passes = expressions.encode(predicate, row.values());
            rows.add(new Row(formulas.and(row.present(), passes.isTrue(formulas)), row.values()));
            failures.add(formulas.and(row.present(), passes.fails()));
        }
        return new SymbolicRelation(rows, formulas.or(failures));
    }

    private SymbolicRelation project(SymbolicRelation source, Map<Symbol, Expression> assignments, Map<Symbol, SymbolicValue> outerRow)
    {
        List<Row> rows = new ArrayList<>();
        List<BoolExpr> failures = new ArrayList<>();
        failures.add(source.fails());
        for (Row row : source.rows()) {
            Map<Symbol, SymbolicValue> values = new HashMap<>(outerRow);
            assignments.forEach((symbol, expression) -> {
                SymbolicValue value = expressions.encode(expression, row.values());
                failures.add(formulas.and(row.present(), value.fails()));
                values.put(symbol, value);
            });
            rows.add(new Row(row.present(), values));
        }
        return new SymbolicRelation(rows, formulas.or(failures));
    }

    private SymbolicRelation join(JoinNode join, Map<Symbol, SymbolicValue> outerRow)
    {
        SymbolicRelation left = encode(join.getLeft(), outerRow);
        SymbolicRelation right = encode(join.getRight(), outerRow);
        List<BoolExpr> failures = new ArrayList<>(List.of(left.fails(), right.fails()));
        BoolExpr[][] matches = new BoolExpr[left.rows().size()][right.rows().size()];
        for (int i = 0; i < left.rows().size(); i++) {
            for (int j = 0; j < right.rows().size(); j++) {
                Map<Symbol, SymbolicValue> values = merge(left.rows().get(i).values(), right.rows().get(j).values());
                List<BoolExpr> conditions = new ArrayList<>(List.of(left.rows().get(i).present(), right.rows().get(j).present()));
                for (EquiJoinClause clause : join.getCriteria()) {
                    conditions.add(expressions.equal(values.get(clause.getLeft()), values.get(clause.getRight())).isTrue(formulas));
                }
                BoolExpr equal = formulas.and(conditions);
                // The filter only runs for the pairs with the same keys
                SymbolicValue passes = expressions.encode(join.getFilter().orElse(TRUE), values);
                failures.add(formulas.and(equal, passes.fails()));
                matches[i][j] = formulas.and(equal, passes.isTrue(formulas));
            }
        }

        JoinType type = join.getType();
        List<Row> rows = new ArrayList<>();
        if (type == INNER || type == LEFT || type == JoinType.RIGHT || type == JoinType.FULL) {
            for (int i = 0; i < left.rows().size(); i++) {
                for (int j = 0; j < right.rows().size(); j++) {
                    rows.add(new Row(matches[i][j], merge(left.rows().get(i).values(), right.rows().get(j).values())));
                }
            }
        }
        for (int i = 0; i < left.rows().size(); i++) {
            Row row = left.rows().get(i);
            BoolExpr hasMatch = formulas.or(matches[i]);
            switch (type) {
                case LEFT, FULL -> rows.add(new Row(formulas.and(row.present(), formulas.not(hasMatch)), merge(row.values(), nulls(join.getRight().getOutputSymbols()))));
                case LEFT_SEMI -> rows.add(new Row(hasMatch, row.values()));
                case LEFT_ANTI -> rows.add(new Row(formulas.and(row.present(), formulas.not(hasMatch)), row.values()));
                case LEFT_MARK -> rows.add(new Row(row.present(), merge(row.values(), anyMatch(List.of(matches[i]), right, join.getRight().getOutputSymbols()))));
                case INNER, RIGHT, RIGHT_SEMI, RIGHT_ANTI, RIGHT_MARK -> {}
            }
        }
        for (int j = 0; j < right.rows().size(); j++) {
            Row row = right.rows().get(j);
            int column = j;
            List<BoolExpr> rowMatches = IntStream.range(0, left.rows().size()).mapToObj(i -> matches[i][column]).toList();
            BoolExpr hasMatch = formulas.or(rowMatches);
            switch (type) {
                case RIGHT, FULL -> rows.add(new Row(formulas.and(row.present(), formulas.not(hasMatch)), merge(row.values(), nulls(join.getLeft().getOutputSymbols()))));
                case RIGHT_SEMI -> rows.add(new Row(hasMatch, row.values()));
                case RIGHT_ANTI -> rows.add(new Row(formulas.and(row.present(), formulas.not(hasMatch)), row.values()));
                case RIGHT_MARK -> rows.add(new Row(row.present(), merge(row.values(), anyMatch(rowMatches, left, join.getLeft().getOutputSymbols()))));
                case INNER, LEFT, LEFT_SEMI, LEFT_ANTI, LEFT_MARK -> {}
            }
        }
        SymbolicRelation result = new SymbolicRelation(rows, formulas.or(failures));
        return join.isMaySkipOutputDuplicates() ? skipAnyDuplicates(result, join.getOutputSymbols()) : result;
    }

    private SymbolicRelation skipAnyDuplicates(SymbolicRelation relation, List<Symbol> columns)
    {
        List<Row> rows = new ArrayList<>();
        for (int i = 0; i < relation.rows().size(); i++) {
            Row row = relation.rows().get(i);
            rows.add(new Row(formulas.and(row.present(), formulas.or(isFirst(relation, columns, i), formulas.anyBoolean("keep"))), row.values()));
        }
        return new SymbolicRelation(rows, relation.fails());
    }

    /**
     * Returns the columns of any of the matches, or nulls without one
     */
    private Map<Symbol, SymbolicValue> anyMatch(List<BoolExpr> matches, SymbolicRelation side, List<Symbol> columns)
    {
        List<BoolExpr> chosen = matches.stream()
                .map(match -> formulas.and(match, formulas.anyBoolean("match")))
                .toList();
        formulas.assume(formulas.implies(formulas.or(matches), formulas.or(chosen)));
        Map<Symbol, SymbolicValue> result = nulls(columns);
        for (int i = 0; i < chosen.size(); i++) {
            for (Symbol column : columns) {
                result.put(column, expressions.choose(chosen.get(i), side.rows().get(i).get(column), result.get(column)));
            }
        }
        return result;
    }

    private Map<Symbol, SymbolicValue> nulls(List<Symbol> columns)
    {
        Map<Symbol, SymbolicValue> nulls = new HashMap<>();
        for (Symbol column : columns) {
            nulls.put(column, nullValue(column));
        }
        return nulls;
    }

    private SymbolicValue nullValue(Symbol column)
    {
        return new SymbolicValue(formulas.defaultValue(column.type()), formulas.constant(true), formulas.constant(false));
    }

    private static Map<Symbol, SymbolicValue> merge(Map<Symbol, SymbolicValue> left, Map<Symbol, SymbolicValue> right)
    {
        Map<Symbol, SymbolicValue> values = new HashMap<>(left);
        values.putAll(right);
        return values;
    }

    private SymbolicRelation semiJoin(SemiJoinNode semiJoin, Map<Symbol, SymbolicValue> outerRow)
    {
        SymbolicRelation source = encode(semiJoin.getSource(), outerRow);
        SymbolicRelation filteringSource = encode(semiJoin.getFilteringSource(), outerRow);
        List<Row> rows = source.rows().stream()
                .map(row -> new Row(row.present(), ExpressionEncoder.with(
                        row.values(),
                        semiJoin.getSemiJoinOutput(),
                        anyIsTrue(filteringSource, filtering -> expressions.equal(row.get(semiJoin.getSourceJoinSymbol()), filtering.get(semiJoin.getFilteringSourceJoinSymbol()))))))
                .toList();
        return new SymbolicRelation(rows, formulas.or(source.fails(), filteringSource.fails()));
    }

    /**
     * Returns true if the condition is true for a row, otherwise null if it is null for a row, and false for the rest
     */
    private SymbolicValue anyIsTrue(SymbolicRelation relation, Function<Row, SymbolicValue> condition)
    {
        List<BoolExpr> trues = new ArrayList<>();
        List<BoolExpr> nulls = new ArrayList<>();
        for (Row row : relation.rows()) {
            SymbolicValue value = condition.apply(row);
            trues.add(formulas.and(row.present(), value.isTrue(formulas)));
            nulls.add(formulas.and(row.present(), value.isNull()));
        }
        BoolExpr isTrue = formulas.or(trues);
        return new SymbolicValue(isTrue, formulas.and(formulas.not(isTrue), formulas.or(nulls)), formulas.constant(false));
    }

    private SymbolicRelation aggregation(AggregationNode node, Map<Symbol, SymbolicValue> outerRow)
    {
        SymbolicRelation source = encode(node.getSource(), outerRow);
        List<Symbol> keys = node.getGroupingKeys();
        boolean partial = node.getStep().isOutputPartial();
        // A partial step can have several results for a group. Two are enough for every mistake that this can uncover.
        List<BoolExpr> batches = source.rows().stream()
                .map(_ -> partial ? formulas.anyBoolean("batch") : formulas.constant(false))
                .toList();

        List<Row> rows = new ArrayList<>();
        List<BoolExpr> failures = new ArrayList<>();
        failures.add(source.fails());
        if (keys.isEmpty()) {
            for (boolean batch : partial ? new boolean[] {false, true} : new boolean[] {false}) {
                List<BoolExpr> group = new ArrayList<>();
                for (int i = 0; i < source.rows().size(); i++) {
                    group.add(formulas.and(source.rows().get(i).present(), formulas.equal(batches.get(i), formulas.constant(batch))));
                }
                rows.add(new Row(formulas.constant(true), aggregates(node, source, group, new HashMap<>(outerRow), failures)));
            }
            return new SymbolicRelation(rows, formulas.or(failures));
        }

        for (int i = 0; i < source.rows().size(); i++) {
            Row first = source.rows().get(i);
            List<BoolExpr> group = new ArrayList<>();
            for (int j = 0; j < source.rows().size(); j++) {
                group.add(formulas.and(source.rows().get(j).present(), formulas.equal(batches.get(i), batches.get(j)), sameValues(first, source.rows().get(j), keys)));
            }
            Map<Symbol, SymbolicValue> values = new HashMap<>(outerRow);
            keys.forEach(key -> values.put(key, first.get(key)));
            rows.add(new Row(
                    formulas.and(first.present(), formulas.not(formulas.or(group.subList(0, i)))),
                    aggregates(node, source, group, values, failures)));
        }

        if (node.hasDefaultOutput()) {
            List<BoolExpr> noRows = source.rows().stream().map(_ -> formulas.constant(false)).toList();
            for (int groupingSet : node.getGlobalGroupingSets()) {
                Map<Symbol, SymbolicValue> values = new HashMap<>(outerRow);
                keys.forEach(key -> values.put(key, nullValue(key)));
                node.getGroupIdSymbol().ifPresent(symbol -> values.put(symbol, number(formulas.number(groupingSet))));
                BoolExpr isEmpty = formulas.not(formulas.or(source.present()));
                // Each task without rows has this result
                rows.add(new Row(partial ? formulas.or(isEmpty, formulas.anyBoolean("empty")) : isEmpty, aggregates(node, source, noRows, values, failures)));
            }
        }
        return new SymbolicRelation(rows, formulas.or(failures));
    }

    private Map<Symbol, SymbolicValue> aggregates(AggregationNode node, SymbolicRelation source, List<BoolExpr> group, Map<Symbol, SymbolicValue> values, List<BoolExpr> failures)
    {
        node.getAggregations().forEach((symbol, aggregation) -> {
            if (aggregation.getOrderingScheme().isPresent()) {
                throw new UnsupportedPlanException("ordered aggregation");
            }
            List<BoolExpr> included = group;
            for (Optional<Symbol> condition : List.of(aggregation.getFilter(), aggregation.getMask())) {
                if (condition.isPresent()) {
                    List<BoolExpr> candidates = included;
                    included = IntStream.range(0, candidates.size())
                            .mapToObj(i -> formulas.and(candidates.get(i), source.rows().get(i).get(condition.get()).isTrue(formulas)))
                            .toList();
                }
            }
            List<List<SymbolicValue>> arguments = aggregation.getArguments().stream()
                    .map(argument -> source.rows().stream()
                            .map(row -> expressions.encode(argument, row.values()))
                            .toList())
                    .toList();
            for (List<SymbolicValue> argument : arguments) {
                failures.add(expressions.anyFails(included, argument));
            }
            if (aggregation.isDistinct()) {
                included = withoutDuplicates(included, arguments);
            }
            values.put(symbol, aggregate(aggregation, symbol, included, arguments, node.getStep().isInputRaw()));
        });
        return values;
    }

    private List<BoolExpr> withoutDuplicates(List<BoolExpr> included, List<List<SymbolicValue>> arguments)
    {
        List<BoolExpr> result = new ArrayList<>();
        for (int i = 0; i < included.size(); i++) {
            List<BoolExpr> duplicates = new ArrayList<>();
            for (int j = 0; j < i; j++) {
                List<BoolExpr> same = new ArrayList<>();
                same.add(included.get(j));
                for (List<SymbolicValue> argument : arguments) {
                    same.add(argument.get(i).isIdentical(argument.get(j), formulas));
                }
                duplicates.add(formulas.and(same));
            }
            result.add(formulas.and(included.get(i), formulas.not(formulas.or(duplicates))));
        }
        return result;
    }

    private SymbolicValue aggregate(Aggregation aggregation, Symbol output, List<BoolExpr> included, List<List<SymbolicValue>> arguments, boolean rawInput)
    {
        return aggregate(aggregation.getResolvedFunction().name().functionName(), output, included, arguments, rawInput);
    }

    private SymbolicValue aggregate(String function, Symbol output, List<BoolExpr> included, List<List<SymbolicValue>> arguments, boolean rawInput)
    {
        if (function.equals("count") && arguments.isEmpty()) {
            return number(formulas.count(included));
        }
        if (arguments.size() != 1) {
            throw new UnsupportedPlanException("aggregation " + function);
        }
        List<SymbolicValue> argument = arguments.getFirst();
        List<Expr<?>> values = new ArrayList<>();
        List<BoolExpr> notNull = new ArrayList<>();
        for (int i = 0; i < included.size(); i++) {
            values.add(argument.get(i).value());
            notNull.add(formulas.and(included.get(i), formulas.not(argument.get(i).isNull())));
        }
        BoolExpr isNull = formulas.not(formulas.or(notNull));
        return switch (function) {
            case "count" -> number(rawInput ? formulas.count(notNull) : formulas.sum(notNull, values));
            case "count_if" -> number(rawInput ?
                    formulas.count(IntStream.range(0, values.size()).mapToObj(i -> formulas.and(notNull.get(i), (BoolExpr) values.get(i))).toList()) :
                    formulas.sum(notNull, values));
            case "sum" -> new SymbolicValue(formulas.sum(notNull, values), isNull, formulas.constant(false));
            case "min", "max" -> {
                Expr<?> extreme = formulas.defaultValue(output.type());
                BoolExpr found = formulas.constant(false);
                for (int i = 0; i < values.size(); i++) {
                    BoolExpr better = function.equals("min") ? formulas.lessThan(values.get(i), extreme) : formulas.lessThan(extreme, values.get(i));
                    extreme = formulas.ifThenElse(formulas.and(notNull.get(i), formulas.or(formulas.not(found), better)), values.get(i), extreme);
                    found = formulas.or(found, notNull.get(i));
                }
                yield new SymbolicValue(extreme, isNull, formulas.constant(false));
            }
            case "bool_or", "bool_and", "every" -> {
                List<BoolExpr> deciding = new ArrayList<>();
                for (int i = 0; i < values.size(); i++) {
                    deciding.add(formulas.and(notNull.get(i), formulas.equal(values.get(i), formulas.constant(function.equals("bool_or")))));
                }
                BoolExpr decided = formulas.or(deciding);
                yield new SymbolicValue(function.equals("bool_or") ? decided : formulas.not(decided), isNull, formulas.constant(false));
            }
            case "arbitrary", "any_value" -> {
                Expr<?> value = formulas.any("any_value", output.type());
                List<BoolExpr> candidates = new ArrayList<>();
                for (int i = 0; i < values.size(); i++) {
                    candidates.add(formulas.and(notNull.get(i), formulas.equal(value, values.get(i))));
                }
                formulas.assume(formulas.or(isNull, formulas.or(candidates)));
                yield new SymbolicValue(value, isNull, formulas.constant(false));
            }
            default -> throw new UnsupportedPlanException("aggregation " + function);
        };
    }

    private SymbolicValue number(Expr<?> value)
    {
        return new SymbolicValue(value, formulas.constant(false), formulas.constant(false));
    }

    private BoolExpr sameValues(Row left, Row right, Collection<Symbol> columns)
    {
        return formulas.and(columns.stream()
                .map(column -> left.get(column).isIdentical(right.get(column), formulas))
                .toList());
    }

    /**
     * Returns whether a row is there, but not the same row before it
     */
    private BoolExpr isFirst(SymbolicRelation relation, Collection<Symbol> columns, int position)
    {
        Row row = relation.rows().get(position);
        return formulas.and(row.present(), formulas.not(formulas.or(relation.rows().subList(0, position).stream()
                .map(other -> formulas.and(other.present(), sameValues(row, other, columns)))
                .toList())));
    }

    private SymbolicRelation distinct(SymbolicRelation source, List<Symbol> columns)
    {
        return new SymbolicRelation(
                IntStream.range(0, source.rows().size())
                        .mapToObj(i -> new Row(isFirst(source, columns, i), source.rows().get(i).values()))
                        .toList(),
                source.fails());
    }

    private SymbolicRelation groupId(GroupIdNode node, Map<Symbol, SymbolicValue> outerRow)
    {
        SymbolicRelation source = encode(node.getSource(), outerRow);
        List<Row> rows = new ArrayList<>();
        for (int groupingSet = 0; groupingSet < node.getGroupingSets().size(); groupingSet++) {
            for (Row row : source.rows()) {
                Map<Symbol, SymbolicValue> values = new HashMap<>(outerRow);
                node.getAggregationArguments().forEach(argument -> values.put(argument, row.get(argument)));
                node.getGroupingColumns().keySet().forEach(column -> values.put(column, nullValue(column)));
                node.getGroupingSets().get(groupingSet).forEach(column -> values.put(column, row.get(node.getGroupingColumns().get(column))));
                values.put(node.getGroupIdSymbol(), number(formulas.number(groupingSet)));
                rows.add(new Row(row.present(), values));
            }
        }
        return new SymbolicRelation(rows, source.fails());
    }

    private SymbolicRelation markDistinct(MarkDistinctNode node, Map<Symbol, SymbolicValue> outerRow)
    {
        SymbolicRelation source = encode(node.getSource(), outerRow);
        List<Row> rows = new ArrayList<>();
        for (int i = 0; i < source.rows().size(); i++) {
            Row row = source.rows().get(i);
            rows.add(new Row(row.present(), ExpressionEncoder.with(row.values(), node.getMarkerSymbol(), number(isFirst(source, node.getDistinctSymbols(), i)))));
        }
        return new SymbolicRelation(rows, source.fails());
    }

    private SymbolicRelation union(List<PlanNode> sources, List<List<Symbol>> inputs, List<Symbol> outputs, Map<Symbol, SymbolicValue> outerRow)
    {
        List<Row> rows = new ArrayList<>();
        List<BoolExpr> failures = new ArrayList<>();
        for (int i = 0; i < sources.size(); i++) {
            SymbolicRelation source = encode(sources.get(i), outerRow);
            failures.add(source.fails());
            for (Row row : source.rows()) {
                Map<Symbol, SymbolicValue> values = new HashMap<>(outerRow);
                for (int column = 0; column < outputs.size(); column++) {
                    values.put(outputs.get(column), row.get(inputs.get(i).get(column)));
                }
                rows.add(new Row(row.present(), values));
            }
        }
        return new SymbolicRelation(rows, formulas.or(failures));
    }

    private SymbolicRelation setOperation(SetOperationNode node, boolean distinct, boolean except, Map<Symbol, SymbolicValue> outerRow)
    {
        List<Symbol> columns = node.getOutputSymbols();
        SymbolicRelation result = null;
        for (int input = 0; input < node.getSources().size(); input++) {
            SymbolicRelation source = union(ImmutableList.of(node.getSources().get(input)), ImmutableList.of(node.sourceOutputLayout(input)), columns, outerRow);
            if (result == null) {
                result = distinct ? distinct(source, columns) : source;
                continue;
            }
            List<Row> rows = new ArrayList<>();
            for (int i = 0; i < result.rows().size(); i++) {
                Row row = result.rows().get(i);
                List<BoolExpr> matches = source.rows().stream()
                        .map(other -> formulas.and(other.present(), sameValues(row, other, columns)))
                        .toList();
                BoolExpr isMatched;
                if (distinct) {
                    isMatched = formulas.or(matches);
                }
                else {
                    // Each match is for one of the equal rows
                    List<BoolExpr> before = result.rows().subList(0, i).stream()
                            .map(other -> formulas.and(other.present(), sameValues(row, other, columns)))
                            .toList();
                    isMatched = formulas.lessThan(formulas.count(before), formulas.count(matches));
                }
                rows.add(new Row(formulas.and(row.present(), except ? formulas.not(isMatched) : isMatched), row.values()));
            }
            result = new SymbolicRelation(rows, formulas.or(result.fails(), source.fails()));
        }
        return result;
    }

    private SymbolicRelation enforceSingleRow(EnforceSingleRowNode node, Map<Symbol, SymbolicValue> outerRow)
    {
        SymbolicRelation source = encode(node.getSource(), outerRow);
        Map<Symbol, SymbolicValue> values = new HashMap<>(outerRow);
        values.putAll(nulls(node.getOutputSymbols()));
        for (Row row : source.rows()) {
            for (Symbol column : node.getOutputSymbols()) {
                values.put(column, expressions.choose(row.present(), row.get(column), values.get(column)));
            }
        }
        return new SymbolicRelation(
                List.of(new Row(formulas.constant(true), values)),
                formulas.or(source.fails(), formulas.lessThan(formulas.number(1), formulas.count(source.present()))));
    }

    private SymbolicRelation assignUniqueId(AssignUniqueId node, Map<Symbol, SymbolicValue> outerRow)
    {
        SymbolicRelation source = encode(node.getSource(), outerRow);
        List<Row> rows = new ArrayList<>();
        for (int i = 0; i < source.rows().size(); i++) {
            Row row = source.rows().get(i);
            rows.add(new Row(row.present(), ExpressionEncoder.with(row.values(), node.getIdColumn(), number(formulas.number(i)))));
        }
        return new SymbolicRelation(rows, source.fails());
    }

    private SymbolicRelation apply(ApplyNode node, Map<Symbol, SymbolicValue> outerRow)
    {
        SymbolicRelation input = encode(node.getInput(), outerRow);
        List<Row> rows = new ArrayList<>();
        List<BoolExpr> failures = new ArrayList<>();
        failures.add(input.fails());
        for (Row row : input.rows()) {
            SymbolicRelation subquery = encode(node.getSubquery(), row.values());
            failures.add(formulas.and(row.present(), subquery.fails()));
            Map<Symbol, SymbolicValue> values = new HashMap<>(row.values());
            node.getSubqueryAssignments().forEach((symbol, expression) -> values.put(symbol, switch (expression) {
                case ApplyNode.Exists _ -> number(formulas.or(subquery.present()));
                case ApplyNode.In(Symbol value, Symbol reference) -> anyIsTrue(subquery, other -> expressions.equal(row.get(value), other.get(reference)));
                case ApplyNode.QuantifiedComparison comparison -> quantified(comparison, row, subquery);
            }));
            rows.add(new Row(row.present(), values));
        }
        return new SymbolicRelation(rows, formulas.or(failures));
    }

    private SymbolicValue quantified(ApplyNode.QuantifiedComparison comparison, Row row, SymbolicRelation subquery)
    {
        boolean all = comparison.quantifier() == ApplyNode.Quantifier.ALL;
        SymbolicValue result = anyIsTrue(subquery, other -> {
            SymbolicValue left = row.get(comparison.value());
            SymbolicValue right = other.get(comparison.reference());
            SymbolicValue value = switch (comparison.operator()) {
                case EQUAL -> expressions.equal(left, right);
                case NOT_EQUAL -> not(expressions.equal(left, right));
                case LESS_THAN -> expressions.lessThan(left, right);
                case LESS_THAN_OR_EQUAL -> not(expressions.lessThan(right, left));
                case GREATER_THAN -> expressions.lessThan(right, left);
                case GREATER_THAN_OR_EQUAL -> not(expressions.lessThan(left, right));
            };
            return all ? not(value) : value;
        });
        return all ? not(result) : result;
    }

    private SymbolicValue not(SymbolicValue value)
    {
        return new SymbolicValue(formulas.not((BoolExpr) value.value()), value.isNull(), value.fails());
    }

    private SymbolicRelation correlatedJoin(CorrelatedJoinNode node, Map<Symbol, SymbolicValue> outerRow)
    {
        if (node.getType() != INNER && node.getType() != LEFT) {
            throw new UnsupportedPlanException("correlated join " + node.getType());
        }
        SymbolicRelation input = encode(node.getInput(), outerRow);
        List<Row> rows = new ArrayList<>();
        List<BoolExpr> failures = new ArrayList<>();
        failures.add(input.fails());
        for (Row row : input.rows()) {
            SymbolicRelation subquery = encode(node.getSubquery(), row.values());
            failures.add(formulas.and(row.present(), subquery.fails()));
            List<BoolExpr> matches = new ArrayList<>();
            for (Row other : subquery.rows()) {
                Map<Symbol, SymbolicValue> values = merge(row.values(), other.values());
                SymbolicValue passes = expressions.encode(node.getFilter(), values);
                BoolExpr candidate = formulas.and(row.present(), other.present());
                failures.add(formulas.and(candidate, passes.fails()));
                BoolExpr match = formulas.and(candidate, passes.isTrue(formulas));
                matches.add(match);
                rows.add(new Row(match, values));
            }
            if (node.getType() == LEFT) {
                rows.add(new Row(formulas.and(row.present(), formulas.not(formulas.or(matches))), merge(row.values(), nulls(node.getSubquery().getOutputSymbols()))));
            }
        }
        return new SymbolicRelation(rows, formulas.or(failures));
    }

    private SymbolicRelation limit(SymbolicRelation source, long count)
    {
        if (source.rows().size() <= count) {
            return source;
        }
        List<Row> rows = source.rows().stream()
                .map(row -> new Row(formulas.and(row.present(), formulas.anyBoolean("limit")), row.values()))
                .toList();
        BitVecExpr kept = formulas.count(rows.stream().map(Row::present).toList());
        BitVecExpr limit = formulas.number(count);
        formulas.assume(formulas.not(formulas.lessThan(limit, kept)));
        // Keeps everything if there are fewer rows than the limit
        BoolExpr keepsAll = formulas.and(IntStream.range(0, rows.size())
                .mapToObj(i -> formulas.implies(source.rows().get(i).present(), rows.get(i).present()))
                .toList());
        formulas.assume(formulas.or(formulas.equal(kept, limit), keepsAll));
        return new SymbolicRelation(rows, source.fails());
    }

    private SymbolicRelation limitWithTies(SymbolicRelation source, OrderingScheme ordering, long count)
    {
        List<Row> rows = source.rows().stream()
                .map(row -> new Row(formulas.and(row.present(), formulas.not(formulas.lessThan(formulas.number(count), rank(source, row, ImmutableList.of(), ordering)))), row.values()))
                .toList();
        return new SymbolicRelation(rows, source.fails());
    }

    private SymbolicRelation topN(SymbolicRelation source, OrderingScheme ordering, long count)
    {
        List<Row> rows = new ArrayList<>();
        for (int i = 0; i < source.rows().size(); i++) {
            Row row = source.rows().get(i);
            BitVecExpr before = formulas.count(rowsBefore(source, i, ImmutableList.of(), Optional.of(ordering)));
            rows.add(new Row(formulas.and(row.present(), formulas.lessThan(before, formulas.number(count))), row.values()));
        }
        return new SymbolicRelation(rows, source.fails());
    }

    /**
     * Returns which rows come before a row in its partition. Equal rows have the order of their positions.
     */
    private List<BoolExpr> rowsBefore(SymbolicRelation relation, int position, List<Symbol> partitionBy, Optional<OrderingScheme> ordering)
    {
        Row row = relation.rows().get(position);
        List<BoolExpr> result = new ArrayList<>();
        for (int i = 0; i < relation.rows().size(); i++) {
            Row other = relation.rows().get(i);
            BoolExpr isBefore = formulas.constant(i < position);
            if (ordering.isPresent()) {
                isBefore = formulas.or(precedes(other, row, ordering.get()), formulas.and(isBefore, formulas.not(precedes(row, other, ordering.get()))));
            }
            result.add(i == position ? formulas.constant(false) : formulas.and(other.present(), sameValues(row, other, partitionBy), isBefore));
        }
        return result;
    }

    private BoolExpr precedes(Row left, Row right, OrderingScheme ordering)
    {
        BoolExpr result = formulas.constant(false);
        for (Symbol key : ordering.orderBy().reversed()) {
            SortOrder order = ordering.ordering(key);
            SymbolicValue leftValue = left.get(key);
            SymbolicValue rightValue = right.get(key);
            BoolExpr less = order.isAscending() ? formulas.lessThan(leftValue.value(), rightValue.value()) : formulas.lessThan(rightValue.value(), leftValue.value());
            BoolExpr precedes = formulas.or(
                    formulas.and(formulas.not(leftValue.isNull()), formulas.not(rightValue.isNull()), less),
                    order.isNullsFirst() ? formulas.and(leftValue.isNull(), formulas.not(rightValue.isNull())) : formulas.and(formulas.not(leftValue.isNull()), rightValue.isNull()));
            result = formulas.or(precedes, formulas.and(leftValue.isIdentical(rightValue, formulas), result));
        }
        return result;
    }

    private SymbolicRelation window(WindowNode node, Map<Symbol, SymbolicValue> outerRow)
    {
        SymbolicRelation source = encode(node.getSource(), outerRow);
        Optional<OrderingScheme> ordering = node.getOrderingScheme();
        List<Row> rows = new ArrayList<>();
        List<BoolExpr> failures = new ArrayList<>();
        failures.add(source.fails());
        for (int i = 0; i < source.rows().size(); i++) {
            Row row = source.rows().get(i);
            Map<Symbol, SymbolicValue> values = new HashMap<>(row.values());
            int position = i;
            node.getWindowFunctions().forEach((symbol, function) -> {
                String name = function.getResolvedFunction().name().functionName();
                if (name.equals("row_number")) {
                    values.put(symbol, number(formulas.add(formulas.number(1), formulas.count(rowsBefore(source, position, node.getPartitionBy(), ordering)))));
                    return;
                }
                if (name.equals("rank")) {
                    values.put(symbol, number(rank(source, row, node.getPartitionBy(), ordering.orElseThrow())));
                    return;
                }
                if (function.isIgnoreNulls() || function.isDistinct() || function.getOrderingScheme().isPresent()) {
                    throw new UnsupportedPlanException("window function " + name);
                }
                List<BoolExpr> frame = source.rows().stream()
                        .map(other -> formulas.and(other.present(), sameValues(row, other, node.getPartitionBy()), isInFrame(function.getFrame(), row, other, ordering)))
                        .toList();
                List<List<SymbolicValue>> arguments = function.getArguments().stream()
                        .map(argument -> source.rows().stream()
                                .map(other -> expressions.encode(argument, other.values()))
                                .toList())
                        .toList();
                for (List<SymbolicValue> argument : arguments) {
                    failures.add(formulas.and(row.present(), expressions.anyFails(frame, argument)));
                }
                values.put(symbol, aggregate(name, symbol, frame, arguments, true));
            });
            rows.add(new Row(row.present(), values));
        }
        return new SymbolicRelation(rows, formulas.or(failures));
    }

    private BitVecExpr rank(SymbolicRelation source, Row row, List<Symbol> partitionBy, OrderingScheme ordering)
    {
        return formulas.add(formulas.number(1), formulas.count(source.rows().stream()
                .map(other -> formulas.and(other.present(), sameValues(row, other, partitionBy), precedes(other, row, ordering)))
                .toList()));
    }

    private BoolExpr isInFrame(WindowNode.Frame frame, Row row, Row other, Optional<OrderingScheme> ordering)
    {
        if (frame.getStartType() == UNBOUNDED_PRECEDING && frame.getEndType() == UNBOUNDED_FOLLOWING) {
            return formulas.constant(true);
        }
        if (frame.getStartType() == UNBOUNDED_PRECEDING && frame.getEndType() == CURRENT_ROW && frame.getType() == RANGE) {
            return ordering
                    .map(scheme -> formulas.not(precedes(row, other, scheme)))
                    .orElse(formulas.constant(true));
        }
        throw new UnsupportedPlanException("window frame");
    }

    private SymbolicRelation rowNumber(RowNumberNode node, Map<Symbol, SymbolicValue> outerRow)
    {
        SymbolicRelation source = encode(node.getSource(), outerRow);
        List<Row> rows = new ArrayList<>();
        for (int i = 0; i < source.rows().size(); i++) {
            Row row = source.rows().get(i);
            BitVecExpr rowNumber = formulas.add(formulas.number(1), formulas.count(rowsBefore(source, i, node.getPartitionBy(), Optional.empty())));
            BoolExpr isIncluded = node.getMaxRowCountPerPartition()
                    .map(max -> formulas.not(formulas.lessThan(formulas.number(max), rowNumber)))
                    .orElse(formulas.constant(true));
            rows.add(new Row(formulas.and(row.present(), isIncluded), ExpressionEncoder.with(row.values(), node.getRowNumberSymbol(), number(rowNumber))));
        }
        return new SymbolicRelation(rows, source.fails());
    }

    private SymbolicRelation topNRanking(TopNRankingNode node, Map<Symbol, SymbolicValue> outerRow)
    {
        SymbolicRelation source = encode(node.getSource(), outerRow);
        if (node.isPartial()) {
            return new SymbolicRelation(
                    source.rows().stream()
                            .map(row -> new Row(row.present(), ExpressionEncoder.with(row.values(), node.getRankingSymbol(), nullValue(node.getRankingSymbol()))))
                            .toList(),
                    source.fails());
        }
        List<Row> rows = new ArrayList<>();
        for (int i = 0; i < source.rows().size(); i++) {
            Row row = source.rows().get(i);
            BitVecExpr ranking = switch (node.getRankingType()) {
                case ROW_NUMBER -> formulas.add(formulas.number(1), formulas.count(rowsBefore(source, i, node.getPartitionBy(), Optional.of(node.getOrderingScheme()))));
                case RANK -> rank(source, row, node.getPartitionBy(), node.getOrderingScheme());
                case DENSE_RANK -> throw new UnsupportedPlanException("dense_rank");
            };
            rows.add(new Row(
                    formulas.and(row.present(), formulas.not(formulas.lessThan(formulas.number(node.getMaxRankingPerPartition()), ranking))),
                    ExpressionEncoder.with(row.values(), node.getRankingSymbol(), number(ranking))));
        }
        return new SymbolicRelation(rows, source.fails());
    }
}
