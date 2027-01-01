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
package io.trino.tests;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static java.util.stream.Collectors.joining;

/**
 * A random query with correlated subqueries. It can also run the way that SQL defines it, which is to run a subquery
 * again for each row of the query around it. No query that runs for this has a correlated subquery.
 */
final class RandomCorrelatedQuery
{
    /**
     * The columns that every relation has. The values are SQL literals.
     */
    private static final List<String> COLUMNS = ImmutableList.of("a", "b", "s", "d");
    private static final List<String> TYPES = ImmutableList.of("bigint", "bigint", "varchar", "double");
    private static final List<String> NULLS = TYPES.stream()
            .map("CAST(NULL AS %s)"::formatted)
            .collect(toImmutableList());
    private static final List<String> TABLES = ImmutableList.of("t1", "t1", "t2", "t2", "t2", "t3", "t3", "no_rows");

    // A column of a relation, like ${r1.a}
    private static final Pattern COLUMN = Pattern.compile("\\$\\{(\\w+)\\.(\\w+)}");
    // The result of a subquery, like #{r1.0}
    private static final Pattern SUBQUERY = Pattern.compile("#\\{(\\w+)\\.(\\d+)}");

    /**
     * Returns the rows of a query, as SQL literals.
     */
    public interface Executor
            extends Function<String, List<List<String>>> {}

    private interface Query
    {
        String sql();

        /**
         * Returns a query without correlated subqueries that has the same result.
         *
         * @param bindings the values of the columns of the queries around this one, by relation
         */
        String evaluate(Map<String, List<String>> bindings, Executor executor);
    }

    private interface Relation
            extends Query {}

    /**
     * SQL that reads columns of the queries around it, but has no subquery
     */
    private record Simple(String template)
            implements Relation
    {
        @Override
        public String sql()
        {
            return names(template);
        }

        @Override
        public String evaluate(Map<String, List<String>> bindings, Executor executor)
        {
            return bind(template, bindings);
        }
    }

    /**
     * @param condition condition of the join, as a template over the two relations. A full join only supports TRUE.
     * @param columns the columns of the result, as templates over the two relations
     */
    private record Lateral(Relation left, String leftAlias, String join, String condition, Query right, String rightAlias, List<String> columns)
            implements Relation
    {
        @Override
        public String sql()
        {
            return "SELECT %s FROM (%s) %s %s LATERAL (%s) %s (a, b) ON %s".formatted(
                    IntStream.range(0, COLUMNS.size())
                            .mapToObj(i -> names(columns.get(i)) + " AS " + COLUMNS.get(i))
                            .collect(joining(", ")),
                    left.sql(),
                    leftAlias,
                    join,
                    right.sql(),
                    rightAlias,
                    names(condition));
        }

        @Override
        public String evaluate(Map<String, List<String>> bindings, Executor executor)
        {
            List<List<String>> rows = new ArrayList<>();
            for (List<String> leftRow : executor.apply(left.evaluate(bindings, executor))) {
                Map<String, List<String>> inner = withRow(bindings, leftAlias, leftRow);
                List<List<String>> rightRows = executor.apply("SELECT a, b, coalesce(%s, false) FROM (%s) AS %s (a, b)".formatted(
                        bind(condition, inner),
                        right.evaluate(inner, executor),
                        rightAlias));
                boolean hasMatch = false;
                for (List<String> rightRow : rightRows) {
                    boolean matches = rightRow.getLast().equals("true");
                    hasMatch |= matches;
                    if (matches) {
                        rows.add(joinRows(bindings, leftRow, rightRow));
                    }
                    else if (join.equals("RIGHT JOIN")) {
                        rows.add(joinRows(bindings, NULLS, rightRow));
                    }
                }
                if (!hasMatch && (join.equals("LEFT JOIN") || join.equals("FULL JOIN"))) {
                    rows.add(joinRows(bindings, leftRow, NULLS));
                }
            }
            return values(rows, COLUMNS, TYPES);
        }

        private List<String> joinRows(Map<String, List<String>> bindings, List<String> leftRow, List<String> rightRow)
        {
            Map<String, List<String>> all = withRow(withRow(bindings, leftAlias, leftRow), rightAlias, rightRow);
            return columns.stream()
                    .map(column -> bind(column, all))
                    .collect(toImmutableList());
        }
    }

    /**
     * @param template the query, where @ and the alias stand for the relation
     * @param subqueries expressions over the relation with a subquery
     */
    private record Block(Relation relation, String alias, String template, List<Expression> subqueries)
            implements Relation
    {
        @Override
        public String sql()
        {
            return "SELECT " + names(replace(SUBQUERY, template, match -> subqueries.get(Integer.parseInt(match.group(2))).sql()))
                    .replace("@" + alias, "(%s) %s".formatted(relation.sql(), alias));
        }

        @Override
        public String evaluate(Map<String, List<String>> bindings, Executor executor)
        {
            String source = relation.evaluate(bindings, executor);
            if (!subqueries.isEmpty()) {
                List<List<String>> rows = new ArrayList<>();
                for (List<String> row : executor.apply(source)) {
                    Map<String, List<String>> inner = withRow(bindings, alias, row);
                    List<String> values = new ArrayList<>(row);
                    for (Expression subquery : subqueries) {
                        values.add(executor.apply("SELECT " + subquery.evaluate(inner, executor)).getFirst().getFirst());
                    }
                    rows.add(values);
                }
                List<String> names = new ArrayList<>(COLUMNS);
                List<String> types = new ArrayList<>(TYPES);
                for (int i = 0; i < subqueries.size(); i++) {
                    names.add("q" + i);
                    types.add(subqueries.get(i).type());
                }
                source = values(rows, names, types);
            }
            return "SELECT " + bind(replace(SUBQUERY, template, match -> match.group(1) + ".q" + match.group(2)), bindings)
                    .replace("@" + alias, "(%s) %s".formatted(source, alias));
        }
    }

    private record SetOperation(Query left, String operation, Query right)
            implements Query
    {
        @Override
        public String sql()
        {
            return "(%s) %s (%s)".formatted(left.sql(), operation, right.sql());
        }

        @Override
        public String evaluate(Map<String, List<String>> bindings, Executor executor)
        {
            return "(%s) %s (%s)".formatted(left.evaluate(bindings, executor), operation, right.evaluate(bindings, executor));
        }
    }

    /**
     * @param template an expression where %s is the subquery
     */
    private record Expression(String template, Query subquery, String type)
    {
        public String sql()
        {
            return names(template).replace("%s", subquery.sql());
        }

        public String evaluate(Map<String, List<String>> bindings, Executor executor)
        {
            return bind(template, bindings).replace("%s", subquery.evaluate(bindings, executor));
        }
    }

    private final Random random;
    // Joins do not tell equal doubles apart, so a query either compares them or looks at their sign
    private final boolean comparesDoubles;
    private final Query query;
    private int relations;

    RandomCorrelatedQuery(long seed)
    {
        random = new Random(seed);
        comparesDoubles = random.nextBoolean();
        query = outerQuery();
    }

    public String sql()
    {
        return query.sql();
    }

    /**
     * Returns a query without correlated subqueries that has the same result.
     */
    public String evaluate(Executor executor)
    {
        return query.evaluate(ImmutableMap.of(), executor);
    }

    private Query outerQuery()
    {
        String alias = newAlias();
        Relation relation = random.nextInt(4) == 0 ? lateral(ImmutableList.of(), 2) : table(ImmutableList.of());
        List<Expression> subqueries = new ArrayList<>();
        String where = "";
        if (random.nextInt(3) == 0) {
            where = " WHERE " + condition(ImmutableList.of(alias), subqueries, alias, 2);
        }
        String select = String.join(", ", columns(alias)) + ", " + subquery(ImmutableList.of(alias), subqueries, alias, 2);
        if (random.nextInt(8) == 0) {
            select += ", " + subquery(ImmutableList.of(alias), subqueries, alias, 1);
        }
        return new Block(relation, alias, select + " FROM @" + alias + where, subqueries);
    }

    /**
     * Returns a query with some number columns.
     *
     * @param scope relations of the queries around this one
     * @param depth levels of subqueries that this one can have
     */
    private Query query(List<String> scope, int columns, int depth)
    {
        if (random.nextInt(7) == 0) {
            return new SetOperation(
                    block(scope, columns, depth),
                    any("UNION ALL", "UNION ALL", "UNION", "INTERSECT", "EXCEPT", "INTERSECT ALL", "EXCEPT ALL"),
                    block(scope, columns, depth));
        }
        return block(scope, columns, depth);
    }

    private Query block(List<String> outerScope, int columns, int depth)
    {
        return block(outerScope, depth, (scope, alias, from) -> {
            String key = random.nextInt(4) == 0 ? number(scope) : "${" + alias + "." + any("a", "b") + "}";
            String order = IntStream.rangeClosed(1, columns)
                    .mapToObj(i -> i + any("", " DESC", " NULLS FIRST", " DESC NULLS LAST"))
                    .collect(joining(", "));
            return switch (random.nextInt(16)) {
                case 0, 1 -> list(columns, () -> value(scope, alias)) + from;
                case 2 -> "DISTINCT " + list(columns, () -> value(scope, alias)) + from;
                case 3, 4, 5, 6 -> list(columns, () -> aggregation(scope, alias)) + from;
                case 7 -> list(columns, () -> aggregation(scope, alias)) + from + having(outerScope, scope, alias);
                case 8, 9 -> list(columns, () -> random.nextInt(3) == 0 ? key : aggregation(scope, alias)) + from + " GROUP BY " + key + (random.nextBoolean() ? "" : " HAVING count(*) > 1");
                // Sets of ordinals only refer to columns of the block, and constants are not allowed as a group
                case 10 -> list(columns, () -> random.nextInt(3) == 0 ? "${" + alias + ".a}" : aggregation(scope, alias)) + from + " GROUP BY " +
                        any("ROLLUP (%s)", "GROUPING SETS ((%s), ())", "GROUPING SETS ((), ())", "GROUPING SETS ((%s), (), ())", "CUBE (%s)").formatted("${" + alias + ".a}");
                case 11, 12 -> list(columns, () -> value(scope, alias)) + from + " ORDER BY " + order + any(" LIMIT 1", " LIMIT 1", " LIMIT 2", " OFFSET 1 LIMIT 1", " OFFSET 1", " LIMIT 3", " LIMIT 0");
                case 13 -> list(columns, () -> value(scope, alias)) + from + " ORDER BY " + value(scope, alias) + " FETCH FIRST " + random.nextInt(1, 3) + " ROWS WITH TIES";
                case 14, 15 -> list(columns, () -> random.nextInt(4) == 0 ? value(scope, alias) : window(scope, alias)) + from;
                default -> throw new IllegalStateException();
            };
        });
    }

    private Query block(List<String> outerScope, int depth, Template template)
    {
        String alias = newAlias();
        Relation relation = relation(outerScope, depth);
        List<String> scope = ImmutableList.<String>builder().addAll(outerScope).add(alias).build();
        List<Expression> subqueries = new ArrayList<>();
        String where = random.nextInt(6) == 0 ? "" : " WHERE " + condition(scope, subqueries, alias, depth - 1);
        return new Block(relation, alias, template.select(scope, alias, " FROM @" + alias + where), subqueries);
    }

    private interface Template
    {
        /**
         * @param scope relations that the block can read
         * @param alias the relation of the block itself
         */
        String select(List<String> scope, String alias, String from);
    }

    private String value(List<String> scope, String alias)
    {
        return random.nextInt(3) == 0 ? number(scope) : number(ImmutableList.of(alias));
    }

    private String having(List<String> outerScope, List<String> scope, String alias)
    {
        return " HAVING " + aggregation(scope, alias) + " " + comparison() + " " + number(outerScope.isEmpty() ? scope : outerScope);
    }

    private String aggregation(List<String> scope, String alias)
    {
        String argument = value(scope, alias);
        String aggregation = switch (random.nextInt(10)) {
            case 0, 1, 2 -> "count(*)";
            case 3 -> "count(" + argument + ")";
            case 4 -> "sum(" + argument + ")";
            case 5 -> "min(" + argument + ")";
            case 6 -> "max(" + argument + ")";
            case 7 -> "count(DISTINCT " + argument + ")";
            case 8 -> "sum(DISTINCT " + argument + ")";
            case 9 -> "CAST(cardinality(array_agg(" + argument + ")) AS bigint)";
            default -> throw new IllegalStateException();
        };
        if (random.nextInt(6) == 0 && !aggregation.contains("cardinality")) {
            aggregation += " FILTER (WHERE " + simpleCondition(random.nextBoolean() ? scope : ImmutableList.of(alias)) + ")";
        }
        return switch (random.nextInt(8)) {
            case 0 -> "coalesce(" + aggregation + ", -1)";
            case 1 -> aggregation + " + 1";
            default -> aggregation;
        };
    }

    private String window(List<String> scope, String alias)
    {
        String partition = random.nextBoolean() ? "" : "PARTITION BY " + (random.nextInt(4) == 0 ? number(scope) : "${" + alias + ".b}") + " ";
        String all = "ORDER BY " + String.join(", ", columns(alias));
        return switch (random.nextInt(5)) {
            // Rows that are equal in all columns can be numbered in any order
            case 0 -> "rank() OVER (" + partition + all + ")";
            case 1 -> "sum(" + value(scope, alias) + ") OVER (" + partition + ")";
            case 2 -> "count(*) OVER (" + partition + "ORDER BY ${" + alias + ".a})";
            case 3 -> "dense_rank() OVER (" + partition + "ORDER BY ${" + alias + ".a} DESC)";
            case 4 -> "max(" + value(scope, alias) + ") OVER (" + partition + all + ")";
            default -> throw new IllegalStateException();
        };
    }

    private Relation relation(List<String> scope, int depth)
    {
        return switch (random.nextInt(12)) {
            case 0, 1 -> {
                // The query around this one can also be read below the FROM
                String left = newAlias();
                String right = newAlias();
                List<String> inner = ImmutableList.<String>builder().addAll(scope).add(left).add(right).build();
                yield new Simple("SELECT ${%s.a} AS a, ${%s.b} AS b, ${%s.s} AS s, ${%s.d} AS d FROM %s %s %s %s %s ON %s".formatted(
                        left,
                        right,
                        any(left, right),
                        any(left, right),
                        joinSide(scope),
                        left,
                        any("JOIN", "JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN"),
                        joinSide(scope),
                        right,
                        // A full join only supports conditions with an equality
                        "${%s.%s} = ${%s.%s}".formatted(left, any("a", "b"), right, any("a", "b")) + (random.nextInt(3) == 0 ? "" : " AND " + simpleCondition(inner))));
            }
            case 2, 3 -> {
                if (depth == 0) {
                    yield table(scope);
                }
                String alias = newAlias();
                yield new Block(new Derived(query(scope, 2, depth - 1)), alias, "${%s.a} AS a, ${%s.b} AS b, ${%s.s} AS s, ${%s.d} AS d FROM @%s".formatted(alias, alias, alias, alias, alias), ImmutableList.of());
            }
            case 4 -> depth == 0 ? table(scope) : lateral(scope, depth - 1);
            case 5 -> {
                if (scope.isEmpty()) {
                    yield table(scope);
                }
                yield new Simple("SELECT * FROM (VALUES (%s, %s, CAST('x' AS varchar), 1e0), (%s, 2, CAST('y' AS varchar), 0e0)) AS v (a, b, s, d)".formatted(number(scope), number(scope), number(scope)));
            }
            case 6 -> {
                if (scope.isEmpty()) {
                    yield table(scope);
                }
                String alias = newAlias();
                boolean outer = random.nextBoolean();
                yield new Simple("SELECT ${%s.a} AS a, u.x AS b, ${%s.s} AS s, ${%s.d} AS d FROM %s %s %s UNNEST(ARRAY[%s, %s]) AS u (x) %s".formatted(
                        alias, alias, alias, any(TABLES), alias, outer ? "LEFT JOIN" : "CROSS JOIN", number(ImmutableList.<String>builder().addAll(scope).add(alias).build()), number(scope), outer ? "ON true" : ""));
            }
            default -> table(scope);
        };
    }

    /**
     * Gives the two columns of a query the names and types of a table.
     */
    private record Derived(Query query)
            implements Relation
    {
        @Override
        public String sql()
        {
            return wrap(query.sql());
        }

        @Override
        public String evaluate(Map<String, List<String>> bindings, Executor executor)
        {
            return wrap(query.evaluate(bindings, executor));
        }

        private static String wrap(String query)
        {
            return "SELECT a, b, CAST(a AS varchar) AS s, CAST(b AS double) AS d FROM (%s) AS q (a, b)".formatted(query);
        }
    }

    private Relation lateral(List<String> scope, int depth)
    {
        String left = newAlias();
        String right = newAlias();
        String join = any("JOIN", "JOIN", "LEFT JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN");
        List<String> inner = scope;
        if (join.equals("JOIN") || join.equals("LEFT JOIN")) {
            // Other joins do not allow the right side to read the left one
            inner = ImmutableList.<String>builder().addAll(scope).add(left).build();
        }
        String condition = "true";
        if (!join.equals("FULL JOIN") && random.nextInt(3) == 0) {
            condition = "${%s.%s} %s ${%s.%s}".formatted(left, any("a", "b"), comparison(), right, any("a", "b"));
        }
        return new Lateral(
                random.nextBoolean() ? table(scope) : new Simple("SELECT * FROM %s %s".formatted(joinSide(scope), newAlias())),
                left,
                join,
                condition,
                query(inner, 2, depth),
                right,
                ImmutableList.of("${%s.a}".formatted(any(left, right)), "${%s.b}".formatted(right), "${%s.s}".formatted(left), "${%s.d}".formatted(left)));
    }

    private String joinSide(List<String> scope)
    {
        if (scope.isEmpty() || random.nextInt(3) != 0) {
            return any(TABLES);
        }
        // A column of the query around this one, which is null in a row without a match
        return "(SELECT %s AS a, b, s, d FROM %s)".formatted(random.nextBoolean() ? column(scope, "a") : number(scope), any(TABLES));
    }

    private Relation table(List<String> scope)
    {
        String table = any(TABLES);
        String alias = newAlias();
        if (scope.isEmpty() || random.nextInt(3) != 0) {
            return new Simple("SELECT a, b, s, d FROM " + table);
        }
        return new Simple("SELECT %s FROM %s %s WHERE %s".formatted(
                columns(alias).stream()
                        .map(column -> column + " AS " + column.substring(column.indexOf('.') + 1, column.length() - 1))
                        .collect(joining(", ")),
                table,
                alias,
                simpleCondition(ImmutableList.<String>builder().addAll(scope).add(alias).build())));
    }

    /**
     * Returns a condition that can have subqueries.
     */
    private String condition(List<String> scope, List<Expression> subqueries, String alias, int depth)
    {
        String condition = random.nextInt(4) == 0 || depth < 0 ? simpleCondition(scope) : correlatedCondition(scope);
        if (depth > 0 && random.nextInt(3) == 0) {
            String subquery = subqueryCondition(scope, subqueries, alias, depth);
            condition = switch (random.nextInt(4)) {
                case 0 -> "(%s OR %s)".formatted(condition, subquery);
                case 1 -> subquery;
                default -> "%s AND %s".formatted(condition, subquery);
            };
        }
        return condition;
    }

    private String correlatedCondition(List<String> scope)
    {
        if (scope.size() < 2) {
            return simpleCondition(scope);
        }
        List<String> inner = scope.subList(scope.size() - 1, scope.size());
        List<String> outer = scope.subList(0, scope.size() - 1);
        String equal = "%s = %s".formatted(column(inner, any("a", "b")), column(outer, any("a", "b")));
        return switch (random.nextInt(9)) {
            case 0, 1, 2 -> equal;
            case 3 -> equal + " AND " + simpleCondition(scope);
            case 4 -> "(%s OR %s)".formatted(equal, simpleCondition(scope));
            case 5 -> "%s IS NOT DISTINCT FROM %s".formatted(column(inner, "a"), column(outer, "a"));
            case 6 -> "%s %s %s".formatted(number(inner), comparison(), number(outer));
            case 7 -> "%s = %s".formatted(column(inner, "s"), column(outer, "s"));
            case 8 -> "%s = %s".formatted(column(inner, comparesDoubles ? "d" : "s"), column(outer, comparesDoubles ? "d" : "s"));
            default -> throw new IllegalStateException();
        };
    }

    private String simpleCondition(List<String> scope)
    {
        return switch (random.nextInt(9)) {
            case 0, 1 -> "%s = %s".formatted(number(scope), number(scope));
            case 2, 3 -> "%s %s %s".formatted(number(scope), comparison(), number(scope));
            case 4 -> "%s IS %s NULL".formatted(number(scope), any("", "NOT"));
            case 5 -> "%s > %s".formatted(number(scope), random.nextInt(0, 4));
            case 6 -> "%s = %s".formatted(column(scope, comparesDoubles ? "d" : "s"), column(scope, comparesDoubles ? "d" : "s"));
            case 7 -> "(%s < %s OR %s IS NULL)".formatted(number(scope), number(scope), column(scope, "b"));
            case 8 -> "coalesce(%s, 1) = %s".formatted(number(scope), number(scope));
            default -> throw new IllegalStateException();
        };
    }

    /**
     * Adds a subquery, and returns a number.
     */
    private String subquery(List<String> scope, List<Expression> subqueries, String alias, int depth)
    {
        if (random.nextInt(3) == 0) {
            return "IF(" + subqueryCondition(scope, subqueries, alias, depth) + ", 1, 0)";
        }
        return add(subqueries, alias, new Expression("(%s)", scalar(scope, depth), "bigint"));
    }

    private String subqueryCondition(List<String> scope, List<Expression> subqueries, String alias, int depth)
    {
        return add(subqueries, alias, switch (random.nextInt(8)) {
            case 0 -> new Expression("EXISTS (%s)", query(scope, 1, depth), "boolean");
            case 1 -> new Expression("NOT EXISTS (%s)", query(scope, 1, depth), "boolean");
            case 2, 3 -> new Expression(number(scope) + " IN (%s)", query(scope, 1, depth), "boolean");
            case 4 -> new Expression(number(scope) + " NOT IN (%s)", query(scope, 1, depth), "boolean");
            case 5 -> new Expression(number(scope) + " " + comparison() + " " + any("ANY", "ALL") + " (%s)", query(scope, 1, depth), "boolean");
            case 6, 7 -> new Expression(number(scope) + " " + comparison() + " (%s)", scalar(scope, depth), "boolean");
            default -> throw new IllegalStateException();
        });
    }

    /**
     * Returns a query that usually has one row.
     */
    private Query scalar(List<String> scope, int depth)
    {
        Query query = query(scope, 1, depth);
        if (random.nextInt(12) == 0) {
            return query;
        }
        String alias = newAlias();
        return switch (random.nextInt(5)) {
            case 0 -> new Block(new Derived(new Pair(query)), alias, "${%s.a} FROM @%s ORDER BY 1 LIMIT 1".formatted(alias, alias), ImmutableList.of());
            case 1 -> new Block(new Derived(new Pair(query)), alias, "sum(${%s.a}) FROM @%s".formatted(alias, alias), ImmutableList.of());
            default -> singleRow(scope, depth);
        };
    }

    private Query singleRow(List<String> outerScope, int depth)
    {
        return block(outerScope, depth, (scope, alias, from) -> switch (random.nextInt(6)) {
            case 0 -> value(scope, alias) + from + " ORDER BY 1" + any("", " DESC", " NULLS FIRST", " DESC NULLS LAST") + any(" LIMIT 1", " OFFSET 1 LIMIT 1");
            case 1 -> aggregation(scope, alias) + from + having(outerScope, scope, alias);
            default -> aggregation(scope, alias) + from;
        });
    }

    private record Pair(Query query)
            implements Query
    {
        @Override
        public String sql()
        {
            return "SELECT a, a FROM (%s) AS p (a)".formatted(query.sql());
        }

        @Override
        public String evaluate(Map<String, List<String>> bindings, Executor executor)
        {
            return "SELECT a, a FROM (%s) AS p (a)".formatted(query.evaluate(bindings, executor));
        }
    }

    private static String add(List<Expression> subqueries, String alias, Expression subquery)
    {
        subqueries.add(subquery);
        return "#{%s.%s}".formatted(alias, subqueries.size() - 1);
    }

    private String number(List<String> scope)
    {
        return switch (random.nextInt(12)) {
            case 0 -> column(scope, "a") + " + 1";
            case 1 -> column(scope, "a") + " + " + column(scope, "b");
            case 2 -> "CAST(length(" + column(scope, "s") + ") AS bigint)";
            // Tells positive from negative zeros
            case 3 -> comparesDoubles ? column(scope, "b") : "IF(1e0 / " + column(scope, "d") + " < 0e0, BIGINT '1', BIGINT '0')";
            case 4 -> random.nextInt(3) == 0 ? "10 / " + column(scope, "b") : column(scope, "b");
            case 5, 6, 7 -> column(scope, "b");
            default -> column(scope, "a");
        };
    }

    private String column(List<String> scope, String column)
    {
        // The closest relations are more likely
        int index = scope.size() - 1;
        while (index > 0 && random.nextInt(2) == 0) {
            index--;
        }
        return "${" + scope.get(index) + "." + column + "}";
    }

    private static List<String> columns(String alias)
    {
        return COLUMNS.stream()
                .map(column -> "${" + alias + "." + column + "}")
                .collect(toImmutableList());
    }

    private static String list(int columns, Supplier<String> expression)
    {
        return IntStream.range(0, columns)
                .mapToObj(_ -> expression.get())
                .collect(joining(", "));
    }

    private String comparison()
    {
        return any("=", "<>", "<", "<=", ">", ">=");
    }

    private String any(String... values)
    {
        return values[random.nextInt(values.length)];
    }

    private String any(List<String> values)
    {
        return values.get(random.nextInt(values.size()));
    }

    private String newAlias()
    {
        relations++;
        return "r" + relations;
    }

    private static Map<String, List<String>> withRow(Map<String, List<String>> bindings, String alias, List<String> row)
    {
        Map<String, List<String>> result = new HashMap<>(bindings);
        result.put(alias, row);
        return result;
    }

    private static String values(List<List<String>> rows, List<String> names, List<String> types)
    {
        if (rows.isEmpty()) {
            String nulls = types.stream()
                    .map("CAST(NULL AS %s)"::formatted)
                    .collect(joining(", "));
            return "SELECT * FROM (VALUES (%s)) AS v (%s) WHERE false".formatted(nulls, String.join(", ", names));
        }
        String values = rows.stream()
                .map(row -> "(" + String.join(", ", row) + ")")
                .collect(joining(", "));
        return "SELECT * FROM (VALUES %s) AS v (%s)".formatted(values, String.join(", ", names));
    }

    private static String names(String template)
    {
        return replace(COLUMN, template, match -> match.group(1) + "." + match.group(2));
    }

    private static String bind(String template, Map<String, List<String>> bindings)
    {
        return replace(COLUMN, template, match -> {
            List<String> row = bindings.get(match.group(1));
            return row == null ? match.group(1) + "." + match.group(2) : row.get(COLUMNS.indexOf(match.group(2)));
        });
    }

    private static String replace(Pattern pattern, String template, Function<Matcher, String> replacement)
    {
        Matcher matcher = pattern.matcher(template);
        StringBuilder result = new StringBuilder();
        while (matcher.find()) {
            matcher.appendReplacement(result, Matcher.quoteReplacement(replacement.apply(matcher)));
        }
        matcher.appendTail(result);
        return result.toString();
    }
}
