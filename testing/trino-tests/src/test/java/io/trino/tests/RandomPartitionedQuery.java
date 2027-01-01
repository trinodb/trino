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

import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.SystemSessionProperties.JOIN_DISTRIBUTION_TYPE;
import static io.trino.SystemSessionProperties.JOIN_REORDERING_STRATEGY;
import static io.trino.SystemSessionProperties.PUSH_PARTIAL_AGGREGATION_THROUGH_JOIN;

/**
 * A random query, together with a second query that has the same rows. The second one splits the rows by a random predicate
 * into the rows that pass it, the rows that fail it, and the rows for which it is null (Ternary Logic Partitioning). A bug of
 * the optimizer that changes both the same way is unlikely, so this does not need another optimizer to compare with.
 * <p>
 * The rows do not depend on the plan, and no plan can fail: IF, CASE or TRY protects each expression that could. AND does not,
 * because its terms can be evaluated in any order. Equal doubles can still have a different sign of zero.
 */
final class RandomPartitionedQuery
{
    private static final List<String> TABLES = ImmutableList.of(
            "t1",
            "t2",
            "t3",
            "t1",
            "t2",
            "(VALUES (BIGINT '1', BIGINT '0', 'x', 1e0), (BIGINT '1', NULL, 'x', 0e0), (BIGINT '2', BIGINT '2', NULL, NULL)) v (a, b, s, d)",
            "only_nulls",
            "no_rows");
    private static final int MAX_DEPTH = 3;
    private static final int EXPRESSION_DEPTH = 2;
    // Rows that are equal in all columns can be in any order
    private static final String TOTAL_ORDER = "%1$s.a, %1$s.b, %1$s.s, %1$s.d";

    private final RandomChoices choices;
    private final String whole;
    private final String partitioned;
    private final Map<String, String> sessionProperties;
    private int aliases;

    public RandomPartitionedQuery(RandomChoices choices)
    {
        this.choices = choices;
        Partitioning partitioning = partitioning();
        this.whole = partitioning.whole();
        this.partitioned = partitioning.partitioned();
        this.sessionProperties = ImmutableMap.of(
                JOIN_DISTRIBUTION_TYPE, oneOf("AUTOMATIC", "PARTITIONED", "BROADCAST"),
                JOIN_REORDERING_STRATEGY, oneOf("AUTOMATIC", "NONE", "ELIMINATE_CROSS_JOINS"),
                PUSH_PARTIAL_AGGREGATION_THROUGH_JOIN, oneOf("true", "false"));
    }

    public String whole()
    {
        return whole;
    }

    /**
     * Returns a query with the same rows as the whole one, in another order
     */
    public String partitioned()
    {
        return partitioned;
    }

    /**
     * Returns settings of the optimizer that the rows do not depend on
     */
    public Map<String, String> sessionProperties()
    {
        return sessionProperties;
    }

    private record Partitioning(String whole, String partitioned) {}

    /**
     * The expressions of each type that other expressions are made of
     */
    private record Columns(List<String> numbers, List<String> strings, List<String> doubles)
    {
        static Columns of(String... relations)
        {
            return new Columns(
                    Stream.of(relations).flatMap(relation -> Stream.of(relation + ".a", relation + ".b")).collect(toImmutableList()),
                    Stream.of(relations).map(relation -> relation + ".s").collect(toImmutableList()),
                    Stream.of(relations).map(relation -> relation + ".d").collect(toImmutableList()));
        }
    }

    private Partitioning partitioning()
    {
        String alias = newAlias();
        String rows = "%1$s.a, %1$s.b, %1$s.s, %1$s.d".formatted(alias);
        return switch (choices.next(8)) {
            case 0, 1 -> {
                String from = " FROM (" + relation(MAX_DEPTH) + ") " + alias;
                yield partitions("SELECT " + rows + from, " WHERE ", filter(alias, MAX_DEPTH - 1), " UNION ALL ");
            }
            case 2, 3 -> {
                // Also checks that the predicate has the same value in the select list, where no row depends on it
                String from = " FROM (" + relation(MAX_DEPTH) + ") " + alias;
                String predicate = filter(alias, MAX_DEPTH - 1);
                yield new Partitioning(
                        "SELECT " + rows + ", CASE WHEN " + predicate + " THEN 1 WHEN NOT (" + predicate + ") THEN 2 ELSE 3 END" + from,
                        "SELECT " + rows + ", 1" + from + " WHERE " + predicate +
                                " UNION ALL SELECT " + rows + ", 2" + from + " WHERE NOT (" + predicate + ")" +
                                " UNION ALL SELECT " + rows + ", 3" + from + " WHERE (" + predicate + ") IS NULL");
            }
            case 4 -> {
                String from = " FROM (" + relation(MAX_DEPTH) + ") " + alias;
                yield partitions("SELECT DISTINCT " + rows + from, " WHERE ", filter(alias, MAX_DEPTH - 1), " UNION ");
            }
            case 5 -> {
                String from = " FROM (" + relation(MAX_DEPTH) + ") " + alias;
                boolean grouped = choices.next(2) == 0;
                String select = "SELECT " + (grouped ? alias + ".a" : "1") + " AS k, count(*) AS c, sum(" + alias + ".b) AS n, min(" + alias + ".b) AS l, max(" + alias + ".s) AS h" + from;
                String groupBy = grouped ? " GROUP BY " + alias + ".a" : "";
                String predicate = filter(alias, MAX_DEPTH - 1);
                yield new Partitioning(
                        select + groupBy,
                        "SELECT k, CAST(sum(c) AS bigint), CAST(sum(n) AS bigint), min(l), max(h) FROM (" +
                                select + " WHERE " + predicate + groupBy + " UNION ALL " +
                                select + " WHERE NOT (" + predicate + ")" + groupBy + " UNION ALL " +
                                select + " WHERE (" + predicate + ") IS NULL" + groupBy + ") GROUP BY k");
            }
            case 6 -> {
                String groups = "SELECT %1$s.a, %1$s.b, count(*), sum(%1$s.b), max(%1$s.s)".formatted(alias) + " FROM (" + relation(MAX_DEPTH - 1) + ") " + alias + " GROUP BY " + grouping(alias);
                Columns columns = new Columns(
                        ImmutableList.of(alias + ".a", alias + ".b", "count(*)", "sum(" + alias + ".b)", "count(DISTINCT " + alias + ".s)"),
                        ImmutableList.of("max(" + alias + ".s)"),
                        ImmutableList.of("max(" + alias + ".d)"));
                yield partitions(groups, " HAVING ", predicate(columns, EXPRESSION_DEPTH), " UNION ALL ");
            }
            case 7 -> {
                String right = newAlias();
                String select = "SELECT %1$s.a, %2$s.b, %1$s.s, %2$s.d".formatted(alias, right);
                String leftRows = " FROM (" + relation(MAX_DEPTH - 1) + ") " + alias;
                String rightRows = " JOIN (" + relation(MAX_DEPTH - 1) + ") " + right;
                String predicate = joinPredicate(alias, right);
                Partitioning joins = partitions(select + leftRows + rightRows, " ON ", predicate, " UNION ALL ");
                yield new Partitioning(select + leftRows + " CROSS" + rightRows, joins.partitioned());
            }
            default -> throw new IllegalStateException();
        };
    }

    private static Partitioning partitions(String query, String clause, String predicate, String union)
    {
        return new Partitioning(
                query,
                query + clause + predicate + union + query + clause + "NOT (" + predicate + ")" + union + query + clause + "(" + predicate + ") IS NULL");
    }

    /**
     * Returns a query with the columns a and b, which are numbers, s, which is a string, and d, which is a double
     */
    private String relation(int depth)
    {
        if (depth == 0) {
            return table();
        }
        String alias = newAlias();
        return switch (choices.next(25)) {
            case 0, 1 -> table();
            case 2, 3 -> {
                String from = from(alias, depth);
                yield "SELECT %1$s.a, %1$s.b, %1$s.s, %1$s.d".formatted(alias) + from + " WHERE " + filter(alias, depth - 1);
            }
            case 4, 5 -> {
                String from = from(alias, depth);
                String where = choices.next(2) == 0 ? "" : " WHERE " + filter(alias, depth - 1);
                yield projection(Columns.of(alias)) + from + where;
            }
            case 6, 7, 8, 9 -> join(alias, depth);
            case 10, 11 -> {
                String from = from(alias, depth);
                yield aggregation(alias, from) + (choices.next(3) == 0 ? " HAVING " + having(alias) : "");
            }
            case 12 -> {
                // No group
                String from = from(alias, depth);
                Columns columns = Columns.of(alias);
                yield "SELECT " + aggregate(columns) + " AS a, " + aggregate(columns) + " AS b, max(" + string(columns, 1) + ") AS s, CAST(" + aggregate(columns) + " AS double) AS d" + from;
            }
            case 13, 14 -> {
                String from = from(alias, depth);
                yield "SELECT " + window(alias) + " AS a, " + alias + ".b, " + alias + ".s, " + alias + ".d" + from;
            }
            case 15 -> {
                String from = from(alias, depth);
                String numbers = "ARRAY[" + number(Columns.of(alias), 1) + ", " + number(Columns.of(alias), 1) + (choices.next(3) == 0 ? ", " + alias + ".a" : "") + "]";
                // An array without elements, or no array
                numbers = switch (choices.next(4)) {
                    case 1 -> "IF(" + predicate(Columns.of(alias), 1) + ", " + numbers + ")";
                    case 2 -> "filter(" + numbers + ", x -> x > 1)";
                    default -> numbers;
                };
                String unnested = newAlias();
                yield "SELECT %1$s.a, %2$s.x AS b, %1$s.s, CAST(%2$s.n AS double) AS d".formatted(alias, unnested) + from +
                        (choices.next(2) == 0 ? " CROSS JOIN UNNEST(" + numbers + ") WITH ORDINALITY " + unnested + " (x, n)" : " LEFT JOIN UNNEST(" + numbers + ") WITH ORDINALITY " + unnested + " (x, n) ON true");
            }
            case 16, 17 -> "SELECT *" + from(alias, depth) + oneOf(" UNION ALL ", " UNION ", " INTERSECT ", " EXCEPT ", " INTERSECT ALL ", " EXCEPT ALL ") + "SELECT *" + from(newAlias(), depth);
            case 18 -> {
                String from = from(alias, depth);
                yield "SELECT DISTINCT " + projection(Columns.of(alias)).substring("SELECT ".length()) + from;
            }
            case 19 -> {
                String from = from(alias, depth);
                yield "SELECT %1$s.a, %1$s.b, %1$s.s, %1$s.d".formatted(alias) + from + " ORDER BY " + TOTAL_ORDER.formatted(alias).replace(".a,", ".a" + oneOf("", " DESC", " NULLS FIRST", " DESC NULLS LAST") + ",") +
                        oneOf(" LIMIT 2", " LIMIT 1", " OFFSET 1", " OFFSET 1 LIMIT 2", " LIMIT 0", " FETCH FIRST 2 ROWS WITH TIES");
            }
            case 20, 21 -> {
                String from = from(alias, depth);
                String division = oneOf("IF(%1$s <> 0, 10 / %1$s)", "CASE WHEN %1$s = 0 THEN -1 ELSE 10 %% %1$s END", "TRY(10 / %1$s)").formatted(alias + oneOf(".b", ".a"));
                String projection = "SELECT " + division + " AS a, %1$s.b, %1$s.s, %1$s.d".formatted(alias) + from;
                yield switch (choices.next(3)) {
                    case 0 -> projection;
                    case 1 -> "SELECT %1$s.a, %1$s.b, %1$s.s, %1$s.d".formatted(alias) + from + " WHERE " + division + " " + comparison() + " " + number(Columns.of(alias), 0);
                    case 2 -> {
                        String outer = newAlias();
                        yield "SELECT %1$s.a, %1$s.b, %1$s.s, %1$s.d".formatted(outer) + " FROM (" + projection + ") " + outer + " WHERE " + predicate(Columns.of(outer), 1);
                    }
                    default -> throw new IllegalStateException();
                };
            }
            case 22, 23 -> {
                String from = from(alias, depth);
                yield "SELECT " + scalarSubquery(alias, depth - 1) + " AS a, %1$s.b, %1$s.s, %1$s.d".formatted(alias) + from;
            }
            case 24 -> {
                // A query that is used twice
                String name = newAlias();
                String right = newAlias();
                yield "WITH " + name + " AS (" + relation(depth - 1) + ") SELECT %1$s.a, %2$s.b, %1$s.s, %2$s.d FROM ".formatted(alias, right) +
                        name + " " + alias + " " + joinType() + " " + name + " " + right + " ON " + joinCondition(alias, right);
            }
            default -> throw new IllegalStateException();
        };
    }

    private String from(String alias, int depth)
    {
        return " FROM (" + relation(depth - 1) + ") " + alias;
    }

    private String table()
    {
        return "SELECT a, b, s, d FROM " + TABLES.get(choices.next(TABLES.size()));
    }

    private String projection(Columns columns)
    {
        return "SELECT " +
                number(columns, EXPRESSION_DEPTH) + " AS a, " +
                number(columns, EXPRESSION_DEPTH) + " AS b, " +
                "CAST(" + string(columns, 1) + " AS varchar) AS s, " +
                doubleNumber(columns, 1) + " AS d";
    }

    private String join(String left, int depth)
    {
        String right = newAlias();
        String select = "SELECT %s.a, %s.b, %s.s, %s.d".formatted(oneOf(left, right), oneOf(right, left), oneOf(left, right), oneOf(right, left));
        String leftRows = " FROM (" + relation(depth - 1) + ") " + left + " ";
        String rightRows = " (" + relation(depth - 1) + ") " + right;
        if (choices.next(10) == 9) {
            return select + leftRows + "CROSS JOIN" + rightRows + " WHERE " + joinPredicate(left, right);
        }
        String join = select + leftRows + joinType() + rightRows + " ON " + joinCondition(left, right);
        return switch (choices.next(3)) {
            case 0, 1 -> join;
            // Can make an outer join an inner join
            case 2 -> join + " WHERE " + predicate(Columns.of(left, right), 1);
            default -> throw new IllegalStateException();
        };
    }

    private String joinType()
    {
        return oneOf("JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN");
    }

    private String joinCondition(String left, String right)
    {
        // A full join only supports conditions with an equality
        String condition = left + "." + oneOf("a", "b") + " = " + right + "." + oneOf("a", "b");
        return switch (choices.next(6)) {
            case 0, 1 -> condition;
            case 2 -> condition + " AND " + predicate(Columns.of(left, right), 1);
            case 3 -> condition + " AND " + predicate(Columns.of(oneOf(left, right)), 1);
            case 4 -> condition + " AND " + left + ".s = " + right + ".s";
            case 5 -> condition + " AND " + left + ".b IS NOT DISTINCT FROM " + right + ".b";
            default -> throw new IllegalStateException();
        };
    }

    private String joinPredicate(String left, String right)
    {
        return switch (choices.next(3)) {
            case 0 -> joinCondition(left, right);
            case 1 -> predicate(Columns.of(left, right), EXPRESSION_DEPTH);
            case 2 -> "(" + joinCondition(left, right) + " OR " + predicate(Columns.of(left, right), 1) + ")";
            default -> throw new IllegalStateException();
        };
    }

    private String grouping(String alias)
    {
        return oneOf(
                "%1$s.a, %1$s.b",
                "ROLLUP (%1$s.a, %1$s.b)",
                "CUBE (%1$s.a, %1$s.b)",
                "GROUPING SETS ((%1$s.a), (%1$s.b))",
                "GROUPING SETS ((%1$s.a, %1$s.b), (%1$s.a), (%1$s.a), ())",
                "%1$s.a, ROLLUP (%1$s.b)").formatted(alias);
    }

    private String aggregation(String alias, String from)
    {
        Columns columns = Columns.of(alias);
        String b = aggregate(columns);
        String d = "CAST(" + aggregate(columns) + " AS double)";
        if (choices.next(3) == 0) {
            return "SELECT %1$s.a, ".formatted(alias) + b + " AS b, max(" + alias + ".s) AS s, " + d + " AS d" + from + " GROUP BY " + alias + ".a";
        }
        String grouping = grouping(alias);
        String a = oneOf("%1$s.a", "%1$s.b AS a", "%1$s.a + %1$s.b AS a", "CAST(grouping(%1$s.a, %1$s.b) AS bigint) AS a", "coalesce(%1$s.a, -1) AS a").formatted(alias);
        return "SELECT " + a + ", " + b + " AS b, max(" + alias + ".s) AS s, " + d + " AS d" + from + " GROUP BY " + grouping;
    }

    private String having(String alias)
    {
        return predicate(
                new Columns(
                        // All groupings have this column or make it null
                        ImmutableList.of(alias + ".a", "count(*)", "sum(" + alias + ".b)"),
                        ImmutableList.of("max(" + alias + ".s)"),
                        ImmutableList.of("max(" + alias + ".d)")),
                1);
    }

    private String aggregate(Columns columns)
    {
        String argument = number(columns, 1);
        String aggregate = switch (choices.next(11)) {
            case 0 -> "count(*)";
            case 1 -> "sum(" + argument + ")";
            case 2 -> "count(" + argument + ")";
            case 3 -> "min(" + argument + ")";
            case 4 -> "max(" + argument + ")";
            case 5 -> "count(DISTINCT " + argument + ")";
            case 6 -> "sum(DISTINCT " + argument + ")";
            case 7 -> "count(DISTINCT " + string(columns, 1) + ")";
            case 8 -> "CAST(round(avg(" + argument + ") * 4) AS bigint)";
            case 9 -> "count_if(" + predicate(columns, 1) + ")";
            case 10 -> "CAST(cardinality(array_agg(" + argument + ")) AS bigint)";
            default -> throw new IllegalStateException();
        };
        if (choices.next(5) == 4 && aggregate.endsWith(")") && !aggregate.startsWith("CAST")) {
            aggregate += " FILTER (WHERE " + predicate(columns, 1) + ")";
        }
        return aggregate;
    }

    private String window(String alias)
    {
        Columns columns = Columns.of(alias);
        String partition = switch (choices.next(4)) {
            case 0 -> "";
            case 1 -> "PARTITION BY " + alias + ".b ";
            case 2 -> "PARTITION BY " + alias + ".a, " + alias + ".s ";
            case 3 -> "PARTITION BY " + number(columns, 1) + " ";
            default -> throw new IllegalStateException();
        };
        String order = partition + "ORDER BY " + TOTAL_ORDER.formatted(alias);
        String argument = number(columns, 1);
        return switch (choices.next(9)) {
            case 0 -> "rank() OVER (" + partition + "ORDER BY " + alias + ".a)";
            case 1 -> "sum(" + argument + ") OVER (" + partition + ")";
            case 2 -> "row_number() OVER (" + order + ")";
            case 3 -> "count(*) OVER (" + partition + "ORDER BY " + alias + ".a DESC)";
            case 4 -> "max(" + argument + ") OVER (" + order + " ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING)";
            case 5 -> "lag(" + argument + ") OVER (" + order + ")";
            case 6 -> "lead(" + argument + ", 2, 7) OVER (" + order + ")";
            case 7 -> "first_value(" + argument + ") " + oneOf("", "IGNORE NULLS ") + "OVER (" + order + ")";
            case 8 -> "dense_rank() OVER (" + partition + "ORDER BY " + alias + ".b DESC NULLS LAST)";
            default -> throw new IllegalStateException();
        };
    }

    /**
     * Returns a condition on the rows of a relation that can have subqueries
     */
    private String filter(String alias, int depth)
    {
        Columns columns = Columns.of(alias);
        if (depth == 0) {
            return predicate(columns, EXPRESSION_DEPTH);
        }
        return switch (choices.next(7)) {
            case 0, 1, 2 -> predicate(columns, EXPRESSION_DEPTH);
            case 3, 4 -> subqueryPredicate(alias, depth);
            case 5 -> "(" + subqueryPredicate(alias, depth) + " AND " + predicate(columns, 1) + ")";
            case 6 -> "(" + predicate(columns, 1) + " OR " + subqueryPredicate(alias, depth) + ")";
            default -> throw new IllegalStateException();
        };
    }

    private String subqueryPredicate(String outer, int depth)
    {
        String value = number(Columns.of(outer), 1);
        String inner = newAlias();
        String rows = " FROM (" + relation(depth - 1) + ") " + inner;
        return switch (choices.next(8)) {
            case 0, 1 -> oneOf("EXISTS", "NOT EXISTS") + " (SELECT 1" + rows + " WHERE " + correlation(outer, inner) + ")";
            case 2, 3 -> value + oneOf(" IN ", " NOT IN ") + "(SELECT " + inner + "." + oneOf("a", "b") + rows + ")";
            case 4 -> value + oneOf(" IN ", " NOT IN ") + "(SELECT " + inner + "." + oneOf("a", "b") + rows + " WHERE " + correlation(outer, inner) + ")";
            case 5 -> value + " " + comparison() + " " + oneOf("ALL", "ANY") + " (SELECT " + inner + "." + oneOf("a", "b") + rows + ")";
            case 6, 7 -> value + " " + comparison() + " (SELECT " + aggregate(Columns.of(inner)) + rows + " WHERE " + correlation(outer, inner) + ")";
            default -> throw new IllegalStateException();
        };
    }

    private String scalarSubquery(String outer, int depth)
    {
        if (choices.next(4) == 3) {
            return "IF(" + subqueryPredicate(outer, Math.max(1, depth)) + ", 1, 0)";
        }
        String inner = newAlias();
        return "(SELECT " + aggregate(Columns.of(inner)) + " FROM (" + relation(Math.max(0, depth - 1)) + ") " + inner + " WHERE " + correlation(outer, inner) + ")";
    }

    private String correlation(String outer, String inner)
    {
        String equality = inner + "." + oneOf("a", "b") + " = " + outer + "." + oneOf("a", "b");
        return switch (choices.next(7)) {
            case 0, 1, 2 -> equality;
            case 3 -> equality + " AND " + predicate(Columns.of(inner), 1);
            case 4 -> equality + " AND " + predicate(Columns.of(inner, outer), 1);
            case 5 -> predicate(Columns.of(inner, outer), 1);
            case 6 -> predicate(Columns.of(inner), 1);
            default -> throw new IllegalStateException();
        };
    }

    /**
     * Returns a boolean expression that does not fail for any row
     */
    private String predicate(Columns columns, int depth)
    {
        if (depth == 0) {
            return simplePredicate(columns);
        }
        return switch (choices.next(14)) {
            case 0, 1, 2, 3, 4 -> simplePredicate(columns);
            case 5 -> "(" + predicate(columns, depth - 1) + " AND " + predicate(columns, depth - 1) + ")";
            case 6 -> "(" + predicate(columns, depth - 1) + " OR " + predicate(columns, depth - 1) + ")";
            case 7 -> "NOT (" + predicate(columns, depth - 1) + ")";
            case 8 -> "((" + predicate(columns, depth - 1) + ") IS NULL)";
            case 9 -> "coalesce(" + predicate(columns, depth - 1) + ", " + oneOf("true", "false") + ")";
            case 10 -> "CASE WHEN " + predicate(columns, depth - 1) + " THEN " + predicate(columns, depth - 1) + " ELSE " + oneOf("false", "true", "NULL") + " END";
            case 11 -> "IF(" + predicate(columns, depth - 1) + ", " + predicate(columns, depth - 1) + ")";
            case 12 -> {
                String divisor = column(columns.numbers());
                yield "IF(" + divisor + " <> 0, 10 / " + divisor + " " + comparison() + " " + number(columns, 0) + ", " + oneOf("false", "true", "NULL") + ")";
            }
            case 13 -> {
                String divisor = column(columns.numbers());
                String division = "10 / " + divisor + " " + comparison() + " " + number(columns, 0);
                yield oneOf(
                        "TRY(" + division + ")",
                        "CASE WHEN " + divisor + " = 0 THEN true WHEN " + division + " THEN NULL ELSE false END",
                        "IF(" + divisor + " <> 0 AND " + simplePredicate(columns) + ", " + division + ", false)");
            }
            default -> throw new IllegalStateException();
        };
    }

    private String simplePredicate(Columns columns)
    {
        return switch (choices.next(15)) {
            case 0, 1, 2 -> number(columns, 1) + " " + comparison() + " " + number(columns, 1);
            case 3, 4 -> column(columns.numbers()) + " " + comparison() + " " + literal();
            case 5 -> "(" + number(columns, 1) + " IS NULL)";
            case 6 -> "(" + number(columns, 1) + " IS NOT NULL)";
            case 7 -> number(columns, 1) + oneOf(" IN (", " NOT IN (") + literal() + ", " + literal() + oneOf("", ", NULL") + ")";
            case 8 -> number(columns, 1) + oneOf(" BETWEEN ", " NOT BETWEEN ") + literal() + " AND " + number(columns, 0);
            case 9 -> string(columns, 1) + " " + comparison() + " " + string(columns, 0);
            case 10 -> column(columns.strings()) + oneOf(" LIKE 'x%'", " NOT LIKE '%y'", " LIKE '_'");
            case 11 -> doubleNumber(columns, 1) + " " + comparison() + " " + doubleNumber(columns, 0);
            case 12 -> "(" + number(columns, 1) + oneOf(" IS NOT DISTINCT FROM ", " IS DISTINCT FROM ") + number(columns, 1) + ")";
            case 13 -> oneOf("true", "false", "CAST(NULL AS boolean)");
            case 14 -> column(columns.numbers()) + " = " + column(columns.numbers());
            default -> throw new IllegalStateException();
        };
    }

    /**
     * Returns an expression of type bigint that does not fail for any row
     */
    private String number(Columns columns, int depth)
    {
        if (depth == 0) {
            return choices.next(4) == 3 ? literal() : column(columns.numbers());
        }
        return switch (choices.next(20)) {
            case 0, 1, 2, 3, 4, 5 -> column(columns.numbers());
            case 6 -> literal();
            case 7 -> "(" + number(columns, depth - 1) + oneOf(" + ", " - ") + number(columns, depth - 1) + ")";
            case 8 -> "(" + number(columns, depth - 1) + " * " + literal() + ")";
            case 9 -> "coalesce(" + number(columns, depth - 1) + ", " + number(columns, depth - 1) + ")";
            case 10 -> "CASE WHEN " + predicate(columns, depth - 1) + " THEN " + number(columns, depth - 1) + " ELSE " + number(columns, depth - 1) + " END";
            case 11 -> "IF(" + predicate(columns, depth - 1) + ", " + number(columns, depth - 1) + ")";
            case 12 -> "TRY(10 / " + number(columns, depth - 1) + ")";
            case 13 -> {
                String divisor = number(columns, depth - 1);
                yield "CASE WHEN " + divisor + " <> 0 THEN 10 / " + divisor + " END";
            }
            case 14 -> "nullif(" + number(columns, depth - 1) + ", " + number(columns, depth - 1) + ")";
            case 15 -> "(10 / nullif(" + number(columns, depth - 1) + ", 0))";
            case 16 -> "CAST(length(" + string(columns, depth - 1) + ") AS bigint)";
            case 17 -> oneOf("greatest", "least") + "(" + number(columns, depth - 1) + ", " + number(columns, depth - 1) + ")";
            case 18 -> "CASE " + number(columns, depth - 1) + " WHEN " + literal() + " THEN " + number(columns, depth - 1) + " WHEN " + number(columns, depth - 1) + " THEN " + literal() + " END";
            case 19 -> "TRY(CAST(" + string(columns, depth - 1) + " AS bigint))";
            default -> throw new IllegalStateException();
        };
    }

    private String string(Columns columns, int depth)
    {
        if (depth == 0) {
            return choices.next(4) == 3 ? oneOf("'x'", "'yy'", "''") : column(columns.strings());
        }
        return switch (choices.next(9)) {
            case 0, 1, 2, 3 -> column(columns.strings());
            case 4 -> oneOf("'x'", "'yy'", "''");
            case 5 -> "coalesce(" + column(columns.strings()) + ", 'x')";
            case 6 -> "CAST(" + number(columns, depth - 1) + " AS varchar)";
            case 7 -> "(" + column(columns.strings()) + " || 'y')";
            case 8 -> "IF(" + predicate(columns, depth - 1) + ", " + column(columns.strings()) + ", 'x')";
            default -> throw new IllegalStateException();
        };
    }

    private String doubleNumber(Columns columns, int depth)
    {
        if (depth == 0) {
            return choices.next(4) == 3 ? oneOf("1e0", "0e0") : column(columns.doubles());
        }
        return switch (choices.next(6)) {
            case 0, 1, 2 -> column(columns.doubles());
            case 3 -> "CAST(" + number(columns, depth - 1) + " AS double)";
            case 4 -> "coalesce(" + column(columns.doubles()) + ", 1e0)";
            case 5 -> "IF(" + predicate(columns, depth - 1) + ", " + column(columns.doubles()) + ")";
            default -> throw new IllegalStateException();
        };
    }

    private String literal()
    {
        return oneOf("BIGINT '1'", "BIGINT '0'", "BIGINT '2'", "BIGINT '3'", "BIGINT '-1'", "CAST(NULL AS bigint)");
    }

    private String comparison()
    {
        return oneOf("=", "<>", "<", "<=", ">", ">=");
    }

    private String column(List<String> columns)
    {
        return columns.get(choices.next(columns.size()));
    }

    private String oneOf(String... options)
    {
        return options[choices.next(options.length)];
    }

    private String newAlias()
    {
        aliases++;
        return "r" + aliases;
    }
}
