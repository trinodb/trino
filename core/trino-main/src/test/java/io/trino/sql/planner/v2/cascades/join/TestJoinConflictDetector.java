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
package io.trino.sql.planner.v2.cascades.join;

import com.google.common.collect.HashMultiset;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Multiset;
import io.trino.sql.planner.v2.cascades.join.JoinConflictDetector.Kind;
import io.trino.sql.planner.v2.cascades.join.JoinHypergraph.Hyperedge;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.function.Predicate;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.MoreCollectors.toOptional;
import static io.trino.sql.planner.v2.cascades.join.JoinConflictDetector.Kind.FULL;
import static io.trino.sql.planner.v2.cascades.join.JoinConflictDetector.Kind.INNER;
import static io.trino.sql.planner.v2.cascades.join.JoinConflictDetector.Kind.LEFT;
import static io.trino.sql.planner.v2.cascades.join.JoinConflictDetector.Kind.SEMI;
import static io.trino.sql.planner.v2.cascades.join.RelationSets.isSubset;
import static org.assertj.core.api.Assertions.assertThat;

class TestJoinConflictDetector
{
    private static final int A = 0;
    private static final int B = 1;
    private static final int C = 2;

    @Test
    void testJoinsThatCanTradePlaces()
    {
        // both orders for a join of three relations in a chain
        assertThat(countOrders(join(INNER, join(INNER, table(A), table(B), equal(A, B)), table(C), equal(B, C)))).isEqualTo(2);
        assertThat(countOrders(join(LEFT, join(INNER, table(A), table(B), equal(A, B)), table(C), equal(B, C)))).isEqualTo(2);
        assertThat(countOrders(join(LEFT, join(LEFT, table(A), table(B), equal(A, B)), table(C), equal(A, C)))).isEqualTo(2);
        assertThat(countOrders(join(LEFT, join(LEFT, table(A), table(B), equal(A, B)), table(C), equal(B, C)))).isEqualTo(2);
        assertThat(countOrders(join(LEFT, table(A), join(LEFT, table(B), table(C), equal(B, C)), equal(A, B)))).isEqualTo(2);
        assertThat(countOrders(join(SEMI, join(INNER, table(A), table(B), equal(A, B)), table(C), equal(B, C)))).isEqualTo(2);
        assertThat(countOrders(join(INNER, join(SEMI, table(A), table(B), equal(A, B)), table(C), equal(A, C)))).isEqualTo(2);
        assertThat(countOrders(join(FULL, join(FULL, table(A), table(B), equal(A, B)), table(C), equal(B, C)))).isEqualTo(2);
        assertThat(countOrders(join(LEFT, join(FULL, table(A), table(B), equal(A, B)), table(C), equal(B, C)))).isEqualTo(2);
    }

    @Test
    void testJoinsThatCannotTradePlaces()
    {
        assertThat(countOrders(join(LEFT, table(A), join(INNER, table(B), table(C), equal(B, C)), equal(A, B)))).isEqualTo(1);
        assertThat(countOrders(join(INNER, join(LEFT, table(A), table(B), equal(A, B)), table(C), equalOrNull(B, C)))).isEqualTo(1);
        assertThat(countOrders(join(LEFT, join(LEFT, table(A), table(B), equal(A, B)), table(C), equalOrNull(B, C)))).isEqualTo(1);
        assertThat(countOrders(join(SEMI, join(LEFT, table(A), table(B), equal(A, B)), table(C), equal(B, C)))).isEqualTo(1);
        assertThat(countOrders(join(FULL, join(INNER, table(A), table(B), equal(A, B)), table(C), equal(B, C)))).isEqualTo(1);
        assertThat(countOrders(join(FULL, join(LEFT, table(A), table(B), equal(A, B)), table(C), equal(B, C)))).isEqualTo(1);
    }

    @Test
    void testAllOrdersHaveSameRows()
    {
        int reordered = 0;
        for (int seed = 0; seed < 20_000; seed++) {
            Random random = new Random(seed);
            List<Integer> relations = new ArrayList<>(IntStream.range(0, 3 + random.nextInt(3)).boxed().toList());
            Collections.shuffle(relations, random);
            Island island = new Island(relations.size(), randomTree(random, relations));
            if (island.verifyOrders(random) > relations.size() - 1) {
                reordered++;
            }
        }
        assertThat(reordered).isGreaterThan(5_000);
    }

    private static int countOrders(Tree tree)
    {
        long all = tree.relations();
        return (int) new Island(Long.bitCount(all), tree).pairs().stream()
                .filter(pair -> pair.relations() == all)
                .count();
    }

    /**
     * Compares the values of two relations, or the value of one relation with itself.
     *
     * @param nullsMatch the relations whose nulls are equal to every value, but not to another null
     */
    private record Condition(int left, int right, long nullsMatch)
    {
        /**
         * Returns null when the result is unknown.
         */
        Boolean evaluate(Integer[] row)
        {
            if (row[left] == null && row[right] == null) {
                return null;
            }
            if (row[left] == null || row[right] == null) {
                int missing = row[left] == null ? left : right;
                return (nullsMatch & (1L << missing)) != 0 ? true : null;
            }
            return row[left].equals(row[right]);
        }

        long relations()
        {
            return (1L << left) | (1L << right);
        }

        boolean rejectsNulls(long relations)
        {
            long nulls = relations() & relations;
            return nulls != 0 && (nulls & nullsMatch) == 0;
        }
    }

    private sealed interface Tree
    {
        long relations();
    }

    private record Table(int relation)
            implements Tree
    {
        @Override
        public long relations()
        {
            return 1L << relation;
        }
    }

    private record Join(Kind kind, Tree left, Tree right, Condition predicate)
            implements Tree
    {
        @Override
        public long relations()
        {
            return left.relations() | right.relations();
        }
    }

    private static Tree table(int relation)
    {
        return new Table(relation);
    }

    private static Tree join(Kind kind, Tree left, Tree right, Condition predicate)
    {
        return new Join(kind, left, right, predicate);
    }

    private static Condition equal(int left, int right)
    {
        return new Condition(left, right, 0);
    }

    private static Condition equalOrNull(int left, int right)
    {
        return new Condition(left, right, (1L << left) | (1L << right));
    }

    private static Tree randomTree(Random random, List<Integer> relations)
    {
        if (relations.size() == 1) {
            return new Table(relations.getFirst());
        }
        int middle = 1 + random.nextInt(relations.size() - 1);
        Kind kind = Kind.values()[random.nextInt(Kind.values().length)];
        if (kind == SEMI) {
            // the filtering source of a semi join is always a single relation
            middle = relations.size() - 1;
        }
        Tree left = randomTree(random, relations.subList(0, middle));
        Tree right = randomTree(random, relations.subList(middle, relations.size()));
        return new Join(kind, left, right, randomCondition(random, kind, left, right));
    }

    private static Condition randomCondition(Random random, Kind kind, Tree left, Tree right)
    {
        int leftRelation = randomRelation(random, left);
        int rightRelation = randomRelation(random, right);
        if (kind != SEMI && random.nextInt(8) == 0) {
            int relation = random.nextBoolean() ? leftRelation : rightRelation;
            return new Condition(relation, relation, 0);
        }
        return new Condition(
                leftRelation,
                rightRelation,
                (random.nextInt(4) == 0 ? 1L << leftRelation : 0) | (random.nextInt(4) == 0 ? 1L << rightRelation : 0));
    }

    private static int randomRelation(Random random, Tree tree)
    {
        return switch (tree) {
            case Table(int relation) -> relation;
            case Join join -> randomRelation(random, random.nextBoolean() ? join.right() : join.left());
        };
    }

    private record NonInner(Kind kind, Condition predicate, JoinRequirements requirements) {}

    private record Filter(Condition predicate, long relations) {}

    /**
     * A row has a value for each relation. After a semi join, the value of the filtering source is whether
     * there was a match.
     */
    private static class Island
    {
        private final int relationCount;
        private final Tree tree;
        private final JoinConflictDetector detector = new JoinConflictDetector();
        private final List<NonInner> nonInnerJoins = new ArrayList<>();
        private final List<Filter> filters = new ArrayList<>();
        private final List<Hyperedge> edges = new ArrayList<>();
        // The relations that have to be joined to know whether there was a match, by filtering source
        private final Map<Integer, Long> matchRelations = new HashMap<>();

        private Island(int relationCount, Tree tree)
        {
            this.relationCount = relationCount;
            this.tree = tree;
            collect(tree);
        }

        private void collect(Tree tree)
        {
            switch (tree) {
                case Table _ -> {}
                case Join(Kind kind, Tree left, Tree right, Condition predicate) -> {
                    collect(left);
                    collect(right);
                    if (kind == INNER) {
                        long relations = detector.requiredByFilter(relationsOf(predicate));
                        detector.addFilter(relations);
                        detector.addInnerJoin(left.relations(), right.relations());
                        filters.add(new Filter(predicate, relations));
                        // Without a predicate for both sides, this is a cross join
                        edges.add(predicate.left() == predicate.right() ?
                                new Hyperedge(left.relations(), right.relations()) :
                                new Hyperedge(relations & left.relations(), relations & right.relations()));
                    }
                    else {
                        JoinRequirements requirements = detector.addJoin(kind, left.relations(), right.relations(), relationsOf(predicate), predicate::rejectsNulls);
                        if (kind == SEMI) {
                            matchRelations.put(predicate.right(), requirements.relations());
                        }
                        nonInnerJoins.add(new NonInner(kind, predicate, requirements));
                        edges.add(new Hyperedge(requirements.left(), requirements.right()));
                    }
                }
            }
        }

        private long relationsOf(Condition predicate)
        {
            return IntStream.of(predicate.left(), predicate.right())
                    .mapToLong(relation -> matchRelations.getOrDefault(relation, 1L << relation))
                    .reduce(0, (left, right) -> left | right);
        }

        List<JoinPair> pairs()
        {
            JoinHypergraph graph = new JoinHypergraph(relationCount, edges, nonInnerJoins.stream().map(NonInner::requirements).collect(toImmutableList()));
            return DPhyp.findJoinPairs(graph, Integer.MAX_VALUE).orElseThrow();
        }

        /**
         * Checks that every way to join a set of relations has the same rows, and returns the number of joins.
         */
        int verifyOrders(Random random)
        {
            Map<Long, List<Integer[]>> rows = new HashMap<>();
            for (int relation = 0; relation < relationCount; relation++) {
                rows.put(1L << relation, randomRows(random, relation));
            }
            List<Integer[]> expected = evaluate(tree, rows);
            rows.replaceAll((relation, relationRows) -> filter(relationRows, filter -> filter.relations() == relation));
            List<JoinPair> pairs = pairs();
            for (JoinPair pair : pairs) {
                List<Integer[]> joined = join(pair, rows);
                List<Integer[]> existing = rows.putIfAbsent(pair.relations(), joined);
                if (existing != null) {
                    assertThat(multiset(joined)).as("%s in %s", pair, tree).isEqualTo(multiset(existing));
                }
            }
            assertThat(rows).as("%s", tree).containsKey((1L << relationCount) - 1);
            assertThat(multiset(rows.get((1L << relationCount) - 1))).as("%s", tree).isEqualTo(multiset(expected));
            return pairs.size();
        }

        private List<Integer[]> randomRows(Random random, int relation)
        {
            ImmutableList.Builder<Integer[]> rows = ImmutableList.builder();
            for (int i = random.nextInt(4); i > 0; i--) {
                Integer[] row = new Integer[relationCount];
                int value = random.nextInt(4);
                row[relation] = value == 0 ? null : value;
                rows.add(row);
            }
            return rows.build();
        }

        private List<Integer[]> evaluate(Tree tree, Map<Long, List<Integer[]>> tables)
        {
            return switch (tree) {
                case Table table -> tables.get(table.relations());
                case Join(Kind kind, Tree left, Tree right, Condition predicate) -> join(kind, predicate, evaluate(left, tables), evaluate(right, tables));
            };
        }

        private List<Integer[]> join(JoinPair pair, Map<Long, List<Integer[]>> rows)
        {
            Optional<NonInner> nonInnerJoin = nonInnerJoins.stream()
                    .filter(join -> join.requirements().isFirstMetBy(pair))
                    .collect(toOptional());
            List<Integer[]> result = nonInnerJoin
                    .map(join -> {
                        JoinPair sides = join.requirements().allows(pair) ? pair : pair.flip();
                        return join(join.kind(), join.predicate(), rows.get(sides.left()), rows.get(sides.right()));
                    })
                    .orElseGet(() -> crossJoin(rows.get(pair.left()), rows.get(pair.right())));
            return filter(result, filter -> isSubset(filter.relations(), pair.relations()) && !isSubset(filter.relations(), pair.left()) && !isSubset(filter.relations(), pair.right()));
        }

        private List<Integer[]> filter(List<Integer[]> rows, Predicate<Filter> isUsed)
        {
            return rows.stream()
                    .filter(row -> filters.stream()
                            .filter(isUsed)
                            .allMatch(filter -> Boolean.TRUE.equals(filter.predicate().evaluate(row))))
                    .collect(toImmutableList());
        }

        private static List<Integer[]> crossJoin(List<Integer[]> left, List<Integer[]> right)
        {
            return left.stream()
                    .flatMap(leftRow -> right.stream().map(rightRow -> combine(leftRow, rightRow)))
                    .collect(toImmutableList());
        }

        private List<Integer[]> join(Kind kind, Condition predicate, List<Integer[]> left, List<Integer[]> right)
        {
            if (kind == SEMI) {
                return left.stream()
                        .map(leftRow -> withMatch(leftRow, right, predicate))
                        .collect(toImmutableList());
            }
            List<Integer[]> result = new ArrayList<>();
            boolean[] rightMatched = new boolean[right.size()];
            for (Integer[] leftRow : left) {
                boolean leftMatched = false;
                for (int i = 0; i < right.size(); i++) {
                    Integer[] row = combine(leftRow, right.get(i));
                    if (Boolean.TRUE.equals(predicate.evaluate(row))) {
                        leftMatched = true;
                        rightMatched[i] = true;
                        result.add(row);
                    }
                }
                if (!leftMatched && kind != INNER) {
                    result.add(leftRow);
                }
            }
            if (kind == FULL) {
                for (int i = 0; i < right.size(); i++) {
                    if (!rightMatched[i]) {
                        result.add(right.get(i));
                    }
                }
            }
            return result;
        }

        private static Integer[] withMatch(Integer[] row, List<Integer[]> filteringSource, Condition predicate)
        {
            List<Boolean> matches = new ArrayList<>();
            filteringSource.forEach(filteringRow -> matches.add(predicate.evaluate(combine(row, filteringRow))));
            Integer[] result = row.clone();
            // the result is unknown if there is no match, but the comparison with some row is unknown
            if (matches.contains(true)) {
                result[predicate.right()] = 1;
            }
            else if (matches.contains(null)) {
                result[predicate.right()] = null;
            }
            else {
                result[predicate.right()] = 0;
            }
            return result;
        }

        private static Integer[] combine(Integer[] left, Integer[] right)
        {
            Integer[] result = left.clone();
            for (int i = 0; i < result.length; i++) {
                if (right[i] != null) {
                    result[i] = right[i];
                }
            }
            return result;
        }

        private static Multiset<List<Integer>> multiset(List<Integer[]> rows)
        {
            Multiset<List<Integer>> result = HashMultiset.create();
            rows.forEach(row -> result.add(Arrays.asList(row)));
            return result;
        }
    }
}
