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

import com.google.common.collect.ImmutableList;
import io.trino.sql.planner.v2.cascades.MemoBuilder;
import io.trino.sql.planner.v2.cascades.property.GroupProperties;
import io.trino.sql.planner.v2.cascades.property.SymbolSet;
import it.unimi.dsi.fastutil.longs.Long2IntMap;

import java.util.List;
import java.util.Optional;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.sql.planner.v2.cascades.join.RelationSets.intersects;
import static io.trino.sql.planner.v2.cascades.join.RelationSets.isSubset;
import static io.trino.sql.planner.v2.cascades.join.RelationSets.relationsWithAny;
import static java.util.Comparator.comparingLong;
import static java.util.Objects.requireNonNull;

/**
 * Finds relations of a {@link JoinIsland} that a few rows of others can filter before any join.
 * <p>
 * If three relations have to be equal in some column, such as the nations of a customer, of a supplier, and of a region, a
 * join order can use the small one to drop rows of only one of the others. The remaining one keeps all of its rows until
 * it is joined with the rest, which is late if this is the largest join of the query. A dynamic filter cannot help when
 * it is in the build side of that join, since the values come from the probe side. But the small relation can be read
 * twice.
 */
final class ReductionFinder
{
    // The largest part of the rows that may be left. A filter that keeps more hardly makes up for running it.
    private static final double MAX_KEPT_FRACTION = 0.5;
    // Dropping fewer rows saves less time than it takes to start another stage
    private static final double MIN_DROPPED_ROWS = 10_000;

    private final JoinIsland island;
    private final MemoBuilder memo;
    // The symbols of each relation, by its number
    private final List<SymbolSet> relationSymbols;
    // What can be read twice. The second read only has inner joins.
    private final List<Source> sources;

    private ReductionFinder(JoinIsland island, MemoBuilder memo, List<SymbolSet> relationSymbols, Long2IntMap groups)
    {
        this.island = requireNonNull(island, "island is null");
        this.memo = requireNonNull(memo, "memo is null");
        this.relationSymbols = ImmutableList.copyOf(relationSymbols);
        this.sources = groups.long2IntEntrySet().stream()
                .filter(group -> isSubset(group.getLongKey(), island.repeatableRelations()) && hasOnlyInnerJoins(group.getLongKey()))
                .map(group -> new Source(group.getLongKey(), group.getIntValue()))
                .sorted(comparingLong(Source::relations))
                .collect(toImmutableList());
    }

    /**
     * Drops the rows of a relation whose key is not in the rows of the {@code source} relations.
     */
    record Reduction(long relation, int key, long source, int sourceKey) {}

    private record Source(long relations, int group) {}

    /**
     * Returns the best way to reduce each relation for which there is one.
     *
     * @param groups the group of every set of relations that can be joined
     */
    static List<Reduction> findReductions(JoinIsland island, MemoBuilder memo, List<SymbolSet> relationSymbols, Long2IntMap groups)
    {
        return new ReductionFinder(island, memo, relationSymbols, groups).find();
    }

    private List<Reduction> find()
    {
        if (sources.isEmpty()) {
            return ImmutableList.of();
        }
        ImmutableList.Builder<Reduction> reductions = ImmutableList.builder();
        for (int relation = 0; relation < island.groups().size(); relation++) {
            find(relation).ifPresent(reductions::add);
        }
        return reductions.build();
    }

    private boolean hasOnlyInnerJoins(long relations)
    {
        return island.nonInnerJoins().stream()
                .noneMatch(join -> isSubset(join.requirements().relations(), relations));
    }

    private Optional<Reduction> find(int number)
    {
        long relation = 1L << number;
        GroupProperties rows = memo.properties(island.groups().getInt(number));
        double rowCount = rows.outputRowCount();
        double leastWork = Math.min(rowCount * MAX_KEPT_FRACTION, rowCount - MIN_DROPPED_ROWS);
        // This is false without statistics
        if (!(leastWork > 0)) {
            return Optional.empty();
        }

        Optional<Reduction> best = Optional.empty();
        for (SymbolSet equal : island.equalities().classes()) {
            SymbolSet keys = equal.intersect(rows.outputSymbols());
            if (keys.isEmpty()) {
                continue;
            }
            int key = keys.first();
            long others = relationsWithAny(relationSymbols, equal) & ~relation;
            for (Source source : sources) {
                long sourceRelations = source.relations();
                // Without another relation, the join with the source itself drops the rows
                if (intersects(sourceRelations, relation) || !intersects(sourceRelations, others) || isSubset(others, sourceRelations)) {
                    continue;
                }
                GroupProperties sourceRows = memo.properties(source.group());
                int sourceKey = equal.intersect(sourceRows.outputSymbols()).first();
                double work = rowCount * keptFraction(key, rows, sourceKey, sourceRows) + rowsRead(sourceRelations);
                // This is false without statistics
                if (work < leastWork) {
                    leastWork = work;
                    best = Optional.of(new Reduction(relation, key, sourceRelations, sourceKey));
                }
            }
        }
        return best;
    }

    private double keptFraction(int key, GroupProperties rows, int sourceKey, GroupProperties sourceRows)
    {
        return Math.min(distinctValues(sourceKey, sourceRows), sourceRows.outputRowCount()) / distinctValues(key, rows);
    }

    private double distinctValues(int symbol, GroupProperties rows)
    {
        return rows.stats().getSymbolStatistics(memo.symbols().symbol(symbol)).getDistinctValuesCount();
    }

    private double rowsRead(long relations)
    {
        double rows = 0;
        for (long remaining = relations; remaining != 0; remaining &= remaining - 1) {
            rows += memo.properties(island.groups().getInt(Long.numberOfTrailingZeros(remaining))).outputRowCount();
        }
        return rows;
    }
}
