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
package io.trino.sql.planner.v2.cascades.property;

import com.google.common.collect.ImmutableList;

import java.util.List;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static java.util.Objects.requireNonNull;

/**
 * Facts that hold for the rows of a relation: which symbols are equal, constant, unique,
 * determined by others, or never null.
 * <p>
 * These facts let one physical property stand in for another. For example, rows sorted on
 * {@code orderkey} are also sorted on {@code (orderkey, orderdate)} when {@code orderkey}
 * determines {@code orderdate}.
 * <p>
 * All facts are conservative: a missing fact only costs an optimization. A fact may mention
 * symbols that the relation no longer outputs, because such a symbol can still connect two that it
 * does.
 *
 * @param equivalences symbols that hold equal values in every row
 * @param constants symbols that hold the same value in every row
 * @param uniqueKeys sets of symbols whose combined values never repeat
 * @param dependencies functional dependencies between symbols. A unique key is only a determinant if it is listed here as well.
 * @param nonNull symbols that are not null in any row
 */
public record RowConstraints(
        SymbolEquivalences equivalences,
        SymbolSet constants,
        List<SymbolSet> uniqueKeys,
        List<FunctionalDependency> dependencies,
        SymbolSet nonNull)
{
    // Each of these facts is scanned linearly, and only a few of them are ever useful at once
    private static final int MAX_FACTS = 16;

    private static final RowConstraints NONE = new RowConstraints(SymbolEquivalences.none(), SymbolSet.empty(), ImmutableList.of(), ImmutableList.of(), SymbolSet.empty());

    /**
     * Rows that agree on all {@code determinant} symbols also agree on all {@code dependent} symbols.
     */
    public record FunctionalDependency(SymbolSet determinant, SymbolSet dependent)
    {
        public FunctionalDependency
        {
            requireNonNull(determinant, "determinant is null");
            requireNonNull(dependent, "dependent is null");
        }
    }

    public RowConstraints
    {
        requireNonNull(equivalences, "equivalences is null");
        requireNonNull(constants, "constants is null");
        uniqueKeys = distinctFacts(uniqueKeys);
        dependencies = distinctFacts(dependencies);
        requireNonNull(nonNull, "nonNull is null");
    }

    private static <T> List<T> distinctFacts(List<T> facts)
    {
        if (facts.size() <= 1) {
            return ImmutableList.copyOf(facts);
        }
        return facts.stream().distinct().limit(MAX_FACTS).collect(toImmutableList());
    }

    public static RowConstraints none()
    {
        return NONE;
    }

    /**
     * Returns the representative of all symbols known to be equal to the given one.
     */
    public int canonical(int symbol)
    {
        return equivalences.canonical(symbol);
    }

    /**
     * Returns whether two symbols are known to hold the same value in every row.
     */
    public boolean areEqual(int left, int right)
    {
        return left == right || canonical(left) == canonical(right);
    }

    /**
     * Returns the symbol among {@code candidates} that holds the same value as the given one. This is
     * the symbol itself if possible, and {@code -1} if there is none.
     */
    public int findEqual(int symbol, SymbolSet candidates)
    {
        if (candidates.contains(symbol)) {
            return symbol;
        }
        return equivalences.equivalentTo(symbol)
                .intersect(candidates)
                .next(0);
    }

    boolean isConstant(int symbol)
    {
        return !constants.isEmpty() && constants.intersects(equivalences.equivalentTo(symbol));
    }

    /**
     * Returns whether the symbol is known to have a value in every row.
     */
    public boolean isNonNull(int symbol)
    {
        return !nonNull.isEmpty() && nonNull.intersects(equivalences.equivalentTo(symbol));
    }

    /**
     * Returns the canonical form of every symbol whose value is fixed once the values of the given
     * symbols are.
     */
    SymbolSet closure(SymbolSet symbols)
    {
        SymbolSet closure = equivalences.canonical(symbols.union(constants));
        boolean changed = true;
        while (changed) {
            SymbolSet previous = closure;
            for (FunctionalDependency dependency : dependencies) {
                if (closure.containsAll(equivalences.canonical(dependency.determinant()))) {
                    closure = closure.union(equivalences.canonical(dependency.dependent()));
                }
            }
            changed = !closure.equals(previous);
        }
        return closure;
    }

    /**
     * Returns whether no two rows agree on all the given symbols.
     */
    public boolean isUnique(SymbolSet symbols)
    {
        if (uniqueKeys.isEmpty()) {
            return false;
        }
        SymbolSet closure = closure(symbols);
        return uniqueKeys.stream()
                .map(equivalences::canonical)
                .anyMatch(closure::containsAll);
    }

    public RowConstraints withEquivalent(int left, int right)
    {
        return new RowConstraints(equivalences.with(SymbolSet.of(left).union(SymbolSet.of(right))), constants, uniqueKeys, dependencies, nonNull);
    }

    public RowConstraints withConstants(SymbolSet newConstants)
    {
        return new RowConstraints(equivalences, constants.union(newConstants), uniqueKeys, dependencies, nonNull);
    }

    public RowConstraints withNonNull(SymbolSet newNonNull)
    {
        if (nonNull.containsAll(newNonNull)) {
            return this;
        }
        return new RowConstraints(equivalences, constants, uniqueKeys, dependencies, nonNull.union(newNonNull));
    }

    /**
     * Records a unique key, which also determines all the given output symbols.
     */
    public RowConstraints withUniqueKey(SymbolSet key, SymbolSet outputSymbols)
    {
        return new RowConstraints(
                equivalences,
                constants,
                append(uniqueKeys, key),
                append(dependencies, new FunctionalDependency(key, outputSymbols)),
                nonNull);
    }

    /**
     * Drops the unique keys, for an operator that can repeat rows.
     */
    public RowConstraints withoutUniqueKeys()
    {
        return new RowConstraints(equivalences, constants, ImmutableList.of(), dependencies, nonNull);
    }

    /**
     * Drops the symbols that are never null, for an operator that can add a row of nulls to an empty input.
     */
    public RowConstraints withoutNonNull()
    {
        return new RowConstraints(equivalences, constants, uniqueKeys, dependencies, SymbolSet.empty());
    }

    /**
     * Drops everything that an added row of nulls would invalidate. Equal symbols stay equal,
     * because both become null.
     */
    public RowConstraints nullExtended()
    {
        return new RowConstraints(equivalences, SymbolSet.empty(), ImmutableList.of(), ImmutableList.of(), SymbolSet.empty());
    }

    /**
     * Combines facts that all hold for the same rows.
     */
    public RowConstraints and(RowConstraints other)
    {
        return new RowConstraints(
                equivalences.withAll(other.equivalences),
                constants.union(other.constants),
                ImmutableList.<SymbolSet>builder().addAll(uniqueKeys).addAll(other.uniqueKeys).build(),
                ImmutableList.<FunctionalDependency>builder().addAll(dependencies).addAll(other.dependencies).build(),
                nonNull.union(other.nonNull));
    }

    private static <T> List<T> append(List<T> list, T element)
    {
        return ImmutableList.<T>builder().addAll(list).add(element).build();
    }
}
