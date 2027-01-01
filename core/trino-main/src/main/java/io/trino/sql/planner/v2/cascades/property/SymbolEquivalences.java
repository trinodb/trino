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

import static java.util.Comparator.comparingInt;

/**
 * Classes of symbols that hold equal values in every row, for example the two sides of an inner
 * equi-join clause.
 * <p>
 * Every symbol has a <i>canonical</i> representative, which is the smallest id of its class.
 * Comparing canonical ids is how the optimizer recognizes that rows partitioned on
 * {@code orders.custkey} are also partitioned on {@code customer.custkey}.
 *
 * @param classes disjoint sets with at least two symbols each, in the order of their canonical symbols
 */
public record SymbolEquivalences(List<SymbolSet> classes)
{
    private static final SymbolEquivalences NONE = new SymbolEquivalences(ImmutableList.of());

    public SymbolEquivalences
    {
        classes = ImmutableList.sortedCopyOf(comparingInt(SymbolSet::first), classes);
    }

    public static SymbolEquivalences none()
    {
        return NONE;
    }

    public int canonical(int symbol)
    {
        for (SymbolSet equivalent : classes) {
            if (equivalent.contains(symbol)) {
                return equivalent.first();
            }
        }
        return symbol;
    }

    public SymbolSet canonical(SymbolSet symbols)
    {
        SymbolSet result = symbols;
        for (SymbolSet equivalent : classes) {
            if (symbols.intersects(equivalent)) {
                result = result.subtract(equivalent).union(SymbolSet.of(equivalent.first()));
            }
        }
        return result;
    }

    /**
     * Returns all symbols known to be equal to the given one, including the symbol itself.
     */
    public SymbolSet equivalentTo(int symbol)
    {
        for (SymbolSet equivalent : classes) {
            if (equivalent.contains(symbol)) {
                return equivalent;
            }
        }
        return SymbolSet.of(symbol);
    }

    public SymbolEquivalences with(SymbolSet equivalent)
    {
        if (equivalent.size() < 2) {
            return this;
        }
        SymbolSet merged = equivalent;
        ImmutableList.Builder<SymbolSet> result = ImmutableList.builder();
        for (SymbolSet existing : classes) {
            if (existing.intersects(equivalent)) {
                merged = merged.union(existing);
            }
            else {
                result.add(existing);
            }
        }
        return new SymbolEquivalences(result.add(merged).build());
    }

    SymbolEquivalences withAll(SymbolEquivalences other)
    {
        SymbolEquivalences result = this;
        for (SymbolSet equivalent : other.classes) {
            result = result.with(equivalent);
        }
        return result;
    }

    @Override
    public String toString()
    {
        return classes.toString();
    }
}
