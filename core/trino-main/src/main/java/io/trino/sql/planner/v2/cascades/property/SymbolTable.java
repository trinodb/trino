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
import io.trino.sql.ir.Expression;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.AggregationNode.Aggregation;
import it.unimi.dsi.fastutil.ints.IntImmutableList;
import it.unimi.dsi.fastutil.objects.Object2IntOpenHashMap;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.sql.planner.SymbolsExtractor.extractUnique;

/**
 * Assigns every {@link Symbol} of a query a dense {@code int} id.
 * <p>
 * Ids are handed out in the order symbols are first seen. The plan is always loaded in the same
 * order, so a query gets the same ids, and therefore the same plan, in every JVM.
 */
public final class SymbolTable
{
    private static final int UNKNOWN_SYMBOL = -1;

    private final List<Symbol> symbols = new ArrayList<>();
    private final Object2IntOpenHashMap<Symbol> ids = new Object2IntOpenHashMap<>();

    public SymbolTable()
    {
        ids.defaultReturnValue(UNKNOWN_SYMBOL);
    }

    /**
     * Returns the id of a symbol, assigning the next free one when the symbol is new.
     */
    public int id(Symbol symbol)
    {
        int id = ids.getInt(symbol);
        if (id == UNKNOWN_SYMBOL) {
            id = symbols.size();
            symbols.add(symbol);
            ids.put(symbol, id);
        }
        return id;
    }

    public IntImmutableList ids(Collection<Symbol> symbols)
    {
        int[] result = new int[symbols.size()];
        int index = 0;
        for (Symbol symbol : symbols) {
            result[index] = id(symbol);
            index++;
        }
        return new IntImmutableList(result);
    }

    public SymbolSet set(Collection<Symbol> symbols)
    {
        return SymbolSet.copyOf(symbols.stream().mapToInt(this::id));
    }

    /**
     * Returns the symbols that an expression reads.
     */
    public SymbolSet referencedBy(Expression expression)
    {
        return set(extractUnique(expression));
    }

    /**
     * Returns the symbols that an aggregation function reads.
     */
    public SymbolSet referencedBy(Aggregation aggregation)
    {
        return set(extractUnique(aggregation));
    }

    public Symbol symbol(int id)
    {
        checkArgument(id >= 0 && id < symbols.size(), "unknown symbol id: %s", id);
        return symbols.get(id);
    }

    public List<Symbol> symbols(IntImmutableList ids)
    {
        ImmutableList.Builder<Symbol> result = ImmutableList.builderWithExpectedSize(ids.size());
        for (int i = 0; i < ids.size(); i++) {
            result.add(symbol(ids.getInt(i)));
        }
        return result.build();
    }

    /**
     * Returns the symbols of a set in ascending id order.
     */
    public List<Symbol> symbols(SymbolSet ids)
    {
        ImmutableList.Builder<Symbol> result = ImmutableList.builder();
        for (int id = ids.next(0); id >= 0; id = ids.next(id + 1)) {
            result.add(symbol(id));
        }
        return result.build();
    }

    int size()
    {
        return symbols.size();
    }
}
