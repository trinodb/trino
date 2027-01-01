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

import io.trino.sql.planner.optimizations.SymbolMapper;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.google.common.collect.ImmutableList.toImmutableList;

/**
 * One-to-one mapping between the symbols of two equivalent plans.
 */
public final class SymbolMapping
{
    private final Map<Symbol, Symbol> forward = new HashMap<>();
    private final Map<Symbol, Symbol> backward = new HashMap<>();
    private final SymbolMapper mapper = new SymbolMapper(this::map);
    private boolean unmapped;

    public boolean bind(Symbol left, Symbol right)
    {
        if (!left.type().equals(right.type())) {
            return false;
        }
        Symbol existing = forward.get(left);
        if (existing != null) {
            return existing.equals(right);
        }
        if (backward.containsKey(right)) {
            return false;
        }
        forward.put(left, right);
        backward.put(right, left);
        return true;
    }

    public boolean bind(List<Symbol> left, List<Symbol> right)
    {
        if (left.size() != right.size()) {
            return false;
        }
        for (int i = 0; i < left.size(); i++) {
            if (!bind(left.get(i), right.get(i))) {
                return false;
            }
        }
        return true;
    }

    public Symbol map(Symbol symbol)
    {
        Symbol mapped = forward.get(symbol);
        if (mapped == null) {
            // a symbol that is not bound to a symbol of the other plan, e.g. a lambda argument
            unmapped = true;
            return symbol;
        }
        return mapped;
    }

    /**
     * Returns whether a symbol without a binding was mapped. The plans are then not known to be equivalent.
     */
    public boolean hasUnmappedSymbols()
    {
        return unmapped;
    }

    public List<Symbol> map(List<Symbol> symbols)
    {
        return symbols.stream()
                .map(this::map)
                .collect(toImmutableList());
    }

    public SymbolMapper mapper()
    {
        return mapper;
    }
}
