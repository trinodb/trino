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
package io.trino.sql.planner.v2.finalization;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import io.trino.sql.ir.Cast;
import io.trino.sql.planner.Symbol;

import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Predicate;

import static com.google.common.collect.ImmutableList.toImmutableList;

/**
 * What is true for all rows that the operators above a plan need.
 *
 * @param columnConditions the conditions on single columns
 * @param matches the columns that must be true. If one of them is the output of a semi join, only rows with a match are needed.
 */
record RowConditions<T extends ColumnCondition<T>>(List<T> columnConditions, Set<Symbol> matches)
{
    RowConditions
    {
        columnConditions = ImmutableList.copyOf(columnConditions);
        matches = ImmutableSet.copyOf(matches);
    }

    static <T extends ColumnCondition<T>> RowConditions<T> none()
    {
        return new RowConditions<T>(ImmutableList.of(), ImmutableSet.of());
    }

    /**
     * @param translator returns the name of a column in the input of an operator, or empty if a condition on the column cannot go below it
     */
    RowConditions<T> translate(Function<Symbol, Optional<Symbol>> translator)
    {
        return translate(translator, _ -> Optional.empty());
    }

    /**
     * @param castTranslator returns the column with the values of a cast, for a cast of a column that does not have a translation
     */
    RowConditions<T> translate(Function<Symbol, Optional<Symbol>> translator, Function<Cast, Optional<Symbol>> castTranslator)
    {
        ImmutableList.Builder<T> translatedConditions = ImmutableList.builder();
        for (T condition : columnConditions) {
            Symbol column = condition.column();
            Optional<Symbol> translated = translator.apply(column);
            if (translated.isPresent()) {
                translatedConditions.add(translated.get().equals(column) ? condition : condition.withColumn(translated.get()));
            }
            else if (condition.input() instanceof Cast cast) {
                castTranslator.apply(cast).ifPresent(values -> translatedConditions.add(condition.withInput(values.toSymbolReference())));
            }
        }
        ImmutableSet.Builder<Symbol> translatedMatches = ImmutableSet.builder();
        for (Symbol match : matches) {
            translator.apply(match).ifPresent(translatedMatches::add);
        }
        return new RowConditions<>(translatedConditions.build(), translatedMatches.build());
    }

    RowConditions<T> onlyFor(Collection<Symbol> columns)
    {
        return translate(column -> columns.contains(column) ? Optional.of(column) : Optional.empty());
    }

    RowConditions<T> filter(Predicate<T> predicate)
    {
        return new RowConditions<>(
                columnConditions.stream()
                        .filter(predicate)
                        .collect(toImmutableList()),
                matches);
    }

    RowConditions<T> with(List<T> additionalConditions)
    {
        if (additionalConditions.isEmpty()) {
            return this;
        }
        return new RowConditions<>(ImmutableList.<T>builder().addAll(columnConditions).addAll(additionalConditions).build(), matches);
    }

    RowConditions<T> withMatches(Set<Symbol> additionalMatches)
    {
        if (additionalMatches.isEmpty()) {
            return this;
        }
        return new RowConditions<>(columnConditions, ImmutableSet.<Symbol>builder().addAll(matches).addAll(additionalMatches).build());
    }

    RowConditions<T> withoutMatches()
    {
        return new RowConditions<>(columnConditions, ImmutableSet.of());
    }
}
