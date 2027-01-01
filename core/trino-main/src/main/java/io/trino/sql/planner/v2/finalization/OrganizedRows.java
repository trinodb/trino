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
import io.trino.spi.connector.ConstantProperty;
import io.trino.spi.connector.GroupingProperty;
import io.trino.spi.connector.LocalProperty;
import io.trino.sql.planner.OrderingScheme;
import io.trino.sql.planner.Symbol;

import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;

import static com.google.common.collect.ImmutableSet.toImmutableSet;

/**
 * What is known about the order of the rows of one stream: which columns are constant, and by which columns the rows
 * are grouped or sorted. Each property holds for the rows that agree on the columns of the properties before it.
 */
final class OrganizedRows
{
    private static final OrganizedRows NONE = new OrganizedRows(ImmutableList.of(), true);

    private final List<LocalProperty<Symbol>> properties;
    private final boolean inOrder;

    /**
     * @param properties properties that do not repeat a column of an earlier one
     * @param inOrder whether the rows are still in the order that the properties describe. Otherwise, the properties
     *         only tell which columns depend on others.
     */
    private OrganizedRows(List<LocalProperty<Symbol>> properties, boolean inOrder)
    {
        this.properties = ImmutableList.copyOf(properties);
        this.inOrder = inOrder;
    }

    static OrganizedRows none()
    {
        return NONE;
    }

    static OrganizedRows groupedBy(Collection<Symbol> columns)
    {
        return of(ImmutableList.of(new GroupingProperty<>(columns)));
    }

    static OrganizedRows sortedBy(OrderingScheme orderingScheme)
    {
        return of(orderingScheme.toLocalProperties());
    }

    static OrganizedRows of(List<LocalProperty<Symbol>> properties)
    {
        if (properties.isEmpty()) {
            return NONE;
        }
        return new OrganizedRows(withoutRepeatedColumns(properties), true);
    }

    /**
     * @param translator returns the symbol of a column, or empty if the column is not available
     */
    static <T> OrganizedRows of(List<LocalProperty<T>> properties, Function<T, Optional<Symbol>> translator)
    {
        ImmutableList.Builder<LocalProperty<Symbol>> result = ImmutableList.builderWithExpectedSize(properties.size());
        for (LocalProperty<T> property : withoutRepeatedColumns(properties)) {
            Optional<LocalProperty<Symbol>> translated = property.translate(translator);
            if (translated.isPresent()) {
                result.add(translated.get());
            }
            else if (!(property instanceof ConstantProperty)) {
                // The properties that follow only hold within the groups of this one
                break;
            }
        }
        // Several columns can have the same symbol
        return of(result.build());
    }

    private static <T> List<LocalProperty<T>> withoutRepeatedColumns(List<LocalProperty<T>> properties)
    {
        ImmutableList.Builder<LocalProperty<T>> result = ImmutableList.builderWithExpectedSize(properties.size());
        Set<T> seen = new HashSet<>();
        for (LocalProperty<T> property : properties) {
            property.withConstants(seen).ifPresent(result::add);
            seen.addAll(property.getColumns());
        }
        return result.build();
    }

    OrganizedRows withConstants(Set<Symbol> constants)
    {
        if (constants.isEmpty()) {
            return this;
        }
        ImmutableList.Builder<LocalProperty<Symbol>> result = ImmutableList.builderWithExpectedSize(constants.size() + properties.size());
        for (Symbol constant : constants) {
            result.add(new ConstantProperty<>(constant));
        }
        result.addAll(properties);
        return new OrganizedRows(withoutRepeatedColumns(result.build()), inOrder);
    }

    OrganizedRows then(OrganizedRows next)
    {
        if (next.properties.isEmpty()) {
            return this;
        }
        return of(ImmutableList.<LocalProperty<Symbol>>builderWithExpectedSize(properties.size() + next.properties.size())
                .addAll(orderedProperties())
                .addAll(next.orderedProperties())
                .build());
    }

    /**
     * Returns what is still known when the rows are no longer in this order.
     */
    OrganizedRows withoutOrder()
    {
        return new OrganizedRows(properties, false);
    }

    List<LocalProperty<Symbol>> orderedProperties()
    {
        if (inOrder) {
            return properties;
        }
        // A constant after another property is only constant within the groups of that property
        int constants = 0;
        while (constants < properties.size() && properties.get(constants) instanceof ConstantProperty) {
            constants++;
        }
        return properties.subList(0, constants);
    }

    OrganizedRows translate(Function<Symbol, Optional<Symbol>> translator)
    {
        if (properties.isEmpty()) {
            return this;
        }
        return new OrganizedRows(of(properties, translator).properties, inOrder);
    }

    /**
     * Returns the leading properties that only use the given columns. They are still true after an operator that keeps
     * the groups of these columns together, but orders the rows in them differently.
     */
    OrganizedRows leadingGroups(Set<Symbol> columns)
    {
        if (columns.isEmpty()) {
            return NONE;
        }
        ImmutableList.Builder<LocalProperty<Symbol>> result = ImmutableList.builder();
        for (LocalProperty<Symbol> property : orderedProperties()) {
            if (columns.containsAll(property.getColumns())) {
                result.add(property);
            }
            else if (!(property instanceof ConstantProperty)) {
                break;
            }
        }
        return new OrganizedRows(result.build(), true);
    }

    /**
     * Returns whether the rows with the same values in the given columns follow each other.
     */
    boolean isGroupedBy(Collection<Symbol> columns)
    {
        return match(columns, Optional.empty()).grouped().containsAll(columns);
    }

    /**
     * Returns the part of an order by which the rows are already organized.
     */
    Match match(Collection<Symbol> partitionBy, Optional<OrderingScheme> orderingScheme)
    {
        List<LocalProperty<Symbol>> properties = orderedProperties();
        Set<Symbol> known = new HashSet<>();
        int next = 0;
        while (next < properties.size()) {
            LocalProperty<Symbol> property = properties.get(next);
            if (!(property instanceof ConstantProperty) && !partitionBy.containsAll(property.getColumns())) {
                break;
            }
            known.addAll(property.getColumns());
            next++;
        }

        Set<Symbol> grouped = partitionBy.stream()
                .filter(known::contains)
                .collect(toImmutableSet());
        if (!grouped.containsAll(partitionBy) || orderingScheme.isEmpty()) {
            return new Match(grouped, 0);
        }

        int sortedPrefix = 0;
        for (LocalProperty<Symbol> wanted : orderingScheme.get().toLocalProperties()) {
            while (next < properties.size() && wanted.isSimplifiedBy(properties.get(next))) {
                known.addAll(properties.get(next).getColumns());
                next++;
            }
            if (!known.containsAll(wanted.getColumns())) {
                break;
            }
            sortedPrefix++;
        }
        return new Match(grouped, sortedPrefix);
    }

    /**
     * Returns the columns whose value follows from the values of other columns among the given ones.
     */
    Set<Symbol> functionallyDependent(Collection<Symbol> columns)
    {
        // A constant depends on the columns of the properties before it, no matter in which order the rows are
        ImmutableSet.Builder<Symbol> dependent = ImmutableSet.builder();
        for (LocalProperty<Symbol> property : properties) {
            if (property instanceof ConstantProperty<Symbol> constant) {
                dependent.add(constant.getColumn());
            }
            else if (!columns.containsAll(property.getColumns())) {
                break;
            }
        }
        return dependent.build();
    }

    @Override
    public String toString()
    {
        return properties.toString();
    }

    /**
     * @param grouped the partitioning columns by which the rows are already grouped
     * @param sortedPrefix the number of ordering columns by which the rows of each group are already sorted. It is only
     *         positive if the rows are grouped by all of the partitioning columns.
     */
    record Match(Set<Symbol> grouped, int sortedPrefix)
    {
        Match
        {
            grouped = ImmutableSet.copyOf(grouped);
        }
    }
}
