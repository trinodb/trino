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
package io.trino.sql.planner.v2.unnesting;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.spi.type.DoubleType;
import io.trino.spi.type.RealType;
import io.trino.spi.type.TimeWithTimeZoneType;
import io.trino.spi.type.TimestampWithTimeZoneType;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.planner.NodeAndMappings;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.v2.unnesting.SubqueryBindings.BindingPlan;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.planner.v2.analysis.Correlations.isOnlyCompared;
import static io.trino.sql.planner.v2.analysis.ValueIdentity.areEqualValuesIdentical;
import static io.trino.sql.planner.v2.analysis.ValueIdentity.areValuesEqualToThemselves;
import static java.lang.Float.floatToIntBits;
import static java.util.Objects.requireNonNull;

/**
 * The distinct bindings of the outer query, which is read again for them.
 */
final class DistinctBindings
        implements BindingDomain
{
    private final UnnestingContext context;
    private final PlanNode outerQuery;
    private final List<Symbol> correlation;
    // Columns whose equal values are the same for the subquery
    private final Set<Symbol> onlyCompared;
    private final Set<Symbol> fingerprinted;
    private final List<Symbol> columns;
    private final boolean exact;

    private DistinctBindings(UnnestingContext context, PlanNode outerQuery, List<Symbol> correlation, Set<Symbol> onlyCompared, Set<Symbol> fingerprinted, List<Symbol> columns, boolean exact)
    {
        this.context = requireNonNull(context, "context is null");
        this.outerQuery = requireNonNull(outerQuery, "outerQuery is null");
        this.correlation = ImmutableList.copyOf(correlation);
        this.onlyCompared = ImmutableSet.copyOf(onlyCompared);
        this.fingerprinted = ImmutableSet.copyOf(fingerprinted);
        this.columns = ImmutableList.copyOf(columns);
        this.exact = exact;
    }

    /**
     * @param exact whether the subquery must not run for a binding that the outer query does not have
     */
    static DistinctBindings create(PlanNode outerQuery, PlanNode subquery, Set<Symbol> correlation, boolean exact, UnnestingContext context)
    {
        List<Symbol> correlatedColumns = ImmutableList.copyOf(correlation);
        Set<Symbol> onlyCompared = correlatedColumns.stream()
                .filter(column -> isOnlyCompared(subquery, column))
                .collect(toImmutableSet());
        Map<Symbol, Expression> fingerprints = new LinkedHashMap<>();
        for (Symbol column : correlatedColumns) {
            if (!column.type().isComparable()) {
                throw new UnsupportedSubqueryException("Correlated column of type " + column.type());
            }
            if (!areEqualValuesIdentical(column.type())) {
                Optional<Expression> fingerprint = fingerprint(context, column, onlyCompared.contains(column));
                if (fingerprint.isEmpty() && !onlyCompared.contains(column)) {
                    throw new UnsupportedSubqueryException("Correlated column of type " + column.type());
                }
                fingerprint.ifPresent(expression -> fingerprints.put(column, expression));
            }
        }
        ImmutableList.Builder<Symbol> columns = ImmutableList.<Symbol>builder()
                .addAll(correlatedColumns);
        ImmutableMap.Builder<Symbol, Expression> assignments = ImmutableMap.builder();
        fingerprints.values().forEach(fingerprint -> {
            Symbol symbol = context.symbolAllocator().newSymbol("fingerprint", fingerprint.type());
            columns.add(symbol);
            assignments.put(symbol, fingerprint);
        });
        return new DistinctBindings(
                context,
                context.append(outerQuery, assignments.buildOrThrow()),
                correlatedColumns,
                onlyCompared,
                fingerprints.keySet(),
                columns.build(),
                exact);
    }

    /**
     * Returns the outer query with all {@link #columns()}.
     */
    PlanNode outerQuery()
    {
        return outerQuery;
    }

    @Override
    public List<Symbol> correlatedColumns()
    {
        return correlation;
    }

    /**
     * {@inheritDoc} The others tell bindings apart that are equal but not the same.
     */
    @Override
    public List<Symbol> columns()
    {
        return columns;
    }

    @Override
    public boolean isReplaceable()
    {
        return !exact && fingerprinted.isEmpty();
    }

    @Override
    public boolean isMatchedByEquality()
    {
        return false;
    }

    @Override
    public KeyMatch keyMatch(int column)
    {
        Symbol symbol = columns.get(column);
        // Its fingerprint is compared instead of a value that is not equal to itself
        if (fingerprinted.contains(symbol) && !areValuesEqualToThemselves(symbol.type())) {
            return KeyMatch.DETERMINED;
        }
        return KeyMatch.IDENTICAL;
    }

    /**
     * {@inheritDoc} There can be rows for bindings that the outer query does not have if it is not exact. Each call returns a
     * new copy with other symbols, so that a subquery can use the bindings in several places.
     */
    @Override
    public BindingPlan createPlan()
    {
        PlanNode source = BindingSource.find(outerQuery, ImmutableSet.copyOf(correlation), exact, context);
        NodeAndMappings copy = context.copy(source, correlation);

        List<Symbol> keys = new ArrayList<>();
        ImmutableMap.Builder<Symbol, Expression> assignments = ImmutableMap.builder();
        for (Symbol field : copy.getFields()) {
            // Two columns of the outer query can be the same column under different names
            Symbol key = keys.contains(field) ? context.symbolAllocator().newSymbol(field) : field;
            keys.add(key);
            if (!key.equals(field)) {
                assignments.put(key, field.toSymbolReference());
            }
        }
        for (int i = 0; i < correlation.size(); i++) {
            if (fingerprinted.contains(correlation.get(i))) {
                Optional<Expression> fingerprint = fingerprint(context, copy.getFields().get(i), onlyCompared.contains(correlation.get(i)));
                Symbol symbol = context.symbolAllocator().newSymbol("fingerprint", fingerprint.orElseThrow().type());
                keys.add(symbol);
                assignments.put(symbol, fingerprint.orElseThrow());
            }
        }
        return new BindingPlan(context.distinct(context.append(copy.getNode(), assignments.buildOrThrow()), keys), keys);
    }

    /**
     * Returns an expression that differs for any two values of a symbol that are equal, but that a query can
     * tell apart, and is null only for null. It is empty if there is none, or if the values themselves already have this property.
     *
     * @param onlyCompared whether the query only compares the values, and does not see any other difference
     */
    private static Optional<Expression> fingerprint(UnnestingContext context, Symbol symbol, boolean onlyCompared)
    {
        Expression value = symbol.toSymbolReference();
        return switch (symbol.type()) {
            // Not a number is not equal to itself. Adding zero turns a negative zero into a positive one.
            case DoubleType type -> Optional.of(context.call("to_ieee754_64", onlyCompared ? context.add(value, new Constant(type, 0.0)) : value));
            case RealType type -> Optional.of(context.call("to_ieee754_32", onlyCompared ? context.add(value, new Constant(type, (long) floatToIntBits(0.0f))) : value));
            // The text has all digits of the time, and the zone. Two points in time can have the same text.
            case TimestampWithTimeZoneType _, TimeWithTimeZoneType _ when !onlyCompared -> Optional.of(context.cast(value, VARCHAR));
            default -> Optional.empty();
        };
    }
}
