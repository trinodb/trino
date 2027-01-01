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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.spi.function.BoundSignature;
import io.trino.spi.function.CatalogSchemaFunctionName;
import io.trino.spi.type.Type;
import io.trino.sql.ir.Expression;
import io.trino.sql.planner.plan.AggregationNode.Aggregation;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.RealType.REAL;
import static java.util.Objects.requireNonNull;

/**
 * Finds aggregations that can compute their results from the same intermediate state.
 */
public final class SharedAggregationStates
{
    /**
     * Groups of output functions of one {@code @AggregationFunction} class, for one input function. They share
     * the input function, combine function and state, so for equal arguments their intermediate states are equal.
     */
    @VisibleForTesting
    static final Set<Set<FunctionSignature>> SHARED_STATE_FUNCTIONS = ImmutableSet.of(
            sharedState(ImmutableList.of(DOUBLE), "variance", "var_pop", "stddev", "stddev_pop"),
            sharedState(ImmutableList.of(BIGINT), "variance", "var_pop", "stddev", "stddev_pop"),
            sharedState(ImmutableList.of(DOUBLE, DOUBLE), "covar_samp", "covar_pop"),
            sharedState(ImmutableList.of(REAL, REAL), "covar_samp", "covar_pop"),
            sharedState(ImmutableList.of(DOUBLE, DOUBLE), "regr_slope", "regr_intercept"),
            sharedState(ImmutableList.of(REAL, REAL), "regr_slope", "regr_intercept"),
            sharedState(ImmutableList.of(DOUBLE), "skewness", "kurtosis"),
            sharedState(ImmutableList.of(BIGINT), "skewness", "kurtosis"));

    private static final Map<FunctionSignature, Set<FunctionSignature>> SHARED_STATE_GROUPS = SHARED_STATE_FUNCTIONS.stream()
            .flatMap(group -> group.stream().map(function -> Map.entry(function, group)))
            .collect(toImmutableMap(Map.Entry::getKey, Map.Entry::getValue));

    private SharedAggregationStates() {}

    /**
     * Returns for each aggregation whose state is a repeated one the first aggregation with this state.
     */
    public static Map<Symbol, Symbol> findSharedStates(Map<Symbol, Aggregation> aggregations)
    {
        Map<StateKey, Symbol> firstWithState = new HashMap<>();
        ImmutableMap.Builder<Symbol, Symbol> sharedStates = ImmutableMap.builder();
        aggregations.forEach((symbol, aggregation) -> stateKey(aggregation)
                .map(state -> firstWithState.putIfAbsent(state, symbol))
                .ifPresent(first -> sharedStates.put(symbol, first)));
        return sharedStates.buildOrThrow();
    }

    private static Optional<StateKey> stateKey(Aggregation aggregation)
    {
        BoundSignature signature = aggregation.getResolvedFunction().signature();
        return Optional.ofNullable(SHARED_STATE_GROUPS.get(new FunctionSignature(signature.getName(), signature.getArgumentTypes())))
                .map(functions -> new StateKey(
                        functions,
                        aggregation.getArguments(),
                        aggregation.isDistinct(),
                        aggregation.getFilter(),
                        aggregation.getMask()));
    }

    private static Set<FunctionSignature> sharedState(List<Type> argumentTypes, String... names)
    {
        return Stream.of(names)
                .map(name -> new FunctionSignature(builtinFunctionName(name), argumentTypes))
                .collect(toImmutableSet());
    }

    /**
     * Aggregations with an equal key have equal intermediate states.
     */
    private record StateKey(Set<FunctionSignature> functions, List<Expression> arguments, boolean distinct, Optional<Symbol> filter, Optional<Symbol> mask) {}

    @VisibleForTesting
    record FunctionSignature(CatalogSchemaFunctionName name, List<Type> argumentTypes)
    {
        FunctionSignature
        {
            requireNonNull(name, "name is null");
            argumentTypes = ImmutableList.copyOf(argumentTypes);
        }
    }
}
