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
package io.trino.sql.analyzer;

import com.google.common.collect.ImmutableSet;
import io.trino.metadata.ResolvedFunction;
import io.trino.spi.function.CatalogSchemaFunctionName;
import io.trino.sql.tree.CurrentDate;
import io.trino.sql.tree.CurrentTime;
import io.trino.sql.tree.CurrentTimestamp;
import io.trino.sql.tree.Expression;
import io.trino.sql.tree.FunctionCall;
import io.trino.sql.tree.LocalTime;
import io.trino.sql.tree.LocalTimestamp;
import io.trino.sql.tree.Node;
import io.trino.sql.tree.SubqueryExpression;

import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;

import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.operator.scalar.time.LocalTimeFunction.LOCALTIME_FUNCTION_NAME;
import static io.trino.operator.scalar.timestamp.LocalTimestamp.LOCALTIMESTAMP_FUNCTION_NAME;
import static io.trino.operator.scalar.timestamptz.CurrentTimestamp.CURRENT_TIMESTAMP_FUNCTION_NAME;
import static io.trino.operator.scalar.timetz.CurrentTime.CURRENT_TIME_FUNCTION_NAME;
import static io.trino.sql.tree.AstTraversal.forEachChild;
import static java.util.Objects.requireNonNull;

/**
 * Determines whether a given Expression is deterministic
 */
public final class DeterminismEvaluator
{
    private static final Set<CatalogSchemaFunctionName> CURRENT_TIME_FUNCTIONS = ImmutableSet.of(
            builtinFunctionName("now"),
            builtinFunctionName("current_date"),
            builtinFunctionName(CURRENT_TIMESTAMP_FUNCTION_NAME),
            builtinFunctionName(CURRENT_TIME_FUNCTION_NAME),
            builtinFunctionName(LOCALTIME_FUNCTION_NAME),
            builtinFunctionName(LOCALTIMESTAMP_FUNCTION_NAME));

    private DeterminismEvaluator() {}

    public static boolean isDeterministic(Expression expression, Function<FunctionCall, ResolvedFunction> resolvedFunctionSupplier)
    {
        requireNonNull(resolvedFunctionSupplier, "resolvedFunctionSupplier is null");
        requireNonNull(expression, "expression is null");

        AtomicBoolean deterministic = new AtomicBoolean(true);
        evaluate(expression, resolvedFunctionSupplier, deterministic);
        return deterministic.get();
    }

    private static void evaluate(Node node, Function<FunctionCall, ResolvedFunction> resolvedFunctionSupplier, AtomicBoolean deterministic)
    {
        switch (node) {
            case SubqueryExpression _ -> {
                // Don't traverse into subqueries within an expression
            }
            case FunctionCall functionCall -> {
                if (!resolvedFunctionSupplier.apply(functionCall).deterministic()) {
                    deterministic.set(false);
                    return;
                }
                forEachChild(node, child -> evaluate(child, resolvedFunctionSupplier, deterministic));
            }
            default -> forEachChild(node, child -> evaluate(child, resolvedFunctionSupplier, deterministic));
        }
    }

    public static boolean containsCurrentTimeFunctions(Expression expression, Function<FunctionCall, ResolvedFunction> resolvedFunctionSupplier)
    {
        requireNonNull(resolvedFunctionSupplier, "resolvedFunctionSupplier is null");
        requireNonNull(expression, "expression is null");

        return hasTemporalFunction(expression, resolvedFunctionSupplier);
    }

    private static boolean hasTemporalFunction(Node node, Function<FunctionCall, ResolvedFunction> resolvedFunctionSupplier)
    {
        if (isCurrentTimeExpression(node)) {
            return true;
        }
        return switch (node) {
            // Don't traverse into subqueries within an expression
            case SubqueryExpression _ -> false;
            case FunctionCall functionCall when isCurrentTimeFunction(resolvedFunctionSupplier.apply(functionCall)) -> true;
            default -> {
                AtomicBoolean found = new AtomicBoolean(false);
                forEachChild(node, child -> found.compareAndSet(false, hasTemporalFunction(child, resolvedFunctionSupplier)));
                yield found.get();
            }
        };
    }

    /**
     * Returns whether the node is a current time AST node, such as {@code current_timestamp}.
     */
    public static boolean isCurrentTimeExpression(Node node)
    {
        return switch (node) {
            case CurrentDate _, CurrentTime _, CurrentTimestamp _, LocalTime _, LocalTimestamp _ -> true;
            default -> false;
        };
    }

    /**
     * Returns whether the function returns the current date or time. Such functions are deterministic within a query,
     * and can be explicitly invoked as function calls rather than current time AST nodes.
     */
    public static boolean isCurrentTimeFunction(ResolvedFunction function)
    {
        return CURRENT_TIME_FUNCTIONS.contains(function.name());
    }
}
