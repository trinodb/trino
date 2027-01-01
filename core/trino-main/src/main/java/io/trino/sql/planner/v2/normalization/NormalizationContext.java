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
package io.trino.sql.planner.v2.normalization;

import io.trino.Session;
import io.trino.cost.ScalarStatsCalculator;
import io.trino.cost.StatsProvider;
import io.trino.metadata.Metadata;
import io.trino.metadata.TableHandle;
import io.trino.metadata.TableProperties;
import io.trino.spi.type.Type;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IrExpressions;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;
import io.trino.sql.planner.plan.PlanNodeId;

import java.util.Map;

import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.SystemSessionProperties.isUnsafePushdownAllowed;
import static java.util.Objects.requireNonNull;

/**
 * What the steps of the normalizer know about the query, and the memory they share while they plan it.
 */
record NormalizationContext(
        PlannerContext plannerContext,
        Session session,
        SymbolAllocator symbolAllocator,
        PlanNodeIdAllocator idAllocator,
        StatsProvider statsProvider,
        ScalarStatsCalculator scalarStatsCalculator,
        ExpressionPipeline expressions,
        Map<TableHandle, TableProperties> tableProperties)
{
    NormalizationContext
    {
        requireNonNull(plannerContext, "plannerContext is null");
        requireNonNull(session, "session is null");
        requireNonNull(symbolAllocator, "symbolAllocator is null");
        requireNonNull(idAllocator, "idAllocator is null");
        requireNonNull(statsProvider, "statsProvider is null");
        requireNonNull(scalarStatsCalculator, "scalarStatsCalculator is null");
        requireNonNull(expressions, "expressions is null");
        requireNonNull(tableProperties, "tableProperties is null");
    }

    Metadata metadata()
    {
        return plannerContext.getMetadata();
    }

    /**
     * Connectors can compute the properties from the data files of the table, so every table handle is asked only once
     */
    TableProperties tableProperties(TableHandle table)
    {
        return tableProperties.computeIfAbsent(table, handle -> metadata().getTableProperties(session, handle));
    }

    /**
     * Returns whether the query can fail when it computes an expression for more rows than before, unless the session
     * accepts such failures.
     */
    boolean mayFail(Expression expression)
    {
        return !isUnsafePushdownAllowed(session) && IrExpressions.mayFail(plannerContext, getCharVarcharCoercion(session), expression);
    }

    PlanNodeId nextId()
    {
        return idAllocator.getNextId();
    }

    Symbol newSymbol(String nameHint, Type type)
    {
        return symbolAllocator.newSymbol(nameHint, type);
    }
}
