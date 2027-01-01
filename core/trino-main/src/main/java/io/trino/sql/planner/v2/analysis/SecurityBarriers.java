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
package io.trino.sql.planner.v2.analysis;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.Sets;
import io.trino.Session;
import io.trino.metadata.Metadata;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.CatalogSchemaTableName;
import io.trino.spi.function.CatalogSchemaFunctionName;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.SqlType;
import io.trino.sql.ir.Call;
import io.trino.sql.planner.BuiltinFunctionCallBuilder;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.TableScanNode;

import java.util.HashSet;
import java.util.Set;

import static com.google.common.base.Preconditions.checkState;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.type.StandardTypes.BOOLEAN;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;

/**
 * Marks the place in a plan above which no row exists that the row filters of a table or view hide.
 * <p>
 * The marker is a filter with a call to a function as its only predicate. Such a filter drops no rows. The planner must leave it
 * where it is, and {@link LeakproofExpressions} tells what may move below it. The function is not deterministic, which keeps the
 * rewrites that do not know it from merging, repeating or evaluating it. If one of them still does, the query fails, because only
 * V2 execution knows the filter, and nothing can evaluate the function.
 */
public final class SecurityBarriers
{
    private static final CatalogSchemaFunctionName FUNCTION_NAME = builtinFunctionName(Function.NAME);

    private SecurityBarriers() {}

    public static FilterNode securityBarrier(PlanNodeId id, PlanNode source, Metadata metadata, Session session)
    {
        return new FilterNode(id, source, BuiltinFunctionCallBuilder.resolve(metadata, getCharVarcharCoercion(session))
                .setName(Function.NAME)
                .build());
    }

    public static boolean isSecurityBarrier(PlanNode node)
    {
        return node instanceof FilterNode filter && filter.getPredicate() instanceof Call call && call.function().name().equals(FUNCTION_NAME);
    }

    public static boolean containsSecurityBarrier(PlanNode plan)
    {
        return searchFrom(plan)
                .where(SecurityBarriers::isSecurityBarrier)
                .matches();
    }

    /**
     * Fails if a plan reads a table outside of a security barrier that the query only reads inside of one.
     * <p>
     * The number of barriers can differ, because the optimizer can drop or repeat a part of the query. A table that the query also
     * reads without row filters, such as in the view of another owner, cannot be checked.
     *
     * @param query the plan before the optimizer changed it
     */
    public static void checkSecurityBarriers(PlanNode query, PlanNode plan, Metadata metadata, Session session)
    {
        if (!containsSecurityBarrier(query)) {
            return;
        }
        Set<CatalogSchemaTableName> behindBarrier = new HashSet<>();
        Set<CatalogSchemaTableName> inFront = new HashSet<>();
        collectTables(query, false, behindBarrier, inFront, metadata, session);
        Set<CatalogSchemaTableName> exposed = new HashSet<>();
        collectTables(plan, false, new HashSet<>(), exposed, metadata, session);
        exposed.retainAll(Sets.difference(behindBarrier, inFront));
        checkState(exposed.isEmpty(), "Plan reads tables with row filters without a security barrier: %s", exposed);
    }

    private static void collectTables(PlanNode node, boolean isBehindBarrier, Set<CatalogSchemaTableName> behindBarrier, Set<CatalogSchemaTableName> inFront, Metadata metadata, Session session)
    {
        if (node instanceof TableScanNode scan) {
            (isBehindBarrier ? behindBarrier : inFront).add(metadata.getTableName(session, scan.getTable()));
        }
        node.getSources().forEach(source -> collectTables(source, isBehindBarrier || isSecurityBarrier(node), behindBarrier, inFront, metadata, session));
    }

    @ScalarFunction(value = Function.NAME, hidden = true, deterministic = false)
    public static final class Function
    {
        @VisibleForTesting
        public static final String NAME = "$security_barrier";

        private Function() {}

        @SqlType(BOOLEAN)
        public static boolean securityBarrier()
        {
            throw new TrinoException(NOT_SUPPORTED, "Security barrier requires V2 execution");
        }
    }
}
