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
package io.trino.sql.ir.optimizer.rule;

import io.trino.Session;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.NodeRef;
import io.trino.sql.ir.optimizer.IrOptimizerRule;
import io.trino.sql.planner.StaticTimeZones;
import io.trino.sql.planner.StaticTimeZones.Zone;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;

import java.util.Map;
import java.util.Optional;

import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;

/// Replaces `at_timezone(x, zone)` with `x` when `zone` is a constant and `x` is already in that zone,
/// as for `CAST(timestamp_value AS timestamp with time zone)` and the session zone, which is what
/// `timestamp_value AT LOCAL` translates to.
public class RemoveRedundantAtTimeZone
        implements IrOptimizerRule
{
    @Override
    public Optional<Expression> apply(Expression expression, Session session, SymbolAllocator symbolAllocator, Map<Symbol, Expression> bindings)
    {
        if (expression instanceof Call call
                && isAtTimeZone(call)
                && isRedundant(call, StaticTimeZones.derive(session, call, _ -> new Zone.Unknown()))) {
            return Optional.of(call.arguments().getFirst());
        }
        return Optional.empty();
    }

    /// Whether `call` is an `at_timezone` call whose value is already in the zone it converts to,
    /// given the zones of `call` and of its arguments
    public static boolean isRedundant(Call call, Map<NodeRef<Expression>, Zone> zones)
    {
        // The call has a known zone only for a valid constant zone id
        return isAtTimeZone(call)
                && zones.get(NodeRef.of(call)) instanceof Zone.Known targetZone
                && targetZone.equals(zones.get(NodeRef.of(call.arguments().getFirst())));
    }

    /// Whether `call` is a call of the built-in `at_timezone` function
    public static boolean isAtTimeZone(Call call)
    {
        return call.function().name().equals(builtinFunctionName("at_timezone")) && call.arguments().size() == 2;
    }
}
