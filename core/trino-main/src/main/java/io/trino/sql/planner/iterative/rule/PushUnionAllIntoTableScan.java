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
package io.trino.sql.planner.iterative.rule;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.Session;
import io.trino.matching.Captures;
import io.trino.matching.Pattern;
import io.trino.metadata.Metadata;
import io.trino.metadata.TableHandle;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.expression.ConnectorExpression;
import io.trino.spi.predicate.TupleDomain;
import io.trino.sql.ir.Expression;
import io.trino.sql.planner.ConnectorExpressionTranslator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.iterative.Rule;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.UnionNode;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.trino.SystemSessionProperties.isAllowPushdownIntoConnectors;
import static io.trino.sql.planner.plan.Patterns.union;
import static java.util.Objects.requireNonNull;

public class PushUnionAllIntoTableScan
        implements Rule<UnionNode>
{
    private final Metadata metadata;

    public PushUnionAllIntoTableScan(Metadata metadata)
    {
        this.metadata = requireNonNull(metadata, "metadata is null");
    }

    @Override
    public Pattern<UnionNode> getPattern()
    {
        return union();
    }

    @Override
    public boolean isEnabled(Session session)
    {
        return isAllowPushdownIntoConnectors(session);
    }

    @Override
    public Result apply(UnionNode node, Captures captures, Context context)
    {
        List<Symbol> outputs = node.getOutputSymbols();
        if (outputs.isEmpty() || node.getSources().size() < 2) {
            return Result.empty();
        }
        var tables = ImmutableList.<TableHandle>builder();
        var projections = ImmutableList.<List<ConnectorExpression>>builder();
        var assignments = ImmutableList.<Map<String, ColumnHandle>>builder();
        for (int index = 0; index < node.getSources().size(); index++) {
            PlanNode source = context.getLookup().resolve(node.getSources().get(index));
            PlanNode input = source instanceof ProjectNode project ? context.getLookup().resolve(project.getSource()) : source;
            if (!(input instanceof TableScanNode scan) || scan.isUpdateTarget() || scan.getEnforcedConstraint().isNone() || scan.getUseConnectorNodePartitioning().isPresent()) {
                return Result.empty();
            }
            var expressions = ImmutableList.<ConnectorExpression>builder();
            for (Symbol symbol : node.sourceOutputLayout(index)) {
                Expression expression = source instanceof ProjectNode project ? project.getAssignments().get(symbol) : symbol.toSymbolReference();
                Optional<ConnectorExpression> translated = ConnectorExpressionTranslator.translate(context.getSession(), expression);
                if (translated.isEmpty()) {
                    return Result.empty();
                }
                expressions.add(translated.orElseThrow());
            }
            tables.add(scan.getTable());
            projections.add(expressions.build());
            assignments.add(scan.getAssignments().entrySet().stream()
                    .collect(toImmutableMap(entry -> entry.getKey().name(), Map.Entry::getValue)));
        }

        List<String> names = IntStream.range(0, outputs.size()).mapToObj(index -> "union_col_" + index).toList();
        return metadata.applyUnionAll(context.getSession(), tables.build(), projections.build(), assignments.build(), names)
                .map(handle -> {
                    Map<String, ColumnHandle> columns = metadata.getColumnHandles(context.getSession(), handle);
                    var mapping = ImmutableMap.<Symbol, ColumnHandle>builder();
                    for (int index = 0; index < outputs.size(); index++) {
                        mapping.put(outputs.get(index), columns.get(names.get(index)));
                    }
                    return Result.ofPlanNode(new TableScanNode(
                            context.getIdAllocator().getNextId(),
                            handle,
                            outputs,
                            mapping.buildOrThrow(),
                            TupleDomain.all(),
                            Optional.empty(),
                            false,
                            Optional.empty()));
                })
                .orElseGet(Result::empty);
    }
}
