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
import com.google.common.collect.ImmutableSet;
import io.trino.Session;
import io.trino.metadata.Metadata;
import io.trino.metadata.ResolvedFunction;
import io.trino.operator.scalar.ArrayDistinctFunction;
import io.trino.operator.scalar.ArraySortFunction;
import io.trino.spi.function.CatalogSchemaFunctionName;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.Type;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.ExpressionTreeRewriter;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.BuiltinFunctionCallBuilder;
import io.trino.sql.planner.iterative.Rule;

import java.util.List;
import java.util.Set;

import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.type.TypeUtils.equalValuesAreIndistinguishable;

public class ArraySortAfterArrayDistinct
        extends ExpressionRewriteRuleSet
{
    private static final CatalogSchemaFunctionName ARRAY_DISTINCT_NAME = builtinFunctionName(ArrayDistinctFunction.NAME);
    private static final CatalogSchemaFunctionName ARRAY_SORT_NAME = builtinFunctionName(ArraySortFunction.NAME);

    public ArraySortAfterArrayDistinct(PlannerContext plannerContext)
    {
        super((expression, context) -> rewrite(expression, plannerContext.getMetadata(), context.getSession()));
    }

    @Override
    public Set<Rule<?>> rules()
    {
        return ImmutableSet.of(
                projectExpressionRewrite(),
                filterExpressionRewrite(),
                joinExpressionRewrite(),
                valuesExpressionRewrite(),
                patternRecognitionExpressionRewrite());
    }

    private static Expression rewrite(Expression expression, Metadata metadata, Session session)
    {
        if (expression instanceof Reference) {
            return expression;
        }
        return ExpressionTreeRewriter.rewriteWith(new Visitor(metadata, session), expression);
    }

    private static class Visitor
            extends io.trino.sql.ir.ExpressionRewriter<Void>
    {
        private final Metadata metadata;
        private final Session session;

        public Visitor(Metadata metadata, Session session)
        {
            this.metadata = metadata;
            this.session = session;
        }

        @Override
        public Expression rewriteCall(Call node, Void context, ExpressionTreeRewriter<Void> treeRewriter)
        {
            Call rewritten = treeRewriter.defaultRewrite(node, context);
            if (node.function().name().equals(ARRAY_DISTINCT_NAME) &&
                    getOnlyElement(rewritten.arguments()) instanceof Call) {
                Expression expression = getOnlyElement(rewritten.arguments());
                Call call = (Call) expression;
                ResolvedFunction resolvedFunction = call.function();
                if (resolvedFunction.name().equals(ARRAY_SORT_NAME)) {
                    List<Expression> arraySortArguments = call.arguments();
                    List<Type> arraySortArgumentsTypes = resolvedFunction.signature().getArgumentTypes();
                    Type elementType = ((ArrayType) arraySortArgumentsTypes.get(0)).getElementType();
                    // A comparator can put either of two equal but distinguishable elements first, and array_distinct keeps the first
                    if (arraySortArguments.size() == 2 && !equalValuesAreIndistinguishable(elementType)) {
                        return rewritten;
                    }

                    Call arrayDistinctCall = BuiltinFunctionCallBuilder.resolve(metadata, getCharVarcharCoercion(session))
                            .setName(ArrayDistinctFunction.NAME)
                            .setArguments(
                                    ImmutableList.of(arraySortArgumentsTypes.get(0)),
                                    ImmutableList.of(arraySortArguments.get(0)))
                            .build();

                    BuiltinFunctionCallBuilder arraySortCallBuilder = BuiltinFunctionCallBuilder.resolve(metadata, getCharVarcharCoercion(session))
                            .setName(ArraySortFunction.NAME)
                            .addArgument(arraySortArgumentsTypes.get(0), arrayDistinctCall);

                    if (arraySortArguments.size() == 2) {
                        arraySortCallBuilder.addArgument(arraySortArgumentsTypes.get(1), arraySortArguments.get(1));
                    }
                    return arraySortCallBuilder.build();
                }
            }
            return rewritten;
        }
    }
}
