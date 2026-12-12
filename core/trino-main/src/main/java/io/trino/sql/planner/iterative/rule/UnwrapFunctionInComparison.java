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

import com.google.common.collect.ImmutableMap;
import io.trino.Session;
import io.trino.metadata.FunctionPreimages;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Bind;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.ExpressionTreeRewriter;
import io.trino.sql.planner.ComparisonPreimages;
import io.trino.sql.planner.SymbolAllocator;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static io.trino.SystemSessionProperties.isFunctionPreimagesEnabled;
import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.operator.scalar.TryFunction.TRY_FUNCTION_NAME;
import static io.trino.operator.scalar.json.JsonValueFunction.JSON_VALUE_FUNCTION_NAME;

public final class UnwrapFunctionInComparison
        extends ExpressionRewriteRuleSet
{
    public UnwrapFunctionInComparison(PlannerContext plannerContext)
    {
        ComparisonPreimages preimages = new ComparisonPreimages(plannerContext);
        super((expression, context) -> unwrap(plannerContext, preimages, context.getSession(), context.getSymbolAllocator(), expression), session -> isFunctionPreimagesEnabled(session));
    }

    public static Expression unwrap(PlannerContext plannerContext, Session session, SymbolAllocator allocator, Expression expression)
    {
        return unwrap(plannerContext, new ComparisonPreimages(plannerContext), session, allocator, expression);
    }

    public static Expression unwrap(PlannerContext plannerContext, ComparisonPreimages preimages, Session session, SymbolAllocator allocator, Expression expression)
    {
        // Resolves each projection, implementation, and cast once for this expression tree.
        return unwrap(plannerContext, preimages, preimages.newFunctionPreimages(), session, allocator, expression);
    }

    public static Expression unwrap(PlannerContext plannerContext, ComparisonPreimages preimages, FunctionPreimages functionPreimages, Session session, SymbolAllocator allocator, Expression expression)
    {
        return ExpressionTreeRewriter.rewriteWith(new io.trino.sql.ir.ExpressionRewriter<Void>()
        {
            @Override
            public Expression rewriteCall(Call node, Void context, ExpressionTreeRewriter<Void> treeRewriter)
            {
                int protectedLambdaArgument = protectedLambdaArgument(node);
                if (protectedLambdaArgument >= 0) {
                    // Preimage rewrites may suppress failures of the original expression, which
                    // turns TRY(...) NULL results into TRUE/FALSE or changes JSON_VALUE
                    // DEFAULT ... ON EMPTY error handling. Do not rewrite inside the protected
                    // lambda body, while still rewriting other arguments and Bind values evaluated
                    // outside the call.
                    List<Expression> arguments = node.arguments();
                    List<Expression> rewrittenArguments = new ArrayList<>(arguments.size());
                    boolean changed = false;
                    for (int i = 0; i < arguments.size(); i++) {
                        Expression argument = arguments.get(i);
                        Expression rewritten = i == protectedLambdaArgument
                                ? rewriteProtectedLambda(argument, context, treeRewriter)
                                : treeRewriter.rewrite(argument, context);
                        rewrittenArguments.add(rewritten);
                        changed |= rewritten != argument;
                    }
                    return changed ? new Call(node.function(), rewrittenArguments) : node;
                }
                return rewriteExpression(node, context, treeRewriter);
            }

            @Override
            public Expression rewriteExpression(Expression node, Void context, ExpressionTreeRewriter<Void> treeRewriter)
            {
                // Try rewriting compound boolean predicates (NOT, AND, OR) before rewriting their
                // boolean children, so truth domains compose directly instead of wrapping an
                // already-emitted 3-valued CASE inside NOT/AND/OR.
                boolean compound = ComparisonPreimages.isCompoundBoolean(node);
                if (compound) {
                    Optional<Expression> rewrittenCompound = preimages.rewrite(session, functionPreimages, node, allocator);
                    if (rewrittenCompound.isPresent()) {
                        return treeRewriter.defaultRewrite(rewrittenCompound.get(), context);
                    }
                }
                Expression rewritten = treeRewriter.defaultRewrite(node, context);
                // Fold comparison constants and fixed function parameters during the
                // existing traversal, without optimizing the whole expression again.
                if (!rewritten.children().isEmpty() && rewritten.children().stream().allMatch(Constant.class::isInstance)) {
                    rewritten = plannerContext.getExpressionOptimizer().process(rewritten, session, allocator, ImmutableMap.of()).orElse(rewritten);
                }
                if (compound && rewritten == node) {
                    return rewritten;
                }
                return preimages.rewrite(session, functionPreimages, rewritten, allocator).orElse(rewritten);
            }
        }, expression);
    }

    private static int protectedLambdaArgument(Call node)
    {
        if (node.function().name().equals(builtinFunctionName(TRY_FUNCTION_NAME)) && node.arguments().size() == 1) {
            return 0;
        }
        if (node.function().name().equals(builtinFunctionName(JSON_VALUE_FUNCTION_NAME)) && node.arguments().size() == 8) {
            return 5;
        }
        return -1;
    }

    private static Expression rewriteProtectedLambda(Expression argument, Void context, ExpressionTreeRewriter<Void> treeRewriter)
    {
        if (argument instanceof Bind bind) {
            List<Expression> rewrittenValues = new ArrayList<>(bind.values().size());
            boolean changed = false;
            for (Expression value : bind.values()) {
                Expression rewritten = treeRewriter.rewrite(value, context);
                rewrittenValues.add(rewritten);
                changed |= rewritten != value;
            }
            if (changed) {
                return new Bind(rewrittenValues, bind.function());
            }
        }
        return argument;
    }
}
