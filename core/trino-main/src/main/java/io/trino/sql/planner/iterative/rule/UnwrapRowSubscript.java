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
import io.trino.Session;
import io.trino.metadata.Metadata;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeManager;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.ExpressionTreeRewriter;
import io.trino.sql.ir.FieldReference;
import io.trino.sql.ir.Row;
import io.trino.type.UnknownType;

import java.util.ArrayDeque;
import java.util.Deque;

import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.operator.scalar.TryCastFunction.TRY_CAST_FUNCTION_NAME;
import static io.trino.sql.ir.IrExpressions.cast;
import static java.util.Objects.requireNonNull;

/**
 * Transforms expressions of the form
 *
 * <code>ROW(x, y)[1]</code> to <code>x</code>
 *
 * and
 *
 * <code>CAST(ROW(x, y) AS row(f1 type1, f2 type2))[1]</code> to <code>CAST(x AS type1)</code>
 *
 * and
 *
 * <code>TRY_CAST(ROW(x, y) AS row(f1 type1, f2 type2))[1]</code> to <code>TRY_CAST(x AS type1)</code>
 * only when the casts of the other fields never fail
 *
 */
public class UnwrapRowSubscript
        extends ExpressionRewriteRuleSet
{
    public UnwrapRowSubscript(PlannerContext context)
    {
        super((expression, ruleContext) -> ExpressionTreeRewriter.rewriteWith(new Rewriter(context.getMetadata(), context.getTypeManager(), ruleContext.getSession()), expression));
    }

    private static class Rewriter
            extends io.trino.sql.ir.ExpressionRewriter<Void>
    {
        private final Metadata metadata;
        private final TypeManager typeManager;
        private final Session session;

        public Rewriter(Metadata metadata, TypeManager typeManager, Session session)
        {
            this.metadata = metadata;
            this.typeManager = typeManager;
            this.session = session;
        }

        @Override
        public Expression rewriteSubscript(FieldReference node, Void context, ExpressionTreeRewriter<Void> treeRewriter)
        {
            Expression base = treeRewriter.rewrite(node.base(), context);

            Deque<Coercion> coercions = new ArrayDeque<>();
            while (base.type() instanceof RowType rowType) {
                boolean safe;
                Expression expression;
                if (base instanceof Cast cast) {
                    safe = false;
                    expression = cast.expression();
                }
                else if (base instanceof Call call && call.function().name().equals(builtinFunctionName(TRY_CAST_FUNCTION_NAME))) {
                    safe = true;
                    expression = call.arguments().getFirst();
                    // the cast yields null when any field fails, so the other fields must not be able to fail
                    if (!otherFieldCastsNeverFail(expression.type(), rowType, node.field())) {
                        break;
                    }
                }
                else {
                    break;
                }

                Type type = rowType.getFields().get(node.field()).getType();
                if (!(type instanceof UnknownType)) {
                    coercions.push(new Coercion(type, safe));
                }

                base = expression;
            }

            if (base instanceof Row row) {
                Expression result = row.items().get(node.field());

                while (!coercions.isEmpty()) {
                    Coercion coercion = coercions.pop();
                    result = coercion.safe() ?
                            new Call(
                                    metadata.getCoercion(getCharVarcharCoercion(session), builtinFunctionName(TRY_CAST_FUNCTION_NAME), result.type(), coercion.type()),
                                    ImmutableList.of(result)) :
                            cast(typeManager, getCharVarcharCoercion(session), result, coercion.type());
                }

                return result;
            }

            // TODO: if we can prove base is of type row(...) or any other subscript-bearing type, we can push the subscript all the way down:
            //    1. CAST(row_producing_function() AS row(bigint, integer))[1] => CAST(row_producing_function()[1] AS bigint)
            //    2. CAST(array_producing_function() AS array(bigint))[1] => CAST(array_producing_function()[1]) AS bigint)
            return treeRewriter.defaultRewrite(node, context);
        }

        private boolean otherFieldCastsNeverFail(Type sourceType, RowType targetType, int field)
        {
            if (!(sourceType instanceof RowType sourceRowType)) {
                return false;
            }
            for (int i = 0; i < targetType.getFields().size(); i++) {
                if (i == field) {
                    continue;
                }
                Type fromType = sourceRowType.getFields().get(i).getType();
                Type toType = targetType.getFields().get(i).getType();
                if (!metadata.getCoercion(getCharVarcharCoercion(session), fromType, toType).neverFails()) {
                    return false;
                }
            }
            return true;
        }
    }

    private record Coercion(Type type, boolean safe)
    {
        private Coercion
        {
            requireNonNull(type, "type is null");
        }
    }
}
