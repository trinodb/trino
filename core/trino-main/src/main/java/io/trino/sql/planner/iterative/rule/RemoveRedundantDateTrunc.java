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

import io.airlift.slice.Slice;
import io.trino.spi.function.CatalogSchemaFunctionName;
import io.trino.spi.type.DateType;
import io.trino.spi.type.TimeType;
import io.trino.spi.type.TimeWithTimeZoneType;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.TimestampWithTimeZoneType;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarcharType;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.ExpressionTreeRewriter;
import io.trino.sql.ir.Reference;

import java.util.Locale;

import static com.google.common.base.Verify.verify;
import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.operator.scalar.DateTimeFunctions.isKnownValidUnit;

public class RemoveRedundantDateTrunc
        extends ExpressionRewriteRuleSet
{
    public RemoveRedundantDateTrunc()
    {
        super(ExpressionRewriter.skipConstants((expression, _) -> rewrite(expression)));
    }

    private static Expression rewrite(Expression expression)
    {
        if (expression instanceof Reference) {
            return expression;
        }
        return ExpressionTreeRewriter.rewriteWith(new Visitor(), expression);
    }

    private static class Visitor
            extends io.trino.sql.ir.ExpressionRewriter<Void>
    {
        @Override
        public Expression rewriteCall(Call node, Void context, ExpressionTreeRewriter<Void> treeRewriter)
        {
            CatalogSchemaFunctionName functionName = node.function().name();
            if (functionName.equals(builtinFunctionName("date_trunc")) && node.arguments().size() == 2) {
                Expression unitExpression = node.arguments().get(0);
                Expression argument = node.arguments().get(1);
                if (unitExpression.type() instanceof VarcharType &&
                        unitExpression instanceof Constant constant &&
                        constant.value() != null) {
                    Slice unitSlice = (Slice) constant.value();
                    String unitString = unitSlice.toStringUtf8();
                    if (isNoOp(unitString.toLowerCase(Locale.ENGLISH), argument.type())) {
                        verify(isKnownValidUnit(argument.type(), unitSlice),
                                "Unit %s is incorrectly recognized as a no-op while being invalid for type %s",
                                unitString,
                                argument.type());
                        return treeRewriter.rewrite(argument, context);
                    }
                }
            }

            return treeRewriter.defaultRewrite(node, context);
        }

        private static boolean isNoOp(String unit, Type type)
        {
            return switch (type) {
                case DateType _ -> unit.equals("day");
                case TimestampType timestampType -> isNoOpForPrecision(unit, timestampType.getPrecision());
                case TimestampWithTimeZoneType timestampType -> isNoOpForPrecision(unit, timestampType.getPrecision());
                case TimeType timeType -> isNoOpForPrecision(unit, timeType.getPrecision());
                case TimeWithTimeZoneType timeType -> isNoOpForPrecision(unit, timeType.getPrecision());
                default -> false;
            };
        }

        private static boolean isNoOpForPrecision(String unit, int precision)
        {
            return switch (unit) {
                case "millisecond" -> precision <= 3;
                // for timestamp with time zone, truncation happens in the value's zone; this assumes zone offsets
                // are whole seconds, as java.time does (ZoneOffset has second precision)
                case "second" -> precision == 0;
                default -> false;
            };
        }
    }
}
