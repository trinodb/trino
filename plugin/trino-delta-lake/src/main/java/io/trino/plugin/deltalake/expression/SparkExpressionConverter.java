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
package io.trino.plugin.deltalake.expression;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableSet;

import java.util.Set;

import static io.trino.plugin.deltalake.expression.ArithmeticBinaryExpression.Operator.BITWISE_AND;
import static io.trino.plugin.deltalake.expression.ArithmeticBinaryExpression.Operator.BITWISE_XOR;

public final class SparkExpressionConverter
{
    private SparkExpressionConverter() {}

    public static String toTrinoExpression(SparkExpression expression)
    {
        return new Formatter().process(expression, null);
    }

    public static Set<String> getReferencedColumnNames(SparkExpression expression)
    {
        ImmutableSet.Builder<String> columnNames = ImmutableSet.builder();
        new ColumnReferenceCollector().process(expression, columnNames);
        return columnNames.build();
    }

    private static class Formatter
            extends SparkExpressionTreeVisitor<String, Void>
    {
        @Override
        protected String visitExpression(SparkExpression node, Void context)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        protected String visitComparisonExpression(ComparisonExpression node, Void context)
        {
            return "(%s %s %s)".formatted(process(node.getLeft(), context), node.getOperator().getValue(), process(node.getRight(), context));
        }

        @Override
        protected String visitArithmeticBinary(ArithmeticBinaryExpression node, Void context)
        {
            if (node.getOperator() == BITWISE_AND) {
                return "(bitwise_and(%s, %s))".formatted(process(node.getLeft(), context), process(node.getRight(), context));
            }
            if (node.getOperator() == BITWISE_XOR) {
                return "(bitwise_xor(%s, %s))".formatted(process(node.getLeft(), context), process(node.getRight(), context));
            }
            return "(%s %s %s)".formatted(process(node.getLeft(), context), node.getOperator().getValue(), process(node.getRight(), context));
        }

        @Override
        protected String visitLogicalExpression(LogicalExpression node, Void context)
        {
            return "(%s %s %s)".formatted(process(node.getLeft(), context), node.getOperator().toString(), process(node.getRight(), context));
        }

        @Override
        protected String visitBetweenExpression(BetweenPredicate node, Void context)
        {
            return "(%s %s %s AND %s)".formatted(
                    process(node.getValue(), context),
                    node.getOperator().getValue(),
                    process(node.getMin(), context),
                    process(node.getMax(), context));
        }

        @Override
        protected String visitIdentifier(Identifier node, Void context)
        {
            return '"' + node.getValue().replace("\"", "\"\"") + '"';
        }

        @Override
        protected String visitBooleanLiteral(BooleanLiteral node, Void context)
        {
            return Boolean.toString(node.getValue());
        }

        @Override
        protected String visitLongLiteral(LongLiteral node, Void context)
        {
            return Long.toString(node.getValue());
        }

        @Override
        protected String visitStringLiteral(StringLiteral node, Void context)
        {
            return "'" + node.getValue().replace("'", "''") + "'";
        }

        @Override
        protected String visitNullLiteral(NullLiteral node, Void context)
        {
            return "NULL";
        }
    }

    @VisibleForTesting
    static class ColumnReferenceCollector
            extends SparkExpressionTreeVisitor<Void, ImmutableSet.Builder<String>>
    {
        @Override
        protected Void visitExpression(SparkExpression node, ImmutableSet.Builder<String> columnNames)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        protected Void visitComparisonExpression(ComparisonExpression node, ImmutableSet.Builder<String> columnNames)
        {
            process(node.getLeft(), columnNames);
            process(node.getRight(), columnNames);
            return null;
        }

        @Override
        protected Void visitArithmeticBinary(ArithmeticBinaryExpression node, ImmutableSet.Builder<String> columnNames)
        {
            process(node.getLeft(), columnNames);
            process(node.getRight(), columnNames);
            return null;
        }

        @Override
        protected Void visitLogicalExpression(LogicalExpression node, ImmutableSet.Builder<String> columnNames)
        {
            process(node.getLeft(), columnNames);
            process(node.getRight(), columnNames);
            return null;
        }

        @Override
        protected Void visitBetweenExpression(BetweenPredicate node, ImmutableSet.Builder<String> columnNames)
        {
            process(node.getValue(), columnNames);
            process(node.getMin(), columnNames);
            process(node.getMax(), columnNames);
            return null;
        }

        @Override
        protected Void visitIdentifier(Identifier node, ImmutableSet.Builder<String> columnNames)
        {
            columnNames.add(node.getValue());
            return null;
        }

        @Override
        protected Void visitLiteral(Literal node, ImmutableSet.Builder<String> columnNames)
        {
            return null;
        }
    }
}
