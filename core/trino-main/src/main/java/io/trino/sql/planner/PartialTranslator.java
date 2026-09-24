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
package io.trino.sql.planner;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Sets;
import io.trino.Session;
import io.trino.spi.expression.ConnectorExpression;
import io.trino.sql.ir.Bind;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.FieldReference;
import io.trino.sql.ir.IrVisitor;
import io.trino.sql.ir.Lambda;
import io.trino.sql.ir.Let;
import io.trino.sql.ir.NodeRef;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.SensitiveExpression;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static java.util.Objects.requireNonNull;

public final class PartialTranslator
{
    private PartialTranslator() {}

    /**
     * Produces {@link ConnectorExpression} translations for disjoint components in the input expression in a
     * top-down manner. i.e. if an expression node is translatable, we do not consider its children.
     */
    public static Map<NodeRef<Expression>, ConnectorExpression> extractPartialTranslations(
            Expression inputExpression,
            Session session)
    {
        requireNonNull(inputExpression, "inputExpression is null");
        requireNonNull(session, "session is null");

        Map<NodeRef<Expression>, ConnectorExpression> partialTranslations = new HashMap<>();
        new Visitor(session, partialTranslations).process(inputExpression, ImmutableSet.of());
        return ImmutableMap.copyOf(partialTranslations);
    }

    private static class Visitor
            extends IrVisitor<Void, Set<Symbol>>
    {
        private final Map<NodeRef<Expression>, ConnectorExpression> translatedSubExpressions;
        private final ConnectorExpressionTranslator.SqlToConnectorExpressionTranslator translator;

        Visitor(Session session, Map<NodeRef<Expression>, ConnectorExpression> translatedSubExpressions)
        {
            this.translatedSubExpressions = requireNonNull(translatedSubExpressions, "translatedSubExpressions is null");
            this.translator = new ConnectorExpressionTranslator.SqlToConnectorExpressionTranslator(session);
        }

        @Override
        public Void visitExpression(Expression node, Set<Symbol> boundSymbols)
        {
            Optional<ConnectorExpression> result = Optional.empty();
            if (boundSymbols.isEmpty() || SymbolsExtractor.extractUnique(node).stream().noneMatch(boundSymbols::contains)) {
                result = translator.process(node);
            }

            if (result.isPresent()) {
                translatedSubExpressions.put(NodeRef.of(node), result.get());
            }
            else if (node instanceof Let let) {
                process(let.value(), boundSymbols);
                // Body expressions can be pushed only when they do not depend on local bindings.
                process(let.body(), ImmutableSet.<Symbol>builder().addAll(boundSymbols).add(let.name()).build());
            }
            else {
                node.children().forEach(child -> process(child, boundSymbols));
            }

            return null;
        }

        @Override
        public Void visitLambda(Lambda lambda, Set<Symbol> boundSymbols)
        {
            // Do not extract partial translations from lambda bodies. Lambdas are pushed
            // only as part of an enclosing expression that can be translated as a whole.
            return null;
        }

        @Override
        public Void visitBind(Bind bind, Set<Symbol> boundSymbols)
        {
            // Bind is a function-typed expression used to model lambda captures,
            // so it follows the same rule as Lambda.
            return null;
        }

        @Override
        protected Void visitSensitiveExpression(SensitiveExpression node, Set<Symbol> boundSymbols)
        {
            // A connector projection would expose the expression, so translate only the columns and row fields it reads.
            // The connector has to know them, because it drops the columns that no projection needs.
            translateInputs(node.expression(), Sets.difference(SymbolsExtractor.extractUnique(node), boundSymbols));
            return null;
        }

        private void translateInputs(Expression node, Set<Symbol> inputs)
        {
            if (isInput(node, inputs)) {
                translatedSubExpressions.put(NodeRef.of(node), translator.process(node).orElseThrow());
            }
            else {
                node.children().forEach(child -> translateInputs(child, inputs));
            }
        }

        private static boolean isInput(Expression node, Set<Symbol> inputs)
        {
            return switch (node) {
                case Reference reference -> inputs.contains(Symbol.from(reference));
                case FieldReference fieldReference -> isInput(fieldReference.base(), inputs);
                default -> false;
            };
        }
    }
}
