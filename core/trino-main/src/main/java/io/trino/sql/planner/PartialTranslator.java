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
import io.trino.Session;
import io.trino.spi.expression.ConnectorExpression;
import io.trino.sql.ir.Bind;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IrVisitor;
import io.trino.sql.ir.Lambda;
import io.trino.sql.ir.Let;
import io.trino.sql.ir.NodeRef;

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
        return extractPartialTranslations(inputExpression, session, false);
    }

    /// As [#extractPartialTranslations(Expression,Session)], also translating expressions over
    /// collated strings when `collatedOperations`, for a connector that applies their collations.
    public static Map<NodeRef<Expression>, ConnectorExpression> extractPartialTranslations(
            Expression inputExpression,
            Session session,
            boolean collatedOperations)
    {
        requireNonNull(inputExpression, "inputExpression is null");
        requireNonNull(session, "session is null");

        Map<NodeRef<Expression>, ConnectorExpression> partialTranslations = new HashMap<>();
        new Visitor(session, collatedOperations, partialTranslations).process(inputExpression, ImmutableSet.of());
        return ImmutableMap.copyOf(partialTranslations);
    }

    private static class Visitor
            extends IrVisitor<Void, Set<Symbol>>
    {
        private final Map<NodeRef<Expression>, ConnectorExpression> translatedSubExpressions;
        private final ConnectorExpressionTranslator.SqlToConnectorExpressionTranslator translator;

        Visitor(Session session, boolean collatedOperations, Map<NodeRef<Expression>, ConnectorExpression> translatedSubExpressions)
        {
            this.translatedSubExpressions = requireNonNull(translatedSubExpressions, "translatedSubExpressions is null");
            this.translator = new ConnectorExpressionTranslator.SqlToConnectorExpressionTranslator(session, collatedOperations);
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
    }
}
