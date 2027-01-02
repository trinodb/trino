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
package io.trino.sql.gen;

import com.google.common.collect.ImmutableSet;
import io.trino.spi.type.Type;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.ExpressionRewriter;
import io.trino.sql.ir.ExpressionTreeRewriter;
import io.trino.sql.ir.Lambda;
import io.trino.sql.ir.Let;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;

import static com.google.common.collect.ImmutableList.toImmutableList;

/**
 * Names the input references of an expression by position, so that expressions over different symbols share
 * generated classes. The planner gives every use of a column its own symbol, such as {@code d_year_837}.
 */
public final class CanonicalReferences
{
    private CanonicalReferences() {}

    /**
     * Replaces Reference names with their layout field positions, except names bound by an
     * enclosing lambda or LET, so cache keys depend on field positions, not symbol names.
     */
    public static Expression canonicalizeReferences(Expression expression, Map<Symbol, Integer> layout)
    {
        return ExpressionTreeRewriter.rewriteWith(new ExpressionRewriter<Set<String>>()
        {
            @Override
            public Expression rewriteReference(Reference node, Set<String> boundNames, ExpressionTreeRewriter<Set<String>> treeRewriter)
            {
                if (boundNames.contains(node.name())) {
                    return node;
                }
                Integer field = layout.get(Symbol.from(node));
                if (field != null) {
                    return canonicalSymbol(node.type(), field).toSymbolReference();
                }
                return node;
            }

            @Override
            public Expression rewriteLambda(Lambda node, Set<String> boundNames, ExpressionTreeRewriter<Set<String>> treeRewriter)
            {
                Set<String> nested = ImmutableSet.<String>builder()
                        .addAll(boundNames)
                        .addAll(node.arguments().stream().map(Symbol::name).collect(toImmutableList()))
                        .build();
                return treeRewriter.defaultRewrite(node, nested);
            }

            @Override
            public Expression rewriteLet(Let node, Set<String> boundNames, ExpressionTreeRewriter<Set<String>> treeRewriter)
            {
                Expression value = treeRewriter.rewrite(node.value(), boundNames);
                Set<String> nested = ImmutableSet.<String>builder()
                        .addAll(boundNames)
                        .add(node.name().name())
                        .build();
                Expression body = treeRewriter.rewrite(node.body(), nested);
                if (value == node.value() && body == node.body()) {
                    return node;
                }
                return new Let(node.name(), value, body);
            }
        }, expression, ImmutableSet.of());
    }

    /**
     * Returns the layout of an expression that {@link #canonicalizeReferences} rewrote with the given layout.
     */
    public static Map<Symbol, Integer> canonicalizeLayout(Map<Symbol, Integer> layout)
    {
        Map<Symbol, Integer> canonicalLayout = new HashMap<>(layout.size());
        for (Map.Entry<Symbol, Integer> entry : layout.entrySet()) {
            canonicalLayout.put(canonicalSymbol(entry.getKey().type(), entry.getValue()), entry.getValue());
        }
        return canonicalLayout;
    }

    private static Symbol canonicalSymbol(Type type, int field)
    {
        // The planner never puts a '#' in a symbol, so a name bound by a lambda or LET cannot capture the reference
        return new Symbol(type, "#" + field);
    }
}
