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
package io.trino.sql.ir;

import com.google.common.collect.ImmutableList;
import io.trino.spi.type.Type;
import tools.jackson.databind.annotation.JsonSerialize;

import java.util.List;

import static java.util.Objects.requireNonNull;

/**
 * Marks an access control expression, the policy, whose text must not be exposed through query details. Every rule that
 * handles this node has to keep the following contract:
 * <ul>
 * <li>Evaluation: the node has the same values, nulls and error codes as the wrapped expression. Only error messages differ.
 * <li>Structure: the node is the unit of the policy. A rule may rewrite inside it, inline or push down the inputs it reads,
 * like a field of a row, and derive facts from it. It must not split the node, merge outside terms into it, or move terms
 * out of it. In a conjunction, a term that can fail stays behind the node, since it could fail on a row that the policy
 * removes.
 * <li>Provenance: anything derived from the wrapped expression, like a domain or a constant, is sensitive too. It must be
 * wrapped in a node of its own or withheld. Estimates like row counts are still reported, but without value ranges.
 * </ul>
 */
@JsonSerialize
public record SensitiveExpression(Expression expression)
        implements Expression
{
    public static final String REDACTED = "[REDACTED]";

    public SensitiveExpression
    {
        requireNonNull(expression, "expression is null");
    }

    @Override
    public Type type()
    {
        return expression.type();
    }

    @Override
    public List<? extends Expression> children()
    {
        return ImmutableList.of(expression);
    }

    @Override
    public String toString()
    {
        return REDACTED;
    }
}
