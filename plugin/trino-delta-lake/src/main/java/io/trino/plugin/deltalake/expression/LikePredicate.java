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

import java.util.Objects;
import java.util.Optional;

import static com.google.common.base.MoreObjects.toStringHelper;
import static java.util.Objects.requireNonNull;

public class LikePredicate
        extends SparkExpression
{
    private final SparkExpression value;
    private final SparkExpression pattern;
    private final Optional<StringLiteral> escape;
    private final boolean negated;

    public LikePredicate(SparkExpression value, SparkExpression pattern, Optional<StringLiteral> escape, boolean negated)
    {
        this.value = requireNonNull(value, "value is null");
        this.pattern = requireNonNull(pattern, "pattern is null");
        this.escape = requireNonNull(escape, "escape is null");
        this.negated = negated;
    }

    public SparkExpression getValue()
    {
        return value;
    }

    public SparkExpression getPattern()
    {
        return pattern;
    }

    public Optional<StringLiteral> getEscape()
    {
        return escape;
    }

    public boolean isNegated()
    {
        return negated;
    }

    @Override
    <R, C> R accept(SparkExpressionTreeVisitor<R, C> visitor, C context)
    {
        return visitor.visitLikePredicate(this, context);
    }

    @Override
    public boolean equals(Object o)
    {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        LikePredicate that = (LikePredicate) o;
        return negated == that.negated &&
                Objects.equals(value, that.value) &&
                Objects.equals(pattern, that.pattern) &&
                Objects.equals(escape, that.escape);
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(value, pattern, escape, negated);
    }

    @Override
    public String toString()
    {
        return toStringHelper(this)
                .add("value", value)
                .add("pattern", pattern)
                .add("escape", escape)
                .add("negated", negated)
                .toString();
    }
}
