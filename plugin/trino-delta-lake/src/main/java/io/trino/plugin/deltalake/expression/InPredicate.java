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

import com.google.common.collect.ImmutableList;

import java.util.List;
import java.util.Objects;

import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

public class InPredicate
        extends SparkExpression
{
    private final SparkExpression value;
    private final List<SparkExpression> valueList;
    private final boolean negated;

    public InPredicate(SparkExpression value, List<SparkExpression> valueList, boolean negated)
    {
        this.value = requireNonNull(value, "value is null");
        this.valueList = ImmutableList.copyOf(requireNonNull(valueList, "valueList is null"));
        checkArgument(!valueList.isEmpty(), "valueList is empty");
        this.negated = negated;
    }

    public SparkExpression getValue()
    {
        return value;
    }

    public List<SparkExpression> getValueList()
    {
        return valueList;
    }

    public boolean isNegated()
    {
        return negated;
    }

    @Override
    <R, C> R accept(SparkExpressionTreeVisitor<R, C> visitor, C context)
    {
        return visitor.visitInPredicate(this, context);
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
        InPredicate that = (InPredicate) o;
        return negated == that.negated &&
                Objects.equals(value, that.value) &&
                Objects.equals(valueList, that.valueList);
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(value, valueList, negated);
    }

    @Override
    public String toString()
    {
        return toStringHelper(this)
                .add("value", value)
                .add("valueList", valueList)
                .add("negated", negated)
                .toString();
    }
}
