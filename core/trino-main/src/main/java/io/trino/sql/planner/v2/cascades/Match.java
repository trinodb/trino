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
package io.trino.sql.planner.v2.cascades;

import com.google.common.collect.ImmutableList;
import io.trino.sql.planner.v2.cascades.operator.LogicalOperator;
import io.trino.sql.planner.v2.cascades.property.GroupProperties;

import java.util.List;

import static com.google.common.collect.Iterables.getOnlyElement;
import static java.util.Objects.requireNonNull;

/**
 * An operator that a rule is applied to.
 *
 * @param properties what is known about the rows that the operator produces
 */
public record Match<T extends LogicalOperator>(T operator, List<InputGroup> inputs, GroupProperties properties)
{
    public Match
    {
        requireNonNull(operator, "operator is null");
        inputs = ImmutableList.copyOf(inputs);
        requireNonNull(properties, "properties is null");
    }

    /**
     * Returns the input of an operator that has only one.
     */
    public InputGroup input()
    {
        return getOnlyElement(inputs);
    }

    public InputGroup input(int index)
    {
        return inputs.get(index);
    }
}
