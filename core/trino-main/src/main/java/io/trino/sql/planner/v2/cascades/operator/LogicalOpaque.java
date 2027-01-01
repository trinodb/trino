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
package io.trino.sql.planner.v2.cascades.operator;

import com.google.common.collect.ImmutableSet;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.v2.cascades.property.OrderingSpec;
import io.trino.sql.planner.v2.cascades.property.RowConstraints;
import it.unimi.dsi.fastutil.ints.IntImmutableList;

import java.util.Set;

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

/**
 * A node with one input that the optimizer does not look inside of. A node that a rule or a formula for its cost has to
 * know more about gets an operator of its own instead.
 * <p>
 * It is described only by what it needs from its input and what it keeps of it. That is enough to
 * place exchanges correctly, and to optimize everything above and below the node.
 *
 * @param taskInput the rows that each task that runs the node needs
 * @param inputOrdering the order the node needs its input in
 * @param traits what else is known about the node
 * @param addedConstraints what is known about the symbols the node adds
 */
public record LogicalOpaque(
        PlanNode node,
        TaskInput taskInput,
        OrderingSpec inputOrdering,
        Set<Trait> traits,
        RowConstraints addedConstraints)
        implements LogicalOperator
{
    public sealed interface TaskInput
    {
        /**
         * The node processes each row, or the rows of each task, independently.
         */
        record AnyRows()
                implements TaskInput {}

        /**
         * The node processes groups of rows with equal keys. A task needs all rows of a group, or none.
         */
        record WholeGroups(IntImmutableList keys)
                implements TaskInput
        {
            public WholeGroups
            {
                requireNonNull(keys, "keys is null");
                checkArgument(!keys.isEmpty(), "keys is empty");
            }
        }

        /**
         * The node runs on a single task.
         */
        record AllRows()
                implements TaskInput {}
    }

    public enum Trait
    {
        /**
         * The output has the order of the input.
         */
        KEEPS_ORDER,
        /**
         * The node never repeats an input row.
         */
        KEEPS_UNIQUE_KEYS,
        /**
         * The node never produces more than one row.
         */
        AT_MOST_ONE_ROW,
        /**
         * The node returns a row of nulls when its input is empty.
         */
        NULLS_FOR_EMPTY_INPUT,
        /**
         * A column can have other values than the column of the input with the same symbol.
         */
        CHANGES_COLUMNS,
        /**
         * The node sorts the rows of each partition.
         */
        SORTS_PARTITIONS,
    }

    public LogicalOpaque
    {
        requireNonNull(node, "node is null");
        requireNonNull(taskInput, "taskInput is null");
        requireNonNull(inputOrdering, "inputOrdering is null");
        traits = ImmutableSet.copyOf(traits);
        requireNonNull(addedConstraints, "addedConstraints is null");
    }

    public boolean has(Trait trait)
    {
        return traits.contains(trait);
    }

    @Override
    public String toString()
    {
        return "LogicalOpaque[%s]".formatted(node.getClass().getSimpleName());
    }
}
