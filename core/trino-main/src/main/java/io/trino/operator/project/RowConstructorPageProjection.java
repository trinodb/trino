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
package io.trino.operator.project;

import io.trino.operator.project.ColumnarScalarFunctionPageProjection.Argument;
import io.trino.spi.block.Block;
import io.trino.spi.block.RowBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.SourcePage;
import io.trino.sql.ir.Expression;

import java.util.List;

import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

public final class RowConstructorPageProjection
        implements PageProjection
{
    private final Expression expression;
    private final InputChannels inputChannels;
    private final List<Argument> arguments;

    public RowConstructorPageProjection(Expression expression, InputChannels inputChannels, List<Argument> arguments)
    {
        this.expression = requireNonNull(expression, "expression is null");
        this.inputChannels = requireNonNull(inputChannels, "inputChannels is null");
        this.arguments = List.copyOf(arguments);

        for (Argument argument : this.arguments) {
            if (argument.isInput()) {
                checkArgument(argument.inputChannel() < inputChannels.size(), "Invalid input channel: %s", argument.inputChannel());
            }
        }
    }

    @Override
    public boolean isDeterministic()
    {
        return true;
    }

    @Override
    public InputChannels getInputChannels()
    {
        return inputChannels;
    }

    @Override
    public Block project(ConnectorSession session, SourcePage page, SelectedPositions selectedPositions)
    {
        // The positions are selected once over the row of the whole page, instead of once per field
        int positionCount = page.getPositionCount();
        Block[] fields = new Block[arguments.size()];
        for (int field = 0; field < fields.length; field++) {
            Argument argument = arguments.get(field);
            if (argument.isInput()) {
                fields[field] = page.getBlock(argument.inputChannel());
            }
            else {
                fields[field] = RunLengthEncodedBlock.create(argument.constant(), positionCount);
            }
        }
        return selectedPositions.select(RowBlock.fromFieldBlocks(positionCount, fields));
    }

    @Override
    public String toString()
    {
        return toStringHelper(this)
                .add("expression", expression)
                .toString();
    }
}
