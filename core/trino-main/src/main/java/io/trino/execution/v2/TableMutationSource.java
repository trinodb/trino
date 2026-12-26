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
package io.trino.execution.v2;

import io.trino.operator.TableMutationOperator.Operation;
import io.trino.spi.Page;
import io.trino.spi.block.BlockBuilder;
import io.trino.sql.planner.plan.PlanNodeId;

import java.util.OptionalLong;

import static io.trino.spi.type.BigintType.BIGINT;
import static java.util.Objects.requireNonNull;

/// Deletes or updates rows through the connector's metadata alone, then emits
/// the number of rows changed, or null when the connector does not know it.
public final class TableMutationSource
        implements Source
{
    public static EndpointFactory<Source> createOperatorFactory(int operatorId, PlanNodeId planNodeId, Operation operation)
    {
        requireNonNull(operation, "operation is null");
        return new EndpointFactory<>(operatorId, planNodeId, TableMutationSource.class.getSimpleName(), context -> new TableMutationSource(context, operation));
    }

    private final ExecutionContext context;
    private final Operation operation;

    private TableMutationSource(ExecutionContext context, Operation operation)
    {
        this.context = requireNonNull(context, "context is null");
        this.operation = operation;
    }

    @Override
    public void produce(OperatorOutput output)
    {
        OptionalLong count = operation.execute();
        BlockBuilder builder = BIGINT.createBlockBuilder(null, 1);
        count.ifPresentOrElse(rows -> BIGINT.writeLong(builder, rows), builder::appendNull);
        context.emitOwned(output, new Page(builder.build()));
    }
}
