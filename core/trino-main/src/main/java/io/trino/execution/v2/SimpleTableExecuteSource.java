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

import com.google.common.collect.ImmutableList;
import io.trino.Session;
import io.trino.metadata.Metadata;
import io.trino.metadata.TableExecuteHandle;
import io.trino.spi.PageBuilder;
import io.trino.spi.type.Type;
import io.trino.sql.planner.plan.PlanNodeId;

import java.util.List;
import java.util.Map;

import static io.airlift.slice.Slices.utf8Slice;
import static java.util.Objects.requireNonNull;

/// Runs a table procedure that the connector executes through its metadata alone,
/// such as one that rewrites manifests or expires snapshots, then emits one row
/// for each metric the connector reports, its name and its value.
public final class SimpleTableExecuteSource
        implements Source
{
    public static EndpointFactory<Source> createOperatorFactory(int operatorId, PlanNodeId planNodeId, Metadata metadata, Session session, TableExecuteHandle executeHandle, List<Type> types)
    {
        requireNonNull(metadata, "metadata is null");
        requireNonNull(session, "session is null");
        requireNonNull(executeHandle, "executeHandle is null");
        List<Type> outputTypes = ImmutableList.copyOf(types);
        return new EndpointFactory<>(
                operatorId,
                planNodeId,
                SimpleTableExecuteSource.class.getSimpleName(),
                context -> new SimpleTableExecuteSource(context, metadata, session, executeHandle, outputTypes));
    }

    private final ExecutionContext context;
    private final Metadata metadata;
    private final Session session;
    private final TableExecuteHandle executeHandle;
    private final List<Type> types;

    private SimpleTableExecuteSource(ExecutionContext context, Metadata metadata, Session session, TableExecuteHandle executeHandle, List<Type> types)
    {
        this.context = requireNonNull(context, "context is null");
        this.metadata = metadata;
        this.session = session;
        this.executeHandle = executeHandle;
        this.types = types;
    }

    @Override
    public void produce(OperatorOutput output)
    {
        Map<String, Long> metrics = metadata.executeTableExecute(session, executeHandle);
        if (metrics.isEmpty()) {
            return;
        }
        PageBuilder builder = new PageBuilder(types);
        metrics.forEach((name, value) -> {
            types.get(0).writeSlice(builder.getBlockBuilder(0), utf8Slice(name));
            types.get(1).writeLong(builder.getBlockBuilder(1), value);
            builder.declarePosition();
        });
        context.emitOwned(output, builder.build());
    }
}
