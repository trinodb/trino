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
package io.trino.execution;

import com.google.common.collect.ImmutableMap;
import io.opentelemetry.api.trace.Span;
import io.trino.Session;
import io.trino.spi.connector.ConnectorTableCredentials;
import io.trino.sql.planner.PlanFragment;
import io.trino.sql.planner.plan.PlanNodeId;

import java.util.Map;

import static com.google.common.base.MoreObjects.toStringHelper;
import static java.util.Objects.requireNonNull;

/**
 * What a worker needs to create the execution of a task. Only the first update of a task carries it.
 */
public record TaskInitialization(
        Session session,
        Span stageSpan,
        PlanFragment fragment,
        Map<PlanNodeId, ConnectorTableCredentials> tableCredentials)
{
    public TaskInitialization
    {
        requireNonNull(session, "session is null");
        requireNonNull(stageSpan, "stageSpan is null");
        requireNonNull(fragment, "fragment is null");
        tableCredentials = ImmutableMap.copyOf(tableCredentials);
    }

    @Override
    public String toString()
    {
        // leaves out the table credentials, so they are not leaked
        return toStringHelper(this)
                .add("session", session)
                .add("fragment", fragment)
                .toString();
    }
}
