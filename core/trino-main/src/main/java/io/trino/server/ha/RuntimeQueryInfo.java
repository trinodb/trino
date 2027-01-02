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
package io.trino.server.ha;

import io.trino.dispatcher.DispatchManager;
import io.trino.execution.QueryInfo;
import io.trino.server.BasicQueryInfo;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static java.util.Objects.requireNonNull;

/**
 * What the table of running queries shows about a query.
 */
public record RuntimeQueryInfo(BasicQueryInfo queryInfo, Optional<Instant> executionStartTime, Optional<Instant> lastHeartbeat)
{
    public RuntimeQueryInfo
    {
        requireNonNull(queryInfo, "queryInfo is null");
        requireNonNull(executionStartTime, "executionStartTime is null");
        requireNonNull(lastHeartbeat, "lastHeartbeat is null");
    }

    public static List<RuntimeQueryInfo> localQueries(DispatchManager dispatchManager, List<BasicQueryInfo> queries)
    {
        return queries.stream()
                .map(query -> dispatchManager.getFullQueryInfo(query.getQueryId()))
                .flatMap(Optional::stream)
                .map(RuntimeQueryInfo::from)
                .collect(toImmutableList());
    }

    private static RuntimeQueryInfo from(QueryInfo queryInfo)
    {
        return new RuntimeQueryInfo(
                new BasicQueryInfo(queryInfo),
                Optional.ofNullable(queryInfo.getQueryStats().getExecutionStartTime()),
                Optional.ofNullable(queryInfo.getQueryStats().getLastHeartbeat()));
    }
}
