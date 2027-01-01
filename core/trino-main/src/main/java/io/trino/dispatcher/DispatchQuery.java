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
package io.trino.dispatcher;

import com.google.common.util.concurrent.ListenableFuture;
import io.trino.execution.ManagedQueryExecution;
import io.trino.execution.QueryInfo;
import io.trino.execution.QueryTracker.TrackedQuery;
import io.trino.server.BasicQueryInfo;

public interface DispatchQuery
        extends TrackedQuery, ManagedQueryExecution
{
    void recordHeartbeat();

    ListenableFuture<Void> getDispatchedFuture();

    DispatchInfo getDispatchInfo();

    /**
     * Whether a security barrier hides rows from the user of this query. The info of such a query is only for the server itself,
     * and users get the visible info.
     */
    boolean isRowsHidden();

    BasicQueryInfo getVisibleBasicQueryInfo();

    QueryInfo getVisibleFullQueryInfo();

    void cancel();
}
