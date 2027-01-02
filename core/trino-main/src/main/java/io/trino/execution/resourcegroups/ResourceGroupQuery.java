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
package io.trino.execution.resourcegroups;

import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.trino.execution.QueryState;
import io.trino.execution.StateMachine.StateChangeListener;
import io.trino.server.QueryStateInfo;
import io.trino.spi.resourcegroups.ResourceGroupId;

/**
 * What a resource group needs to know about a query. The query can run on another coordinator.
 */
public interface ResourceGroupQuery
{
    void startWaitingForResources();

    void fail(Throwable cause);

    /**
     * Listener is always notified asynchronously using a dedicated notification thread pool so, care should
     * be taken to avoid leaking {@code this} when adding a listener in a constructor. Additionally, it is
     * possible notifications are observed out of order due to the asynchronous execution.
     */
    void addStateChangeListener(StateChangeListener<QueryState> stateChangeListener);

    int getQueryPriority();

    DataSize getTotalMemoryReservation();

    Duration getTotalCpuTime();

    DataSize getPhysicalInputDataSize();

    QueryStateInfo getQueryStateInfo(ResourceGroupId resourceGroupId);
}
