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
package io.trino.sql.planner.runtimeconstraint;

import com.google.errorprone.annotations.ThreadSafe;
import io.airlift.stats.CounterStat;
import org.weakref.jmx.Managed;
import org.weakref.jmx.Nested;

/// The groups of runtime constraints the coordinator disabled, across all its queries, by why each was disabled. The hubs
/// of every query count into one instance, once for each group they disable.
@ThreadSafe
public final class RuntimeConstraintStats
{
    private final CounterStat groupsDisabledByMemoryLimit = new CounterStat();
    private final CounterStat groupsDisabledByShortStage = new CounterStat();
    private final CounterStat groupsDisabledByUndeliverableContributions = new CounterStat();
    private final CounterStat groupsDisabledByUnrestrictedUnion = new CounterStat();
    private final CounterStat groupsDisabledByContractViolation = new CounterStat();

    /// Groups whose contributions would take their source past its budget, the query past its limit, or the coordinator
    /// past the limit it shares among all its queries.
    @Managed
    @Nested
    public CounterStat getGroupsDisabledByMemoryLimit()
    {
        return groupsDisabledByMemoryLimit;
    }

    /// Groups whose stage finished with a partition that never contributed.
    @Managed
    @Nested
    public CounterStat getGroupsDisabledByShortStage()
    {
        return groupsDisabledByShortStage;
    }

    /// Groups with a task whose contributions could not be fetched.
    @Managed
    @Nested
    public CounterStat getGroupsDisabledByUndeliverableContributions()
    {
        return groupsDisabledByUndeliverableContributions;
    }

    /// Groups whose union admits every value, as when every partition gave up its filter, so it cannot restrict anything.
    @Managed
    @Nested
    public CounterStat getGroupsDisabledByUnrestrictedUnion()
    {
        return groupsDisabledByUnrestrictedUnion;
    }

    /// Groups whose source was registered with conflicting contracts, or whose partitions do not combine.
    @Managed
    @Nested
    public CounterStat getGroupsDisabledByContractViolation()
    {
        return groupsDisabledByContractViolation;
    }
}
