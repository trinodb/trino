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
package io.trino.plugin.salesforce;

import io.airlift.stats.CounterStat;
import io.airlift.stats.TimeStat;
import org.weakref.jmx.Managed;
import org.weakref.jmx.Nested;

import java.util.concurrent.atomic.AtomicLong;

import static java.util.concurrent.TimeUnit.MILLISECONDS;

public class SalesforceStats
{
    private final CounterStat requests = new CounterStat();
    private final CounterStat failures = new CounterStat();
    private final CounterStat retries = new CounterStat();
    private final TimeStat requestTime = new TimeStat(MILLISECONDS);
    private final AtomicLong apiUsage = new AtomicLong();
    private final AtomicLong apiLimit = new AtomicLong();

    @Managed
    @Nested
    public CounterStat getRequests()
    {
        return requests;
    }

    @Managed
    @Nested
    public CounterStat getFailures()
    {
        return failures;
    }

    @Managed
    @Nested
    public CounterStat getRetries()
    {
        return retries;
    }

    @Managed
    @Nested
    public TimeStat getRequestTime()
    {
        return requestTime;
    }

    /// API requests used in the current 24 hours, as last reported by Salesforce
    @Managed
    public long getApiUsage()
    {
        return apiUsage.get();
    }

    /// API request allocation of the organization for 24 hours, as last reported by Salesforce
    @Managed
    public long getApiLimit()
    {
        return apiLimit.get();
    }

    void recordApiUsage(long usage, long limit)
    {
        apiUsage.set(usage);
        apiLimit.set(limit);
    }
}
