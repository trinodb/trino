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
package io.trino.sql.planner.v2;

import io.airlift.configuration.Config;
import io.airlift.configuration.ConfigDescription;
import io.airlift.configuration.ConfigHidden;

/**
 * Configures the V2 optimizer. Only a cluster that enables V2 has these properties.
 */
public class V2OptimizerConfig
{
    private boolean enabled;
    private boolean removeDerivedGroupingKeys = true;
    private boolean limitAggregationInput = true;
    private boolean correlatedAggregationWindowsEnabled = true;
    private boolean topNLateMaterializationEnabled = true;

    public boolean isEnabled()
    {
        return enabled;
    }

    @ConfigHidden
    @Config("v2-optimizer.enabled")
    @ConfigDescription("Plan joins, aggregations and exchanges together with the cost-based V2 optimizer")
    public V2OptimizerConfig setEnabled(boolean enabled)
    {
        this.enabled = enabled;
        return this;
    }

    public boolean isRemoveDerivedGroupingKeys()
    {
        return removeDerivedGroupingKeys;
    }

    @ConfigHidden
    @Config("v2-optimizer.remove-derived-grouping-keys")
    @ConfigDescription("Compute grouping keys that are determined by other grouping keys after the aggregation")
    public V2OptimizerConfig setRemoveDerivedGroupingKeys(boolean removeDerivedGroupingKeys)
    {
        this.removeDerivedGroupingKeys = removeDerivedGroupingKeys;
        return this;
    }

    public boolean isLimitAggregationInput()
    {
        return limitAggregationInput;
    }

    @ConfigHidden
    @Config("v2-optimizer.limit-aggregation-input")
    @ConfigDescription("Skip input rows of an aggregation when a limit on its groups drops their group")
    public V2OptimizerConfig setLimitAggregationInput(boolean limitAggregationInput)
    {
        this.limitAggregationInput = limitAggregationInput;
        return this;
    }

    public boolean isCorrelatedAggregationWindowsEnabled()
    {
        return correlatedAggregationWindowsEnabled;
    }

    @ConfigHidden
    @Config("v2-optimizer.correlated-aggregation-windows.enabled")
    @ConfigDescription("Compute a correlated subquery that aggregates the rows of the outer query with a window function, instead of reading the tables again")
    public V2OptimizerConfig setCorrelatedAggregationWindowsEnabled(boolean correlatedAggregationWindowsEnabled)
    {
        this.correlatedAggregationWindowsEnabled = correlatedAggregationWindowsEnabled;
        return this;
    }

    public boolean isTopNLateMaterializationEnabled()
    {
        return topNLateMaterializationEnabled;
    }

    @ConfigHidden
    @Config("v2-optimizer.topn-late-materialization.enabled")
    @ConfigDescription("Find the rows of a TopN query first, then read the remaining columns of only those rows")
    public V2OptimizerConfig setTopNLateMaterializationEnabled(boolean topNLateMaterializationEnabled)
    {
        this.topNLateMaterializationEnabled = topNLateMaterializationEnabled;
        return this;
    }
}
