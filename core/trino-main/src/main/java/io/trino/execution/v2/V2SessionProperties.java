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
import com.google.inject.Inject;
import io.airlift.units.DataSize;
import io.trino.Session;
import io.trino.SystemSessionPropertiesProvider;
import io.trino.execution.TaskManagerConfig;
import io.trino.spi.session.PropertyMetadata;

import java.util.List;

import static io.trino.plugin.base.session.PropertyMetadataUtil.dataSizeProperty;
import static io.trino.spi.session.PropertyMetadata.booleanProperty;

/// Session properties of the V2 engine, registered only when the cluster enables V2.
public final class V2SessionProperties
        implements SystemSessionPropertiesProvider
{
    public static final String V2_EXECUTION_ENABLED = "v2_execution_enabled";
    public static final String V2_CONTROL_PLANE_ENABLED = "v2_control_plane_enabled";
    public static final String V2_CONTROL_PLANE_STRICT = "v2_control_plane_strict";
    public static final String V2_ADAPTIVE_JOIN_ENABLED = "v2_adaptive_join_enabled";
    public static final String V2_ADAPTIVE_JOIN_BROADCAST_PROMOTION_MAX_SIZE = "v2_adaptive_join_broadcast_promotion_max_size";
    public static final String V2_RADIX_AGGREGATION_ENABLED = "v2_radix_aggregation_enabled";

    private final List<PropertyMetadata<?>> sessionProperties;

    @Inject
    public V2SessionProperties(TaskManagerConfig taskManagerConfig)
    {
        sessionProperties = ImmutableList.of(
                booleanProperty(
                        V2_EXECUTION_ENABLED,
                        "Use the experimental V2 execution engine for supported tasks",
                        true,
                        false),
                booleanProperty(
                        V2_CONTROL_PLANE_ENABLED,
                        "Schedule supported queries through the V2 control plane, which keeps one control session with each worker",
                        false,
                        false),
                booleanProperty(
                        V2_CONTROL_PLANE_STRICT,
                        "Fail a query that the V2 control plane does not admit, instead of running it on the default scheduler",
                        false,
                        true),
                booleanProperty(
                        V2_ADAPTIVE_JOIN_ENABLED,
                        "Let a join choose between broadcasting and partitioning from the size its build side really has",
                        taskManagerConfig.isV2AdaptiveJoinEnabled(),
                        false),
                dataSizeProperty(
                        V2_ADAPTIVE_JOIN_BROADCAST_PROMOTION_MAX_SIZE,
                        "Maximum build size at which an adaptive join planned as partitioned broadcasts instead, never above join_max_broadcast_table_size",
                        taskManagerConfig.getV2AdaptiveJoinBroadcastPromotionMaxSize(),
                        false),
                booleanProperty(
                        V2_RADIX_AGGREGATION_ENABLED,
                        "Partition the input of a final hash aggregation finely enough that the table of each partition fits in the CPU cache, when the query can spill",
                        false,
                        true));
    }

    public static boolean isV2ExecutionEnabled(Session session)
    {
        return session.getSystemProperty(V2_EXECUTION_ENABLED, Boolean.class);
    }

    public static boolean isV2ControlPlaneEnabled(Session session)
    {
        return session.getSystemProperty(V2_CONTROL_PLANE_ENABLED, Boolean.class);
    }

    public static boolean isV2ControlPlaneStrict(Session session)
    {
        return session.getSystemProperty(V2_CONTROL_PLANE_STRICT, Boolean.class);
    }

    public static boolean isV2AdaptiveJoinEnabled(Session session)
    {
        return session.getSystemProperty(V2_ADAPTIVE_JOIN_ENABLED, Boolean.class);
    }

    public static DataSize getV2AdaptiveJoinBroadcastPromotionMaxSize(Session session)
    {
        return session.getSystemProperty(V2_ADAPTIVE_JOIN_BROADCAST_PROMOTION_MAX_SIZE, DataSize.class);
    }

    public static boolean isV2RadixAggregationEnabled(Session session)
    {
        return session.getSystemProperty(V2_RADIX_AGGREGATION_ENABLED, Boolean.class);
    }

    @Override
    public List<PropertyMetadata<?>> getSessionProperties()
    {
        return sessionProperties;
    }
}
