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
import io.trino.SystemSessionPropertiesProvider;
import io.trino.spi.session.PropertyMetadata;

import java.util.List;

import static io.trino.spi.session.PropertyMetadata.booleanProperty;

/// Session properties of the V2 engine, registered only when the cluster enables V2.
public final class V2SessionProperties
        implements SystemSessionPropertiesProvider
{
    public static final String V2_EXECUTION_ENABLED = "v2_execution_enabled";
    public static final String V2_CONTROL_PLANE_ENABLED = "v2_control_plane_enabled";
    public static final String V2_CONTROL_PLANE_STRICT = "v2_control_plane_strict";
    public static final String V2_FAST_PARTIAL_AGGREGATION_BYPASS = "v2_fast_partial_aggregation_bypass";

    private final List<PropertyMetadata<?>> sessionProperties = ImmutableList.of(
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
                    V2_FAST_PARTIAL_AGGREGATION_BYPASS,
                    "Bypass ineffective partial aggregation by building states by column and sampling with a single driver",
                    true,
                    false));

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

    public static boolean isV2FastPartialAggregationBypassEnabled(Session session)
    {
        return session.getSystemProperty(V2_FAST_PARTIAL_AGGREGATION_BYPASS, Boolean.class);
    }

    @Override
    public List<PropertyMetadata<?>> getSessionProperties()
    {
        return sessionProperties;
    }
}
