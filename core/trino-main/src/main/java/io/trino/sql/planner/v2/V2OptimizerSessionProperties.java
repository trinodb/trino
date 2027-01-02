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

import com.google.common.collect.ImmutableList;
import com.google.inject.Inject;
import io.trino.Session;
import io.trino.SystemSessionPropertiesProvider;
import io.trino.spi.session.PropertyMetadata;

import java.util.List;

import static io.trino.spi.session.PropertyMetadata.booleanProperty;

/**
 * Session properties of the V2 optimizer. Only a cluster that enables V2 has them.
 */
public final class V2OptimizerSessionProperties
        implements SystemSessionPropertiesProvider
{
    public static final String V2_OPTIMIZER_ENABLED = "v2_optimizer_enabled";

    private final List<PropertyMetadata<?>> sessionProperties;

    @Inject
    public V2OptimizerSessionProperties(V2OptimizerConfig config)
    {
        sessionProperties = ImmutableList.of(
                booleanProperty(
                        V2_OPTIMIZER_ENABLED,
                        "Plan joins, aggregations and exchanges together with the cost-based V2 optimizer",
                        config.isEnabled(),
                        true));
    }

    /**
     * Returns whether the V2 optimizer plans a query. This is the only property that can be read in a cluster without V2,
     * where the default optimizer plans all queries.
     */
    public static boolean isV2OptimizerEnabled(Session session)
    {
        return session.getSessionPropertyManager().getSystemSessionPropertyMetadata(V2_OPTIMIZER_ENABLED).isPresent() &&
                session.getSystemProperty(V2_OPTIMIZER_ENABLED, Boolean.class);
    }

    @Override
    public List<PropertyMetadata<?>> getSessionProperties()
    {
        return sessionProperties;
    }
}
