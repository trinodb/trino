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
import com.google.common.collect.ImmutableMap;
import com.google.inject.Inject;
import io.airlift.units.Duration;
import io.trino.Session;
import io.trino.SystemSessionPropertiesProvider;
import io.trino.spi.TrinoException;
import io.trino.spi.session.PropertyMetadata;

import java.util.List;
import java.util.Map;

import static io.trino.plugin.base.session.PropertyMetadataUtil.durationProperty;
import static io.trino.spi.StandardErrorCode.INVALID_SESSION_PROPERTY;
import static io.trino.spi.session.PropertyMetadata.booleanProperty;
import static java.lang.String.format;

/**
 * Session properties of the V2 optimizer. Only a cluster that enables V2 has them.
 */
public final class V2OptimizerSessionProperties
        implements SystemSessionPropertiesProvider
{
    public static final String V2_OPTIMIZER_ENABLED = "v2_optimizer_enabled";
    public static final String V2_OPTIMIZER_TIMEOUT = "v2_optimizer_timeout";
    public static final String REMOVE_DERIVED_GROUPING_KEYS = "remove_derived_grouping_keys";
    public static final String LIMIT_AGGREGATION_INPUT = "limit_aggregation_input";
    public static final String CORRELATED_AGGREGATION_WINDOWS_ENABLED = "correlated_aggregation_windows_enabled";
    public static final String TOPN_LATE_MATERIALIZATION_ENABLED = "topn_late_materialization_enabled";
    public static final String V2_OPTIMIZER_ROW_FILTER_SECURITY_BARRIER_ENABLED = "v2_optimizer_row_filter_security_barrier_enabled";
    public static final String V2_OPTIMIZER_ROWS_HIDDEN = "v2_optimizer_rows_hidden";

    private final List<PropertyMetadata<?>> sessionProperties;

    @Inject
    public V2OptimizerSessionProperties(V2OptimizerConfig config)
    {
        sessionProperties = ImmutableList.of(
                booleanProperty(
                        V2_OPTIMIZER_ENABLED,
                        "Plan joins, aggregations and exchanges together with the cost-based V2 optimizer",
                        config.isEnabled(),
                        true),
                durationProperty(
                        V2_OPTIMIZER_TIMEOUT,
                        "Time after which the V2 optimizer stops searching and uses the best plan found so far",
                        config.getTimeout(),
                        true),
                booleanProperty(
                        REMOVE_DERIVED_GROUPING_KEYS,
                        "Compute grouping keys that are determined by other grouping keys after the aggregation",
                        config.isRemoveDerivedGroupingKeys(),
                        true),
                booleanProperty(
                        LIMIT_AGGREGATION_INPUT,
                        "Skip input rows of an aggregation when a limit on its groups drops their group",
                        config.isLimitAggregationInput(),
                        true),
                booleanProperty(
                        CORRELATED_AGGREGATION_WINDOWS_ENABLED,
                        "Compute a correlated subquery that aggregates the rows of the outer query with a window function, instead of reading the tables again",
                        config.isCorrelatedAggregationWindowsEnabled(),
                        true),
                booleanProperty(
                        TOPN_LATE_MATERIALIZATION_ENABLED,
                        "Find the rows of a TopN query first, then read the remaining columns of only those rows",
                        config.isTopNLateMaterializationEnabled(),
                        true),
                booleanProperty(
                        V2_OPTIMIZER_ROW_FILTER_SECURITY_BARRIER_ENABLED,
                        "Do not evaluate an expression of a query that could fail for rows that the row filters of a table or view hide. Queries of tables with row filters need V2",
                        config.isRowFilterSecurityBarrierEnabled(),
                        value -> {
                            // The user that the row filters apply to must not be able to get around them
                            if (!value && config.isRowFilterSecurityBarrierEnabled()) {
                                throw new TrinoException(INVALID_SESSION_PROPERTY, format("%s cannot be disabled, because it is enabled in the server configuration", V2_OPTIMIZER_ROW_FILTER_SECURITY_BARRIER_ENABLED));
                            }
                        },
                        false),
                booleanProperty(
                        V2_OPTIMIZER_ROWS_HIDDEN,
                        "Tells the workers that row filters hide rows from the user of a query. The coordinator sets this for the tasks of the query",
                        false,
                        true));
    }

    /**
     * Returns whether the V2 optimizer plans a query. This can be read in a cluster without V2, where the default optimizer
     * plans all queries.
     */
    public static boolean isV2OptimizerEnabled(Session session)
    {
        return isEnabled(session, V2_OPTIMIZER_ENABLED);
    }

    /**
     * Returns whether the row filters of tables and views must have a security barrier above them, which only V2 supports. This
     * can be read in a cluster without V2, where row filters have no such barrier.
     */
    public static boolean isRowFilterSecurityBarrierEnabled(Session session)
    {
        return isEnabled(session, V2_OPTIMIZER_ROW_FILTER_SECURITY_BARRIER_ENABLED);
    }

    /**
     * Returns the session for the tasks of a query with a security barrier that hides rows from the user. A worker cannot tell from
     * the fragment of a task whether it reads hidden rows for a barrier in another fragment.
     */
    public static Session withRowsHidden(Session session)
    {
        Map<String, String> systemProperties = ImmutableMap.<String, String>builder()
                .putAll(session.getSystemProperties())
                .put(V2_OPTIMIZER_ROWS_HIDDEN, "true")
                .buildKeepingLast();
        return session.withProperties(systemProperties, session.getCatalogProperties());
    }

    /**
     * Returns whether a security barrier hides rows from the user of the query that a task belongs to.
     */
    public static boolean isRowsHidden(Session taskSession)
    {
        return isEnabled(taskSession, V2_OPTIMIZER_ROWS_HIDDEN);
    }

    private static boolean isEnabled(Session session, String property)
    {
        return session.getSessionPropertyManager().getSystemSessionPropertyMetadata(property).isPresent() &&
                session.getSystemProperty(property, Boolean.class);
    }

    static Duration getV2OptimizerTimeout(Session session)
    {
        return session.getSystemProperty(V2_OPTIMIZER_TIMEOUT, Duration.class);
    }

    public static boolean isRemoveDerivedGroupingKeys(Session session)
    {
        return session.getSystemProperty(REMOVE_DERIVED_GROUPING_KEYS, Boolean.class);
    }

    public static boolean isLimitAggregationInput(Session session)
    {
        return session.getSystemProperty(LIMIT_AGGREGATION_INPUT, Boolean.class);
    }

    public static boolean isCorrelatedAggregationWindowsEnabled(Session session)
    {
        return session.getSystemProperty(CORRELATED_AGGREGATION_WINDOWS_ENABLED, Boolean.class);
    }

    public static boolean isTopNLateMaterializationEnabled(Session session)
    {
        return session.getSystemProperty(TOPN_LATE_MATERIALIZATION_ENABLED, Boolean.class);
    }

    @Override
    public List<PropertyMetadata<?>> getSessionProperties()
    {
        return sessionProperties;
    }
}
