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
package io.trino.plugin.redshift;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.filesystem.memory.MemoryFileSystemFactory;
import io.trino.plugin.base.mapping.DefaultIdentifierMapping;
import io.trino.plugin.jdbc.BaseJdbcConfig;
import io.trino.plugin.jdbc.DefaultQueryBuilder;
import io.trino.plugin.jdbc.JdbcClient;
import io.trino.plugin.jdbc.JdbcColumnHandle;
import io.trino.plugin.jdbc.JdbcDynamicFilteringConfig;
import io.trino.plugin.jdbc.JdbcDynamicFilteringSessionProperties;
import io.trino.plugin.jdbc.JdbcNamedRelationHandle;
import io.trino.plugin.jdbc.JdbcSplitManager;
import io.trino.plugin.jdbc.JdbcStatisticsConfig;
import io.trino.plugin.jdbc.JdbcTableHandle;
import io.trino.plugin.jdbc.QueryBuilder;
import io.trino.plugin.jdbc.RemoteTableName;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorSplitManager;
import io.trino.spi.connector.ConnectorSplitSource;
import io.trino.spi.connector.DynamicFilterSnapshot;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.session.PropertyMetadata;
import io.trino.testing.TestingConnectorSession;
import io.trino.testing.TestingTransactionHandle;
import org.junit.jupiter.api.Test;

import java.sql.SQLException;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.atomic.AtomicInteger;

import static com.google.common.util.concurrent.MoreExecutors.newDirectExecutorService;
import static io.trino.plugin.jdbc.JdbcDynamicFilteringSessionProperties.DYNAMIC_FILTERING_ENABLED;
import static io.trino.plugin.jdbc.TestingJdbcTypeHandle.JDBC_BIGINT;
import static io.trino.plugin.jdbc.logging.RemoteQueryModifier.NONE;
import static io.trino.spi.connector.Constraint.alwaysTrue;
import static io.trino.spi.type.BigintType.BIGINT;
import static org.assertj.core.api.Assertions.assertThat;

final class TestRedshiftSplitManager
{
    @Test
    void testUnloadWaitsOnlyForDynamicFilter()
    {
        AtomicInteger openedConnections = new AtomicInteger();
        startUnload(openedConnections, false);
        assertThat(openedConnections).hasValue(1);

        openedConnections.set(0);
        ConnectorSplitSource splitSource = startUnload(openedConnections, true);
        assertThat(openedConnections).hasValue(0);
        splitSource.getNextBatch(100, DynamicFilterSnapshot.EMPTY);
        assertThat(openedConnections).hasValue(1);
    }

    private static ConnectorSplitSource startUnload(AtomicInteger openedConnections, boolean dynamicFilteringEnabled)
    {
        RedshiftConfig config = new RedshiftConfig().setUnloadLocation("s3://bucket/unload");
        QueryBuilder queryBuilder = new DefaultQueryBuilder(NONE);
        JdbcClient jdbcClient = new RedshiftClient(
                new BaseJdbcConfig(),
                config,
                _ -> {
                    openedConnections.incrementAndGet();
                    throw new SQLException("Remote database is not available");
                },
                new JdbcStatisticsConfig(),
                queryBuilder,
                new DefaultIdentifierMapping(),
                NONE);
        ConnectorSplitManager splitManager = new RedshiftSplitManager(
                jdbcClient,
                queryBuilder,
                NONE,
                new JdbcSplitManager(jdbcClient),
                config,
                new MemoryFileSystemFactory(),
                newDirectExecutorService());
        ConnectorSession session = TestingConnectorSession.builder()
                .setPropertyMetadata(ImmutableList.<PropertyMetadata<?>>builder()
                        .addAll(new JdbcDynamicFilteringSessionProperties(new JdbcDynamicFilteringConfig()).getSessionProperties())
                        .addAll(new RedshiftSessionProperties(config).getSessionProperties())
                        .build())
                .setPropertyValues(ImmutableMap.of(DYNAMIC_FILTERING_ENABLED, dynamicFilteringEnabled))
                .build();
        JdbcColumnHandle column = new JdbcColumnHandle("key", JDBC_BIGINT, BIGINT);
        JdbcTableHandle table = new JdbcTableHandle(
                new JdbcNamedRelationHandle(new SchemaTableName("schema", "table"), new RemoteTableName(Optional.empty(), Optional.of("schema"), "table"), Optional.empty()),
                TupleDomain.all(),
                ImmutableList.of(),
                Optional.empty(),
                OptionalLong.empty(),
                Optional.of(ImmutableList.of(column)),
                Optional.of(ImmutableSet.of()),
                0,
                Optional.empty(),
                ImmutableList.of());
        return splitManager.getSplits(TestingTransactionHandle.create(), session, table, ImmutableSet.of(column), alwaysTrue());
    }
}
