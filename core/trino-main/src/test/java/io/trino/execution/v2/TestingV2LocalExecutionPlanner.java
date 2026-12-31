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

import com.google.common.collect.ImmutableMap;
import io.airlift.configuration.secrets.SecretsResolver;
import io.trino.connector.CatalogServiceProvider;
import io.trino.exchange.ExchangeManagerConfig;
import io.trino.exchange.ExchangeManagerRegistry;
import io.trino.execution.BaseTestSqlTaskManager.MockDirectExchangeClientSupplier;
import io.trino.execution.DynamicFilterConfig;
import io.trino.execution.TableExecuteContextManager;
import io.trino.execution.TaskManagerConfig;
import io.trino.execution.TestingPageSourceProvider;
import io.trino.execution.v2.spill.SpillStorage;
import io.trino.operator.DirectExchangeClientSupplier;
import io.trino.operator.FlatHashStrategyCompiler;
import io.trino.operator.FlatSortCodecCompiler;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.operator.PagesIndex;
import io.trino.operator.aggregation.builder.FusedAggregationCompiler;
import io.trino.server.protocol.spooling.QueryDataEncoders;
import io.trino.server.protocol.spooling.SpoolingEnabledConfig;
import io.trino.spi.NodeVersion;
import io.trino.spi.connector.ConnectorPageSourceProviderFactory;
import io.trino.split.PageSinkManager;
import io.trino.split.PageSourceManager;
import io.trino.sql.gen.JoinFilterFunctionCompiler;
import io.trino.sql.gen.OrderingCompiler;
import io.trino.sql.gen.PageFunctionCompiler;
import io.trino.sql.gen.columnar.ColumnarFilterCompiler;
import io.trino.sql.planner.CompilerConfig;
import io.trino.sql.planner.PartitionFunctionProvider;
import io.trino.type.BlockTypeOperators;

import java.util.Optional;
import java.util.Set;

import static io.airlift.tracing.Tracing.noopTracer;
import static io.opentelemetry.api.OpenTelemetry.noop;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static io.trino.testing.TestingHandles.TEST_TABLE_HANDLE;

public final class TestingV2LocalExecutionPlanner
{
    private TestingV2LocalExecutionPlanner() {}

    public static V2LocalExecutionPlanner createTestingV2Planner()
    {
        return createTestingV2Planner(new TestingPageSourceProvider());
    }

    static V2LocalExecutionPlanner createTestingV2Planner(ConnectorPageSourceProviderFactory provider)
    {
        return createTestingV2Planner(provider, new OrderingCompiler(PLANNER_CONTEXT.getTypeOperators()));
    }

    static V2LocalExecutionPlanner createTestingV2Planner(ConnectorPageSourceProviderFactory provider, OrderingCompiler orderingCompiler)
    {
        return createTestingV2Planner(provider, orderingCompiler, new TaskManagerConfig(), Optional.empty());
    }

    static V2LocalExecutionPlanner createTestingV2Planner(TaskManagerConfig taskManagerConfig)
    {
        return createTestingV2Planner(new TestingPageSourceProvider(), new OrderingCompiler(PLANNER_CONTEXT.getTypeOperators()), taskManagerConfig, Optional.empty());
    }

    static V2LocalExecutionPlanner createTestingV2Planner(ConnectorPageSourceProviderFactory provider, TaskManagerConfig taskManagerConfig, SpillStorage spillStorage)
    {
        return createTestingV2Planner(provider, new OrderingCompiler(PLANNER_CONTEXT.getTypeOperators()), taskManagerConfig, new MockDirectExchangeClientSupplier(), Optional.of(spillStorage));
    }

    static V2LocalExecutionPlanner createTestingV2Planner(
            ConnectorPageSourceProviderFactory provider,
            DirectExchangeClientSupplier exchangeClients,
            TaskManagerConfig taskManagerConfig,
            SpillStorage spillStorage)
    {
        return createTestingV2Planner(provider, new OrderingCompiler(PLANNER_CONTEXT.getTypeOperators()), taskManagerConfig, exchangeClients, Optional.of(spillStorage));
    }

    static V2LocalExecutionPlanner createTestingV2Planner(
            ConnectorPageSourceProviderFactory provider,
            OrderingCompiler orderingCompiler,
            TaskManagerConfig taskManagerConfig,
            Optional<SpillStorage> spillStorage)
    {
        return createTestingV2Planner(provider, orderingCompiler, taskManagerConfig, new MockDirectExchangeClientSupplier(), spillStorage);
    }

    private static V2LocalExecutionPlanner createTestingV2Planner(
            ConnectorPageSourceProviderFactory provider,
            OrderingCompiler orderingCompiler,
            TaskManagerConfig taskManagerConfig,
            DirectExchangeClientSupplier exchangeClients,
            Optional<SpillStorage> spillStorage)
    {
        var hashCompiler = new NullSafeHashCompiler(PLANNER_CONTEXT.getTypeOperators());
        var pageFunctionCompiler = new PageFunctionCompiler(PLANNER_CONTEXT.getFunctionManager(), PLANNER_CONTEXT.getMetadata(), PLANNER_CONTEXT.getTypeManager(), 0);
        var columnarFilterCompiler = new ColumnarFilterCompiler(PLANNER_CONTEXT, 0);
        return new V2LocalExecutionPlanner(
                PLANNER_CONTEXT,
                new PageSourceManager(CatalogServiceProvider.singleton(TEST_TABLE_HANDLE.catalogHandle(), provider)),
                new PageSinkManager(CatalogServiceProvider.fail()),
                new TableExecuteContextManager(),
                new PartitionFunctionProvider(hashCompiler, CatalogServiceProvider.fail()),
                new BlockTypeOperators(PLANNER_CONTEXT.getTypeOperators()),
                taskManagerConfig,
                new FlatHashStrategyCompiler(PLANNER_CONTEXT.getTypeOperators(), hashCompiler),
                new FusedAggregationCompiler(),
                new CompilerConfig(),
                columnarFilterCompiler,
                pageFunctionCompiler,
                new JoinFilterFunctionCompiler(PLANNER_CONTEXT.getFunctionManager(), PLANNER_CONTEXT.getMetadata(), PLANNER_CONTEXT.getTypeManager()),
                exchangeClients,
                new ExchangeManagerRegistry(noop(), noopTracer(), new SecretsResolver(ImmutableMap.of()), new ExchangeManagerConfig()),
                orderingCompiler,
                new FlatSortCodecCompiler(PLANNER_CONTEXT.getTypeOperators()),
                hashCompiler,
                new PagesIndex.TestingFactory(false),
                new DynamicFilterConfig(),
                spillStorage,
                new QueryDataEncoders(new SpoolingEnabledConfig(), Set.of()),
                Optional.empty(),
                NodeVersion.UNKNOWN,
                Optional.empty());
    }
}
