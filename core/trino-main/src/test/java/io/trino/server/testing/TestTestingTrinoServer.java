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
package io.trino.server.testing;

import com.google.common.io.Resources;
import com.google.inject.Key;
import io.airlift.http.client.HttpClientConfig;
import io.airlift.http.server.HttpConfig;
import io.airlift.http.server.HttpsConfig;
import io.trino.connector.CatalogStoreManager;
import io.trino.connector.ConnectorServicesProvider;
import io.trino.connector.CoordinatorDynamicCatalogManager;
import io.trino.connector.FileCatalogStore;
import io.trino.connector.InMemoryCatalogStore;
import io.trino.connector.StaticCatalogManager;
import io.trino.connector.WorkerDynamicCatalogManager;
import io.trino.execution.QueryManagerConfig;
import io.trino.execution.TaskManagerConfig;
import io.trino.metadata.CatalogManager;
import io.trino.operator.DirectExchangeClientConfig;
import io.trino.operator.ForExchange;
import io.trino.spi.catalog.CatalogStore;
import org.junit.jupiter.api.Test;

import java.io.IOException;

import static io.trino.connector.CatalogManagerConfig.CatalogMangerKind.STATIC;
import static org.assertj.core.api.Assertions.assertThat;

final class TestTestingTrinoServer
{
    @Test
    void testDefaultCatalogManagementForCoordinator()
            throws IOException
    {
        try (TestingTrinoServer server = TestingTrinoServer.builder().build()) {
            assertThat(server.getInstance(Key.get(CatalogManager.class)))
                    .isInstanceOf(CoordinatorDynamicCatalogManager.class);
            assertThat(server.getInstance(Key.get(CatalogStore.class)))
                    .isInstanceOf(CatalogStoreManager.class)
                    .extracting(catalogStore -> ((CatalogStoreManager) catalogStore).getCatalogStore())
                    .isInstanceOf(InMemoryCatalogStore.class);
        }
    }

    @Test
    void testDefaultCatalogManagementForWorker()
            throws IOException
    {
        try (TestingTrinoServer server = TestingTrinoServer.builder().setCoordinator(false).build()) {
            assertThat(server.getInstance(Key.get(ConnectorServicesProvider.class)))
                    .isInstanceOf(WorkerDynamicCatalogManager.class);
        }
    }

    @Test
    void testSetCatalogManagementToStatic()
            throws IOException
    {
        try (TestingTrinoServer server = TestingTrinoServer.builder()
                .setCatalogMangerKind(STATIC)
                .build()) {
            assertThat(server.getInstance(Key.get(CatalogManager.class)))
                    .isInstanceOf(StaticCatalogManager.class);
        }
    }

    @Test
    void testDefaultCatalogStore()
            throws IOException
    {
        try (TestingTrinoServer server = TestingTrinoServer.builder().build()) {
            assertThat(server.getInstance(Key.get(CatalogStore.class)))
                    .isInstanceOf(CatalogStoreManager.class)
                    .extracting(catalogStore -> ((CatalogStoreManager) catalogStore).getCatalogStore())
                    .isInstanceOf(InMemoryCatalogStore.class);
        }
    }

    @Test
    void testExplicitCatalogStore()
            throws IOException
    {
        try (TestingTrinoServer server = TestingTrinoServer.builder()
                .addProperty("catalog.store", "file")
                .build()) {
            assertThat(server.getInstance(Key.get(CatalogStore.class)))
                    .isInstanceOf(CatalogStoreManager.class)
                    .extracting(catalogStore -> ((CatalogStoreManager) catalogStore).getCatalogStore())
                    .isInstanceOf(FileCatalogStore.class);
        }
    }

    @Test
    void testHttpThreadPoolDefaultsAndOverrides()
            throws IOException
    {
        try (TestingTrinoServer server = TestingTrinoServer.builder().build()) {
            HttpConfig httpConfig = server.getInstance(Key.get(HttpConfig.class));
            assertThat(httpConfig.getHttpAcceptorThreads()).isEqualTo(1);
            assertThat(httpConfig.getHttpSelectorThreads()).isEqualTo(1);

            HttpClientConfig exchangeClientConfig = server.getInstance(Key.get(HttpClientConfig.class, ForExchange.class));
            assertThat(exchangeClientConfig.getMinThreads()).isEqualTo(1);
            assertThat(exchangeClientConfig.getMaxThreads()).isEqualTo(16);
            assertThat(exchangeClientConfig.getSelectorCount()).isEqualTo(1);
        }

        try (TestingTrinoServer server = TestingTrinoServer.builder()
                .addProperty("http-server.http.selector-threads", "2")
                .addProperty("exchange.http-client.min-threads", "20")
                .build()) {
            HttpConfig httpConfig = server.getInstance(Key.get(HttpConfig.class));
            assertThat(httpConfig.getHttpSelectorThreads()).isEqualTo(2);

            HttpClientConfig exchangeClientConfig = server.getInstance(Key.get(HttpClientConfig.class, ForExchange.class));
            assertThat(exchangeClientConfig.getMinThreads()).isEqualTo(20);
            assertThat(exchangeClientConfig.getMaxThreads()).isGreaterThanOrEqualTo(20);
        }
    }

    @Test
    void testHttpsOnlyServer()
            throws IOException
    {
        try (TestingTrinoServer server = TestingTrinoServer.builder()
                .addProperty("http-server.http.enabled", "false")
                .addProperty("http-server.https.enabled", "true")
                .addProperty("http-server.https.keystore.path", Resources.getResource("cert/localhost.pem").getPath())
                .addProperty("http-server.https.keystore.key", "")
                .addProperty("internal-communication.https.required", "true")
                .build()) {
            HttpsConfig httpsConfig = server.getInstance(Key.get(HttpsConfig.class));
            assertThat(httpsConfig.getHttpsAcceptorThreads()).isEqualTo(1);
            assertThat(httpsConfig.getHttpsSelectorThreads()).isEqualTo(1);
        }
    }

    @Test
    void testDnsDiscovery()
            throws IOException
    {
        try (TestingTrinoServer server = TestingTrinoServer.builder()
                .setCoordinator(false)
                .addProperty("discovery.type", "dns")
                .build()) {
            assertThat(server.isCoordinator()).isFalse();
        }
    }

    @Test
    void testCoordinatorTaskAndExchangeThreadPoolDefaultsAndOverrides()
            throws IOException
    {
        try (TestingTrinoServer server = TestingTrinoServer.builder().build()) {
            QueryManagerConfig queryManagerConfig = server.getInstance(Key.get(QueryManagerConfig.class));
            assertThat(queryManagerConfig.getQueryManagerExecutorPoolSize()).isEqualTo(2);
            assertThat(queryManagerConfig.getQueryExecutorPoolSize()).isEqualTo(64);
            assertThat(queryManagerConfig.getMaxStateMachineCallbackThreads()).isEqualTo(2);
            assertThat(queryManagerConfig.getMaxSplitManagerCallbackThreads()).isEqualTo(4);
            assertThat(queryManagerConfig.getRemoteTaskMaxCallbackThreads()).isEqualTo(8);
            assertThat(queryManagerConfig.getDispatcherQueryPoolSize()).isEqualTo(16);

            TaskManagerConfig taskManagerConfig = server.getInstance(Key.get(TaskManagerConfig.class));
            assertThat(taskManagerConfig.getHttpResponseThreads()).isEqualTo(8);
            assertThat(taskManagerConfig.getHttpTimeoutThreads()).isEqualTo(1);
            assertThat(taskManagerConfig.getTaskNotificationThreads()).isEqualTo(2);
            assertThat(taskManagerConfig.getTaskYieldThreads()).isEqualTo(1);
            assertThat(taskManagerConfig.getDriverTimeoutThreads()).isEqualTo(1);

            DirectExchangeClientConfig exchangeConfig = server.getInstance(Key.get(DirectExchangeClientConfig.class));
            assertThat(exchangeConfig.getPageBufferClientMaxCallbackThreads()).isEqualTo(4);
        }

        try (TestingTrinoServer server = TestingTrinoServer.builder()
                .addProperty("query.manager-executor-pool-size", "4")
                .addProperty("task.task-notification-threads", "6")
                .addProperty("exchange.page-buffer-client.max-callback-threads", "8")
                .build()) {
            assertThat(server.getInstance(Key.get(QueryManagerConfig.class)).getQueryManagerExecutorPoolSize()).isEqualTo(4);
            assertThat(server.getInstance(Key.get(TaskManagerConfig.class)).getTaskNotificationThreads()).isEqualTo(6);
            assertThat(server.getInstance(Key.get(DirectExchangeClientConfig.class)).getPageBufferClientMaxCallbackThreads()).isEqualTo(8);
        }
    }
}
