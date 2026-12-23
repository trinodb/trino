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
package io.trino.operator;

import com.google.common.annotations.VisibleForTesting;
import com.google.inject.Inject;
import com.google.inject.Provider;
import io.airlift.concurrent.ThreadPoolExecutorMBean;
import io.airlift.http.client.HttpClient;
import io.airlift.http.client.HttpClientConfig;
import io.airlift.log.Logger;
import io.airlift.node.NodeInfo;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.opentelemetry.api.trace.Span;
import io.trino.FeaturesConfig;
import io.trino.FeaturesConfig.DataIntegrityVerification;
import io.trino.exchange.ExchangeManagerRegistry;
import io.trino.exchange.ExchangeMetricsCollector;
import io.trino.execution.SqlTaskManager;
import io.trino.execution.TaskFailureListener;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.DirectExchangeClientConfig.ExchangeProtocol;
import io.trino.spi.QueryId;
import io.trino.spi.exchange.ExchangeId;
import jakarta.annotation.PreDestroy;
import org.weakref.jmx.Managed;
import org.weakref.jmx.Nested;

import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadPoolExecutor;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.primitives.Ints.saturatedCast;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.trino.FeaturesConfig.DataIntegrityVerification.NONE;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.Executors.newFixedThreadPool;

public class DirectExchangeClientFactory
        implements DirectExchangeClientSupplier
{
    private static final Logger log = Logger.get(DirectExchangeClientFactory.class);

    private final NodeInfo nodeInfo;
    private final DataIntegrityVerification dataIntegrityVerification;
    private final DataSize maxBufferedBytes;
    private final DataSize deduplicationBufferSize;
    private final int concurrentRequestMultiplier;
    private final Duration maxErrorDuration;
    private final HttpClient httpClient;
    private final DataSize maxResponseSize;
    private final DataSize maxResponseContentLength;
    private final boolean acknowledgePages;
    private final ScheduledExecutorService scheduler;
    private final ThreadPoolExecutorMBean executorMBean;
    private final ExecutorService pageBufferClientCallbackExecutor;
    private final ExchangeManagerRegistry exchangeManagerRegistry;
    private final Optional<ExchangeMetricsCollector> exchangeMetricsCollector;
    private final Optional<Provider<SqlTaskManager>> localTaskManagerProvider;
    private final Optional<ExchangeTransportClient> transportClient;

    @Inject
    public DirectExchangeClientFactory(
            NodeInfo nodeInfo,
            FeaturesConfig featuresConfig,
            DirectExchangeClientConfig config,
            @ForExchange HttpClient httpClient,
            @ForExchange HttpClientConfig httpClientConfig,
            @ForExchange ScheduledExecutorService scheduler,
            ExchangeManagerRegistry exchangeManagerRegistry,
            Optional<ExchangeMetricsCollector> exchangeMetricsCollector,
            Provider<SqlTaskManager> localTaskManagerProvider)
    {
        this(nodeInfo,
                featuresConfig,
                config,
                httpClient,
                httpClientConfig,
                scheduler,
                exchangeManagerRegistry,
                exchangeMetricsCollector,
                Optional.of(requireNonNull(localTaskManagerProvider, "localTaskManagerProvider is null")),
                createTransportClient(config.getProtocol(), httpClient, httpClientConfig, featuresConfig.getExchangeDataIntegrityVerification()));
    }

    @VisibleForTesting
    public DirectExchangeClientFactory(
            NodeInfo nodeInfo,
            FeaturesConfig featuresConfig,
            DirectExchangeClientConfig config,
            @ForExchange HttpClient httpClient,
            @ForExchange HttpClientConfig httpClientConfig,
            @ForExchange ScheduledExecutorService scheduler,
            ExchangeManagerRegistry exchangeManagerRegistry,
            Optional<ExchangeMetricsCollector> exchangeMetricsCollector)
    {
        this(nodeInfo,
                featuresConfig,
                config,
                httpClient,
                httpClientConfig,
                scheduler,
                exchangeManagerRegistry,
                exchangeMetricsCollector,
                Optional.empty(),
                createTransportClient(config.getProtocol(), httpClient, httpClientConfig, featuresConfig.getExchangeDataIntegrityVerification()));
    }

    DirectExchangeClientFactory(
            NodeInfo nodeInfo,
            FeaturesConfig featuresConfig,
            DirectExchangeClientConfig config,
            HttpClient httpClient,
            HttpClientConfig httpClientConfig,
            ScheduledExecutorService scheduler,
            ExchangeManagerRegistry exchangeManagerRegistry,
            Optional<ExchangeMetricsCollector> exchangeMetricsCollector,
            Optional<Provider<SqlTaskManager>> localTaskManagerProvider,
            Optional<ExchangeTransportClient> transportClient)
    {
        this.nodeInfo = requireNonNull(nodeInfo, "nodeInfo is null");
        requireNonNull(featuresConfig, "featuresConfig is null");
        requireNonNull(config, "config is null");
        requireNonNull(httpClientConfig, "httpClientConfig is null");
        this.dataIntegrityVerification = requireNonNull(featuresConfig.getExchangeDataIntegrityVerification(), "dataIntegrityVerification is null");
        this.maxBufferedBytes = requireNonNull(config.getMaxBufferSize(), "maxBufferSize is null");
        this.deduplicationBufferSize = requireNonNull(config.getDeduplicationBufferSize(), "deduplicationBufferSize is null");
        this.concurrentRequestMultiplier = config.getConcurrentRequestMultiplier();
        this.maxErrorDuration = requireNonNull(config.getMaxErrorDuration(), "maxErrorDuration is null");
        this.acknowledgePages = config.isAcknowledgePages();
        this.httpClient = requireNonNull(httpClient, "httpClient is null");

        // Use only 0.75 of the maxResponseSize to leave room for additional bytes from the encoding
        // TODO figure out a better way to compute the size of data that will be transferred over the network
        DataSize maxResponseSize = requireNonNull(config.getMaxResponseSize(), "maxResponseSize is null");
        this.maxResponseContentLength = requireNonNull(httpClientConfig.getMaxResponseContentLength(), "maxResponseContentLength is null");
        long maxResponseSizeBytes = (long) (Math.min(maxResponseContentLength.toBytes(), maxResponseSize.toBytes()) * 0.75);
        this.maxResponseSize = DataSize.ofBytes(maxResponseSizeBytes);

        this.scheduler = requireNonNull(scheduler, "scheduler is null");

        this.pageBufferClientCallbackExecutor = newFixedThreadPool(config.getPageBufferClientMaxCallbackThreads(), daemonThreadsNamed("page-buffer-client-callback-%s"));
        this.executorMBean = new ThreadPoolExecutorMBean((ThreadPoolExecutor) pageBufferClientCallbackExecutor);

        checkArgument(maxBufferedBytes.toBytes() > 0, "maxBufferSize must be at least 1 byte: %s", maxBufferedBytes);
        checkArgument(this.maxResponseSize.toBytes() > 0, "maxResponseSize must be at least 1 byte: %s", this.maxResponseSize);
        checkArgument(concurrentRequestMultiplier > 0, "concurrentRequestMultiplier must be at least 1: %s", concurrentRequestMultiplier);
        this.exchangeManagerRegistry = requireNonNull(exchangeManagerRegistry, "exchangeManagerRegistry is null");
        this.exchangeMetricsCollector = requireNonNull(exchangeMetricsCollector, "exchangeMetricsCollector is null");
        requireNonNull(localTaskManagerProvider, "localTaskManagerProvider is null");
        // Provider breaks the SqlTaskManager -> LocalExecutionPlanner -> DirectExchangeClientSupplier DI cycle.
        if (config.isLocalBypassEnabled()) {
            this.localTaskManagerProvider = localTaskManagerProvider;
        }
        else {
            this.localTaskManagerProvider = Optional.empty();
        }
        this.transportClient = requireNonNull(transportClient, "transportClient is null");
    }

    private static Optional<ExchangeTransportClient> createTransportClient(
            ExchangeProtocol protocol,
            HttpClient httpClient,
            HttpClientConfig httpClientConfig,
            DataIntegrityVerification dataIntegrityVerification)
    {
        return switch (protocol) {
            case PULL -> Optional.empty();
            case STREAM -> {
                // a stream sends and receives at once over one request, which needs HTTP/2
                if (!httpClientConfig.isHttp2Enabled()) {
                    log.warn("Exchange protocol %s requires HTTP/2 for the exchange HTTP client, so exchanges use %s", ExchangeProtocol.STREAM, ExchangeProtocol.PULL);
                    yield Optional.empty();
                }
                // the producer of each stream learns these limits when the stream opens
                yield Optional.of(new JettyExchangeTransportClient(
                        httpClient,
                        dataIntegrityVerification != NONE,
                        httpClientConfig.getIdleTimeout(),
                        httpClientConfig.getRequestTimeout(),
                        saturatedCast(httpClientConfig.getMaxResponseContentLength().toBytes())));
            }
        };
    }

    @PreDestroy
    public void stop()
    {
        pageBufferClientCallbackExecutor.shutdownNow();
        transportClient.ifPresent(ExchangeTransportClient::close);
    }

    @Managed
    @Nested
    public ThreadPoolExecutorMBean getExecutor()
    {
        return executorMBean;
    }

    /**
     * Whether exchange clients stream pages, rather than pull them.
     */
    public boolean isStreamingEnabled()
    {
        return transportClient.isPresent();
    }

    @Override
    public DirectExchangeClient get(
            QueryId queryId,
            ExchangeId exchangeId,
            Span parentSpan,
            LocalMemoryContext memoryContext,
            TaskFailureListener taskFailureListener,
            RetryPolicy retryPolicy)
    {
        return get(queryId, exchangeId, parentSpan, memoryContext, taskFailureListener, retryPolicy, Optional.empty());
    }

    @Override
    public Optional<ExchangeCreditController> createMergeCreditController()
    {
        // pulled pages take no credit
        if (transportClient.isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(ExchangeCreditController.createOrdered(maxBufferedBytes.toBytes()));
    }

    @Override
    public DirectExchangeClient get(
            QueryId queryId,
            ExchangeId exchangeId,
            Span parentSpan,
            LocalMemoryContext memoryContext,
            TaskFailureListener taskFailureListener,
            RetryPolicy retryPolicy,
            Optional<ExchangeCreditController> mergeCreditController)
    {
        requireNonNull(mergeCreditController, "mergeCreditController is null");
        @SuppressWarnings("resource")
        DirectExchangeBuffer buffer = switch (retryPolicy) {
            case TASK -> throw new UnsupportedOperationException();
            case QUERY -> new DeduplicatingDirectExchangeBuffer(
                    scheduler,
                    deduplicationBufferSize,
                    retryPolicy,
                    exchangeManagerRegistry,
                    exchangeMetricsCollector,
                    queryId,
                    parentSpan,
                    exchangeId);
            case NONE -> new StreamingDirectExchangeBuffer(scheduler, maxBufferedBytes);
        };

        Optional<SqlTaskManager> localTaskManager = localTaskManagerProvider.map(Provider::get);

        return new DirectExchangeClient(
                nodeInfo.getExternalAddress(),
                dataIntegrityVerification,
                buffer,
                maxResponseSize,
                maxResponseContentLength,
                concurrentRequestMultiplier,
                maxErrorDuration,
                acknowledgePages,
                httpClient,
                scheduler,
                memoryContext,
                pageBufferClientCallbackExecutor,
                taskFailureListener,
                nodeInfo.getInstanceId(),
                localTaskManager,
                transportClient,
                maxBufferedBytes,
                mergeCreditController.filter(_ -> transportClient.isPresent()));
    }
}
