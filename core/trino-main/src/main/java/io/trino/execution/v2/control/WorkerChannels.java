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
package io.trino.execution.v2.control;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.errorprone.annotations.ThreadSafe;
import com.google.inject.Inject;
import io.airlift.http.client.HttpClient;
import io.airlift.http.client.HttpClientConfig;
import io.airlift.log.Logger;
import io.airlift.node.NodeInfo;
import io.airlift.stats.CounterStat;
import io.airlift.units.Duration;
import io.trino.node.AllNodes;
import io.trino.node.InternalNode;
import io.trino.node.InternalNodeManager;
import io.trino.server.InternalAuthenticationManager;
import io.trino.server.InternalCommunicationConfig;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.eclipse.jetty.http2.client.HTTP2Client;
import org.eclipse.jetty.http2.client.transport.HttpClientTransportOverHTTP2;
import org.eclipse.jetty.io.ClientConnector;
import org.eclipse.jetty.util.ssl.SslContextFactory;
import org.weakref.jmx.Managed;
import org.weakref.jmx.Nested;

import java.io.File;
import java.io.IOException;
import java.net.URI;
import java.security.GeneralSecurityException;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.util.concurrent.MoreExecutors.newSequentialExecutor;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.concurrent.Threads.virtualThreadsNamed;
import static io.airlift.http.client.Request.Builder.prepareGet;
import static io.trino.plugin.base.ssl.SslUtils.createSSLContext;
import static java.lang.Math.max;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static java.util.concurrent.Executors.newThreadPerTaskExecutor;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

/**
 * The control sessions of a coordinator, one per worker. A coordinator that never runs a query on
 * the control plane opens none; once the first query asks for a channel, it opens one with every
 * worker, and with every worker that joins later, so that later queries do not wait for one. The
 * stream client is separate from the exchange client, with its own HTTP/2 windows, so a busy
 * exchange cannot starve the control streams.
 */
@ThreadSafe
public final class WorkerChannels
{
    private static final Logger log = Logger.get(WorkerChannels.class);
    private static final int SESSION_RECEIVE_WINDOW = 16 * 1024 * 1024;
    private static final int STREAM_RECEIVE_WINDOW = 8 * 1024 * 1024;

    private final InternalNodeManager nodeManager;
    private final String coordinatorNodeId;
    private final String coordinatorInstanceId;
    private final WorkerControlService localService;
    private final ControlCodecs codecs;
    private final HttpClient sideClient;
    private final long payloadBudgetBytes;
    private final InternalAuthenticationManager authenticationManager;
    private final Duration heartbeatInterval;
    private final Duration sessionRotationInterval;
    private final Duration maxErrorDuration;
    private final Optional<String> remoteUnavailableReason;
    private final Optional<SslContextFactory.Client> sslContextFactory;
    private final long maintenanceMillis;
    private final ExecutorService executor = newThreadPerTaskExecutor(virtualThreadsNamed("v2-control-channel#v%s"));
    private final ScheduledExecutorService maintenance = newSingleThreadScheduledExecutor(daemonThreadsNamed("v2-control-maintenance"));
    // node changes arrive on many threads, and a later change must not be applied before an earlier one
    private final Executor nodeUpdates = newSequentialExecutor(executor);
    private final ConcurrentMap<String, HttpWorkerChannel> remoteChannels = new ConcurrentHashMap<>();
    // the stream generations of every channel, so a channel opened again for a node continues above the streams of the old one
    private final AtomicLong generations = new AtomicLong();
    private final AtomicBoolean inUse = new AtomicBoolean();
    private final CounterStat reconnects = new CounterStat();
    private final CounterStat lostTasks = new CounterStat();

    private volatile LocalWorkerChannel localChannel;
    private volatile org.eclipse.jetty.client.HttpClient streamClient;

    @Inject
    public WorkerChannels(
            InternalNodeManager nodeManager,
            NodeInfo nodeInfo,
            WorkerControlService localService,
            ControlCodecs codecs,
            @ForV2ControlPlane HttpClient sideClient,
            @ForV2ControlPlane HttpClientConfig sideClientConfig,
            InternalAuthenticationManager authenticationManager,
            InternalCommunicationConfig internalCommunicationConfig,
            V2ControlPlaneConfig config)
    {
        this.nodeManager = requireNonNull(nodeManager, "nodeManager is null");
        this.coordinatorNodeId = nodeInfo.getNodeId();
        this.coordinatorInstanceId = nodeInfo.getInstanceId();
        this.localService = requireNonNull(localService, "localService is null");
        this.codecs = requireNonNull(codecs, "codecs is null");
        this.sideClient = requireNonNull(sideClient, "sideClient is null");
        this.payloadBudgetBytes = sideClientConfig.getMaxResponseContentLength().toBytes();
        this.authenticationManager = requireNonNull(authenticationManager, "authenticationManager is null");
        this.heartbeatInterval = config.getHeartbeatInterval();
        this.sessionRotationInterval = config.getSessionRotationInterval();
        this.maxErrorDuration = config.getMaxErrorDuration();
        this.maintenanceMillis = max(10, heartbeatInterval.toMillis() / 2);

        Optional<String> unavailable = Optional.empty();
        Optional<SslContextFactory.Client> ssl = Optional.empty();
        if (!internalCommunicationConfig.isHttp2Enabled()) {
            unavailable = Optional.of("internal-communication.http2.enabled is false, and a control session needs HTTP/2");
        }
        else if (internalCommunicationConfig.isHttpsRequired()) {
            if (internalCommunicationConfig.getKeyStorePath() == null && internalCommunicationConfig.getTrustStorePath() == null) {
                unavailable = Optional.of("Control sessions do not support automatic internal HTTPS yet");
            }
            else {
                ssl = Optional.of(createSslContextFactory(sideClientConfig));
            }
        }
        this.remoteUnavailableReason = unavailable;
        this.sslContextFactory = ssl;
    }

    /**
     * The TLS of the stream client, from the same settings as the side client, so the control
     * stream verifies the worker as the other internal requests do.
     */
    @VisibleForTesting
    static SslContextFactory.Client createSslContextFactory(HttpClientConfig config)
    {
        SslContextFactory.Client factory = new SslContextFactory.Client();
        factory.setEndpointIdentificationAlgorithm(config.isVerifyHostname() ? "HTTPS" : null);
        try {
            factory.setSslContext(createSSLContext(
                    Optional.ofNullable(config.getKeyStorePath()).map(File::new),
                    Optional.ofNullable(config.getKeyStorePassword()),
                    Optional.ofNullable(config.getTrustStorePath()).map(File::new),
                    Optional.ofNullable(config.getTrustStorePassword())));
        }
        catch (GeneralSecurityException | IOException e) {
            throw new IllegalArgumentException("Failed to load the internal key store or trust store", e);
        }
        factory.setIncludeCipherSuites(config.getHttpsIncludedCipherSuites().toArray(new String[0]));
        factory.setExcludeCipherSuites(config.getHttpsExcludedCipherSuites().toArray(new String[0]));
        return factory;
    }

    @PostConstruct
    public void start()
            throws Exception
    {
        localChannel = new LocalWorkerChannel(coordinatorNodeId, coordinatorNodeId, coordinatorInstanceId, localService);
        if (remoteUnavailableReason.isEmpty()) {
            ClientConnector connector = new ClientConnector();
            connector.setSelectors(2);
            sslContextFactory.ifPresent(connector::setSslContextFactory);
            HTTP2Client http2Client = new HTTP2Client(connector);
            http2Client.setInitialSessionRecvWindow(SESSION_RECEIVE_WINDOW);
            http2Client.setInitialStreamRecvWindow(STREAM_RECEIVE_WINDOW);
            // heartbeats find a dead stream; an idle timeout would only end a quiet one
            http2Client.setStreamIdleTimeout(0);
            http2Client.setIdleTimeout(0);
            org.eclipse.jetty.client.HttpClient client = new org.eclipse.jetty.client.HttpClient(new HttpClientTransportOverHTTP2(http2Client));
            client.setName("v2-control");
            client.setUserAgentField(null);
            client.setFollowRedirects(false);
            client.setIdleTimeout(0);
            client.setConnectTimeout(maxErrorDuration.toMillis());
            client.getContentDecoderFactories().clear();
            client.start();
            streamClient = client;
        }
        nodeManager.addNodeChangeListener(allNodes -> {
            if (inUse.get()) {
                updateNodes(allNodes);
            }
        });
        maintenance.scheduleWithFixedDelay(this::maintain, 0, maintenanceMillis, MILLISECONDS);
    }

    @PreDestroy
    public void stop()
            throws Exception
    {
        maintenance.shutdownNow();
        remoteChannels.values().forEach(channel -> channel.close("Coordinator is shutting down"));
        org.eclipse.jetty.client.HttpClient client = streamClient;
        if (client != null) {
            client.stop();
        }
        executor.shutdownNow();
    }

    /**
     * The channel to a node, opening it when it is new. The first call opens the sessions with
     * every worker.
     */
    public WorkerChannel channel(InternalNode node)
    {
        if (!inUse.get() && inUse.compareAndSet(false, true)) {
            updateNodes(nodeManager.getAllNodes());
        }
        if (node.getNodeIdentifier().equals(coordinatorNodeId)) {
            return requireNonNull(localChannel, "not started");
        }
        if (remoteUnavailableReason.isPresent()) {
            return new UnavailableChannel(node.getNodeIdentifier(), remoteUnavailableReason.get());
        }
        return remoteChannels.computeIfAbsent(node.getNodeIdentifier(), _ -> openChannel(node));
    }

    private HttpWorkerChannel openChannel(InternalNode node)
    {
        HttpWorkerChannel channel = new HttpWorkerChannel(
                node.getNodeIdentifier(),
                node.getInternalUri(),
                coordinatorNodeId,
                coordinatorInstanceId,
                streamClient,
                sideClient,
                payloadBudgetBytes,
                this::authenticationHeaders,
                codecs,
                executor,
                generations::incrementAndGet,
                heartbeatInterval,
                sessionRotationInterval,
                maxErrorDuration,
                reconnects,
                lostTasks);
        channel.maintain();
        return channel;
    }

    /**
     * Waits up to the timeout for the channels of the nodes to become ready, as when the coordinator
     * just started. Returns at once when a channel can never become ready.
     */
    public boolean awaitReady(Collection<InternalNode> nodes, Duration timeout)
    {
        long deadline = System.nanoTime() + timeout.roundTo(NANOSECONDS);
        while (true) {
            List<WorkerChannel> nodeChannels = nodes.stream()
                    .map(this::channel)
                    .collect(toImmutableList());
            if (nodeChannels.stream().allMatch(WorkerChannel::isReady)) {
                return true;
            }
            if (System.nanoTime() - deadline > 0 || nodeChannels.stream().anyMatch(WorkerChannel::cannotBecomeReady)) {
                return false;
            }
            try {
                Thread.sleep(10);
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
        }
    }

    @VisibleForTesting
    public Map<String, HttpWorkerChannel> remoteChannels()
    {
        return ImmutableMap.copyOf(remoteChannels);
    }

    @Managed
    public long getReadySessions()
    {
        return remoteChannels.values().stream()
                .filter(HttpWorkerChannel::isReady)
                .count();
    }

    @Managed
    public long getSessions()
    {
        return remoteChannels.size();
    }

    @Managed
    @Nested
    public CounterStat getReconnects()
    {
        return reconnects;
    }

    @Managed
    @Nested
    public CounterStat getLostTasks()
    {
        return lostTasks;
    }

    private Map<String, String> authenticationHeaders()
    {
        // the internal authentication filter adds its token to a request
        return authenticationManager.filterRequest(prepareGet().setUri(URI.create("http://localhost/")).build())
                .getHeaders()
                .entries()
                .stream()
                .collect(toImmutableMap(entry -> entry.getKey().toString(), Map.Entry::getValue, (first, _) -> first));
    }

    private void updateNodes(AllNodes allNodes)
    {
        if (remoteUnavailableReason.isPresent()) {
            return;
        }
        nodeUpdates.execute(() -> {
            for (InternalNode node : allNodes.activeNodes()) {
                if (node.getNodeIdentifier().equals(coordinatorNodeId)) {
                    continue;
                }
                HttpWorkerChannel existing = remoteChannels.get(node.getNodeIdentifier());
                if (existing == null) {
                    remoteChannels.computeIfAbsent(node.getNodeIdentifier(), _ -> openChannel(node));
                }
                else if (!existing.nodeUri().equals(node.getInternalUri())) {
                    // a node that restarts with the same node ID at a new address, as a pod of a stateful set does
                    remoteChannels.put(node.getNodeIdentifier(), openChannel(node));
                    existing.close("Node moved to " + node.getInternalUri());
                }
            }
            Set<String> knownNodes = Stream.of(allNodes.activeNodes(), allNodes.inactiveNodes(), allNodes.drainingNodes(), allNodes.drainedNodes(), allNodes.shuttingDownNodes())
                    .flatMap(Set::stream)
                    .map(InternalNode::getNodeIdentifier)
                    .collect(toImmutableSet());
            for (String nodeId : ImmutableSet.copyOf(remoteChannels.keySet())) {
                if (!knownNodes.contains(nodeId)) {
                    HttpWorkerChannel channel = remoteChannels.remove(nodeId);
                    if (channel != null) {
                        channel.close("Node left the cluster");
                    }
                }
            }
        });
    }

    private void maintain()
    {
        LocalWorkerChannel local = localChannel;
        if (local != null) {
            try {
                // the task manager fails a task nobody looked at for a while, so the local tasks need heartbeats too
                local.heartbeat();
            }
            catch (RuntimeException e) {
                log.error(e, "Failed to renew the leases of the local tasks");
            }
        }
        for (HttpWorkerChannel channel : remoteChannels.values()) {
            try {
                channel.maintain();
            }
            catch (RuntimeException e) {
                log.error(e, "Failed to maintain the control session with node %s", channel.nodeId());
            }
        }
    }
}
