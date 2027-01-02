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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableListMultimap;
import com.google.common.collect.ImmutableMap;
import io.airlift.http.client.HttpClient;
import io.airlift.http.client.HttpClientConfig;
import io.airlift.http.client.Request;
import io.airlift.http.client.ResponseHandler;
import io.airlift.http.client.ResponseTooLargeException;
import io.airlift.http.client.testing.TestingHttpClient;
import io.airlift.http.client.testing.TestingResponse;
import io.airlift.http.server.HttpConfig;
import io.airlift.http.server.HttpServerConfig;
import io.airlift.http.server.HttpServerInfo;
import io.airlift.http.server.testing.TestingHttpServer;
import io.airlift.node.NodeInfo;
import io.airlift.testing.TestingTicker;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.trino.execution.TaskId;
import io.trino.execution.TaskInfo;
import io.trino.execution.v2.control.ControlFrames.ExternalPayload;
import io.trino.execution.v2.control.ControlFrames.Frame;
import io.trino.execution.v2.control.ControlMessages.CommandRejected;
import io.trino.execution.v2.control.ControlMessages.CreateTaskCommand;
import io.trino.execution.v2.control.ControlMessages.EndTaskCommand;
import io.trino.execution.v2.control.ControlMessages.Heartbeat;
import io.trino.execution.v2.control.ControlMessages.ReleaseTaskCommand;
import io.trino.execution.v2.control.ControlMessages.TaskFiltersMessage;
import io.trino.execution.v2.control.ControlMessages.TaskInventory;
import io.trino.execution.v2.control.ControlMessages.TaskStatusMessage;
import io.trino.execution.v2.control.ControlMessages.UpdateTaskCommand;
import io.trino.execution.v2.control.ControlMessages.Welcome;
import io.trino.execution.v2.control.WorkerChannel.TaskListener;
import io.trino.node.InternalNode;
import io.trino.node.InternalNodeManager;
import io.trino.node.TestingInternalNodeManager;
import io.trino.server.InternalAuthenticationManager;
import io.trino.server.InternalCommunicationConfig;
import io.trino.server.StartupStatus;
import io.trino.spi.NodeVersion;
import io.trino.spi.TrinoException;
import jakarta.servlet.http.HttpServlet;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.eclipse.jetty.util.ssl.SslContextFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.net.ssl.SSLHandshakeException;
import javax.net.ssl.SSLServerSocket;
import javax.net.ssl.SSLSocket;
import javax.security.auth.x500.X500Principal;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.cert.X509Certificate;
import java.security.spec.ECGenParameterSpec;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicInteger;

import static com.google.common.util.concurrent.Uninterruptibles.awaitUninterruptibly;
import static io.airlift.http.client.HttpStatus.OK;
import static io.airlift.json.JsonCodec.jsonCodec;
import static io.airlift.security.cert.CertificateBuilder.certificateBuilder;
import static io.airlift.security.pem.PemWriter.writeCertificate;
import static io.airlift.security.pem.PemWriter.writePrivateKey;
import static io.airlift.units.DataSize.Unit.BYTE;
import static io.trino.execution.v2.control.ControlFrames.COMMAND_REJECTED;
import static io.trino.execution.v2.control.ControlFrames.FLAG_EXTERNAL;
import static io.trino.execution.v2.control.ControlFrames.WELCOME;
import static io.trino.execution.v2.control.V2ControlResource.GENERATION_HEADER;
import static io.trino.execution.v2.control.WorkerChannels.createSslContextFactory;
import static io.trino.plugin.base.ssl.SslUtils.createSSLContext;
import static io.trino.testing.assertions.Assert.assertEventually;
import static java.io.OutputStream.nullOutputStream;
import static java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor;
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.entry;

class TestWorkerChannels
{
    private static final ControlCodecs CODECS = new ControlCodecs(
            jsonCodec(CreateTaskCommand.class),
            jsonCodec(UpdateTaskCommand.class),
            jsonCodec(EndTaskCommand.class),
            jsonCodec(ReleaseTaskCommand.class),
            jsonCodec(Heartbeat.class),
            jsonCodec(Welcome.class),
            jsonCodec(TaskStatusMessage.class),
            jsonCodec(TaskFiltersMessage.class),
            jsonCodec(CommandRejected.class),
            jsonCodec(TaskInfo.class));

    @Test
    void testControlSessionVerifiesWorkerHostname(@TempDir Path directory)
            throws Exception
    {
        // the worker certificate names only worker.invalid, while the coordinator connects to 127.0.0.1
        Path keyStore = writeKeyStore(directory.resolve("worker.pem"), "worker.invalid");
        try (ExecutorService executor = newVirtualThreadPerTaskExecutor();
                SSLServerSocket server = (SSLServerSocket) createSSLContext(Optional.of(keyStore.toFile()), Optional.empty(), Optional.empty(), Optional.empty())
                        .getServerSocketFactory()
                        .createServerSocket(0, 50, InetAddress.getByName("127.0.0.1"))) {
            executor.execute(() -> acceptHandshakes(server));

            HttpClientConfig config = new HttpClientConfig().setKeyStorePath(keyStore.toString());
            assertThatThrownBy(() -> handshake(createSslContextFactory(config), server.getLocalPort()))
                    .isInstanceOf(SSLHandshakeException.class)
                    .hasMessageContaining("No subject alternative names matching IP address 127.0.0.1 found");

            handshake(createSslContextFactory(config.setVerifyHostname(false)), server.getLocalPort());
        }
    }

    @Test
    void testNodeAtNewAddressGetsNewChannel()
            throws Exception
    {
        NodeInfo nodeInfo = new NodeInfo("test");
        TestingInternalNodeManager nodeManager = new TestingInternalNodeManager(new InternalNode(nodeInfo.getNodeId(), nodeInfo.getInstanceId(), URI.create("http://127.0.0.1:1"), NodeVersion.UNKNOWN, true));
        // nothing listens at the addresses of the worker, so its channels keep trying to connect
        InternalNode worker = new InternalNode("worker", "instance-1", URI.create("http://127.0.0.1:2"), NodeVersion.UNKNOWN, false);
        nodeManager.addNodes(worker);
        WorkerControlService localService = new WorkerControlService(new IdleHost(), CODECS, nodeInfo.getNodeId(), nodeInfo.getInstanceId(), true, new V2ControlPlaneConfig(), new TestingTicker());
        HttpClient sideClient = new TestingHttpClient(_ -> {
            throw new UnsupportedOperationException();
        });
        WorkerChannels channels = createWorkerChannels(nodeManager, nodeInfo, localService, sideClient, new HttpClientConfig(), new V2ControlPlaneConfig());
        channels.start();
        try {
            HttpWorkerChannel original = (HttpWorkerChannel) channels.channel(worker);

            // the node restarts with the same node ID at a new address, as a pod of a stateful set does
            InternalNode moved = new InternalNode("worker", "instance-2", URI.create("http://127.0.0.1:3"), NodeVersion.UNKNOWN, false);
            nodeManager.addNodes(moved);
            nodeManager.removeNode(worker);
            assertEventually(() -> {
                assertThat(channels.remoteChannels().get("worker").nodeUri()).isEqualTo(moved.getInternalUri());
                assertThat(original.cannotBecomeReady()).isTrue();
                assertThat(original.unavailableReason()).hasValue("Control session with node worker is not open: Node moved to http://127.0.0.1:3");
            });
        }
        finally {
            channels.stop();
            localService.stop();
        }
    }

    @Test
    void testLargeMessagesAreFetchedAheadWithinBudgetAndDoNotDelayRejection()
            throws Exception
    {
        TaskId taskId = TaskId.valueOf("query.1.2.0");
        TaskId tooLargeTaskId = TaskId.valueOf("query.1.3.0");
        String tooLarge = tooLargeTaskId + "_third";
        // the client accepts 100 bytes, so the first two fit together, and the third never does
        Map<String, Integer> sizes = ImmutableMap.of("first", 40, "second", 60, tooLarge, 150, "fourth", 30);
        CountDownLatch registered = new CountDownLatch(1);
        CountDownLatch streamBroken = new CountDownLatch(1);
        // the worker names all large messages at once, and sends a rejection that fits a frame behind them
        // the last frame has an unknown type, so the channel breaks the stream once it has read them all
        HttpServlet workerServlet = new HttpServlet()
        {
            @Override
            protected void doPost(HttpServletRequest request, HttpServletResponse response)
                    throws IOException
            {
                Welcome welcome = new Welcome("worker", "instance", Long.parseLong(request.getHeader(GENERATION_HEADER)), true, ImmutableList.of());
                response.getOutputStream().write(new Frame(WELCOME, 0, CODECS.encodeWelcome(welcome)).encode().array());
                response.flushBuffer();
                assertThat(awaitUninterruptibly(registered, 10, SECONDS)).isTrue();
                for (Map.Entry<String, Integer> message : sizes.entrySet()) {
                    response.getOutputStream().write(new Frame(COMMAND_REJECTED, FLAG_EXTERNAL, new ExternalPayload(message.getValue(), message.getKey()).encode()).encode().array());
                }
                response.getOutputStream().write(new Frame(COMMAND_REJECTED, 0, CODECS.encodeCommandRejected(new CommandRejected(taskId, 1, "inline"))).encode().array());
                response.getOutputStream().write(new Frame(255, 0, new byte[0]).encode().array());
                response.flushBuffer();
                try {
                    request.getInputStream().transferTo(nullOutputStream());
                }
                finally {
                    streamBroken.countDown();
                }
            }
        };
        // each message the channel asked for, with the size of all it asked for and did not hand on yet
        Queue<Map.Entry<String, Integer>> requested = new ConcurrentLinkedQueue<>();
        AtomicInteger heldBytes = new AtomicInteger();
        ExecutorService fetches = newVirtualThreadPerTaskExecutor();
        CountDownLatch answerFirst = new CountDownLatch(1);
        HttpClient sideClient = new TestingHttpClient(
                request -> {
                    String payloadId = payloadId(request);
                    if (payloadId.equals("first")) {
                        answerFirst.await();
                    }
                    if (payloadId.equals(tooLarge)) {
                        throw new ResponseTooLargeException("too large");
                    }
                    return new TestingResponse(OK, ImmutableListMultimap.of(), CODECS.encodeCommandRejected(new CommandRejected(taskId, 1, payloadId)));
                },
                fetches)
        {
            @Override
            public <T, E extends Exception> HttpResponseFuture<T> executeAsync(Request request, ResponseHandler<T, E> responseHandler)
            {
                String payloadId = payloadId(request);
                requested.add(entry(payloadId, heldBytes.addAndGet(sizes.get(payloadId))));
                return super.executeAsync(request, responseHandler);
            }
        };

        NodeInfo nodeInfo = new NodeInfo("test");
        // the channel looks for a broken stream on this interval, so it opens no second one during the test
        V2ControlPlaneConfig config = new V2ControlPlaneConfig().setHeartbeatInterval(new Duration(5, MINUTES));
        WorkerControlService localService = new WorkerControlService(new IdleHost(), CODECS, nodeInfo.getNodeId(), nodeInfo.getInstanceId(), true, config, new TestingTicker());
        HttpServerConfig serverConfig = new HttpServerConfig().setHttpEnabled(true);
        HttpServerInfo serverInfo = new HttpServerInfo(serverConfig, Optional.of(new HttpConfig().setHttpPort(0)), Optional.empty(), nodeInfo);
        TestingHttpServer server = new TestingHttpServer("worker", serverInfo, nodeInfo, serverConfig, workerServlet);
        InternalNode worker = new InternalNode("worker", "instance", serverInfo.getHttpUri(), NodeVersion.UNKNOWN, false);
        TestingInternalNodeManager nodeManager = new TestingInternalNodeManager(new InternalNode(nodeInfo.getNodeId(), nodeInfo.getInstanceId(), URI.create("http://127.0.0.1:1"), NodeVersion.UNKNOWN, true));
        nodeManager.addNodes(worker);
        WorkerChannels channels = createWorkerChannels(nodeManager, nodeInfo, localService, sideClient, new HttpClientConfig().setMaxResponseContentLength(DataSize.of(100, BYTE)), config);
        server.start();
        channels.start();
        try {
            WorkerChannel channel = channels.channel(worker);
            BlockingQueue<String> delivered = new LinkedBlockingQueue<>();
            TaskListener listener = new TaskListener()
            {
                @Override
                public void status(TaskStatusMessage status) {}

                @Override
                public void filters(TaskFiltersMessage filters) {}

                @Override
                public void rejected(CommandRejected rejected)
                {
                    heldBytes.addAndGet(-sizes.getOrDefault(rejected.reason(), 0));
                    delivered.add(rejected.reason());
                }

                @Override
                public void lost(TrinoException cause)
                {
                    heldBytes.addAndGet(-sizes.get(tooLarge));
                    delivered.add(tooLarge);
                }
            };
            channel.register(taskId, listener);
            channel.register(tooLargeTaskId, listener);
            registered.countDown();

            assertThat(delivered.poll(10, SECONDS)).isEqualTo("inline");
            // the channel read all frames, and asked only for the messages that fit together
            assertThat(streamBroken.await(10, SECONDS)).isTrue();
            assertThat(requested).containsExactly(entry("first", 40), entry("second", 100));
            answerFirst.countDown();
            for (String payloadId : sizes.keySet()) {
                assertThat(delivered.poll(10, SECONDS)).isEqualTo(payloadId);
            }
            // the one larger than the limit was fetched alone, and ended only its own task
            assertThat(requested).containsExactly(entry("first", 40), entry("second", 100), entry(tooLarge, 150), entry("fourth", 30));
        }
        finally {
            fetches.shutdownNow();
            channels.stop();
            server.stop();
            localService.stop();
        }
    }

    private static String payloadId(Request request)
    {
        String path = request.getUri().getPath();
        return path.substring(path.lastIndexOf('/') + 1);
    }

    private static WorkerChannels createWorkerChannels(InternalNodeManager nodeManager, NodeInfo nodeInfo, WorkerControlService localService, HttpClient sideClient, HttpClientConfig sideClientConfig, V2ControlPlaneConfig config)
    {
        return new WorkerChannels(
                nodeManager,
                nodeInfo,
                localService,
                CODECS,
                sideClient,
                sideClientConfig,
                new InternalAuthenticationManager("secret", nodeInfo.getNodeId(), new StartupStatus()),
                new InternalCommunicationConfig(),
                config);
    }

    private static Path writeKeyStore(Path path, String hostname)
            throws Exception
    {
        KeyPairGenerator generator = KeyPairGenerator.getInstance("EC");
        generator.initialize(new ECGenParameterSpec("secp256r1"));
        KeyPair keyPair = generator.generateKeyPair();
        LocalDate today = LocalDate.now();
        X509Certificate certificate = certificateBuilder()
                .setKeyPair(keyPair)
                .setSerialNumber(1)
                .setIssuer(new X500Principal("CN=" + hostname))
                .setSubject(new X500Principal("CN=" + hostname))
                .setNotBefore(today.minusDays(1))
                .setNotAfter(today.plusDays(1))
                .addSanDnsName(hostname)
                .buildSelfSigned();
        return Files.writeString(path, writePrivateKey(keyPair.getPrivate()) + writeCertificate(certificate));
    }

    private static void acceptHandshakes(SSLServerSocket server)
    {
        while (!server.isClosed()) {
            try (SSLSocket socket = (SSLSocket) server.accept()) {
                socket.startHandshake();
            }
            catch (IOException _) {
                // a rejected handshake or the closed server
            }
        }
    }

    private static class IdleHost
            implements ControlledTaskHost
    {
        @Override
        public void submit(String owner, QueuedCommand command, TaskEvents events) {}

        @Override
        public List<TaskInventory> inventory(String owner)
        {
            return ImmutableList.of();
        }

        @Override
        public void replay(String owner) {}

        @Override
        public void renewLeases(String owner) {}

        @Override
        public void abandon(String owner, String reason) {}

        @Override
        public Optional<TaskInfo> taskInfo(TaskId taskId, boolean summarize)
        {
            return Optional.empty();
        }
    }

    private static void handshake(SslContextFactory.Client factory, int port)
            throws Exception
    {
        factory.start();
        try (SSLSocket socket = factory.newSslSocket()) {
            socket.connect(new InetSocketAddress("127.0.0.1", port));
            socket.startHandshake();
        }
        finally {
            factory.stop();
        }
    }
}
