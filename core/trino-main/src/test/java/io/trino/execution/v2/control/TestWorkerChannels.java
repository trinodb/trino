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
import io.airlift.http.client.HttpClientConfig;
import io.airlift.http.client.testing.TestingHttpClient;
import io.airlift.node.NodeInfo;
import io.airlift.testing.TestingTicker;
import io.trino.execution.TaskId;
import io.trino.execution.TaskInfo;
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
import io.trino.node.InternalNode;
import io.trino.node.TestingInternalNodeManager;
import io.trino.server.InternalAuthenticationManager;
import io.trino.server.InternalCommunicationConfig;
import io.trino.server.StartupStatus;
import io.trino.spi.NodeVersion;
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
import java.util.Optional;
import java.util.concurrent.ExecutorService;

import static io.airlift.json.JsonCodec.jsonCodec;
import static io.airlift.security.cert.CertificateBuilder.certificateBuilder;
import static io.airlift.security.pem.PemWriter.writeCertificate;
import static io.airlift.security.pem.PemWriter.writePrivateKey;
import static io.trino.execution.v2.control.WorkerChannels.createSslContextFactory;
import static io.trino.plugin.base.ssl.SslUtils.createSSLContext;
import static io.trino.testing.assertions.Assert.assertEventually;
import static java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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
        WorkerChannels channels = new WorkerChannels(
                nodeManager,
                nodeInfo,
                localService,
                CODECS,
                new TestingHttpClient(_ -> {
                    throw new UnsupportedOperationException();
                }),
                new HttpClientConfig(),
                new InternalAuthenticationManager("secret", nodeInfo.getNodeId(), new StartupStatus()),
                new InternalCommunicationConfig(),
                new V2ControlPlaneConfig());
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
