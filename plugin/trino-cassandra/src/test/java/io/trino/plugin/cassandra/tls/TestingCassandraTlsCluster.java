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
package io.trino.plugin.cassandra.tls;

import com.google.common.collect.ImmutableList;
import com.google.common.io.Resources;
import dev.failsafe.Failsafe;
import dev.failsafe.RetryPolicy;
import io.airlift.log.Logger;
import org.testcontainers.containers.ContainerLaunchException;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.KeyStore;
import java.security.PrivateKey;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.security.spec.PKCS8EncodedKeySpec;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ThreadLocalRandom;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static com.google.common.base.Verify.verify;
import static com.google.common.io.MoreFiles.deleteRecursively;
import static com.google.common.io.RecursiveDeleteOption.ALLOW_INSECURE;
import static com.google.common.io.Resources.getResource;
import static io.airlift.testing.Closeables.closeAll;
import static io.airlift.testing.Closeables.closeAllSuppress;
import static java.lang.String.format;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.testcontainers.utility.MountableFile.forHostPath;

/// A Cassandra cluster with client-to-node TLS, where every node presents its own certificate.
///
/// Every node advertises the address 127.0.0.1 and a native protocol port of its own, published on the same port of the host.
/// The driver therefore reaches the nodes it discovers the same way as in a real cluster: by the IP address and port from the `system.peers_v2` table.
final class TestingCassandraTlsCluster
        implements AutoCloseable
{
    private static final Logger log = Logger.get(TestingCassandraTlsCluster.class);

    private static final String IMAGE = "cassandra:4.0";
    private static final String KEYSTORE_PASSWORD = "cassandra";
    private static final String SEED_ALIAS = "cassandra-tls-1";
    private static final Pattern PRIVATE_KEY = Pattern.compile("-----BEGIN PRIVATE KEY-----(.*?)-----END PRIVATE KEY-----", Pattern.DOTALL);
    // The ephemeral port range starts at 32768 on Linux and at 49152 on macOS
    private static final int MIN_PORT = 20000;
    private static final int MAX_PORT = 32767;
    private static final RetryPolicy<TestingCassandraTlsCluster> START_RETRY_POLICY = RetryPolicy.<TestingCassandraTlsCluster>builder()
            .handle(ContainerLaunchException.class)
            .withMaxAttempts(3)
            .onRetry(event -> log.warn(event.getLastException(), "Cassandra cluster did not start, attempt %s", event.getAttemptCount()))
            .build();

    private final Network network = Network.newNetwork();
    private final List<Path> directories = new ArrayList<>();
    private final List<GenericContainer<?>> nodes;
    private final List<Integer> ports;

    /// @param nodeCertificates the certificate of every node, as names of the PEM files in the `cassandra-tls` test resources
    static TestingCassandraTlsCluster create(List<String> nodeCertificates)
    {
        return create(nodeCertificates, Optional.empty());
    }

    /// @param nodeCertificates the certificate of every node, as names of the PEM files in the `cassandra-tls` test resources
    /// @param trustedClientCertificate the only certificate the nodes accept from a client. When present, the nodes require a client certificate.
    static TestingCassandraTlsCluster create(List<String> nodeCertificates, Optional<String> trustedClientCertificate)
    {
        return Failsafe.with(START_RETRY_POLICY).get(() -> new TestingCassandraTlsCluster(nodeCertificates, trustedClientCertificate));
    }

    private TestingCassandraTlsCluster(List<String> nodeCertificates, Optional<String> trustedClientCertificate)
            throws Exception
    {
        List<GenericContainer<?>> nodes = new ArrayList<>();
        ImmutableList.Builder<Integer> ports = ImmutableList.builder();
        try {
            for (int index = 0; index < nodeCertificates.size(); index++) {
                int port = findMaybeFreePort();
                GenericContainer<?> node = createNode(index, port, nodeCertificates.get(index), trustedClientCertificate);
                nodes.add(node);
                ports.add(port);
                // Nodes are started one by one, as Cassandra does not allow several nodes to join at the same time
                node.start();
            }
            this.nodes = ImmutableList.copyOf(nodes);
            this.ports = ports.build();
            awaitAllNodesUp();
        }
        catch (Throwable e) {
            logNodes(nodes);
            closeAllSuppress(e, resources(nodes));
            throw e;
        }
    }

    private GenericContainer<?> createNode(int index, int port, String certificate, Optional<String> trustedClientCertificate)
            throws Exception
    {
        Path directory = Files.createTempDirectory("cassandra-tls");
        directories.add(directory);
        Path yaml = directory.resolve("cassandra.yaml");
        Files.writeString(yaml, cassandraYaml(port, trustedClientCertificate.isPresent()), UTF_8);
        Path keystore = directory.resolve("keystore.p12");
        writePkcs12Keystore(certificate, keystore);
        // Without client authentication the trust store is not used
        Path truststore = directory.resolve("truststore.p12");
        writePkcs12Truststore(trustedClientCertificate.orElse(certificate), truststore, KEYSTORE_PASSWORD);

        GenericContainer<?> node = new GenericContainer<>(IMAGE)
                .withNetwork(network)
                .withNetworkAliases(index == 0 ? SEED_ALIAS : "cassandra-tls-" + (index + 1))
                .withCopyFileToContainer(forHostPath(yaml), "/etc/cassandra/cassandra.yaml")
                .withCopyFileToContainer(forHostPath(keystore, 0644), "/etc/cassandra/keystore.p12")
                .withCopyFileToContainer(forHostPath(truststore, 0644), "/etc/cassandra/truststore.p12")
                // The entry point of the image fills in the addresses of the node in cassandra.yaml from these
                .withEnv("CASSANDRA_SEEDS", SEED_ALIAS)
                .withEnv("CASSANDRA_RPC_ADDRESS", "0.0.0.0")
                .withEnv("CASSANDRA_BROADCAST_RPC_ADDRESS", "127.0.0.1")
                .withEnv("MAX_HEAP_SIZE", "512M")
                .withEnv("HEAP_NEWSIZE", "128M")
                .withEnv("JVM_EXTRA_OPTS", "-Dcassandra.skip_wait_for_gossip_to_settle=0 -Dcassandra.ring_delay_ms=5000")
                .withExposedPorts(port)
                .waitingFor(Wait.forLogMessage(".*Starting listening for CQL clients.*", 1))
                // The wait for the log message does not end when the node exits, so this also bounds a failed start
                .withStartupTimeout(Duration.ofMinutes(2));
        // The node advertises this port to clients, so it has to be the same on the host
        node.setPortBindings(List.of(port + ":" + port));
        return node;
    }

    private static String cassandraYaml(int port, boolean requireClientAuth)
    {
        return format(
                """
                cluster_name: 'Test Cluster'
                partitioner: org.apache.cassandra.dht.Murmur3Partitioner
                num_tokens: 16
                commitlog_sync: periodic
                commitlog_sync_period_in_ms: 10000
                seed_provider:
                    - class_name: org.apache.cassandra.locator.SimpleSeedProvider
                      parameters:
                          - seeds: "127.0.0.1"
                listen_address: localhost
                rpc_address: localhost
                broadcast_rpc_address: localhost
                native_transport_port: %s
                endpoint_snitch: SimpleSnitch
                hinted_handoff_enabled: false
                auto_snapshot: false
                client_encryption_options:
                    enabled: true
                    optional: false
                    keystore: /etc/cassandra/keystore.p12
                    keystore_password: %s
                    truststore: /etc/cassandra/truststore.p12
                    truststore_password: %s
                    store_type: PKCS12
                    require_client_auth: %s
                """,
                port,
                KEYSTORE_PASSWORD,
                KEYSTORE_PASSWORD,
                requireClientAuth);
    }

    private static void writePkcs12Keystore(String certificate, Path target)
            throws IOException, GeneralSecurityException
    {
        String pem = Resources.toString(getResource("cassandra-tls/" + certificate), UTF_8);
        Matcher privateKey = PRIVATE_KEY.matcher(pem);
        verify(privateKey.find(), "No private key in %s", certificate);
        PrivateKey key = KeyFactory.getInstance("RSA").generatePrivate(new PKCS8EncodedKeySpec(Base64.getMimeDecoder().decode(privateKey.group(1))));
        Certificate[] certificates = CertificateFactory.getInstance("X.509")
                .generateCertificates(new ByteArrayInputStream(pem.substring(pem.indexOf("-----BEGIN CERTIFICATE-----")).getBytes(UTF_8)))
                .toArray(Certificate[]::new);

        KeyStore keystore = KeyStore.getInstance("PKCS12");
        keystore.load(null, null);
        keystore.setKeyEntry("node", key, KEYSTORE_PASSWORD.toCharArray(), certificates);
        try (OutputStream output = Files.newOutputStream(target)) {
            keystore.store(output, KEYSTORE_PASSWORD.toCharArray());
        }
    }

    /// Writes a PKCS12 trust store with the certificate from a PEM file in the `cassandra-tls` test resources.
    static void writePkcs12Truststore(String certificate, Path target, String password)
            throws IOException, GeneralSecurityException
    {
        String pem = Resources.toString(getResource("cassandra-tls/" + certificate), UTF_8);
        KeyStore truststore = KeyStore.getInstance("PKCS12");
        truststore.load(null, null);
        truststore.setCertificateEntry("trusted", CertificateFactory.getInstance("X.509")
                .generateCertificate(new ByteArrayInputStream(pem.substring(pem.indexOf("-----BEGIN CERTIFICATE-----")).getBytes(UTF_8))));
        try (OutputStream output = Files.newOutputStream(target)) {
            truststore.store(output, password.toCharArray());
        }
    }

    private void awaitAllNodesUp()
            throws Exception
    {
        long deadline = System.nanoTime() + Duration.ofMinutes(5).toNanos();
        String status = "";
        while (System.nanoTime() - deadline < 0) {
            status = nodes.getFirst().execInContainer("nodetool", "status").getStdout();
            if (status.lines().filter(line -> line.startsWith("UN ")).count() == nodes.size()) {
                return;
            }
            Thread.sleep(1000);
        }
        throw new ContainerLaunchException("Cassandra nodes did not join the cluster: " + status);
    }

    /// Finds a port below the ephemeral port range which is free at the moment.
    ///
    /// This is inherently unreliable: nothing reserves the port, so it can be taken by the time it is used.
    /// The port is not from the ephemeral port range, as Docker publishes the ports of other containers on ports from that range.
    private static int findMaybeFreePort()
    {
        for (int attempt = 0; attempt < 100; attempt++) {
            int port = ThreadLocalRandom.current().nextInt(MIN_PORT, MAX_PORT + 1);
            try (ServerSocket _ = new ServerSocket(port)) {
                return port;
            }
            catch (IOException _) {
                // The port is in use
            }
        }
        throw new IllegalStateException("No free port between %s and %s".formatted(MIN_PORT, MAX_PORT));
    }

    /// Logs the output of all nodes, as the reason a node did not start may be in the output of another node.
    private static void logNodes(List<GenericContainer<?>> nodes)
    {
        for (int index = 0; index < nodes.size(); index++) {
            GenericContainer<?> node = nodes.get(index);
            if (node.getContainerId() == null) {
                continue;
            }
            try {
                log.error("Output of Cassandra node %s:\n%s", index + 1, node.getLogs());
            }
            catch (RuntimeException e) {
                log.warn(e, "Could not read the output of Cassandra node %s", index + 1);
            }
        }
    }

    /// The native protocol port of the node, which is the same in the cluster and on the host.
    int getPort(int node)
    {
        return ports.get(node);
    }

    @Override
    public void close()
            throws Exception
    {
        closeAll(resources(nodes));
    }

    private AutoCloseable[] resources(List<GenericContainer<?>> nodes)
    {
        ImmutableList.Builder<AutoCloseable> resources = ImmutableList.builder();
        resources.addAll(nodes);
        resources.add(network);
        for (Path directory : directories) {
            resources.add(() -> deleteRecursively(directory, ALLOW_INSECURE));
        }
        return resources.build().toArray(AutoCloseable[]::new);
    }
}
