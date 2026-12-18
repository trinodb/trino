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

import com.datastax.oss.driver.api.core.AllNodesFailedException;
import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.metadata.Node;
import com.datastax.oss.driver.api.core.metadata.NodeState;
import com.google.common.collect.ImmutableMap;
import io.trino.plugin.cassandra.CassandraPlugin;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.QueryRunner;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.ResourceLock;

import javax.net.ssl.TrustManagerFactory;
import javax.net.ssl.X509TrustManager;

import java.io.File;
import java.io.FileInputStream;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URISyntaxException;
import java.net.UnknownHostException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.cert.CertificateException;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static com.google.common.collect.MoreCollectors.onlyElement;
import static com.google.common.io.Resources.getResource;
import static io.airlift.testing.Closeables.closeAll;
import static io.airlift.testing.Closeables.closeAllSuppress;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.testing.assertions.Assert.assertEventually;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assumptions.assumeThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ResourceAccessMode.READ;
import static org.junit.jupiter.api.parallel.ResourceAccessMode.READ_WRITE;
import static org.junit.jupiter.api.parallel.Resources.SYSTEM_PROPERTIES;

/// Tests TLS against a Cassandra cluster of two nodes, which both advertise the address 127.0.0.1.
///
/// The certificate of the first node is valid for the host name `localhost` only, the certificate of the second node for the IP address 127.0.0.1 only.
/// A node passes host name verification as a contact point only when it is addressed the way its certificate says,
/// and as a node discovered by the driver only when its certificate contains the IP address.
@TestInstance(PER_CLASS)
final class TestCassandraTls
{
    private static final int NAME_NODE = 0;
    private static final int IP_ADDRESS_NODE = 1;

    private final AtomicInteger catalogCounter = new AtomicInteger();
    private TestingCassandraTlsCluster cluster;
    private QueryRunner queryRunner;

    @BeforeAll
    void setUp()
            throws Exception
    {
        cluster = TestingCassandraTlsCluster.create(List.of("localhost.pem", "iponly.pem"));
        queryRunner = DistributedQueryRunner.builder(testSessionBuilder().build())
                .setWorkerCount(0)
                .build();
        queryRunner.installPlugin(new CassandraPlugin());
    }

    @AfterAll
    void tearDown()
            throws Exception
    {
        closeAll(queryRunner, cluster);
        queryRunner = null;
        cluster = null;
    }

    @Test
    void testContactPointByHostNameAndDiscoveredNodeByIpAddress()
            throws Exception
    {
        try (CqlSession session = connect("localhost", NAME_NODE, tlsConfig())) {
            assertNodeConnected(session, NAME_NODE);
            assertNodeConnected(session, IP_ADDRESS_NODE);
        }
    }

    @Test
    void testDiscoveredNodeWithCertificateNotMatchingIpAddress()
            throws Exception
    {
        // The session is created, and uses only the contact point. The driver logs a warning for the other node and keeps trying to reconnect to it.
        try (CqlSession session = connect("127.0.0.1", IP_ADDRESS_NODE, tlsConfig())) {
            assertNodeConnected(session, IP_ADDRESS_NODE);
            assertNodeRejected(session, NAME_NODE);
            assertThat(session.execute("SELECT cluster_name FROM system.local").one().getString(0)).isEqualTo("Test Cluster");
        }
    }

    @Test
    void testContactPointWithCertificateNotMatchingHostName()
            throws Exception
    {
        assertThat(connectionFailure("localhost", IP_ADDRESS_NODE, tlsConfig()))
                .rootCause()
                .isInstanceOf(CertificateException.class)
                .hasMessage("No name matching localhost found");
    }

    @Test
    void testContactPointWithCertificateNotMatchingIpAddress()
            throws Exception
    {
        assertThat(connectionFailure("127.0.0.1", NAME_NODE, tlsConfig()))
                .rootCause()
                .isInstanceOf(CertificateException.class)
                .hasMessage("No subject alternative names matching IP address 127.0.0.1 found");
    }

    @Test
    void testWithoutHostnameVerification()
            throws Exception
    {
        try (CqlSession session = connect("127.0.0.1", NAME_NODE, tlsConfig().setVerifyHostnames(false))) {
            assertNodeConnected(session, NAME_NODE);
            assertNodeConnected(session, IP_ADDRESS_NODE);
        }
    }

    @Test
    void testReverseDns()
            throws Exception
    {
        // Both nodes are verified against "localhost", the reverse DNS name of their IP address, also when the contact point is an IP address
        assumeThat(InetAddress.getByAddress(new byte[] {127, 0, 0, 1}).getHostName()).isEqualTo("localhost");
        try (CqlSession session = connect("127.0.0.1", NAME_NODE, tlsConfig().setUseReverseDns(true))) {
            assertNodeConnected(session, NAME_NODE);
            assertNodeRejected(session, IP_ADDRESS_NODE);
        }
    }

    @Test
    @ResourceLock(value = SYSTEM_PROPERTIES, mode = READ)
    void testDefaultTrustAnchors()
            throws Exception
    {
        assertThat(connectionFailure("localhost", NAME_NODE, new CassandraTlsConfig()))
                .rootCause()
                .hasMessage("unable to find valid certification path to requested target");
    }

    @Test
    @ResourceLock(value = SYSTEM_PROPERTIES, mode = READ_WRITE)
    void testDefaultTrustAnchorsWithTrustedCertificateAuthority()
            throws Exception
    {
        // Without a key store and a trust store, the certificates are verified against the default trust anchors of the JVM
        try (var _ = new DefaultTrustStore(); CqlSession session = connect("localhost", NAME_NODE, new CassandraTlsConfig())) {
            assertNodeConnected(session, NAME_NODE);
            assertNodeConnected(session, IP_ADDRESS_NODE);
        }
    }

    @Test
    @ResourceLock(value = SYSTEM_PROPERTIES, mode = READ_WRITE)
    void testDefaultTrustAnchorsWithCertificateNotMatchingIpAddress()
            throws Exception
    {
        try (var _ = new DefaultTrustStore()) {
            assertThat(connectionFailure("127.0.0.1", NAME_NODE, new CassandraTlsConfig()))
                    .rootCause()
                    .isInstanceOf(CertificateException.class)
                    .hasMessage("No subject alternative names matching IP address 127.0.0.1 found");
        }
    }

    @Test
    @ResourceLock(value = SYSTEM_PROPERTIES, mode = READ_WRITE)
    void testConnectorWithDefaultTrustAnchorsWithTrustedCertificateAuthority()
            throws Exception
    {
        try (var _ = new DefaultTrustStore()) {
            String catalog = createCatalog("localhost", NAME_NODE, ImmutableMap.of("cassandra.tls.enabled", "true"));

            assertThat(queryRunner.execute("SHOW SCHEMAS FROM " + catalog).getOnlyColumnAsSet()).contains("system");
        }
    }

    @Test
    void testConnector()
            throws Exception
    {
        String catalog = createCatalog("localhost", NAME_NODE, tlsProperties());

        assertThat(queryRunner.execute("SHOW SCHEMAS FROM " + catalog).getOnlyColumnAsSet()).contains("system");

        try (CqlSession session = connect("localhost", NAME_NODE, tlsConfig())) {
            session.execute("CREATE KEYSPACE IF NOT EXISTS test_tls WITH REPLICATION = {'class': 'SimpleStrategy', 'replication_factor': 2}");
        }
        String table = catalog + ".test_tls.test_connector";
        queryRunner.execute("CREATE TABLE " + table + " AS SELECT * FROM (VALUES (1, 'one'), (2, 'two'), (3, 'three')) AS t(key, name)");
        assertThat(queryRunner.execute("SELECT name FROM " + table + " WHERE key > 1").getOnlyColumnAsSet()).containsExactlyInAnyOrder("two", "three");
        queryRunner.execute("DROP TABLE " + table);
    }

    @Test
    void testConnectorWithDiscoveredNodeWithCertificateNotMatchingIpAddress()
            throws Exception
    {
        String catalog = createCatalog("127.0.0.1", IP_ADDRESS_NODE, tlsProperties());

        assertThat(queryRunner.execute("SHOW SCHEMAS FROM " + catalog).getOnlyColumnAsSet()).contains("system");
    }

    @Test
    void testConnectorWithContactPointWithCertificateNotMatchingIpAddress()
            throws Exception
    {
        String catalog = createCatalog("127.0.0.1", NAME_NODE, tlsProperties());

        assertThatThrownBy(() -> queryRunner.execute("SHOW SCHEMAS FROM " + catalog))
                .hasMessageContaining("No subject alternative names matching IP address 127.0.0.1 found");
    }

    @Test
    void testConnectorWithoutHostnameVerification()
            throws Exception
    {
        String catalog = createCatalog("127.0.0.1", NAME_NODE, ImmutableMap.<String, String>builder()
                .putAll(tlsProperties())
                .put("cassandra.tls.verify-hostnames", "false")
                .buildOrThrow());

        assertThat(queryRunner.execute("SHOW SCHEMAS FROM " + catalog).getOnlyColumnAsSet()).contains("system");
    }

    @Test
    @ResourceLock(value = SYSTEM_PROPERTIES, mode = READ)
    void testConnectorWithDefaultTrustAnchors()
    {
        String catalog = createCatalog("localhost", NAME_NODE, ImmutableMap.of("cassandra.tls.enabled", "true"));

        assertThatThrownBy(() -> queryRunner.execute("SHOW SCHEMAS FROM " + catalog))
                .hasMessageContaining("unable to find valid certification path to requested target");
    }

    @Test
    void testConnectorWithoutTls()
    {
        // The node accepts TLS connections only
        String catalog = createCatalog("localhost", NAME_NODE, ImmutableMap.of());

        assertThatThrownBy(() -> queryRunner.execute("SHOW SCHEMAS FROM " + catalog))
                .hasMessageContaining("Lost connection to remote peer");
    }

    private String createCatalog(String contactPoint, int node, Map<String, String> properties)
    {
        String catalog = "cassandra_" + catalogCounter.incrementAndGet();
        queryRunner.createCatalog(catalog, "cassandra", ImmutableMap.<String, String>builder()
                .put("cassandra.contact-points", contactPoint)
                .put("cassandra.native-protocol-port", Integer.toString(cluster.getPort(node)))
                .put("cassandra.load-policy.use-dc-aware", "true")
                .put("cassandra.load-policy.dc-aware.local-dc", "datacenter1")
                .put("cassandra.allow-drop-table", "true")
                .putAll(properties)
                .buildOrThrow());
        return catalog;
    }

    private static Map<String, String> tlsProperties()
            throws URISyntaxException
    {
        return ImmutableMap.of(
                "cassandra.tls.enabled", "true",
                "cassandra.tls.truststore-path", trustStore().getAbsolutePath());
    }

    // Creates the session the way the connector does
    private CqlSession connect(String contactPoint, int node, CassandraTlsConfig config)
            throws UnknownHostException
    {
        return CqlSession.builder()
                .withSslEngineFactory(CassandraTlsEngineFactory.createSslEngineFactory(config, List.of(contactPoint)))
                .addContactPoint(new InetSocketAddress(InetAddress.getByName(contactPoint), cluster.getPort(node)))
                .withLocalDatacenter("datacenter1")
                .build();
    }

    private Throwable connectionFailure(String contactPoint, int node, CassandraTlsConfig config)
            throws UnknownHostException
    {
        try (CqlSession _ = connect(contactPoint, node, config)) {
            throw new AssertionError("Connected to the node");
        }
        catch (AllNodesFailedException e) {
            return e.getAllErrors().values().stream()
                    .flatMap(Collection::stream)
                    .collect(onlyElement());
        }
    }

    private void assertNodeConnected(CqlSession session, int node)
    {
        assertEventually(() -> {
            assertThat(getNode(session, node).getState()).isEqualTo(NodeState.UP);
            assertThat(getNode(session, node).getOpenConnections()).isPositive();
        });
    }

    private void assertNodeRejected(CqlSession session, int node)
    {
        assertEventually(() -> {
            assertThat(getNode(session, node).getState()).isEqualTo(NodeState.DOWN);
            assertThat(getNode(session, node).getOpenConnections()).isZero();
        });
    }

    private Node getNode(CqlSession session, int node)
    {
        return session.getMetadata().getNodes().values().stream()
                .filter(candidate -> ((InetSocketAddress) candidate.getEndPoint().resolve()).getPort() == cluster.getPort(node))
                .collect(onlyElement());
    }

    private static CassandraTlsConfig tlsConfig()
            throws URISyntaxException
    {
        return new CassandraTlsConfig().setTruststorePath(trustStore());
    }

    private static File trustStore()
            throws URISyntaxException
    {
        return new File(getResource("cassandra-tls/ca.crt").toURI());
    }

    // Makes the certificate authority of the test certificates a default trust anchor of the JVM, as a public certificate authority is
    private static class DefaultTrustStore
            implements AutoCloseable
    {
        private static final String TRUST_STORE = "javax.net.ssl.trustStore";
        private static final String TRUST_STORE_PASSWORD = "javax.net.ssl.trustStorePassword";
        private static final String PASSWORD = "changeit";

        private final String originalTrustStore = System.getProperty(TRUST_STORE);
        private final String originalTrustStorePassword = System.getProperty(TRUST_STORE_PASSWORD);
        private final X509Certificate certificateAuthority;
        private final Path trustStore;

        private DefaultTrustStore()
                throws Exception
        {
            try (InputStream input = new FileInputStream(trustStore())) {
                certificateAuthority = (X509Certificate) CertificateFactory.getInstance("X.509").generateCertificate(input);
            }
            KeyStore keyStore = KeyStore.getInstance("PKCS12");
            keyStore.load(null, null);
            keyStore.setCertificateEntry("ca", certificateAuthority);
            trustStore = Files.createTempFile("cassandra-tls", ".p12");
            try (OutputStream output = Files.newOutputStream(trustStore)) {
                keyStore.store(output, PASSWORD.toCharArray());
            }
            System.setProperty(TRUST_STORE, trustStore.toString());
            System.setProperty(TRUST_STORE_PASSWORD, PASSWORD);
            try {
                awaitDefaultTrustAnchors(true);
            }
            catch (Throwable e) {
                // close() is not called for a resource whose constructor failed
                restoreProperties();
                closeAllSuppress(e, () -> Files.delete(trustStore));
                throw e;
            }
        }

        @Override
        public void close()
                throws Exception
        {
            try {
                restoreProperties();
                awaitDefaultTrustAnchors(false);
            }
            finally {
                Files.delete(trustStore);
            }
        }

        private void restoreProperties()
        {
            restore(TRUST_STORE, originalTrustStore);
            restore(TRUST_STORE_PASSWORD, originalTrustStorePassword);
        }

        // TODO (https://bugs.java/bugdatabase/JDK-8399084): Remove the wait once the JDK is fixed.
        // TrustStoreManager of the JDK caches the default trust anchors. It records the new properties before it loads their trust anchors,
        // and readers which skip its lock get the previous anchors meanwhile. Wait until the anchors of the current properties are loaded.
        // This does not close the race completely: a thread which read the previous properties before the change can still
        // load their anchors into the cache later.
        private void awaitDefaultTrustAnchors(boolean trusted)
                throws Exception
        {
            assertEventually(() -> assertThat(isDefaultTrustAnchor(certificateAuthority)).isEqualTo(trusted));
        }

        private static boolean isDefaultTrustAnchor(X509Certificate certificate)
                throws GeneralSecurityException
        {
            TrustManagerFactory trustManagerFactory = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            trustManagerFactory.init((KeyStore) null);
            X509TrustManager trustManager = (X509TrustManager) Stream.of(trustManagerFactory.getTrustManagers()).collect(onlyElement());
            return Stream.of(trustManager.getAcceptedIssuers()).anyMatch(certificate::equals);
        }

        private static void restore(String property, String value)
        {
            if (value == null) {
                System.clearProperty(property);
            }
            else {
                System.setProperty(property, value);
            }
        }
    }
}
