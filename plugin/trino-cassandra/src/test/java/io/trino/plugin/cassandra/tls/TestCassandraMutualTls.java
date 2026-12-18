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

import com.google.common.collect.ImmutableMap;
import io.trino.plugin.cassandra.CassandraPlugin;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.QueryRunner;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.net.URISyntaxException;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static com.google.common.io.Resources.getResource;
import static io.airlift.testing.Closeables.closeAll;
import static io.trino.plugin.cassandra.tls.TestingCassandraTlsCluster.writePkcs12Truststore;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

/// Tests TLS against a Cassandra node which requires a client certificate, and accepts only the certificate from `client.pem`.
@TestInstance(PER_CLASS)
final class TestCassandraMutualTls
{
    private static final String TRUSTSTORE_PASSWORD = "truststore-password";

    private final AtomicInteger catalogCounter = new AtomicInteger();
    private TestingCassandraTlsCluster cluster;
    private QueryRunner queryRunner;
    private Path truststore;

    @BeforeAll
    void setUp(@TempDir Path directory)
            throws Exception
    {
        truststore = directory.resolve("truststore.p12");
        writePkcs12Truststore("ca.crt", truststore, TRUSTSTORE_PASSWORD);
        cluster = TestingCassandraTlsCluster.create(List.of("localhost.pem"), Optional.of("client.pem"));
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
    void testClientCertificate()
            throws Exception
    {
        String catalog = createCatalog(ImmutableMap.of("cassandra.tls.keystore-path", resource("client.pem").getAbsolutePath()));

        assertThat(queryRunner.execute("SHOW SCHEMAS FROM " + catalog).getOnlyColumnAsSet()).contains("system");
    }

    @Test
    void testWithoutClientCertificate()
    {
        // The server closes the connection after the TLS handshake of the client, so the failure does not mention the certificate
        String catalog = createCatalog(ImmutableMap.of());

        assertThatThrownBy(() -> queryRunner.execute("SHOW SCHEMAS FROM " + catalog))
                .hasMessageContaining("Could not reach any contact point");
    }

    @Test
    void testClientCertificateNotTrustedByServer()
            throws Exception
    {
        // The certificate is issued by the certificate authority of the server certificates, which the server does not trust for clients
        String catalog = createCatalog(ImmutableMap.of("cassandra.tls.keystore-path", resource("differenthost.pem").getAbsolutePath()));

        assertThatThrownBy(() -> queryRunner.execute("SHOW SCHEMAS FROM " + catalog))
                .hasMessageContaining("Could not reach any contact point");
    }

    private String createCatalog(Map<String, String> properties)
    {
        String catalog = "cassandra_" + catalogCounter.incrementAndGet();
        queryRunner.createCatalog(catalog, "cassandra", ImmutableMap.<String, String>builder()
                .put("cassandra.contact-points", "localhost")
                .put("cassandra.native-protocol-port", Integer.toString(cluster.getPort(0)))
                .put("cassandra.load-policy.use-dc-aware", "true")
                .put("cassandra.load-policy.dc-aware.local-dc", "datacenter1")
                .put("cassandra.tls.enabled", "true")
                .put("cassandra.tls.truststore-path", truststore.toString())
                .put("cassandra.tls.truststore-password", TRUSTSTORE_PASSWORD)
                .putAll(properties)
                .buildOrThrow());
        return catalog;
    }

    private static File resource(String name)
            throws URISyntaxException
    {
        return new File(getResource("cassandra-tls/" + name).toURI());
    }
}
