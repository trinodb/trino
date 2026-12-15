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
package io.trino.tests.product.spooling;

import io.trino.testing.containers.Floci;
import io.trino.testing.containers.TrinoProductTestContainer;
import io.trino.testing.containers.environment.ProductTestEnvironment;
import org.testcontainers.containers.Network;
import org.testcontainers.images.builder.Transferable;
import org.testcontainers.trino.TrinoContainer;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;

/**
 * Product test environment with filesystem result spooling via Floci.
 */
public class SpoolingEnvironment
        extends ProductTestEnvironment
{
    private static final String SPOOLING_BUCKET = "spooling";

    private Network network;
    private Floci floci;
    private TrinoContainer trino;

    @Override
    public void start()
    {
        if (trino != null && trino.isRunning()) {
            return;
        }

        network = Network.newNetwork();

        floci = new Floci()
                .withNetwork(network)
                .withNetworkAliases("floci");
        floci.start();
        floci.createBucket(SPOOLING_BUCKET);

        trino = TrinoProductTestContainer.builder()
                .withNetwork(network)
                .build();

        String spoolingManagerConfig =
                """
                spooling-manager.name=filesystem
                fs.s3.enabled=true
                fs.location=s3://%s/
                s3.endpoint=http://floci:%d/
                s3.region=%s
                s3.aws-access-key=%s
                s3.aws-secret-key=%s
                s3.path-style-access=true
                fs.segment.ttl=5m
                fs.segment.pruning.interval=15s
                fs.segment.pruning.batch-size=250
                fs.segment.encryption=false
                fs.segment.explicit-ack=false
                """.formatted(
                        SPOOLING_BUCKET,
                        Floci.FLOCI_PORT,
                        Floci.FLOCI_REGION,
                        Floci.FLOCI_ACCESS_KEY,
                        Floci.FLOCI_SECRET_KEY);

        trino.withCopyToContainer(
                Transferable.of(spoolingManagerConfig),
                "/etc/trino/spooling-manager.properties");

        trino.withCopyToContainer(
                Transferable.of(
                        """
                        coordinator=true
                        node-scheduler.include-coordinator=true
                        discovery.uri=http://localhost:8080
                        catalog.management=${ENV:CATALOG_MANAGEMENT}
                        protocol.spooling.enabled=true
                        protocol.spooling.shared-secret-key=jxTKysfCBuMZtFqUf8UJDQ1w9ez8rynEJsJqgJf66u0=
                        protocol.spooling.retrieval-mode=coordinator_proxy
                        protocol.spooling.inlining.enabled=false
                        """),
                "/etc/trino/config.properties");

        TrinoProductTestContainer.startAndWait(trino);
    }

    @Override
    public Connection createTrinoConnection()
            throws SQLException
    {
        return TrinoProductTestContainer.createConnection(trino);
    }

    @Override
    public Connection createTrinoConnection(String user)
            throws SQLException
    {
        return TrinoProductTestContainer.createConnection(trino, user);
    }

    public List<String> listSpooledSegments()
    {
        return floci.listObjects(SPOOLING_BUCKET, "");
    }

    @Override
    public String getTrinoJdbcUrl()
    {
        return trino.getJdbcUrl();
    }

    @Override
    public boolean isRunning()
    {
        return trino != null && trino.isRunning();
    }

    @Override
    protected void doClose()
    {
        if (trino != null) {
            trino.close();
            trino = null;
        }
        if (floci != null) {
            floci.close();
            floci = null;
        }
        if (network != null) {
            network.close();
            network = null;
        }
    }
}
