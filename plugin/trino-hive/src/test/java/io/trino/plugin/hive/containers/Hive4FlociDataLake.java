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
package io.trino.plugin.hive.containers;

import com.google.common.collect.ImmutableMap;

import java.net.URI;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

import static io.trino.plugin.hive.containers.Hive4HiveServer.HIVE_SERVER_PORT;
import static io.trino.plugin.hive.containers.Hive4Metastore.HIVE4_IMAGE;
import static io.trino.plugin.hive.containers.HiveFlociDataLake.State.STARTED;
import static io.trino.testing.containers.Floci.FLOCI_ACCESS_KEY;
import static io.trino.testing.containers.Floci.FLOCI_SECRET_KEY;
import static io.trino.testing.containers.TestContainers.getPathFromClassPathResource;
import static java.util.Objects.requireNonNull;

public class Hive4FlociDataLake
        extends HiveFlociDataLake
{
    private final Hive4Metastore hiveMetastore;
    private final Optional<Hive4HiveServer> hiveServer;

    public static Builder builder(String bucketName)
    {
        return new Builder(bucketName);
    }

    private Hive4FlociDataLake(String bucketName, boolean withHiveServer)
    {
        super(bucketName);
        String hiveImage = HIVE4_IMAGE;
        Map<String, String> hiveFilesToMount = ImmutableMap.of(
                "/opt/hive/conf/hive-site.xml", getPathFromClassPathResource("hive_floci_datalake/hive4-hive-site.xml"));
        Hive4Metastore.Builder metastoreBuilder = Hive4Metastore.builder()
                .withImage(hiveImage)
                .withEnvVars(Map.of(
                        "SERVICE_NAME", "metastore"))
                .withNetwork(network)
                .withExposePorts(Set.of(Hive4Metastore.HIVE_METASTORE_PORT))
                .withFilesToMount(hiveFilesToMount);
        this.hiveMetastore = closer.register(metastoreBuilder.build());

        if (withHiveServer) {
            Hive4HiveServer.Builder hiveServerBuilder = Hive4HiveServer.builder()
                    .withImage(hiveImage)
                    .withEnvVars(Map.of(
                            "SERVICE_NAME", "hiveserver2",
                            "HIVE_SERVER2_THRIFT_PORT", String.valueOf(HIVE_SERVER_PORT),
                            "SERVICE_OPTS", "-Xmx1G -Dhive.metastore.uris=%s".formatted(hiveMetastore.getInternalHiveMetastoreEndpoint()),
                            "IS_RESUME", "true",
                            "AWS_ACCESS_KEY_ID", FLOCI_ACCESS_KEY,
                            "AWS_SECRET_ACCESS_KEY", FLOCI_SECRET_KEY))
                    .withNetwork(network)
                    .withExposePorts(Set.of(HIVE_SERVER_PORT))
                    .withFilesToMount(hiveFilesToMount);
            this.hiveServer = Optional.of(closer.register(hiveServerBuilder.build()));
        }
        else {
            this.hiveServer = Optional.empty();
        }
    }

    @Override
    public void start()
    {
        CompletableFuture.allOf(
                        CompletableFuture.runAsync(super::start),
                        CompletableFuture.runAsync(hiveMetastore::start))
                .join();
        hiveServer.ifPresent(Hive4HiveServer::start);
        state = STARTED;
    }

    @Override
    public String runOnHive(String sql)
    {
        return hiveServer
                .orElseThrow(() -> new IllegalStateException("HiveServer is not enabled"))
                .runOnHive(sql);
    }

    @Override
    public HiveHadoop getHiveHadoop()
    {
        throw new UnsupportedOperationException();
    }

    @Override
    public URI getHiveMetastoreEndpoint()
    {
        return hiveMetastore.getHiveMetastoreEndpoint();
    }

    public static class Builder
    {
        private final String bucketName;
        private boolean withHiveServer;

        private Builder(String bucketName)
        {
            this.bucketName = requireNonNull(bucketName, "bucketName is null");
        }

        public Builder withHiveServer()
        {
            this.withHiveServer = true;
            return this;
        }

        public Hive4FlociDataLake build()
        {
            return new Hive4FlociDataLake(bucketName, withHiveServer);
        }
    }
}
