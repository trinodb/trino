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
package io.trino.tests.product.jdbc;

import com.github.dockerjava.api.model.ContainerNetwork;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.images.builder.Transferable;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;

import java.nio.file.Path;
import java.util.List;

/**
 * OAuth2 environment routing coordinator JWK and token requests through an authenticated HTTPS proxy.
 */
public class JdbcOAuth2AuthenticatedHttpsProxyEnvironment
        extends JdbcOAuth2BasicEnvironment
{
    private static final String HTTPD_IMAGE = "httpd:2.4.51";

    private Network trinoNetwork;
    private GenericContainer<?> proxyContainer;

    @Override
    protected Network getTrinoNetwork()
    {
        return trinoNetwork;
    }

    @Override
    protected void startAdditionalServices(Path hydraPemPath, Path trinoPemPath)
            throws Exception
    {
        // Isolate Trino on its own network so it can only reach Hydra through the authenticated HTTPS proxy
        trinoNetwork = Network.newNetwork();
        proxyContainer = new GenericContainer<>(DockerImageName.parse(HTTPD_IMAGE))
                .withNetwork(network)
                .withNetworkAliases("proxy")
                .withExposedPorts(8888)
                .withCopyFileToContainer(
                        MountableFile.forHostPath(extractClasspathResource("oauth2/proxy/authenticated-https-proxy/httpd.conf")),
                        "/usr/local/apache2/conf/httpd.conf")
                .withCopyFileToContainer(
                        MountableFile.forHostPath(extractClasspathResource("oauth2/proxy/authenticated-https-proxy/.htpasswd")),
                        "/usr/local/apache2/conf/.htpasswd")
                .withCopyFileToContainer(
                        MountableFile.forHostPath(extractClasspathResource("oauth2/proxy/common/https-proxy/proxy.pem")),
                        "/usr/local/apache2/conf/cert/proxy.pem");
        proxyContainer.start();
        proxyContainer.getDockerClient()
                .connectToNetworkCmd()
                .withContainerId(proxyContainer.getContainerId())
                .withNetworkId(trinoNetwork.getId())
                .withContainerNetwork(new ContainerNetwork().withAliases(List.of("proxy")))
                .exec();
    }

    @Override
    protected void configureTrino(GenericContainer<?> container)
    {
        container.withCopyToContainer(
                Transferable.of(getBaseConfigProperties()),
                "/etc/trino/config.properties");
        container.withCopyToContainer(
                Transferable.of("io.trino=INFO\n"),
                "/etc/trino/log.properties");

        try {
            container.withCopyFileToContainer(
                    MountableFile.forHostPath(extractClasspathResource("oauth2/proxy/common/https-proxy/truststore.jks")),
                    "/etc/trino/proxy-truststore.jks");
        }
        catch (Exception e) {
            throw new RuntimeException("Failed to copy OAuth2 proxy trust store", e);
        }
    }

    public String proxyLogs()
    {
        return proxyContainer.getLogs();
    }

    @Override
    protected void stopAdditionalServices()
    {
        if (proxyContainer != null) {
            proxyContainer.close();
            proxyContainer = null;
        }
        if (trinoNetwork != null) {
            trinoNetwork.close();
            trinoNetwork = null;
        }
    }

    @Override
    protected String getBaseConfigProperties()
    {
        return super.getBaseConfigProperties() +
                "oauth2-jwk.http-client.trust-store-path=/etc/trino/proxy-truststore.jks\n" +
                "oauth2-jwk.http-client.trust-store-password=123456\n" +
                "oauth2-jwk.http-client.http-proxy=proxy:8888\n" +
                "oauth2-jwk.http-client.http-proxy.secure=true\n" +
                "oauth2-jwk.http-client.http-proxy.user=proxy_user\n" +
                "oauth2-jwk.http-client.http-proxy.password=proxy_pass\n" +
                "http-server.log.enabled=false\n";
    }
}
