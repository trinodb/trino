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
package io.trino.filesystem.azure;

import com.azure.core.http.HttpClient;
import com.azure.core.http.HttpHeaderName;
import com.azure.core.http.HttpHeaders;
import com.azure.core.http.HttpMethod;
import io.airlift.testing.TestingTicker;
import io.opentelemetry.api.OpenTelemetry;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoFileSystemException;
import io.trino.spi.security.ConnectorIdentity;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import reactor.core.publisher.Mono;

import java.io.IOException;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicInteger;

import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.trino.filesystem.azure.TestingAzureFileSystem.DUMMY_KEY;
import static io.trino.filesystem.azure.TestingAzureFileSystem.ERROR_CODE_HEADER;
import static io.trino.filesystem.azure.TestingAzureFileSystem.createFileSystem;
import static io.trino.filesystem.azure.TestingAzureFileSystem.hierarchicalNamespaceDisabled;
import static io.trino.filesystem.azure.TestingAzureFileSystem.hierarchicalNamespaceEnabled;
import static io.trino.filesystem.azure.TestingAzureFileSystem.isAccessControlRequest;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
final class TestAzureHierarchicalNamespaceCache
{
    private static final String EMPTY_LIST_BLOBS_XML =
            """
            <?xml version="1.0" encoding="utf-8"?>
            <EnumerationResults ContainerName="container"><Blobs /><NextMarker /></EnumerationResults>
            """;

    private final ExecutorService executor = newCachedThreadPool(daemonThreadsNamed("test-azure-hns-cache-%s"));

    @AfterAll
    void tearDown()
    {
        executor.shutdownNow();
    }

    @Test
    void testSharedCacheAcrossFileSystemsFromFactory()
            throws Exception
    {
        AtomicInteger gen2Probes = new AtomicInteger();
        AtomicInteger flatProbes = new AtomicInteger();

        HttpClient httpClient = request -> {
            String host = request.getUrl().getHost();
            String query = request.getUrl().getQuery();
            boolean isFlat = host.startsWith("flatacct.");

            if (isAccessControlRequest(request)) {
                if (isFlat) {
                    flatProbes.incrementAndGet();
                    return Mono.just(hierarchicalNamespaceDisabled(request));
                }
                gen2Probes.incrementAndGet();
                return Mono.just(hierarchicalNamespaceEnabled(request));
            }
            if (isFlat && request.getHttpMethod() == HttpMethod.GET && query != null && query.contains("comp=list")) {
                return Mono.just(new TestHttpResponse(request, 200, new HttpHeaders().set(HttpHeaderName.CONTENT_TYPE, "application/xml"), EMPTY_LIST_BLOBS_XML));
            }
            if (!isFlat && request.getHttpMethod() == HttpMethod.HEAD) {
                return Mono.just(new TestHttpResponse(
                        request,
                        200,
                        new HttpHeaders()
                                .set(HttpHeaderName.fromString("x-ms-meta-hdi_isfolder"), "true")
                                .set(HttpHeaderName.fromString("x-ms-resource-type"), "directory")));
            }
            if (!isFlat && request.getHttpMethod() == HttpMethod.GET && query != null && query.contains("resource=filesystem")) {
                return Mono.just(new TestHttpResponse(request, 200, new HttpHeaders().set(HttpHeaderName.CONTENT_TYPE, "application/json"), "{\"paths\":[]}"));
            }
            if (!isFlat && request.getHttpMethod() == HttpMethod.DELETE) {
                return Mono.just(new TestHttpResponse(request, 200, new HttpHeaders()));
            }
            throw new AssertionError("Unexpected request: " + request.getHttpMethod() + " " + request.getUrl());
        };

        AzureFileSystemFactory factory = new AzureFileSystemFactory(
                OpenTelemetry.noop(),
                new AzureAuthAccessKey(DUMMY_KEY),
                new AzureFileSystemConfig(),
                Optional.of(httpClient));
        try {
            Location gen2Dir = Location.of("abfs://container@gen2acct.dfs.core.windows.net/dir");
            Location flatDir = Location.of("abfs://container@flatacct.dfs.core.windows.net/dir");

            for (int i = 0; i < 5; i++) {
                TrinoFileSystem fs = factory.create(ConnectorIdentity.ofUser("user-" + i));
                assertThat(fs.directoryExists(gen2Dir)).contains(true);
                assertThat(fs.listFiles(gen2Dir).hasNext()).isFalse();
                assertThat(fs.listDirectories(gen2Dir)).isEmpty();
                fs.deleteDirectory(gen2Dir);

                assertThat(fs.directoryExists(flatDir)).isEmpty();
                assertThat(fs.listFiles(flatDir).hasNext()).isFalse();
                assertThat(fs.listDirectories(flatDir)).isEmpty();
                fs.deleteDirectory(flatDir);
            }

            assertThat(gen2Probes.get()).isEqualTo(1);
            assertThat(flatProbes.get()).isEqualTo(1);
        }
        finally {
            factory.destroy();
        }
    }

    @Test
    void testPathNotFoundCachesHierarchicalNamespaceEnabled()
            throws Exception
    {
        AtomicInteger probes = new AtomicInteger();

        HttpClient httpClient = request -> {
            if (isAccessControlRequest(request)) {
                probes.incrementAndGet();
                return Mono.just(new TestHttpResponse(request, 404, new HttpHeaders().set(ERROR_CODE_HEADER, "PathNotFound")));
            }
            if (request.getHttpMethod() == HttpMethod.HEAD) {
                return Mono.just(new TestHttpResponse(request, 404, new HttpHeaders().set(ERROR_CODE_HEADER, "PathNotFound")));
            }
            throw new AssertionError("Unexpected request: " + request.getHttpMethod() + " " + request.getUrl());
        };

        AzureFileSystem fileSystem = createFileSystem(httpClient, executor);
        Location missingDir = Location.of("abfs://container@gen2acct.dfs.core.windows.net/missing");

        assertThat(fileSystem.directoryExists(missingDir)).contains(false);
        assertThat(fileSystem.listFiles(missingDir).hasNext()).isFalse();
        assertThat(probes.get()).isEqualTo(1);
    }

    @Test
    void testAuthorizationFailureWithColdAndWarmCache()
    {
        AtomicInteger probes = new AtomicInteger();
        AzureFileSystem fileSystem = createFileSystem(request -> {
            if (isAccessControlRequest(request) && probes.incrementAndGet() == 2) {
                return Mono.just(hierarchicalNamespaceEnabled(request));
            }
            return Mono.just(new TestHttpResponse(request, 403, new HttpHeaders().set(ERROR_CODE_HEADER, "AuthorizationFailure")));
        }, executor);
        Location directory = Location.of("abfs://container@acct.dfs.core.windows.net/dir");

        for (int attempt = 0; attempt < 3; attempt++) {
            assertThatThrownBy(() -> fileSystem.directoryExists(directory))
                    .isInstanceOf(TrinoFileSystemException.class)
                    .hasMessageContaining(directory.toString());
        }
        assertThat(probes.get()).isEqualTo(2);
    }

    @Test
    void testUnexpectedProbeErrorsAreNeverCached()
            throws IOException
    {
        AtomicInteger probes = new AtomicInteger();
        List<String> codes = List.of("ContainerNotFound", "FilesystemNotFound", "ResourceNotFound", "BlobNotFound", "no-code");
        AzureFileSystem fileSystem = createFileSystem(request -> {
            assertThat(isAccessControlRequest(request)).isTrue();
            int index = probes.getAndIncrement();
            if (index == codes.size()) {
                return Mono.just(hierarchicalNamespaceDisabled(request));
            }
            HttpHeaders headers = new HttpHeaders();
            if (!codes.get(index).equals("no-code")) {
                headers.set(ERROR_CODE_HEADER, codes.get(index));
            }
            return Mono.just(new TestHttpResponse(request, 404, headers));
        }, executor);
        Location directory = Location.of("abfs://container@acct.dfs.core.windows.net/dir");
        for (String code : codes) {
            assertThatThrownBy(() -> fileSystem.createDirectory(directory))
                    .as("Probe error %s", code)
                    .isInstanceOf(TrinoFileSystemException.class);
        }
        fileSystem.createDirectory(directory);
        fileSystem.createDirectory(directory);
        assertThat(probes.get()).isEqualTo(codes.size() + 1);
    }

    @Test
    void testProbeFailureDoesNotPopulateCache()
            throws IOException
    {
        AzureHierarchicalNamespaceCache cache = new AzureHierarchicalNamespaceCache();
        assertThatThrownBy(() -> cache.isHierarchicalNamespaceEnabled("account", () -> {
            throw new IOException("Connection reset");
        }))
                .isInstanceOf(IOException.class)
                .hasMessage("Connection reset");
        assertThat(cache.isHierarchicalNamespaceEnabled("account", () -> true)).isTrue();
    }

    @Test
    void testExpiresAfterTenMinutesAndObservesAccountUpgrade()
            throws IOException
    {
        TestingTicker ticker = new TestingTicker();
        AzureHierarchicalNamespaceCache cache = new AzureHierarchicalNamespaceCache(ticker);
        assertThat(cache.isHierarchicalNamespaceEnabled("account", () -> false)).isFalse();
        ticker.increment(599, SECONDS);
        assertThat(cache.isHierarchicalNamespaceEnabled("account", () -> true)).isFalse();
        ticker.increment(1, SECONDS);
        assertThat(cache.isHierarchicalNamespaceEnabled("account", () -> true)).isTrue();
        assertThat(cache.isHierarchicalNamespaceEnabled("account", () -> false)).isTrue();
    }

    @Test
    void testInvalidEndpointRejectedBeforeCacheLookup()
            throws IOException
    {
        AtomicInteger requests = new AtomicInteger();
        HttpClient httpClient = request -> {
            requests.incrementAndGet();
            return Mono.just(hierarchicalNamespaceDisabled(request));
        };

        AzureFileSystem fileSystem = createFileSystem(httpClient, executor);
        fileSystem.createDirectory(Location.of("abfs://container@acct.dfs.core.windows.net/dir"));
        Location wrongEndpoint = Location.of("abfs://container@acct.dfs.core.chinacloudapi.cn/dir");
        Location wrongEndpointTarget = Location.of("abfs://container@acct.dfs.core.chinacloudapi.cn/target");

        assertThatThrownBy(() -> fileSystem.directoryExists(wrongEndpoint))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Location does not match configured Azure endpoint");
        assertThatThrownBy(() -> fileSystem.listFiles(wrongEndpoint))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Location does not match configured Azure endpoint");
        assertThatThrownBy(() -> fileSystem.listFilesStartingFrom(wrongEndpoint, "a"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Location does not match configured Azure endpoint");
        assertThatThrownBy(() -> fileSystem.deleteDirectory(wrongEndpoint))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Location does not match configured Azure endpoint");
        assertThatThrownBy(() -> fileSystem.listDirectories(wrongEndpoint))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Location does not match configured Azure endpoint");
        assertThatThrownBy(() -> fileSystem.createDirectory(wrongEndpoint))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Location does not match configured Azure endpoint");
        assertThatThrownBy(() -> fileSystem.renameDirectory(wrongEndpoint, wrongEndpointTarget))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Location does not match configured Azure endpoint");
        assertThatThrownBy(() -> fileSystem.createTemporaryDirectory(wrongEndpoint, ".tmp", "tmp"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Location does not match configured Azure endpoint");
        assertThat(requests.get()).isEqualTo(1);
    }

    @Test
    void testContainerlessLocationFailsOnWarmFlatCache()
            throws Exception
    {
        AtomicInteger blobListRequests = new AtomicInteger();
        HttpClient httpClient = request -> {
            String query = request.getUrl().getQuery();
            if (isAccessControlRequest(request)) {
                return Mono.just(hierarchicalNamespaceDisabled(request));
            }
            if (request.getHttpMethod() == HttpMethod.GET && query != null && query.contains("comp=list")) {
                blobListRequests.incrementAndGet();
                return Mono.just(new TestHttpResponse(request, 200, new HttpHeaders().set(HttpHeaderName.CONTENT_TYPE, "application/xml"), EMPTY_LIST_BLOBS_XML));
            }
            throw new AssertionError("Unexpected request: " + request.getHttpMethod() + " " + request.getUrl());
        };

        AzureFileSystem fileSystem = createFileSystem(httpClient, executor);
        Location warmDir = Location.of("abfs://container@flatacct.dfs.core.windows.net/dir");
        assertThat(fileSystem.listFiles(warmDir).hasNext()).isFalse();
        assertThat(blobListRequests.get()).isEqualTo(1);

        Location containerlessDir = Location.of("abfs://flatacct.dfs.core.windows.net/dir");
        assertThatThrownBy(() -> fileSystem.listFiles(containerlessDir))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("Location has no container");
        assertThatThrownBy(() -> fileSystem.deleteDirectory(containerlessDir))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("Location has no container");
        assertThatThrownBy(() -> fileSystem.directoryExists(containerlessDir))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("Location has no container");
        assertThat(blobListRequests.get()).isEqualTo(1);
    }
}
