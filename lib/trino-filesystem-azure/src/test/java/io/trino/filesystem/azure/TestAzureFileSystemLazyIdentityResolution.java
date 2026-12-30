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
import com.azure.core.http.HttpRequest;
import com.azure.core.http.HttpResponse;
import com.azure.core.util.TracingOptions;
import com.google.common.base.Splitter;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.units.DataSize;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoInputFile;
import io.trino.spi.security.ConnectorIdentity;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.Charset;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

import static com.google.common.collect.MoreCollectors.onlyElement;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.filesystem.azure.AzureFileSystemConstants.EXTRA_CREDENTIALS_AZURE_SAS_TOKEN_PREFIX;
import static java.lang.Math.toIntExact;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
final class TestAzureFileSystemLazyIdentityResolution
{
    private static final String ACCOUNT = "account";
    private static final DataSize WRITE_BLOCK_SIZE = DataSize.of(1, MEGABYTE);
    private static final Location LOCATION = Location.of("abfs://container@%s.dfs.core.windows.net/file".formatted(ACCOUNT));

    private final ExecutorService uploadExecutor = newCachedThreadPool(daemonThreadsNamed("test-azure-upload-%s"));

    @AfterAll
    void tearDown()
    {
        uploadExecutor.shutdownNow();
    }

    @Test
    void testSasTokenChangedByIdentitySupplierIsUsedForSubsequentRequests()
            throws IOException
    {
        RecordingHttpClient httpClient = new RecordingHttpClient();
        CountingIdentitySupplier identitySupplier = new CountingIdentitySupplier(2);
        TrinoFileSystem fileSystem = createFileSystem(httpClient, identitySupplier);

        OutputStream outputStream = fileSystem.newOutputFile(LOCATION).create();
        assertThat(identitySupplier.invocationCount()).isEqualTo(1);

        outputStream.write(randomData());
        assertThat(identitySupplier.invocationCount()).isEqualTo(4);

        outputStream.close();
        assertThat(identitySupplier.invocationCount()).isEqualTo(5);
        assertThat(httpClient.requestSignatures()).containsExactly("initial", "initial", "refreshed", "refreshed", "refreshed");
    }

    @Test
    void testUnchangedSasTokenIsUsedForAllRequests()
            throws IOException
    {
        RecordingHttpClient httpClient = new RecordingHttpClient();
        CountingIdentitySupplier identitySupplier = new CountingIdentitySupplier(Integer.MAX_VALUE);
        TrinoFileSystem fileSystem = createFileSystem(httpClient, identitySupplier);

        OutputStream outputStream = fileSystem.newOutputFile(LOCATION).create();
        assertThat(identitySupplier.invocationCount()).isEqualTo(1);

        outputStream.write(randomData());
        assertThat(identitySupplier.invocationCount()).isEqualTo(4);

        outputStream.close();
        assertThat(identitySupplier.invocationCount()).isEqualTo(5);
        assertThat(httpClient.requestSignatures()).containsExactly("initial", "initial", "initial", "initial", "initial");
    }

    @Test
    void testMissingSasTokenAfterRefreshFailsBeforeRequest()
            throws IOException
    {
        RecordingHttpClient httpClient = new RecordingHttpClient();
        AtomicReference<ConnectorIdentity> currentIdentity = new AtomicReference<>(identity("initial"));
        TrinoFileSystem fileSystem = createFileSystem(httpClient, currentIdentity::get);
        TrinoInputFile inputFile = fileSystem.newInputFile(LOCATION);

        assertThat(inputFile.exists()).isFalse();
        currentIdentity.set(identity("refreshed"));
        assertThat(inputFile.exists()).isFalse();

        ConnectorIdentity identityWithoutSasToken = ConnectorIdentity.ofUser("test");
        currentIdentity.set(identityWithoutSasToken);
        assertThatThrownBy(inputFile::exists)
                .hasRootCauseInstanceOf(IllegalStateException.class)
                .hasRootCauseMessage("No SAS token provided for storage account: " + ACCOUNT);
        assertThat(httpClient.requestSignatures()).containsExactly("initial", "refreshed");

        currentIdentity.set(identity("restored"));
        assertThat(inputFile.exists()).isFalse();
        assertThat(httpClient.requestSignatures()).containsExactly("initial", "refreshed", "restored");
    }

    @Test
    void testDirectoryScopedSasTokenSkipsContainerRequests()
            throws IOException
    {
        List<String> requestPaths = new CopyOnWriteArrayList<>();
        HttpClient httpClient = request -> {
            requestPaths.add(request.getUrl().getPath());
            return Mono.just(new EmptyHttpResponse(request, 404, new HttpHeaders().set(HttpHeaderName.fromString("x-ms-error-code"), "PathNotFound")));
        };
        CountingIdentitySupplier identitySupplier = new CountingIdentitySupplier(Integer.MAX_VALUE);
        TrinoFileSystem fileSystem = createFileSystem(httpClient, identitySupplier);

        assertThat(fileSystem.directoryExists(LOCATION.parentDirectory().appendPath("directory"))).isEqualTo(Optional.of(false));
        assertThat(requestPaths).containsExactly("/container/directory", "/container/directory");
        assertThat(identitySupplier.invocationCount()).isEqualTo(2);
    }

    private TrinoFileSystem createFileSystem(HttpClient httpClient, Supplier<ConnectorIdentity> identitySupplier)
    {
        return new AzureFileSystem(
                httpClient,
                (_, next) -> next.process(),
                uploadExecutor,
                new TracingOptions(),
                new AzureAuthRefreshingSasToken(ImmutableMap.of(ACCOUNT, sasToken("initial")), identitySupplier),
                "core.windows.net",
                Optional.empty(),
                DataSize.of(4, MEGABYTE),
                WRITE_BLOCK_SIZE,
                1,
                WRITE_BLOCK_SIZE,
                false,
                new AzureUserDelegationKeys());
    }

    private static byte[] randomData()
    {
        byte[] data = new byte[toIntExact(WRITE_BLOCK_SIZE.toBytes() * 3)];
        ThreadLocalRandom.current().nextBytes(data);
        return data;
    }

    private static ConnectorIdentity identity(String signature)
    {
        return ConnectorIdentity.forUser("test")
                .withExtraCredentials(ImmutableMap.of(EXTRA_CREDENTIALS_AZURE_SAS_TOKEN_PREFIX + ACCOUNT, sasToken(signature)))
                .build();
    }

    private static String sasToken(String signature)
    {
        return "sv=2024-08-04&sp=rwdlac&sig=" + signature;
    }

    private static final class CountingIdentitySupplier
            implements Supplier<ConnectorIdentity>
    {
        private final int initialSasTokenInvocationCount;
        private final AtomicInteger invocationCount = new AtomicInteger();

        private CountingIdentitySupplier(int initialSasTokenInvocationCount)
        {
            this.initialSasTokenInvocationCount = initialSasTokenInvocationCount;
        }

        @Override
        public ConnectorIdentity get()
        {
            String signature = "refreshed";
            if (invocationCount.incrementAndGet() <= initialSasTokenInvocationCount) {
                signature = "initial";
            }
            return identity(signature);
        }

        public int invocationCount()
        {
            return invocationCount.get();
        }
    }

    private static final class RecordingHttpClient
            implements HttpClient
    {
        private final List<String> requestSignatures = new CopyOnWriteArrayList<>();

        @Override
        public Mono<HttpResponse> send(HttpRequest request)
        {
            requestSignatures.add(signature(request));
            if (request.getHttpMethod() == HttpMethod.HEAD) {
                return Mono.just(new EmptyHttpResponse(request, 404, new HttpHeaders().set(HttpHeaderName.fromString("x-ms-error-code"), "BlobNotFound")));
            }
            return Mono.just(new EmptyHttpResponse(request, 201, new HttpHeaders()
                    .set(HttpHeaderName.ETAG, "\"etag\"")
                    .set(HttpHeaderName.LAST_MODIFIED, "Wed, 01 Oct 2026 00:00:00 GMT")));
        }

        public List<String> requestSignatures()
        {
            return ImmutableList.copyOf(requestSignatures);
        }

        private static String signature(HttpRequest request)
        {
            return Splitter.on('&').splitToStream(request.getUrl().getQuery())
                    .filter(parameter -> parameter.startsWith("sig="))
                    .map(parameter -> parameter.substring("sig=".length()))
                    .collect(onlyElement());
        }
    }

    private static final class EmptyHttpResponse
            extends HttpResponse
    {
        private final int statusCode;
        private final HttpHeaders headers;

        private EmptyHttpResponse(HttpRequest request, int statusCode, HttpHeaders headers)
        {
            super(request);
            this.statusCode = statusCode;
            this.headers = headers;
        }

        @Override
        public int getStatusCode()
        {
            return statusCode;
        }

        @Override
        @SuppressWarnings("deprecation")
        public String getHeaderValue(String name)
        {
            return headers.getValue(name);
        }

        @Override
        public HttpHeaders getHeaders()
        {
            return headers;
        }

        @Override
        public Flux<ByteBuffer> getBody()
        {
            return Flux.empty();
        }

        @Override
        public Mono<byte[]> getBodyAsByteArray()
        {
            return Mono.just(new byte[0]);
        }

        @Override
        public Mono<String> getBodyAsString()
        {
            return Mono.just("");
        }

        @Override
        public Mono<String> getBodyAsString(Charset charset)
        {
            return Mono.just("");
        }
    }
}
