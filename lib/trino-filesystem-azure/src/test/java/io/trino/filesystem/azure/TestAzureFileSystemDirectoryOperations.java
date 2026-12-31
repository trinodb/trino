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

import com.azure.core.http.HttpHeaderName;
import com.azure.core.http.HttpHeaders;
import com.azure.core.http.HttpMethod;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystemException;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import reactor.core.publisher.Mono;

import java.io.IOException;
import java.net.URLDecoder;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.trino.filesystem.azure.AzureFileSystem.DELETE_BATCH_SIZE;
import static io.trino.filesystem.azure.TestingAzureFileSystem.ERROR_CODE_HEADER;
import static io.trino.filesystem.azure.TestingAzureFileSystem.createFileSystem;
import static io.trino.filesystem.azure.TestingAzureFileSystem.hierarchicalNamespaceDisabled;
import static io.trino.filesystem.azure.TestingAzureFileSystem.hierarchicalNamespaceEnabled;
import static io.trino.filesystem.azure.TestingAzureFileSystem.isAccessControlRequest;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Collections.synchronizedList;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
final class TestAzureFileSystemDirectoryOperations
{
    private static final Location ROOT = Location.of("abfs://container@account.dfs.core.windows.net/");
    private static final Location DIRECTORY = ROOT.appendPath("dir");

    private final ExecutorService executor = newCachedThreadPool(daemonThreadsNamed("test-azure-dir-ops-%s"));

    @AfterAll
    void tearDown()
    {
        executor.shutdownNow();
    }

    @Test
    void testListRequests()
            throws IOException
    {
        List<String> requests = new CopyOnWriteArrayList<>();
        AzureFileSystem fileSystem = recordingFileSystem(requests);
        assertThat(fileSystem.listFiles(DIRECTORY).hasNext()).isFalse();
        assertThat(fileSystem.listFiles(ROOT).hasNext()).isFalse();
        assertThat(fileSystem.listDirectories(DIRECTORY)).isEmpty();
        assertThat(requests).containsExactly(
                "HEAD /container/dir",
                "GET /container?resource=filesystem&directory=dir&recursive=true&upn=false",
                "GET /container?resource=filesystem&recursive=true&upn=false",
                "HEAD /container/dir",
                "GET /container?resource=filesystem&directory=dir&recursive=false&upn=false");
    }

    @Test
    void testCreateDirectoryRequests()
            throws IOException
    {
        List<String> requests = new CopyOnWriteArrayList<>();
        AzureFileSystem fileSystem = recordingFileSystem(requests);
        fileSystem.createDirectory(ROOT.appendPath("new"));
        fileSystem.createDirectory(DIRECTORY);
        assertThat(requests).containsExactly(
                "PUT /container/new?resource=directory",
                "PUT /container/dir?resource=directory",
                "HEAD /container/dir");
    }

    @Test
    void testDirectoryPropertiesRequests()
            throws IOException
    {
        List<String> requests = new CopyOnWriteArrayList<>();
        AzureFileSystem fileSystem = recordingFileSystem(requests);
        assertThat(fileSystem.directoryExists(DIRECTORY)).contains(true);
        fileSystem.renameDirectory(DIRECTORY, ROOT.appendPath("renamed"));
        fileSystem.deleteDirectory(ROOT.appendPath("renamed"));
        assertThat(requests).containsExactly(
                "HEAD /container/dir",
                "HEAD /container/dir",
                "PUT /container/renamed?mode=legacy",
                "HEAD /container/renamed",
                "DELETE /container/renamed?recursive=true");
    }

    @Test
    void testPropertiesNotFound()
            throws IOException
    {
        List<String> requests = new CopyOnWriteArrayList<>();
        AzureFileSystem fileSystem = recordingFileSystem(requests);
        for (String code : List.of("PathNotFound", "BlobNotFound")) {
            Location missing = ROOT.appendPath(code);
            assertThat(fileSystem.directoryExists(missing)).contains(false);
            fileSystem.deleteDirectory(missing);
            assertThat(requests).containsExactly("HEAD /container/" + code, "HEAD /container/" + code);
            requests.clear();
        }
        for (String code : List.of("ContainerNotFound", "FilesystemNotFound", "ResourceNotFound", "no-code")) {
            assertThatThrownBy(() -> fileSystem.deleteDirectory(ROOT.appendPath(code)))
                    .isInstanceOf(TrinoFileSystemException.class)
                    .hasMessageContaining(code);
            assertThat(requests).containsExactly("HEAD /container/" + code);
            requests.clear();
        }
    }

    @Test
    void testDeleteFlatDirectoryStreamsBatches()
            throws IOException
    {
        List<String> blobs = blobNames(DELETE_BATCH_SIZE * 2 + 1);
        List<String> deleted = synchronizedList(new ArrayList<>());
        AzureFileSystem fileSystem = flatFileSystem(blobs, deleted, Optional.empty());

        fileSystem.deleteDirectory(DIRECTORY);
        assertThat(deleted.stream().sorted().toList()).isEqualTo(blobs);
    }

    @Test
    void testDeleteFlatDirectoryStopsAfterFailingBatch()
    {
        List<String> blobs = blobNames(DELETE_BATCH_SIZE + 1);
        List<String> deleted = synchronizedList(new ArrayList<>());
        String forbidden = blobs.get(5);
        AzureFileSystem fileSystem = flatFileSystem(blobs, deleted, Optional.of(forbidden));

        assertThatThrownBy(() -> fileSystem.deleteDirectory(DIRECTORY))
                .isInstanceOf(TrinoFileSystemException.class)
                .hasMessageContaining(ROOT.appendPath(forbidden) + "=AuthorizationFailure (403)");
        assertThat(deleted.stream().sorted().toList()).isEqualTo(blobs.subList(0, DELETE_BATCH_SIZE));
    }

    private AzureFileSystem flatFileSystem(List<String> blobs, List<String> deleted, Optional<String> forbidden)
    {
        AtomicInteger offset = new AtomicInteger();
        return createFileSystem(request -> {
            if (isAccessControlRequest(request)) {
                return Mono.just(hierarchicalNamespaceDisabled(request));
            }
            if (request.getHttpMethod() == HttpMethod.GET) {
                String query = URLDecoder.decode(request.getUrl().getQuery(), UTF_8);
                assertThat(query.split("&")).contains("comp=list", "prefix=dir/");
                int start = offset.getAndAdd(500);
                int end = Math.min(start + 500, blobs.size());
                if (start > 0) {
                    assertThat(query.split("&")).contains("marker=" + start);
                }
                if (end == blobs.size() && start >= DELETE_BATCH_SIZE) {
                    assertThat(deleted).hasSizeGreaterThanOrEqualTo(DELETE_BATCH_SIZE);
                }
                String marker = end == blobs.size() ? "" : Integer.toString(end);
                String xml = listBlobsXml(blobs.subList(start, end), marker);
                return Mono.just(new TestHttpResponse(request, 200, new HttpHeaders().set(HttpHeaderName.CONTENT_TYPE, "application/xml"), xml));
            }
            assertThat(request.getHttpMethod()).isEqualTo(HttpMethod.DELETE);
            String path = URLDecoder.decode(request.getUrl().getPath(), UTF_8);
            assertThat(path).startsWith("/container/dir/");
            String blob = path.substring("/container/".length());
            deleted.add(blob);
            if (forbidden.filter(blob::equals).isPresent()) {
                return Mono.just(new TestHttpResponse(request, 403, new HttpHeaders().set(ERROR_CODE_HEADER, "AuthorizationFailure")));
            }
            return Mono.just(new TestHttpResponse(request, 202, new HttpHeaders()));
        }, executor);
    }

    private static List<String> blobNames(int count)
    {
        return IntStream.range(0, count)
                .mapToObj(index -> "dir/blob-%05d".formatted(index))
                .toList();
    }

    private static String listBlobsXml(List<String> names, String nextMarker)
    {
        StringBuilder xml = new StringBuilder("<EnumerationResults ContainerName=\"container\"><Blobs>");
        for (String name : names) {
            xml.append("<Blob><Name>").append(name).append("</Name><Properties>")
                    .append("<Last-Modified>Thu, 01 Oct 2026 00:00:00 GMT</Last-Modified>")
                    .append("<Content-Length>16</Content-Length></Properties></Blob>");
        }
        return xml.append("</Blobs><NextMarker>").append(nextMarker).append("</NextMarker></EnumerationResults>").toString();
    }

    private AzureFileSystem recordingFileSystem(List<String> requests)
    {
        return createFileSystem(request -> {
            if (isAccessControlRequest(request)) {
                return Mono.just(hierarchicalNamespaceEnabled(request));
            }
            String path = request.getUrl().getPath();
            String query = request.getUrl().getQuery();
            requests.add(request.getHttpMethod() + " " + path + (query == null ? "" : "?" + query));
            if (request.getHttpMethod() == HttpMethod.HEAD) {
                if (path.endsWith("NotFound")) {
                    return Mono.just(new TestHttpResponse(request, 404, new HttpHeaders().set(ERROR_CODE_HEADER, path.substring(path.lastIndexOf('/') + 1))));
                }
                if (path.endsWith("/no-code")) {
                    return Mono.just(new TestHttpResponse(request, 404, new HttpHeaders()));
                }
                return Mono.just(new TestHttpResponse(request, 200, new HttpHeaders()
                        .set(HttpHeaderName.fromString("x-ms-meta-hdi_isfolder"), "true")
                        .set(HttpHeaderName.fromString("x-ms-resource-type"), "directory")));
            }
            if (request.getHttpMethod() == HttpMethod.GET) {
                return Mono.just(new TestHttpResponse(request, 200, new HttpHeaders().set(HttpHeaderName.CONTENT_TYPE, "application/json"), "{\"paths\":[]}"));
            }
            if (request.getHttpMethod() == HttpMethod.DELETE) {
                return Mono.just(new TestHttpResponse(request, 200, new HttpHeaders()));
            }
            if (request.getHttpMethod() == HttpMethod.PUT) {
                if (path.equals("/container/dir")) {
                    return Mono.just(new TestHttpResponse(request, 409, new HttpHeaders().set(ERROR_CODE_HEADER, "PathAlreadyExists")));
                }
                return Mono.just(new TestHttpResponse(request, 201, new HttpHeaders()
                        .set(HttpHeaderName.ETAG, "\"0x1\"")
                        .set(HttpHeaderName.LAST_MODIFIED, "Thu, 01 Oct 2026 00:00:00 GMT")));
            }
            throw new AssertionError("Unexpected request: " + request.getUrl());
        }, executor);
    }
}
