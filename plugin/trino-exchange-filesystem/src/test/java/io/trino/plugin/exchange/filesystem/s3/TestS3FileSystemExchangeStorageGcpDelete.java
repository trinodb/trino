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
package io.trino.plugin.exchange.filesystem.s3;

import com.google.cloud.NoCredentials;
import com.google.cloud.ServiceOptions;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageException;
import com.google.cloud.storage.StorageOptions;
import com.google.common.base.Splitter;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.ListeningExecutorService;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URLDecoder;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static com.google.common.util.concurrent.MoreExecutors.listeningDecorator;
import static io.airlift.concurrent.Threads.threadsNamed;
import static io.trino.plugin.exchange.filesystem.s3.S3FileSystemExchangeStorage.deleteRecursivelyGcp;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestS3FileSystemExchangeStorageGcpDelete
{
    private static final Pattern LIST_PATH = Pattern.compile("/b/([^/]+)/o$");
    private static final Pattern DELETE_REQUEST_LINE = Pattern.compile("^DELETE \\S*/b/([^/]+)/o/([^?\\s]+)", Pattern.MULTILINE);
    private static final String BOUNDARY = "batch_boundary";

    @Test
    void testEmptyDirectoriesAndZeroBlobs()
            throws Exception
    {
        try (FakeGcsServer server = new FakeGcsServer();
                Storage storage = createStorage(server.baseUrl())) {
            ListeningExecutorService executor = createExecutor(4);
            try {
                S3FileSystemExchangeStorageStats stats = new S3FileSystemExchangeStorageStats();

                deleteRecursivelyGcp(storage, executor, stats, ImmutableList.of()).get(30, SECONDS);
                assertThat(server.listRequests.get()).isEqualTo(0);
                assertThat(server.batchRequests.get()).isEqualTo(0);

                List<URI> emptyDirectories = ImmutableList.of(
                        URI.create("gs://bucket/empty-1/"),
                        URI.create("gs://bucket/empty-2/"));
                deleteRecursivelyGcp(storage, executor, stats, emptyDirectories).get(30, SECONDS);
                assertThat(server.listRequests.get()).isEqualTo(2);
                assertThat(server.batchRequests.get()).isEqualTo(0);
                shutdownAndAwait(executor);
                assertThat(stats.getDeleteRecursively().getFinished().getAllTime().snapshot().count()).isEqualTo(2);
                assertThat(stats.getDeleteRecursively().getFailed().getAllTime().snapshot().count()).isEqualTo(0);
            }
            finally {
                executor.shutdownNow();
            }
        }
    }

    @Test
    void testDirectoryPrefixIsolationAndFileUriRejection()
            throws Exception
    {
        try (FakeGcsServer server = new FakeGcsServer();
                Storage storage = createStorage(server.baseUrl())) {
            server.addObject("bucket", "exchange/dir-1/a.data");
            server.addObject("bucket", "exchange/dir-1/sub/b.data");
            server.addObject("bucket", "exchange/dir-10/keep.data");

            ListeningExecutorService executor = createExecutor(4);
            try {
                S3FileSystemExchangeStorageStats stats = new S3FileSystemExchangeStorageStats();

                // File URI without trailing slash must be rejected eagerly
                assertThatThrownBy(() -> deleteRecursivelyGcp(storage, executor, stats, ImmutableList.of(URI.create("gs://bucket/exchange/dir-1"))))
                        .isInstanceOf(IllegalArgumentException.class)
                        .hasMessageContaining("file uri");
                assertThat(server.listRequests.get()).isEqualTo(0);

                // dir-1/ must not match sibling prefix dir-10/
                deleteRecursivelyGcp(storage, executor, stats, ImmutableList.of(URI.create("gs://bucket/exchange/dir-1/"))).get(30, SECONDS);
                assertThat(server.objects("bucket")).containsExactly("exchange/dir-10/keep.data");
            }
            finally {
                executor.shutdownNow();
            }
        }
    }

    @Test
    void testMultipleBuckets()
            throws Exception
    {
        try (FakeGcsServer server = new FakeGcsServer();
                Storage storage = createStorage(server.baseUrl())) {
            server.addObject("bucket-a", "exchange/dir/a.data");
            server.addObject("bucket-a", "exchange/other/keep.data");
            server.addObject("bucket-b", "exchange/dir/b.data");
            server.addObject("bucket-b", "exchange/other/keep.data");

            ListeningExecutorService executor = createExecutor(4);
            try {
                S3FileSystemExchangeStorageStats stats = new S3FileSystemExchangeStorageStats();
                deleteRecursivelyGcp(
                        storage,
                        executor,
                        stats,
                        ImmutableList.of(
                                URI.create("gs://bucket-a/exchange/dir/"),
                                URI.create("gs://bucket-b/exchange/dir/")))
                        .get(30, SECONDS);

                assertThat(server.objects("bucket-a")).containsExactly("exchange/other/keep.data");
                assertThat(server.objects("bucket-b")).containsExactly("exchange/other/keep.data");
            }
            finally {
                executor.shutdownNow();
            }
        }
    }

    @Test
    void testMultiPageDirectoryListing()
            throws Exception
    {
        try (FakeGcsServer server = new FakeGcsServer();
                Storage storage = createStorage(server.baseUrl())) {
            for (int i = 0; i < 1050; i++) {
                server.addObject("bucket", "exchange/large/0_%04d.data".formatted(i));
            }

            ListeningExecutorService executor = createExecutor(4);
            try {
                S3FileSystemExchangeStorageStats stats = new S3FileSystemExchangeStorageStats();
                deleteRecursivelyGcp(storage, executor, stats, ImmutableList.of(URI.create("gs://bucket/exchange/large/"))).get(30, SECONDS);

                assertThat(server.objects("bucket")).isEmpty();
                assertThat(server.listRequests.get()).isEqualTo(2);
                assertThat(server.batchRequests.get()).isEqualTo(11);
                assertThat(server.maxOpsPerBatch.get()).isEqualTo(100);
            }
            finally {
                executor.shutdownNow();
            }
        }
    }

    @Test
    void testToleratesNotFoundDuringBatchDelete()
            throws Exception
    {
        try (FakeGcsServer server = new FakeGcsServer();
                Storage storage = createStorage(server.baseUrl())) {
            server.addObject("bucket", "exchange/dir/present.data");
            server.addObject("bucket", "exchange/dir/already-deleted.data");
            server.force404.add("bucket/exchange/dir/already-deleted.data");

            ListeningExecutorService executor = createExecutor(4);
            try {
                S3FileSystemExchangeStorageStats stats = new S3FileSystemExchangeStorageStats();
                deleteRecursivelyGcp(storage, executor, stats, ImmutableList.of(URI.create("gs://bucket/exchange/dir/"))).get(30, SECONDS);

                assertThat(server.objects("bucket")).containsExactly("exchange/dir/already-deleted.data");
                assertThat(server.batchRequests.get()).isEqualTo(1);
            }
            finally {
                executor.shutdownNow();
            }
        }
    }

    @Test
    void testPropagatesBatchItemError()
            throws Exception
    {
        try (FakeGcsServer server = new FakeGcsServer();
                Storage storage = createStorage(server.baseUrl())) {
            for (int i = 0; i < 250; i++) {
                server.addObject("bucket", "exchange/dir/file-%03d.data".formatted(i));
            }
            server.force500.add("bucket/exchange/dir/file-150.data");

            ListeningExecutorService executor = createExecutor(4);
            try {
                S3FileSystemExchangeStorageStats stats = new S3FileSystemExchangeStorageStats();
                ListenableFuture<Void> future = deleteRecursivelyGcp(storage, executor, stats, ImmutableList.of(URI.create("gs://bucket/exchange/dir/")));

                assertThatThrownBy(() -> future.get(30, SECONDS))
                        .isInstanceOf(ExecutionException.class)
                        .cause()
                        .isInstanceOf(IOException.class)
                        .hasCauseInstanceOf(StorageException.class)
                        .hasMessageContaining("Internal Server Error");
                assertThat(server.objects("bucket")).containsExactly("exchange/dir/file-150.data");
                assertThat(server.batchRequests.get()).isEqualTo(3);
                shutdownAndAwait(executor);
                assertThat(stats.getDeleteRecursively().getFailed().getAllTime().snapshot().count()).isEqualTo(1);
            }
            finally {
                executor.shutdownNow();
            }
        }
    }

    @Test
    void testPropagatesListError()
            throws Exception
    {
        try (FakeGcsServer server = new FakeGcsServer();
                Storage storage = createStorage(server.baseUrl())) {
            server.addObject("bucket", "exchange/good/a.data");
            server.failListPrefix.add("bucket/exchange/bad/");

            ListeningExecutorService executor = createExecutor(4);
            try {
                S3FileSystemExchangeStorageStats stats = new S3FileSystemExchangeStorageStats();
                ListenableFuture<Void> future = deleteRecursivelyGcp(
                        storage,
                        executor,
                        stats,
                        ImmutableList.of(
                                URI.create("gs://bucket/exchange/good/"),
                                URI.create("gs://bucket/exchange/bad/")));

                assertThatThrownBy(() -> future.get(30, SECONDS))
                        .isInstanceOf(ExecutionException.class)
                        .cause()
                        .isInstanceOf(IOException.class)
                        .hasCauseInstanceOf(StorageException.class)
                        .hasMessageContaining("List failed");
                shutdownAndAwait(executor);
                assertThat(stats.getDeleteRecursively().getFailed().getAllTime().snapshot().count()).isEqualTo(1);
                assertThat(server.batchRequests.get()).isEqualTo(0);
            }
            finally {
                executor.shutdownNow();
            }
        }
    }

    private static void shutdownAndAwait(ExecutorService executor)
            throws InterruptedException
    {
        executor.shutdown();
        assertThat(executor.awaitTermination(5, SECONDS)).isTrue();
    }

    private static ListeningExecutorService createExecutor(int threads)
    {
        return listeningDecorator(Executors.newFixedThreadPool(threads, threadsNamed("test-gcs-delete-%s")));
    }

    private static Storage createStorage(String host)
    {
        return StorageOptions.newBuilder()
                .setHost(host)
                .setProjectId("test")
                .setCredentials(NoCredentials.getInstance())
                .setRetrySettings(ServiceOptions.getNoRetrySettings())
                .build()
                .getService();
    }

    private static final class FakeGcsServer
            implements AutoCloseable
    {
        private final HttpServer server;
        private final ExecutorService executor;

        private final Map<String, NavigableSet<String>> objectsByBucket = new ConcurrentHashMap<>();
        final Set<String> force404 = ConcurrentHashMap.newKeySet();
        final Set<String> force500 = ConcurrentHashMap.newKeySet();
        final Set<String> failListPrefix = ConcurrentHashMap.newKeySet();
        final AtomicInteger listRequests = new AtomicInteger();
        final AtomicInteger batchRequests = new AtomicInteger();
        final AtomicInteger maxOpsPerBatch = new AtomicInteger();

        FakeGcsServer()
                throws IOException
        {
            this.executor = Executors.newVirtualThreadPerTaskExecutor();
            this.server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 128);
            this.server.setExecutor(executor);
            this.server.createContext("/", this::handle);
            this.server.start();
        }

        void addObject(String bucket, String name)
        {
            objects(bucket).add(name);
        }

        NavigableSet<String> objects(String bucket)
        {
            return objectsByBucket.computeIfAbsent(bucket, _ -> new ConcurrentSkipListSet<>());
        }

        String baseUrl()
        {
            return "http://" + server.getAddress().getHostString() + ":" + server.getAddress().getPort();
        }

        private void handle(HttpExchange exchange)
                throws IOException
        {
            String path = exchange.getRequestURI().getPath();
            Matcher listMatcher = LIST_PATH.matcher(path);
            if ("GET".equals(exchange.getRequestMethod()) && listMatcher.find()) {
                handleList(exchange, URLDecoder.decode(listMatcher.group(1), UTF_8));
            }
            else if ("POST".equals(exchange.getRequestMethod()) && path.endsWith("/batch/storage/v1")) {
                handleBatch(exchange);
            }
            else {
                sendResponse(exchange, 404, "application/json", "{\"error\":{\"code\":404,\"message\":\"Not Found\"}}");
            }
        }

        private void handleList(HttpExchange exchange, String bucket)
                throws IOException
        {
            listRequests.incrementAndGet();
            Map<String, String> params = parseQuery(exchange.getRequestURI().getRawQuery());
            String prefix = params.getOrDefault("prefix", "");
            if (failListPrefix.contains(bucket + "/" + prefix)) {
                sendResponse(exchange, 500, "application/json", "{\"error\":{\"code\":500,\"message\":\"List failed\"}}");
                return;
            }

            int maxResults = Integer.parseInt(params.getOrDefault("maxResults", "1000"));
            String pageToken = params.get("pageToken");
            String startKey = pageToken != null ? pageToken : prefix;
            NavigableSet<String> bucketObjects = objects(bucket);
            NavigableSet<String> tail = startKey.isEmpty() ? bucketObjects : bucketObjects.tailSet(startKey, pageToken == null);

            List<String> page = new ArrayList<>();
            String nextPageToken = null;
            for (String obj : tail) {
                if (!prefix.isEmpty() && !obj.startsWith(prefix)) {
                    break;
                }
                if (page.size() < maxResults) {
                    page.add(obj);
                }
                else {
                    nextPageToken = page.getLast();
                    break;
                }
            }

            StringBuilder json = new StringBuilder();
            json.append("{\"kind\":\"storage#objects\"");
            if (nextPageToken != null) {
                json.append(",\"nextPageToken\":\"").append(nextPageToken).append("\"");
            }
            if (!page.isEmpty()) {
                json.append(",\"items\":[");
                for (int i = 0; i < page.size(); i++) {
                    if (i > 0) {
                        json.append(',');
                    }
                    json.append("{\"bucket\":\"").append(bucket)
                            .append("\",\"name\":\"").append(page.get(i))
                            .append("\",\"size\":\"100\",\"updated\":\"2026-01-01T00:00:00Z\"}");
                }
                json.append(']');
            }
            json.append('}');
            sendResponse(exchange, 200, "application/json", json.toString());
        }

        private void handleBatch(HttpExchange exchange)
                throws IOException
        {
            batchRequests.incrementAndGet();
            String body = new String(exchange.getRequestBody().readAllBytes(), UTF_8);
            StringBuilder content = new StringBuilder();
            Matcher matcher = DELETE_REQUEST_LINE.matcher(body);
            int ops = 0;
            while (matcher.find()) {
                ops++;
                String bucket = URLDecoder.decode(matcher.group(1), UTF_8);
                String name = URLDecoder.decode(matcher.group(2), UTF_8);
                String key = bucket + "/" + name;
                content.append("--").append(BOUNDARY).append("\r\n")
                        .append("Content-Type: application/http\r\n\r\n");
                if (force500.contains(key)) {
                    content.append(errorSubResponse(500, "Internal Server Error"));
                }
                else if (force404.contains(key) || !objects(bucket).remove(name)) {
                    content.append(errorSubResponse(404, "Not Found"));
                }
                else {
                    content.append(subResponse("204 No Content", ""));
                }
            }
            maxOpsPerBatch.accumulateAndGet(ops, Math::max);
            content.append("--").append(BOUNDARY).append("--\r\n");
            sendResponse(exchange, 200, "multipart/mixed; boundary=" + BOUNDARY, content.toString());
        }

        private static void sendResponse(HttpExchange exchange, int status, String contentType, String body)
                throws IOException
        {
            byte[] bytes = body.getBytes(UTF_8);
            exchange.getResponseHeaders().set("Content-Type", contentType);
            exchange.sendResponseHeaders(status, bytes.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(bytes);
            }
        }

        private static Map<String, String> parseQuery(String query)
        {
            if (query == null || query.isEmpty()) {
                return ImmutableMap.of();
            }
            ImmutableMap.Builder<String, String> result = ImmutableMap.builder();
            for (String pair : Splitter.on('&').split(query)) {
                int idx = pair.indexOf('=');
                if (idx >= 0) {
                    result.put(URLDecoder.decode(pair.substring(0, idx), UTF_8), URLDecoder.decode(pair.substring(idx + 1), UTF_8));
                }
            }
            return result.buildOrThrow();
        }

        private static String errorSubResponse(int code, String reason)
        {
            return subResponse(code + " " + reason, "{\"error\":{\"code\":%d,\"message\":\"%s\"}}".formatted(code, reason));
        }

        private static String subResponse(String status, String body)
        {
            return "HTTP/1.1 " + status + "\r\n" +
                    "Content-Type: application/json\r\n" +
                    "Content-Length: " + body.length() + "\r\n\r\n" +
                    body + "\r\n";
        }

        @Override
        public void close()
        {
            server.stop(0);
            executor.shutdownNow();
        }
    }
}
