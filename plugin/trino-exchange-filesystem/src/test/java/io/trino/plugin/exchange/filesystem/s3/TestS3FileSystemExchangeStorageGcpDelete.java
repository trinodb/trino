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
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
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
    void testChunkedParallelDeleteAboveThousandBlobs()
            throws Exception
    {
        try (FakeGcsServer server = new FakeGcsServer();
                Storage storage = createStorage(server.baseUrl())) {
            ImmutableList.Builder<URI> directories = ImmutableList.builder();
            for (int dir = 0; dir < 12; dir++) {
                String dirPrefix = "exchange/dir-%02d/".formatted(dir);
                directories.add(URI.create("gs://bucket/" + dirPrefix));
                for (int file = 0; file < 100; file++) {
                    server.addObject("bucket", "%s0_%03d.data".formatted(dirPrefix, file));
                }
            }

            ListeningExecutorService executor = createExecutor(16);
            try {
                S3FileSystemExchangeStorageStats stats = new S3FileSystemExchangeStorageStats();
                deleteRecursivelyGcp(storage, executor, stats, directories.build()).get(30, SECONDS);

                assertThat(server.objects("bucket")).isEmpty();
                assertThat(server.listRequests.get()).isEqualTo(12);
                assertThat(server.batchRequests.get()).isEqualTo(12);
                assertThat(server.maxOpsPerBatch.get()).isEqualTo(100);
                shutdownAndAwait(executor);
                assertThat(stats.getDeleteRecursively().getFinished().getAllTime().snapshot().count()).isEqualTo(1);
                assertThat(stats.getDeleteRecursively().getFailed().getAllTime().snapshot().count()).isEqualTo(0);
            }
            finally {
                executor.shutdownNow();
            }
        }
    }

    @Test
    void testBoundedConcurrentListingAndBatchDeletion()
            throws Exception
    {
        CountDownLatch listBarrier = new CountDownLatch(16);
        CountDownLatch batchBarrier = new CountDownLatch(16);
        try (FakeGcsServer server = new FakeGcsServer(listBarrier, batchBarrier);
                Storage storage = createStorage(server.baseUrl())) {
            ImmutableList.Builder<URI> directories = ImmutableList.builder();
            for (int dir = 0; dir < 20; dir++) {
                String dirPrefix = "exchange/dir-%02d/".formatted(dir);
                directories.add(URI.create("gs://bucket/" + dirPrefix));
                for (int file = 0; file < 100; file++) {
                    server.addObject("bucket", "%s0_%03d.data".formatted(dirPrefix, file));
                }
            }

            ListeningExecutorService executor = createExecutor(24);
            try {
                S3FileSystemExchangeStorageStats stats = new S3FileSystemExchangeStorageStats();
                deleteRecursivelyGcp(storage, executor, stats, directories.build()).get(30, SECONDS);

                assertThat(listBarrier.getCount()).isEqualTo(0);
                assertThat(batchBarrier.getCount()).isEqualTo(0);
                assertThat(server.maxConcurrentLists.get()).isEqualTo(16);
                assertThat(server.maxConcurrentBatches.get()).isEqualTo(16);
                assertThat(server.objects("bucket")).isEmpty();
                assertThat(server.listRequests.get()).isEqualTo(20);
                assertThat(server.batchRequests.get()).isEqualTo(20);
                assertThat(server.maxOpsPerBatch.get()).isEqualTo(100);
            }
            finally {
                executor.shutdownNow();
            }
        }
    }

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

                // Overlapping prefixes should be deduplicated and dir-1/ must not match sibling prefix dir-10/
                deleteRecursivelyGcp(
                        storage,
                        executor,
                        stats,
                        ImmutableList.of(
                                URI.create("gs://bucket/exchange/dir-1/"),
                                URI.create("gs://bucket/exchange/dir-1/sub/")))
                        .get(30, SECONDS);
                assertThat(server.objects("bucket")).containsExactly("exchange/dir-10/keep.data");
                assertThat(server.totalDeleteOps.get()).isEqualTo(2);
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

            ListeningExecutorService executor = createExecutor(8);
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

    @Test
    void testPropagatesDroppedBatchConnection()
            throws Exception
    {
        try (FakeGcsServer server = new FakeGcsServer();
                Storage storage = createStorage(server.baseUrl())) {
            for (int i = 0; i < 300; i++) {
                server.addObject("bucket", "exchange/dir/file-%03d.data".formatted(i));
            }
            server.dropSecondBatch.set(true);

            ListeningExecutorService executor = createExecutor(4);
            try {
                S3FileSystemExchangeStorageStats stats = new S3FileSystemExchangeStorageStats();
                ListenableFuture<Void> future = deleteRecursivelyGcp(storage, executor, stats, ImmutableList.of(URI.create("gs://bucket/exchange/dir/")));

                assertThatThrownBy(() -> future.get(30, SECONDS))
                        .isInstanceOf(ExecutionException.class)
                        .cause()
                        .isInstanceOf(IOException.class)
                        .hasCauseInstanceOf(StorageException.class);
                assertThat(server.batchRequests.get()).isEqualTo(3);
                assertThat(server.objects("bucket")).hasSize(100);
                shutdownAndAwait(executor);
                assertThat(stats.getDeleteRecursively().getFailed().getAllTime().snapshot().count()).isEqualTo(1);
            }
            finally {
                executor.shutdownNow();
            }
        }
    }

    @Test
    void testShutdownDuringBatchDeletionCompletesAllBatches()
            throws Exception
    {
        CountDownLatch batchStarted = new CountDownLatch(1);
        CountDownLatch allowBatches = new CountDownLatch(1);
        try (FakeGcsServer server = new FakeGcsServer();
                Storage storage = createStorage(server.baseUrl())) {
            server.onBatchEntered = batchStarted;
            server.batchRelease = allowBatches;
            ImmutableList.Builder<URI> directories = ImmutableList.builder();
            for (int dir = 0; dir < 20; dir++) {
                String dirPrefix = "exchange/dir-%02d/".formatted(dir);
                directories.add(URI.create("gs://bucket/" + dirPrefix));
                for (int file = 0; file < 100; file++) {
                    server.addObject("bucket", "%s0_%03d.data".formatted(dirPrefix, file));
                }
            }

            ListeningExecutorService executor = createExecutor(16);
            try {
                S3FileSystemExchangeStorageStats stats = new S3FileSystemExchangeStorageStats();
                ListenableFuture<Void> future = deleteRecursivelyGcp(storage, executor, stats, directories.build());

                assertThat(batchStarted.await(5, SECONDS)).isTrue();
                executor.shutdown();
                allowBatches.countDown();

                future.get(30, SECONDS);
                assertThat(executor.awaitTermination(5, SECONDS)).isTrue();
                assertThat(server.objects("bucket")).isEmpty();
                assertThat(server.batchRequests.get()).isEqualTo(20);
                assertThat(stats.getDeleteRecursively().getFinished().getAllTime().snapshot().count()).isEqualTo(1);
            }
            finally {
                allowBatches.countDown();
                executor.shutdownNow();
            }
        }
    }

    @Test
    void testShutdownDuringListingFailsCleanly()
            throws Exception
    {
        CountDownLatch listStarted = new CountDownLatch(1);
        CountDownLatch allowLists = new CountDownLatch(1);
        try (FakeGcsServer server = new FakeGcsServer();
                Storage storage = createStorage(server.baseUrl())) {
            server.onListEntered = listStarted;
            server.listRelease = allowLists;
            server.addObject("bucket", "exchange/dir/a.data");

            ListeningExecutorService executor = createExecutor(4);
            try {
                S3FileSystemExchangeStorageStats stats = new S3FileSystemExchangeStorageStats();
                ListenableFuture<Void> future = deleteRecursivelyGcp(storage, executor, stats, ImmutableList.of(URI.create("gs://bucket/exchange/dir/")));

                assertThat(listStarted.await(5, SECONDS)).isTrue();
                executor.shutdown();
                allowLists.countDown();

                assertThatThrownBy(() -> future.get(30, SECONDS))
                        .isInstanceOf(ExecutionException.class)
                        .cause()
                        .isInstanceOf(IOException.class)
                        .hasCauseInstanceOf(RejectedExecutionException.class);
                assertThat(executor.awaitTermination(5, SECONDS)).isTrue();
                assertThat(server.batchRequests.get()).isEqualTo(0);
                assertThat(stats.getDeleteRecursively().getFailed().getAllTime().snapshot().count()).isEqualTo(1);
            }
            finally {
                allowLists.countDown();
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
        private final CountDownLatch listBarrier;
        private final CountDownLatch batchBarrier;

        private final Map<String, NavigableSet<String>> objectsByBucket = new ConcurrentHashMap<>();
        final Set<String> force404 = ConcurrentHashMap.newKeySet();
        final Set<String> force500 = ConcurrentHashMap.newKeySet();
        final Set<String> failListPrefix = ConcurrentHashMap.newKeySet();
        final AtomicBoolean dropSecondBatch = new AtomicBoolean();
        final AtomicInteger listRequests = new AtomicInteger();
        final AtomicInteger batchRequests = new AtomicInteger();
        final AtomicInteger maxOpsPerBatch = new AtomicInteger();
        final AtomicInteger totalDeleteOps = new AtomicInteger();
        final AtomicInteger inFlightLists = new AtomicInteger();
        final AtomicInteger maxConcurrentLists = new AtomicInteger();
        final AtomicInteger inFlightBatches = new AtomicInteger();
        final AtomicInteger maxConcurrentBatches = new AtomicInteger();
        volatile CountDownLatch onListEntered;
        volatile CountDownLatch listRelease;
        volatile CountDownLatch onBatchEntered;
        volatile CountDownLatch batchRelease;

        FakeGcsServer()
                throws IOException
        {
            this(null, null);
        }

        FakeGcsServer(CountDownLatch listBarrier, CountDownLatch batchBarrier)
                throws IOException
        {
            this.listBarrier = listBarrier;
            this.batchBarrier = batchBarrier;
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
            HttpResponse response;
            int active = inFlightLists.incrementAndGet();
            maxConcurrentLists.accumulateAndGet(active, Math::max);
            try {
                response = buildListResponse(exchange, bucket);
            }
            finally {
                // Decrement before writing response bytes so the client cannot observe completion and issue the next request first
                inFlightLists.decrementAndGet();
            }
            if (response != null) {
                sendResponse(exchange, response.status(), response.contentType(), response.body());
            }
        }

        private HttpResponse buildListResponse(HttpExchange exchange, String bucket)
        {
            CountDownLatch entered = onListEntered;
            if (entered != null) {
                entered.countDown();
            }
            CountDownLatch release = listRelease;
            if (release != null) {
                try {
                    if (!release.await(5, SECONDS)) {
                        return new HttpResponse(500, "application/json", "{\"error\":{\"code\":500,\"message\":\"List release gate timed out\"}}");
                    }
                }
                catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return null;
                }
            }
            if (listBarrier != null) {
                listBarrier.countDown();
                try {
                    if (!listBarrier.await(5, SECONDS)) {
                        return new HttpResponse(500, "application/json", "{\"error\":{\"code\":500,\"message\":\"List concurrency barrier timed out\"}}");
                    }
                }
                catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return null;
                }
            }

            Map<String, String> params = parseQuery(exchange.getRequestURI().getRawQuery());
            String prefix = params.getOrDefault("prefix", "");
            if (failListPrefix.contains(bucket + "/" + prefix)) {
                return new HttpResponse(500, "application/json", "{\"error\":{\"code\":500,\"message\":\"List failed\"}}");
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
            return new HttpResponse(200, "application/json", json.toString());
        }

        private void handleBatch(HttpExchange exchange)
                throws IOException
        {
            int batchNumber = batchRequests.incrementAndGet();
            HttpResponse response;
            int active = inFlightBatches.incrementAndGet();
            maxConcurrentBatches.accumulateAndGet(active, Math::max);
            try {
                response = buildBatchResponse(exchange, batchNumber);
            }
            finally {
                // Decrement before writing response bytes or closing the socket
                inFlightBatches.decrementAndGet();
            }
            if (response == null) {
                exchange.close();
                return;
            }
            sendResponse(exchange, response.status(), response.contentType(), response.body());
        }

        private HttpResponse buildBatchResponse(HttpExchange exchange, int batchNumber)
                throws IOException
        {
            CountDownLatch entered = onBatchEntered;
            if (entered != null) {
                entered.countDown();
            }
            CountDownLatch release = batchRelease;
            if (release != null) {
                try {
                    if (!release.await(5, SECONDS)) {
                        return new HttpResponse(500, "application/json", "{\"error\":{\"code\":500,\"message\":\"Batch release gate timed out\"}}");
                    }
                }
                catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return null;
                }
            }
            if (batchBarrier != null) {
                batchBarrier.countDown();
                try {
                    if (!batchBarrier.await(5, SECONDS)) {
                        return new HttpResponse(500, "application/json", "{\"error\":{\"code\":500,\"message\":\"Batch concurrency barrier timed out\"}}");
                    }
                }
                catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return null;
                }
            }

            String body = new String(exchange.getRequestBody().readAllBytes(), UTF_8);
            if (dropSecondBatch.get() && batchNumber == 2) {
                return null;
            }

            StringBuilder content = new StringBuilder();
            Matcher matcher = DELETE_REQUEST_LINE.matcher(body);
            int ops = 0;
            while (matcher.find()) {
                ops++;
                totalDeleteOps.incrementAndGet();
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
            return new HttpResponse(200, "multipart/mixed; boundary=" + BOUNDARY, content.toString());
        }

        private record HttpResponse(int status, String contentType, String body) {}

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
