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
package io.trino.filesystem.gcs;

import com.google.api.client.http.LowLevelHttpRequest;
import com.google.api.client.testing.http.MockHttpTransport;
import com.google.api.client.testing.http.MockLowLevelHttpRequest;
import com.google.api.client.testing.http.MockLowLevelHttpResponse;
import com.google.cloud.NoCredentials;
import com.google.cloud.ServiceOptions;
import com.google.cloud.http.HttpTransportOptions;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageOptions;
import com.google.common.base.Splitter;
import com.google.common.collect.ImmutableMap;
import io.trino.filesystem.FileIterator;
import io.trino.filesystem.Location;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.URLDecoder;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Optional;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.concurrent.atomic.AtomicInteger;

import static com.google.common.util.concurrent.MoreExecutors.newDirectExecutorService;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

final class TestGcsFileSystemListing
{
    @Test
    void testListFilesRespectsConfiguredPageSize()
            throws Exception
    {
        RecordingListTransport transport = new RecordingListTransport();
        for (int i = 0; i < 600; i++) {
            transport.addObject("dir/file_%04d.parquet".formatted(i));
        }

        try (Storage storage = createStorage(transport)) {
            GcsFileSystem fileSystem = fileSystem(storage, 250);
            FileIterator iterator = fileSystem.listFiles(Location.of("gs://bucket/dir"));
            int count = 0;
            while (iterator.hasNext()) {
                iterator.next();
                count++;
            }

            assertThat(count).isEqualTo(600);
            assertThat(transport.listRequests.get()).isEqualTo(3);
            assertThat(transport.requestedMaxResults).containsExactly(250, 250, 250);
        }
    }

    @Test
    void testDirectoryExistsUsesSmallProbeWithFullPageFallback()
            throws Exception
    {
        RecordingListTransport transport = new RecordingListTransport();
        for (int i = 0; i < 1000; i++) {
            transport.addObject("plain/file_%04d.parquet".formatted(i));
        }
        transport.addObject("placeholder_and_files/");
        for (int i = 0; i < 1000; i++) {
            transport.addObject("placeholder_and_files/file_%04d.parquet".formatted(i));
        }
        transport.addObject("only_placeholder/");
        transport.addObject("multi_placeholders/");
        for (int i = 0; i < 50; i++) {
            transport.addObject("multi_placeholders/sub_%02d/".formatted(i));
        }
        transport.addObject("multi_placeholders/sub_49/file.parquet");
        transport.addObject("empty_placeholders/");
        for (int i = 0; i < 50; i++) {
            transport.addObject("empty_placeholders/sub_%02d/".formatted(i));
        }

        try (Storage storage = createStorage(transport)) {
            GcsFileSystem fileSystem = fileSystem(storage, 1000);

            // Regular directory with 1,000 files fetches only 2 blobs in 1 RPC
            transport.resetCounts();
            assertThat(fileSystem.directoryExists(Location.of("gs://bucket/plain"))).contains(true);
            assertThat(transport.listRequests.get()).isEqualTo(1);
            assertThat(transport.requestedMaxResults).containsExactly(2);
            assertThat(transport.itemsReturned.get()).isEqualTo(2);

            // Directory with placeholder dir/ blob + 1,000 files fits in 1 RPC with pageSize=2
            transport.resetCounts();
            assertThat(fileSystem.directoryExists(Location.of("gs://bucket/placeholder_and_files/"))).contains(true);
            assertThat(transport.listRequests.get()).isEqualTo(1);
            assertThat(transport.requestedMaxResults).containsExactly(2);
            assertThat(transport.itemsReturned.get()).isEqualTo(2);

            // Directory with only a placeholder dir/ blob returns Optional.empty()
            transport.resetCounts();
            assertThat(fileSystem.directoryExists(Location.of("gs://bucket/only_placeholder"))).isEmpty();
            assertThat(transport.listRequests.get()).isEqualTo(1);
            assertThat(transport.requestedMaxResults).containsExactly(2);
            assertThat(transport.itemsReturned.get()).isEqualTo(1);

            // Placeholder-heavy directory falls back to full pageSize after the initial probe
            transport.resetCounts();
            assertThat(fileSystem.directoryExists(Location.of("gs://bucket/multi_placeholders"))).contains(true);
            assertThat(transport.listRequests.get()).isEqualTo(2);
            assertThat(transport.requestedMaxResults).containsExactly(2, 1000);
            assertThat(transport.itemsReturned.get()).isEqualTo(52);

            // Empty placeholder-heavy directory falls back to full pageSize and returns Optional.empty()
            transport.resetCounts();
            assertThat(fileSystem.directoryExists(Location.of("gs://bucket/empty_placeholders"))).isEmpty();
            assertThat(transport.listRequests.get()).isEqualTo(2);
            assertThat(transport.requestedMaxResults).containsExactly(2, 1000);
            assertThat(transport.itemsReturned.get()).isEqualTo(51);

            // Non-existent directory returns Optional.empty()
            transport.resetCounts();
            assertThat(fileSystem.directoryExists(Location.of("gs://bucket/missing"))).isEmpty();
            assertThat(transport.listRequests.get()).isEqualTo(1);
            assertThat(transport.requestedMaxResults).containsExactly(2);
            assertThat(transport.itemsReturned.get()).isEqualTo(0);

            // Explicit pageSize=1 is still respected by directoryExists
            GcsFileSystem pageSizeOneFileSystem = fileSystem(storage, 1);
            transport.resetCounts();
            assertThat(pageSizeOneFileSystem.directoryExists(Location.of("gs://bucket/placeholder_and_files"))).contains(true);
            assertThat(transport.listRequests.get()).isEqualTo(2);
            assertThat(transport.requestedMaxResults).containsExactly(1, 1);
            assertThat(transport.itemsReturned.get()).isEqualTo(2);
        }
    }

    private static GcsFileSystem fileSystem(Storage storage, int pageSize)
    {
        return new GcsFileSystem(newDirectExecutorService(), storage, 1024, 1024, pageSize, 100, Optional.empty());
    }

    private static Storage createStorage(MockHttpTransport transport)
    {
        return StorageOptions.newBuilder()
                .setProjectId("test")
                .setCredentials(NoCredentials.getInstance())
                .setRetrySettings(ServiceOptions.getNoRetrySettings())
                .setTransportOptions(HttpTransportOptions.newBuilder()
                        .setHttpTransportFactory(() -> transport)
                        .build())
                .build()
                .getService();
    }

    private static final class RecordingListTransport
            extends MockHttpTransport
    {
        final NavigableSet<String> objects = new ConcurrentSkipListSet<>();
        final AtomicInteger listRequests = new AtomicInteger();
        final AtomicInteger itemsReturned = new AtomicInteger();
        final List<Integer> requestedMaxResults = new ArrayList<>();

        void addObject(String name)
        {
            objects.add(name);
        }

        void resetCounts()
        {
            listRequests.set(0);
            itemsReturned.set(0);
            requestedMaxResults.clear();
        }

        @Override
        public LowLevelHttpRequest buildRequest(String method, String url)
        {
            assertThat(method).isEqualTo("GET");
            listRequests.incrementAndGet();
            Map<String, String> params = parseQuery(URI.create(url).getRawQuery());
            assertThat(params).containsKey("maxResults");
            String prefix = params.getOrDefault("prefix", "");
            int maxResults = Integer.parseInt(params.get("maxResults"));
            requestedMaxResults.add(maxResults);
            String pageToken = params.get("pageToken");
            String startKey = pageToken != null ? pageToken : prefix;
            NavigableSet<String> tail = startKey.isEmpty() ? objects : objects.tailSet(startKey, pageToken == null);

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
            itemsReturned.addAndGet(page.size());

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
                    json.append("{\"bucket\":\"bucket\",\"name\":\"").append(page.get(i))
                            .append("\",\"size\":\"100\",\"updated\":\"2026-01-01T00:00:00Z\"}");
                }
                json.append(']');
            }
            json.append('}');
            return new MockLowLevelHttpRequest(url)
                    .setResponse(new MockLowLevelHttpResponse()
                            .setContentType("application/json")
                            .setContent(json.toString()));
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
    }
}
