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
package io.trino.operator;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableListMultimap;
import io.airlift.http.client.HttpStatus;
import io.airlift.http.client.ResponseTooLargeException;
import io.airlift.http.client.testing.TestingHttpClient;
import io.airlift.http.client.testing.TestingResponse;
import io.airlift.slice.Slice;
import io.airlift.units.Duration;
import io.trino.sql.planner.runtimeconstraint.PartitionedBloomPayload;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintId;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintSnapshotReference;
import io.trino.sql.planner.runtimeconstraint.SplitBlockBloomFilterBuilder;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.util.Arrays;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicInteger;

import static io.airlift.http.client.HeaderNames.CONTENT_LENGTH;
import static io.airlift.http.client.HttpStatus.GONE;
import static io.airlift.http.client.HttpStatus.NOT_FOUND;
import static io.airlift.http.client.HttpStatus.OK;
import static io.airlift.http.client.HttpStatus.SERVICE_UNAVAILABLE;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.planner.runtimeconstraint.SplitBlockBloomFilter.BLOCK_BYTES;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

final class TestHttpRuntimeConstraintPayloadLoader
{
    private static final URI LOCATION = URI.create("http://coordinator/v1/runtimeconstraint/query/join/1");
    private static final int MAX_ATTEMPTS = 3;
    private static final PartitionedBloomPayload PAYLOAD = bloomFilter();
    private static final Slice ENCODED = PAYLOAD.encode();

    @Test
    void testFetchesPayloadAfterTransientFailure()
    {
        AtomicInteger requests = new AtomicInteger();
        try (ScheduledExecutorService retryExecutor = newSingleThreadScheduledExecutor();
                TestingHttpClient client = new TestingHttpClient(request -> {
                    assertThat(request.getUri()).isEqualTo(LOCATION);
                    if (requests.incrementAndGet() == 1) {
                        return response(SERVICE_UNAVAILABLE, new byte[0]);
                    }
                    return response(OK, ENCODED.getBytes());
                })) {
            assertThat(loader(client, retryExecutor).load(reference(ENCODED.length())))
                    .succeedsWithin(10, SECONDS)
                    .isEqualTo(PAYLOAD);
            assertThat(requests).hasValue(2);
        }
    }

    @Test
    void testUnavailablePayloadFails()
    {
        // a payload the coordinator released fails at once; other failures fail once the retries are exhausted
        assertFails(NOT_FOUND, 1);
        assertFails(GONE, 1);
        assertFails(SERVICE_UNAVAILABLE, MAX_ATTEMPTS);
        // a body that ends early, as when the connection drops, is fetched again
        assertFails(OK, MAX_ATTEMPTS);
        // the coordinator sends the same body on every attempt, so one that does not decode, one longer than the reference
        // names, and one the HTTP client refuses as too large fail at once
        assertFails(1, _ -> response(OK, new byte[ENCODED.length()]));
        assertFails(1, _ -> new TestingResponse(OK, ImmutableListMultimap.of(CONTENT_LENGTH, Integer.toString(ENCODED.length() + 1)), ENCODED.getBytes()));
        assertFails(1, _ -> {
            throw new ResponseTooLargeException("Buffering capacity 1024 exceeded");
        });
    }

    @Test
    void testOversizedPayloadFails()
    {
        AtomicInteger requests = new AtomicInteger();
        byte[] oversized = Arrays.copyOf(ENCODED.getBytes(), ENCODED.length() + Long.BYTES);
        try (ScheduledExecutorService retryExecutor = newSingleThreadScheduledExecutor();
                TestingHttpClient client = new TestingHttpClient(_ -> {
                    requests.incrementAndGet();
                    return response(OK, oversized);
                })) {
            HttpRuntimeConstraintPayloadLoader loader = loader(client, retryExecutor);
            // a body larger than its reference names is not read past that size, and is not fetched again
            assertThat(loader.load(reference(ENCODED.length()))).failsWithin(10, SECONDS);
            assertThat(requests).hasValue(1);

            // a reference larger than the Bloom filter budget is refused without a request
            assertThat(loader.load(reference(oversized.length))).failsWithin(10, SECONDS);
            assertThat(requests).hasValue(1);
        }
    }

    private static void assertFails(HttpStatus status, int expectedRequests)
    {
        assertFails(expectedRequests, _ -> response(status, new byte[0]));
    }

    private static void assertFails(int expectedRequests, TestingHttpClient.Processor processor)
    {
        AtomicInteger requests = new AtomicInteger();
        try (ScheduledExecutorService retryExecutor = newSingleThreadScheduledExecutor();
                TestingHttpClient client = new TestingHttpClient(request -> {
                    requests.incrementAndGet();
                    return processor.handle(request);
                })) {
            assertThat(loader(client, retryExecutor).load(reference(ENCODED.length()))).failsWithin(10, SECONDS);
            assertThat(requests).hasValue(expectedRequests);
        }
    }

    private static HttpRuntimeConstraintPayloadLoader loader(TestingHttpClient client, ScheduledExecutorService retryExecutor)
    {
        // the budget admits the payload, but not a single byte more
        return new HttpRuntimeConstraintPayloadLoader(client, TESTING_TYPE_MANAGER, retryExecutor, ENCODED.length(), MAX_ATTEMPTS, new Duration(1, MILLISECONDS));
    }

    private static RuntimeConstraintSnapshotReference reference(long payloadSizeInBytes)
    {
        return RuntimeConstraintSnapshotReference.finalSnapshot(new RuntimeConstraintId("join"), 0, 1, LOCATION, payloadSizeInBytes);
    }

    private static TestingResponse response(HttpStatus status, byte[] body)
    {
        return new TestingResponse(status, ImmutableListMultimap.of(), body);
    }

    private static PartitionedBloomPayload bloomFilter()
    {
        SplitBlockBloomFilterBuilder builder = new SplitBlockBloomFilterBuilder(BLOCK_BYTES);
        builder.insert(new long[] {13}, 1);
        return PartitionedBloomPayload.ofPartition(2, ImmutableList.of(BIGINT), 1, builder.build());
    }
}
