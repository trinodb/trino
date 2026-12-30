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
package io.trino.server.protocol.spooling;

import com.google.common.collect.ImmutableMap;
import io.airlift.jaxrs.testing.MockUriInfo;
import io.airlift.slice.Slice;
import io.trino.node.InternalNode;
import io.trino.node.TestingInternalNodeManager;
import io.trino.server.protocol.spooling.SpoolingConfig.SegmentRetrievalMode;
import io.trino.spi.NodeVersion;
import io.trino.spi.spool.SpooledLocation;
import io.trino.spi.spool.SpooledLocation.DirectLocation;
import io.trino.spi.spool.SpooledSegmentHandle;
import io.trino.spi.spool.SpoolingContext;
import io.trino.spi.spool.SpoolingManager;
import jakarta.ws.rs.BadRequestException;
import jakarta.ws.rs.ServiceUnavailableException;
import jakarta.ws.rs.core.Response;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.URI;
import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.server.protocol.spooling.SpoolingConfig.SegmentRetrievalMode.COORDINATOR_PROXY;
import static io.trino.server.protocol.spooling.SpoolingConfig.SegmentRetrievalMode.COORDINATOR_STORAGE_REDIRECT;
import static io.trino.server.protocol.spooling.SpoolingConfig.SegmentRetrievalMode.STORAGE;
import static io.trino.server.protocol.spooling.SpoolingConfig.SegmentRetrievalMode.WORKER_PROXY;
import static jakarta.ws.rs.core.HttpHeaders.CONTENT_ENCODING;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TestCoordinatorSegmentResource
{
    @Test
    void testWorkerProxyValidatesHandleBeforeRedirect()
            throws Exception
    {
        InternalNode worker = new InternalNode("worker-1", "w1", URI.create("http://10.0.0.1:8081"), NodeVersion.UNKNOWN, false);
        TestingInternalNodeManager nodeManager = TestingInternalNodeManager.createDefault(worker);
        CoordinatorSegmentResource resource = new CoordinatorSegmentResource(new FixedEncodingSpoolingManager("json+zstd"), config(WORKER_PROXY), nodeManager);

        Response response = resource.download(
                MockUriInfo.from("http://coordinator:8080/v1/spooled/download/abc123-_="),
                "abc123-_=",
                new EmptyHttpHeaders());
        assertThat(response.getStatus()).isEqualTo(303);
        assertThat(response.getLocation()).isEqualTo(URI.create("http://10.0.0.1:8081/v1/spooled/download/abc123-_="));

        Response queryResponse = resource.download(
                MockUriInfo.from("http://coordinator:8080/v1/spooled/download/abc123?foo=bar"),
                "abc123",
                new EmptyHttpHeaders());
        assertThat(queryResponse.getStatus()).isEqualTo(303);
        assertThat(queryResponse.getLocation()).isEqualTo(URI.create("http://10.0.0.1:8081/v1/spooled/download/abc123?foo=bar"));

        CoordinatorSegmentResource invalidHandleResource = new CoordinatorSegmentResource(
                new FixedEncodingSpoolingManager("json+zstd")
                {
                    @Override
                    public SpooledSegmentHandle handle(Slice identifier, Map<String, List<String>> headers)
                    {
                        throw new BadRequestException("Invalid segment identifier");
                    }
                },
                config(WORKER_PROXY),
                nodeManager);
        assertThatThrownBy(() -> invalidHandleResource.download(
                MockUriInfo.from("http://coordinator:8080/v1/spooled/download/invalid"),
                "invalid",
                new EmptyHttpHeaders()))
                .isInstanceOf(BadRequestException.class)
                .hasMessage("Invalid segment identifier");
    }

    @Test
    void testWorkerProxyBracketsIpv6Host()
            throws Exception
    {
        InternalNode ipv6Worker = new InternalNode("worker-v6", "w-v6", URI.create("http://[2001:db8::1]:8081"), NodeVersion.UNKNOWN, false);
        TestingInternalNodeManager nodeManager = TestingInternalNodeManager.createDefault(ipv6Worker);
        CoordinatorSegmentResource resource = new CoordinatorSegmentResource(new FixedEncodingSpoolingManager("json+zstd"), config(WORKER_PROXY), nodeManager);

        Response response = resource.download(
                MockUriInfo.from("http://coordinator:8080/v1/spooled/download/abc123"),
                "abc123",
                new EmptyHttpHeaders());
        assertThat(response.getStatus()).isEqualTo(303);
        assertThat(response.getLocation()).isEqualTo(URI.create("http://[2001:db8::1]:8081/v1/spooled/download/abc123"));

        Response queryResponse = resource.download(
                MockUriInfo.from("http://coordinator:8080/v1/spooled/download/abc123?foo=bar"),
                "abc123",
                new EmptyHttpHeaders());
        assertThat(queryResponse.getStatus()).isEqualTo(303);
        assertThat(queryResponse.getLocation()).isEqualTo(URI.create("http://[2001:db8::1]:8081/v1/spooled/download/abc123?foo=bar"));
    }

    @Test
    void testCoordinatorProxyIdentityEncodingForCompressedSegmentsOnly()
            throws Exception
    {
        for (String encoding : List.of("json+zstd", "json+lz4")) {
            CoordinatorSegmentResource resource = new CoordinatorSegmentResource(
                    new FixedEncodingSpoolingManager(encoding),
                    config(COORDINATOR_PROXY),
                    TestingInternalNodeManager.createDefault());
            Response response = resource.download(
                    MockUriInfo.from("http://coordinator:8080/v1/spooled/download/seg1"),
                    "seg1",
                    new EmptyHttpHeaders());
            assertThat(response.getStatus()).isEqualTo(200);
            assertThat(response.getHeaderString(CONTENT_ENCODING)).isEqualTo("identity");
        }

        CoordinatorSegmentResource resource = new CoordinatorSegmentResource(
                new FixedEncodingSpoolingManager("json"),
                config(COORDINATOR_PROXY),
                TestingInternalNodeManager.createDefault());
        Response response = resource.download(
                MockUriInfo.from("http://coordinator:8080/v1/spooled/download/seg1"),
                "seg1",
                new EmptyHttpHeaders());
        assertThat(response.getStatus()).isEqualTo(200);
        assertThat(response.getHeaderString(CONTENT_ENCODING)).isNull();
    }

    @Test
    void testStorageAndCoordinatorStorageRedirectModes()
            throws Exception
    {
        CoordinatorSegmentResource storageResource = new CoordinatorSegmentResource(
                new RejectingHandleSpoolingManager(),
                config(STORAGE),
                TestingInternalNodeManager.createDefault());
        assertThatThrownBy(() -> storageResource.download(
                MockUriInfo.from("http://coordinator:8080/v1/spooled/download/seg1"),
                "seg1",
                new EmptyHttpHeaders()))
                .isInstanceOf(ServiceUnavailableException.class);

        CoordinatorSegmentResource redirectResource = new CoordinatorSegmentResource(
                new FixedEncodingSpoolingManager("json+zstd"),
                config(COORDINATOR_STORAGE_REDIRECT),
                TestingInternalNodeManager.createDefault());
        Response response = redirectResource.download(
                MockUriInfo.from("http://coordinator:8080/v1/spooled/download/seg1"),
                "seg1",
                new EmptyHttpHeaders());
        assertThat(response.getStatus()).isEqualTo(303);
        assertThat(response.getLocation()).isEqualTo(URI.create("https://storage.example.com/seg1"));
    }

    private static SpoolingConfig config(SegmentRetrievalMode mode)
    {
        return new SpoolingConfig()
                .setSharedSecretKey(Base64.getEncoder().encodeToString(new byte[32]))
                .setRetrievalMode(mode);
    }

    static class FixedEncodingSpoolingManager
            implements SpoolingManager
    {
        private final String encoding;

        FixedEncodingSpoolingManager(String encoding)
        {
            this.encoding = encoding;
        }

        @Override
        public SpooledSegmentHandle create(SpoolingContext context)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public OutputStream createOutputStream(SpooledSegmentHandle handle)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public InputStream openInputStream(SpooledSegmentHandle handle)
        {
            return new ByteArrayInputStream(new byte[0]);
        }

        @Override
        public void acknowledge(SpooledSegmentHandle handle) {}

        @Override
        public SpooledLocation location(SpooledSegmentHandle handle)
        {
            return SpooledLocation.coordinatorLocation(utf8Slice(handle.identifier()), ImmutableMap.of());
        }

        @Override
        public Optional<DirectLocation> directLocation(SpooledSegmentHandle handle)
        {
            return Optional.of(new DirectLocation(
                    utf8Slice(handle.identifier()),
                    URI.create("https://storage.example.com/" + handle.identifier()),
                    ImmutableMap.of()));
        }

        @Override
        public SpooledSegmentHandle handle(Slice identifier, Map<String, List<String>> headers)
        {
            String id = identifier.toStringUtf8();
            return new SpooledSegmentHandle()
            {
                @Override
                public Instant expirationTime()
                {
                    return Instant.EPOCH;
                }

                @Override
                public String identifier()
                {
                    return id;
                }

                @Override
                public String encoding()
                {
                    return encoding;
                }
            };
        }

        @Override
        public boolean isRecoverableException(IOException exception)
        {
            return false;
        }
    }

    private static class RejectingHandleSpoolingManager
            extends FixedEncodingSpoolingManager
    {
        RejectingHandleSpoolingManager()
        {
            super("json+zstd");
        }

        @Override
        public SpooledSegmentHandle handle(Slice identifier, Map<String, List<String>> headers)
        {
            throw new AssertionError("handle() should not be called");
        }
    }
}
