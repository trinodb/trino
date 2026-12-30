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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.jaxrs.testing.MockUriInfo;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.opentelemetry.api.OpenTelemetry;
import io.trino.client.QueryData;
import io.trino.client.spooling.DataAttributes;
import io.trino.execution.buffer.PagesSerdeFactory;
import io.trino.jmh.Benchmarks;
import io.trino.node.InternalNode;
import io.trino.node.TestingInternalNodeManager;
import io.trino.server.ExternalUriInfo;
import io.trino.server.ServerConfig;
import io.trino.server.protocol.QueryResultRows;
import io.trino.spi.NodeVersion;
import io.trino.spi.Page;
import io.trino.spi.spool.SpooledLocation;
import io.trino.spi.spool.SpooledSegmentHandle;
import io.trino.spi.spool.SpoolingContext;
import io.trino.spi.spool.SpoolingManager;
import io.trino.spi.spool.SpoolingManagerContext;
import io.trino.spi.spool.SpoolingManagerFactory;
import jakarta.ws.rs.core.HttpHeaders;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.UriInfo;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Threads;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.profile.GCProfiler;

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
import java.util.concurrent.TimeUnit;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.client.spooling.DataAttribute.EXPIRES_AT;
import static io.trino.client.spooling.DataAttribute.ROWS_COUNT;
import static io.trino.client.spooling.DataAttribute.SEGMENT_SIZE;
import static io.trino.client.spooling.DataAttribute.UNCOMPRESSED_SIZE;
import static io.trino.execution.buffer.PagesSerdes.createExchangePagesSerdeFactory;
import static io.trino.metadata.InternalBlockEncodingSerde.TESTING_BLOCK_ENCODING_SERDE;
import static io.trino.server.protocol.QueryResultRows.queryResultRowsBuilder;
import static io.trino.server.protocol.spooling.SpoolingConfig.SegmentRetrievalMode.WORKER_PROXY;
import static io.trino.spi.type.VarbinaryType.VARBINARY;

@OutputTimeUnit(TimeUnit.MICROSECONDS)
@BenchmarkMode(Mode.AverageTime)
@Fork(1)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
public class BenchmarkCoordinatorSpoolingMetadata
{
    @State(Scope.Benchmark)
    public static class BridgeState
    {
        SpoolingManagerBridge bridge;
        SpooledSegmentHandle handle;
        Slice encodedIdentifier;
        String encodedIdentifierString;
        CoordinatorSegmentResource coordinatorResource;
        UriInfo downloadUriInfo;
        HttpHeaders emptyHeaders;

        @Setup
        public void setup()
                throws IOException
        {
            byte[] keyBytes = new byte[32];
            for (int i = 0; i < keyBytes.length; i++) {
                keyBytes[i] = (byte) (i + 1);
            }
            SpoolingConfig config = new SpoolingConfig()
                    .setSharedSecretKey(Base64.getEncoder().encodeToString(keyBytes))
                    .setRetrievalMode(WORKER_PROXY);

            TestingInternalNodeManager nodeManager = new TestingInternalNodeManager(TestingInternalNodeManager.CURRENT_NODE);
            ImmutableList.Builder<InternalNode> workers = ImmutableList.builder();
            for (int i = 0; i < 100; i++) {
                workers.add(new InternalNode(
                        "worker-" + i,
                        "worker-instance-" + i,
                        URI.create("http://10.0.0." + (i + 1) + ":8080"),
                        NodeVersion.UNKNOWN,
                        false));
            }
            nodeManager.addNodes(workers.build());

            SpoolingManagerRegistry registry = new SpoolingManagerRegistry(
                    TestingInternalNodeManager.CURRENT_NODE,
                    new ServerConfig(),
                    new SpoolingEnabledConfig().setEnabled(true),
                    OpenTelemetry.noop(),
                    OpenTelemetry.noop().getTracer("benchmark"));

            handle = new BenchmarkSegmentHandle(Instant.now().plusSeconds(3600), "segment-ulid-01J9ABCDEFGHJKMNPQRSTVWXYZ", "json+zstd");
            Slice rawIdentifier = utf8Slice("20261229_000001_00001_abcde/segment-ulid-01J9ABCDEFGHJKMNPQRSTVWXYZ.json.zst");

            SpoolingManager fakeDelegate = new FakeSpoolingManager(handle, rawIdentifier);
            registry.loadSpoolingManager(new SpoolingManagerFactory()
            {
                @Override
                public String getName()
                {
                    return "fake";
                }

                @Override
                public SpoolingManager create(Map<String, String> properties, SpoolingManagerContext context)
                {
                    return fakeDelegate;
                }
            }, ImmutableMap.of());

            bridge = new SpoolingManagerBridge(config, registry);
            SpooledLocation.CoordinatorLocation location = (SpooledLocation.CoordinatorLocation) bridge.location(handle);
            encodedIdentifier = location.identifier();
            encodedIdentifierString = encodedIdentifier.toStringUtf8();

            coordinatorResource = new CoordinatorSegmentResource(bridge, config, nodeManager);
            downloadUriInfo = MockUriInfo.from("http://coordinator:8080/v1/spooled/download/" + encodedIdentifierString);
            emptyHeaders = new EmptyHttpHeaders();
        }
    }

    @State(Scope.Thread)
    public static class ProducerState
    {
        @Param({"64", "1000"})
        public int batchSize;

        List<SpooledMetadataBlock> spooledBlocks;
        QueryResultRows spooledRows;
        ExternalUriInfo externalUriInfo;

        @Setup
        public void setup()
        {
            ImmutableList.Builder<SpooledMetadataBlock> blocksBuilder = ImmutableList.builderWithExpectedSize(batchSize);
            QueryResultRows.Builder rowsBuilder = queryResultRowsBuilder().withTypes(List.of(VARBINARY));
            for (int i = 0; i < batchSize; i++) {
                DataAttributes attributes = DataAttributes.builder()
                        .set(ROWS_COUNT, 10_000L)
                        .set(SEGMENT_SIZE, 4_000_000)
                        .set(UNCOMPRESSED_SIZE, 16_000_000)
                        .set(EXPIRES_AT, "2026-12-29T12:00:00Z")
                        .build();
                Slice identifier = utf8Slice("encodedIdentifierPayload_" + i + "_ABCDEFGHJKMNPQRSTVWXYZ0123456789-_=");
                SpooledMetadataBlock block = new SpooledMetadataBlock.Spooled(
                        attributes,
                        identifier,
                        Optional.empty(),
                        ImmutableMap.of());
                blocksBuilder.add(block);
                rowsBuilder.addPage(SpooledMetadataBlockSerde.serialize(block));
            }
            spooledBlocks = blocksBuilder.build();
            spooledRows = rowsBuilder.build();

            externalUriInfo = new ExternalUriInfo(MockUriInfo.from("http://coordinator:8080/v1/statement/executing/query1/slug/1"), "");
        }
    }

    @State(Scope.Thread)
    public static class InlineState
    {
        QueryResultRows inlineRows;
        ExternalUriInfo externalUriInfo;

        @Setup
        public void setup()
        {
            byte[] inlineBytes = new byte[1024 * 1024];
            for (int i = 0; i < inlineBytes.length; i++) {
                inlineBytes[i] = (byte) i;
            }
            DataAttributes inlineAttributes = DataAttributes.builder()
                    .set(ROWS_COUNT, 50_000L)
                    .set(SEGMENT_SIZE, inlineBytes.length)
                    .set(UNCOMPRESSED_SIZE, inlineBytes.length * 4)
                    .build();
            Page serializedInlinePage = SpooledMetadataBlockSerde.serialize(
                    SpooledMetadataBlock.forInlineData(inlineAttributes, Slices.wrappedBuffer(inlineBytes)));
            PagesSerdeFactory serdeFactory = createExchangePagesSerdeFactory(TESTING_BLOCK_ENCODING_SERDE, TEST_SESSION);
            Page inlinePage = serdeFactory.createDeserializer(Optional.empty())
                    .deserialize(serdeFactory.createSerializer(Optional.empty()).serialize(serializedInlinePage));
            inlineRows = queryResultRowsBuilder()
                    .withTypes(List.of(VARBINARY))
                    .addPage(inlinePage)
                    .build();
            externalUriInfo = new ExternalUriInfo(MockUriInfo.from("http://coordinator:8080/v1/statement/executing/query1/slug/1"), "");
        }
    }

    @Benchmark
    @Threads(1)
    public SpooledLocation bridgeToUriSingleThread(BridgeState state)
            throws IOException
    {
        return state.bridge.location(state.handle);
    }

    @Benchmark
    @Threads(16)
    public SpooledLocation bridgeToUri16Threads(BridgeState state)
            throws IOException
    {
        return state.bridge.location(state.handle);
    }

    @Benchmark
    @Threads(1)
    public SpooledSegmentHandle bridgeFromUriSingleThread(BridgeState state)
    {
        return state.bridge.handle(state.encodedIdentifier, ImmutableMap.of());
    }

    @Benchmark
    @Threads(16)
    public SpooledSegmentHandle bridgeFromUri16Threads(BridgeState state)
    {
        return state.bridge.handle(state.encodedIdentifier, ImmutableMap.of());
    }

    @Benchmark
    @Threads(1)
    public Response workerProxyRedirectSingleThread(BridgeState state)
            throws IOException
    {
        return state.coordinatorResource.download(state.downloadUriInfo, state.encodedIdentifierString, state.emptyHeaders);
    }

    @Benchmark
    @Threads(16)
    public Response workerProxyRedirect16Threads(BridgeState state)
            throws IOException
    {
        return state.coordinatorResource.download(state.downloadUriInfo, state.encodedIdentifierString, state.emptyHeaders);
    }

    @Benchmark
    @Threads(1)
    public List<SpooledMetadataBlock> serdeRoundTrip(ProducerState state)
    {
        Page page = SpooledMetadataBlockSerde.serialize(state.spooledBlocks);
        return SpooledMetadataBlockSerde.deserialize(page);
    }

    @Benchmark
    @Threads(1)
    public QueryData produceSpooledBatch(ProducerState state)
    {
        return new SpoolingQueryDataProducer("json+zstd")
                .produce(state.externalUriInfo, state.spooledRows, _ -> {});
    }

    @Benchmark
    @Threads(1)
    public QueryData produceInline1MB(InlineState state)
    {
        return new SpoolingQueryDataProducer("json+zstd")
                .produce(state.externalUriInfo, state.inlineRows, _ -> {});
    }

    private record BenchmarkSegmentHandle(Instant expirationTime, String identifier, String encoding)
            implements SpooledSegmentHandle
    {
        @Override
        public Instant expirationTime()
        {
            return expirationTime;
        }

        @Override
        public String identifier()
        {
            return identifier;
        }

        @Override
        public String encoding()
        {
            return encoding;
        }
    }

    private static class FakeSpoolingManager
            implements SpoolingManager
    {
        private final SpooledSegmentHandle handle;
        private final SpooledLocation location;

        FakeSpoolingManager(SpooledSegmentHandle handle, Slice rawIdentifier)
        {
            this.handle = handle;
            this.location = SpooledLocation.coordinatorLocation(rawIdentifier, ImmutableMap.of());
        }

        @Override
        public SpooledSegmentHandle create(SpoolingContext context)
        {
            return handle;
        }

        @Override
        public OutputStream createOutputStream(SpooledSegmentHandle handle)
        {
            return OutputStream.nullOutputStream();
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
            return location;
        }

        @Override
        public Optional<SpooledLocation.DirectLocation> directLocation(SpooledSegmentHandle handle)
        {
            return Optional.empty();
        }

        @Override
        public SpooledSegmentHandle handle(Slice identifier, Map<String, List<String>> headers)
        {
            return handle;
        }

        @Override
        public boolean isRecoverableException(IOException exception)
        {
            return false;
        }
    }

    public static void main(String[] args)
            throws Exception
    {
        Benchmarks.benchmark(BenchmarkCoordinatorSpoolingMetadata.class)
                .withOptions(optionsBuilder -> optionsBuilder
                        .jvmArgsAppend("--add-modules=jdk.incubator.vector")
                        .addProfiler(GCProfiler.class))
                .run();
    }
}
