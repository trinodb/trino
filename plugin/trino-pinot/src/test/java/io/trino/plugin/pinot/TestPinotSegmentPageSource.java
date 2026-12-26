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
package io.trino.plugin.pinot;

import com.google.common.collect.ImmutableList;
import com.google.protobuf.ByteString;
import io.grpc.Metadata;
import io.grpc.ServerBuilder;
import io.grpc.ServerCall;
import io.grpc.ServerServiceDefinition;
import io.grpc.Status;
import io.trino.plugin.pinot.client.IdentityPinotHostMapper;
import io.trino.plugin.pinot.client.PinotDataFetcher;
import io.trino.plugin.pinot.client.PinotGrpcDataFetcher;
import io.trino.plugin.pinot.client.PinotGrpcServerQueryClientConfig;
import io.trino.spi.connector.SourcePage;
import org.apache.pinot.common.datatable.DataTable;
import org.apache.pinot.common.proto.PinotQueryServerGrpc;
import org.apache.pinot.common.proto.Server;
import org.apache.pinot.common.utils.DataSchema;
import org.apache.pinot.common.utils.DataSchema.ColumnDataType;
import org.apache.pinot.core.common.datatable.DataTableBuilder;
import org.apache.pinot.core.common.datatable.DataTableBuilderFactory;
import org.apache.pinot.spi.utils.CommonConstants.Query.Response.MetadataKeys;
import org.apache.pinot.spi.utils.CommonConstants.Query.Response.ResponseType;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.function.Consumer;

import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TestPinotSegmentPageSource
{
    private static final String QUERY = "SELECT value FROM test_table";
    private static final List<PinotColumnHandle> COLUMN_HANDLES = ImmutableList.of(new PinotColumnHandle("value", VARCHAR));
    private static final PinotSplit SEGMENT_SPLIT = PinotSplit.createSegmentSplit(
            "",
            ImmutableList.of("segment_0"),
            "Server_localhost_8090",
            Optional.empty());

    @Test
    void testPageSplittingByDataTableSize()
            throws Exception
    {
        List<Server.ServerResponse> dataResponses = new ArrayList<>();
        int singlePayloadSize = 0;
        for (int batch = 0; batch < 4; batch++) {
            DataTable dataTable = createStringDataTable(10, "batch-" + batch + "-value-");
            byte[] payload = dataTable.toBytes();
            singlePayloadSize = payload.length;
            dataResponses.add(dataResponse(payload));
        }
        Server.ServerResponse metadata = metadataResponse(DataTableBuilderFactory.getEmptyDataTable());

        withGrpcServer(
                call -> {
                    for (Server.ServerResponse response : dataResponses) {
                        call.sendMessage(response);
                    }
                    call.sendMessage(metadata);
                    call.close(Status.OK, new Metadata());
                },
                () -> {},
                singlePayloadSize,
                pageSource -> {
                    List<Integer> pageRowCounts = new ArrayList<>();
                    List<String> values = new ArrayList<>();
                    while (!pageSource.isFinished()) {
                        SourcePage page = pageSource.getNextSourcePage();
                        if (page == null) {
                            continue;
                        }
                        pageRowCounts.add(page.getPositionCount());
                        for (int i = 0; i < page.getPositionCount(); i++) {
                            values.add(VARCHAR.getSlice(page.getBlock(0), i).toStringUtf8());
                        }
                    }

                    assertThat(pageRowCounts).containsExactly(10, 10, 10, 10);
                    assertThat(values).hasSize(40);
                    assertThat(values.getFirst()).isEqualTo("batch-0-value-0");
                    assertThat(values.getLast()).isEqualTo("batch-3-value-9");
                });
    }

    @Test
    void testPageSplittingByExpandedPageSize()
            throws Exception
    {
        // Pinot DataTable dictionary-encodes repeated strings, so a single DataTable has a small wire size
        // even when its expanded size in Trino's PageBuilder is much larger.
        String repeatedValue = "a".repeat(200);
        List<Server.ServerResponse> dataResponses = new ArrayList<>();
        long totalWireBytes = 0;
        for (int batch = 0; batch < 4; batch++) {
            DataTable dataTable = createRepeatedStringDataTable(100, repeatedValue);
            byte[] payload = dataTable.toBytes();
            totalWireBytes += payload.length;
            dataResponses.add(dataResponse(payload));
        }
        // Choose a target larger than all 4 wire payloads combined, but smaller than a single expanded page (~20 KB)
        long targetPageSizeBytes = totalWireBytes + 4096;
        assertThat(targetPageSizeBytes).isLessThan(100L * repeatedValue.length());

        Server.ServerResponse metadata = metadataResponse(DataTableBuilderFactory.getEmptyDataTable());

        withGrpcServer(
                call -> {
                    for (Server.ServerResponse response : dataResponses) {
                        call.sendMessage(response);
                    }
                    call.sendMessage(metadata);
                    call.close(Status.OK, new Metadata());
                },
                () -> {},
                targetPageSizeBytes,
                pageSource -> {
                    List<Integer> pageRowCounts = new ArrayList<>();
                    while (!pageSource.isFinished()) {
                        SourcePage page = pageSource.getNextSourcePage();
                        if (page == null) {
                            continue;
                        }
                        pageRowCounts.add(page.getPositionCount());
                        for (int i = 0; i < page.getPositionCount(); i++) {
                            assertThat(VARCHAR.getSlice(page.getBlock(0), i).toStringUtf8()).isEqualTo(repeatedValue);
                        }
                    }

                    assertThat(pageRowCounts).containsExactly(100, 100, 100, 100);
                });
    }

    @Test
    void testCloseCancelsGrpcStream()
            throws Exception
    {
        byte[] payload = createStringDataTable(10, "row-").toBytes();
        CountDownLatch cancelled = new CountDownLatch(1);

        withGrpcServer(
                call -> call.sendMessage(dataResponse(payload)),
                cancelled::countDown,
                payload.length,
                pageSource -> {
                    SourcePage page = pageSource.getNextSourcePage();
                    assertThat(page).isNotNull();
                    assertThat(page.getPositionCount()).isEqualTo(10);
                    assertThat(cancelled.getCount()).isEqualTo(1);

                    pageSource.close();
                    assertThat(pageSource.isFinished()).isTrue();
                    assertThat(cancelled.await(5, SECONDS)).isTrue();
                });
    }

    @Test
    void testCloseAfterFetchCancelsGrpcStream()
            throws Exception
    {
        byte[] payload = createStringDataTable(10, "row-").toBytes();
        CountDownLatch cancelled = new CountDownLatch(1);

        io.grpc.Server server = startGrpcServer(
                call -> call.sendMessage(dataResponse(payload)),
                cancelled::countDown);

        PinotGrpcServerQueryClientConfig config = new PinotGrpcServerQueryClientConfig()
                .setGrpcPort(server.getPort())
                .setUsePlainText(true);
        PinotGrpcDataFetcher.Factory factory = new PinotGrpcDataFetcher.Factory(
                new IdentityPinotHostMapper(),
                config,
                new PinotGrpcDataFetcher.PlainTextGrpcQueryClientFactory(config));

        try {
            PinotDataFetcher fetcher = factory.create(QUERY, SEGMENT_SPLIT);
            PinotSegmentPageSource pageSource = new PinotSegmentPageSource(payload.length, COLUMN_HANDLES, fetcher);
            fetcher.fetchData();
            assertThat(fetcher.getNextDataTable().dataTable().getNumberOfRows()).isEqualTo(10);

            pageSource.close();
            assertThat(cancelled.await(5, SECONDS)).isTrue();
        }
        finally {
            factory.shutdown();
            server.shutdownNow();
            server.awaitTermination(5, SECONDS);
        }
    }

    @Test
    void testCloseBeforeFetchData()
            throws Exception
    {
        withGrpcServer(
                call -> call.close(Status.OK, new Metadata()),
                () -> {},
                1024,
                pageSource -> {
                    pageSource.close();
                    pageSource.close();
                    assertThat(pageSource.isFinished()).isTrue();
                    assertThat(pageSource.getNextSourcePage()).isNull();
                });
    }

    @Test
    void testExceptionMidStreamCancelsGrpcStream()
            throws Exception
    {
        DataTable errorTable = DataTableBuilderFactory.getEmptyDataTable();
        errorTable.addException(200, "query failed mid-stream");
        byte[] errorPayload = errorTable.toBytes();
        CountDownLatch cancelled = new CountDownLatch(1);

        withGrpcServer(
                call -> call.sendMessage(dataResponse(errorPayload)),
                cancelled::countDown,
                1024,
                pageSource -> {
                    assertThatThrownBy(pageSource::getNextSourcePage)
                            .isInstanceOf(PinotException.class)
                            .hasMessageContaining("query failed mid-stream");

                    pageSource.close();
                    assertThat(cancelled.await(5, SECONDS)).isTrue();
                });
    }

    private interface PageSourceAssertion
    {
        void run(PinotSegmentPageSource pageSource)
                throws Exception;
    }

    private static io.grpc.Server startGrpcServer(
            Consumer<ServerCall<Server.ServerRequest, Server.ServerResponse>> onRequest,
            Runnable onCancel)
            throws IOException
    {
        ServerServiceDefinition service = ServerServiceDefinition.builder(PinotQueryServerGrpc.SERVICE_NAME)
                .addMethod(PinotQueryServerGrpc.getSubmitMethod(), (call, _) -> {
                    call.sendHeaders(new Metadata());
                    call.request(1);
                    return new ServerCall.Listener<>()
                    {
                        @Override
                        public void onMessage(Server.ServerRequest request)
                        {
                            onRequest.accept(call);
                        }

                        @Override
                        public void onCancel()
                        {
                            onCancel.run();
                        }
                    };
                })
                .build();

        return ServerBuilder.forPort(0)
                .addService(service)
                .build()
                .start();
    }

    private static void withGrpcServer(
            Consumer<ServerCall<Server.ServerRequest, Server.ServerResponse>> onRequest,
            Runnable onCancel,
            long targetSegmentPageSizeBytes,
            PageSourceAssertion assertion)
            throws Exception
    {
        io.grpc.Server server = startGrpcServer(onRequest, onCancel);

        PinotGrpcServerQueryClientConfig config = new PinotGrpcServerQueryClientConfig()
                .setGrpcPort(server.getPort())
                .setUsePlainText(true);
        PinotGrpcDataFetcher.Factory factory = new PinotGrpcDataFetcher.Factory(
                new IdentityPinotHostMapper(),
                config,
                new PinotGrpcDataFetcher.PlainTextGrpcQueryClientFactory(config));

        try (PinotSegmentPageSource pageSource = new PinotSegmentPageSource(
                targetSegmentPageSizeBytes,
                COLUMN_HANDLES,
                factory.create(QUERY, SEGMENT_SPLIT))) {
            assertion.run(pageSource);
        }
        finally {
            factory.shutdown();
            server.shutdownNow();
            server.awaitTermination(5, SECONDS);
        }
    }

    private static DataTable createStringDataTable(int rows, String prefix)
    {
        DataSchema schema = new DataSchema(new String[] {"value"}, new ColumnDataType[] {ColumnDataType.STRING});
        DataTableBuilder builder = DataTableBuilderFactory.getDataTableBuilder(schema);
        try {
            for (int i = 0; i < rows; i++) {
                builder.startRow();
                builder.setColumn(0, prefix + i);
                builder.finishRow();
            }
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return builder.build();
    }

    private static DataTable createRepeatedStringDataTable(int rows, String value)
    {
        DataSchema schema = new DataSchema(new String[] {"value"}, new ColumnDataType[] {ColumnDataType.STRING});
        DataTableBuilder builder = DataTableBuilderFactory.getDataTableBuilder(schema);
        try {
            for (int i = 0; i < rows; i++) {
                builder.startRow();
                builder.setColumn(0, value);
                builder.finishRow();
            }
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return builder.build();
    }

    private static Server.ServerResponse dataResponse(byte[] payload)
    {
        return Server.ServerResponse.newBuilder()
                .putMetadata(MetadataKeys.RESPONSE_TYPE, ResponseType.DATA)
                .setPayload(ByteString.copyFrom(payload))
                .build();
    }

    private static Server.ServerResponse metadataResponse(DataTable dataTable)
            throws IOException
    {
        return Server.ServerResponse.newBuilder()
                .putMetadata(MetadataKeys.RESPONSE_TYPE, ResponseType.METADATA)
                .setPayload(ByteString.copyFrom(dataTable.toBytes()))
                .build();
    }
}
