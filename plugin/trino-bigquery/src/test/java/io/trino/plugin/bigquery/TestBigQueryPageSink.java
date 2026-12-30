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
package io.trino.plugin.bigquery;

import com.google.api.gax.core.NoCredentialsProvider;
import com.google.api.gax.grpc.GrpcTransportChannel;
import com.google.api.gax.retrying.RetrySettings;
import com.google.api.gax.rpc.FixedTransportChannelProvider;
import com.google.cloud.bigquery.storage.v1.AppendRowsRequest;
import com.google.cloud.bigquery.storage.v1.AppendRowsResponse;
import com.google.cloud.bigquery.storage.v1.BigQueryWriteClient;
import com.google.cloud.bigquery.storage.v1.BigQueryWriteGrpc;
import com.google.cloud.bigquery.storage.v1.BigQueryWriteSettings;
import com.google.cloud.bigquery.storage.v1.CreateWriteStreamRequest;
import com.google.cloud.bigquery.storage.v1.TableFieldSchema;
import com.google.cloud.bigquery.storage.v1.TableSchema;
import com.google.cloud.bigquery.storage.v1.WriteStream;
import com.google.common.collect.ImmutableList;
import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos;
import com.google.protobuf.Descriptors;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.rpc.Status;
import io.airlift.slice.Slice;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptor;
import io.grpc.ForwardingClientCall.SimpleForwardingClientCall;
import io.grpc.ForwardingClientCallListener.SimpleForwardingClientCallListener;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.Server;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.type.Type;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Execution;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static com.google.rpc.Code.INVALID_ARGUMENT_VALUE;
import static io.trino.plugin.bigquery.BigQueryErrorCode.BIGQUERY_BAD_WRITE;
import static io.trino.spi.connector.ConnectorPageSink.NOT_BLOCKED;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static java.util.Collections.synchronizedList;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@Execution(CONCURRENT)
final class TestBigQueryPageSink
{
    private static final RemoteTableName TABLE_NAME = new RemoteTableName("test-project", "test_dataset", "test_table");
    private static final String TEMPORARY_TABLE_NAME = "test_temp_table";
    private static final String PAGE_SINK_ID_COLUMN_NAME = "trino_page_sink_id";
    private static final List<String> COLUMN_NAMES = ImmutableList.of("id", "name");
    private static final List<Type> COLUMN_TYPES = ImmutableList.of(BIGINT, VARCHAR);
    private static final TableSchema TABLE_SCHEMA = TableSchema.newBuilder()
            .addFields(TableFieldSchema.newBuilder()
                    .setName(PAGE_SINK_ID_COLUMN_NAME)
                    .setType(TableFieldSchema.Type.INT64)
                    .setMode(TableFieldSchema.Mode.NULLABLE)
                    .build())
            .addFields(TableFieldSchema.newBuilder()
                    .setName("id")
                    .setType(TableFieldSchema.Type.INT64)
                    .setMode(TableFieldSchema.Mode.NULLABLE)
                    .build())
            .addFields(TableFieldSchema.newBuilder()
                    .setName("name")
                    .setType(TableFieldSchema.Type.STRING)
                    .setMode(TableFieldSchema.Mode.NULLABLE)
                    .build())
            .build();
    private static final RetrySettings NO_RETRY_SETTINGS = RetrySettings.newBuilder()
            .setMaxAttempts(0)
            .build();
    private static final long PAGE_SINK_ID = 42L;

    @Test
    void testMultiPageWriteReusesStreamWriter()
            throws Exception
    {
        try (TestingBigQueryWriteServer server = TestingBigQueryWriteServer.create()) {
            BigQueryPageSink pageSink = server.pageSink();
            int pageCount = 20;
            int rowsPerPage = 3;
            for (int pageIndex = 0; pageIndex < pageCount; pageIndex++) {
                assertThat(pageSink.appendPage(createPage((long) pageIndex * rowsPerPage + 1, rowsPerPage))).isSameAs(NOT_BLOCKED);
            }

            Collection<Slice> fragments = pageSink.finish().get(10, SECONDS);
            assertThat(fragments).hasSize(1);
            assertThat(fragments.iterator().next().getLong(0)).isEqualTo(PAGE_SINK_ID);
            pageSink.abort();

            assertThat(server.awaitStreamClosed()).isTrue();
            assertThat(server.createWriteStreamCalls()).isEqualTo(1);
            assertThat(server.appendRowsStreams()).isEqualTo(1);
            assertThat(server.completedStreams()).isEqualTo(1);
            assertThat(server.writerSchemaCount()).isEqualTo(1);
            assertThat(server.appendRowsRequests()).isEqualTo(pageCount);
            assertThat(server.client().isShutdown()).isTrue();

            List<RowData> receivedRows = server.receivedRows();
            assertThat(receivedRows).hasSize(pageCount * rowsPerPage);
            for (int i = 0; i < pageCount * rowsPerPage; i++) {
                long id = i + 1L;
                assertThat(receivedRows.get(i)).isEqualTo(new RowData(PAGE_SINK_ID, id, "row-" + id));
            }
        }
    }

    @Test
    void testReconnectsWhenWriterClosedBetweenPages()
            throws Exception
    {
        try (TestingBigQueryWriteServer server = TestingBigQueryWriteServer.create()) {
            BigQueryPageSink pageSink = server.pageSink();
            assertThat(pageSink.appendPage(createPage(1, 2))).isSameAs(NOT_BLOCKED);

            server.failActiveStream(io.grpc.Status.RESOURCE_EXHAUSTED.withDescription("Quota exceeded"));

            assertThat(pageSink.appendPage(createPage(3, 2))).isSameAs(NOT_BLOCKED);

            Collection<Slice> fragments = pageSink.finish().get(10, SECONDS);
            assertThat(fragments).hasSize(1);
            assertThat(fragments.iterator().next().getLong(0)).isEqualTo(PAGE_SINK_ID);

            assertThat(server.awaitStreamClosed()).isTrue();
            assertThat(server.createWriteStreamCalls()).isEqualTo(1);
            assertThat(server.appendRowsStreams()).isEqualTo(2);
            assertThat(server.completedStreams()).isEqualTo(1);
            assertThat(server.writerSchemaCount()).isEqualTo(2);
            assertThat(server.appendRowsRequests()).isEqualTo(2);
            assertThat(server.client().isShutdown()).isTrue();
            assertThat(server.receivedRows()).containsExactly(
                    new RowData(PAGE_SINK_ID, 1, "row-1"),
                    new RowData(PAGE_SINK_ID, 2, "row-2"),
                    new RowData(PAGE_SINK_ID, 3, "row-3"),
                    new RowData(PAGE_SINK_ID, 4, "row-4"));
        }
    }

    @Test
    void testZeroPageSinkDoesNotCreateWriteStreamOnFinish()
            throws Exception
    {
        try (TestingBigQueryWriteServer server = TestingBigQueryWriteServer.create()) {
            BigQueryPageSink pageSink = server.pageSink();

            Collection<Slice> fragments = pageSink.finish().get(10, SECONDS);
            assertThat(fragments).hasSize(1);
            assertThat(fragments.iterator().next().getLong(0)).isEqualTo(PAGE_SINK_ID);

            assertThat(server.createWriteStreamCalls()).isZero();
            assertThat(server.appendRowsStreams()).isZero();
            assertThat(server.appendRowsRequests()).isZero();
            assertThat(server.client().isShutdown()).isTrue();
        }
    }

    @Test
    void testAppendRowsErrorPropagatesAndAbortClosesResources()
            throws Exception
    {
        Status appendError = Status.newBuilder()
                .setCode(INVALID_ARGUMENT_VALUE)
                .setMessage("Invalid row payload")
                .build();
        try (TestingBigQueryWriteServer server = TestingBigQueryWriteServer.failingWith(appendError)) {
            BigQueryPageSink pageSink = server.pageSink();

            assertTrinoExceptionThrownBy(() -> pageSink.appendPage(createPage(1, 1)))
                    .hasErrorCode(BIGQUERY_BAD_WRITE)
                    .hasMessageContaining("Invalid row payload")
                    .cause()
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(StatusRuntimeException.class)
                    .hasRootCauseMessage("INVALID_ARGUMENT: Invalid row payload");

            pageSink.abort();
            assertThat(server.awaitStreamClosed()).isTrue();
            assertThat(server.client().isShutdown()).isTrue();
        }
    }

    @Test
    void testAppendRowsInterruptedRestoresInterruptFlag()
            throws Exception
    {
        try (TestingBigQueryWriteServer server = TestingBigQueryWriteServer.blocking()) {
            BigQueryPageSink pageSink = server.pageSink();
            Thread callerThread = Thread.currentThread();
            AtomicBoolean requestReceived = new AtomicBoolean();
            Thread interrupter = Thread.ofVirtual().start(() -> {
                try {
                    requestReceived.set(server.awaitRequestReceived());
                }
                catch (InterruptedException _) {
                    Thread.currentThread().interrupt();
                }
                finally {
                    callerThread.interrupt();
                }
            });

            try {
                assertTrinoExceptionThrownBy(() -> pageSink.appendPage(createPage(1, 1)))
                        .hasErrorCode(BIGQUERY_BAD_WRITE)
                        .hasCauseInstanceOf(InterruptedException.class);
                assertThat(Thread.interrupted()).isTrue();
            }
            finally {
                Thread.interrupted();
                interrupter.join(SECONDS.toMillis(10));
            }
            assertThat(requestReceived).isTrue();

            pageSink.abort();
            assertThat(server.client().isShutdown()).isTrue();
        }
    }

    private static Page createPage(long firstId, int rowCount)
    {
        PageBuilder pageBuilder = new PageBuilder(COLUMN_TYPES);
        for (int i = 0; i < rowCount; i++) {
            long id = firstId + i;
            pageBuilder.declarePosition();
            BIGINT.writeLong(pageBuilder.getBlockBuilder(0), id);
            VARCHAR.writeString(pageBuilder.getBlockBuilder(1), "row-" + id);
        }
        return pageBuilder.build();
    }

    private record RowData(long pageSinkId, long id, String name) {}

    private static final class TestingBigQueryWriteServer
            implements AutoCloseable
    {
        private final AtomicInteger createWriteStreamCalls = new AtomicInteger();
        private final AtomicInteger appendRowsStreams = new AtomicInteger();
        private final AtomicInteger completedStreams = new AtomicInteger();
        private final AtomicInteger writerSchemaCount = new AtomicInteger();
        private final AtomicInteger appendRowsRequests = new AtomicInteger();
        private final List<RowData> receivedRows = synchronizedList(new ArrayList<>());
        private final CountDownLatch requestReceived = new CountDownLatch(1);
        private final AtomicReference<CountDownLatch> streamClosed = new AtomicReference<>(new CountDownLatch(1));
        private final AtomicReference<CountDownLatch> clientStreamClosed = new AtomicReference<>(new CountDownLatch(1));
        private final AtomicReference<StreamObserver<AppendRowsResponse>> activeResponseObserver = new AtomicReference<>();
        private final Server server;
        private final ManagedChannel channel;
        private final BigQueryWriteClient client;
        private final BigQueryPageSink pageSink;

        public static TestingBigQueryWriteServer create()
                throws IOException
        {
            return new TestingBigQueryWriteServer(Optional.empty(), false);
        }

        public static TestingBigQueryWriteServer failingWith(Status appendError)
                throws IOException
        {
            return new TestingBigQueryWriteServer(Optional.of(appendError), false);
        }

        public static TestingBigQueryWriteServer blocking()
                throws IOException
        {
            return new TestingBigQueryWriteServer(Optional.empty(), true);
        }

        private TestingBigQueryWriteServer(Optional<Status> appendError, boolean blockResponse)
                throws IOException
        {
            String serverName = InProcessServerBuilder.generateName();
            server = InProcessServerBuilder.forName(serverName)
                    .directExecutor()
                    .addService(new BigQueryWriteGrpc.BigQueryWriteImplBase()
                    {
                        @Override
                        public void createWriteStream(CreateWriteStreamRequest request, StreamObserver<WriteStream> responseObserver)
                        {
                            int streamNumber = createWriteStreamCalls.incrementAndGet();
                            WriteStream writeStream = WriteStream.newBuilder()
                                    .setName(request.getParent() + "/streams/test-stream-" + streamNumber)
                                    .setType(request.getWriteStream().getType())
                                    .setTableSchema(TABLE_SCHEMA)
                                    .build();
                            responseObserver.onNext(writeStream);
                            responseObserver.onCompleted();
                        }

                        @Override
                        public StreamObserver<AppendRowsRequest> appendRows(StreamObserver<AppendRowsResponse> responseObserver)
                        {
                            appendRowsStreams.incrementAndGet();
                            CountDownLatch currentStreamClosed = new CountDownLatch(1);
                            streamClosed.set(currentStreamClosed);
                            activeResponseObserver.set(responseObserver);
                            return new StreamObserver<>()
                            {
                                private Descriptors.Descriptor descriptor;

                                @Override
                                public void onNext(AppendRowsRequest request)
                                {
                                    appendRowsRequests.incrementAndGet();
                                    requestReceived.countDown();
                                    try {
                                        if (request.getProtoRows().hasWriterSchema()) {
                                            writerSchemaCount.incrementAndGet();
                                            descriptor = buildDescriptor(request.getProtoRows().getWriterSchema().getProtoDescriptor());
                                        }
                                        if (blockResponse) {
                                            return;
                                        }
                                        if (appendError.isPresent()) {
                                            responseObserver.onNext(AppendRowsResponse.newBuilder()
                                                    .setError(appendError.get())
                                                    .build());
                                            return;
                                        }
                                        for (ByteString serializedRow : request.getProtoRows().getRows().getSerializedRowsList()) {
                                            receivedRows.add(parseRow(descriptor, serializedRow));
                                        }
                                        responseObserver.onNext(AppendRowsResponse.newBuilder()
                                                .setAppendResult(AppendRowsResponse.AppendResult.getDefaultInstance())
                                                .build());
                                    }
                                    catch (RuntimeException e) {
                                        responseObserver.onError(io.grpc.Status.INVALID_ARGUMENT
                                                .withDescription(e.getMessage())
                                                .withCause(e)
                                                .asRuntimeException());
                                    }
                                }

                                @Override
                                public void onError(Throwable t)
                                {
                                    currentStreamClosed.countDown();
                                }

                                @Override
                                public void onCompleted()
                                {
                                    completedStreams.incrementAndGet();
                                    responseObserver.onCompleted();
                                    currentStreamClosed.countDown();
                                }
                            };
                        }
                    })
                    .build()
                    .start();
            channel = InProcessChannelBuilder.forName(serverName)
                    .directExecutor()
                    .intercept(new ClientInterceptor()
                    {
                        @Override
                        public <ReqT, RespT> ClientCall<ReqT, RespT> interceptCall(MethodDescriptor<ReqT, RespT> method, CallOptions callOptions, Channel next)
                        {
                            ClientCall<ReqT, RespT> call = next.newCall(method, callOptions);
                            if (!method.getFullMethodName().equals(BigQueryWriteGrpc.getAppendRowsMethod().getFullMethodName())) {
                                return call;
                            }
                            CountDownLatch currentClientStreamClosed = new CountDownLatch(1);
                            clientStreamClosed.set(currentClientStreamClosed);
                            return new SimpleForwardingClientCall<>(call)
                            {
                                @Override
                                public void start(Listener<RespT> responseListener, Metadata headers)
                                {
                                    super.start(new SimpleForwardingClientCallListener<>(responseListener)
                                    {
                                        @Override
                                        public void onClose(io.grpc.Status status, Metadata trailers)
                                        {
                                            // The writer records the close inside super.onClose, so count down after it
                                            super.onClose(status, trailers);
                                            currentClientStreamClosed.countDown();
                                        }
                                    }, headers);
                                }
                            };
                        }
                    })
                    .build();
            BigQueryWriteSettings settings = BigQueryWriteSettings.newBuilder()
                    .setCredentialsProvider(NoCredentialsProvider.create())
                    .setTransportChannelProvider(FixedTransportChannelProvider.create(GrpcTransportChannel.create(channel)))
                    .build();
            client = BigQueryWriteClient.create(settings);
            pageSink = new BigQueryPageSink(
                    client,
                    NO_RETRY_SETTINGS,
                    TABLE_NAME,
                    COLUMN_NAMES,
                    COLUMN_TYPES,
                    () -> PAGE_SINK_ID,
                    Optional.of(TEMPORARY_TABLE_NAME),
                    Optional.of(PAGE_SINK_ID_COLUMN_NAME));
        }

        public BigQueryWriteClient client()
        {
            return client;
        }

        public BigQueryPageSink pageSink()
        {
            return pageSink;
        }

        public void failActiveStream(io.grpc.Status status)
                throws InterruptedException
        {
            CountDownLatch closed = clientStreamClosed.get();
            activeResponseObserver.get().onError(status.asRuntimeException());
            // The in-process transport can deliver the close to the writer after onError returns
            assertThat(closed.await(10, SECONDS)).isTrue();
        }

        public int createWriteStreamCalls()
        {
            return createWriteStreamCalls.get();
        }

        public int appendRowsStreams()
        {
            return appendRowsStreams.get();
        }

        public int completedStreams()
        {
            return completedStreams.get();
        }

        public int writerSchemaCount()
        {
            return writerSchemaCount.get();
        }

        public int appendRowsRequests()
        {
            return appendRowsRequests.get();
        }

        public List<RowData> receivedRows()
        {
            synchronized (receivedRows) {
                return ImmutableList.copyOf(receivedRows);
            }
        }

        public boolean awaitRequestReceived()
                throws InterruptedException
        {
            return requestReceived.await(10, SECONDS);
        }

        public boolean awaitStreamClosed()
                throws InterruptedException
        {
            return streamClosed.get().await(10, SECONDS);
        }

        @Override
        public void close()
        {
            pageSink.abort();
            client.close();
            channel.shutdownNow();
            server.shutdownNow();
        }

        private static Descriptors.Descriptor buildDescriptor(DescriptorProtos.DescriptorProto protoDescriptor)
        {
            try {
                DescriptorProtos.FileDescriptorProto fileDescriptorProto = DescriptorProtos.FileDescriptorProto.newBuilder()
                        .setName("test.proto")
                        .addMessageType(protoDescriptor)
                        .build();
                Descriptors.FileDescriptor fileDescriptor = Descriptors.FileDescriptor.buildFrom(fileDescriptorProto, new Descriptors.FileDescriptor[0]);
                return fileDescriptor.findMessageTypeByName(protoDescriptor.getName());
            }
            catch (Descriptors.DescriptorValidationException e) {
                throw new RuntimeException(e);
            }
        }

        private static RowData parseRow(Descriptors.Descriptor descriptor, ByteString serializedRow)
        {
            try {
                DynamicMessage message = DynamicMessage.parseFrom(descriptor, serializedRow);
                long pageSinkId = (Long) message.getField(descriptor.findFieldByName(PAGE_SINK_ID_COLUMN_NAME));
                long id = (Long) message.getField(descriptor.findFieldByName("id"));
                String name = (String) message.getField(descriptor.findFieldByName("name"));
                return new RowData(pageSinkId, id, name);
            }
            catch (InvalidProtocolBufferException e) {
                throw new RuntimeException(e);
            }
        }
    }
}
