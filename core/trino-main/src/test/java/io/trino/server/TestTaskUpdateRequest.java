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
package io.trino.server;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.inject.Binder;
import com.google.inject.Injector;
import com.google.inject.Key;
import com.google.inject.Module;
import com.google.inject.TypeLiteral;
import io.airlift.bootstrap.Bootstrap;
import io.airlift.json.JsonCodec;
import io.airlift.json.JsonModule;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.airlift.tracing.SpanSerialization.SpanDeserializer;
import io.airlift.tracing.SpanSerialization.SpanSerializer;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.trace.Span;
import io.trino.Session;
import io.trino.block.BlockJsonSerde;
import io.trino.execution.ScheduledSplit;
import io.trino.execution.SplitAssignment;
import io.trino.execution.buffer.OutputBuffers;
import io.trino.execution.buffer.PipelinedOutputBuffers;
import io.trino.execution.buffer.PipelinedOutputBuffers.OutputBufferId;
import io.trino.metadata.BlockEncodingManager;
import io.trino.metadata.HandleJsonModule;
import io.trino.metadata.InternalBlockEncodingSerde;
import io.trino.metadata.Metadata;
import io.trino.metadata.Split;
import io.trino.server.SliceSerialization.SliceDeserializer;
import io.trino.server.SliceSerialization.SliceSerializer;
import io.trino.server.TaskUpdateRequest.InitialState;
import io.trino.simd.BlockEncodingSimdSupport;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockEncodingSerde;
import io.trino.spi.security.Identity;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeDescriptor;
import io.trino.spi.type.TypeManager;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolKeyDeserializer;
import io.trino.testing.TestingSplit;
import io.trino.type.TypeDescriptorDeserializer;
import io.trino.type.TypeDescriptorKeyDeserializer;
import io.trino.type.TypeDeserializer;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static com.google.inject.Scopes.SINGLETON;
import static io.airlift.json.JsonBinder.jsonBinder;
import static io.airlift.json.JsonCodecBinder.jsonCodecBinder;
import static io.trino.execution.TaskTestUtils.PLAN_FRAGMENT;
import static io.trino.execution.TaskTestUtils.TABLE_SCAN_NODE_ID;
import static io.trino.execution.buffer.PipelinedOutputBuffers.BufferType.PARTITIONED;
import static io.trino.metadata.TestingMetadataManager.createTestingMetadataManager;
import static io.trino.testing.TestingHandles.TEST_CATALOG_HANDLE;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static org.assertj.core.api.Assertions.assertThat;

public class TestTaskUpdateRequest
{
    private static final JsonCodec<TaskUpdateRequest> CODEC = createCodec();

    @Test
    public void testFullAndDeltaJsonRoundTrip()
    {
        Session session = testSessionBuilder()
                .setIdentity(Identity.forUser("user")
                        .withExtraCredentials(ImmutableMap.of("cred_key", "cred_val"))
                        .build())
                .build()
                .withExchangeEncryption(Slices.utf8Slice("0123456789abcdef"));

        OutputBuffers outputBuffers = PipelinedOutputBuffers.createInitial(PARTITIONED).withBuffer(new OutputBufferId(0), 0).withNoMoreBufferIds();
        SplitAssignment splitAssignment = new SplitAssignment(
                TABLE_SCAN_NODE_ID,
                ImmutableSet.of(new ScheduledSplit(1, TABLE_SCAN_NODE_ID, new Split(TEST_CATALOG_HANDLE, TestingSplit.createLocalSplit()))),
                false);

        TaskUpdateRequest fullRequest = CODEC.fromJson(CODEC.toJson(new TaskUpdateRequest(
                Optional.of(new InitialState(
                        session.toSessionRepresentation(),
                        session.getIdentity().getExtraCredentials(),
                        session.getExchangeEncryptionKey(),
                        Span.getInvalid(),
                        PLAN_FRAGMENT,
                        ImmutableMap.of())),
                ImmutableList.of(splitAssignment),
                Optional.of(outputBuffers),
                ImmutableMap.of(),
                Optional.empty(),
                true,
                ImmutableList.of(),
                Optional.empty(),
                0)));
        InitialState initialState = fullRequest.initialState().orElseThrow();
        assertThat(initialState.session().getUser()).isEqualTo("user");
        assertThat(initialState.extraCredentials()).containsEntry("cred_key", "cred_val");
        assertThat(initialState.exchangeEncryptionKey()).isEqualTo(session.getExchangeEncryptionKey());
        assertThat(fullRequest.outputIds()).contains(outputBuffers);
        assertThat(fullRequest.speculative()).isTrue();

        String deltaJson = CODEC.toJson(new TaskUpdateRequest(
                Optional.empty(),
                ImmutableList.of(),
                Optional.empty(),
                ImmutableMap.of(),
                Optional.empty(),
                false,
                ImmutableList.of(),
                Optional.empty(),
                0));
        assertThat(deltaJson)
                .doesNotContain("\"initialState\"")
                .doesNotContain("\"splitAssignments\"")
                .doesNotContain("\"outputIds\"")
                .doesNotContain("\"dynamicFilterDomains\"")
                .doesNotContain("\"saltedKeys\"")
                .doesNotContain("\"runtimeConstraintWiringRequests\"")
                .doesNotContain("\"runtimeConstraintUpdates\"");
        TaskUpdateRequest deltaRequest = CODEC.fromJson(deltaJson);
        assertThat(deltaRequest.initialState()).isEmpty();
        assertThat(deltaRequest.splitAssignments()).isEmpty();
        assertThat(deltaRequest.dynamicFilterDomains()).isEmpty();
    }

    private static JsonCodec<TaskUpdateRequest> createCodec()
    {
        Bootstrap app = new Bootstrap(
                new JsonModule(),
                new HandleJsonModule(),
                new Module()
                {
                    @Override
                    public void configure(Binder binder)
                    {
                        binder.bind(Metadata.class).toInstance(createTestingMetadataManager());
                        jsonBinder(binder).addDeserializerBinding(Type.class).to(TypeDeserializer.class);
                        jsonBinder(binder).addDeserializerBinding(TypeDescriptor.class).to(TypeDescriptorDeserializer.class);
                        jsonBinder(binder).addKeyDeserializerBinding(TypeDescriptor.class).to(TypeDescriptorKeyDeserializer.class);
                        jsonBinder(binder).addKeyDeserializerBinding(Symbol.class).to(SymbolKeyDeserializer.class);
                        jsonBinder(binder).addSerializerBinding(Block.class).to(BlockJsonSerde.Serializer.class);
                        jsonBinder(binder).addDeserializerBinding(Block.class).to(BlockJsonSerde.Deserializer.class);
                        jsonBinder(binder).addSerializerBinding(Slice.class).to(SliceSerializer.class);
                        jsonBinder(binder).addDeserializerBinding(Slice.class).to(SliceDeserializer.class);
                        jsonCodecBinder(binder).bindJsonCodec(TaskUpdateRequest.class);

                        binder.bind(BlockEncodingSimdSupport.class).toInstance(new BlockEncodingSimdSupport(true));
                        binder.bind(TypeManager.class).toInstance(TESTING_TYPE_MANAGER);
                        binder.bind(BlockEncodingManager.class).in(SINGLETON);
                        binder.bind(BlockEncodingSerde.class).to(InternalBlockEncodingSerde.class).in(SINGLETON);

                        binder.bind(OpenTelemetry.class).toInstance(OpenTelemetry.noop());
                        jsonBinder(binder).addSerializerBinding(Span.class).to(SpanSerializer.class);
                        jsonBinder(binder).addDeserializerBinding(Span.class).to(SpanDeserializer.class);
                    }
                });
        Injector injector = app
                .doNotInitializeLogging()
                .quiet()
                .initialize();
        return injector.getInstance(Key.get(new TypeLiteral<>() {}));
    }
}
