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
import io.trino.SessionRepresentation;
import io.trino.block.BlockJsonSerde;
import io.trino.cost.StatsAndCosts;
import io.trino.execution.ScheduledSplit;
import io.trino.execution.SplitAssignment;
import io.trino.execution.buffer.PipelinedOutputBuffers;
import io.trino.metadata.BlockEncodingManager;
import io.trino.metadata.HandleJsonModule;
import io.trino.metadata.InternalBlockEncodingSerde;
import io.trino.metadata.Metadata;
import io.trino.metadata.Split;
import io.trino.simd.BlockEncodingSimdSupport;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockEncodingSerde;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeDescriptor;
import io.trino.spi.type.TypeManager;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Partitioning;
import io.trino.sql.planner.PartitioningScheme;
import io.trino.sql.planner.PlanFragment;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolKeyDeserializer;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.DynamicFilterId;
import io.trino.sql.planner.plan.PlanFragmentId;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.testing.TestingMetadata.TestingColumnHandle;
import io.trino.testing.TestingSplit;
import io.trino.type.TypeDescriptorDeserializer;
import io.trino.type.TypeDescriptorKeyDeserializer;
import io.trino.type.TypeDeserializer;
import org.junit.jupiter.api.Test;
import tools.jackson.core.JsonGenerator;
import tools.jackson.databind.BeanDescription;
import tools.jackson.databind.SerializationConfig;
import tools.jackson.databind.SerializationContext;
import tools.jackson.databind.ValueSerializer;
import tools.jackson.databind.module.SimpleModule;
import tools.jackson.databind.ser.ValueSerializerModifier;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

import static com.google.inject.Scopes.SINGLETON;
import static io.airlift.json.JsonBinder.jsonBinder;
import static io.airlift.json.JsonCodecBinder.jsonCodecBinder;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.execution.TaskTestUtils.PLAN_FRAGMENT;
import static io.trino.execution.TaskTestUtils.TABLE_SCAN_NODE_ID;
import static io.trino.execution.buffer.PipelinedOutputBuffers.BufferType.BROADCAST;
import static io.trino.metadata.TestingMetadataManager.createTestingMetadataManager;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.planner.SystemPartitioningHandle.SINGLE_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SOURCE_DISTRIBUTION;
import static io.trino.testing.TestingHandles.TEST_CATALOG_HANDLE;
import static io.trino.testing.TestingHandles.TEST_TABLE_HANDLE;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestTaskUpdateRequest
{
    @Test
    public void testWireFormatIdenticalSmallPlan()
    {
        CodecFixture fixture = createCodecFixture(new AtomicInteger());
        assertWireFormatIdenticalAndRoundTrips(fixture, PLAN_FRAGMENT);
    }

    @Test
    public void testWireFormatIdenticalLargePlan()
    {
        // Large plan (>100 KB) exceeds Jackson's UTF-8 generator buffer and exercises _writeBytes(asUnquotedUTF8())
        CodecFixture fixture = createCodecFixture(new AtomicInteger());
        PlanFragment widePlan = createWidePlanFragment(300);
        assertThat(fixture.planFragmentCodec().toJsonBytes(widePlan).length).isGreaterThan(100_000);
        assertWireFormatIdenticalAndRoundTrips(fixture, widePlan);
    }

    @Test
    public void testRoundTripWithoutPlanFragment()
    {
        CodecFixture fixture = createCodecFixture(new AtomicInteger());
        SessionRepresentation sessionRepresentation = TEST_SESSION.toSessionRepresentation();
        List<SplitAssignment> splitAssignments = createSplitAssignments();
        TaskUpdateRequest regular = createRequest(sessionRepresentation, Optional.empty(), Optional.empty(), splitAssignments);
        TaskUpdateRequest withSerialized = TaskUpdateRequest.withSerializedFragment(
                regular.session(),
                regular.extraCredentials(),
                regular.stageSpan(),
                Optional.empty(),
                Optional.empty(),
                regular.tableCredentials(),
                regular.splitAssignments(),
                regular.outputIds(),
                regular.dynamicFilterDomains(),
                regular.exchangeEncryptionKey(),
                regular.speculative());

        byte[] regularBytes = fixture.taskUpdateRequestCodec().toJsonBytes(regular);
        byte[] withSerializedBytes = fixture.taskUpdateRequestCodec().toJsonBytes(withSerialized);
        assertThat(withSerializedBytes).isEqualTo(regularBytes);

        TaskUpdateRequest decoded = fixture.taskUpdateRequestCodec().fromJson(withSerializedBytes);
        assertThat(decoded.fragment()).isEmpty();
        assertThat(decoded.splitAssignments()).hasSize(1);
        assertThat(decoded.dynamicFilterDomains()).isEqualTo(regular.dynamicFilterDomains());
        assertThat(decoded.extraCredentials()).isEqualTo(regular.extraCredentials());
        assertThat(decoded.speculative()).isEqualTo(regular.speculative());
    }

    @Test
    public void testSerializedFragmentRequiresPresentFragment()
    {
        CodecFixture fixture = createCodecFixture(new AtomicInteger());
        SerializedPlanFragment serialized = new SerializedPlanFragment(PLAN_FRAGMENT, fixture.planFragmentCodec());
        assertThatThrownBy(() -> TaskUpdateRequest.withSerializedFragment(
                TEST_SESSION.toSessionRepresentation(),
                ImmutableMap.of(),
                Span.getInvalid(),
                Optional.empty(),
                Optional.of(serialized),
                ImmutableMap.of(),
                ImmutableList.of(),
                PipelinedOutputBuffers.createInitial(BROADCAST),
                ImmutableMap.of(),
                Optional.empty(),
                false))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("serializedFragment requires fragment to be present");
    }

    @Test
    public void testSerializedPlanFragmentIsLazyAndSerializedOnceConcurrently()
            throws Exception
    {
        AtomicInteger planSerializationCount = new AtomicInteger();
        CodecFixture fixture = createCodecFixture(planSerializationCount);
        PlanFragment widePlan = createWidePlanFragment(120);

        SerializedPlanFragment shared = new SerializedPlanFragment(widePlan, fixture.planFragmentCodec());
        // Lazy: construction alone must not serialize
        assertThat(planSerializationCount).hasValue(0);

        SessionRepresentation sessionRepresentation = TEST_SESSION.toSessionRepresentation();
        List<SplitAssignment> splitAssignments = createSplitAssignments();
        int threads = 16;
        try (ExecutorService executor = Executors.newFixedThreadPool(threads)) {
            List<Callable<byte[]>> tasks = new ArrayList<>(threads);
            for (int i = 0; i < threads; i++) {
                tasks.add(() -> {
                    TaskUpdateRequest request = createRequest(sessionRepresentation, Optional.of(widePlan), Optional.of(shared), splitAssignments);
                    return fixture.taskUpdateRequestCodec().toJsonBytes(request);
                });
            }
            List<Future<byte[]>> futures = executor.invokeAll(tasks);
            byte[] first = futures.getFirst().get();
            for (Future<byte[]> future : futures) {
                assertThat(future.get()).isEqualTo(first);
            }
        }

        // Exact single serialization across all 16 concurrent TaskUpdateRequests
        assertThat(planSerializationCount).hasValue(1);
    }

    private static void assertWireFormatIdenticalAndRoundTrips(CodecFixture fixture, PlanFragment planFragment)
    {
        SessionRepresentation sessionRepresentation = TEST_SESSION.toSessionRepresentation();
        List<SplitAssignment> splitAssignments = createSplitAssignments();
        TaskUpdateRequest regular = createRequest(sessionRepresentation, Optional.of(planFragment), Optional.empty(), splitAssignments);
        SerializedPlanFragment serialized = new SerializedPlanFragment(planFragment, fixture.planFragmentCodec());
        TaskUpdateRequest withSerialized = createRequest(sessionRepresentation, Optional.of(planFragment), Optional.of(serialized), splitAssignments);

        assertThat(withSerialized).isEqualTo(regular);
        assertThat(withSerialized.hashCode()).isEqualTo(regular.hashCode());

        // Compact UTF-8 wire format (used on HTTP POST) must be byte-for-byte identical
        byte[] regularBytes = fixture.taskUpdateRequestCodec().toJsonBytes(regular);
        byte[] withSerializedBytes = fixture.taskUpdateRequestCodec().toJsonBytes(withSerialized);
        assertThat(withSerializedBytes).isEqualTo(regularBytes);

        // Deserialization round-trip from bytes
        TaskUpdateRequest decodedFromBytes = fixture.taskUpdateRequestCodec().fromJson(withSerializedBytes);
        assertThat(decodedFromBytes.fragment()).isPresent();
        assertThat(decodedFromBytes.fragment().orElseThrow().getId()).isEqualTo(planFragment.getId());
        assertThat(decodedFromBytes.fragment().orElseThrow().getSymbols()).isEqualTo(planFragment.getSymbols());
        assertThat(decodedFromBytes.fragment().orElseThrow().getPartitionedSources()).isEqualTo(planFragment.getPartitionedSources());
        assertThat(decodedFromBytes.splitAssignments()).hasSize(1);
        assertThat(decodedFromBytes.dynamicFilterDomains()).isEqualTo(regular.dynamicFilterDomains());
        assertThat(decodedFromBytes.exchangeEncryptionKey()).isEqualTo(regular.exchangeEncryptionKey());
        assertThat(decodedFromBytes.speculative()).isEqualTo(regular.speculative());

        // String JSON round-trip (WriterBasedJsonGenerator path)
        String jsonString = fixture.taskUpdateRequestCodec().toJson(withSerialized);
        TaskUpdateRequest decodedFromString = fixture.taskUpdateRequestCodec().fromJson(jsonString);
        assertThat(decodedFromString.fragment()).isPresent();
        assertThat(decodedFromString.fragment().orElseThrow().getId()).isEqualTo(planFragment.getId());
        assertThat(decodedFromString.fragment().orElseThrow().getSymbols()).isEqualTo(planFragment.getSymbols());
    }

    private static List<SplitAssignment> createSplitAssignments()
    {
        return ImmutableList.of(new SplitAssignment(
                TABLE_SCAN_NODE_ID,
                ImmutableSet.of(
                        new ScheduledSplit(0, TABLE_SCAN_NODE_ID, new Split(TEST_CATALOG_HANDLE, TestingSplit.createLocalSplit())),
                        new ScheduledSplit(1, TABLE_SCAN_NODE_ID, new Split(TEST_CATALOG_HANDLE, TestingSplit.createLocalSplit()))),
                false));
    }

    private static TaskUpdateRequest createRequest(
            SessionRepresentation sessionRepresentation,
            Optional<PlanFragment> fragment,
            Optional<SerializedPlanFragment> serializedFragment,
            List<SplitAssignment> splitAssignments)
    {
        Map<DynamicFilterId, Domain> dynamicFilters = ImmutableMap.of(
                new DynamicFilterId("df1"), Domain.singleValue(BIGINT, 42L));

        if (serializedFragment.isEmpty()) {
            return new TaskUpdateRequest(
                    sessionRepresentation,
                    ImmutableMap.of("k", "v"),
                    Span.getInvalid(),
                    fragment,
                    ImmutableMap.of(),
                    splitAssignments,
                    PipelinedOutputBuffers.createInitial(BROADCAST),
                    dynamicFilters,
                    Optional.of(Slices.utf8Slice("test-key")),
                    true);
        }
        return TaskUpdateRequest.withSerializedFragment(
                sessionRepresentation,
                ImmutableMap.of("k", "v"),
                Span.getInvalid(),
                fragment,
                serializedFragment,
                ImmutableMap.of(),
                splitAssignments,
                PipelinedOutputBuffers.createInitial(BROADCAST),
                dynamicFilters,
                Optional.of(Slices.utf8Slice("test-key")),
                true);
    }

    private static PlanFragment createWidePlanFragment(int numColumns)
    {
        ImmutableList.Builder<Symbol> scanOutputs = ImmutableList.builder();
        ImmutableMap.Builder<Symbol, ColumnHandle> assignments = ImmutableMap.builder();
        ImmutableSet.Builder<Symbol> allSymbols = ImmutableSet.builder();
        Assignments.Builder projectAssignments = Assignments.builder();
        ImmutableList.Builder<Symbol> projectOutputs = ImmutableList.builder();

        for (int i = 0; i < numColumns; i++) {
            String columnName = "col_" + i;
            Symbol scanSymbol = new Symbol(BIGINT, columnName);
            Symbol projectSymbol = new Symbol(BIGINT, "proj_" + columnName);
            scanOutputs.add(scanSymbol);
            assignments.put(scanSymbol, new TestingColumnHandle(columnName, i, BIGINT));
            allSymbols.add(scanSymbol);
            allSymbols.add(projectSymbol);
            projectOutputs.add(projectSymbol);
            projectAssignments.put(projectSymbol, i % 2 == 0 ? new Reference(BIGINT, columnName) : new Constant(BIGINT, (long) i));
        }

        TableScanNode scan = new TableScanNode(
                TABLE_SCAN_NODE_ID,
                TEST_TABLE_HANDLE,
                scanOutputs.build(),
                assignments.buildOrThrow(),
                TupleDomain.all(),
                Optional.empty(),
                false,
                Optional.empty());

        ProjectNode project = new ProjectNode(
                new PlanNodeId("project"),
                scan,
                projectAssignments.build());

        return new PlanFragment(
                new PlanFragmentId("wide_fragment"),
                project,
                allSymbols.build(),
                SOURCE_DISTRIBUTION,
                OptionalInt.empty(),
                ImmutableList.of(TABLE_SCAN_NODE_ID),
                new PartitioningScheme(Partitioning.create(SINGLE_DISTRIBUTION, ImmutableList.of()), projectOutputs.build())
                        .withBucketToPartition(Optional.of(new int[1])),
                OptionalInt.empty(),
                StatsAndCosts.empty(),
                ImmutableList.of(),
                ImmutableMap.of());
    }

    private record CodecFixture(JsonCodec<TaskUpdateRequest> taskUpdateRequestCodec, JsonCodec<PlanFragment> planFragmentCodec) {}

    private static CodecFixture createCodecFixture(AtomicInteger planFragmentSerializationCount)
    {
        SimpleModule countingModule = new SimpleModule();
        countingModule.setSerializerModifier(new ValueSerializerModifier()
        {
            @Override
            public ValueSerializer<?> modifySerializer(SerializationConfig config, BeanDescription.Supplier beanDesc, ValueSerializer<?> serializer)
            {
                if (PlanFragment.class.isAssignableFrom(beanDesc.getBeanClass())) {
                    @SuppressWarnings("unchecked")
                    ValueSerializer<Object> delegate = (ValueSerializer<Object>) serializer;
                    return new ValueSerializer<>()
                    {
                        @Override
                        public void serialize(Object value, JsonGenerator generator, SerializationContext context)
                        {
                            planFragmentSerializationCount.incrementAndGet();
                            delegate.serialize(value, generator, context);
                        }
                    };
                }
                return serializer;
            }
        });

        Bootstrap app = new Bootstrap(
                new JsonModule(),
                new HandleJsonModule(),
                new Module()
                {
                    @Override
                    public void configure(Binder binder)
                    {
                        binder.bind(Metadata.class).toInstance(createTestingMetadataManager());
                        jsonBinder(binder).addModuleBinding().toInstance(countingModule);
                        jsonBinder(binder).addDeserializerBinding(Type.class).to(TypeDeserializer.class);
                        jsonBinder(binder).addDeserializerBinding(TypeDescriptor.class).to(TypeDescriptorDeserializer.class);
                        jsonBinder(binder).addKeyDeserializerBinding(TypeDescriptor.class).to(TypeDescriptorKeyDeserializer.class);
                        jsonBinder(binder).addKeyDeserializerBinding(Symbol.class).to(SymbolKeyDeserializer.class);
                        jsonBinder(binder).addSerializerBinding(Block.class).to(BlockJsonSerde.Serializer.class);
                        jsonBinder(binder).addDeserializerBinding(Block.class).to(BlockJsonSerde.Deserializer.class);
                        jsonBinder(binder).addSerializerBinding(Slice.class).to(SliceSerialization.SliceSerializer.class);
                        jsonBinder(binder).addDeserializerBinding(Slice.class).to(SliceSerialization.SliceDeserializer.class);
                        jsonCodecBinder(binder).bindJsonCodec(TaskUpdateRequest.class);
                        jsonCodecBinder(binder).bindJsonCodec(PlanFragment.class);

                        binder.bind(BlockEncodingSimdSupport.class).toInstance(new BlockEncodingSimdSupport(true));
                        binder.bind(TypeManager.class).toInstance(TESTING_TYPE_MANAGER);
                        binder.bind(BlockEncodingManager.class).in(SINGLETON);
                        binder.bind(BlockEncodingSerde.class).to(InternalBlockEncodingSerde.class).in(SINGLETON);
                        binder.bind(OpenTelemetry.class).toInstance(OpenTelemetry.noop());
                        jsonBinder(binder).addSerializerBinding(Span.class).to(SpanSerializer.class);
                        jsonBinder(binder).addDeserializerBinding(Span.class).to(SpanDeserializer.class);
                    }
                });
        Injector injector = app.doNotInitializeLogging().quiet().initialize();
        return new CodecFixture(
                injector.getInstance(Key.get(new TypeLiteral<>() {})),
                injector.getInstance(Key.get(new TypeLiteral<>() {})));
    }
}
