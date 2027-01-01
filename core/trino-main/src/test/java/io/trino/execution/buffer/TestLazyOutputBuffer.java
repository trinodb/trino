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
package io.trino.execution.buffer;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.util.concurrent.ListenableFuture;
import io.airlift.configuration.secrets.SecretsResolver;
import io.airlift.json.JsonCodec;
import io.airlift.tracing.Tracing;
import io.airlift.units.DataSize;
import io.opentelemetry.api.OpenTelemetry;
import io.trino.exchange.ExchangeManagerConfig;
import io.trino.exchange.ExchangeManagerRegistry;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.execution.buffer.PipelinedOutputBuffers.BufferType;
import io.trino.execution.buffer.PipelinedOutputBuffers.OutputBufferId;
import io.trino.execution.v2.memory.MaintenanceHeadroom;
import io.trino.memory.context.SimpleLocalMemoryContext;
import io.trino.plugin.base.util.Lazy;
import io.trino.spi.QueryId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.json.JsonCodec.jsonCodec;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.execution.buffer.BufferTestUtils.NO_WAIT;
import static io.trino.execution.buffer.BufferTestUtils.addPage;
import static io.trino.execution.buffer.BufferTestUtils.createPage;
import static io.trino.execution.buffer.BufferTestUtils.enqueuePage;
import static io.trino.execution.buffer.BufferTestUtils.getFuture;
import static io.trino.execution.buffer.BufferTestUtils.serializePage;
import static io.trino.execution.buffer.BufferTestUtils.sizeOfPages;
import static io.trino.execution.buffer.OutputBufferInfo.SPILLED_SEGMENTS_METRIC_NAME;
import static io.trino.execution.buffer.PipelinedOutputBuffers.BufferType.ARBITRARY;
import static io.trino.execution.buffer.PipelinedOutputBuffers.BufferType.BROADCAST;
import static io.trino.execution.buffer.PipelinedOutputBuffers.BufferType.PARTITIONED;
import static io.trino.execution.buffer.PipelinedOutputBuffers.createUndecided;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static java.lang.Math.min;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.params.provider.EnumSource.Mode.EXCLUDE;

public class TestLazyOutputBuffer
{
    @Test
    public void testUsesExternalStorageBeforeInitialization()
    {
        LazyOutputBuffer buffer = createUninitializedBuffer();
        assertThatThrownBy(buffer::usesExternalStorage)
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Buffer has not been initialized");
    }

    @Test
    public void testAbandonedBufferIsDestroyed()
    {
        LazyOutputBuffer buffer = createUninitializedBuffer(sizeOfPages(2));
        PipelinedOutputBuffers outputBuffers = PipelinedOutputBuffers.createInitial(PARTITIONED)
                .withBuffer(new OutputBufferId(0), 0)
                .withBuffer(new OutputBufferId(1), 1)
                .withNoMoreBufferIds();
        buffer.setOutputBuffers(outputBuffers);
        addPage(buffer, createPage(0), 0);
        addPage(buffer, createPage(1), 0);
        ListenableFuture<Void> full = enqueuePage(buffer, createPage(2), 0);

        buffer.setOutputBuffers(outputBuffers.withAbandonedBuffers(ImmutableSet.of(new OutputBufferId(0))));
        assertThat(full.isDone()).isTrue();
        List<PipelinedBufferInfo> bufferInfos = buffer.getInfo().pipelinedBufferStates().orElseThrow();
        assertThat(bufferInfos.get(0).finished()).isTrue();
        assertThat(bufferInfos.get(1).finished()).isFalse();
    }

    @Test
    public void testSummarizedInfoParity()
    {
        LazyOutputBuffer buffer = createUninitializedBuffer();
        assertThat(buffer.getSummarizedInfo()).isEqualTo(buffer.getInfo().summarize());
        assertThat(buffer.getSummarizedInfo().type()).isEqualTo("UNINITIALIZED");

        PipelinedOutputBuffers outputBuffers = PipelinedOutputBuffers.createInitial(PARTITIONED)
                .withBuffer(new OutputBufferId(0), 0)
                .withNoMoreBufferIds();
        buffer.setOutputBuffers(outputBuffers);
        addPage(buffer, createPage(0), 0);

        OutputBufferInfo expected = buffer.getInfo().summarize();
        OutputBufferInfo actual = buffer.getSummarizedInfo();
        assertThat(actual).isEqualTo(expected);
        assertThat(actual.type()).isEqualTo("PARTITIONED");
        assertThat(actual.totalBufferedPages()).isEqualTo(1);
    }

    @Test
    public void testReadAheadBeforeInitialization()
    {
        LazyOutputBuffer buffer = createUninitializedBuffer();
        OutputBufferId bufferId = new OutputBufferId(0);
        long twoPagesBytes = serializePage(createPage(0)).length() + serializePage(createPage(1)).length();
        ListenableFuture<BufferResult> read = buffer.readAhead(bufferId, 0, 0, twoPagesBytes);

        // the read waits for the buffer, and then is served like any read ahead
        buffer.setOutputBuffers(PipelinedOutputBuffers.createInitial(PARTITIONED).withBuffer(bufferId, 0).withNoMoreBufferIds());
        assertThat(read.isDone()).isFalse();
        buffer.enqueue(0, ImmutableList.of(serializePage(createPage(0)), serializePage(createPage(1)), serializePage(createPage(2))));
        BufferResult result = getFuture(read, NO_WAIT);
        assertThat(result.serializedPages()).hasSize(2);
        assertThat(result.nextToken()).isEqualTo(2);

        // a read cancelled before the buffer is created, as one a larger read replaced, is not issued once it is, so an
        // arbitrary buffer gives its pages to the other clients; it hands them out by retained size
        LazyOutputBuffer arbitraryBuffer = createUninitializedBuffer();
        arbitraryBuffer.readAhead(bufferId, 0, 0, sizeOfPages(2).toBytes()).cancel(false);
        OutputBufferId otherBufferId = new OutputBufferId(1);
        arbitraryBuffer.setOutputBuffers(PipelinedOutputBuffers.createInitial(ARBITRARY).withBuffer(bufferId, 0).withBuffer(otherBufferId, 1).withNoMoreBufferIds());
        arbitraryBuffer.enqueue(ImmutableList.of(serializePage(createPage(0)), serializePage(createPage(1))));
        assertThat(getFuture(arbitraryBuffer.readAhead(otherBufferId, 0, 0, sizeOfPages(2).toBytes()), NO_WAIT).serializedPages()).hasSize(2);
    }

    /// Only a buffer whose producer must not wait for its consumers spills, and only where it can.
    @ParameterizedTest
    @EnumSource(value = BufferType.class, names = "UNDECIDED", mode = EXCLUDE)
    public void testSpillableBufferSelection(BufferType type)
    {
        PipelinedOutputBuffers outputBuffers = PipelinedOutputBuffers.createInitial(type)
                .withBuffer(new OutputBufferId(0), 0)
                .withBuffer(new OutputBufferId(1), 0)
                .withNoMoreBufferIds();
        OutputBufferSpill spill = new OutputBufferSpill(new TestingSpillSegmentStore(), _ -> {}, Optional::empty, MaintenanceHeadroom.NONE, DataSize.of(1, MEGABYTE), DataSize.of(1, MEGABYTE));
        for (boolean noBlockOnFull : new boolean[] {false, true}) {
            for (Optional<OutputBufferSpill> optionalSpill : ImmutableList.of(Optional.<OutputBufferSpill>empty(), Optional.of(spill))) {
                LazyOutputBuffer buffer = createUninitializedBuffer(DataSize.of(1, MEGABYTE), () -> {}, optionalSpill);
                buffer.setOutputBuffers(noBlockOnFull ? outputBuffers.withNoBlockOnFull() : outputBuffers);
                OutputBufferInfo info = buffer.getInfo();
                assertThat(info.type()).isEqualTo(type.name());
                assertThat(info.metrics().orElseThrow().getMetrics().containsKey(SPILLED_SEGMENTS_METRIC_NAME))
                        .isEqualTo(noBlockOnFull && optionalSpill.isPresent() && type != ARBITRARY);
            }
        }
    }

    @Test
    public void testUndecidedTypeIsChosen()
            throws Exception
    {
        PipelinedOutputBuffers undecided = createUndecided(DataSize.ofBytes(10));
        JsonCodec<OutputBuffers> codec = jsonCodec(OutputBuffers.class);
        assertThat(codec.fromJson(codec.toJson(undecided))).isEqualTo(undecided);
        for (BufferType type : List.of(BROADCAST, PARTITIONED)) {
            AtomicInteger notifications = new AtomicInteger();
            LazyOutputBuffer buffer = createUninitializedBuffer(DataSize.of(1, MEGABYTE), notifications::incrementAndGet, Optional.empty());
            buffer.setOutputBuffers(undecided);
            assertThat(buffer.usesExternalStorage()).isFalse();
            assertThat(buffer.getUtilization()).isZero();
            assertThat(buffer.getStatus()).isEqualTo(OutputBufferStatus.initial());
            assertThat(buffer.getInfo().type()).isEqualTo("UNDECIDED");
            assertThat(buffer.getPeakMemoryUsage()).isZero();
            ListenableFuture<BufferResult> read = buffer.get(new OutputBufferId(0), 0, DataSize.of(1, MEGABYTE));
            assertThat(read.isDone()).isFalse();

            // Whatever can settle the choice is announced once
            UndecidedOutput output = buffer.getUndecidedOutput().orElseThrow();
            output.addBufferedBytes(10);
            assertThat(notifications).hasValue(0);
            output.addBufferedBytes(1);
            output.addBufferedBytes(1);
            assertThat(notifications).hasValue(1);
            output.setCannotBufferMore();
            output.setCannotBufferMore();
            assertThat(notifications).hasValue(2);
            output.setInputFinished();
            output.setInputFinished();
            assertThat(notifications).hasValue(3);
            assertThat(output.getStatus()).isEqualTo(new UndecidedOutputStatus(DataSize.ofBytes(12), true, true));

            PipelinedOutputBuffers arbitrary = PipelinedOutputBuffers.createInitial(ARBITRARY);
            assertThatThrownBy(() -> undecided.checkValidTransition(arbitrary)).isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(() -> buffer.setOutputBuffers(arbitrary)).isInstanceOf(IllegalStateException.class);
            assertThat(output.getDecision().isDone()).isFalse();

            PipelinedOutputBuffers chosen = PipelinedOutputBuffers.createInitial(type)
                    .withBuffer(new OutputBufferId(0), 0)
                    .withNoMoreBufferIds();
            undecided.checkValidTransition(chosen);
            assertThatThrownBy(() -> chosen.checkValidTransition(undecided)).isInstanceOf(IllegalStateException.class);
            buffer.setOutputBuffers(chosen);
            assertThat(output.getDecision().get()).contains(type);
            // A late repeat of the first update changes nothing
            buffer.setOutputBuffers(undecided);
            addPage(buffer, createPage(0), 0);
            assertThat(read.get().serializedPages()).hasSize(1);
        }
    }

    @Test
    public void testUndecidedBroadcastBufferSize()
    {
        // The task can lower the configured size but not raise it
        for (int limit : List.of(2, 4)) {
            LazyOutputBuffer buffer = createUninitializedBuffer(sizeOfPages(3));
            buffer.setOutputBuffers(createUndecided(DataSize.ofBytes(10)));
            buffer.getUndecidedOutput().orElseThrow().setMaxBroadcastBufferSize(sizeOfPages(limit));
            buffer.setOutputBuffers(PipelinedOutputBuffers.createInitial(BROADCAST)
                    .withBuffer(new OutputBufferId(0), 0)
                    .withNoMoreBufferIds());
            int capacity = min(limit, 3);
            for (int page = 0; page < capacity; page++) {
                addPage(buffer, createPage(page), 0);
            }
            assertThat(enqueuePage(buffer, createPage(capacity), 0).isDone()).isFalse();
        }
    }

    @Test
    public void testUndecidedBufferEnds()
            throws Exception
    {
        for (Consumer<OutputBuffer> end : List.<Consumer<OutputBuffer>>of(OutputBuffer::abort, OutputBuffer::destroy)) {
            LazyOutputBuffer buffer = createUninitializedBuffer();
            buffer.setOutputBuffers(createUndecided(DataSize.ofBytes(10)));
            ListenableFuture<BufferResult> read = buffer.get(new OutputBufferId(0), 0, DataSize.of(1, MEGABYTE));
            end.accept(buffer);
            assertThat(buffer.getUndecidedOutput().orElseThrow().getDecision().get()).isEmpty();
            assertThat(read.get().serializedPages()).isEmpty();
            // The canceled task still ends its output
            buffer.setNoMorePages();
        }
    }

    private static LazyOutputBuffer createUninitializedBuffer()
    {
        return createUninitializedBuffer(DataSize.of(1, MEGABYTE));
    }

    private static LazyOutputBuffer createUninitializedBuffer(DataSize maxBufferSize)
    {
        return createUninitializedBuffer(maxBufferSize, () -> {}, Optional.empty());
    }

    private static LazyOutputBuffer createUninitializedBuffer(DataSize maxBufferSize, Runnable notifyStatusChanged, Optional<OutputBufferSpill> spill)
    {
        return new LazyOutputBuffer(
                new TaskId(new StageId(new QueryId("query"), 0), 0, 0),
                0,
                directExecutor(),
                maxBufferSize,
                maxBufferSize,
                Lazy.from(() -> new SimpleLocalMemoryContext(newSimpleAggregatedMemoryContext(), TestLazyOutputBuffer.class.getSimpleName())),
                notifyStatusChanged,
                new ExchangeManagerRegistry(OpenTelemetry.noop(), Tracing.noopTracer(), new SecretsResolver(ImmutableMap.of()), new ExchangeManagerConfig()),
                spill,
                _ -> {});
    }
}
