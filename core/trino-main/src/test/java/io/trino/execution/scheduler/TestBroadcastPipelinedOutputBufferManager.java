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
package io.trino.execution.scheduler;

import com.google.common.collect.ImmutableSet;
import io.trino.execution.buffer.PipelinedOutputBuffers;
import io.trino.execution.buffer.PipelinedOutputBuffers.OutputBufferId;
import org.junit.jupiter.api.Test;

import static io.trino.execution.buffer.PipelinedOutputBuffers.BROADCAST_PARTITION_ID;
import static io.trino.execution.buffer.PipelinedOutputBuffers.BufferType.BROADCAST;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestBroadcastPipelinedOutputBufferManager
{
    @Test
    public void testAbandonBufferAfterNoMoreBuffers()
    {
        BroadcastPipelinedOutputBufferManager outputBufferManager = new BroadcastPipelinedOutputBufferManager();
        outputBufferManager.addOutputBuffer(new OutputBufferId(0));
        outputBufferManager.addOutputBuffer(new OutputBufferId(1));
        outputBufferManager.noMoreBuffers();
        PipelinedOutputBuffers outputBuffers = outputBufferManager.getOutputBuffers();

        outputBufferManager.abandonBuffers(ImmutableSet.of(new OutputBufferId(1)));
        PipelinedOutputBuffers newOutputBuffers = outputBufferManager.getOutputBuffers();
        assertThat(newOutputBuffers.isNoMoreBufferIds()).isTrue();
        assertThat(newOutputBuffers.getBuffers()).isEqualTo(outputBuffers.getBuffers());
        assertThat(newOutputBuffers.getAbandonedBufferIds()).containsExactly(new OutputBufferId(1));
        outputBuffers.checkValidTransition(newOutputBuffers);

        PipelinedOutputBuffers withoutAbandonedBuffer = new PipelinedOutputBuffers(newOutputBuffers.getVersion() + 1, BROADCAST, newOutputBuffers.getBuffers(), true, ImmutableSet.of(), false);
        assertThatThrownBy(() -> newOutputBuffers.checkValidTransition(withoutAbandonedBuffer))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("newOutputBuffers no longer contains abandoned buffers");
    }

    @Test
    public void test()
    {
        BroadcastPipelinedOutputBufferManager hashOutputBufferManager = new BroadcastPipelinedOutputBufferManager();
        assertThat(hashOutputBufferManager.getOutputBuffers()).isEqualTo(PipelinedOutputBuffers.createInitial(BROADCAST));

        hashOutputBufferManager.addOutputBuffer(new OutputBufferId(0));
        PipelinedOutputBuffers expectedOutputBuffers = PipelinedOutputBuffers.createInitial(BROADCAST).withBuffer(new OutputBufferId(0), BROADCAST_PARTITION_ID);
        assertThat(hashOutputBufferManager.getOutputBuffers()).isEqualTo(expectedOutputBuffers);

        hashOutputBufferManager.addOutputBuffer(new OutputBufferId(1));
        hashOutputBufferManager.addOutputBuffer(new OutputBufferId(2));

        expectedOutputBuffers = expectedOutputBuffers.withBuffer(new OutputBufferId(1), BROADCAST_PARTITION_ID);
        expectedOutputBuffers = expectedOutputBuffers.withBuffer(new OutputBufferId(2), BROADCAST_PARTITION_ID);
        assertThat(hashOutputBufferManager.getOutputBuffers()).isEqualTo(expectedOutputBuffers);

        // set no more buffers
        hashOutputBufferManager.addOutputBuffer(new OutputBufferId(3));
        hashOutputBufferManager.noMoreBuffers();
        expectedOutputBuffers = expectedOutputBuffers.withBuffer(new OutputBufferId(3), BROADCAST_PARTITION_ID);
        expectedOutputBuffers = expectedOutputBuffers.withNoMoreBufferIds();
        assertThat(hashOutputBufferManager.getOutputBuffers()).isEqualTo(expectedOutputBuffers);

        // try to add another buffer, which should not result in an error
        // and output buffers should not change
        hashOutputBufferManager.addOutputBuffer(new OutputBufferId(5));
        assertThat(hashOutputBufferManager.getOutputBuffers()).isEqualTo(expectedOutputBuffers);

        // try to set no more buffers again, which should not result in an error
        // and output buffers should not change
        hashOutputBufferManager.noMoreBuffers();
        assertThat(hashOutputBufferManager.getOutputBuffers()).isEqualTo(expectedOutputBuffers);
    }

    @Test
    public void testMultipleConsumers()
    {
        BroadcastPipelinedOutputBufferManager outputBufferManager = new BroadcastPipelinedOutputBufferManager(2);
        assertThat(outputBufferManager.getOutputBuffers().isNoBlockOnFull()).isTrue();

        outputBufferManager.addOutputBuffer(new OutputBufferId(0));
        outputBufferManager.addOutputBuffer(new OutputBufferId(1));
        // the first consumer is done adding buffers
        outputBufferManager.noMoreBuffers();
        assertThat(outputBufferManager.getOutputBuffers().isNoMoreBufferIds()).isFalse();

        // the second consumer still adds buffers
        outputBufferManager.addOutputBuffer(new OutputBufferId(3));
        outputBufferManager.noMoreBuffers();
        PipelinedOutputBuffers outputBuffers = outputBufferManager.getOutputBuffers();
        assertThat(outputBuffers.isNoMoreBufferIds()).isTrue();
        assertThat(outputBuffers.getBuffers().keySet()).containsExactlyInAnyOrder(new OutputBufferId(0), new OutputBufferId(1), new OutputBufferId(3));
    }

    @Test
    public void testAbandonBufferOfOneOfMultipleConsumers()
    {
        BroadcastPipelinedOutputBufferManager outputBufferManager = new BroadcastPipelinedOutputBufferManager(2);
        outputBufferManager.addOutputBuffer(new OutputBufferId(0));
        outputBufferManager.addOutputBuffer(new OutputBufferId(1));
        PipelinedOutputBuffers outputBuffers = outputBufferManager.getOutputBuffers();

        // a task of the first consumer stops reading before the second consumer is done adding buffers
        outputBufferManager.abandonBuffers(ImmutableSet.of(new OutputBufferId(1)));
        PipelinedOutputBuffers newOutputBuffers = outputBufferManager.getOutputBuffers();
        assertThat(newOutputBuffers.getAbandonedBufferIds()).containsExactly(new OutputBufferId(1));
        assertThat(newOutputBuffers.isNoBlockOnFull()).isTrue();
        outputBuffers.checkValidTransition(newOutputBuffers);

        outputBufferManager.addOutputBuffer(new OutputBufferId(2));
        outputBufferManager.noMoreBuffers();
        outputBufferManager.noMoreBuffers();
        PipelinedOutputBuffers finalOutputBuffers = outputBufferManager.getOutputBuffers();
        assertThat(finalOutputBuffers.isNoMoreBufferIds()).isTrue();
        assertThat(finalOutputBuffers.isNoBlockOnFull()).isTrue();
        assertThat(finalOutputBuffers.getAbandonedBufferIds()).containsExactly(new OutputBufferId(1));
        newOutputBuffers.checkValidTransition(finalOutputBuffers);

        PipelinedOutputBuffers blockingOutputBuffers = new PipelinedOutputBuffers(
                finalOutputBuffers.getVersion() + 1,
                BROADCAST,
                finalOutputBuffers.getBuffers(),
                true,
                finalOutputBuffers.getAbandonedBufferIds(),
                false);
        assertThatThrownBy(() -> finalOutputBuffers.checkValidTransition(blockingOutputBuffers))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("noBlockOnFull cannot be unset");
    }
}
