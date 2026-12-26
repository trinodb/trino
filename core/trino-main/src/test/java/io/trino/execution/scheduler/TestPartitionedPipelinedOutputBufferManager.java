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

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.execution.buffer.PipelinedOutputBuffers;
import io.trino.execution.buffer.PipelinedOutputBuffers.OutputBufferId;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_ARBITRARY_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_HASH_DISTRIBUTION;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestPartitionedPipelinedOutputBufferManager
{
    @Test
    public void test()
    {
        PartitionedPipelinedOutputBufferManager hashOutputBufferManager = new PartitionedPipelinedOutputBufferManager(FIXED_HASH_DISTRIBUTION, 4);

        // output buffers are set immediately when the manager is created
        assertOutputBuffers(hashOutputBufferManager.getOutputBuffers());

        // add buffers, which does not cause an error
        hashOutputBufferManager.addOutputBuffer(new OutputBufferId(0));
        assertOutputBuffers(hashOutputBufferManager.getOutputBuffers());
        hashOutputBufferManager.addOutputBuffer(new OutputBufferId(3));
        assertOutputBuffers(hashOutputBufferManager.getOutputBuffers());

        // try to a buffer out side of the partition range, which should result in an error
        assertThatThrownBy(() -> hashOutputBufferManager.addOutputBuffer(new OutputBufferId(5)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Unexpected new output buffer 5");
        assertOutputBuffers(hashOutputBufferManager.getOutputBuffers());

        // try to set no more buffers again, which should not result in an error
        // and output buffers should not change
        hashOutputBufferManager.noMoreBuffers();
        assertOutputBuffers(hashOutputBufferManager.getOutputBuffers());
    }

    @Test
    public void testAbandonBuffer()
    {
        PartitionedPipelinedOutputBufferManager hashOutputBufferManager = new PartitionedPipelinedOutputBufferManager(FIXED_HASH_DISTRIBUTION, 4);
        PipelinedOutputBuffers initialOutputBuffers = hashOutputBufferManager.getOutputBuffers();

        hashOutputBufferManager.abandonBuffers(ImmutableSet.of(new OutputBufferId(2)));
        PipelinedOutputBuffers outputBuffers = hashOutputBufferManager.getOutputBuffers();
        assertOutputBuffers(outputBuffers);
        assertThat(outputBuffers.getVersion()).isEqualTo(initialOutputBuffers.getVersion() + 1);
        assertThat(outputBuffers.getAbandonedBufferIds()).containsExactly(new OutputBufferId(2));
        initialOutputBuffers.checkValidTransition(outputBuffers);

        hashOutputBufferManager.abandonBuffers(ImmutableSet.of(new OutputBufferId(2)));
        assertThat(hashOutputBufferManager.getOutputBuffers()).isSameAs(outputBuffers);

        assertThatThrownBy(() -> outputBuffers.checkValidTransition(initialOutputBuffers))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("newOutputBuffers version is older");
    }

    @Test
    public void testMultipleConsumers()
    {
        PartitionedPipelinedOutputBufferManager outputBufferManager = new PartitionedPipelinedOutputBufferManager(FIXED_HASH_DISTRIBUTION, 3, 2);

        PipelinedOutputBuffers outputBuffers = outputBufferManager.getOutputBuffers();
        assertThat(outputBuffers.isNoMoreBufferIds()).isTrue();
        assertThat(outputBuffers.isNoBlockOnFull()).isTrue();
        // consumer c reads partition p from buffer p * 2 + c
        assertThat(outputBuffers.getBuffers()).isEqualTo(ImmutableMap.of(
                new OutputBufferId(0), 0,
                new OutputBufferId(1), 0,
                new OutputBufferId(2), 1,
                new OutputBufferId(3), 1,
                new OutputBufferId(4), 2,
                new OutputBufferId(5), 2));

        outputBufferManager.addOutputBuffer(new OutputBufferId(5));
        assertThatThrownBy(() -> outputBufferManager.addOutputBuffer(new OutputBufferId(6)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Unexpected new output buffer 6");
    }

    @Test
    public void testSingleConsumerBlocksOnFull()
    {
        assertThat(new PartitionedPipelinedOutputBufferManager(FIXED_HASH_DISTRIBUTION, 3).getOutputBuffers().isNoBlockOnFull()).isFalse();
        assertThat(new PartitionedPipelinedOutputBufferManager(FIXED_HASH_DISTRIBUTION, 3, 1).getOutputBuffers().isNoBlockOnFull()).isFalse();
    }

    @Test
    public void testArbitraryOutputWithMultipleConsumers()
    {
        assertThatThrownBy(() -> new PartitionedPipelinedOutputBufferManager(FIXED_ARBITRARY_DISTRIBUTION, 3, 2))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Arbitrary output cannot have several consumers");
    }

    @Test
    public void testAbandonBufferOfOneOfMultipleConsumers()
    {
        PartitionedPipelinedOutputBufferManager outputBufferManager = new PartitionedPipelinedOutputBufferManager(FIXED_HASH_DISTRIBUTION, 3, 2);
        PipelinedOutputBuffers initialOutputBuffers = outputBufferManager.getOutputBuffers();

        // consumer 1 stops reading partition 2
        outputBufferManager.abandonBuffers(ImmutableSet.of(new OutputBufferId(5)));
        PipelinedOutputBuffers outputBuffers = outputBufferManager.getOutputBuffers();
        assertThat(outputBuffers.getAbandonedBufferIds()).containsExactly(new OutputBufferId(5));
        assertThat(outputBuffers.getBuffers()).isEqualTo(initialOutputBuffers.getBuffers());
        assertThat(outputBuffers.isNoMoreBufferIds()).isTrue();
        assertThat(outputBuffers.isNoBlockOnFull()).isTrue();
        initialOutputBuffers.checkValidTransition(outputBuffers);

        assertThatThrownBy(() -> outputBufferManager.abandonBuffers(ImmutableSet.of(new OutputBufferId(6))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Unknown buffers [6]");
    }

    private static void assertOutputBuffers(PipelinedOutputBuffers outputBuffers)
    {
        assertThat(outputBuffers).isNotNull();
        assertThat(outputBuffers.getVersion() > 0).isTrue();
        assertThat(outputBuffers.isNoMoreBufferIds()).isTrue();
        Map<OutputBufferId, Integer> buffers = outputBuffers.getBuffers();
        assertThat(buffers).hasSize(4);
        for (int partition = 0; partition < 4; partition++) {
            assertThat(buffers).containsEntry(new OutputBufferId(partition), Integer.valueOf(partition));
        }
    }
}
