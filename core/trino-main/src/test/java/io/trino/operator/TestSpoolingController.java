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

import io.trino.operator.SpoolingController.MetricSnapshot;
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicLong;

import static io.trino.operator.SpoolingController.Mode.BUFFER;
import static io.trino.operator.SpoolingController.Mode.INLINE;
import static io.trino.operator.SpoolingController.Mode.SPOOL;
import static org.assertj.core.api.Assertions.assertThat;

class TestSpoolingController
{
    @Test
    public void testInlineFirstRowsUntilThresholdThenSpooling()
    {
        var assertion = new SpoolingControllerAssertions(new PipelineSpoolingController(new AtomicLong(), new AtomicLong(), true, 100, 1000, new OperatorSpoolingController(900, 16000)));

        assertion
                .verifyNextMode(10, 100, INLINE)
                .verifyInlined(1, 10, 100)
                .verifyNextMode(10, 100, INLINE)
                .verifyInlined(2, 20, 200)
                .verifyNextMode(50, 400, INLINE)
                .verifyInlined(3, 70, 600)
                .verifyNextMode(50, 400, BUFFER)
                .verifyBuffered(50, 400)
                .verifyNextMode(50, 400, BUFFER)
                .verifyBuffered(100, 800)
                .verifyNextMode(50, 400, SPOOL)
                .verifySpooled(1, 150, 1200)
                .verifyEmptyBuffer()
                .verifyNextMode(39, 399, BUFFER)
                .verifyBuffered(39, 399);
    }

    @Test
    public void testSpoolingTargetSize()
    {
        var assertion = new SpoolingControllerAssertions(new PipelineSpoolingController(new AtomicLong(), new AtomicLong(), false, 0, 0, new OperatorSpoolingController(512, 2048)));

        assertion
                .verifyNextMode(100, 511, BUFFER) // still under the initial segment target
                .verifySpooledSegmentTarget(512)
                .verifyBuffered(100, 511)
                .verifyNextMode(100, 1, SPOOL)
                .verifySpooled(1, 200, 512)
                .verifySpooledSegmentTarget(1024) // target doubles
                .verifyEmptyBuffer()
                .verifyNextMode(1, 333, BUFFER)
                .verifyNextMode(1, 333, BUFFER)
                .verifyNextMode(1, 333, BUFFER)
                .verifyNextMode(1, 333, SPOOL)
                .verifySpooled(2, 204, 512 + 333 * 4)
                .verifyEmptyBuffer()
                .verifySpooledSegmentTarget(2048) // target doubled again
                .verifyNextMode(100, 2047, BUFFER)
                .verifyNextMode(100, 2047, SPOOL)
                .verifyEmptyBuffer()
                .verifySpooledSegmentTarget(2048) // target clamped at max
                .verifySpooled(3, 204 + 200, 512 + 333 * 4 + 2047 * 2);
    }

    @Test
    public void testSpoolingEncoderEfficiency()
    {
        var assertion = new SpoolingControllerAssertions(new PipelineSpoolingController(new AtomicLong(), new AtomicLong(), false, 0, 0, new OperatorSpoolingController(32, 1000)));
        assertion
                .verifyNextMode(1000, 31, BUFFER)
                .verifyBuffered(1000, 31)
                .verifyNextMode(1000, 31, SPOOL)
                .verifySpooled(1, 2000, 62)
                .verifySpooledSegmentTarget(64)
                .verifyEmptyBuffer()
                .verifyNextMode(100, 80, SPOOL)
                .verifySpooled(2, 2100, 142)
                .verifySpooledSegmentTarget(128)
                .verifyEmptyBuffer()
                .verifyNextMode(100, 47, BUFFER) // over segment size
                .verifyBuffered(100, 47)
                .verifyNextMode(54, 1, BUFFER)
                .verifyNextMode(100, 80, SPOOL)
                .verifySpooledSegmentTarget(256)
                .verifyEmptyBuffer()
                .verifyNextMode(100, 43, BUFFER)
                .verifyNextMode(1, 1, BUFFER)
                .verifyNextMode(100, 1, BUFFER)
                .verifyNextMode(100, 211, SPOOL)
                .verifyEmptyBuffer()
                .verifySpooled(4, 2655, 526)
                .verifySpooledSegmentTarget(512);
    }

    @Test
    public void testInliningStopsMutatingSharedCountersAfterLimitsExceeded()
    {
        // Positions limit
        AtomicLong totalInlinedPositions = new AtomicLong();
        AtomicLong totalInlinedSize = new AtomicLong();
        PipelineSpoolingController positionsDriver1 = new PipelineSpoolingController(
                totalInlinedPositions,
                totalInlinedSize,
                true,
                100,
                10_000,
                new OperatorSpoolingController(900, 16_000));
        PipelineSpoolingController positionsDriver2 = new PipelineSpoolingController(
                totalInlinedPositions,
                totalInlinedSize,
                true,
                100,
                10_000,
                new OperatorSpoolingController(900, 16_000));

        assertThat(positionsDriver1.nextMode(60, 600)).isEqualTo(INLINE);
        assertThat(positionsDriver2.nextMode(40, 400)).isEqualTo(INLINE);
        // Zero-row page at exact limit is still allowed
        assertThat(positionsDriver2.nextMode(0, 0)).isEqualTo(INLINE);
        // Each driver fails the reservation once without charging rejected rows, then sets its local exhausted flag
        assertThat(positionsDriver1.nextMode(50, 500)).isEqualTo(BUFFER);
        assertThat(positionsDriver2.nextMode(50, 500)).isEqualTo(BUFFER);
        long positionsAfterExhaustion = totalInlinedPositions.get();
        long sizeAfterExhaustion = totalInlinedSize.get();
        assertThat(positionsAfterExhaustion).isEqualTo(100);
        assertThat(sizeAfterExhaustion).isEqualTo(1000);

        for (int i = 0; i < 100; i++) {
            assertThat(positionsDriver1.nextMode(50, 500)).isIn(BUFFER, SPOOL);
            assertThat(positionsDriver2.nextMode(50, 500)).isIn(BUFFER, SPOOL);
        }

        // Shared atomic counters must not be touched again after exhaustion
        assertThat(totalInlinedPositions.get()).isEqualTo(positionsAfterExhaustion);
        assertThat(totalInlinedSize.get()).isEqualTo(sizeAfterExhaustion);

        // Size limit
        AtomicLong sizeLimitPositions = new AtomicLong();
        AtomicLong sizeLimitBytes = new AtomicLong();
        PipelineSpoolingController sizeDriver1 = new PipelineSpoolingController(
                sizeLimitPositions,
                sizeLimitBytes,
                true,
                10_000,
                1000,
                new OperatorSpoolingController(900, 16_000));
        PipelineSpoolingController sizeDriver2 = new PipelineSpoolingController(
                sizeLimitPositions,
                sizeLimitBytes,
                true,
                10_000,
                1000,
                new OperatorSpoolingController(900, 16_000));

        assertThat(sizeDriver1.nextMode(10, 600)).isEqualTo(INLINE);
        assertThat(sizeDriver1.nextMode(10, 500)).isEqualTo(BUFFER);
        assertThat(sizeDriver2.nextMode(10, 500)).isEqualTo(BUFFER);
        long sizeLimitPositionsAfterExhaustion = sizeLimitPositions.get();
        long sizeLimitBytesAfterExhaustion = sizeLimitBytes.get();
        assertThat(sizeLimitPositionsAfterExhaustion).isEqualTo(10);
        assertThat(sizeLimitBytesAfterExhaustion).isEqualTo(600);

        for (int i = 0; i < 100; i++) {
            assertThat(sizeDriver1.nextMode(10, 500)).isIn(BUFFER, SPOOL);
            assertThat(sizeDriver2.nextMode(10, 500)).isIn(BUFFER, SPOOL);
        }

        assertThat(sizeLimitPositions.get()).isEqualTo(sizeLimitPositionsAfterExhaustion);
        assertThat(sizeLimitBytes.get()).isEqualTo(sizeLimitBytesAfterExhaustion);
    }

    @Test
    public void testRebufferResyncsBufferedAndSpooledMetrics()
    {
        OperatorSpoolingController operatorController = new OperatorSpoolingController(800, 1600);
        SpoolingController controller = new PipelineSpoolingController(
                new AtomicLong(),
                new AtomicLong(),
                false,
                0,
                0,
                operatorController);
        var assertion = new SpoolingControllerAssertions(controller);

        assertion
                .verifyNextMode(50, 700, BUFFER)
                .verifyBuffered(50, 700)
                .verifyNextMode(100, 1500, SPOOL)
                .verifySpooled(1, 150, 2200)
                .verifyEmptyBuffer()
                .verifySpooledSegmentTarget(1600);

        // Simulate a 600-byte trailing partition pushed back to the buffer
        operatorController.subtractSpooled(40, 600);
        controller.execute(BUFFER, 40, 600);

        assertion
                .verifyBuffered(40, 600)
                .verifySpooled(1, 110, 1600)
                // Next 1000-byte page reaches 600 + 1000 = 1600 target immediately
                .verifyNextMode(80, 1000, SPOOL)
                .verifyEmptyBuffer()
                .verifySpooled(2, 230, 3200);
    }

    @Test
    public void testTryInlineTailRespectsSharedBudgetAfterRejectedPage()
    {
        AtomicLong totalInlinedPositions = new AtomicLong();
        AtomicLong totalInlinedSize = new AtomicLong();
        PipelineSpoolingController driver1 = new PipelineSpoolingController(
                totalInlinedPositions,
                totalInlinedSize,
                true,
                100,
                1_000,
                new OperatorSpoolingController(900, 16_000));
        PipelineSpoolingController driver2 = new PipelineSpoolingController(
                totalInlinedPositions,
                totalInlinedSize,
                true,
                100,
                1_000,
                new OperatorSpoolingController(900, 16_000));

        // Oversized page is spooled without permanently exhausting the shared pipeline budget
        assertThat(driver1.nextMode(150, 1_500)).isEqualTo(SPOOL);
        assertThat(totalInlinedPositions.get()).isZero();
        assertThat(totalInlinedSize.get()).isZero();

        // A smaller trailing partition that fits alone can still be inlined, but a second one cannot exceed the shared budget
        assertThat(driver1.tryInlineTail(60, 600)).isTrue();
        assertThat(driver2.tryInlineTail(60, 600)).isFalse();
        assertThat(driver2.tryInlineTail(40, 400)).isTrue();
        assertThat(totalInlinedPositions.get()).isEqualTo(100);
        assertThat(totalInlinedSize.get()).isEqualTo(1_000);
    }

    private record SpoolingControllerAssertions(SpoolingController controller)
    {
        public SpoolingControllerAssertions verifyNextMode(int positionCount, int rawSizeInBytes, SpoolingController.Mode expected)
        {
            assertThat(controller.nextMode(positionCount, rawSizeInBytes))
                    .isEqualTo(expected);

            return this;
        }

        private SpoolingControllerAssertions verifyInlined(int inlinedPages, int inlinedPositions, int inlinedRawBytes)
        {
            MetricSnapshot inlined = controller.getMetrics(INLINE);
            assertThat(inlined.pages())
                    .describedAs("Inlined pages")
                    .isEqualTo(inlinedPages);

            assertThat(inlined.positions())
                    .describedAs("Inlined positions")
                    .isEqualTo(inlinedPositions);

            assertThat(inlined.size())
                    .describedAs("Inlined raw bytes")
                    .isEqualTo(inlinedRawBytes);

            return this;
        }

        private SpoolingControllerAssertions verifySpooled(int spooledPages, int spooledPositions, int spooledRawBytes)
        {
            MetricSnapshot spooled = controller.getMetrics(SPOOL);
            assertThat(spooled.pages())
                    .describedAs("Spooled pages")
                    .isEqualTo(spooledPages);

            assertThat(spooled.positions())
                    .describedAs("Spooled spooledPositions")
                    .isEqualTo(spooledPositions);

            assertThat(spooled.size())
                    .describedAs("Spooled raw bytes")
                    .isEqualTo(spooledRawBytes);

            return this;
        }

        private SpoolingControllerAssertions verifyBuffered(int bufferedPositions, int bufferSize)
        {
            MetricSnapshot buffered = controller.getMetrics(BUFFER);
            assertThat(buffered.positions())
                    .describedAs("Buffered positions")
                    .isEqualTo(bufferedPositions);
            assertThat(buffered.size())
                    .describedAs("Buffered size")
                    .isEqualTo(bufferSize);

            return this;
        }

        private SpoolingControllerAssertions verifySpooledSegmentTarget(long size)
        {
            assertThat(controller.unwrap(OperatorSpoolingController.class).getCurrentSpooledSegmentTarget())
                    .describedAs("Spooled segment target")
                    .isEqualTo(size);

            return this;
        }

        private SpoolingControllerAssertions verifyEmptyBuffer()
        {
            return this.verifyBuffered(0, 0);
        }
    }
}
