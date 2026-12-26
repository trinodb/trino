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
package io.trino.operator.aggregation.partial;

import io.airlift.units.DataSize;
import org.junit.jupiter.api.Test;

import java.util.OptionalLong;

import static org.assertj.core.api.Assertions.assertThat;

final class TestPartialAggregationController
{
    private static final int LIMIT = 100;

    @Test
    void testSingleSampler()
    {
        PartialAggregationController controller = new PartialAggregationController(DataSize.ofBytes(LIMIT), 0.8, true);
        controller.onFlush(2 * LIMIT, 100, OptionalLong.of(100));
        assertThat(controller.isPartialAggregationDisabled()).isTrue();
        assertThat(controller.tryStartSample()).isFalse();

        // Enough bypassed input offers one turn, and only one
        controller.onFlush(300 * LIMIT, 100, OptionalLong.empty());
        assertThat(controller.isPartialAggregationDisabled()).isTrue();
        assertThat(controller.tryStartSample()).isTrue();
        assertThat(controller.tryStartSample()).isFalse();
        controller.onFlush(300 * LIMIT, 100, OptionalLong.empty());
        assertThat(controller.tryStartSample()).isFalse();

        // The turn is offered again after a small sample, and after an abandoned turn. The small
        // samples add up to a decision to stay disabled, and other flushes do not count.
        controller.onSampleFlush(LIMIT, 100, 90);
        assertThat(controller.tryStartSample()).isTrue();
        controller.releaseSample();
        controller.onFlush(LIMIT, 1000, OptionalLong.of(1));
        assertThat(controller.tryStartSample()).isTrue();
        controller.onSampleFlush(LIMIT, 100, 90);
        assertThat(controller.isPartialAggregationDisabled()).isTrue();
        assertThat(controller.tryStartSample()).isFalse();

        // A sample that reduces rows enables partial aggregation for all the operators
        controller.onFlush(300 * LIMIT, 100, OptionalLong.empty());
        assertThat(controller.tryStartSample()).isTrue();
        controller.onSampleFlush(2 * LIMIT, 100, 10);
        assertThat(controller.isPartialAggregationDisabled()).isFalse();
        assertThat(controller.tryStartSample()).isFalse();
    }

    @Test
    void testEnableFromUnfinishedSample()
    {
        PartialAggregationController controller = new PartialAggregationController(DataSize.ofBytes(LIMIT), 0.8, true);
        controller.onFlush(2 * LIMIT, 100, OptionalLong.of(100));
        controller.onFlush(300 * LIMIT, 100, OptionalLong.empty());
        assertThat(controller.tryStartSample()).isTrue();

        // Too little input to decide, and then rows that a larger table may still reduce
        assertThat(controller.tryEnableFromSample(LIMIT, 100, 10)).isFalse();
        assertThat(controller.tryEnableFromSample(2 * LIMIT, 100, 90)).isFalse();
        assertThat(controller.isPartialAggregationDisabled()).isTrue();

        assertThat(controller.tryEnableFromSample(3 * LIMIT, 200, 90)).isTrue();
        assertThat(controller.isPartialAggregationDisabled()).isFalse();
    }
}
