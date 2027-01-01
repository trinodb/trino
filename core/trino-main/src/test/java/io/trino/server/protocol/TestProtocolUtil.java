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
package io.trino.server.protocol;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import io.airlift.units.Duration;
import io.trino.client.Column;
import io.trino.client.ProgressEstimate;
import io.trino.execution.progress.QueryProgressEstimate;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;

import static io.trino.execution.progress.QueryProgressEstimate.State.RUNNING;
import static io.trino.execution.progress.QueryProgressEstimate.StatusFlag.SPILLING;
import static io.trino.server.protocol.ProtocolUtil.createColumn;
import static io.trino.server.protocol.ProtocolUtil.toProgressEstimate;
import static io.trino.spi.type.IntervalField.DAY;
import static io.trino.spi.type.IntervalField.SECOND;
import static io.trino.type.IntervalDayTimeType.createIntervalDayTimeType;
import static io.trino.type.IntervalYearMonthType.INTERVAL_YEAR_MONTH;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

class TestProtocolUtil
{
    @Test
    void testIntervalCapability()
    {
        for (Type type : List.of(createIntervalDayTimeType(DAY, SECOND, 9, 6), createIntervalDayTimeType(DAY, SECOND, 9, 12), INTERVAL_YEAR_MONTH)) {
            Column legacy = createColumn("value", type, true, true, true, true, false);
            assertThat(legacy.getTypeSignature().getArguments()).isEmpty();
            assertThat(legacy.getType()).isEqualTo(legacy.getTypeSignature().getRawType());
            Column precise = createColumn("value", type, true, true, true, true, true);
            assertThat(precise.getTypeSignature().getArguments()).hasSize(type.getTypeDescriptor().getParameters().size());
            assertThat(precise.getType()).isEqualToIgnoringCase(type.getDisplayName());
        }
    }

    @Test
    void testNestedIntervalCapability()
    {
        Type type = RowType.anonymous(List.of(new ArrayType(createIntervalDayTimeType(DAY, SECOND, 9, 12))));
        Column legacy = createColumn("value", type, true, true, true, true, false);
        assertThat(legacy.getType()).isEqualTo("row(array(interval day to second))");
        assertThat(legacy.getTypeSignature().getArguments().getFirst().getNamedTypeSignature().getTypeSignature()
                .getArguments().getFirst().getTypeSignature().getArguments()).isEmpty();
        Column precise = createColumn("value", type, true, true, true, true, true);
        assertThat(precise.getTypeSignature().getArguments().getFirst().getNamedTypeSignature().getTypeSignature()
                .getArguments().getFirst().getTypeSignature().getArguments()).hasSize(4);
    }

    @Test
    void testProgressEstimate()
    {
        ProgressEstimate estimate = toProgressEstimate(new QueryProgressEstimate(
                RUNNING,
                41.5,
                0.95,
                Optional.of(new Duration(70, SECONDS)),
                Optional.of(new Duration(100, SECONDS)),
                Optional.of(new Duration(140, SECONDS)),
                new Duration(1000, SECONDS),
                ImmutableSet.of(SPILLING),
                ImmutableList.of()));
        assertThat(estimate.getState()).isEqualTo("RUNNING");
        assertThat(estimate.getProgressPercentage()).isEqualTo(41.5);
        assertThat(estimate.getConfidenceLevel()).isEqualTo(0.95);
        assertThat(estimate.getRemainingTimeLowMillis()).hasValue(70_000);
        assertThat(estimate.getRemainingTimeMedianMillis()).hasValue(100_000);
        assertThat(estimate.getRemainingTimeHighMillis()).hasValue(140_000);
        assertThat(estimate.getStatusFlags()).containsExactly("SPILLING");

        ProgressEstimate queued = toProgressEstimate(QueryProgressEstimate.notStarted(true));
        assertThat(queued.getState()).isEqualTo("ESTIMATING");
        assertThat(queued.getRemainingTimeLowMillis()).isEmpty();
        assertThat(queued.getStatusFlags()).containsExactly("QUEUED");
    }
}
