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
package io.trino.execution.v2;

import com.google.common.collect.ImmutableList;
import io.trino.spi.Page;
import io.trino.spi.statistics.ComputedStatistics;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.StatisticAggregationsDescriptor;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

import static io.trino.RowPagesBuilder.rowPagesBuilder;
import static io.trino.execution.v2.V2DriverHarness.collect;
import static io.trino.execution.v2.V2DriverHarness.values;
import static io.trino.operator.PageAssertions.assertPagesEqual;
import static io.trino.spi.statistics.TableStatisticType.ROW_COUNT;
import static io.trino.spi.type.BigintType.BIGINT;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Timeout(30)
public class TestV2StatisticsWriterOperator
{
    private final V2DriverHarness harness = V2DriverHarness.create();

    @AfterEach
    public void tearDown()
    {
        harness.close();
    }

    enum Scenario
    {
        ROW_COUNT_DISABLED,
        NO_INPUT,
        WRITE_FAILED,
    }

    /**
     * The connector receives the statistics once, even when there are none
     */
    @ParameterizedTest
    @EnumSource(Scenario.class)
    public void testWriteStatistics(Scenario scenario)
            throws Exception
    {
        var failed = new IllegalStateException("failed");
        List<Collection<ComputedStatistics>> written = new ArrayList<>();
        StatisticAggregationsDescriptor.Builder<Integer> descriptor = StatisticAggregationsDescriptor.builder();
        descriptor.addTableStatistic(ROW_COUNT, 0);
        var statistics = StatisticsWriterOperator.createOperatorFactory(
                1,
                new PlanNodeId("statistics"),
                computed -> {
                    written.add(computed);
                    if (scenario == Scenario.WRITE_FAILED) {
                        throw failed;
                    }
                },
                scenario != Scenario.ROW_COUNT_DISABLED,
                descriptor.build());
        List<Page> input = scenario == Scenario.NO_INPUT ? ImmutableList.of() : rowPagesBuilder(BIGINT).row(2L).row(3L).build();
        List<Page> published = new ArrayList<>();
        var writer = harness.submit(values(input), ImmutableList.of(statistics), collect(2, published));
        if (scenario == Scenario.WRITE_FAILED) {
            assertThatThrownBy(() -> writer.done().get(10, SECONDS)).rootCause().isSameAs(failed);
            assertThat(published).isEmpty();
        }
        else {
            writer.awaitSuccess();
            assertPagesEqual(ImmutableList.of(BIGINT), published, rowPagesBuilder(BIGINT).row(scenario == Scenario.NO_INPUT ? 0L : null).build());
        }
        assertThat(written).singleElement().satisfies(computed -> assertThat(computed).hasSize(scenario == Scenario.NO_INPUT ? 0 : 2));
        assertThat(writer.driver().getMemoryUsage()).isZero();
    }
}
