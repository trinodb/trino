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
package io.trino.parquet;

import io.trino.parquet.BenchmarkPageBoundsFilter.Query;
import io.trino.parquet.BenchmarkPageBoundsFilter.RowOrder;
import io.trino.parquet.BenchmarkPageBoundsFilter.ScanCounters;
import io.trino.tpch.LineItem;
import io.trino.tpch.LineItemGenerator;
import org.junit.jupiter.api.Test;

import static io.trino.parquet.BenchmarkPageBoundsFilter.MAX_SHIP_DATE;
import static io.trino.parquet.BenchmarkPageBoundsFilter.MIN_SHIP_DATE;
import static org.assertj.core.api.Assertions.assertThat;

public class TestBenchmarkPageBoundsFilter
{
    private static final double SCALE_FACTOR = 0.01;

    @Test
    public void testBenchmark()
            throws Exception
    {
        long expectedRangeRows = expectedRows(Query.SHIP_DATE_RANGE);
        long expectedQ6Rows = expectedRows(Query.Q6);

        // sorted data: page bounds skip loading ship_date for interior (and unpushed outside) row groups
        BenchmarkPageBoundsFilter sorted = createBenchmark(RowOrder.SHIP_DATE, Query.SHIP_DATE_RANGE, 1_000);
        for (boolean readerPushdown : new boolean[] {false, true}) {
            sorted.readerPushdown = readerPushdown;

            sorted.pageBounds = false;
            ScanCounters withoutBounds = new ScanCounters();
            assertThat(sorted.scan(withoutBounds)).isEqualTo(expectedRangeRows);

            sorted.pageBounds = true;
            ScanCounters withBounds = new ScanCounters();
            assertThat(sorted.scan(withBounds)).isEqualTo(expectedRangeRows);
            assertThat(withBounds.shipDateLoads)
                    .as("readerPushdown=%s", readerPushdown)
                    .isLessThan(withoutBounds.shipDateLoads);
        }

        sorted.query = Query.Q6;
        sorted.compileProcessor();
        sorted.readerPushdown = false;
        sorted.pageBounds = false;
        ScanCounters q6WithoutBounds = new ScanCounters();
        assertThat(sorted.scan(q6WithoutBounds)).isEqualTo(expectedQ6Rows);
        sorted.pageBounds = true;
        ScanCounters q6WithBounds = new ScanCounters();
        assertThat(sorted.scan(q6WithBounds)).isEqualTo(expectedQ6Rows);
        assertThat(q6WithBounds.shipDateLoads).isLessThan(q6WithoutBounds.shipDateLoads);

        // unsorted data: results match with and without page bounds
        BenchmarkPageBoundsFilter unsorted = createBenchmark(RowOrder.GENERATED, Query.Q6, 20_000);
        for (boolean pageBounds : new boolean[] {false, true}) {
            unsorted.pageBounds = pageBounds;
            assertThat(unsorted.scan()).isEqualTo(expectedQ6Rows);
        }
    }

    private static BenchmarkPageBoundsFilter createBenchmark(RowOrder rowOrder, Query query, int rowGroupRows)
            throws Exception
    {
        BenchmarkPageBoundsFilter benchmark = new BenchmarkPageBoundsFilter();
        benchmark.scaleFactor = SCALE_FACTOR;
        benchmark.rowOrder = rowOrder;
        benchmark.query = query;
        benchmark.rowGroupRows = rowGroupRows;
        benchmark.readerPushdown = true;
        benchmark.pageBounds = false;
        benchmark.setup();
        return benchmark;
    }

    private static long expectedRows(Query query)
    {
        long rows = 0;
        for (LineItem lineItem : new LineItemGenerator(SCALE_FACTOR, 1, 1)) {
            boolean selected = lineItem.shipDate() >= MIN_SHIP_DATE && lineItem.shipDate() < MAX_SHIP_DATE;
            if (query == Query.Q6) {
                selected = selected && lineItem.discount() >= 0.05 && lineItem.discount() <= 0.07 && lineItem.quantity() < 24;
            }
            if (selected) {
                rows++;
            }
        }
        return rows;
    }
}
