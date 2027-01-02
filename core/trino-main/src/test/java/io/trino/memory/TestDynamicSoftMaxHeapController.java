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
package io.trino.memory;

import io.airlift.testing.TestingTicker;
import io.airlift.units.DataSize;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.atomic.AtomicLong;

import static io.airlift.units.DataSize.Unit.GIGABYTE;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

@TestInstance(PER_CLASS)
public class TestDynamicSoftMaxHeapController
{
    private static final TaskId TASK_ID = new TaskId(new StageId("query", 0), 0, 0);
    private static final long INITIAL = gigabytes(32);
    private static final long MAX = gigabytes(128);

    private final ScheduledThreadPoolExecutor executor = new ScheduledThreadPoolExecutor(1);

    @AfterAll
    public void tearDown()
    {
        executor.shutdownNow();
    }

    @Test
    public void testDisabled()
    {
        DynamicSoftMaxHeapController controller = new DynamicSoftMaxHeapController(
                new MemoryPool(DataSize.of(100, GIGABYTE)),
                executor,
                false,
                true,
                () -> fail("SoftMaxHeapSize was read"),
                _ -> fail("SoftMaxHeapSize was changed"),
                MAX,
                new TestingTicker());

        controller.start();
        assertThat(executor.getQueue()).isEmpty();
    }

    @Test
    public void testRaisesWithReservations()
    {
        MemoryPool memoryPool = new MemoryPool(DataSize.of(100, GIGABYTE));
        AtomicLong softMaxHeap = new AtomicLong(INITIAL);
        DynamicSoftMaxHeapController controller = createController(memoryPool, softMaxHeap, new TestingTicker());

        // The initial limit covers small reservations
        memoryPool.reserve(TASK_ID, gigabytes(10));
        controller.updateSoftMaxHeap(INITIAL);
        assertThat(softMaxHeap).hasValue(INITIAL);

        // 1.5 times the user and revocable reservations
        memoryPool.reserve(TASK_ID, gigabytes(20));
        memoryPool.reserveRevocable(TASK_ID, gigabytes(10));
        controller.updateSoftMaxHeap(INITIAL);
        assertThat(softMaxHeap).hasValue(gigabytes(60));

        // A limit lowered from outside is raised again
        softMaxHeap.set(INITIAL);
        controller.updateSoftMaxHeap(INITIAL);
        assertThat(softMaxHeap).hasValue(gigabytes(60));

        memoryPool.reserve(TASK_ID, gigabytes(60));
        controller.updateSoftMaxHeap(INITIAL);
        assertThat(softMaxHeap).hasValue(MAX);
    }

    @Test
    public void testLowersAfterCooldown()
    {
        MemoryPool memoryPool = new MemoryPool(DataSize.of(100, GIGABYTE));
        AtomicLong softMaxHeap = new AtomicLong(INITIAL);
        TestingTicker ticker = new TestingTicker();
        DynamicSoftMaxHeapController controller = createController(memoryPool, softMaxHeap, ticker);

        memoryPool.reserve(TASK_ID, gigabytes(60));
        controller.updateSoftMaxHeap(INITIAL);
        assertThat(softMaxHeap).hasValue(gigabytes(90));

        // Returning to the limit restarts the cooldown
        memoryPool.free(TASK_ID, gigabytes(20));
        ticker.increment(29, SECONDS);
        controller.updateSoftMaxHeap(INITIAL);
        memoryPool.reserve(TASK_ID, gigabytes(20));
        controller.updateSoftMaxHeap(INITIAL);

        memoryPool.free(TASK_ID, gigabytes(30));
        ticker.increment(29, SECONDS);
        controller.updateSoftMaxHeap(INITIAL);
        assertThat(softMaxHeap).hasValue(gigabytes(90));

        // The limit still covers the highest reservation of the cooldown, not only the current one
        memoryPool.free(TASK_ID, gigabytes(30));
        ticker.increment(1, SECONDS);
        controller.updateSoftMaxHeap(INITIAL);
        assertThat(softMaxHeap).hasValue(gigabytes(45));

        // An idle node returns to the initial limit after another cooldown
        ticker.increment(29, SECONDS);
        controller.updateSoftMaxHeap(INITIAL);
        assertThat(softMaxHeap).hasValue(gigabytes(45));
        ticker.increment(1, SECONDS);
        controller.updateSoftMaxHeap(INITIAL);
        assertThat(softMaxHeap).hasValue(INITIAL);
    }

    private DynamicSoftMaxHeapController createController(MemoryPool memoryPool, AtomicLong softMaxHeap, TestingTicker ticker)
    {
        return new DynamicSoftMaxHeapController(memoryPool, executor, true, true, softMaxHeap::get, softMaxHeap::set, MAX, ticker);
    }

    private static long gigabytes(long count)
    {
        return DataSize.of(count, GIGABYTE).toBytes();
    }
}
