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

import com.google.common.collect.ImmutableList;
import io.trino.sql.planner.plan.PlanNodeId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.List;
import java.util.OptionalInt;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;

import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.testing.TestingTaskContext.createTaskContext;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.Executors.newScheduledThreadPool;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_METHOD;

@TestInstance(PER_METHOD)
public class TestDriverFactory
{
    private ExecutorService executor;
    private ScheduledExecutorService scheduledExecutor;
    private PipelineContext pipelineContext;

    @BeforeEach
    public void setUp()
    {
        executor = newCachedThreadPool(daemonThreadsNamed(getClass().getSimpleName() + "-%s"));
        scheduledExecutor = newScheduledThreadPool(2, daemonThreadsNamed(getClass().getSimpleName() + "-scheduledExecutor-%s"));
        pipelineContext = createTaskContext(executor, scheduledExecutor, TEST_SESSION)
                .addPipelineContext(0, true, true, false);
    }

    @AfterEach
    public void tearDown()
    {
        executor.shutdownNow();
        scheduledExecutor.shutdownNow();
    }

    @Test
    @Timeout(10)
    public void testConcurrentCreateDriverDoesNotSerialize()
            throws Exception
    {
        int driverCount = 4;
        CyclicBarrier barrier = new CyclicBarrier(driverCount);
        OperatorFactory barrierFactory = new OperatorFactory()
        {
            @Override
            public Operator createOperator(DriverContext driverContext)
            {
                try {
                    barrier.await(5, SECONDS);
                }
                catch (Exception e) {
                    throw new RuntimeException(e);
                }
                return new ValuesOperator(driverContext.addOperatorContext(0, new PlanNodeId("values"), "values"), ImmutableList.of());
            }

            @Override
            public void noMoreOperators() {}

            @Override
            public OperatorFactory duplicate()
            {
                throw new UnsupportedOperationException();
            }
        };
        OperatorFactory sinkFactory = new DevNullOperator.DevNullOperatorFactory(1, new PlanNodeId("sink"));
        DriverFactory driverFactory = new DriverFactory(0, true, true, ImmutableList.of(barrierFactory, sinkFactory), OptionalInt.of(driverCount));

        List<Future<Driver>> futures = new ArrayList<>();
        for (int i = 0; i < driverCount; i++) {
            futures.add(executor.submit(() -> driverFactory.createDriver(pipelineContext.addDriverContext())));
        }

        for (Future<Driver> future : futures) {
            try (Driver driver = future.get(5, SECONDS)) {
                assertThat(driver).isNotNull();
            }
        }
        driverFactory.noMoreDrivers();
        assertThat(driverFactory.isNoMoreDrivers()).isTrue();
    }

    @Test
    @Timeout(10)
    public void testNoMoreDriversWaitsForInFlightCreateDriver()
            throws Exception
    {
        CountDownLatch insideCreate = new CountDownLatch(1);
        CountDownLatch allowCreateToFinish = new CountDownLatch(1);
        AtomicBoolean noMoreOperatorsCalled = new AtomicBoolean();
        AtomicBoolean sawNoMoreOperatorsDuringCreate = new AtomicBoolean();

        OperatorFactory slowFactory = new OperatorFactory()
        {
            @Override
            public Operator createOperator(DriverContext driverContext)
            {
                insideCreate.countDown();
                try {
                    assertThat(allowCreateToFinish.await(5, SECONDS)).isTrue();
                }
                catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException(e);
                }
                sawNoMoreOperatorsDuringCreate.set(noMoreOperatorsCalled.get());
                return new ValuesOperator(driverContext.addOperatorContext(0, new PlanNodeId("values"), "values"), ImmutableList.of());
            }

            @Override
            public void noMoreOperators()
            {
                noMoreOperatorsCalled.set(true);
            }

            @Override
            public OperatorFactory duplicate()
            {
                throw new UnsupportedOperationException();
            }
        };
        OperatorFactory sinkFactory = new DevNullOperator.DevNullOperatorFactory(1, new PlanNodeId("sink"));
        DriverFactory driverFactory = new DriverFactory(0, true, true, ImmutableList.of(slowFactory, sinkFactory), OptionalInt.empty());

        Future<Driver> createFuture = executor.submit(() -> driverFactory.createDriver(pipelineContext.addDriverContext()));
        assertThat(insideCreate.await(5, SECONDS)).isTrue();

        Future<?> closeFuture = executor.submit(driverFactory::noMoreDrivers);
        // noMoreDrivers must block until in-flight createDriver releases the read lock
        assertThat(noMoreOperatorsCalled.get()).isFalse();

        allowCreateToFinish.countDown();
        try (Driver driver = createFuture.get(5, SECONDS)) {
            assertThat(driver).isNotNull();
        }
        closeFuture.get(5, SECONDS);

        assertThat(sawNoMoreOperatorsDuringCreate.get()).isFalse();
        assertThat(noMoreOperatorsCalled.get()).isTrue();
        assertThat(driverFactory.isNoMoreDrivers()).isTrue();
        assertThatThrownBy(() -> driverFactory.createDriver(pipelineContext.addDriverContext()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("noMoreDrivers is already set");
    }
}
