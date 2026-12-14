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
package io.trino.operator.join;

import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import io.trino.operator.Driver;
import io.trino.operator.DriverContext;
import io.trino.operator.Operator;
import io.trino.operator.OperatorContext;
import io.trino.spi.Page;
import io.trino.sql.planner.plan.PlanNodeId;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;

import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static com.google.common.util.concurrent.Uninterruptibles.awaitUninterruptibly;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

public final class BuildDriverWakeUp
{
    private BuildDriverWakeUp() {}

    /// Asserts that a driver blocked on the input of `buildOperator` finishes when the probe side finishes,
    /// when the driver runs as soon as it is woken up.
    public static void assertBuildDriverFinishesWhenProbeFinishes(DriverContext driverContext, Operator buildOperator, Runnable finishProbe)
            throws Exception
    {
        Operator source = new BlockedOperator(driverContext.addOperatorContext(0, new PlanNodeId("blocked"), BlockedOperator.class.getSimpleName()));
        Driver driver = Driver.createDriver(driverContext, source, buildOperator);
        ListenableFuture<Void> blocked = driver.processForNumberOfIterations(1);
        assertThat(blocked.isDone()).isFalse();

        CountDownLatch driverRanAfterWakeUp = new CountDownLatch(1);
        // the thread finishing the probe waits here, right after waking up the driver, until the driver has run
        blocked.addListener(() -> awaitUninterruptibly(driverRanAfterWakeUp), directExecutor());

        try (ExecutorService driverExecutor = newVirtualThreadPerTaskExecutor()) {
            Future<Boolean> finishedWhenWokenUp = driverExecutor.submit(() -> {
                try {
                    blocked.get(10, SECONDS);
                    driver.processForNumberOfIterations(1);
                    return driver.isFinished();
                }
                finally {
                    driverRanAfterWakeUp.countDown();
                }
            });

            finishProbe.run();

            assertThat(finishedWhenWokenUp.get(10, SECONDS)).isTrue();
        }
    }

    private static class BlockedOperator
            implements Operator
    {
        private final OperatorContext operatorContext;
        private final SettableFuture<Void> blocked = SettableFuture.create();

        BlockedOperator(OperatorContext operatorContext)
        {
            this.operatorContext = requireNonNull(operatorContext, "operatorContext is null");
        }

        @Override
        public OperatorContext getOperatorContext()
        {
            return operatorContext;
        }

        @Override
        public ListenableFuture<Void> isBlocked()
        {
            return blocked;
        }

        @Override
        public boolean needsInput()
        {
            return false;
        }

        @Override
        public void addInput(Page page)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public Page getOutput()
        {
            return null;
        }

        @Override
        public void finish() {}

        @Override
        public boolean isFinished()
        {
            return false;
        }
    }
}
