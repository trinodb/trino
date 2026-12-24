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
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import io.trino.execution.SplitRunner.BlockedReason;
import io.trino.execution.executor.scheduler.FairScheduler;
import io.trino.execution.v2.scheduler.DriverScheduler;
import io.trino.metadata.Split;
import io.trino.operator.DriverContext;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.CancellationException;

import static io.trino.testing.assertions.Assert.assertEventually;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public record TestingExchangeDriver(DriverContext driver, TestingBlockedReason blocked, ListenableFuture<DriverScheduler> owner, ListenableFuture<Void> done)
{
    public static TestingExchangeDriver submit(FairScheduler scheduler, DriverContext driver, EndpointFactory<Source> source, EndpointFactory<Sink> sink, Runnable driverCreated)
    {
        return submit(scheduler, driver, source, ImmutableList.of(), sink, driverCreated);
    }

    public static TestingExchangeDriver submit(FairScheduler scheduler, DriverContext driver, EndpointFactory<Source> source, List<OperatorFactory> operators, EndpointFactory<Sink> sink, Runnable driverCreated)
    {
        return submit(scheduler, driver, source, operators, sink, Optional.empty(), driverCreated);
    }

    public static TestingExchangeDriver submit(FairScheduler scheduler, DriverContext driver, EndpointFactory<Source> source, List<OperatorFactory> operators, EndpointFactory<Sink> sink, Optional<Split> split, Runnable driverCreated)
    {
        var blocked = new TestingBlockedReason();
        var owner = SettableFuture.<DriverScheduler>create();
        var done = scheduler.submit(scheduler.createGroup(source.name()), 0, schedulerContext -> {
            try (var control = new DriverScheduler(driver, schedulerContext, blocked::block, _ -> {})) {
                owner.set(control);
                Driver.run(driver, control, source, operators, sink, split, driverCreated);
            }
        });
        return new TestingExchangeDriver(driver, blocked, owner, done);
    }

    public void assertBlocked(BlockedReason reason)
    {
        assertEventually(() -> {
            assertThat(blocked.get()).isEqualTo(reason);
            assertThat(driver.isFullyBlocked()).isTrue();
        });
    }

    public void awaitSuccess()
            throws Exception
    {
        done.get(10, SECONDS);
        assertThat(driver.getMemoryUsage()).isZero();
        // The driver context retires a wait's blocked record on the task's notification executor, which can run after the driver finishes
        assertEventually(() -> assertThat(driver.isFullyBlocked()).isFalse());
    }

    public void cancel()
            throws Exception
    {
        owner.get(10, SECONDS).cancel();
        assertThatThrownBy(() -> done.get(10, SECONDS)).hasCauseInstanceOf(CancellationException.class);
        assertThat(driver.getMemoryUsage()).isZero();
    }

    public void assertFailedWith(Throwable failure)
    {
        assertThatThrownBy(() -> done.get(10, SECONDS)).cause().isSameAs(failure);
        assertThat(driver.getMemoryUsage()).isZero();
    }

    public long operatorBytes(int operator)
    {
        return driver.getV2Accounting().operators().get(operator).operatorMemory().usedBytesOpaque();
    }

    public long localOperatorBytes(int operator)
    {
        return driver.getV2Accounting().operators().get(operator).operatorMemory().primarySlotBytesOpaque();
    }

    public long emittingOperatorBytes(int operator)
    {
        return driver.getV2Accounting().operators().get(operator).operatorMemory().emitSlotBytesOpaque();
    }
}
