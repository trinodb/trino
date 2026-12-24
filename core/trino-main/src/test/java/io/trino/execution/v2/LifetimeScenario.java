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
import io.trino.execution.SplitRunner.BlockedReason;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.spi.Page;
import jakarta.annotation.Nullable;

import java.util.EnumMap;
import java.util.List;
import java.util.Map;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.execution.SplitRunner.BlockedReason.MEMORY;
import static io.trino.execution.SplitRunner.BlockedReason.OUTPUT;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;

public final class LifetimeScenario
{
    public enum Outcome
    {
        FINISH,
        STOP,
        FAIL,
        CANCEL_MEMORY,
        CANCEL_OUTPUT,
    }

    public record Blocked(TestingExchangeDriver driver, V2DriverHarness.GatedSink sink) {}

    @FunctionalInterface
    public interface BlockedCheck
    {
        void check(Blocked blocked)
                throws Exception;
    }

    private final V2DriverHarness harness;
    private final List<OperatorFactory> operators;
    private final Map<BlockedReason, BlockedCheck> checks = new EnumMap<>(BlockedReason.class);
    @Nullable
    private EndpointFactory<Source> source;
    @Nullable
    private Long freeBytes;
    @Nullable
    private BlockedCheck afterDone;

    private LifetimeScenario(V2DriverHarness harness, List<OperatorFactory> operators)
    {
        this.harness = requireNonNull(harness, "harness is null");
        this.operators = ImmutableList.copyOf(operators);
    }

    public static LifetimeScenario of(V2DriverHarness harness, OperatorFactory... operators)
    {
        return new LifetimeScenario(harness, ImmutableList.copyOf(operators));
    }

    public LifetimeScenario input(List<Page> pages)
    {
        source = V2DriverHarness.values(pages);
        return this;
    }

    public LifetimeScenario pressure(long freeBytes)
    {
        checkArgument(freeBytes >= 0, "freeBytes is negative");
        this.freeBytes = freeBytes;
        return this;
    }

    public LifetimeScenario at(BlockedReason reason, BlockedCheck check)
    {
        checks.put(requireNonNull(reason, "reason is null"), requireNonNull(check, "check is null"));
        return this;
    }

    public LifetimeScenario afterDone(BlockedCheck afterDone)
    {
        this.afterDone = requireNonNull(afterDone, "afterDone is null");
        return this;
    }

    public void run(Outcome outcome)
            throws Exception
    {
        requireNonNull(outcome, "outcome is null");
        checkArgument(outcome != Outcome.CANCEL_MEMORY || freeBytes != null, "CANCEL_MEMORY requires pressure()");
        EndpointFactory<Source> inputSource = source != null ? source : V2DriverHarness.values(ImmutableList.of());

        var pool = harness.memoryPool();
        LocalMemoryContext pressure = freeBytes == null ? null : harness.task().aggregateUserMemoryContext().newLocalMemoryContext("pressure");
        if (pressure != null) {
            pressure.setBytes(pool.getFreeBytes() - freeBytes);
        }
        var sink = V2DriverHarness.gatedSink(V2DriverHarness.sinkId(inputSource, operators)).stopOnEmit(outcome == Outcome.STOP);
        try {
            var running = harness.submit(inputSource, operators, sink.factory(pool));
            var state = new Blocked(running, sink);
            if (pressure != null) {
                running.assertBlocked(MEMORY);
                runCheck(MEMORY, state);
                if (outcome == Outcome.CANCEL_MEMORY) {
                    running.cancel();
                    sink.credit().set(null);
                    verifyDone(state, pressure.getBytes());
                    return;
                }
                pressure.setBytes(0);
            }
            running.assertBlocked(OUTPUT);
            runCheck(OUTPUT, state);
            switch (outcome) {
                case FINISH, STOP -> {
                    sink.credit().set(null);
                    running.awaitSuccess();
                }
                case FAIL -> {
                    var failure = new IllegalStateException("output failed");
                    sink.credit().setException(failure);
                    running.assertFailedWith(failure);
                }
                case CANCEL_OUTPUT -> {
                    running.cancel();
                    sink.credit().set(null);
                }
                case CANCEL_MEMORY -> throw new AssertionError();
            }
            verifyDone(state, pressure == null ? 0 : pressure.getBytes());
        }
        finally {
            if (pressure != null) {
                pressure.close();
            }
        }
    }

    private void runCheck(BlockedReason reason, Blocked state)
            throws Exception
    {
        BlockedCheck check = checks.get(reason);
        if (check != null) {
            check.check(state);
        }
    }

    private void verifyDone(Blocked state, long expectedPoolBytes)
            throws Exception
    {
        assertThat(state.driver().driver().getMemoryUsage()).isZero();
        assertThat(harness.memoryPool().getReservedBytes()).isEqualTo(expectedPoolBytes);
        if (afterDone != null) {
            afterDone.check(state);
        }
    }
}
