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
import com.google.common.util.concurrent.SettableFuture;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.metadata.Split;
import io.trino.spi.Page;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorSplit;
import io.trino.spi.connector.ConnectorTableCredentials;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.function.table.ConnectorTableFunctionHandle;
import io.trino.spi.function.table.TableFunctionProcessorProvider;
import io.trino.spi.function.table.TableFunctionProcessorState;
import io.trino.spi.function.table.TableFunctionSplitProcessor;
import io.trino.split.EmptySplit;
import io.trino.sql.planner.plan.PlanNodeId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;

import static io.trino.RowPagesBuilder.rowPagesBuilder;
import static io.trino.execution.SplitRunner.BlockedReason.MEMORY;
import static io.trino.execution.SplitRunner.BlockedReason.OUTPUT;
import static io.trino.execution.SplitRunner.BlockedReason.SOURCE;
import static io.trino.execution.v2.TestingBatches.collectPages;
import static io.trino.execution.v2.V2DriverHarness.sink;
import static io.trino.operator.PageAssertions.assertSameDataInOrder;
import static io.trino.spi.StandardErrorCode.FUNCTION_IMPLEMENTATION_ERROR;
import static io.trino.spi.function.table.TableFunctionProcessorState.Blocked.blocked;
import static io.trino.spi.function.table.TableFunctionProcessorState.Finished.FINISHED;
import static io.trino.spi.function.table.TableFunctionProcessorState.Processed.produced;
import static io.trino.spi.function.table.TableFunctionProcessorState.Processed.usedInput;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.testing.TestingHandles.TEST_CATALOG_HANDLE;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Timeout(30)
final class TestV2LeafTableFunctionSource
{
    private static final PlanNodeId ID = new PlanNodeId("leaf_tf");
    private static final ConnectorTableFunctionHandle HANDLE = new ConnectorTableFunctionHandle() {};
    private static final ConnectorSplit SPLIT = new ConnectorSplit()
    {
        @Override
        public long getRetainedSizeInBytes()
        {
            return 0;
        }
    };

    private final V2DriverHarness harness = V2DriverHarness.create();

    @AfterEach
    void tearDown()
    {
        harness.close();
    }

    private enum Scenario
    {
        EMPTY_SPLIT,
        BLOCKED_RESUME,
        USED_INPUT_ERROR,
        AWAIT_CAPACITY_BEFORE_OPEN,
        WAIT_FOR_PROCESSOR_MEMORY,
        CLOSE_ON_EARLY_STOP,
    }

    @ParameterizedTest
    @EnumSource(Scenario.class)
    void testLifecycle(Scenario scenario)
            throws Exception
    {
        AtomicInteger opened = new AtomicInteger();
        AtomicInteger closed = new AtomicInteger();
        AtomicInteger processed = new AtomicInteger();
        CompletableFuture<Void> sourceReady = new CompletableFuture<>();
        SettableFuture<Void> outputReady = SettableFuture.create();
        List<Page> pages = rowPagesBuilder(BIGINT).row(10L).pageBreak().row(20L).build();
        TableFunctionProcessorProvider provider = new TableFunctionProcessorProvider()
        {
            @Override
            public TableFunctionSplitProcessor getSplitProcessor(
                    ConnectorSession session,
                    ConnectorTableFunctionHandle handle,
                    Optional<ConnectorTableCredentials> tableCredentials,
                    ConnectorSplit split,
                    MemoryContext memoryContext)
            {
                opened.incrementAndGet();
                memoryContext.setBytes(4096);
                return new TableFunctionSplitProcessor()
                {
                    private int step;

                    @Override
                    public TableFunctionProcessorState process()
                    {
                        processed.incrementAndGet();
                        return switch (scenario) {
                            case BLOCKED_RESUME -> switch (step++) {
                                case 0 -> produced(pages.get(0));
                                case 1 -> blocked(sourceReady);
                                case 2 -> produced(pages.get(1));
                                default -> FINISHED;
                            };
                            case USED_INPUT_ERROR -> usedInput();
                            case WAIT_FOR_PROCESSOR_MEMORY -> {
                                if (step++ > 0) {
                                    yield FINISHED;
                                }
                                memoryContext.setBytes(8192);
                                yield produced(new Page(0));
                            }
                            case AWAIT_CAPACITY_BEFORE_OPEN, CLOSE_ON_EARLY_STOP -> step < pages.size() ? produced(pages.get(step++)) : FINISHED;
                            case EMPTY_SPLIT -> throw new AssertionError("EmptySplit must not open processor");
                        };
                    }

                    @Override
                    public void close()
                    {
                        closed.incrementAndGet();
                    }
                };
            }
        };

        EndpointFactory<Source> source = LeafTableFunctionSource.createOperatorFactory(
                0,
                ID,
                TEST_CATALOG_HANDLE,
                provider,
                HANDLE,
                Optional.empty(),
                ImmutableList.of(BIGINT));
        Split split = new Split(TEST_CATALOG_HANDLE, scenario == Scenario.EMPTY_SPLIT ? new EmptySplit(TEST_CATALOG_HANDLE) : SPLIT);
        List<Page> output = new ArrayList<>();
        EndpointFactory<Sink> target = switch (scenario) {
            case AWAIT_CAPACITY_BEFORE_OPEN -> new EndpointFactory<>(1, new PlanNodeId("sink"), "sink", context -> new Sink()
            {
                @Override
                public void awaitCapacity(Runnable beforeWait)
                {
                    context.await(outputReady, OUTPUT);
                }

                @Override
                public boolean emit(Batch input)
                {
                    return collectPages(output).emit(input);
                }
            });
            case CLOSE_ON_EARLY_STOP -> sink(1, _ -> batch -> {
                collectPages(output).emit(batch);
                return false;
            });
            default -> sink(1, _ -> collectPages(output));
        };

        // Leave room for what the processor holds when it opens, but not for what it grows to
        LocalMemoryContext pressure = harness.task().aggregateUserMemoryContext().newLocalMemoryContext("pressure");
        if (scenario == Scenario.WAIT_FOR_PROCESSOR_MEMORY) {
            pressure.setBytes(harness.memoryPool().getFreeBytes() - 8192);
        }
        TestingExchangeDriver driver = harness.submit(harness.newDriver(), source, ImmutableList.of(), target, Optional.of(split));
        switch (scenario) {
            case EMPTY_SPLIT -> {
                driver.awaitSuccess();
                assertThat(opened).hasValue(0);
                assertThat(closed).hasValue(0);
                assertThat(output).isEmpty();
            }
            case BLOCKED_RESUME -> {
                driver.assertBlocked(SOURCE);
                sourceReady.complete(null);
                driver.awaitSuccess();
                assertSameDataInOrder(ImmutableList.of(BIGINT), output, pages);
                assertThat(opened).hasValue(1);
                assertThat(closed).hasValue(1);
            }
            case USED_INPUT_ERROR -> {
                assertThatThrownBy(() -> driver.done().get(10, SECONDS))
                        .hasCauseInstanceOf(TrinoException.class)
                        .cause()
                        .satisfies(e -> assertThat(((TrinoException) e).getErrorCode()).isEqualTo(FUNCTION_IMPLEMENTATION_ERROR.toErrorCode()));
                assertThat(opened).hasValue(1);
                assertThat(closed).hasValue(1);
            }
            case AWAIT_CAPACITY_BEFORE_OPEN -> {
                driver.assertBlocked(OUTPUT);
                assertThat(opened).hasValue(0);
                outputReady.set(null);
                driver.awaitSuccess();
                assertSameDataInOrder(ImmutableList.of(BIGINT), output, pages);
                assertThat(opened).hasValue(1);
                assertThat(closed).hasValue(1);
            }
            case WAIT_FOR_PROCESSOR_MEMORY -> {
                driver.assertBlocked(MEMORY);
                assertThat(processed).hasValue(1);
                pressure.setBytes(0);
                driver.awaitSuccess();
                assertThat(processed).hasValue(2);
                assertThat(output).isEmpty();
                assertThat(closed).hasValue(1);
            }
            case CLOSE_ON_EARLY_STOP -> {
                driver.awaitSuccess();
                assertSameDataInOrder(ImmutableList.of(BIGINT), output, ImmutableList.of(pages.get(0)));
                assertThat(opened).hasValue(1);
                assertThat(closed).hasValue(1);
            }
        }
        assertThat(driver.driver().getMemoryUsage()).isZero();
    }
}
