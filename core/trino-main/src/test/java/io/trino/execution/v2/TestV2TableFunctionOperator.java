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
import io.trino.operator.DriverContext;
import io.trino.operator.PagesIndex;
import io.trino.operator.function.RegularTableFunctionPartition.PassThroughColumnSpecification;
import io.trino.spi.Page;
import io.trino.spi.TrinoException;
import io.trino.spi.block.ByteArrayBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.connector.SortOrder;
import io.trino.spi.function.table.ConnectorTableFunctionHandle;
import io.trino.spi.function.table.TableFunctionDataProcessor;
import io.trino.spi.function.table.TableFunctionProcessorProvider;
import io.trino.spi.function.table.TableFunctionProcessorState;
import io.trino.spi.type.Type;
import io.trino.sql.planner.plan.PlanNodeId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;

import static io.trino.RowPagesBuilder.rowPagesBuilder;
import static io.trino.execution.SplitRunner.BlockedReason.OPERATOR;
import static io.trino.execution.v2.TestingBatches.collectPages;
import static io.trino.execution.v2.TestingBatches.fromPage;
import static io.trino.execution.v2.V2DriverHarness.sink;
import static io.trino.execution.v2.V2DriverHarness.source;
import static io.trino.operator.PageAssertions.assertSameDataInOrder;
import static io.trino.spi.StandardErrorCode.GENERIC_USER_ERROR;
import static io.trino.spi.connector.SortOrder.ASC_NULLS_LAST;
import static io.trino.spi.function.table.TableFunctionProcessorState.Blocked.blocked;
import static io.trino.spi.function.table.TableFunctionProcessorState.Finished.FINISHED;
import static io.trino.spi.function.table.TableFunctionProcessorState.Processed.produced;
import static io.trino.spi.function.table.TableFunctionProcessorState.Processed.usedInput;
import static io.trino.spi.function.table.TableFunctionProcessorState.Processed.usedInputAndProduced;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.testing.TestingHandles.TEST_CATALOG_HANDLE;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Timeout(30)
final class TestV2TableFunctionOperator
{
    private static final PlanNodeId ID = new PlanNodeId("table_function");
    private static final ConnectorTableFunctionHandle HANDLE = new ConnectorTableFunctionHandle() {};
    private static final PagesIndex.Factory INDEX_FACTORY = new PagesIndex.TestingFactory(false);
    private static final List<Type> TYPES = ImmutableList.of(BIGINT, BIGINT);

    private final V2DriverHarness harness = V2DriverHarness.create();

    @AfterEach
    void tearDown()
    {
        harness.close();
    }

    private enum Scenario
    {
        MULTI_PARTITION_BORROWED_CLOSE,
        MIXED_SLACK_STABLE_PAGE,
        BLOCKED_RESUME,
        FAILED_FUTURE_AND_THROW_CLOSES_ONCE,
        EARLY_STOP_CLOSES_PROCESSOR,
        EMPTY_KEEP_WHEN_EMPTY,
        EMPTY_PRUNE_WHEN_EMPTY,
        CANCEL_WHILE_BLOCKED,
    }

    @ParameterizedTest
    @EnumSource(Scenario.class)
    void testLifecycle(Scenario scenario)
            throws Exception
    {
        AtomicInteger opened = new AtomicInteger();
        AtomicInteger closed = new AtomicInteger();
        CompletableFuture<Void> ready = new CompletableFuture<>();
        TableFunctionProcessorProvider provider = new TableFunctionProcessorProvider()
        {
            @Override
            public TableFunctionDataProcessor getDataProcessor(ConnectorSession session, ConnectorTableFunctionHandle handle, MemoryContext memoryContext)
            {
                opened.incrementAndGet();
                memoryContext.setBytes(4096);
                return new TableFunctionDataProcessor()
                {
                    private boolean finished;
                    private boolean blockedOnce;
                    private boolean emitted;

                    @Override
                    public TableFunctionProcessorState process(List<Optional<Page>> input)
                    {
                        assertThat(finished).isFalse();
                        if (scenario == Scenario.EMPTY_KEEP_WHEN_EMPTY) {
                            assertThat(input).isNull();
                            if (!emitted) {
                                emitted = true;
                                return produced(new Page(new LongArrayBlock(1, Optional.empty(), new long[] {-1L})));
                            }
                            finished = true;
                            return FINISHED;
                        }
                        if (scenario == Scenario.BLOCKED_RESUME || scenario == Scenario.CANCEL_WHILE_BLOCKED || scenario == Scenario.FAILED_FUTURE_AND_THROW_CLOSES_ONCE) {
                            if (!blockedOnce) {
                                blockedOnce = true;
                                return blocked(ready);
                            }
                            if (scenario == Scenario.FAILED_FUTURE_AND_THROW_CLOSES_ONCE) {
                                throw new TrinoException(GENERIC_USER_ERROR, "processor failed");
                            }
                        }
                        if (input == null) {
                            finished = true;
                            return FINISHED;
                        }
                        Page page = input.getFirst().orElseThrow();
                        if (scenario == Scenario.EARLY_STOP_CLOSES_PROCESSOR) {
                            // Emit a page and hold processor memory; downstream stops on the first chunk
                            // before FINISHED so the operator must close the processor and release memory.
                            if (!emitted) {
                                emitted = true;
                                return produced(page);
                            }
                            return usedInput();
                        }
                        return usedInputAndProduced(page);
                    }

                    @Override
                    public void close()
                    {
                        closed.incrementAndGet();
                    }
                };
            }
        };

        boolean emptyInput = scenario == Scenario.EMPTY_KEEP_WHEN_EMPTY || scenario == Scenario.EMPTY_PRUNE_WHEN_EMPTY;
        boolean mixedSlack = scenario == Scenario.MIXED_SLACK_STABLE_PAGE;
        boolean pruneWhenEmpty = scenario != Scenario.EMPTY_KEEP_WHEN_EMPTY;
        List<Type> types = mixedSlack ? ImmutableList.of(BIGINT, TINYINT) : TYPES;
        List<Integer> partitionChannels = scenario == Scenario.MULTI_PARTITION_BORROWED_CLOSE || scenario == Scenario.EARLY_STOP_CLOSES_PROCESSOR
                ? ImmutableList.of(0)
                : ImmutableList.of();
        List<Integer> sortChannels = scenario == Scenario.MULTI_PARTITION_BORROWED_CLOSE ? ImmutableList.of(1) : ImmutableList.of();
        List<SortOrder> sortOrders = scenario == Scenario.MULTI_PARTITION_BORROWED_CLOSE ? ImmutableList.of(ASC_NULLS_LAST) : ImmutableList.of();
        List<PassThroughColumnSpecification> passThrough = scenario == Scenario.EMPTY_KEEP_WHEN_EMPTY
                ? ImmutableList.of(new PassThroughColumnSpecification(true, 0, -1))
                : ImmutableList.of();
        int properChannels = scenario == Scenario.EMPTY_KEEP_WHEN_EMPTY ? 1 : 2;
        List<List<Integer>> required = scenario == Scenario.EMPTY_KEEP_WHEN_EMPTY ? ImmutableList.of(ImmutableList.of(0)) : ImmutableList.of(ImmutableList.of(0, 1));

        OperatorFactory operator = TableFunctionOperator.createOperatorFactory(
                1,
                ID,
                provider,
                TEST_CATALOG_HANDLE,
                HANDLE,
                properChannels,
                0,
                required,
                Optional.empty(),
                passThrough,
                pruneWhenEmpty,
                partitionChannels,
                sortChannels,
                sortOrders,
                types,
                16,
                INDEX_FACTORY);

        List<Page> inputPages = emptyInput
                ? ImmutableList.of(new Page(0, new LongArrayBlock(0, Optional.empty(), new long[0]), new LongArrayBlock(0, Optional.empty(), new long[0])))
                : mixedSlack
                  ? ImmutableList.of(mixedSlackPage())
                  : rowPagesBuilder(TYPES).row(2L, 30L).row(1L, 20L).pageBreak().row(2L, 10L).row(1L, 5L).build();
        EndpointFactory<Source> inputSource = source(_ -> output -> {
            for (Page page : inputPages) {
                Batch batch = scenario == Scenario.MULTI_PARTITION_BORROWED_CLOSE ? fromPage(page) : Batch.stable(page);
                if (!output.emit(batch)) {
                    return;
                }
            }
        });

        List<Page> output = new ArrayList<>();
        EndpointFactory<Sink> target = scenario == Scenario.EARLY_STOP_CLOSES_PROCESSOR
                ? sink(2, _ -> batch -> {
            collectPages(output).emit(batch);
            return false;
        })
                : sink(2, _ -> collectPages(output));

        DriverContext driverContext = harness.newDriver();
        TestingExchangeDriver driver = harness.submit(driverContext, inputSource, ImmutableList.of(operator), target, Optional.empty());
        switch (scenario) {
            case MULTI_PARTITION_BORROWED_CLOSE -> {
                driver.awaitSuccess();
                assertSameDataInOrder(TYPES, output, rowPagesBuilder(TYPES).row(1L, 5L).row(1L, 20L).row(2L, 10L).row(2L, 30L).build());
                assertThat(opened).hasValue(2);
                assertThat(closed).hasValue(2);
            }
            case MIXED_SLACK_STABLE_PAGE -> {
                driver.awaitSuccess();
                assertSameDataInOrder(types, output, inputPages);
                assertThat(opened).hasValue(1);
                assertThat(closed).hasValue(1);
            }
            case BLOCKED_RESUME -> {
                driver.assertBlocked(OPERATOR);
                ready.complete(null);
                driver.awaitSuccess();
                assertSameDataInOrder(TYPES, output, inputPages);
                assertThat(opened).hasValue(1);
                assertThat(closed).hasValue(1);
            }
            case FAILED_FUTURE_AND_THROW_CLOSES_ONCE -> {
                driver.assertBlocked(OPERATOR);
                ready.completeExceptionally(new IllegalStateException("raw async cause"));
                assertThatThrownBy(() -> driver.done().get(10, SECONDS))
                        .hasCauseInstanceOf(TrinoException.class)
                        .hasMessageContaining("processor failed");
                assertThat(opened).hasValue(1);
                assertThat(closed).hasValue(1);
            }
            case EARLY_STOP_CLOSES_PROCESSOR -> {
                driver.awaitSuccess();
                assertThat(output).hasSize(1);
                assertThat(opened).hasValue(1);
                assertThat(closed).hasValue(1);
            }
            case EMPTY_KEEP_WHEN_EMPTY -> {
                driver.awaitSuccess();
                assertSameDataInOrder(TYPES, output, rowPagesBuilder(TYPES).row(-1L, null).build());
                assertThat(opened).hasValue(1);
                assertThat(closed).hasValue(1);
            }
            case EMPTY_PRUNE_WHEN_EMPTY -> {
                driver.awaitSuccess();
                assertThat(output).isEmpty();
                assertThat(opened).hasValue(0);
                assertThat(closed).hasValue(0);
            }
            case CANCEL_WHILE_BLOCKED -> {
                driver.assertBlocked(OPERATOR);
                driver.cancel();
                assertThatThrownBy(() -> driver.done().get(10, SECONDS)).hasCauseInstanceOf(CancellationException.class);
                assertThat(opened).hasValue(1);
                assertThat(closed).hasValue(1);
            }
        }
        assertThat(driverContext.getPipelineContext().getTaskContext().getQueryContext().getMemoryPool().getReservedBytes()).isZero();
    }

    // Channel 0 (BIGINT) has >4 KiB excess slack while channel 1 (TINYINT) has <4 KiB slack.
    private static Page mixedSlackPage()
    {
        long[] longs = new long[1000];
        byte[] bytes = new byte[1000];
        for (int i = 0; i < 1000; i++) {
            longs[i] = i;
            bytes[i] = (byte) (i & 127);
        }
        return new Page(1000, new LongArrayBlock(1000, Optional.empty(), longs), new ByteArrayBlock(1000, Optional.empty(), bytes))
                .getRegion(0, 10);
    }
}
