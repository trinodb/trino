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
package io.trino.cli;

import io.airlift.units.Duration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;

import static java.util.UUID.randomUUID;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestOutputHandler
{
    private static final Executor EXECUTOR = runnable -> {
        Thread thread = new Thread(runnable, "test-output-handler");
        thread.setDaemon(true);
        thread.start();
    };

    // H2 calls these from the thread reading rows, which does not notice that the statement was cancelled
    private static final CountDownLatch READER_WAITING = new CountDownLatch(1);
    private static final CountDownLatch READER_RELEASED = new CountDownLatch(1);

    @Test
    public void testStoppingEndsTheReader()
            throws Exception
    {
        try (Connection connection = openConnection();
                Statement statement = connection.createStatement()) {
            StatementExecution execution = start(statement, "SELECT X FROM SYSTEM_RANGE(1, 1000000)", 100);
            OutputHandler handler = new OutputHandler(printer(() -> {
                throw new ResultLimitReachedException("enough rows");
            }), 1);

            assertThatThrownBy(() -> handler.processRows(execution))
                    .isInstanceOf(ResultLimitReachedException.class)
                    .hasMessage("enough rows");
            // the reader waiting for room in the queue has ended, and stopping it is not a failure
            assertThat(execution.isFinished()).isTrue();
            assertThat(execution.getFailure()).isEmpty();
        }
    }

    @Test
    public void testFailureReadingFirstRowReleasesWaiters()
            throws Exception
    {
        try (Connection connection = openConnection();
                Statement statement = connection.createStatement()) {
            StatementExecution execution = start(statement, "SELECT 1 / (1 - X) FROM SYSTEM_RANGE(1, 5)", 1);
            assertThat(execution.awaitResults(10, SECONDS)).isTrue();
            assertThat(execution.awaitFinishedUninterruptibly(10, SECONDS)).isTrue();
            assertThat(execution.getFailure()).hasValueSatisfying(failure -> assertThat(failure)
                    .isInstanceOf(SQLException.class)
                    .hasMessageContaining("Division by zero"));
            assertThat(execution.getRows().poll()).isSameAs(StatementExecution.END_OF_ROWS);
        }
    }

    @Test
    public void testReaderFailureBeforeStoppingIsReported()
            throws Exception
    {
        try (Connection connection = openConnection();
                Statement statement = connection.createStatement()) {
            // with a queue of one row, the reader fails while the consumer has the first row
            StatementExecution execution = start(statement, "SELECT 1 / (2 - X) FROM SYSTEM_RANGE(1, 5)", 1);
            OutputHandler handler = new OutputHandler(printer(() -> {
                awaitFailure(execution);
                throw new ResultLimitReachedException("enough rows");
            }), 1);

            assertThatThrownBy(() -> handler.processRows(execution))
                    .isInstanceOf(ResultLimitReachedException.class);
            assertThat(execution.getFailure()).hasValueSatisfying(failure -> assertThat(failure)
                    .isInstanceOf(SQLException.class)
                    .hasMessageContaining("Division by zero"));
        }
    }

    @Test
    public void testPrinterFailureDoesNotCancelTheQuery()
            throws Exception
    {
        try (Connection connection = openConnection();
                Statement statement = connection.createStatement()) {
            StatementExecution execution = start(statement, "SELECT X FROM SYSTEM_RANGE(1, 1000000)", 100);
            OutputHandler handler = new OutputHandler(printer(() -> {
                throw new IllegalStateException("failed to print");
            }), 1);

            assertThatThrownBy(() -> handler.processRows(execution))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("failed to print");
            // a stopped reader would have ended, while this one still waits for room in the queue
            assertThat(execution.isFinished()).isFalse();
            assertThat(execution.getFailure()).isEmpty();

            execution.cancel();
            assertThat(execution.awaitFinishedUninterruptibly(10, SECONDS)).isTrue();
        }
    }

    @Test
    @Timeout(30)
    public void testStoppingGivesUpOnAReaderThatDoesNotReturn()
            throws Exception
    {
        try (Connection connection = openConnection();
                Statement statement = connection.createStatement()) {
            statement.execute("CREATE ALIAS AWAIT_RELEASE FOR 'io.trino.cli.TestOutputHandler.awaitRelease'");
            StatementExecution execution = start(statement, "SELECT AWAIT_RELEASE(X) FROM SYSTEM_RANGE(1, 10)", 100);
            OutputHandler handler = new OutputHandler(
                    printer(() -> {
                        assertThat(READER_WAITING.await(10, SECONDS)).isTrue();
                        throw new ResultLimitReachedException("enough rows");
                    }),
                    1,
                    new Duration(100, MILLISECONDS));

            try {
                assertThatThrownBy(() -> handler.processRows(execution))
                        .isInstanceOf(ResultLimitReachedException.class);
                assertThat(execution.isFinished()).isFalse();
            }
            finally {
                READER_RELEASED.countDown();
            }
            assertThat(execution.awaitFinishedUninterruptibly(10, SECONDS)).isTrue();
        }
    }

    public static long awaitRelease(long value)
            throws InterruptedException
    {
        if (value == 4) {
            READER_WAITING.countDown();
            READER_RELEASED.await(20, SECONDS);
        }
        return value;
    }

    private static Connection openConnection()
            throws SQLException
    {
        // rows are computed while they are read, so a query can fail after the first rows
        return DriverManager.getConnection("jdbc:h2:mem:test_" + randomUUID().toString().replace("-", "") + ";LAZY_QUERY_EXECUTION=TRUE");
    }

    private static StatementExecution start(Statement statement, String sql, int maxQueuedRows)
    {
        StatementExecution execution = new StatementExecution(statement, sql, maxQueuedRows);
        execution.start(EXECUTOR);
        return execution;
    }

    private static void awaitFailure(StatementExecution execution)
            throws InterruptedException
    {
        long deadline = System.nanoTime() + SECONDS.toNanos(10);
        while (execution.getFailure().isEmpty()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("the reader did not fail");
            }
            Thread.sleep(1);
        }
    }

    private static OutputPrinter printer(PrintAction action)
    {
        AtomicBoolean called = new AtomicBoolean();
        return new OutputPrinter()
        {
            @Override
            public void printRows(List<List<?>> rows, boolean complete)
                    throws IOException
            {
                if (called.getAndSet(true)) {
                    return;
                }
                try {
                    action.run();
                }
                catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException(e);
                }
            }

            @Override
            public void finish() {}
        };
    }

    private interface PrintAction
    {
        void run()
                throws InterruptedException;
    }
}
