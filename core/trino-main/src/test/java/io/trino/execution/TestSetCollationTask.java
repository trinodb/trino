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
package io.trino.execution;

import com.google.common.collect.ImmutableList;
import io.trino.exchange.ExchangeMetricsCollector;
import io.trino.execution.warnings.WarningCollector;
import io.trino.spi.NodeVersion;
import io.trino.spi.TrinoException;
import io.trino.spi.resourcegroups.ResourceGroupId;
import io.trino.sql.parser.SqlParser;
import io.trino.sql.tree.SetCollation;
import io.trino.testing.QueryRunner;
import io.trino.testing.StandaloneQueryRunner;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.net.URI;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutorService;

import static io.airlift.concurrent.MoreFutures.getFutureValue;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.SESSION_COLLATION;
import static io.trino.execution.querystats.PlanOptimizersStatsCollector.createPlanOptimizersStatsCollector;
import static io.trino.spi.StandardErrorCode.COLLATION_NOT_FOUND;
import static io.trino.testing.TestingSession.testSession;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestSetCollationTask
{
    private ExecutorService executor = newCachedThreadPool(daemonThreadsNamed(getClass().getSimpleName() + "-%s"));
    private QueryRunner queryRunner;

    @BeforeAll
    public void setUp()
    {
        queryRunner = new StandaloneQueryRunner(TEST_SESSION);
    }

    @AfterAll
    public void tearDown()
    {
        executor.shutdownNow();
        executor = null;
        queryRunner.close();
        queryRunner = null;
    }

    @Test
    public void testSetCollation()
    {
        // the collation is kept as the session_collation property, by its descriptor
        assertThat(execute("SET COLLATION unicode_ci").getSetSessionProperties()).containsExactlyEntriesOf(Map.of(SESSION_COLLATION, "unicode_ci"));
        assertThat(execute("SET COLLATION UNICODE_CI PAD SPACE").getSetSessionProperties()).containsEntry(SESSION_COLLATION, "unicode_ci pad space");
        assertThat(execute("SET COLLATION ucs_basic NO PAD").getSetSessionProperties()).containsEntry(SESSION_COLLATION, "ucs_basic");
    }

    @Test
    public void testSetNoCollation()
    {
        QueryStateMachine stateMachine = execute("SET NO COLLATION");
        assertThat(stateMachine.getSetSessionProperties()).isEmpty();
        assertThat(stateMachine.getResetSessionProperties()).containsExactly(SESSION_COLLATION);
    }

    @Test
    public void testUnknownCollation()
    {
        assertThatThrownBy(() -> execute("SET COLLATION no_such_collation"))
                .isInstanceOf(TrinoException.class)
                .satisfies(e -> assertThat(((TrinoException) e).getErrorCode()).isEqualTo(COLLATION_NOT_FOUND.toErrorCode()));
        assertThatThrownBy(() -> execute("SET COLLATION \"UNICODE_CI\""))
                .isInstanceOf(TrinoException.class);
    }

    private QueryStateMachine execute(String sql)
    {
        QueryStateMachine stateMachine = QueryStateMachine.begin(
                Optional.empty(),
                sql,
                Optional.empty(),
                testSession(),
                URI.create("fake://uri"),
                new ResourceGroupId("test"),
                false,
                queryRunner.getTransactionManager(),
                queryRunner.getAccessControl(),
                executor,
                queryRunner.getPlannerContext().getMetadata(),
                WarningCollector.NOOP,
                createPlanOptimizersStatsCollector(),
                new ExchangeMetricsCollector(ImmutableList::of, Duration.ofMillis(1)),
                Optional.empty(),
                true,
                Optional.empty(),
                new NodeVersion("test"));
        SetCollation statement = (SetCollation) new SqlParser().createStatement(sql);
        SetCollationTask task = new SetCollationTask(queryRunner.getAccessControl());
        getFutureValue(task.execute(statement, stateMachine, ImmutableList.of(), WarningCollector.NOOP));
        return stateMachine;
    }
}
