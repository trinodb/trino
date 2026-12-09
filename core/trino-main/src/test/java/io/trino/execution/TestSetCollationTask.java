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
import com.google.common.collect.ImmutableSet;
import io.trino.Session;
import io.trino.exchange.ExchangeMetricsCollector;
import io.trino.execution.warnings.WarningCollector;
import io.trino.spi.NodeVersion;
import io.trino.spi.TrinoException;
import io.trino.spi.resourcegroups.ResourceGroupId;
import io.trino.sql.parser.SqlParser;
import io.trino.sql.tree.Expression;
import io.trino.sql.tree.SetCollation;
import io.trino.sql.tree.StringLiteral;
import io.trino.testing.QueryRunner;
import io.trino.testing.StandaloneQueryRunner;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ExecutorService;

import static io.airlift.concurrent.MoreFutures.getFutureValue;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.execution.querystats.PlanOptimizersStatsCollector.createPlanOptimizersStatsCollector;
import static io.trino.spi.StandardErrorCode.COLLATION_NOT_FOUND;
import static io.trino.spi.StandardErrorCode.INVALID_ARGUMENTS;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.StandardErrorCode.TYPE_MISMATCH;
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
        // the client keeps the collation by its name, and no session property
        QueryStateMachine stateMachine = execute("SET COLLATION unicode_ci");
        assertThat(stateMachine.getSetCollation()).hasValue("unicode_ci");
        assertThat(stateMachine.getSetSessionProperties()).isEmpty();
        assertThat(execute("SET COLLATION UNICODE_CI_PAD").getSetCollation()).hasValue("unicode_ci_pad");
        assertThat(execute("SET COLLATION ucs_basic").getSetCollation()).hasValue("ucs_basic");
    }

    @Test
    public void testSetNoCollation()
    {
        QueryStateMachine stateMachine = execute("SET NO COLLATION");
        assertThat(stateMachine.isResetCollation()).isTrue();
        assertThat(stateMachine.getSetCollation()).isEmpty();
        assertThat(stateMachine.getResetSessionProperties()).isEmpty();
    }

    @Test
    public void testClientWithoutCollationCapability()
    {
        // a client that does not carry the collation would lose it
        Session session = Session.builder(testSession())
                .setClientCapabilities(ImmutableSet.of())
                .build();
        assertThatThrownBy(() -> execute("SET COLLATION unicode_ci", session))
                .isInstanceOf(TrinoException.class)
                .satisfies(e -> assertThat(((TrinoException) e).getErrorCode()).isEqualTo(NOT_SUPPORTED.toErrorCode()))
                .hasMessage("SET COLLATION not supported by client");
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

    @Test
    public void testCollationNameString()
    {
        // a character string is the collation name itself, without surrounding spaces: it is not
        // an identifier, so it is neither case-folded nor delimited
        assertThat(execute("SET COLLATION 'unicode_ci'").getSetCollation()).hasValue("unicode_ci");
        assertThat(execute("SET COLLATION '  unicode_ci_pad '").getSetCollation()).hasValue("unicode_ci_pad");
        assertThat(execute("SET COLLATION CAST('ucs_basic' AS char(12))").getSetCollation()).hasValue("ucs_basic");
        assertThat(execute("SET COLLATION ?", ImmutableList.of(new StringLiteral("unicode_ci"))).getSetCollation()).hasValue("unicode_ci");
        for (String name : ImmutableList.of("'UNICODE_CI'", "'\"unicode_ci\"'", "'unicode_ci pad space'", "''")) {
            assertThatThrownBy(() -> execute("SET COLLATION " + name))
                    .isInstanceOf(TrinoException.class)
                    .satisfies(e -> assertThat(((TrinoException) e).getErrorCode()).isEqualTo(COLLATION_NOT_FOUND.toErrorCode()));
        }
        assertThatThrownBy(() -> execute("SET COLLATION 1"))
                .isInstanceOf(TrinoException.class)
                .satisfies(e -> assertThat(((TrinoException) e).getErrorCode()).isEqualTo(TYPE_MISMATCH.toErrorCode()));
        assertThatThrownBy(() -> execute("SET COLLATION CAST(NULL AS varchar)"))
                .isInstanceOf(TrinoException.class)
                .satisfies(e -> assertThat(((TrinoException) e).getErrorCode()).isEqualTo(INVALID_ARGUMENTS.toErrorCode()));
    }

    private QueryStateMachine execute(String sql)
    {
        return execute(sql, testSession());
    }

    private QueryStateMachine execute(String sql, List<Expression> parameters)
    {
        return execute(sql, testSession(), parameters);
    }

    private QueryStateMachine execute(String sql, Session session)
    {
        return execute(sql, session, ImmutableList.of());
    }

    private QueryStateMachine execute(String sql, Session session, List<Expression> parameters)
    {
        QueryStateMachine stateMachine = QueryStateMachine.begin(
                Optional.empty(),
                sql,
                Optional.empty(),
                session,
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
        SetCollationTask task = new SetCollationTask(queryRunner.getPlannerContext(), queryRunner.getAccessControl());
        getFutureValue(task.execute(statement, stateMachine, parameters, WarningCollector.NOOP));
        return stateMachine;
    }
}
