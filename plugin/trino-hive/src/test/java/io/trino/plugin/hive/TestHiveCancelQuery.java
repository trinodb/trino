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
package io.trino.plugin.hive;

import io.trino.execution.QueryState;
import io.trino.server.BasicQueryInfo;
import io.trino.spi.QueryId;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.QueryRunner;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.Execution;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeoutException;

import static io.trino.testing.TestingNames.randomNameSuffix;
import static java.lang.System.nanoTime;
import static java.net.http.HttpResponse.BodyHandlers.discarding;
import static java.util.concurrent.Executors.newSingleThreadExecutor;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;
import static org.junit.jupiter.api.parallel.ExecutionMode.SAME_THREAD;

@Execution(SAME_THREAD)
public class TestHiveCancelQuery
        extends AbstractTestQueryFramework
{
    private static final HttpClient HTTP_CLIENT = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(10))
            .build();

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        return HiveQueryRunner.builder()
                .setInitialTables(List.of())
                .build();
    }

    @Test
    @Timeout(60)
    void testCancelCreateTable()
            throws Exception
    {
        String tableName = "cancel_createtable_" + randomNameSuffix();
        runAndCancelQuery("CREATE TABLE %s AS SELECT * FROM tpch.sf10.lineitem".formatted(tableName));

        assertQueryFails(
                "SELECT * FROM " + tableName,
                ".*Table 'hive\\.tpch\\.%s' does not exist".formatted(tableName));
    }

    @Test
    @Timeout(60)
    void testCancelInsertInto()
            throws Exception
    {
        String tableName = "cancel_insertinto_" + randomNameSuffix();
        assertUpdate("CREATE TABLE %s (orderkey BIGINT, partkey BIGINT, shipinstruct VARCHAR(25))".formatted(tableName));
        try {
            runAndCancelQuery("INSERT INTO %s SELECT orderkey, partkey, shipinstruct FROM tpch.sf10.lineitem".formatted(tableName));
            assertQueryReturnsEmptyResult("SELECT * FROM " + tableName);
        }
        finally {
            assertUpdate("DROP TABLE " + tableName);
        }
    }

    private void runAndCancelQuery(String sql)
            throws Exception
    {
        ExecutorService executor = newSingleThreadExecutor();
        try {
            Future<?> queryExecution = executor.submit(() -> {
                getQueryRunner().execute(sql);
                return null;
            });

            cancelQuery(sql);

            try {
                queryExecution.get(30, SECONDS);
                fail("Query failure was expected");
            }
            catch (TimeoutException e) {
                queryExecution.cancel(true);
                throw e;
            }
            catch (ExecutionException expected) {
                assertThat(expected.getCause()).hasMessageEndingWith("Query was canceled by user 'anyUser'");
            }
        }
        finally {
            executor.shutdownNow();
        }
    }

    private void cancelQuery(String sql)
            throws Exception
    {
        long deadline = nanoTime() + SECONDS.toNanos(30);
        while (nanoTime() < deadline) {
            List<QueryId> matchingQueries = getDistributedQueryRunner().getCoordinator().getDispatchManager().getQueries().stream()
                    .filter(query -> query.getState() == QueryState.RUNNING && query.getQuery().equals(sql))
                    .map(BasicQueryInfo::getQueryId)
                    .toList();
            assertThat(matchingQueries).as("matching active queries").hasSizeLessThan(2);
            if (matchingQueries.size() == 1) {
                URI coordinatorUri = getDistributedQueryRunner().getCoordinator().getBaseUrl();
                HttpRequest request = HttpRequest.newBuilder(coordinatorUri.resolve("/v1/query/" + matchingQueries.getFirst()))
                        .header("X-Trino-User", "anyUser")
                        .DELETE()
                        .build();
                assertThat(HTTP_CLIENT.send(request, discarding()).statusCode()).isEqualTo(204);
                return;
            }
            MILLISECONDS.sleep(10);
        }
        throw new RuntimeException("Query did not reach running state or completed before it could be cancelled");
    }
}
