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
package io.trino.tests.product.jdbc;

import io.trino.jdbc.TestingRedirectHandlerInjector;
import io.trino.testing.containers.environment.ProductTest;
import io.trino.testing.containers.environment.QueryResult;
import io.trino.testing.containers.environment.RequiresEnvironment;
import io.trino.testing.containers.environment.TpchTableResults;
import io.trino.tests.product.TestGroup;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import java.net.URI;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import static io.trino.testing.containers.environment.QueryResultAssert.assertThat;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Smoke test for OIDC refresh token support using JDBC against Hydra.
 */
@ProductTest
@RequiresEnvironment(JdbcOidcRefreshEnvironment.class)
@TestGroup.Oauth2Refresh
@TestGroup.ProfileSpecificTests
@Isolated  // Uses TestingRedirectHandlerInjector which sets global state
class TestExternalAuthorizerOAuth2RefreshToken
{
    @AfterEach
    void resetRedirectHandler()
    {
        TestingRedirectHandlerInjector.setRedirectHandler(uri -> {
            throw new AssertionError("Unexpected redirect: " + uri);
        });
    }

    @Test
    void shouldRefreshTokenAfterTokenExpire(JdbcOidcRefreshEnvironment env)
            throws Exception
    {
        Consumer<URI> delegate = env.createRedirectHandler();
        AtomicInteger redirectCount = new AtomicInteger();
        TestingRedirectHandlerInjector.setRedirectHandler(uri -> {
            redirectCount.incrementAndGet();
            delegate.accept(uri);
        });

        int tokenRequestsBeforeTest = countTokenRequests(env.hydraLogs());
        try (Connection connection = env.createTrinoConnection();
                PreparedStatement statement = connection.prepareStatement("SELECT * FROM tpch.tiny.nation");
                ResultSet results = statement.executeQuery()) {
            QueryResult result = QueryResult.forResultSet(results);
            assertThat(result).containsOnly(TpchTableResults.NATION_ROWS);
            assertThat(redirectCount.get()).isEqualTo(1);
            int tokenRequestsAfterFirstQuery = waitForTokenRequestCount(env, tokenRequestsBeforeTest + 1);

            // Wait until the short-lived access token expires
            SECONDS.sleep(JdbcOidcRefreshEnvironment.SHORT_ACCESS_TOKEN_TTL_SECONDS + 5);

            try (PreparedStatement repeatedStatement = connection.prepareStatement("SELECT * FROM tpch.tiny.nation");
                    ResultSet repeatedResults = repeatedStatement.executeQuery()) {
                QueryResult repeatedResult = QueryResult.forResultSet(repeatedResults);
                assertThat(repeatedResult).containsOnly(TpchTableResults.NATION_ROWS);
            }

            // Refresh token used without triggering a second browser authentication redirect
            assertThat(redirectCount.get()).isEqualTo(1);
            assertThat(waitForTokenRequestCount(env, tokenRequestsAfterFirstQuery + 1))
                    .as("Hydra should receive a /oauth2/token refresh request after the access token expires")
                    .isGreaterThan(tokenRequestsAfterFirstQuery);
        }
    }

    @Test
    void shouldAuthenticateAfterIssuedTokenExpires(JdbcOidcRefreshEnvironment env)
            throws Exception
    {
        Consumer<URI> delegate = env.createRedirectHandler();
        AtomicInteger redirectCount = new AtomicInteger();
        TestingRedirectHandlerInjector.setRedirectHandler(uri -> {
            redirectCount.incrementAndGet();
            delegate.accept(uri);
        });

        try (Connection connection = env.createTrinoConnection();
                PreparedStatement statement = connection.prepareStatement("SELECT * FROM tpch.tiny.nation");
                ResultSet results = statement.executeQuery()) {
            QueryResult result = QueryResult.forResultSet(results);
            assertThat(result).containsOnly(TpchTableResults.NATION_ROWS);
            assertThat(redirectCount.get()).isEqualTo(1);

            // Wait until Trino's issued token expires while Hydra's refresh token remains valid
            SECONDS.sleep(JdbcOidcRefreshEnvironment.ISSUED_TOKEN_TIMEOUT_SECONDS + 5);

            try (PreparedStatement repeatedStatement = connection.prepareStatement("SELECT * FROM tpch.tiny.nation");
                    ResultSet repeatedResults = repeatedStatement.executeQuery()) {
                QueryResult repeatedResult = QueryResult.forResultSet(repeatedResults);
                assertThat(repeatedResult).containsOnly(TpchTableResults.NATION_ROWS);
            }

            // Coordinator-issued token expired, so JDBC must complete a fresh browser authorization
            assertThat(redirectCount.get()).isEqualTo(2);
        }
    }

    private static int waitForTokenRequestCount(JdbcOidcRefreshEnvironment env, int minimumCount)
            throws InterruptedException
    {
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        int count = countTokenRequests(env.hydraLogs());
        while (count < minimumCount && System.nanoTime() < deadline) {
            Thread.sleep(200);
            count = countTokenRequests(env.hydraLogs());
        }
        return count;
    }

    private static int countTokenRequests(String logs)
    {
        int count = 0;
        int index = 0;
        while ((index = logs.indexOf("/oauth2/token", index)) != -1) {
            count++;
            index += "/oauth2/token".length();
        }
        return count;
    }
}
