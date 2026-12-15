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

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;

import static io.trino.testing.containers.environment.QueryResultAssert.assertThat;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Smoke tests for OAuth2/OIDC authentication using JDBC.
 */
@ProductTest
@RequiresEnvironment(JdbcOAuth2BasicEnvironment.class)
@TestGroup.Oauth2
@TestGroup.ProfileSpecificTests
@Isolated  // These tests use TestingRedirectHandlerInjector which sets global state, so they cannot run in parallel
class TestExternalAuthorizerOAuth2
{
    @AfterEach
    void resetRedirectHandler()
    {
        TestingRedirectHandlerInjector.setRedirectHandler(uri -> {
            throw new AssertionError("Unexpected redirect: " + uri);
        });
    }

    @Test
    void shouldAuthenticateAndExecuteQuery(JdbcOAuth2BasicEnvironment env)
            throws SQLException
    {
        TestingRedirectHandlerInjector.setRedirectHandler(env.createRedirectHandler());

        try (Connection connection = env.createTrinoConnection();
                PreparedStatement statement = connection.prepareStatement("SELECT * FROM tpch.tiny.nation");
                ResultSet results = statement.executeQuery()) {
            QueryResult result = QueryResult.forResultSet(results);
            assertThat(result).containsOnly(TpchTableResults.NATION_ROWS);
        }

        if (env instanceof JdbcOAuth2AuthenticatedHttpsProxyEnvironment proxyEnv) {
            assertThat(proxyEnv.proxyLogs()).contains("connecting hydra:4444 to hydra:4444");
        }
    }

    @Test
    void shouldAuthenticateWithClientCredentials(JdbcOAuth2BasicEnvironment env)
            throws SQLException
    {
        TestingRedirectHandlerInjector.setRedirectHandler(uri -> {
            throw new AssertionError("Client credentials flow must not redirect: " + uri);
        });
        try (Connection connection = env.createClientCredentialsConnection("openid");
                PreparedStatement statement = connection.prepareStatement("SELECT * FROM tpch.tiny.nation");
                ResultSet results = statement.executeQuery()) {
            QueryResult result = QueryResult.forResultSet(results);
            assertThat(result).containsOnly(TpchTableResults.NATION_ROWS);
        }
    }
}
