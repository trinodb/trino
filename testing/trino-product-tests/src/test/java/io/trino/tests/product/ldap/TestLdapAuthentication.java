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
package io.trino.tests.product.ldap;

import io.trino.testing.containers.environment.ProductTest;
import io.trino.testing.containers.environment.QueryResult;
import io.trino.testing.containers.environment.RequiresEnvironment;
import io.trino.testing.containers.environment.TpchTableResults;
import io.trino.tests.product.TestGroup;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.Container.ExecResult;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

import static io.trino.testing.containers.environment.QueryResultAssert.assertThat;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Smoke tests for LDAPS (with referral chasing), multi-authenticator fallback, and authenticated CLI over TLS.
 */
@ProductTest
@RequiresEnvironment(LdapEnvironment.class)
@TestGroup.Ldap
@TestGroup.ProfileSpecificTests
class TestLdapAuthentication
{
    private static final String NATION_SELECT_ALL_QUERY = "SELECT * FROM tpch.tiny.nation";

    @Test
    void shouldRunQueryWithLdap(LdapEnvironment env)
            throws Exception
    {
        try (Connection conn = env.createTrinoConnection();
                Statement stmt = conn.createStatement();
                ResultSet rs = stmt.executeQuery(NATION_SELECT_ALL_QUERY)) {
            QueryResult result = QueryResult.forResultSet(rs);
            assertThat(result).containsOnly(TpchTableResults.NATION_ROWS);
        }
    }

    @Test
    void shouldFailQueryForWrongLdapPassword(LdapEnvironment env)
    {
        assertThatThrownBy(() -> {
            try (Connection conn = env.createTrinoConnection(env.getDefaultUser(), "wrong_password");
                    Statement stmt = conn.createStatement()) {
                stmt.executeQuery(NATION_SELECT_ALL_QUERY);
            }
        })
                .isInstanceOf(SQLException.class)
                .hasMessageContaining(env.expectedWrongLdapPasswordMessage());
    }

    @Test
    void shouldRejectUserOutsideAuthorizedGroup(LdapEnvironment env)
    {
        assertThatThrownBy(() -> {
            try (Connection conn = env.createTrinoConnection(env.getOrphanUser(), env.getDefaultPassword());
                    Statement stmt = conn.createStatement()) {
                stmt.executeQuery(NATION_SELECT_ALL_QUERY);
            }
        })
                .isInstanceOf(SQLException.class)
                .hasMessageContaining("Access Denied: User [%s] not a member of an authorized group".formatted(env.getOrphanUser()));
    }

    @Test
    void shouldFallBackToFileAuthenticator(LdapEnvironment env)
            throws Exception
    {
        // User present only in the file password authenticator
        try (Connection conn = env.createTrinoConnection(env.getOnlyFileUser(), env.getOnlyFileUserPassword());
                Statement stmt = conn.createStatement();
                ResultSet rs = stmt.executeQuery(NATION_SELECT_ALL_QUERY)) {
            QueryResult result = QueryResult.forResultSet(rs);
            assertThat(result).containsOnly(TpchTableResults.NATION_ROWS);
        }

        // User present in both LDAP and file authenticators: LDAP bind fails, file authenticator succeeds
        try (Connection conn = env.createTrinoConnection(env.getDefaultUser(), env.getFileUserPassword());
                Statement stmt = conn.createStatement();
                ResultSet rs = stmt.executeQuery(NATION_SELECT_ALL_QUERY)) {
            QueryResult result = QueryResult.forResultSet(rs);
            assertThat(result).containsOnly(TpchTableResults.NATION_ROWS);
        }
    }

    @Test
    void shouldRunQueryWithLdapCli(LdapEnvironment env)
            throws Exception
    {
        ExecResult success = env.executeCli(
                env.getDefaultUser(),
                env.getDefaultPassword(),
                "--output-format",
                "TSV",
                "--execute",
                "SELECT count(*) FROM tpch.tiny.nation");
        assertThat(success.getExitCode()).isZero();
        assertThat(success.getStdout()).isEqualTo("25\n");

        ExecResult failure = env.executeCli(
                env.getDefaultUser(),
                "wrong_password",
                "--execute",
                "SELECT count(*) FROM tpch.tiny.nation");
        assertThat(failure.getExitCode()).isNotZero();
        assertThat(failure.getStderr()).contains(env.expectedWrongLdapPasswordMessage());
    }
}
