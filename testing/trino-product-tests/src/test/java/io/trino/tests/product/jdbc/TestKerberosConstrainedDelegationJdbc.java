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

import io.trino.testing.containers.environment.ProductTest;
import io.trino.testing.containers.environment.QueryResult;
import io.trino.testing.containers.environment.RequiresEnvironment;
import io.trino.testing.containers.environment.TpchTableResults;
import io.trino.tests.product.TestGroup;
import org.ietf.jgss.GSSCredential;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;

import static io.trino.testing.containers.environment.QueryResultAssert.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@ProductTest
@RequiresEnvironment(JdbcKerberosEnvironment.class)
@TestGroup.JdbcKerberosConstrainedDelegation
class TestKerberosConstrainedDelegationJdbc
{
    @Test
    void testSelectConstrainedDelegationKerberos(JdbcKerberosEnvironment env)
            throws Exception
    {
        GSSCredential credential = env.createGssCredential();
        try (Connection connection = env.createConnectionWithKerberosDelegation(credential);
                PreparedStatement statement = connection.prepareStatement("SELECT * FROM tpch.tiny.nation");
                ResultSet results = statement.executeQuery()) {
            QueryResult result = QueryResult.forResultSet(results);
            assertThat(result).containsOnly(TpchTableResults.NATION_ROWS);
        }
        finally {
            credential.dispose();
        }
    }

    @Test
    void testQueryOnDisposedCredential(JdbcKerberosEnvironment env)
            throws Exception
    {
        GSSCredential credential = env.createGssCredential();
        credential.dispose();

        try (Connection connection = env.createConnectionWithKerberosDelegation(credential)) {
            assertThatThrownBy(() -> connection.prepareStatement("SELECT * FROM tpch.tiny.nation"))
                    .cause()
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("This credential is no longer valid");
        }
    }
}
