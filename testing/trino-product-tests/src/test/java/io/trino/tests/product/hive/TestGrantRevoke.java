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
package io.trino.tests.product.hive;

import com.google.common.collect.ImmutableList;
import io.trino.testing.containers.environment.ProductTest;
import io.trino.testing.containers.environment.QueryResult;
import io.trino.testing.containers.environment.RequiresEnvironment;
import io.trino.testing.containers.environment.Row;
import io.trino.tests.product.TestGroup;
import org.junit.jupiter.api.Test;

import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.testing.containers.environment.QueryResultAssert.assertThat;
import static io.trino.testing.containers.environment.Row.row;
import static java.lang.String.format;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Smoke tests for Hive SQL-standard authorization and role interoperability with Kerberos HMS.
 */
@ProductTest
@RequiresEnvironment(HiveKerberosImpersonationEnvironment.class)
@TestGroup.Authorization
class TestGrantRevoke
{
    @Test
    void testGrantRevokeAndRolesSmoke(HiveKerberosImpersonationEnvironment env)
    {
        String tableName = "alice_owned_table_" + randomNameSuffix();
        String hiveViewName = "hive_only_view_" + randomNameSuffix();
        String roleName = "role_" + randomNameSuffix();

        env.executeTrinoUpdate("SET ROLE admin IN hive");
        try {
            env.executeTrinoUpdateAs("alice", format("CREATE TABLE hive.default.%s(month bigint, day bigint)", tableName));
            assertThatThrownBy(() -> env.executeTrinoAs("bob", format("SELECT * FROM hive.default.%s", tableName)))
                    .hasMessageContaining("Access Denied: Cannot select from table default." + tableName);

            // Role creation and HMS interoperability
            env.executeTrinoUpdate(format("CREATE ROLE %s IN hive", roleName));
            QueryResult hiveRoles = env.executeHive("SHOW ROLES");
            assertThat(env.executeTrino("SELECT * FROM hive.information_schema.roles"))
                    .containsOnly(hiveRoles.getRows().toArray(Row[]::new));

            env.executeTrinoUpdate(format("GRANT %s TO USER bob IN hive", roleName));
            env.executeTrinoUpdateAs("alice", format("GRANT SELECT, INSERT ON hive.default.%s TO ROLE %s", tableName, roleName));
            assertThat(env.executeTrinoUpdateAs("bob", format("INSERT INTO hive.default.%s VALUES (3, 22)", tableName)))
                    .isEqualTo(1);
            assertThat(env.executeTrinoAs("bob", format("SELECT * FROM hive.default.%s", tableName))).hasRowsCount(1);

            assertThat(env.executeTrinoAs("bob", format("SHOW GRANTS ON hive.default.%s", tableName)))
                    .containsOnly(ImmutableList.of(
                            row("alice", "USER", roleName, "ROLE", "hive", "default", tableName, "SELECT", "NO", null),
                            row("alice", "USER", roleName, "ROLE", "hive", "default", tableName, "INSERT", "NO", null)));

            env.executeTrinoUpdateAs("alice", format("REVOKE SELECT, INSERT ON hive.default.%s FROM ROLE %s", tableName, roleName));
            assertThatThrownBy(() -> env.executeTrinoAs("bob", format("SELECT * FROM hive.default.%s", tableName)))
                    .hasMessageContaining("Access Denied: Cannot select from table default." + tableName);

            // Hive-created view privilege visibility
            env.executeHiveUpdate(format("CREATE VIEW %s AS SELECT * FROM %s", hiveViewName, tableName));
            assertThat(env.executeTrino("SELECT DISTINCT table_name FROM information_schema.table_privileges"))
                    .contains(row(tableName), row(hiveViewName));
        }
        finally {
            env.executeHiveUpdate("DROP VIEW IF EXISTS " + hiveViewName);
            env.executeTrinoUpdateAs("alice", "DROP TABLE IF EXISTS hive.default." + tableName);
            try {
                env.executeTrinoUpdate(format("DROP ROLE %s IN hive", roleName));
            }
            catch (RuntimeException _) {
            }
        }
    }

    @Test
    void testCaseSensitiveUserNameGrantedInHive(HiveKerberosImpersonationEnvironment env)
    {
        String tableName = "alice_case_sensitive_" + randomNameSuffix();
        try {
            env.executeTrinoUpdateAs("alice", format("CREATE TABLE hive.default.%s(month bigint, day bigint)", tableName));
            assertThatThrownBy(() -> env.executeTrinoAs("CaseSensitiveUserName", format("SELECT * FROM hive.default.%s", tableName)))
                    .hasMessageContaining("Access Denied: Cannot select from table default.%s", tableName);

            env.executeHiveUpdate(format("GRANT SELECT ON TABLE %s TO USER casesensitiveusername", tableName));
            assertThatThrownBy(() -> env.executeTrinoAs("CaseSensitiveUserName", format("SELECT * FROM hive.default.%s", tableName)))
                    .hasMessageContaining("Access Denied: Cannot select from table default.%s", tableName);

            env.executeHiveUpdate(format("GRANT SELECT ON TABLE %s TO USER CaseSensitiveUserName", tableName));
            assertThat(env.executeTrinoAs("CaseSensitiveUserName", format("SELECT * FROM hive.default.%s", tableName))).hasNoRows();
        }
        finally {
            env.executeTrinoUpdateAs("alice", "DROP TABLE IF EXISTS hive.default." + tableName);
        }
    }
}
