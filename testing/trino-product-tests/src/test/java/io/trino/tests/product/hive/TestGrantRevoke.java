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
        String trinoViewName = "alice_owned_view_" + randomNameSuffix();
        String role1 = "role1_" + randomNameSuffix();
        String role2 = "role2_" + randomNameSuffix();

        try {
            env.executeTrinoUpdateAs("alice", format("CREATE TABLE hive.default.%s(month bigint, day bigint)", tableName));
            assertThatThrownBy(() -> env.executeTrinoAs("bob", format("SELECT * FROM hive.default.%s", tableName)))
                    .hasMessageContaining("Access Denied: Cannot select from table default." + tableName);

            // Role creation, role-to-role grants, and HMS interoperability
            env.executeTrinoUpdate(format("CREATE ROLE %s IN hive", role1));
            env.executeTrinoUpdate(format("CREATE ROLE %s IN hive", role2));
            QueryResult hiveRoles = env.executeHive("SHOW ROLES");
            assertThat(env.executeTrino("SELECT * FROM hive.information_schema.roles"))
                    .hasSameRowsAs(hiveRoles);

            env.executeTrinoUpdate(format("GRANT %s TO ROLE %s IN hive", role1, role2));
            env.executeTrinoUpdate(format("GRANT %s TO USER bob IN hive", role2));
            env.executeTrinoUpdateAs("alice", format("GRANT SELECT, INSERT ON hive.default.%s TO ROLE %s", tableName, role1));
            assertThat(env.executeTrinoUpdateAs("bob", format("INSERT INTO hive.default.%s VALUES (3, 22)", tableName)))
                    .isEqualTo(1);
            assertThat(env.executeTrinoAs("bob", format("SELECT * FROM hive.default.%s", tableName)))
                    .containsOnly(row(3L, 22L));
            assertThat(env.executeTrinoAs("bob", format("SHOW GRANTS ON hive.default.%s", tableName)))
                    .containsOnly(ImmutableList.of(
                            row("alice", "USER", role1, "ROLE", "hive", "default", tableName, "SELECT", "NO", null),
                            row("alice", "USER", role1, "ROLE", "hive", "default", tableName, "INSERT", "NO", null)));

            // Revoke role table privileges before exercising HMS role admin-option downgrade, role revoke, and direct table grants
            env.executeTrinoUpdateAs("alice", format("REVOKE SELECT, INSERT ON hive.default.%s FROM ROLE %s", tableName, role1));
            assertThatThrownBy(() -> env.executeTrinoAs("bob", format("SELECT * FROM hive.default.%s", tableName)))
                    .hasMessageContaining("Access Denied: Cannot select from table default." + tableName);

            // Direct role grant, upgrade to WITH ADMIN OPTION, idempotent re-grant, downgrade, and DROP ROLE on a granted role
            env.executeTrinoUpdate(format("GRANT %s TO USER bob IN hive", role1));
            assertThat(env.executeTrinoAs("bob", "SELECT * FROM hive.information_schema.applicable_roles"))
                    .containsOnly(
                            row("bob", "USER", "public", "NO"),
                            row("bob", "USER", role1, "NO"),
                            row("bob", "USER", role2, "NO"),
                            row(role2, "ROLE", role1, "NO"));

            env.executeTrinoUpdate(format("GRANT %s TO USER bob WITH ADMIN OPTION IN hive", role1));
            env.executeTrinoUpdate(format("GRANT %s TO USER bob WITH ADMIN OPTION IN hive", role1));
            assertThat(env.executeTrinoAs("bob", "SHOW ROLE GRANTS FROM hive"))
                    .containsOnly(row("public"), row(role1), row(role2));
            assertThat(env.executeTrinoAs("bob", "SELECT * FROM hive.information_schema.applicable_roles"))
                    .containsOnly(
                            row("bob", "USER", "public", "NO"),
                            row("bob", "USER", role1, "YES"),
                            row("bob", "USER", role2, "NO"),
                            row(role2, "ROLE", role1, "NO"));

            env.executeTrinoUpdate(format("REVOKE ADMIN OPTION FOR %s FROM USER bob IN hive", role1));
            assertThat(env.executeTrinoAs("bob", "SHOW ROLE GRANTS FROM hive"))
                    .containsOnly(row("public"), row(role1), row(role2));
            assertThat(env.executeTrinoAs("bob", "SELECT * FROM hive.information_schema.applicable_roles"))
                    .containsOnly(
                            row("bob", "USER", "public", "NO"),
                            row("bob", "USER", role1, "NO"),
                            row("bob", "USER", role2, "NO"),
                            row(role2, "ROLE", role1, "NO"));

            // Verify SET ROLE NONE clears active catalog role privileges in a Trino session
            env.executeTrinoUpdateAs("alice", format("GRANT SELECT ON hive.default.%s TO ROLE %s", tableName, role1));
            env.executeTrinoInSession("bob", session -> {
                session.executeUpdate(format("SET ROLE %s IN hive", role1));
                assertThat(session.executeQuery(format("SELECT * FROM hive.default.%s", tableName))).containsOnly(row(3L, 22L));
                session.executeUpdate("SET ROLE NONE IN hive");
                assertThatThrownBy(() -> session.executeQuery(format("SELECT * FROM hive.default.%s", tableName)))
                        .hasMessageContaining("Access Denied: Cannot select from table default." + tableName);
            });
            env.executeTrinoUpdateAs("alice", format("REVOKE SELECT ON hive.default.%s FROM ROLE %s", tableName, role1));

            env.executeTrinoUpdate(format("REVOKE %s FROM USER bob IN hive", role1));
            env.executeTrinoUpdate(format("REVOKE %s FROM ROLE %s IN hive", role1, role2));
            // Drop role2 while it is still granted to bob and verify membership disappears from HMS
            env.executeTrinoUpdate(format("DROP ROLE %s IN hive", role2));
            assertThat(env.executeTrinoAs("bob", "SHOW ROLE GRANTS FROM hive"))
                    .containsOnly(row("public"));

            // Cumulative direct grants, selective revoke, and HIVE-15689 WITH GRANT OPTION conflict
            env.executeTrinoUpdateAs("alice", format("GRANT SELECT ON hive.default.%s TO USER bob", tableName));
            env.executeTrinoUpdateAs("alice", format("GRANT INSERT ON hive.default.%s TO USER bob", tableName));
            env.executeTrinoUpdateAs("alice", format("REVOKE INSERT ON hive.default.%s FROM USER bob", tableName));
            assertThat(env.executeTrinoAs("bob", format("SELECT * FROM hive.default.%s", tableName)))
                    .containsOnly(row(3L, 22L));
            assertThatThrownBy(() -> env.executeTrinoUpdateAs("bob", format("INSERT INTO hive.default.%s VALUES (4, 23)", tableName)))
                    .hasMessageContaining("Access Denied: Cannot insert into table default." + tableName);

            assertThatThrownBy(() -> env.executeTrinoUpdateAs("alice", format("GRANT SELECT ON hive.default.%s TO USER bob WITH GRANT OPTION", tableName)))
                    .hasMessageContaining("Granting SELECT WITH GRANT OPTION is not supported while USER bob possesses SELECT");
            env.executeTrinoUpdateAs("alice", format("REVOKE SELECT ON hive.default.%s FROM USER bob", tableName));
            env.executeTrinoUpdateAs("alice", format("GRANT SELECT ON hive.default.%s TO USER bob WITH GRANT OPTION", tableName));

            assertThat(env.executeTrinoAs("bob", format("SHOW GRANTS ON hive.default.%s", tableName)))
                    .containsOnly(ImmutableList.of(
                            row("alice", "USER", "bob", "USER", "hive", "default", tableName, "SELECT", "YES", null)));

            // Delegation via GRANT OPTION, grantor-checked revoke, and REVOKE GRANT OPTION keeping SELECT
            env.executeTrinoUpdateAs("bob", format("GRANT SELECT ON hive.default.%s TO USER charlie", tableName));
            assertThat(env.executeTrinoAs("charlie", format("SELECT * FROM hive.default.%s", tableName)))
                    .containsOnly(row(3L, 22L));
            assertThatThrownBy(() -> env.executeTrinoUpdateAs("charlie", format("REVOKE SELECT ON hive.default.%s FROM USER bob", tableName)))
                    .hasMessageContaining("Access Denied: Cannot revoke privilege SELECT on table default." + tableName);

            env.executeTrinoUpdateAs("alice", format("REVOKE GRANT OPTION FOR SELECT ON hive.default.%s FROM USER bob", tableName));
            assertThat(env.executeTrinoAs("bob", format("SELECT * FROM hive.default.%s", tableName)))
                    .containsOnly(row(3L, 22L));
            assertThatThrownBy(() -> env.executeTrinoUpdateAs("bob", format("GRANT SELECT ON hive.default.%s TO ROLE %s", tableName, role1)))
                    .hasMessageContaining("Access Denied: Cannot grant privilege SELECT on table default." + tableName);
            // Hive does not support REVOKE CASCADE, so charlie retains previously delegated SELECT
            assertThat(env.executeTrinoAs("charlie", format("SELECT * FROM hive.default.%s", tableName)))
                    .containsOnly(row(3L, 22L));

            env.executeTrinoUpdateAs("alice", format("REVOKE SELECT ON hive.default.%s FROM USER bob", tableName));
            env.executeTrinoUpdateAs("alice", format("REVOKE SELECT ON hive.default.%s FROM USER charlie", tableName));
            assertThatThrownBy(() -> env.executeTrinoAs("bob", format("SELECT * FROM hive.default.%s", tableName)))
                    .hasMessageContaining("Access Denied: Cannot select from table default." + tableName);

            // Hive-created view privilege visibility, denial, ownership transfer, and authorized drop on HMS
            env.executeHiveUpdate(format("CREATE VIEW %s AS SELECT * FROM %s", hiveViewName, tableName));
            assertThat(env.executeTrino("SELECT DISTINCT table_name FROM information_schema.table_privileges"))
                    .contains(row(tableName), row(hiveViewName));
            assertThatThrownBy(() -> env.executeTrinoUpdateAs("bob", format("ALTER VIEW hive.default.%s SET AUTHORIZATION bob", hiveViewName)))
                    .hasMessageContaining("Access Denied: Cannot set authorization for view default.%s to USER bob", hiveViewName);
            assertThatThrownBy(() -> env.executeTrinoUpdateAs("bob", format("DROP VIEW hive.default.%s", hiveViewName)))
                    .hasMessageContaining("Access Denied: Cannot drop view default." + hiveViewName);
            env.executeTrinoInSession("hdfs", session -> {
                session.executeUpdate("SET SESSION legacy_catalog_roles = true");
                session.executeUpdate("SET ROLE ADMIN");
                session.executeUpdate(format("ALTER VIEW hive.default.%s SET AUTHORIZATION bob", hiveViewName));
            });
            env.executeTrinoUpdateAs("bob", format("DROP VIEW hive.default.%s", hiveViewName));

            // Trino-created view ownership transfer and authorized drop
            env.executeTrinoUpdateAs("alice", format("CREATE VIEW hive.default.%s AS SELECT month, day FROM hive.default.%s", trinoViewName, tableName));
            assertThatThrownBy(() -> env.executeTrinoUpdateAs("bob", format("ALTER VIEW hive.default.%s SET AUTHORIZATION bob", trinoViewName)))
                    .hasMessageContaining("Access Denied: Cannot set authorization for view default.%s to USER bob", trinoViewName);
            env.executeTrinoInSession("hdfs", session -> {
                session.executeUpdate("SET SESSION legacy_catalog_roles = true");
                session.executeUpdate("SET ROLE ADMIN");
                session.executeUpdate(format("ALTER VIEW hive.default.%s SET AUTHORIZATION bob", trinoViewName));
            });
            env.executeTrinoUpdateAs("bob", format("DROP VIEW hive.default.%s", trinoViewName));
        }
        finally {
            env.executeHiveUpdate("DROP VIEW IF EXISTS " + hiveViewName);
            env.executeHiveUpdate("DROP VIEW IF EXISTS " + trinoViewName);
            env.executeTrinoUpdateAs("alice", "DROP TABLE IF EXISTS hive.default." + tableName);
            env.executeTrinoUpdate(format("DROP ROLE IF EXISTS %s IN hive", role1));
            env.executeTrinoUpdate(format("DROP ROLE IF EXISTS %s IN hive", role2));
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
