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

import io.trino.Session;
import io.trino.spi.security.Identity;
import io.trino.spi.security.SelectedRole;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static io.trino.testing.TestingNames.randomNameSuffix;
import static org.assertj.core.api.Assertions.assertThat;

public class TestHiveRoles
        extends AbstractTestHiveRoles
{
    public TestHiveRoles()
    {
        super(false);
    }

    @Test
    public void testSqlStandardTableAndViewAccessControl()
    {
        Session admin = Session.builder(getSession())
                .setIdentity(Identity.forUser("admin").withConnectorRole("hive", new SelectedRole(SelectedRole.Type.ROLE, Optional.of("admin"))).build())
                .build();
        Session alice = Session.builder(getSession()).setIdentity(Identity.ofUser("alice")).build();
        Session bob = Session.builder(getSession()).setIdentity(Identity.ofUser("bob")).build();
        Session charlie = Session.builder(getSession()).setIdentity(Identity.ofUser("charlie")).build();

        String table = "alice_acl_table_" + randomNameSuffix();
        String ctasTable = "bob_acl_ctas_" + randomNameSuffix();
        String view = "bob_acl_view_" + randomNameSuffix();
        String role1 = "acl_role1_" + randomNameSuffix();
        String role2 = "acl_role2_" + randomNameSuffix();

        assertUpdate(alice, "CREATE TABLE %s (month bigint, day bigint) WITH (partitioned_by = ARRAY['day'])".formatted(table));
        try {
            // Unprivileged user denied all operations and metadata visibility
            assertQueryFails(bob, "SELECT * FROM " + table, "Access Denied: Cannot select from table tpch\\." + table);
            assertQueryFails(bob, "SELECT * FROM \"%s$partitions\"".formatted(table), "Access Denied: Cannot select from table tpch\\." + table + "\\$partitions");
            assertQueryFails(bob, "INSERT INTO %s VALUES (3, 22)".formatted(table), "Access Denied: Cannot insert into table tpch\\." + table);
            assertQueryFails(bob, "UPDATE %s SET month = 3, day = 22".formatted(table), "Access Denied: Cannot update columns \\[month, day\\] in table tpch\\." + table);
            assertQueryFails(bob, "DELETE FROM %s WHERE day = 4".formatted(table), "Access Denied: Cannot delete from table tpch\\." + table);
            assertQueryFails(bob, "CREATE TABLE %s AS SELECT * FROM %s".formatted(ctasTable, table), "Access Denied: Cannot select from table tpch\\." + table);
            assertQueryFails(bob, "SHOW COLUMNS FROM " + table, "Access Denied: Cannot show columns of table tpch\\." + table);
            assertQueryFails(bob, "SHOW STATS FOR " + table, "Access Denied: Cannot select from table tpch\\." + table);
            assertQueryFails(bob, "ALTER TABLE %s ADD COLUMN year bigint".formatted(table), "Access Denied: Cannot add a column to table tpch\\." + table);
            assertQueryFails(bob, "DROP TABLE " + table, "Access Denied: Cannot drop table tpch\\." + table);
            assertQueryFails(bob, "ALTER TABLE %s SET AUTHORIZATION bob".formatted(table), "Access Denied: Cannot set authorization for table tpch\\." + table + " to USER bob");
            assertQueryReturnsEmptyResult(bob, "SELECT * FROM information_schema.columns WHERE table_name = '%s'".formatted(table));

            // GRANT/REVOKE SELECT, INSERT, DELETE, ALL PRIVILEGES
            assertUpdate(alice, "GRANT SELECT ON %s TO USER bob".formatted(table));
            assertQueryReturnsEmptyResult(bob, "SELECT * FROM " + table);
            assertQueryReturnsEmptyResult(bob, "SELECT * FROM \"%s$partitions\"".formatted(table));
            assertThat(computeActual(bob, "SHOW COLUMNS FROM " + table).getRowCount()).isEqualTo(2);
            assertThat(computeActual(bob, "SHOW STATS FOR " + table).getRowCount()).isEqualTo(3);
            assertThat(computeActual(bob, "SELECT * FROM information_schema.columns WHERE table_name = '%s'".formatted(table)).getRowCount()).isEqualTo(2);
            assertUpdate(bob, "CREATE TABLE %s AS SELECT * FROM %s".formatted(ctasTable, table), 0);
            assertUpdate(bob, "DROP TABLE " + ctasTable);

            assertUpdate(alice, "GRANT SELECT, INSERT ON %s TO USER bob".formatted(table));
            assertUpdate(bob, "INSERT INTO %s VALUES (3, 22)".formatted(table), 1);
            assertQuery(bob, "SELECT * FROM " + table, "VALUES (3, 22)");

            assertUpdate(alice, "GRANT SELECT, DELETE ON %s TO USER bob".formatted(table));
            assertUpdate(bob, "DELETE FROM " + table);
            assertQueryReturnsEmptyResult(bob, "SELECT * FROM " + table);

            // FileHiveMetastore records "admin" as the privilege grantor, so REVOKE runs as admin here
            assertUpdate(admin, "REVOKE ALL PRIVILEGES ON %s FROM USER bob".formatted(table));
            assertQueryFails(bob, "SELECT * FROM " + table, "Access Denied: Cannot select from table tpch\\." + table);

            // View access control with GRANT OPTION
            assertQueryFails(bob, "CREATE VIEW %s AS SELECT * FROM %s".formatted(view, table), "Access Denied: Cannot select from table tpch\\." + table);
            assertUpdate(alice, "GRANT SELECT ON %s TO USER bob".formatted(table));
            assertUpdate(bob, "CREATE VIEW %s AS SELECT * FROM %s".formatted(view, table));
            assertQueryReturnsEmptyResult(bob, "SELECT * FROM " + view);
            assertQueryFails(charlie, "SELECT * FROM " + view, "Access Denied: Cannot select from table tpch\\." + view);
            assertUpdate(bob, "GRANT SELECT ON %s TO USER charlie".formatted(view));
            assertQueryFails(charlie, "SELECT * FROM " + view, "Access Denied: View owner does not have sufficient privileges: View owner 'bob' cannot create view that selects from tpch\\." + table);
            assertUpdate(admin, "REVOKE SELECT ON %s FROM USER bob".formatted(table));
            assertUpdate(alice, "GRANT SELECT ON %s TO USER bob WITH GRANT OPTION".formatted(table));
            assertQueryReturnsEmptyResult(charlie, "SELECT * FROM " + view);
            assertQueryFails(charlie, "DROP VIEW " + view, "Access Denied: Cannot drop view tpch\\." + view);
            assertUpdate(bob, "DROP VIEW " + view);
            assertUpdate(admin, "REVOKE GRANT OPTION FOR SELECT ON %s FROM USER bob".formatted(table));
            assertUpdate(admin, "REVOKE SELECT ON %s FROM USER bob".formatted(table));
            assertQueryFails(bob, "SELECT * FROM " + table, "Access Denied: Cannot select from table tpch\\." + table);

            // PUBLIC role and transitive custom role grants
            assertUpdate(alice, "GRANT SELECT ON %s TO ROLE PUBLIC".formatted(table));
            assertQueryReturnsEmptyResult(bob, "SELECT * FROM " + table);
            assertUpdate(admin, "REVOKE SELECT ON %s FROM ROLE PUBLIC".formatted(table));
            assertQueryFails(bob, "SELECT * FROM " + table, "Access Denied: Cannot select from table tpch\\." + table);

            assertUpdate(admin, "CREATE ROLE %s IN hive".formatted(role1));
            assertUpdate(admin, "CREATE ROLE %s IN hive".formatted(role2));
            assertUpdate(admin, "GRANT %s TO USER bob IN hive".formatted(role1));
            assertUpdate(admin, "GRANT %s TO ROLE %s IN hive".formatted(role2, role1));
            assertUpdate(alice, "GRANT SELECT ON %s TO ROLE %s".formatted(table, role2));
            assertQueryReturnsEmptyResult(bob, "SELECT * FROM " + table);
            assertUpdate(admin, "DROP ROLE %s IN hive".formatted(role2));
            assertQueryFails(bob, "SELECT * FROM " + table, "Access Denied: Cannot select from table tpch\\." + table);

            // Owner can alter and admin can transfer authorization
            assertUpdate(alice, "ALTER TABLE %s ADD COLUMN year bigint".formatted(table));
            assertUpdate(admin, "ALTER TABLE %s SET AUTHORIZATION bob".formatted(table));
            assertUpdate(bob, "DROP TABLE " + table);
        }
        finally {
            assertUpdate(admin, "DROP VIEW IF EXISTS " + view);
            assertUpdate(admin, "DROP TABLE IF EXISTS " + ctasTable);
            assertUpdate(admin, "DROP TABLE IF EXISTS " + table);
            try {
                assertUpdate(admin, "DROP ROLE %s IN hive".formatted(role1));
            }
            catch (RuntimeException _) {
            }
            try {
                assertUpdate(admin, "DROP ROLE %s IN hive".formatted(role2));
            }
            catch (RuntimeException _) {
            }
        }
    }
}
